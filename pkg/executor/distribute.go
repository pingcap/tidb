// Copyright 2025 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package executor

import (
	"cmp"
	"context"
	"slices"
	"strings"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/domain/infosync"
	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/meta/model"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/pd/client/errs"
	pdhttp "github.com/tikv/pd/client/http"
)

var schedulerName = "balance-range-scheduler"

func encodeTableRegionRange(regionCodec tikv.Codec, physicalID int64) *pdhttp.KeyRange {
	startKey, endKey := regionCodec.EncodeRegionRange(
		tablecodec.GenTablePrefix(physicalID), tablecodec.GenTablePrefix(physicalID+1))
	return pdhttp.NewKeyRange(startKey, endKey)
}

func buildTableRegionKeyRanges(regionCodec tikv.Codec, physicalIDs []int64) []*pdhttp.KeyRange {
	slices.Sort(physicalIDs)
	ranges := make([]*pdhttp.KeyRange, 0, len(physicalIDs))
	for i, pid := range physicalIDs {
		if i == 0 || physicalIDs[i] != physicalIDs[i-1]+1 {
			ranges = append(ranges, encodeTableRegionRange(regionCodec, pid))
		} else {
			ranges[len(ranges)-1].EndKey = encodeTableRegionRange(regionCodec, pid).EndKey
		}
	}
	return ranges
}

func createDistributionJob(
	ctx context.Context, alias, rule, engine, timeout string,
	ranges []*pdhttp.KeyRange,
) (uint64, error) {
	input := distributionJobInput(alias, rule, engine, timeout, ranges)
	if err := infosync.CreateSchedulerConfigWithInput(ctx, schedulerName, input); err != nil {
		return 0, err
	}
	return findDistributionJobID(ctx, alias, rule, engine)
}

func distributionJobInput(
	alias, rule, engine, timeout string, ranges []*pdhttp.KeyRange,
) map[string]any {
	input := map[string]any{"alias": alias, "engine": engine, "rule": rule}
	if timeout != "" {
		input["timeout"] = timeout
	}
	starts := make([]string, 0, len(ranges))
	ends := make([]string, 0, len(ranges))
	for _, r := range ranges {
		start, end := r.EscapeAsUTF8Str()
		starts = append(starts, start)
		ends = append(ends, end)
	}
	input["start-key"] = strings.Join(starts, ",")
	input["end-key"] = strings.Join(ends, ",")
	return input
}

func findDistributionJobID(
	ctx context.Context, alias, rule, engine string,
) (uint64, error) {
	config, err := infosync.GetSchedulerConfig(ctx, schedulerName)
	if err != nil {
		return 0, err
	}
	configs, ok := config.([]any)
	if !ok {
		return 0, errs.ErrClientProtoUnmarshal.FastGenByArgs(config)
	}
	var latest uint64
	found := false
	for _, cfg := range configs {
		id, match, err := distributionJobID(cfg, alias, rule, engine)
		if err != nil {
			return 0, err
		}
		if match && (!found || id > latest) {
			latest, found = id, true
		}
	}
	if !found {
		return 0, errors.Errorf(
			"distribution job not found after creation: alias=%s rule=%s engine=%s",
			alias, rule, engine,
		)
	}
	return latest, nil
}

func distributionJobID(
	cfg any, alias, rule, engine string,
) (uint64, bool, error) {
	job, ok := cfg.(map[string]any)
	if !ok {
		return 0, false, errs.ErrClientProtoUnmarshal.FastGenByArgs(cfg)
	}
	match := job["alias"] == alias && job["rule"] == rule &&
		job["engine"] == engine && job["status"] != "finished"
	if !match {
		return 0, false, nil
	}
	switch id := job["job-id"].(type) {
	case float64:
		if id < 0 {
			break
		}
		return uint64(id), true, nil
	case uint64:
		return id, true, nil
	case int64:
		if id >= 0 {
			return uint64(id), true, nil
		}
	}
	return 0, false, errs.ErrClientProtoUnmarshal.FastGenByArgs(job["job-id"])
}

// DistributeTableExec represents a distribute table  executor.
type DistributeTableExec struct {
	exec.BaseExecutor

	tableInfo      *model.TableInfo
	is             infoschema.InfoSchema
	partitionNames []pmodel.CIStr
	rule           string
	engine         string
	timeout        string

	done      bool
	keyRanges []*pdhttp.KeyRange
}

// Open implements the Executor Open interface.
func (e *DistributeTableExec) Open(context.Context) error {
	ranges, err := e.getKeyRanges()
	if err != nil {
		return err
	}
	e.keyRanges = ranges
	slices.SortFunc(e.partitionNames, func(i, j pmodel.CIStr) int {
		return cmp.Compare(i.L, j.L)
	})
	return nil
}

// Next implements the Executor Next interface.
func (e *DistributeTableExec) Next(ctx context.Context, chk *chunk.Chunk) error {
	chk.Reset()
	if e.done {
		return nil
	}
	e.done = true
	jobID, err := createDistributionJob(
		ctx, e.getAlias(), e.rule, e.engine, e.timeout, e.keyRanges,
	)
	if err != nil {
		return err
	}
	chk.AppendUint64(0, jobID)
	return nil
}

func (e *DistributeTableExec) getAlias() string {
	partitionStr := ""
	if len(e.partitionNames) != 0 {
		partitionStr = "partition("
		for idx, partition := range e.partitionNames {
			partitionStr += partition.String()
			if idx != len(e.partitionNames)-1 {
				partitionStr += ","
			}
		}
		partitionStr += ")"
	}
	dbName := getSchemaName(e.is, e.tableInfo.DBID)
	return strings.Join([]string{dbName, e.tableInfo.Name.String(), partitionStr}, ".")
}

func (e *DistributeTableExec) getKeyRanges() ([]*pdhttp.KeyRange, error) {
	physicalIDs := make([]int64, 0)
	pi := e.tableInfo.GetPartitionInfo()
	if pi == nil {
		physicalIDs = append(physicalIDs, e.tableInfo.ID)
	} else {
		for _, name := range e.partitionNames {
			pid, err := tables.FindPartitionByName(e.tableInfo, name.L)
			if err != nil {
				return nil, err
			}
			physicalIDs = append(physicalIDs, pid)
		}
		if len(physicalIDs) == 0 {
			for _, p := range pi.Definitions {
				physicalIDs = append(physicalIDs, p.ID)
			}
		}
	}
	return buildTableRegionKeyRanges(e.Ctx().GetStore().GetCodec(), physicalIDs), nil
}

// CancelDistributionJobExec represents a cancel distribution job executor.
type CancelDistributionJobExec struct {
	exec.BaseExecutor
	jobID uint64
	done  bool
}

var (
	_ exec.Executor = (*CancelDistributionJobExec)(nil)
)

// Next implements the Executor Next interface.
func (e *CancelDistributionJobExec) Next(ctx context.Context, _ *chunk.Chunk) error {
	if e.done {
		return nil
	}
	e.done = true
	return infosync.CancelSchedulerJob(ctx, schedulerName, e.jobID)
}
