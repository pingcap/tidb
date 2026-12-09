// Copyright 2024 PingCAP, Inc.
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
	"context"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/privilege"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessiontxn"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/set"
	rmclient "github.com/tikv/pd/client/resource_group/controller"
)

// ShowDDLJobsExec represent a show DDL jobs executor.
type ShowDDLJobsExec struct {
	exec.BaseExecutor
	DDLJobRetriever

	jobNumber int
	is        infoschema.InfoSchema
	sess      sessionctx.Context
}

var _ exec.Executor = &ShowDDLJobsExec{}

// Open implements the Executor Open interface.
func (e *ShowDDLJobsExec) Open(ctx context.Context) error {
	if err := e.BaseExecutor.Open(ctx); err != nil {
		return err
	}
	e.DDLJobRetriever.is = e.is
	e.DDLJobRetriever.showRU = ddlJobRUEnabled(e.Ctx())
	if e.jobNumber == 0 {
		e.jobNumber = ddl.DefNumHistoryJobs
	}
	sess, err := e.GetSysSession()
	if err != nil {
		return err
	}
	e.sess = sess
	err = sessiontxn.NewTxn(context.Background(), sess)
	if err != nil {
		return err
	}
	txn, err := sess.Txn(true)
	if err != nil {
		return err
	}
	sess.GetSessionVars().SetInTxn(true)
	err = e.DDLJobRetriever.initial(txn, sess)
	return err
}

// Next implements the Executor Next interface.
func (e *ShowDDLJobsExec) Next(_ context.Context, req *chunk.Chunk) error {
	req.GrowAndReset(e.MaxChunkSize())
	if (e.cursor - len(e.runningJobs)) >= e.jobNumber {
		return nil
	}
	count := 0

	// Append running ddl jobs.
	if e.cursor < len(e.runningJobs) {
		numCurBatch := min(req.Capacity(), len(e.runningJobs)-e.cursor)
		for i := e.cursor; i < e.cursor+numCurBatch; i++ {
			e.appendJobToChunk(req, e.runningJobs[i], nil, true)
		}
		e.cursor += numCurBatch
		count += numCurBatch
	}

	// Append history ddl jobs.
	var err error
	if count < req.Capacity() && e.historyJobIter != nil {
		num := req.Capacity() - count
		remainNum := e.jobNumber - (e.cursor - len(e.runningJobs))
		num = min(num, remainNum)
		e.cacheJobs, err = e.historyJobIter.GetLastJobs(num, e.cacheJobs)
		if err != nil {
			return err
		}
		for _, job := range e.cacheJobs {
			e.appendJobToChunk(req, job, nil, true)
		}
		e.cursor += len(e.cacheJobs)
	}
	return nil
}

// Close implements the Executor Close interface.
func (e *ShowDDLJobsExec) Close() error {
	e.ReleaseSysSession(kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL), e.sess)
	return e.BaseExecutor.Close()
}

// DDLJobRetriever retrieve the DDLJobs.
// nolint:structcheck
type DDLJobRetriever struct {
	runningJobs    []*model.Job
	historyJobIter meta.LastJobIterator
	cursor         int
	is             infoschema.InfoSchema
	activeRoles    []*auth.RoleIdentity
	cacheJobs      []*model.Job
	TZLoc          *time.Location
	extractor      base.MemTablePredicateExtractor
	showRU         bool
}

func ddlJobRUEnabled(ctx sessionctx.Context) bool {
	if !kerneltype.IsNextGen() {
		return false
	}
	do := domain.GetDomain(ctx)
	// RU v3 is based on RU v2 and will supersede it, so use RUVersionV2 here
	// to determine whether DDL job RU should be displayed.
	return do != nil && do.GetRUVersion() == rmclient.RUVersionV2
}

func (e *DDLJobRetriever) initial(txn kv.Transaction, sess sessionctx.Context) error {
	skipRunningJobs := false
	skipHistoryJobs := false
	schemaNames := set.NewStringSet()
	tableNames := set.NewStringSet()
	var minJobID int64

	ex, ok := e.extractor.(*plannercore.InfoSchemaDDLExtractor)
	if ok {
		// Using state to determine whether we can skip checking running/history ddl jobs
		if states, ok := ex.ColPredicates["state"]; ok {
			skipHistoryJobs = true
			skipRunningJobs = true
			states.IterateWith(func(s string) {
				ss := strings.ToLower(s)
				if ss == "cancelled" || ss == "synced" {
					skipHistoryJobs = false
				} else {
					skipRunningJobs = false
				}
			})
		}

		schemaNames = ex.ColPredicates["db_name"]
		tableNames = ex.ColPredicates["table_name"]
		minJobID = ex.MinJobID
	}

	var err error

	if !skipRunningJobs {
		// We cannot use table_id and schema_id to construct predicates for the tidb_ddl_job table.
		// For instance, in the case of the SQL like `create table t(id int)`,
		// the tableInfo for 't' will not be available in the infoschema until the job is completed.
		// As a result, we cannot retrieve its table_id.
		e.runningJobs, err = ddl.GetAllDDLJobs(context.Background(), sess)
		if err != nil {
			return err
		}
	}

	if !skipHistoryJobs {
		m := meta.NewMutator(txn)
		e.historyJobIter, err = m.GetLastHistoryDDLJobsIteratorWithFilter(schemaNames, tableNames, minJobID)
		if err != nil {
			return err
		}
	}

	e.cursor = 0
	return nil
}

func (e *DDLJobRetriever) appendJobToChunk(req *chunk.Chunk, job *model.Job, checker privilege.Manager, inShowStmt bool) {
	schemaName := job.SchemaName
	tableName := ""
	finishTS := uint64(0)
	if job.BinlogInfo != nil {
		finishTS = job.BinlogInfo.FinishedTS
		if job.BinlogInfo.TableInfo != nil {
			tableName = job.BinlogInfo.TableInfo.Name.L
		} else if job.Type == model.ActionRenameTable {
			// For running rename table jobs, we use old table name stored in job
			// since TableInfo is not set yet. So we extract the new table name from
			// job args for consistent output.
			if arg, err := model.GetRenameTableArgs(job); err == nil && arg != nil && len(arg.NewTableName.L) > 0 {
				tableName = arg.NewTableName.L
			}
		}
		if job.BinlogInfo.MultipleTableInfos != nil {
			tablenames := new(strings.Builder)
			for i, affect := range job.BinlogInfo.MultipleTableInfos {
				if i > 0 {
					fmt.Fprintf(tablenames, ",")
				}
				fmt.Fprintf(tablenames, "%s", affect.Name.L)
			}
			tableName = tablenames.String()
		}
		if len(schemaName) == 0 && job.BinlogInfo.DBInfo != nil {
			schemaName = job.BinlogInfo.DBInfo.Name.L
		}
	}
	if len(tableName) == 0 {
		tableName = job.TableName
	}
	// For compatibility, the old version of DDL Job wasn't store the schema name and table name.
	if len(schemaName) == 0 {
		schemaName = getSchemaName(e.is, job.SchemaID)
	}
	if len(tableName) == 0 {
		tableName = getTableName(e.is, job.TableID)
	}

	createTime := ts2Time(job.StartTS, e.TZLoc)
	startTime := ts2Time(job.RealStartTS, e.TZLoc)
	finishTime := ts2Time(finishTS, e.TZLoc)

	// Check the privilege.
	if checker != nil && !checker.RequestVerification(e.activeRoles, strings.ToLower(schemaName), strings.ToLower(tableName), "", mysql.AllPrivMask) {
		return
	}

	req.AppendInt64(0, job.ID)
	req.AppendString(1, schemaName)
	req.AppendString(2, tableName)
	req.AppendString(3, job.Type.String())
	req.AppendString(4, job.SchemaState.String())
	req.AppendInt64(5, job.SchemaID)
	req.AppendInt64(6, job.TableID)
	req.AppendInt64(7, job.RowCount)
	req.AppendTime(8, createTime)
	if job.RealStartTS > 0 {
		req.AppendTime(9, startTime)
	} else {
		req.AppendNull(9)
	}
	if finishTS > 0 {
		req.AppendTime(10, finishTime)
	} else {
		req.AppendNull(10)
	}
	req.AppendString(11, job.State.String())
	if inShowStmt {
		req.AppendString(12, showCommentsFromJob(job, e.showRU))
	} else {
		req.AppendString(12, job.Query)
	}
	if job.Type == model.ActionMultiSchemaChange {
		var useDXF, isCloud bool
		if job.ReorgMeta != nil {
			useDXF = job.ReorgMeta.IsDistReorg
			isCloud = job.ReorgMeta.UseCloudStorage
		}
		for _, subJob := range job.MultiSchemaInfo.SubJobs {
			req.AppendInt64(0, job.ID)
			req.AppendString(1, schemaName)
			req.AppendString(2, tableName)
			req.AppendString(3, subJob.Type.String()+" /* subjob */")
			req.AppendString(4, subJob.SchemaState.String())
			req.AppendInt64(5, job.SchemaID)
			req.AppendInt64(6, job.TableID)
			req.AppendInt64(7, subJob.RowCount)
			req.AppendTime(8, createTime)
			if subJob.RealStartTS > 0 {
				realStartTS := ts2Time(subJob.RealStartTS, e.TZLoc)
				req.AppendTime(9, realStartTS)
			} else {
				req.AppendNull(9)
			}
			if finishTS > 0 {
				req.AppendTime(10, finishTime)
			} else {
				req.AppendNull(10)
			}
			req.AppendString(11, subJob.State.String())
			if inShowStmt {
				req.AppendString(12, showCommentsFromSubjob(job, subJob, useDXF, isCloud))
			} else {
				req.AppendString(12, job.Query)
			}
		}
	}
}

// showCommentsFromJob generates the comments for a DDL job, including reorg status,
// analyze status and reorg parameters.
func showCommentsFromJob(job *model.Job, showRU bool) string {
	labels := getReorgAndVerifyLabels(job.Type, job.MayNeedReorg(),
		job.ReorgMeta != nil && job.ReorgMeta.IsValidating)
	m := job.ReorgMeta
	ruComment := ""
	// Failed DDL jobs are not accounted for yet, so only show RU for synced jobs.
	if showRU && job.IsSynced() && job.RU > 0 {
		ruComment = fmt.Sprintf("RU=%.2f", job.RU)
	}
	if m == nil {
		if ruComment != "" {
			labels = append(labels, ruComment)
		}
		return strings.Join(labels, ", ")
	}
	switch m.AnalyzeState {
	case model.AnalyzeStateRunning:
		labels = append(labels, "analyzing")
	case model.AnalyzeStateFailed:
		labels = append(labels, "analyze_failed")
	case model.AnalyzeStateTimeout:
		labels = append(labels, "analyze_timeout")
	default:
	}
	isAddingIndex := job.Type == model.ActionAddIndex ||
		job.Type == model.ActionAddPrimaryKey
	if isAddingIndex && kerneltype.IsNextGen() {
		// In next-gen, the parameters (concurrency, batch size, etc.) are determined
		// automatically by the distributed framework, so we don't show them.
		// However, we still show the status labels (like analyze status) collected above.
		if ruComment != "" {
			labels = append(labels, ruComment)
		}
		return strings.Join(labels, ", ")
	}
	if isAddingIndex {
		switch m.ReorgTp {
		case model.ReorgTypeTxn:
			labels = append(labels, model.ReorgTypeTxn.String())
		case model.ReorgTypeIngest:
			labels = append(labels, model.ReorgTypeIngest.String())
			if m.IsDistReorg {
				labels = append(labels, "DXF")
			}
			if m.UseCloudStorage {
				labels = append(labels, "cloud")
			}
		case model.ReorgTypeTxnMerge:
			labels = append(labels, model.ReorgTypeTxnMerge.String())
		}
		if m.IsDistReorg && m.TargetScope != "" {
			labels = append(labels, fmt.Sprintf("service_scope=%s", m.TargetScope))
		}
		if m.IsDistReorg && m.MaxNodeCount != 0 {
			labels = append(labels, fmt.Sprintf("max_node_count=%d", m.MaxNodeCount))
		}
	}
	if job.MayNeedReorg() {
		concurrency := m.GetConcurrency()
		batchSize := m.GetBatchSize()
		maxWriteSpeed := m.GetMaxWriteSpeed()
		if concurrency != vardef.DefTiDBDDLReorgWorkerCount {
			labels = append(labels, fmt.Sprintf("thread=%d", concurrency))
		}
		if batchSize != vardef.DefTiDBDDLReorgBatchSize {
			labels = append(labels, fmt.Sprintf("batch_size=%d", batchSize))
		}
		if maxWriteSpeed != vardef.DefTiDBDDLReorgMaxWriteSpeed {
			labels = append(labels, fmt.Sprintf("max_write_speed=%d", maxWriteSpeed))
		}
	}
	if ruComment != "" {
		labels = append(labels, ruComment)
	}
	return strings.Join(labels, ", ")
}

func getReorgAndVerifyLabels(jobType model.ActionType, mayNeedReorg bool, isValidating bool) []string {
	var labels []string
	isAddingIndex := jobType == model.ActionAddIndex ||
		jobType == model.ActionAddPrimaryKey
	// For adding index, we don't need to show 'need reorg' to users.
	if mayNeedReorg && !isAddingIndex && jobType != model.ActionMultiSchemaChange {
		labels = append(labels, "need reorg")
	}
	if isValidating {
		labels = append(labels, "validating")
	}
	return labels
}

// showCommentsFromSubjob generates the comments for a sub-job in a multi-schema change.
func showCommentsFromSubjob(job *model.Job, sub *model.SubJob, useDXF, useCloud bool) string {
	proxy := sub.ToProxyJob(job, 0)
	labels := getReorgAndVerifyLabels(sub.Type, proxy.MayNeedReorg(), sub.IsValidating)

	if kerneltype.IsNextGen() {
		// In next-gen, the parameters are determined automatically, so we don't show them.
		// We only show the status labels collected above.
		return strings.Join(labels, ", ")
	}

	if sub.ReorgTp == model.ReorgTypeNone {
		return strings.Join(labels, ", ")
	}
	labels = append(labels, sub.ReorgTp.String())
	if useDXF {
		labels = append(labels, "DXF")
	}
	if useDXF && useCloud {
		labels = append(labels, "cloud")
	}
	return strings.Join(labels, ", ")
}

func ts2Time(timestamp uint64, loc *time.Location) types.Time {
	duration := time.Duration(math.Pow10(9-types.DefaultFsp)) * time.Nanosecond
	t := model.TSConvert2Time(timestamp)
	t.Truncate(duration)
	return types.NewTime(types.FromGoTime(t.In(loc)), mysql.TypeDatetime, types.MaxFsp)
}

func getSchemaName(is infoschema.InfoSchema, id int64) string {
	var schemaName string
	dbInfo, ok := is.SchemaByID(id)
	if ok {
		schemaName = dbInfo.Name.O
		return schemaName
	}

	return schemaName
}

func getTableName(is infoschema.InfoSchema, id int64) string {
	var tableName string
	table, ok := is.TableByID(context.Background(), id)
	if ok {
		tableName = table.Meta().Name.O
		return tableName
	}

	return tableName
}
