// Copyright 2022 PingCAP, Inc.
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

package ddl

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/ngaut/pools"
	"github.com/pingcap/tidb/pkg/ddl/copr"
	"github.com/pingcap/tidb/pkg/ddl/internal/session"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/stmtctx"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
)

type resultChanForTest struct {
	ch chan IndexRecordChunk
}

func (r *resultChanForTest) AddTask(rs IndexRecordChunk) {
	r.ch <- rs
}

func FetchChunk4Test(copCtx copr.CopContext, tbl table.PhysicalTable, startKey, endKey kv.Key, store kv.Storage,
	batchSize int) *chunk.Chunk {
	variable.SetDDLReorgBatchSize(int32(batchSize))
	task := &reorgBackfillTask{
		id:            1,
		startKey:      startKey,
		endKey:        endKey,
		physicalTable: tbl,
	}
	taskCh := make(chan *reorgBackfillTask, 5)
	resultCh := make(chan IndexRecordChunk, 5)
	sessPool := session.NewSessionPool(nil, store)
	pool := newCopReqSenderPool(context.Background(), copCtx, store, taskCh, sessPool, nil)
	pool.chunkSender = &resultChanForTest{ch: resultCh}
	pool.adjustSize(1)
	pool.tasksCh <- task
	rs := <-resultCh
	close(taskCh)
	pool.close(false)
	return rs.Chunk
}

func ConvertRowToHandleAndIndexDatum(
	handleDataBuf, idxDataBuf []types.Datum,
	row chunk.Row, copCtx copr.CopContext, idxID int64) (kv.Handle, []types.Datum, error) {
	c := copCtx.GetBase()
	idxData := extractDatumByOffsets(row, copCtx.IndexColumnOutputOffsets(idxID), c.ExprColumnInfos, idxDataBuf)
	handleData := extractDatumByOffsets(row, c.HandleOutputOffsets, c.ExprColumnInfos, handleDataBuf)
	handle, err := buildHandle(handleData, c.TableInfo, c.PrimaryKeyInfo, stmtctx.NewStmtCtxWithTimeZone(time.Local))
	return handle, idxData, err
}

// ExtractDatumByOffsetsForTest is used for test.
var ExtractDatumByOffsetsForTest = extractDatumByOffsets

// CalculateRegionBatchForTest is used for test.
var CalculateRegionBatchForTest = calculateRegionBatch

// GTOC9047TargetConfigForTest aliases gtoc9047TargetConfig for external tests.
type GTOC9047TargetConfigForTest = gtoc9047TargetConfig

// GetGTOC9047TargetForTest returns the current GTOC-9047 target config.
func GetGTOC9047TargetForTest() GTOC9047TargetConfigForTest {
	return gtoc9047Target
}

// SetGTOC9047TargetForTest overrides the GTOC-9047 target config in tests.
func SetGTOC9047TargetForTest(cfg GTOC9047TargetConfigForTest) {
	gtoc9047Target = cfg
}

// FormatGTOC9047IndexNameForTest formats the synthetic recovery index name for tests.
func FormatGTOC9047IndexNameForTest(priorJobID, schemaID, tableID int64, updateTS uint64) string {
	return formatGTOC9047IndexName(gtoc9047RecoveryTag{
		PriorJobID: priorJobID,
		SchemaID:   schemaID,
		TableID:    tableID,
		UpdateTS:   updateTS,
	})
}

// FormatGTOC9047RecoverySQLForTest formats the recovery SQL for tests.
func FormatGTOC9047RecoverySQLForTest(schemaName, tableName string, priorJobID, schemaID, tableID int64, updateTS uint64) string {
	return formatGTOC9047RecoverySQL(schemaName, tableName, gtoc9047RecoveryTag{
		PriorJobID: priorJobID,
		SchemaID:   schemaID,
		TableID:    tableID,
		UpdateTS:   updateTS,
	})
}

// ParseGTOC9047RequestForTest parses the recovery SQL and index name for tests.
func ParseGTOC9047RequestForTest(query, indexName string) (int64, int64, int64, uint64, bool) {
	tag, ok := parseGTOC9047RecoveryRequest(query, model.NewCIStr(indexName))
	return tag.PriorJobID, tag.SchemaID, tag.TableID, tag.UpdateTS, ok
}

// IsGTOC9047RecoveryQueryForTest checks whether a job query uses the GTOC-9047 recovery index prefix.
func IsGTOC9047RecoveryQueryForTest(query string) bool {
	return strings.Contains(strings.ToLower(query), gtoc9047IndexNamePrefix)
}

// PublishGTOC9047RollbackJobForTest invokes publishGTOC9047RollbackJob directly in tests.
func PublishGTOC9047RollbackJobForTest(dIntf DDL, ctx sessionctx.Context, schemaID int64, schemaName string, priorJobID, tableID int64, updateTS uint64) (*model.Job, error) {
	d := dIntf.(*ddl)
	return d.publishGTOC9047RollbackJob(ctx, schemaID, schemaName, gtoc9047RecoveryTag{
		PriorJobID: priorJobID,
		SchemaID:   schemaID,
		TableID:    tableID,
		UpdateTS:   updateTS,
	})
}

// HoldReorgWorkerForTest borrows the reorg worker from the pool so background DDL polling
// will not pick up reorg jobs until the returned release callback is invoked.
func HoldReorgWorkerForTest(dIntf DDL) (func(), error) {
	d := dIntf.(*ddl)
	deadline := time.Now().Add(5 * time.Second)
	for {
		wk, err := d.reorgWorkerPool.get()
		if err != nil {
			return nil, err
		}
		if wk != nil {
			return func() {
				d.reorgWorkerPool.put(wk)
			}, nil
		}
		if time.Now().After(deadline) {
			return nil, errors.New("timed out waiting for reorg worker")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// RunStockDropIndexForTest invokes stock onDropIndex directly in tests and re-encodes job args
// just like HandleDDLJobTable persists them between steps.
func RunStockDropIndexForTest(dIntf DDL, t *meta.Meta, job *model.Job) (int64, error) {
	d := dIntf.(*ddl)
	ver, err := onDropIndex(d.ddlCtx, t, job)
	if err != nil {
		return ver, err
	}
	if _, encErr := job.Encode(true); encErr != nil {
		return ver, encErr
	}
	return ver, nil
}

// InsertDeleteRangeForTest invokes stock insertJobIntoDeleteRangeTable in tests.
func InsertDeleteRangeForTest(ctx context.Context, sctx sessionctx.Context, job *model.Job) error {
	var ea elementIDAlloc
	return insertJobIntoDeleteRangeTable(ctx, sctx, job, &ea)
}

// CountForPanicForTest invokes worker.countForPanic directly in tests.
func CountForPanicForTest(job *model.Job, entryState model.JobState) {
	resPool := pools.NewResourcePool(func() (pools.Resource, error) {
		return nil, errors.New("test session pool unavailable")
	}, 1, 1, 0)
	pool := session.NewSessionPool(resPool, nil)
	pool.Close()
	w := &worker{id: 1, tp: generalWorker, logCtx: context.Background(), sessPool: pool}
	w.countForPanic(job, entryState)
}
