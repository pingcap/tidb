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
	"fmt"
	"strings"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/ddl/logutil"
	sess "github.com/pingcap/tidb/pkg/ddl/session"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/intest"
	"go.uber.org/zap"
)

func (e *executor) checkDeleteRangeCnt(job *model.Job) {
	actualCnt, err := queryDeleteRangeCnt(e.sessPool, job.ID)
	if err != nil {
		if strings.Contains(err.Error(), "Not Supported") {
			return // For mock session, we don't support executing SQLs.
		}
		logutil.DDLLogger().Error("query delete range count failed", zap.Error(err))
		panic(err)
	}
	expectedCnt, err := expectedDeleteRangeCnt(delRangeCntCtx{idxIDs: map[int64]struct{}{}}, job)
	if err != nil {
		logutil.DDLLogger().Error("decode job's delete range count failed", zap.Error(err))
		panic(err)
	}
	if actualCnt != expectedCnt {
		panic(fmt.Sprintf("expect delete range count %d, actual count %d for job type '%s'", expectedCnt, actualCnt, job.Type.String()))
	}
}

func queryDeleteRangeCnt(sessPool *sess.Pool, jobID int64) (int, error) {
	sctx, _ := sessPool.Get()
	s := sctx.GetSQLExecutor()
	defer func() {
		sessPool.Put(sctx)
	}()

	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
	query := `select sum(cnt) from
	(select count(1) cnt from mysql.gc_delete_range where job_id = %? union all
	select count(1) cnt from mysql.gc_delete_range_done where job_id = %?) as gdr;`
	rs, err := s.ExecuteInternal(ctx, query, jobID, jobID)
	if err != nil {
		return 0, errors.Trace(err)
	}
	defer func() {
		_ = rs.Close()
	}()
	req := rs.NewChunk(nil)
	err = rs.Next(context.TODO(), req)
	if err != nil {
		return 0, errors.Trace(err)
	}
	cnt, _ := req.GetRow(0).GetMyDecimal(0).ToInt()
	return int(cnt), nil
}

func expectedDeleteRangeCnt(ctx delRangeCntCtx, job *model.Job) (int, error) {
	if job.IsCancelled() && job.Type != model.ActionMViewRefreshOutOfPlaceCutover {
		// A cancelled cutover can still retire an unused replacement log.
		return 0, nil
	}
	spec, ok := lookupActionSpec(job.Type)
	if !ok || spec.gc == nil || spec.gc.expectedDelRangeCnt == nil {
		return 0, nil
	}
	return spec.gc.expectedDelRangeCnt(ctx, job)
}

func expectedDropSchemaDelRangeCnt(_ delRangeCntCtx, job *model.Job) (int, error) {
	args, err := model.GetFinishedDropSchemaArgs(job)
	if err != nil {
		return 0, errors.Trace(err)
	}
	return len(args.AllDroppedTableIDs), nil
}

func expectedDropTableDelRangeCnt(_ delRangeCntCtx, job *model.Job) (int, error) {
	args, err := model.GetFinishedDropTableArgs(job)
	if err != nil {
		return 0, errors.Trace(err)
	}
	return len(args.OldPartitionIDs) + 1, nil
}

func expectedCreateMaterializedViewDelRangeCnt(_ delRangeCntCtx, job *model.Job) (int, error) {
	if job.IsRollbackDone() && job.TableID != 0 {
		return 1, nil
	}
	return 0, nil
}

func expectedMViewCutoverDelRangeCnt(_ delRangeCntCtx, job *model.Job) (int, error) {
	args, err := model.GetRefreshMaterializedViewCompleteOutOfPlaceCutoverArgs(job)
	if err != nil {
		return 0, errors.Trace(err)
	}
	if args == nil {
		return 0, errors.Errorf("missing finished args for %s job %d", job.Type, job.ID)
	}
	if job.IsCancelled() {
		if args.NewMLogID != 0 {
			return 1, nil
		}
		return 0, nil
	}
	if args.OldMLogID != 0 {
		return 2, nil
	}
	return 1, nil
}

func expectedTruncateTableDelRangeCnt(_ delRangeCntCtx, job *model.Job) (int, error) {
	args, err := model.GetFinishedTruncateTableArgs(job)
	if err != nil {
		return 0, errors.Trace(err)
	}
	return len(args.OldPartitionIDs) + 1, nil
}

func expectedTruncateTablePartitionDelRangeCnt(_ delRangeCntCtx, job *model.Job) (int, error) {
	args, err := model.GetFinishedTruncateTableArgs(job)
	if err != nil {
		return 0, errors.Trace(err)
	}
	return len(args.OldPartitionIDs), nil
}

func expectedTablePartitionDelRangeCnt(_ delRangeCntCtx, job *model.Job) (int, error) {
	args, err := model.GetFinishedTablePartitionArgs(job)
	if err != nil {
		return 0, errors.Trace(err)
	}
	return len(args.OldPhysicalTblIDs) + len(args.OldGlobalIndexes), nil
}

func expectedAddIndexDelRangeCnt(_ delRangeCntCtx, job *model.Job) (int, error) {
	args, err := model.GetFinishedModifyIndexArgs(job)
	if err != nil {
		_, err := model.GetModifyIndexArgs(job)
		if err == nil {
			// There are nothing need to be added to delete-range table.
			return 0, nil
		}
		return 0, errors.Trace(err)
	}

	ret := 0
	for _, arg := range args.IndexArgs {
		num := max(len(args.PartitionIDs), 1) // Add temporary index to del-range table.
		if arg.IsGlobal {
			num = 1 // Global index only has one del-range.
		}
		if job.State == model.JobStateRollbackDone {
			num *= 2 // Add origin index to del-range table.
		}
		ret += num
	}
	return ret, nil
}

func expectedDropIndexDelRangeCnt(_ delRangeCntCtx, job *model.Job) (int, error) {
	args, err := model.GetFinishedModifyIndexArgs(job)
	if err != nil {
		return 0, errors.Trace(err)
	}
	if args == nil || len(args.IndexArgs) == 0 || args.IndexArgs[0] == nil {
		return 0, errors.Errorf("missing finished index args for %s job %d", job.Type, job.ID)
	}
	// If it's a columnar index, it needn't to store key ranges to gc_delete_range.
	if args.IndexArgs[0].IsColumnar {
		return 0, nil
	}
	return max(len(args.PartitionIDs), 1), nil
}

func expectedDropColumnDelRangeCnt(_ delRangeCntCtx, job *model.Job) (int, error) {
	args, err := model.GetTableColumnArgs(job)
	if err != nil {
		return 0, errors.Trace(err)
	}

	physicalCnt := max(len(args.PartitionIDs), 1)
	return physicalCnt * len(args.IndexIDs), nil
}

func expectedModifyColumnDelRangeCnt(ctx delRangeCntCtx, job *model.Job) (int, error) {
	args, err := model.GetFinishedModifyColumnArgs(job)
	if err != nil {
		return 0, errors.Trace(err)
	}
	physicalCnt := max(len(args.PartitionIDs), 1)
	return physicalCnt * ctx.deduplicateIdxCnt(args.IndexIDs), nil
}

func expectedMultiSchemaDelRangeCnt(ctx delRangeCntCtx, job *model.Job) (int, error) {
	if job.MultiSchemaInfo == nil {
		return 0, nil
	}
	totalExpectedCnt := 0
	for i, sub := range job.MultiSchemaInfo.SubJobs {
		if sub == nil || sub.Type == model.ActionMultiSchemaChange {
			continue
		}
		p := sub.ToProxyJob(job, i)
		if !p.IsCancelled() && p.Warning != nil && dbterror.ErrCantDropFieldOrKey.Equal(p.Warning) {
			continue
		}
		cnt, err := expectedDeleteRangeCnt(ctx, &p)
		if err != nil {
			return 0, err
		}
		totalExpectedCnt += cnt
	}
	return totalExpectedCnt, nil
}

type delRangeCntCtx struct {
	idxIDs map[int64]struct{}
}

func (ctx *delRangeCntCtx) deduplicateIdxCnt(indexIDs []int64) int {
	cnt := 0
	for _, id := range indexIDs {
		if _, ok := ctx.idxIDs[id]; !ok {
			ctx.idxIDs[id] = struct{}{}
			cnt++
		}
	}
	return cnt
}

// checkHistoryJobInTest does some sanity check to make sure something is correct after DDL complete.
// It's only check during the test environment, so it would panic directly.
// These checks may be controlled by configuration in the future.
func (e *executor) checkHistoryJobInTest(ctx sessionctx.Context, historyJob *model.Job) {
	if !intest.EnableInternalCheck {
		return
	}

	// Check delete range.
	if JobNeedGC(historyJob) {
		e.checkDeleteRangeCnt(historyJob)
	}

	// Check binlog.
	if historyJob.BinlogInfo.FinishedTS == 0 {
		panic(fmt.Sprintf("job ID %d, BinlogInfo.FinishedTS is 0", historyJob.ID))
	}

	// Check DDL query.
	switch historyJob.Type {
	case model.ActionUpdateTiFlashReplicaStatus, model.ActionUnlockTable, model.ActionRecalculateStorageClassInterval:
		if historyJob.Query != "" {
			panic(fmt.Sprintf("job ID %d, type %s, query %s", historyJob.ID, historyJob.Type.String(), historyJob.Query))
		}
		return
	default:
		if historyJob.Query == "skip" {
			// Skip the check if the test explicitly set the query.
			return
		}
	}
	p := parser.New()
	p.SetSQLMode(ctx.GetSessionVars().SQLMode)
	p.SetParserConfig(ctx.GetSessionVars().BuildParserConfig())
	stmt, _, err := p.ParseSQL(historyJob.Query)
	if err != nil {
		panic(fmt.Sprintf("job ID %d, parse ddl job failed, query %s, err %s", historyJob.ID, historyJob.Query, err.Error()))
	}
	if len(stmt) != 1 && historyJob.Type != model.ActionCreateTables {
		panic(fmt.Sprintf("job ID %d, parse ddl job failed, query %s", historyJob.ID, historyJob.Query))
	}
	for _, st := range stmt {
		if !checkHistoryJobStmtType(historyJob.Type, st) {
			panic(fmt.Sprintf("job ID %d, parse ddl job failed, query %s", historyJob.ID, historyJob.Query))
		}
	}
}

func checkHistoryJobStmtType(jobType model.ActionType, st ast.StmtNode) bool {
	switch jobType {
	case model.ActionCreatePlacementPolicy:
		_, ok := st.(*ast.CreatePlacementPolicyStmt)
		return ok
	case model.ActionCreateTable:
		_, ok := st.(*ast.CreateTableStmt)
		return ok
	case model.ActionCreateMaterializedView:
		_, ok := st.(*ast.CreateMaterializedViewStmt)
		return ok
	case model.ActionCreateMaterializedViewLog:
		_, ok := st.(*ast.CreateMaterializedViewLogStmt)
		return ok
	case model.ActionCreateMaterializedViewShadow, model.ActionMViewRefreshOutOfPlaceCutover:
		_, ok := st.(*ast.RefreshMaterializedViewStmt)
		return ok
	case model.ActionDropMaterializedView:
		_, ok := st.(*ast.DropMaterializedViewStmt)
		return ok
	case model.ActionDropMaterializedViewLog:
		_, ok := st.(*ast.DropMaterializedViewLogStmt)
		return ok
	case model.ActionDropMaterializedViewShadow:
		_, ok := st.(*ast.DropTableStmt)
		return ok
	case model.ActionCreateSchema:
		_, ok := st.(*ast.CreateDatabaseStmt)
		return ok
	case model.ActionCreateTables:
		_, isCreateTable := st.(*ast.CreateTableStmt)
		_, isCreateSeq := st.(*ast.CreateSequenceStmt)
		_, isCreateView := st.(*ast.CreateViewStmt)
		return isCreateTable || isCreateSeq || isCreateView
	default:
		_, ok := st.(ast.DDLNode)
		return ok
	}
}
