// Copyright 2026 PingCAP, Inc.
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

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/executor/importer"
	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/resolve"
	"github.com/pingcap/tidb/pkg/resourcegroup"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessiontxn"
	"github.com/pingcap/tidb/pkg/sessiontxn/staleread"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/mviewutil"
	"github.com/pingcap/tidb/pkg/util/sqlkiller"
)

// RunImportQuery runs the SELECT of the IMPORT INTO statement importSQL at q.ReadTS.
// sctx takes the session states of the submitter, so the caller must destroy it.
// It sends the result chunks to output, which the caller closes, and the
// receiver owns the chunks it gets.
func RunImportQuery(
	ctx context.Context, sctx sessionctx.Context,
	q *importer.QuerySource, importSQL string, columnCnt int, memQuota int64,
	output chan<- importer.QueryChunk,
) (err error) {
	e, err := buildImportQueryExecutor(ctx, sctx, q, importSQL, columnCnt, memQuota)
	if err != nil {
		return err
	}
	// Some executors only stop on the kill signal of the session.
	stop := context.AfterFunc(ctx, func() {
		sctx.GetSessionVars().SQLKiller.SendKillSignal(sqlkiller.QueryInterrupted)
	})
	defer stop()
	defer func() {
		if closeErr := exec.Close(e); err == nil {
			err = closeErr
		}
	}()
	if err := exec.Open(ctx, e); err != nil {
		return err
	}

	return sendQueryChunks(ctx, e, output)
}

// sendQueryChunks sends the rows of e to output in chunks, which the encoders
// own after receiving them.
func sendQueryChunks(ctx context.Context, e exec.Executor, output chan<- importer.QueryChunk) error {
	fields := e.RetFieldTypes()
	var rowID int64
	chk := exec.NewFirstChunk(e)
	for {
		if err := exec.Next(ctx, e, chk); err != nil {
			return err
		}
		if chk.NumRows() == 0 {
			return nil
		}
		select {
		case output <- importer.QueryChunk{Fields: fields, Chk: chk, RowIDOffset: rowID}:
			rowID += int64(chk.NumRows())
			chk = chunk.Renew(chk, e.MaxChunkSize())
		case <-ctx.Done():
			return context.Cause(ctx)
		}
	}
}

// prepareImportQuery prepares sctx to run the SELECT of an import query at
// q.ReadTS, and returns the info schema that holds only the source tables at
// q.ReadTS and the SELECT to run.
func prepareImportQuery(
	ctx context.Context, sctx sessionctx.Context,
	q *importer.QuerySource, importSQL string,
) (infoschema.InfoSchema, ast.StmtNode, error) {
	vars := sctx.GetSessionVars()
	if err := q.RestoreStates(ctx, sctx); err != nil {
		return nil, nil, err
	}
	if kerneltype.IsNextGen() {
		// Optimization can execute uncorrelated subqueries and cache their DistSQL
		// context, so select the execution group before compilation starts.
		vars.SetResourceGroupName(resourcegroup.DefaultResourceGroupName)
	}
	// Without a statistics provider, this worker uses static partition pruning.
	vars.PartitionPruneMode.Store("static")
	vars.InMViewMaintenance = q.InMViewMaintenance
	vars.InRestrictedSQL = true
	vars.InternalSQLScanUserTable = false
	vars.RequestSourceType = kv.InternalDistTask
	is, err := q.BuildMinimalInfoSchema(sctx.GetStore(), sctx.GetLatestInfoSchema().(infoschema.InfoSchema))
	if err != nil {
		return nil, nil, err
	}
	importStmt, err := importer.ParseImportQuery(sctx, importSQL)
	if err != nil {
		return nil, nil, err
	}
	if q.InMViewMaintenance {
		// The reduced schema and the historical data snapshot cannot supply the
		// tenant's current policy state. Read it before entering that snapshot.
		if err = checkImportQueryMaskingPolicies(ctx, sctx, q, is, importStmt.Select); err != nil {
			return nil, nil, err
		}
	}
	// Reset with the IMPORT INTO statement, so the SELECT is evaluated under the
	// same statement flags as classic IMPORT INTO.
	if err := ResetContextOfStmt(sctx, importStmt); err != nil {
		return nil, nil, err
	}
	// The statement reads the minimal info schema through the provider. The
	// InfoCache of the session is kept, so the few debug builtin functions that
	// read the latest schema, such as TIDB_ENCODE_RECORD_KEY, see the latest
	// schema of the runtime instead of the source tables at q.ReadTS.
	if err := sessiontxn.GetTxnManager(sctx).EnterNewTxn(
		ctx, &sessiontxn.EnterNewTxnRequest{
			Type:     sessiontxn.EnterNewTxnWithReplaceProvider,
			Provider: staleread.NewStalenessTxnContextProvider(sctx, q.ReadTS, is),
		},
	); err != nil {
		return nil, nil, err
	}
	vars.SnapshotTS = q.ReadTS
	vars.SnapshotInfoschema = is
	return is, importStmt.Select.(ast.StmtNode), nil
}

func checkImportQueryMaskingPolicies(
	ctx context.Context, sctx sessionctx.Context, q *importer.QuerySource, is infoschema.InfoSchema, node ast.ResultSetNode,
) error {
	if len(q.Tables) == 0 {
		return nil
	}
	// MV definitions have a single source. Internal imports with other SELECT
	// shapes can still run, with policy checks covering all captured columns.
	var selectStmt *ast.SelectStmt
	if sel, ok := node.(*ast.SelectStmt); ok && sel.With == nil && len(q.Tables) == 1 {
		if _, _, err := mviewutil.SingleSelectSource(sel); err == nil {
			selectStmt = sel
		}
	}
	ctx = kv.WithInternalSourceType(ctx, kv.InternalDistTask)
	reader := meta.NewReader(sctx.GetStore().GetSnapshot(kv.NewVersion(q.ReadTS)))
	for _, src := range q.Tables {
		schema, schemaOK := is.SchemaByID(src.DBID)
		tbl, tableOK := is.TableByID(ctx, src.ID)
		if !schemaOK || !tableOK {
			return errors.New("materialized view import is missing captured source metadata")
		}
		deps, err := mviewutil.TableColumnDependencies(schema.Name, selectStmt, tbl.Meta(), func(id int64) (*model.TableInfo, error) {
			return reader.GetTable(src.DBID, id)
		})
		if err != nil {
			return err
		}
		if err := deps.CheckMaskingPolicies(ctx, sctx.GetSQLExecutor()); err != nil {
			return err
		}
	}
	return nil
}

func buildImportQueryExecutor(
	ctx context.Context, sctx sessionctx.Context,
	q *importer.QuerySource, importSQL string, columnCnt int, memQuota int64,
) (exec.Executor, error) {
	is, node, err := prepareImportQuery(ctx, sctx, q, importSQL)
	if err != nil {
		return nil, err
	}
	stmt, err := (&Compiler{Ctx: sctx}).Compile(ctx, node)
	if err != nil {
		return nil, err
	}
	// Apply the quota after compilation, which may apply SET_VAR(tidb_mem_quota_query) hint.
	vars := sctx.GetSessionVars()
	if kerneltype.IsNextGen() {
		// Compilation may apply a RESOURCE_GROUP hint from the captured SELECT.
		vars.StmtCtx.ResourceGroupName = resourcegroup.DefaultResourceGroupName
	}
	vars.MemQuotaQuery = memQuota
	vars.MemTracker.SetBytesLimit(memQuota)
	p, ok := stmt.Plan.(base.PhysicalPlan)
	if !ok {
		return nil, errors.New("import query did not produce a physical SELECT plan")
	}
	if p.Schema().Len() != columnCnt {
		return nil, errors.Errorf("import query returns %d columns, but the target expects %d", p.Schema().Len(), columnCnt)
	}
	failpoint.InjectCall("afterImportQueryOptimize", p)
	b := newExecutorBuilder(ctx, sctx, is, nil)
	e := b.build(p)
	if b.err != nil {
		return nil, b.err
	}
	return e, nil
}

// PlanImportQueryForTest plans the SELECT of the IMPORT INTO statement sql in
// sctx like the statement does, so that CaptureQuerySource can capture it.
func PlanImportQueryForTest(sctx sessionctx.Context, sql string) error {
	stmt, err := importer.ParseImportQuery(sctx, sql)
	if err != nil {
		return err
	}
	// Each statement starts with no related tables.
	clear(sctx.GetSessionVars().StmtCtx.RelatedTableIDs)
	// Preprocess the IMPORT INTO statement as it is, then plan its SELECT.
	stmtW := resolve.NewNodeW(stmt)
	ret := &plannercore.PreprocessorReturn{}
	if err := plannercore.Preprocess(context.Background(), sctx, stmtW,
		plannercore.WithPreprocessorReturn(ret), plannercore.InitTxnContextProvider); err != nil {
		return err
	}
	_, err = plannercore.BuildLogicalPlanForTest(context.Background(), sctx,
		resolve.NewNodeWWithCtx(stmt.Select.(ast.StmtNode), stmtW.GetResolveContext()), ret.InfoSchema)
	return err
}
