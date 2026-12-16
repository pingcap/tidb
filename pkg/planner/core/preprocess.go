// Copyright 2015 PingCAP, Inc.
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

package core

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/bindinfo"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/autoid"
	"github.com/pingcap/tidb/pkg/meta/masking"
	"github.com/pingcap/tidb/pkg/meta/metadef"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/format"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
	"github.com/pingcap/tidb/pkg/planner/core/resolve"
	"github.com/pingcap/tidb/pkg/privilege"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/sessiontxn"
	"github.com/pingcap/tidb/pkg/sessiontxn/staleread"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/table/temptable"
	"github.com/pingcap/tidb/pkg/types"
	driver "github.com/pingcap/tidb/pkg/types/parser_driver"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
	"github.com/pingcap/tidb/pkg/util/domainutil"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/tracing"
	"go.uber.org/zap"
)

// PreprocessOpt presents optional parameters to `Preprocess` method.
type PreprocessOpt func(*preprocessor)

// InPrepare is a PreprocessOpt that indicates preprocess is executing under prepare statement.
func InPrepare(p *preprocessor) {
	p.flag |= inPrepare
}

// InTxnRetry is a PreprocessOpt that indicates preprocess is executing under transaction retry.
func InTxnRetry(p *preprocessor) {
	p.flag |= inTxnRetry
}

// InitTxnContextProvider is a PreprocessOpt that indicates preprocess should init transaction's context
func InitTxnContextProvider(p *preprocessor) {
	p.flag |= initTxnContextProvider
}

// WithPreprocessorReturn returns a PreprocessOpt to initialize the PreprocessorReturn.
func WithPreprocessorReturn(ret *PreprocessorReturn) PreprocessOpt {
	return func(p *preprocessor) {
		p.PreprocessorReturn = ret
	}
}

// useProvidedInfoSchemaAsIs keeps table resolution on the infoschema selected
// by the caller instead of upgrading table metadata through MDL.
func useProvidedInfoSchemaAsIs(p *preprocessor) {
	p.useInfoSchemaAsIs = true
}

// TryAddExtraLimit trys to add an extra limit for SELECT or UNION statement when sql_select_limit is set.
func TryAddExtraLimit(ctx sessionctx.Context, node ast.StmtNode) ast.StmtNode {
	if ctx.GetSessionVars().SelectLimit == math.MaxUint64 || ctx.GetSessionVars().InRestrictedSQL {
		return node
	}
	if explain, ok := node.(*ast.ExplainStmt); ok {
		explain.Stmt = TryAddExtraLimit(ctx, explain.Stmt)
		return explain
	} else if sel, ok := node.(*ast.SelectStmt); ok {
		if sel.Limit != nil || sel.SelectIntoOpt != nil {
			return node
		}
		newSel := *sel
		newSel.Limit = &ast.Limit{
			Count: ast.NewValueExpr(ctx.GetSessionVars().SelectLimit, "", ""),
		}
		return &newSel
	} else if show, ok := node.(*ast.ShowStmt); ok {
		// Only when Limit is nil, for Show stmt Limit should always nil when be here,
		// and the show STMT's behavior should consist with MySQL does.
		if show.Limit != nil || !show.NeedLimitRSRow() {
			return node
		}
		newShow := *show
		newShow.Limit = &ast.Limit{
			Count: ast.NewValueExpr(ctx.GetSessionVars().SelectLimit, "", ""),
		}
		return &newShow
	} else if setOprStmt, ok := node.(*ast.SetOprStmt); ok {
		if setOprStmt.Limit != nil {
			return node
		}
		newSetOpr := *setOprStmt
		newSetOpr.Limit = &ast.Limit{
			Count: ast.NewValueExpr(ctx.GetSessionVars().SelectLimit, "", ""),
		}
		return &newSetOpr
	}
	return node
}

// Preprocess resolves table names of the node, and checks some statements' validation.
// preprocessReturn used to extract the infoschema for the tableName and the timestamp from the asof clause.
func Preprocess(ctx context.Context, sctx sessionctx.Context, node *resolve.NodeW, preprocessOpt ...PreprocessOpt) error {
	defer tracing.StartRegion(ctx, "planner.Preprocess").End()
	if execStmt, ok := node.Node.(*ast.ExecuteStmt); ok && len(execStmt.UsingVars) == 0 {
		var fast preprocessor
		fast.ctx = ctx
		fast.sctx = sctx
		fast.resolveCtx = node.GetResolveContext()
		for _, optFn := range preprocessOpt {
			optFn(&fast)
		}
		if fast.PreprocessorReturn == nil {
			fast.PreprocessorReturn = &PreprocessorReturn{}
		}
		if tryPreprocessFastExecute(&fast, execStmt) {
			return nil
		}
	}
	return preprocessSlow(ctx, sctx, node, nil, 0, preprocessOpt)
}

// PreprocessCompile runs Preprocess with InitTxnContextProvider and returns
// PreprocessorReturn by value, avoiding closure, slice, and struct heap allocations on hot paths.
func PreprocessCompile(ctx context.Context, sctx sessionctx.Context, node *resolve.NodeW) (PreprocessorReturn, error) {
	defer tracing.StartRegion(ctx, "planner.Preprocess").End()
	if execStmt, ok := node.Node.(*ast.ExecuteStmt); ok && len(execStmt.UsingVars) == 0 {
		if prepared, err := GetPreparedStmt(execStmt, sctx.GetSessionVars()); err == nil {
			vars := sctx.GetSessionVars()
			if prepared.SnapshotTSEvaluator == nil && !vars.TxnCtx.IsStaleness &&
				(vars.InTxn() || (vars.TxnReadTS.UseTxnReadTS() == 0 && vars.ReadStaleness == 0 && (!vars.EnableExternalTSRead || vars.InRestrictedSQL))) {
				var ret PreprocessorReturn
				ret.InfoSchema = sessiontxn.GetTxnManager(sctx).GetTxnInfoSchema()
				sctx.GetPlanCtx().SetReadonlyUserVarMap(nil)
				return ret, nil
			}
		}
	}
	var ret PreprocessorReturn
	err := preprocessSlow(ctx, sctx, node, &ret, initTxnContextProvider, nil)
	return ret, err
}

func tryPreprocessFastExecute(fast *preprocessor, execStmt *ast.ExecuteStmt) bool {
	if fast.flag&inPrepare == 0 && !fast.useInfoSchemaAsIs && fast.readOnlyDefaultDB == "" {
		if prepared, err := GetPreparedStmt(execStmt, fast.sctx.GetSessionVars()); err == nil {
			vars := fast.sctx.GetSessionVars()
			if prepared.SnapshotTSEvaluator == nil && !vars.TxnCtx.IsStaleness &&
				(vars.InTxn() || (vars.TxnReadTS.UseTxnReadTS() == 0 && vars.ReadStaleness == 0 && (!vars.EnableExternalTSRead || vars.InRestrictedSQL))) {
				fast.ensureInfoSchema()
				fast.sctx.GetPlanCtx().SetReadonlyUserVarMap(nil)
				return true
			}
		}
	}
	return false
}

func preprocessSlow(ctx context.Context, sctx sessionctx.Context, node *resolve.NodeW, ret *PreprocessorReturn, flag preprocessorFlag, preprocessOpt []PreprocessOpt) error {
	v := preprocessor{
		ctx:                ctx,
		sctx:               sctx,
		flag:               flag,
		PreprocessorReturn: ret,
		tableAliasInJoin:   make([]map[tableAliasKey]string, 0),
		preprocessWith:     &preprocessWith{cteCanUsed: make([]string, 0), cteBeforeOffset: make([]int, 0)},
		lockSelectCtxStack: make([]lockSelectCtx, 0),
		staleReadProcessor: staleread.NewStaleReadProcessor(ctx, sctx),
		varsMutable:        make(map[string]struct{}),
		varsReadonly:       make(map[string]struct{}),
		resolveCtx:         node.GetResolveContext(),
	}
	for _, optFn := range preprocessOpt {
		optFn(&v)
	}
	// PreprocessorReturn must be non-nil before preprocessing
	if v.PreprocessorReturn == nil {
		v.PreprocessorReturn = &PreprocessorReturn{}
	}
	preprocessSQLCalcFoundRows(node.Node, &v)
	// InfoSchema must be non-nil after preprocessing
	v.ensureInfoSchema()
	sctx.GetPlanCtx().SetReadonlyUserVarMap(v.varsReadonly)
	if len(v.varsReadonly) > 0 {
		sctx.GetSessionVars().StmtCtx.SetSkipPlanCache("read-only variables are used")
	}
	return errors.Trace(v.err)
}

type preprocessorFlag uint64

const (
	// inPrepare is set when visiting in prepare statement.
	inPrepare preprocessorFlag = 1 << iota
	// inTxnRetry is set when visiting in transaction retry.
	inTxnRetry
	// inCreateOrDropTable is set when visiting create/drop table/view/sequence,
	// rename table, complete out-of-place materialized view refresh, alter table add
	// foreign key, alter table in prepare stmt, and BR restore.
	// TODO need a better name to clarify it's meaning
	inCreateOrDropTable
	// parentIsJoin is set when visiting node's parent is join.
	parentIsJoin
	// inRepairTable is set when visiting a repair table statement.
	inRepairTable
	// inSequenceFunction is set when visiting a sequence function.
	// This flag indicates the tableName in these function should be checked as sequence object.
	inSequenceFunction
	// initTxnContextProvider is set when we should init txn context in preprocess
	initTxnContextProvider
	// inImportInto is set when visiting an import into statement.
	inImportInto
	// inAnalyze is set when visiting an analyze statement.
	inAnalyze
)

// PreprocessorReturn is used to retain information obtained in the preprocessor.
type PreprocessorReturn struct {
	initedLastSnapshotTS bool
	IsStaleness          bool
	SnapshotTSEvaluator  func(context.Context, sessionctx.Context) (uint64, error)
	// LastSnapshotTS is the last evaluated snapshotTS if any
	// otherwise it defaults to zero
	LastSnapshotTS uint64
	InfoSchema     infoschema.InfoSchema
}

// preprocessWith is used to record info from WITH statements like CTE name.
type preprocessWith struct {
	cteCanUsed      []string
	cteBeforeOffset []int
	// A stack is implemented using a two-dimensional array.
	// Each layer stores the cteList of the current query block.
	// For example:
	// Query: with cte1 as (with cte2 as (select * from t) select * from cte2) select * from cte1;
	// Query Block1: select * from t
	// cteStack: [[cte1],[cte2]] (when withClause is null, the cteStack will not be appended)
	// Query Block2: with cte2 as (xxx) select * from cte2
	// cteStack: [[cte1],[cte2]]
	// Query Block3: with cte1 as (xxx) select * from cte1;
	// cteStack: [[cte1]]
	// ** Only the cteStack of SelectStmt and SetOprStmt will be set. **
	cteStack [][]*ast.CommonTableExpression
}

func (pw *preprocessWith) UpdateCTEConsumerCount(tableName string) {
	// must search from the back to the front (from the inner layer to the outer layer)
	// For example:
	// Query: with cte1 as (with cte1 as (select * from t) select * from cte1) select * from cte1;
	// cteStack: [[cte1: outer, consumerCount=1], [cte1: inner, consumerCount=1]]
	for i := len(pw.cteStack) - 1; i >= 0; i-- {
		for _, cte := range pw.cteStack[i] {
			if cte.Name.L == tableName {
				cte.ConsumerCount++
				return
			}
		}
	}
}

// preprocessor is an ast.InPlaceVisitor that preprocesses
// ast Nodes parsed from parser.
type preprocessor struct {
	ctx    context.Context
	sctx   sessionctx.Context
	flag   preprocessorFlag
	stmtTp byte
	showTp ast.ShowStmtType

	// tableAliasInJoin is a stack that keeps the table alias names for joins.
	// len(tableAliasInJoin) may bigger than 1 because the left/right child of join may be subquery that contains `JOIN`
	tableAliasInJoin []map[tableAliasKey]string
	preprocessWith   *preprocessWith

	// lockSelectCtxStack tracks lock-clause resolution state for each SELECT. Each level keeps both
	// the LockInfo TableName nodes that should skip normal preprocess resolution and the FROM-clause
	// table references collected during traversal for later lock-target binding.
	lockSelectCtxStack []lockSelectCtx

	staleReadProcessor staleread.Processor

	varsMutable  map[string]struct{}
	varsReadonly map[string]struct{}

	// values that may be returned
	*PreprocessorReturn
	err error

	resolveCtx *resolve.Context

	// Skip sequence name resolution in unsupported masking expressions. DDL
	// validation rejects them after the implicit commit.
	skipMaskingPolicyExpr ast.ExprNode

	// useInfoSchemaAsIs keeps table resolution on the infoschema selected by the
	// caller, instead of upgrading table metadata to the latest domain schema.
	useInfoSchemaAsIs bool
	// readOnlyDefaultDB preserves PREPARE's binding for multi-delete targets.
	readOnlyDefaultDB          string
	sawLocalTempReadOnlyTarget bool
}

type tableSourceCollector struct {
	tableName []*ast.TableName
}

func (t *tableSourceCollector) Enter(in ast.Node) (out ast.Node, skipChildren bool) {
	if ts, ok := in.(*ast.TableSource); ok {
		if tblName, ok := ts.Source.(*ast.TableName); ok {
			t.tableName = append(t.tableName, tblName)
		}
	}
	return in, false
}

func (*tableSourceCollector) Leave(in ast.Node) (out ast.Node, ok bool) {
	return in, true
}

func getAllDBNames(node *ast.TableRefsClause) []ast.CIStr {
	if node == nil {
		return nil
	}
	dbNames := make([]ast.CIStr, 0)
	collector := tableSourceCollector{
		tableName: make([]*ast.TableName, 0),
	}
	node.Accept(&collector)

	for _, tblName := range collector.tableName {
		dbNames = append(dbNames, tblName.Schema)
	}
	return dbNames
}

// resolveUpdatableTables collects updatable table names and registers synthesized
// alias table names in resolveCtx.
func (p *preprocessor) resolveUpdatableTables(node *ast.TableRefsClause) []*ast.TableName {
	if node == nil {
		return nil
	}
	resolver := &updatableTableListResolver{resolveCtx: p.resolveCtx}
	ast.Walk(node, resolver)
	return resolver.updatableTableList
}

func (p *preprocessor) schemasForMatchingTables(
	tables []*ast.TableName,
	match func(*ast.TableName, *resolve.TableNameW) bool,
) []ast.CIStr {
	dbNames := make([]ast.CIStr, 0, 1)
	for _, tbl := range tables {
		tblW := p.resolveCtx.GetTableName(tbl)
		if tblW == nil || tblW.DBInfo == nil || !match(tbl, tblW) {
			continue
		}
		dbNames = append(dbNames, tblW.DBInfo.Name)
		p.checkLocalTemporaryTableReadOnly(tblW)
	}
	return dbNames
}

func (p *preprocessor) checkLocalTemporaryTableReadOnly(tbl *resolve.TableNameW) {
	if tbl == nil || tbl.DBInfo == nil || tbl.TableInfo == nil || tbl.TableInfo.TempTableType != model.TempTableLocal {
		return
	}
	p.sawLocalTempReadOnlyTarget = true
	// Local tables are not protected by MDL or database transaction draining.
	// A write must therefore use the current flag even in an older transaction.
	db, exists := p.sctx.GetLatestISWithoutSessExt().SchemaByName(tbl.DBInfo.Name)
	if exists && db.ReadOnly && !privilege.CanWriteReadOnlySchema(p.sctx, db.Name.L) {
		p.err = infoschema.ErrSchemaInReadOnlyMode.GenWithStackByArgs(db.Name.O)
	}
}

func (p *preprocessor) checkLocalTemporaryWriteTargets(refs *ast.TableRefsClause) {
	if refs == nil {
		return
	}
	collector := &tableSourceCollector{}
	refs.Accept(collector)
	for _, name := range collector.tableName {
		p.checkLocalTemporaryTableReadOnly(p.resolveCtx.GetTableName(name))
	}
}

func updateAssignmentTargetsTable(tableInfo *model.TableInfo, columnName string) bool {
	if columnName == model.ExtraHandleName.L {
		// _tidb_rowid is a synthesized handle rather than a public column and is
		// only assignable when the table uses an implicit row ID.
		return !tableInfo.PKIsHandle && !tableInfo.IsCommonHandle
	}
	for _, column := range tableInfo.Columns {
		if column.State == model.StatePublic && column.Name.L == columnName {
			return true
		}
	}
	return false
}

func (p *preprocessor) extractUpdateSchemas(node *ast.UpdateStmt) []ast.CIStr {
	dbNames := make([]ast.CIStr, 0, len(node.List))
	tables := p.resolveUpdatableTables(node.TableRefs)
	for _, assignment := range node.List {
		column := assignment.Column
		if column.Schema.L != "" {
			dbNames = append(dbNames, column.Schema)
			for _, tbl := range tables {
				resolved := p.resolveCtx.GetTableName(tbl)
				if resolved != nil && resolved.DBInfo != nil && resolved.DBInfo.Name.L == column.Schema.L &&
					(column.Table.L == "" || column.Table.L == tbl.Name.L) {
					p.checkLocalTemporaryTableReadOnly(resolved)
				}
			}
			continue
		}

		// Check every matching schema so name-resolution ambiguity cannot bypass
		// the read-only guard. The planner reports invalid ambiguous assignments later.
		dbNames = append(dbNames, p.schemasForMatchingTables(tables, func(tbl *ast.TableName, tblW *resolve.TableNameW) bool {
			if tblW.TableInfo == nil || !updateAssignmentTargetsTable(tblW.TableInfo, column.Name.L) {
				return false
			}
			return column.Table.L == "" || column.Table.L == tbl.Name.L
		})...)
	}
	return dbNames
}

func (p *preprocessor) extractMultiDeleteSchemas(node *ast.DeleteStmt) []ast.CIStr {
	dbNames := make([]ast.CIStr, 0, len(node.Tables.Tables))
	defaultDB := p.sctx.GetSessionVars().CurrentDB
	if p.readOnlyDefaultDB != "" {
		defaultDB = p.readOnlyDefaultDB
	}
	updatableList := make(map[string]bool)
	tableNameByKey := make(map[string]*ast.TableName)
	collectTableName(node.TableRefs.TableRefs, &updatableList, &tableNameByKey)
	for _, target := range node.Tables.Tables {
		tbl, canUpdate, foundMatch := resolveMultiDeleteTarget(
			target,
			defaultDB,
			updatableList,
			tableNameByKey,
		)
		if !foundMatch || !canUpdate {
			// The planner reports the corresponding unknown or non-updatable table error.
			continue
		}
		tblW := p.resolveCtx.GetTableName(tbl)
		if tblW != nil && tblW.DBInfo != nil {
			dbNames = append(dbNames, tblW.DBInfo.Name)
			p.checkLocalTemporaryTableReadOnly(tblW)
		}
	}
	return dbNames
}

// mayHaveSchemaReadOnlyTarget reports whether extractSchema can return a schema
// for the node. The answer depends only on the node itself, never on the
// session, so it stays valid for every execution of a prepared statement.
// extractSchema returns early for any other node: a statement kind added there
// has to be added here as well.
func mayHaveSchemaReadOnlyTarget(in ast.Node) bool {
	switch node := in.(type) {
	case *ast.SelectStmt:
		// Whether a lock clause writes depends on its type and on the session.
		return node.LockInfo != nil
	case *ast.CreateTableStmt, *ast.CreateViewStmt, *ast.CreateMaterializedViewStmt,
		*ast.CreateMaterializedViewLogStmt, *ast.DropMaterializedViewStmt, *ast.DropMaterializedViewLogStmt,
		*ast.AlterMaterializedViewLogStmt, *ast.AlterMaterializedViewStmt, *ast.RefreshMaterializedViewStmt,
		*ast.PurgeMaterializedViewLogStmt, *ast.AdminStmt, *ast.DropTableStmt, *ast.RenameTableStmt,
		*ast.AlterDatabaseStmt, *ast.DropDatabaseStmt, *ast.CreateIndexStmt, *ast.AlterTableStmt,
		*ast.ImportIntoStmt, *ast.TruncateTableStmt, *ast.DropIndexStmt, *ast.LoadDataStmt,
		*ast.CreateSequenceStmt, *ast.AlterSequenceStmt, *ast.DropSequenceStmt,
		*ast.InsertStmt, *ast.DeleteStmt, *ast.UpdateStmt:
		return true
	}
	return false
}

// schemaReadOnlyTargetFinder looks for a node that may need a read-only check.
type schemaReadOnlyTargetFinder struct {
	found bool
}

func (f *schemaReadOnlyTargetFinder) Enter(in ast.Node) bool {
	f.found = f.found || mayHaveSchemaReadOnlyTarget(in)
	return f.found
}

func (f *schemaReadOnlyTargetFinder) Leave(ast.Node) bool { return !f.found }

// stmtMayHaveSchemaReadOnlyTarget reports whether any node of the statement may
// need a database read-only check.
func stmtMayHaveSchemaReadOnlyTarget(stmt ast.Node) bool {
	finder := &schemaReadOnlyTargetFinder{}
	ast.Walk(stmt, finder)
	return finder.found
}

// extractSchema extracts the schemas modified by the statement for database read-only checks.
func (p *preprocessor) extractSchema(in ast.Node) []ast.CIStr {
	// This runs for every node of every statement: return before allocating.
	if !mayHaveSchemaReadOnlyTarget(in) {
		return nil
	}
	dbNames := make([]ast.CIStr, 0, 1)

	switch node := in.(type) {
	case *ast.CreateTableStmt:
		dbNames = append(dbNames, node.Table.Schema)
	case *ast.CreateViewStmt:
		dbNames = append(dbNames, node.ViewName.Schema)
	case *ast.CreateMaterializedViewStmt:
		dbNames = append(dbNames, node.ViewName.Schema)
	case *ast.CreateMaterializedViewLogStmt:
		dbNames = append(dbNames, node.Table.Schema)
	case *ast.DropMaterializedViewStmt:
		dbNames = append(dbNames, node.ViewName.Schema)
	case *ast.DropMaterializedViewLogStmt:
		dbNames = append(dbNames, node.Table.Schema)
	case *ast.AlterMaterializedViewLogStmt:
		dbNames = append(dbNames, node.Table.Schema)
	case *ast.AlterMaterializedViewStmt:
		dbNames = append(dbNames, node.ViewName.Schema)
	case *ast.RefreshMaterializedViewStmt:
		dbNames = append(dbNames, node.ViewName.Schema)
	case *ast.PurgeMaterializedViewLogStmt:
		dbNames = append(dbNames, node.Table.Schema)
	case *ast.AdminStmt:
		if node.Tp == ast.AdminRecoverIndex || node.Tp == ast.AdminCleanupIndex {
			for _, tbl := range node.Tables {
				dbNames = append(dbNames, tbl.Schema)
			}
		}
	case *ast.DropTableStmt:
		for _, tbl := range node.Tables {
			dbNames = append(dbNames, tbl.Schema)
		}
	case *ast.RenameTableStmt:
		for _, tbl := range node.TableToTables {
			dbNames = append(dbNames, tbl.OldTable.Schema)
			dbNames = append(dbNames, tbl.NewTable.Schema)
		}
	case *ast.AlterDatabaseStmt:
		dbName := node.Name
		if node.AlterDefaultDatabase {
			// buildDDL writes the resolved CurrentDB back to Name, so a prepared
			// AST may retain the database used by an earlier plan build.
			dbName = ast.NewCIStr(p.sctx.GetSessionVars().CurrentDB)
		}
		for _, opt := range node.Options {
			// Allow changing READ ONLY itself so a read-only database can be
			// switched back to writable.
			if opt.Tp != ast.DatabaseOptionReadOnly {
				dbNames = append(dbNames, dbName)
			}
		}
	case *ast.DropDatabaseStmt:
		dbNames = append(dbNames, node.Name)
	case *ast.CreateIndexStmt:
		dbNames = append(dbNames, node.Table.Schema)
	case *ast.AlterTableStmt:
		dbNames = append(dbNames, node.Table.Schema)
		for _, spec := range node.Specs {
			if spec.NewTable != nil {
				dbNames = append(dbNames, spec.NewTable.Schema)
			}
		}
	case *ast.ImportIntoStmt:
		// An in-flight physical import may keep writing after a later read-only
		// transition succeeds. This is expected behavior in the current version:
		// read-only mode is checked only at statement entry. This behavior may
		// change in future versions.
		dbNames = append(dbNames, node.Table.Schema)
	case *ast.TruncateTableStmt:
		dbNames = append(dbNames, node.Table.Schema)
	case *ast.DropIndexStmt:
		dbNames = append(dbNames, node.Table.Schema)
	case *ast.LoadDataStmt:
		p.checkLocalTemporaryTableReadOnly(p.resolveCtx.GetTableName(node.Table))
		dbNames = append(dbNames, node.Table.Schema)
	case *ast.CreateSequenceStmt:
		dbNames = append(dbNames, node.Name.Schema)
	case *ast.AlterSequenceStmt:
		dbNames = append(dbNames, node.Name.Schema)
	case *ast.DropSequenceStmt:
		for _, sequence := range node.Sequences {
			dbNames = append(dbNames, sequence.Schema)
		}
	case *ast.InsertStmt:
		p.checkLocalTemporaryWriteTargets(node.Table)
		dbNames = append(dbNames, getAllDBNames(node.Table)...)
	case *ast.DeleteStmt:
		if node.Tables != nil {
			dbNames = append(dbNames, p.extractMultiDeleteSchemas(node)...)
		} else {
			// single table delete statement
			p.checkLocalTemporaryWriteTargets(node.TableRefs)
			dbNames = append(dbNames, getAllDBNames(node.TableRefs)...)
		}
	case *ast.UpdateStmt:
		dbNames = append(dbNames, p.extractUpdateSchemas(node)...)
	case *ast.SelectStmt:
		if node.LockInfo != nil {
			if logicalop.IsSelectForUpdateLockType(node.LockInfo.LockType) ||
				(logicalop.IsSelectForShareLockType(node.LockInfo.LockType) && p.sctx.GetSessionVars().SharedLockPromotion) {
				allTables := func(*ast.TableName, *resolve.TableNameW) bool { return true }
				dbNames = append(dbNames, p.schemasForMatchingTables(node.LockInfo.Tables, allTables)...)
				if len(dbNames) == 0 {
					// No OF clause, or only CTE targets: the executor locks all
					// direct tables in this query block. Inner SELECTs check their
					// own locks; their read sources are not outer lock targets.
					dbNames = append(dbNames, p.schemasForMatchingTables(p.resolveUpdatableTables(node.From), allTables)...)
				}
			}
		}
	}
	return dbNames
}

func (p *preprocessor) checkSchemaReadOnlyInStmt(in ast.Node) {
	dbNames := p.extractSchema(in)
	for _, dbName := range dbNames {
		p.checkSchemaReadOnly(dbName)
	}
}

// schemaReadOnlyChecker rechecks session-dependent permissions without repeating
// name resolution or mutating the prepared statement's other preprocessing state.
type schemaReadOnlyChecker struct {
	*preprocessor
	collectDBs   bool
	collectedDBs []ast.CIStr
	uncacheable  bool
}

func (*schemaReadOnlyChecker) Enter(ast.Node) bool { return false }

func (c *schemaReadOnlyChecker) Leave(in ast.Node) bool {
	if c.collectDBs && !c.uncacheable {
		switch node := in.(type) {
		case *ast.AlterDatabaseStmt:
			if node.AlterDefaultDatabase {
				c.uncacheable = true
			}
		case *ast.SelectStmt:
			if node.LockInfo != nil && logicalop.IsSelectForShareLockType(node.LockInfo.LockType) {
				c.uncacheable = true
			}
		case *ast.DeleteStmt:
			if node.Tables != nil && c.readOnlyDefaultDB == "" {
				c.uncacheable = true
			}
		}
	}
	dbNames := c.extractSchema(in)
	if c.sawLocalTempReadOnlyTarget {
		c.uncacheable = true
	}
	for _, dbName := range dbNames {
		if c.collectDBs && !c.uncacheable {
			exists := false
			for _, seen := range c.collectedDBs {
				if seen.L == dbName.L {
					exists = true
					break
				}
			}
			if !exists {
				c.collectedDBs = append(c.collectedDBs, dbName)
			}
		}
		c.checkSchemaReadOnly(dbName)
	}
	return c.err == nil
}

func checkSchemaReadOnlyWithIS(sctx sessionctx.Context, is infoschema.InfoSchema, dbName ast.CIStr) error {
	dbInfo, exists := is.SchemaByName(dbName)
	if exists && dbInfo.ReadOnly {
		// Accept an explicit replica-writer grant or a trusted operation's scoped
		// authorization. Internal or unauthenticated sessions alone stay blocked.
		if privilege.CanWriteReadOnlySchema(sctx, dbName.L) {
			return nil
		}
		return errors.Trace(infoschema.ErrSchemaInReadOnlyMode.GenWithStackByArgs(dbName.O))
	}
	return nil
}

func (p *preprocessor) checkSchemaReadOnly(dbName ast.CIStr) {
	if p.err != nil {
		return
	}
	p.err = checkSchemaReadOnlyWithIS(p.sctx, p.ensureInfoSchema(), dbName)
}

func (p *preprocessor) Enter(in ast.Node) bool {
	if in == p.skipMaskingPolicyExpr {
		return true
	}
	switch node := in.(type) {
	case *ast.AdminStmt:
		p.checkAdminCheckTableGrammar(node)
	case *ast.DeleteStmt:
		p.stmtTp = TypeDelete
	case *ast.SelectStmt:
		p.stmtTp = TypeSelect
		if node.With != nil {
			p.preprocessWith.cteStack = append(p.preprocessWith.cteStack, node.With.CTEs)
		}
		if p.err == nil {
			p.checkSelectNoopFuncs(node)
		}
		// ast.Walk visits FROM before LockInfo, so one per-SELECT context can collect FROM
		// table refs during traversal and later bind LockInfo targets without re-walking the FROM tree.
		p.pushLockSelectCtx(node)
	case *ast.SetOprStmt:
		if node.With != nil {
			p.preprocessWith.cteStack = append(p.preprocessWith.cteStack, node.With.CTEs)
		}
	case *ast.UpdateStmt:
		p.stmtTp = TypeUpdate
		p.err = checkCommitTSWrite(nil, node.List)
	case *ast.InsertStmt:
		p.stmtTp = TypeInsert
		// handle the insert table name imminently
		// insert into t with t ..., the insert can not see t here. We should hand it before the CTE statement
		p.handleTableName(node.Table.TableRefs.Left.(*ast.TableSource).Source.(*ast.TableName))
		if p.err == nil {
			p.err = checkCommitTSWrite(node.Columns, node.OnDuplicate)
		}
	case *ast.ExecuteStmt:
		p.stmtTp = TypeExecute
		p.resolveExecuteStmt(node)
	case *ast.CreateTableStmt:
		p.stmtTp = TypeCreate
		p.flag |= inCreateOrDropTable
		p.resolveCreateTableStmt(node)
		p.checkCreateTableGrammar(node)
	case *ast.CreateMaskingPolicyStmt:
		if masking.CheckExpressionSyntax(node.Expr) != nil {
			p.skipMaskingPolicyExpr = node.Expr
		}
	case *ast.CreateViewStmt:
		p.stmtTp = TypeCreate
		p.flag |= inCreateOrDropTable
		p.checkCreateViewGrammar(node)
		p.checkCreateViewWithSelectGrammar(node)
	case *ast.CreateMaterializedViewStmt:
		p.stmtTp = TypeCreate
		p.flag |= inCreateOrDropTable
	case *ast.CreateMaterializedViewLogStmt:
		p.stmtTp = TypeCreate
	case *ast.DropMaterializedViewStmt:
		p.stmtTp = TypeDrop
		p.flag |= inCreateOrDropTable
	case *ast.DropMaterializedViewLogStmt:
		p.stmtTp = TypeDrop
	case *ast.DropTableStmt:
		p.flag |= inCreateOrDropTable
		p.stmtTp = TypeDrop
		p.checkDropTableGrammar(node)
	case *ast.RenameTableStmt:
		p.stmtTp = TypeRename
		p.flag |= inCreateOrDropTable
		p.checkRenameTableGrammar(node)
	case *ast.CreateIndexStmt:
		// Used in CREATE INDEX ...
		p.stmtTp = TypeCreate
		if p.flag&inPrepare != 0 {
			p.flag |= inCreateOrDropTable
		}
		p.checkCreateIndexGrammar(node)
	case *ast.AlterTableStmt:
		p.stmtTp = TypeAlter
		if p.flag&inPrepare != 0 {
			p.flag |= inCreateOrDropTable
		}
		p.resolveAlterTableStmt(node)
		p.checkAlterTableGrammar(node)
	case *ast.AlterTableSpec:
		if node.MaskingPolicyExpr != nil && masking.CheckExpressionSyntax(node.MaskingPolicyExpr) != nil {
			p.skipMaskingPolicyExpr = node.MaskingPolicyExpr
		}
	case *ast.AlterMaterializedViewStmt:
		p.stmtTp = TypeAlter
		// ALTER MATERIALIZED VIEW validates its target during DDL handling; do not
		// register it as an ordinary table dependency during preprocessing.
		p.flag |= inCreateOrDropTable
	case *ast.AlterMaterializedViewLogStmt:
		p.stmtTp = TypeAlter
	case *ast.PurgeMaterializedViewLogStmt:
		p.stmtTp = TypeAlter
	case *ast.CompareMaterializedViewStmt:
		// Resolve the MV and its output table separately from historical data reads.
		p.flag |= inCreateOrDropTable
	case *ast.RefreshMaterializedViewStmt:
		if node.Type == ast.RefreshMaterializedViewTypeComplete &&
			node.CompleteType == ast.RefreshMaterializedViewCompleteTypeOutOfPlace {
			// Complete out-of-place refresh validates its target in the refresh
			// executor and manages cutover separately. Do not register the target as
			// a normal table dependency in the refresh session's MDL-related table set.
			p.flag |= inCreateOrDropTable
		}
	case *ast.CreateDatabaseStmt:
		p.stmtTp = TypeCreate
		p.checkCreateDatabaseGrammar(node)
	case *ast.AlterDatabaseStmt:
		p.stmtTp = TypeAlter
		p.checkAlterDatabaseGrammar(node)
	case *ast.DropDatabaseStmt:
		p.stmtTp = TypeDrop
		p.checkDropDatabaseGrammar(node)
	case *ast.ShowStmt:
		p.stmtTp = TypeShow
		p.showTp = node.Tp
		p.resolveShowStmt(node)
	case *ast.SetOprSelectList:
		if node.With != nil {
			p.preprocessWith.cteStack = append(p.preprocessWith.cteStack, node.With.CTEs)
		}
		p.checkSetOprSelectList(node)
	case *ast.DeleteTableList:
		p.stmtTp = TypeDelete
		return true
	case *ast.Join:
		p.checkNonUniqTableAlias(node)
	case *ast.CreateBindingStmt:
		p.stmtTp = TypeCreate
		if node.OriginNode != nil {
			// if node.PlanDigests is not empty, this binding will be created from history, the node.OriginNode and node.HintedNode should be nil
			EraseLastSemicolon(node.OriginNode)
			EraseLastSemicolon(node.HintedNode)
			p.checkBindGrammar(node.OriginNode, node.HintedNode, p.sctx.GetSessionVars().CurrentDB)
		}
		return true
	case *ast.DropBindingStmt:
		p.stmtTp = TypeDrop
		if node.OriginNode != nil {
			EraseLastSemicolon(node.OriginNode)
			if node.HintedNode != nil {
				EraseLastSemicolon(node.HintedNode)
				p.checkBindGrammar(node.OriginNode, node.HintedNode, p.sctx.GetSessionVars().CurrentDB)
			}
		}
		return true
	case *ast.RecoverTableStmt:
		// The specified table in recover table statement maybe already been dropped.
		// So skip check table name here, otherwise, recover table [table_name] syntax will return
		// table not exists error. But recover table statement is use to recover the dropped table. So skip children here.
		return true
	case *ast.FlashBackTableStmt:
		if len(node.NewName) > 0 {
			p.checkFlashbackTableGrammar(node)
		}
		return true
	case *ast.FlashBackDatabaseStmt:
		if len(node.NewName) > 0 {
			p.checkFlashbackDatabaseGrammar(node)
		}
		return true
	case *ast.RepairTableStmt:
		p.stmtTp = TypeRepair
		// The RepairTable should consist of the logic for creating tables and renaming tables.
		p.flag |= inRepairTable
		p.checkRepairTableGrammar(node)
	case *ast.ImportIntoStmt:
		p.stmtTp = TypeImportInto
		p.flag |= inImportInto
	case *ast.CreateSequenceStmt:
		p.stmtTp = TypeCreate
		p.flag |= inCreateOrDropTable
		p.resolveCreateSequenceStmt(node)
	case *ast.DropSequenceStmt:
		p.stmtTp = TypeDrop
		p.flag |= inCreateOrDropTable
		p.checkDropSequenceGrammar(node)
	case *ast.FuncCastExpr:
		p.checkFuncCastExpr(node)
	case *ast.JSONSumCrc32Expr:
		if node.Tp.ArrayType().GetType() == mysql.TypeGeometry {
			p.err = plannererrors.ErrNotSupportedYet.GenWithStackByArgs("spatial type casts")
		}
	case *ast.FuncCallExpr:
		if node.FnName.L == ast.NextVal || node.FnName.L == ast.LastVal || node.FnName.L == ast.SetVal {
			p.flag |= inSequenceFunction
		}
		// not support procedure right now.
		if node.Schema.L != "" {
			p.err = expression.ErrFunctionNotExists.GenWithStackByArgs("FUNCTION", node.Schema.L+"."+node.FnName.L)
		}
	case *ast.BRIEStmt:
		if node.Kind == ast.BRIEKindRestore {
			p.flag |= inCreateOrDropTable
		}
	case *ast.TableSource:
		isModeOracle := p.sctx.GetSessionVars().SQLMode&mysql.ModeOracle != 0
		_, isSelectStmt := node.Source.(*ast.SelectStmt)
		_, isSetOprStmt := node.Source.(*ast.SetOprStmt)
		if (isSelectStmt || isSetOprStmt) && !isModeOracle && len(node.AsName.L) == 0 {
			p.err = dbterror.ErrDerivedMustHaveAlias.GenWithStackByArgs()
		}
		if v, ok := node.Source.(*ast.TableName); ok && v.TableSample != nil {
			switch v.TableSample.SampleMethod {
			case ast.SampleMethodTypeTiDBRegion:
				if v.TableSample.Expr != nil || v.TableSample.RepeatableSeed != nil {
					p.err = expression.ErrInvalidTableSample.GenWithStackByArgs("REGIONS sampling does not support sample size or REPEATABLE")
				}
			default:
				p.err = expression.ErrInvalidTableSample.GenWithStackByArgs("Only supports REGIONS sampling method")
			}
		}
	case *ast.GroupByClause:
		p.checkGroupBy(node)
	case *ast.CommonTableExpression, *ast.SubqueryExpr:
		with := p.preprocessWith
		beforeOffset := len(with.cteCanUsed)
		with.cteBeforeOffset = append(with.cteBeforeOffset, beforeOffset)
		if cteNode, exist := node.(*ast.CommonTableExpression); exist {
			// Preprocess can run repeatedly on a prepared statement's AST after schema changes.
			// Recompute the consumer count instead of accumulating the result from an earlier run.
			cteNode.ConsumerCount = 0
			if cteNode.IsRecursive {
				with.cteCanUsed = append(with.cteCanUsed, cteNode.Name.L)
			}
		}
	case *ast.BeginStmt:
		// If the begin statement was like following:
		// start transaction read only as of timestamp ....
		// then we need set StmtCtx.IsStaleness as true in order to avoid take tso in PrepareTSFuture.
		if node.AsOf != nil {
			p.sctx.GetSessionVars().StmtCtx.IsStaleness = true
			p.IsStaleness = true
		} else if p.sctx.GetSessionVars().TxnReadTS.PeakTxnReadTS() > 0 {
			// If the begin statement was like following:
			// set transaction read only as of timestamp ...
			// begin
			// then we need set StmtCtx.IsStaleness as true in order to avoid take tso in PrepareTSFuture.
			p.sctx.GetSessionVars().StmtCtx.IsStaleness = true
			p.IsStaleness = true
		}
	case *ast.AnalyzeTableStmt:
		p.flag |= inAnalyze
	case *ast.VariableExpr:
		// Use lowercase for consistency with how user variables are stored (session.go) and
		// looked up in convertReadonlyVarToConst (builtin_other.go), which uses the lowercased
		// name from the GetVar expression. Otherwise @customerId vs @customerid would have
		// different plans: only the latter would be converted to constant for index range.
		nameLower := strings.ToLower(node.Name)
		if node.Value != nil {
			p.varsMutable[nameLower] = struct{}{}
			delete(p.varsReadonly, nameLower)
		} else if p.stmtTp == TypeSelect || p.stmtTp == TypeUpdate || p.stmtTp == TypeInsert || p.stmtTp == TypeDelete {
			// Only check variables in SELECT, UPDATE, INSERT, and DELETE statements.
			_, ok := p.varsMutable[nameLower]
			if !ok {
				p.varsReadonly[nameLower] = struct{}{}
			}
		}
	case *ast.Constraint:
		// Used in ALTER TABLE or CREATE TABLE
		p.checkConstraintGrammar(node)
	default:
		p.flag &= ^parentIsJoin
	}
	return p.err != nil
}

// checkCommitTSWrite checks the explicit write targets of INSERT and UPDATE.
func checkCommitTSWrite(columns []*ast.ColumnName, assignments []*ast.Assignment) error {
	checkCommitTSColumnFunc := func(col *ast.ColumnName) bool {
		return col.Name.L == model.ExtraCommitTSName.L
	}
	if slices.ContainsFunc(columns, checkCommitTSColumnFunc) || slices.ContainsFunc(assignments, func(assign *ast.Assignment) bool {
		return checkCommitTSColumnFunc(assign.Column)
	}) {
		return plannererrors.ErrInternal.GenWithStack("Usage of column name '%s' is not supported for now",
			model.ExtraCommitTSName.O)
	}
	return nil
}

// EraseLastSemicolon removes last semicolon of sql.
func EraseLastSemicolon(stmt ast.StmtNode) {
	sql := stmt.Text()
	if len(sql) > 0 && sql[len(sql)-1] == ';' {
		stmt.SetText(nil, sql[:len(sql)-1])
	}
}

// EraseLastSemicolonInSQL removes last semicolon of the SQL.
func EraseLastSemicolonInSQL(sql string) string {
	if len(sql) > 0 && sql[len(sql)-1] == ';' {
		return sql[:len(sql)-1]
	}
	return sql
}

const (
	// TypeInvalid for unexpected types.
	TypeInvalid byte = iota
	// TypeSelect for SelectStmt.
	TypeSelect
	// TypeSetOpr for SetOprStmt.
	TypeSetOpr
	// TypeDelete for DeleteStmt.
	TypeDelete
	// TypeUpdate for UpdateStmt.
	TypeUpdate
	// TypeInsert for InsertStmt.
	TypeInsert
	// TypeDrop for DropStmt
	TypeDrop
	// TypeCreate for CreateStmt
	TypeCreate
	// TypeAlter for AlterStmt
	TypeAlter
	// TypeRename for RenameStmt
	TypeRename
	// TypeRepair for RepairStmt
	TypeRepair
	// TypeShow for ShowStmt
	TypeShow
	// TypeExecute for ExecuteStmt
	TypeExecute
	// TypeImportInto for ImportIntoStmt
	TypeImportInto
)

func bindableStmtType(node ast.StmtNode) byte {
	switch node.(type) {
	case *ast.SelectStmt:
		return TypeSelect
	case *ast.SetOprStmt:
		return TypeSetOpr
	case *ast.DeleteStmt:
		return TypeDelete
	case *ast.UpdateStmt:
		return TypeUpdate
	case *ast.InsertStmt:
		return TypeInsert
	}
	return TypeInvalid
}

func (p *preprocessor) tableByName(tn *ast.TableName) (table.Table, error) {
	currentDB := p.sctx.GetSessionVars().CurrentDB
	if tn.Schema.String() != "" {
		currentDB = tn.Schema.L
	}
	if currentDB == "" {
		return nil, errors.Trace(plannererrors.ErrNoDB)
	}
	sName := ast.NewCIStr(currentDB)
	is := p.ensureInfoSchema()

	// for 'SHOW CREATE VIEW/SEQUENCE ...' statement, ignore local temporary tables.
	if p.stmtTp == TypeShow && (p.showTp == ast.ShowCreateView || p.showTp == ast.ShowCreateSequence || p.showTp == ast.ShowCreateMaterializedView || p.showTp == ast.ShowCreateMaterializedViewLog || p.showTp == ast.ShowMaterializedViewRemainLogs || p.showTp == ast.ShowMaterializedViewLogWaitPurge) {
		is = temptable.DetachLocalTemporaryTableInfoSchema(is)
	}

	tbl, err := is.TableByName(p.ctx, sName, tn.Name)
	if err != nil {
		// We should never leak that the table doesn't exist (i.e. attachplannererrors.ErrTableNotExists)
		// unless we know that the user has permissions to it, should it exist.
		// By checking here, this makes all SELECT/SHOW/INSERT/UPDATE/DELETE statements safe.
		currentUser, activeRoles := p.sctx.GetSessionVars().User, p.sctx.GetSessionVars().ActiveRoles
		if pm := privilege.GetPrivilegeManager(p.sctx); pm != nil {
			if !pm.RequestVerification(activeRoles, sName.L, tn.Name.O, "", mysql.AllPrivMask) {
				u := currentUser.Username
				h := currentUser.Hostname
				if currentUser.AuthHostname != "" {
					u = currentUser.AuthUsername
					h = currentUser.AuthHostname
				}
				return nil, plannererrors.ErrTableaccessDenied.GenWithStackByArgs(p.stmtType(), u, h, tn.Name.O)
			}
		}
		return nil, err
	}
	return tbl, err
}

func (p *preprocessor) checkBindGrammar(originNode, hintedNode ast.StmtNode, defaultDB string) {
	origTp := bindableStmtType(originNode)
	hintedTp := bindableStmtType(hintedNode)
	if origTp == TypeInvalid || hintedTp == TypeInvalid {
		p.err = errors.Errorf("create binding doesn't support this type of query")
		return
	}
	if origTp != hintedTp {
		p.err = errors.Errorf("hinted sql and original sql have different query types")
		return
	}
	if origTp == TypeInsert {
		origInsert, hintedInsert := originNode.(*ast.InsertStmt), hintedNode.(*ast.InsertStmt)
		if origInsert.Select == nil || hintedInsert.Select == nil {
			p.err = errors.Errorf("create binding only supports INSERT / REPLACE INTO SELECT")
			return
		}
	}

	// Check the bind operation is not on any temporary table.
	nodeW := resolve.NewNodeWWithCtx(originNode, p.resolveCtx)
	tblNames := ExtractTableList(nodeW, false)
	for _, tn := range tblNames {
		tbl, err := p.tableByName(tn)
		if err != nil {
			// If the operation is order is: drop table -> drop binding
			// The table doesn't  exist, it is not an error.
			if terror.ErrorEqual(err, infoschema.ErrTableNotExists) {
				continue
			}
			p.err = err
			return
		}
		if tbl.Meta().TempTableType != model.TempTableNone {
			p.err = dbterror.ErrOptOnTemporaryTable.GenWithStackByArgs("create binding")
			return
		}
		tableInfo := tbl.Meta()
		dbInfo, _ := infoschema.SchemaByTable(p.ensureInfoSchema(), tableInfo)
		p.resolveCtx.AddTableName(&resolve.TableNameW{
			TableName: tn,
			DBInfo:    dbInfo,
			TableInfo: tableInfo,
		})
	}
	aliasChecker := &aliasChecker{}
	ast.Walk(originNode, aliasChecker)
	ast.Walk(hintedNode, aliasChecker)
	originSQL, _ := bindinfo.NormalizeStmtForBinding(originNode, defaultDB, false)
	hintedSQL, _ := bindinfo.NormalizeStmtForBinding(hintedNode, defaultDB, false)
	if originSQL != hintedSQL {
		p.err = errors.Errorf("hinted sql and origin sql don't match when hinted sql erase the hint info, after erase hint info, originSQL:%s, hintedSQL:%s", originSQL, hintedSQL)
	}
}

func (p *preprocessor) Leave(in ast.Node) bool {
	if in == p.skipMaskingPolicyExpr {
		p.skipMaskingPolicyExpr = nil
		return p.err == nil
	}
	switch x := in.(type) {
	case *ast.CreateTableStmt:
		p.flag &= ^inCreateOrDropTable
		p.checkAutoIncrement(x)
		p.checkContainDotColumn(x)
	case *ast.CreateViewStmt:
		p.flag &= ^inCreateOrDropTable
	case *ast.CreateMaterializedViewStmt:
		p.flag &= ^inCreateOrDropTable
	case *ast.AlterMaterializedViewStmt, *ast.DropMaterializedViewStmt, *ast.RefreshMaterializedViewStmt, *ast.CompareMaterializedViewStmt, *ast.DropTableStmt, *ast.AlterTableStmt, *ast.RenameTableStmt:
		p.flag &= ^inCreateOrDropTable
	case *driver.ParamMarkerExpr:
		if p.flag&inPrepare == 0 {
			p.err = parser.ErrSyntax.GenWithStack("syntax error, unexpected '?'")
			return false
		}
	case *ast.ExplainStmt:
		if _, ok := x.Stmt.(*ast.ShowStmt); ok {
			break
		}
		valid := false
		for i, length := 0, len(types.ExplainFormats); i < length; i++ {
			if strings.ToLower(x.Format) == types.ExplainFormats[i] {
				valid = true
				break
			}
		}
		if x.Format != "" && !valid {
			p.err = plannererrors.ErrUnknownExplainFormat.GenWithStackByArgs(x.Format)
		}
	case *ast.TableName:
		// Skip resolving TableName nodes that come from locking clauses; they are bound later against FROM aliases.
		if lockCtx := p.getLockSelectCtxStackTop(); lockCtx != nil {
			if _, ok := lockCtx.lockClauseTables[x]; ok {
				break
			}
		}
		p.handleTableName(x)
	case *ast.TableSource:
		if lockCtx := p.getLockSelectCtxStackTop(); lockCtx != nil {
			if v, ok := x.Source.(*ast.TableName); ok {
				lockCtx.collect(v, x.AsName)
			}
		}
	case *ast.Join:
		if len(p.tableAliasInJoin) > 0 {
			p.tableAliasInJoin = p.tableAliasInJoin[:len(p.tableAliasInJoin)-1]
		}
	case *ast.FuncCallExpr:
		// The arguments for builtin NAME_CONST should be constants
		// See https://dev.mysql.com/doc/refman/5.7/en/miscellaneous-functions.html#function_name-const for details
		if x.FnName.L == ast.NameConst {
			if len(x.Args) != 2 {
				p.err = expression.ErrIncorrectParameterCount.GenWithStackByArgs(x.FnName.L)
			} else {
				_, isValueExpr1 := x.Args[0].(*driver.ValueExpr)
				isValueExpr2 := false
				switch x.Args[1].(type) {
				case *driver.ValueExpr, *ast.UnaryOperationExpr:
					isValueExpr2 = true
				}

				if !isValueExpr1 || !isValueExpr2 {
					p.err = plannererrors.ErrWrongArguments.GenWithStackByArgs("NAME_CONST")
				}
			}
			break
		}

		// no need sleep when retry transaction and avoid unexpect sleep caused by retry.
		if p.flag&inTxnRetry > 0 && x.FnName.L == ast.Sleep {
			if len(x.Args) == 1 {
				x.Args[0] = ast.NewValueExpr(0, "", "")
			}
		}

		if x.FnName.L == ast.NextVal || x.FnName.L == ast.LastVal || x.FnName.L == ast.SetVal {
			p.flag &= ^inSequenceFunction
		}
	case *ast.RepairTableStmt:
		p.flag &= ^inRepairTable
	case *ast.CreateSequenceStmt:
		p.flag &= ^inCreateOrDropTable
	case *ast.BRIEStmt:
		if x.Kind == ast.BRIEKindRestore {
			p.flag &= ^inCreateOrDropTable
		}
	case *ast.CommonTableExpression, *ast.SubqueryExpr:
		with := p.preprocessWith
		lenWithCteBeforeOffset := len(with.cteBeforeOffset)
		if lenWithCteBeforeOffset < 1 {
			p.err = plannererrors.ErrInternal.GenWithStack("len(cteBeforeOffset) is less than one.Maybe it was deleted in somewhere.Should match in Enter and Leave")
			break
		}
		beforeOffset := with.cteBeforeOffset[lenWithCteBeforeOffset-1]
		with.cteBeforeOffset = with.cteBeforeOffset[:lenWithCteBeforeOffset-1]
		with.cteCanUsed = with.cteCanUsed[:beforeOffset]
		if cteNode, exist := x.(*ast.CommonTableExpression); exist {
			with.cteCanUsed = append(with.cteCanUsed, cteNode.Name.L)
		}
	case *ast.SelectStmt:
		if x.With != nil {
			p.preprocessWith.cteStack = p.preprocessWith.cteStack[0 : len(p.preprocessWith.cteStack)-1]
		}
		if lockCtx := p.getLockSelectCtxStackTop(); lockCtx != nil {
			p.checkLockClauseTables(x, lockCtx)
			p.popLockSelectCtx()
		}
	case *ast.SetOprStmt:
		if x.With != nil {
			p.preprocessWith.cteStack = p.preprocessWith.cteStack[0 : len(p.preprocessWith.cteStack)-1]
		}
	case *ast.SetOprSelectList:
		if x.With != nil {
			p.preprocessWith.cteStack = p.preprocessWith.cteStack[0 : len(p.preprocessWith.cteStack)-1]
		}
	}

	p.checkSchemaReadOnlyInStmt(in)

	return p.err == nil
}

func checkAutoIncrementOp(colDef *ast.ColumnDef, index int) (bool, error) {
	var hasAutoIncrement bool

	if colDef.Options[index].Tp == ast.ColumnOptionAutoIncrement {
		hasAutoIncrement = true
		if len(colDef.Options) == index+1 {
			return hasAutoIncrement, nil
		}
		for _, op := range colDef.Options[index+1:] {
			if op.Tp == ast.ColumnOptionDefaultValue {
				if tmp, ok := op.Expr.(*driver.ValueExpr); ok {
					if !tmp.Datum.IsNull() {
						return hasAutoIncrement, types.ErrInvalidDefault.GenWithStackByArgs(colDef.Name.Name.O)
					}
				}
				if tmp, ok := op.Expr.(*ast.FuncCallExpr); ok {
					if tmp.FnName.L == "current_date" {
						return hasAutoIncrement, types.ErrInvalidDefault.GenWithStackByArgs(colDef.Name.Name.O)
					}
				}
			}
		}
	}

	if colDef.Options[index].Tp == ast.ColumnOptionDefaultValue && len(colDef.Options) != index+1 {
		if tmp, ok := colDef.Options[index].Expr.(*driver.ValueExpr); ok {
			if tmp.Datum.IsNull() {
				return hasAutoIncrement, nil
			}
		}
		for _, op := range colDef.Options[index+1:] {
			if op.Tp == ast.ColumnOptionAutoIncrement {
				return hasAutoIncrement, errors.Errorf("Invalid default value for '%s'", colDef.Name.Name.O)
			}
		}
	}

	return hasAutoIncrement, nil
}

func (p *preprocessor) checkAutoIncrement(stmt *ast.CreateTableStmt) {
	autoIncrementCols := make(map[*ast.ColumnDef]bool)

	for _, colDef := range stmt.Cols {
		var hasAutoIncrement bool
		var isKey bool
		for i, op := range colDef.Options {
			ok, err := checkAutoIncrementOp(colDef, i)
			if err != nil {
				p.err = err
				return
			}
			if ok {
				hasAutoIncrement = true
			}
			switch op.Tp {
			case ast.ColumnOptionPrimaryKey, ast.ColumnOptionUniqKey:
				isKey = true
			}
		}
		if hasAutoIncrement {
			autoIncrementCols[colDef] = isKey
		}
	}

	if len(autoIncrementCols) < 1 {
		return
	}
	// Only have one auto_increment col.
	if len(autoIncrementCols) > 1 {
		p.err = autoid.ErrWrongAutoKey.GenWithStackByArgs()
		return
	}
	for col := range autoIncrementCols {
		switch col.Tp.GetType() {
		case mysql.TypeTiny, mysql.TypeShort, mysql.TypeLong,
			mysql.TypeFloat, mysql.TypeDouble, mysql.TypeLonglong, mysql.TypeInt24:
		default:
			p.err = errors.Errorf("Incorrect column specifier for column '%s'", col.Name.Name.O)
		}
	}
}

// checkSetOprSelectList checks union's selectList.
// refer: https://dev.mysql.com/doc/refman/5.7/en/union.html
//
//	https://mariadb.com/kb/en/intersect/
//	https://mariadb.com/kb/en/except/
//
// "To apply ORDER BY or LIMIT to an individual SELECT, place the clause inside the parentheses that enclose the SELECT."
func (p *preprocessor) checkSetOprSelectList(stmt *ast.SetOprSelectList) {
	for _, sel := range stmt.Selects[:len(stmt.Selects)-1] {
		switch s := sel.(type) {
		case *ast.SelectStmt:
			if s.SelectIntoOpt != nil {
				p.err = plannererrors.ErrWrongUsage.GenWithStackByArgs("UNION", "INTO")
				return
			}
			if s.IsInBraces {
				continue
			}
			if s.Limit != nil {
				p.err = plannererrors.ErrWrongUsage.GenWithStackByArgs("UNION", "LIMIT")
				return
			}
			if s.OrderBy != nil {
				p.err = plannererrors.ErrWrongUsage.GenWithStackByArgs("UNION", "ORDER BY")
				return
			}
		case *ast.SetOprSelectList:
			p.checkSetOprSelectList(s)
		}
	}
}

func (p *preprocessor) checkCreateDatabaseGrammar(stmt *ast.CreateDatabaseStmt) {
	if util.IsInCorrectIdentifierName(stmt.Name.L) {
		p.err = dbterror.ErrWrongDBName.GenWithStackByArgs(stmt.Name)
	}
}

func (p *preprocessor) checkAlterDatabaseGrammar(stmt *ast.AlterDatabaseStmt) {
	// for 'ALTER DATABASE' statement, database name can be empty to alter default database.
	if util.IsInCorrectIdentifierName(stmt.Name.L) && !stmt.AlterDefaultDatabase {
		p.err = dbterror.ErrWrongDBName.GenWithStackByArgs(stmt.Name)
	}
}

func (p *preprocessor) checkDropDatabaseGrammar(stmt *ast.DropDatabaseStmt) {
	if util.IsInCorrectIdentifierName(stmt.Name.L) {
		p.err = dbterror.ErrWrongDBName.GenWithStackByArgs(stmt.Name)
	}
}

func (p *preprocessor) checkFlashbackTableGrammar(stmt *ast.FlashBackTableStmt) {
	if util.IsInCorrectIdentifierName(stmt.NewName) {
		p.err = dbterror.ErrWrongTableName.GenWithStackByArgs(stmt.NewName)
	}
}

func (p *preprocessor) checkFlashbackDatabaseGrammar(stmt *ast.FlashBackDatabaseStmt) {
	if util.IsInCorrectIdentifierName(stmt.NewName) {
		p.err = dbterror.ErrWrongDBName.GenWithStackByArgs(stmt.NewName)
	}
}

func (p *preprocessor) checkAdminCheckTableGrammar(stmt *ast.AdminStmt) {
	for _, table := range stmt.Tables {
		tableInfo, err := p.tableByName(table)
		if err != nil {
			p.err = err
			return
		}
		tempTableType := tableInfo.Meta().TempTableType
		if (stmt.Tp == ast.AdminCheckTable || stmt.Tp == ast.AdminChecksumTable || stmt.Tp == ast.AdminCheckIndex) && tempTableType != model.TempTableNone {
			if stmt.Tp == ast.AdminChecksumTable {
				p.err = plannererrors.ErrOptOnTemporaryTable.GenWithStackByArgs("admin checksum table")
			} else if stmt.Tp == ast.AdminCheckTable {
				p.err = plannererrors.ErrOptOnTemporaryTable.GenWithStackByArgs("admin check table")
			} else {
				p.err = plannererrors.ErrOptOnTemporaryTable.GenWithStackByArgs("admin check index")
			}
			return
		}
	}
}

func (p *preprocessor) checkCreateTableGrammar(stmt *ast.CreateTableStmt) {
	if stmt.ReferTable != nil {
		schema := ast.NewCIStr(p.sctx.GetSessionVars().CurrentDB)
		if stmt.ReferTable.Schema.String() != "" {
			schema = stmt.ReferTable.Schema
		}
		// get the infoschema from the context.
		tableInfo, err := p.ensureInfoSchema().TableByName(p.ctx, schema, stmt.ReferTable.Name)
		if err != nil {
			p.err = err
			return
		}
		tableMetaInfo := tableInfo.Meta()
		if tableMetaInfo.TempTableType != model.TempTableNone {
			p.err = plannererrors.ErrOptOnTemporaryTable.GenWithStackByArgs("create table like")
			return
		}
		if stmt.TemporaryKeyword != ast.TemporaryNone {
			err := checkReferInfoForTemporaryTable(tableMetaInfo)
			if err != nil {
				p.err = err
				return
			}
		}
	}
	if stmt.TemporaryKeyword != ast.TemporaryNone {
		for _, opt := range stmt.Options {
			switch opt.Tp {
			case ast.TableOptionShardRowID:
				p.err = plannererrors.ErrOptOnTemporaryTable.GenWithStackByArgs("shard_row_id_bits")
				return
			case ast.TableOptionPlacementPolicy:
				p.err = plannererrors.ErrOptOnTemporaryTable.GenWithStackByArgs("PLACEMENT")
				return
			}
		}
	}
	tName := stmt.Table.Name.String()
	if util.IsInCorrectIdentifierName(tName) {
		p.err = dbterror.ErrWrongTableName.GenWithStackByArgs(tName)
		return
	}
	countPrimaryKey := 0
	for _, colDef := range stmt.Cols {
		if err := checkColumn(colDef); err != nil {
			// Try to convert to BLOB or TEXT, see issue #30328
			if !terror.ErrorEqual(err, types.ErrTooBigFieldLength) || !p.hasAutoConvertWarning(colDef) {
				p.err = err
				return
			}
		}
		isPrimary, err := checkColumnOptions(stmt.TemporaryKeyword != ast.TemporaryNone, colDef.Options)
		if err != nil {
			p.err = err
			return
		}
		countPrimaryKey += isPrimary
		if countPrimaryKey > 1 {
			p.err = infoschema.ErrMultiplePriKey
			return
		}
	}
	for _, constraint := range stmt.Constraints {
		switch tp := constraint.Tp; tp {
		case ast.ConstraintKey, ast.ConstraintIndex, ast.ConstraintUniq, ast.ConstraintUniqKey, ast.ConstraintUniqIndex, ast.ConstraintForeignKey:
			err := checkIndexInfo(constraint.Name, constraint.Keys)
			if err != nil {
				p.err = err
				return
			}
			if constraint.IsEmptyIndex {
				p.err = dbterror.ErrWrongNameForIndex.GenWithStackByArgs(constraint.Name)
				return
			}
		case ast.ConstraintPrimaryKey:
			if countPrimaryKey > 0 {
				p.err = infoschema.ErrMultiplePriKey
				return
			}
			countPrimaryKey++
			err := checkIndexInfo(constraint.Name, constraint.Keys)
			if err != nil {
				p.err = err
				return
			}
		}
	}
	if p.err = checkUnsupportedTableOptions(stmt.Options); p.err != nil {
		return
	}
	if stmt.Select != nil {
		// FIXME: a temp error noticing 'not implemented' (issue 4754)
		// Note: if we implement it later, please clear it's MDL related tables for
		// it like what CREATE VIEW does.
		p.err = errors.New("'CREATE TABLE ... SELECT' is not implemented yet")
		return
	} else if len(stmt.Cols) == 0 && stmt.ReferTable == nil {
		p.err = dbterror.ErrTableMustHaveColumns
		return
	}

	if stmt.Partition != nil {
		for _, def := range stmt.Partition.Definitions {
			pName := def.Name.String()
			if util.IsInCorrectIdentifierName(pName) {
				p.err = dbterror.ErrWrongPartitionName.GenWithStackByArgs()
				return
			}
		}
	}
}

func (p *preprocessor) checkCreateViewGrammar(stmt *ast.CreateViewStmt) {
	vName := stmt.ViewName.Name.String()
	if util.IsInCorrectIdentifierName(vName) {
		p.err = dbterror.ErrWrongTableName.GenWithStackByArgs(vName)
		return
	}
	for _, col := range stmt.Cols {
		if util.IsInCorrectIdentifierName(col.String()) {
			p.err = dbterror.ErrWrongColumnName.GenWithStackByArgs(col)
			return
		}
	}
	if len(stmt.Definer.Username) > auth.UserNameMaxLength {
		p.err = dbterror.ErrWrongStringLength.GenWithStackByArgs(stmt.Definer.Username, "user name", auth.UserNameMaxLength)
		return
	}
	if len(stmt.Definer.Hostname) > auth.HostNameMaxLength {
		p.err = dbterror.ErrWrongStringLength.GenWithStackByArgs(stmt.Definer.Hostname, "host name", auth.HostNameMaxLength)
		return
	}
}

func (p *preprocessor) checkCreateViewWithSelect(stmt ast.Node) {
	switch s := stmt.(type) {
	case *ast.SelectStmt:
		if s.SelectIntoOpt != nil {
			p.err = dbterror.ErrViewSelectClause.GenWithStackByArgs("INFO")
			return
		}
		if s.LockInfo != nil && s.LockInfo.LockType != ast.SelectLockNone {
			s.LockInfo.LockType = ast.SelectLockNone
			return
		}
	case *ast.SetOprSelectList:
		for _, sel := range s.Selects {
			p.checkCreateViewWithSelect(sel)
		}
	}
}

func (p *preprocessor) checkCreateViewWithSelectGrammar(stmt *ast.CreateViewStmt) {
	switch stmt := stmt.Select.(type) {
	case *ast.SelectStmt:
		p.checkCreateViewWithSelect(stmt)
	case *ast.SetOprStmt:
		for _, selectStmt := range stmt.SelectList.Selects {
			p.checkCreateViewWithSelect(selectStmt)
			if p.err != nil {
				return
			}
		}
	}
}

func (p *preprocessor) checkDropSequenceGrammar(stmt *ast.DropSequenceStmt) {
	p.checkDropTableNames(stmt.Sequences)
}

func (p *preprocessor) checkDropTableGrammar(stmt *ast.DropTableStmt) {
	p.checkDropTableNames(stmt.Tables)
	if stmt.TemporaryKeyword != ast.TemporaryNone {
		p.checkDropTemporaryTableGrammar(stmt)
	}
}

func (p *preprocessor) checkDropTemporaryTableGrammar(stmt *ast.DropTableStmt) {
	currentDB := ast.NewCIStr(p.sctx.GetSessionVars().CurrentDB)
	for _, t := range stmt.Tables {
		if util.IsInCorrectIdentifierName(t.Name.String()) {
			p.err = dbterror.ErrWrongTableName.GenWithStackByArgs(t.Name.String())
			return
		}

		schema := t.Schema
		if schema.L == "" {
			schema = currentDB
		}

		tbl, err := p.ensureInfoSchema().TableByName(p.ctx, schema, t.Name)
		if infoschema.ErrTableNotExists.Equal(err) {
			// Non-exist table will be checked in ddl executor
			continue
		}

		if err != nil {
			p.err = err
			return
		}

		tblInfo := tbl.Meta()
		if stmt.TemporaryKeyword == ast.TemporaryGlobal && tblInfo.TempTableType != model.TempTableGlobal {
			p.err = plannererrors.ErrDropTableOnTemporaryTable
			return
		}
	}
}

func (p *preprocessor) checkDropTableNames(tables []*ast.TableName) {
	for _, t := range tables {
		if util.IsInCorrectIdentifierName(t.Name.String()) {
			p.err = dbterror.ErrWrongTableName.GenWithStackByArgs(t.Name.String())
			return
		}
	}
}

func (p *preprocessor) checkNonUniqTableAlias(stmt *ast.Join) {
	if p.flag&parentIsJoin == 0 {
		p.tableAliasInJoin = append(p.tableAliasInJoin, make(map[tableAliasKey]string))
	}
	tableAliases := p.tableAliasInJoin[len(p.tableAliasInJoin)-1]
	isOracleMode := p.sctx.GetSessionVars().SQLMode&mysql.ModeOracle != 0
	if !isOracleMode {
		if err := isTableAliasDuplicate(stmt.Left, tableAliases); err != nil {
			p.err = err
			return
		}
		if err := isTableAliasDuplicate(stmt.Right, tableAliases); err != nil {
			p.err = err
			return
		}
	}
	p.flag |= parentIsJoin
}

func isTableAliasDuplicate(node ast.ResultSetNode, tableAliases map[tableAliasKey]string) error {
	if ts, ok := node.(*ast.TableSource); ok {
		tabName := ts.AsName
		key := newTableAliasKey(tabName)
		if tabName.L == "" {
			if tableNode, ok := ts.Source.(*ast.TableName); ok {
				if tableNode.Schema.L != "" {
					key = newQualifiedTableAliasKey(tableNode.Schema, tableNode.Name)
					tabName = tableNode.Name
				} else {
					tabName = tableNode.Name
					key = newTableAliasKey(tableNode.Name)
				}
			}
		}
		existingName, exists := tableAliases[key]
		if len(tabName.L) != 0 && exists {
			if existingName == "" {
				existingName = tabName.O
			}
			return plannererrors.ErrNonUniqTable.GenWithStackByArgs(existingName)
		}
		tableAliases[key] = tabName.O
	}
	return nil
}

func checkColumnOptions(isTempTable bool, ops []*ast.ColumnOption) (int, error) {
	isPrimary, isGenerated, isStored := 0, 0, false

	for _, op := range ops {
		switch op.Tp {
		case ast.ColumnOptionPrimaryKey:
			isPrimary = 1
		case ast.ColumnOptionGenerated:
			isGenerated = 1
			isStored = op.Stored
		case ast.ColumnOptionAutoRandom:
			if isTempTable {
				return isPrimary, plannererrors.ErrOptOnTemporaryTable.GenWithStackByArgs("auto_random")
			}
		}
	}

	if isPrimary > 0 && isGenerated > 0 && !isStored {
		return isPrimary, plannererrors.ErrUnsupportedOnGeneratedColumn.GenWithStackByArgs("Defining a virtual generated column as primary key")
	}

	return isPrimary, nil
}

func checkIndexOptions(isColumnar bool, indexOptions *ast.IndexOption) error {
	if isColumnar && indexOptions == nil {
		return dbterror.ErrUnsupportedIndexType.FastGen("COLUMNAR INDEX must specify 'USING <index_type>'")
	}
	if indexOptions == nil {
		return nil
	}
	if isColumnar {
		switch indexOptions.Tp {
		case ast.IndexTypeVector, ast.IndexTypeInverted:
			// Accepted
		case ast.IndexTypeFulltext:
			if indexOptions.FullTextParser != nil && indexOptions.FullTextParser.ParserType == ast.FullTextParserTypeInvalid {
				if indexOptions.FullTextParser.ParserName.O != "" {
					return dbterror.ErrUnsupportedIndexType.FastGen("Unsupported parser '%s'", indexOptions.FullTextParser.ParserName.O)
				}
				return dbterror.ErrUnsupportedIndexType.FastGen("Unsupported FULLTEXT parser")
			}
		case ast.IndexTypeInvalid:
			return dbterror.ErrUnsupportedIndexType.FastGen("COLUMNAR INDEX must specify 'USING <index_type>'")
		default:
			return dbterror.ErrUnsupportedIndexType.FastGen("'USING %s' is not supported for COLUMNAR INDEX", indexOptions.Tp)
		}
		if indexOptions.Visibility == ast.IndexVisibilityInvisible {
			return dbterror.ErrUnsupportedIndexType.FastGen("INVISIBLE can not be used in %s INDEX", indexOptions.Tp)
		}
	} else {
		switch indexOptions.Tp {
		case ast.IndexTypeHNSW:
			return dbterror.ErrUnsupportedIndexType.FastGen("'USING HNSW' can be only used for VECTOR INDEX")
		case ast.IndexTypeVector, ast.IndexTypeInverted, ast.IndexTypeFulltext:
			return dbterror.ErrUnsupportedIndexType.FastGen("'USING %s' can be only used for COLUMNAR INDEX", indexOptions.Tp)
		default:
			// Accepted
		}
	}

	return nil
}

func checkIndexSpecs(indexOptions *ast.IndexOption, partSpecs []*ast.IndexPartSpecification) error {
	if indexOptions == nil {
		return nil
	}
	switch indexOptions.Tp {
	case ast.IndexTypeVector:
		if len(partSpecs) != 1 || partSpecs[0].Expr == nil {
			return dbterror.ErrUnsupportedAddColumnarIndex.FastGen("VECTOR INDEX must specify an expression like ((VEC_XX_DISTANCE(<COLUMN>)))")
		}
	case ast.IndexTypeInverted:
		if len(partSpecs) != 1 || partSpecs[0].Column == nil {
			return dbterror.ErrUnsupportedAddColumnarIndex.FastGen("COLUMNAR INDEX of INVERTED type must specify one column name")
		}
	case ast.IndexTypeFulltext:
		if len(partSpecs) == 0 {
			return dbterror.ErrUnsupportedAddColumnarIndex.FastGen("FULLTEXT index must specify at least one column name")
		}
		for _, partSpec := range partSpecs {
			if partSpec.Column == nil {
				return dbterror.ErrUnsupportedAddColumnarIndex.FastGen("FULLTEXT index must specify column names")
			}
		}
	}
	return nil
}

func checkFullTextColumnParserNames(parts []*ast.FullTextIndexPartSpecification) error {
	for _, part := range parts {
		for _, spec := range part.ParserSpecs {
			if spec != nil && spec.ParserType == ast.FullTextParserTypeInvalid {
				if spec.ParserName.O != "" {
					return dbterror.ErrUnsupportedIndexType.FastGen("Unsupported parser '%s'", spec.ParserName.O)
				}
				return dbterror.ErrUnsupportedIndexType.FastGen("Unsupported FULLTEXT parser")
			}
		}
	}
	return nil
}

func (p *preprocessor) checkCreateIndexGrammar(stmt *ast.CreateIndexStmt) {
	tName := stmt.Table.Name.String()
	if util.IsInCorrectIdentifierName(tName) {
		p.err = dbterror.ErrWrongTableName.GenWithStackByArgs(tName)
		return
	}
	if stmt.IndexName == "" {
		p.err = dbterror.ErrWrongNameForIndex.GenWithStackByArgs(stmt.IndexName)
		return
	}
	if stmt.KeyType == ast.IndexKeyTypeFulltext {
		stmt.IndexPartSpecifications = ast.FullTextIndexPartsToIndexParts(stmt.FullTextIndexPartSpecifications)
		if err := checkFullTextColumnParserNames(stmt.FullTextIndexPartSpecifications); err != nil {
			p.err = err
			return
		}
	}
	p.err = checkIndexInfo(stmt.IndexName, stmt.IndexPartSpecifications)
	if p.err != nil {
		return
	}

	// Rewrite CREATE VECTOR INDEX into CREATE COLUMNAR INDEX
	if stmt.KeyType == ast.IndexKeyTypeVector {
		if stmt.IndexOption.Tp != ast.IndexTypeInvalid && stmt.IndexOption.Tp != ast.IndexTypeHNSW {
			p.err = dbterror.ErrUnsupportedIndexType.FastGen("'USING %s' is not supported for VECTOR INDEX", stmt.IndexOption.Tp)
			return
		}
		stmt.KeyType = ast.IndexKeyTypeColumnar
		stmt.IndexOption.Tp = ast.IndexTypeVector
	}
	// Rewrite CREATE FULLTEXT INDEX into CREATE COLUMNAR INDEX
	if stmt.KeyType == ast.IndexKeyTypeFulltext {
		if stmt.IndexOption.Tp != ast.IndexTypeInvalid {
			p.err = dbterror.ErrUnsupportedIndexType.FastGen("'USING %s' is not supported for FULLTEXT INDEX", stmt.IndexOption.Tp)
			return
		}
		stmt.KeyType = ast.IndexKeyTypeColumnar
		stmt.IndexOption.Tp = ast.IndexTypeFulltext
	}

	p.err = checkIndexOptions(stmt.KeyType == ast.IndexKeyTypeColumnar, stmt.IndexOption)
	if p.err != nil {
		return
	}
	p.err = checkIndexSpecs(stmt.IndexOption, stmt.IndexPartSpecifications)
}

func (p *preprocessor) checkConstraintGrammar(stmt *ast.Constraint) {
	if stmt.Tp == ast.ConstraintSpatial {
		p.err = dbterror.ErrUnsupportedIndexType.FastGen("SPATIAL index is not supported")
		return
	}
	// Rewrite VECTOR INDEX into COLUMNAR INDEX
	if stmt.Tp == ast.ConstraintVector {
		if stmt.Option.Tp != ast.IndexTypeInvalid && stmt.Option.Tp != ast.IndexTypeHNSW {
			p.err = dbterror.ErrUnsupportedIndexType.FastGen("'USING %s' is not supported for VECTOR INDEX", stmt.Option.Tp)
			return
		}
		stmt.Tp = ast.ConstraintColumnar
		stmt.Option.Tp = ast.IndexTypeVector
	}
	if stmt.Tp == ast.ConstraintFulltext {
		stmt.Keys = ast.FullTextIndexPartsToIndexParts(stmt.FullTextIndexPartSpecifications)
		if err := checkFullTextColumnParserNames(stmt.FullTextIndexPartSpecifications); err != nil {
			p.err = err
			return
		}
		if stmt.Option.Tp != ast.IndexTypeInvalid {
			p.err = dbterror.ErrUnsupportedIndexType.FastGen("'USING %s' is not supported for FULLTEXT INDEX", stmt.Option.Tp)
			return
		}
		stmt.Tp = ast.ConstraintColumnar
		stmt.Option.Tp = ast.IndexTypeFulltext
	}

	p.err = checkIndexOptions(stmt.Tp == ast.ConstraintColumnar, stmt.Option)
	if p.err != nil {
		return
	}
	p.err = checkIndexSpecs(stmt.Option, stmt.Keys)
}

func (p *preprocessor) checkSelectNoopFuncs(stmt *ast.SelectStmt) {
	noopFuncsMode := p.sctx.GetSessionVars().NoopFuncsMode
	if noopFuncsMode == variable.OnInt {
		// Set `ForShareLockEnabledByNoop` properly before returning.
		// When `tidb_enable_shared_lock_promotion` is enabled, the `for share` statements would be
		// executed as `for update` statements despite setting of noop functions.
		if stmt.LockInfo != nil && (stmt.LockInfo.LockType == ast.SelectLockForShare ||
			stmt.LockInfo.LockType == ast.SelectLockForShareNoWait) &&
			!p.sctx.GetSessionVars().SharedLockPromotion {
			p.sctx.GetSessionVars().StmtCtx.ForShareLockEnabledByNoop = true
		}
		return
	}
	// When `tidb_enable_shared_lock_promotion` is enabled, the `for share` statements would be
	// executed as `for update` statements.
	if stmt.LockInfo != nil && (stmt.LockInfo.LockType == ast.SelectLockForShare ||
		stmt.LockInfo.LockType == ast.SelectLockForShareNoWait) &&
		!p.sctx.GetSessionVars().SharedLockPromotion {
		err := expression.ErrFunctionsNoopImpl.GenWithStackByArgs("LOCK IN SHARE MODE")
		if noopFuncsMode == variable.OffInt {
			p.err = err
			return
		}
		// NoopFuncsMode is Warn, append an error
		p.sctx.GetSessionVars().StmtCtx.AppendWarning(err)
		p.sctx.GetSessionVars().StmtCtx.ForShareLockEnabledByNoop = true
	}
}

func (p *preprocessor) checkGroupBy(stmt *ast.GroupByClause) {
	noopFuncsMode := p.sctx.GetSessionVars().NoopFuncsMode
	for _, item := range stmt.Items {
		if !item.NullOrder && noopFuncsMode != variable.OnInt {
			err := expression.ErrFunctionsNoopImpl.GenWithStackByArgs("GROUP BY expr ASC|DESC")
			if noopFuncsMode == variable.OffInt {
				p.err = err
				return
			}
			// NoopFuncsMode is Warn, append an error
			p.sctx.GetSessionVars().StmtCtx.AppendWarning(err)
		}
	}
}

func (p *preprocessor) checkRenameTableGrammar(stmt *ast.RenameTableStmt) {
	for _, tableToTable := range stmt.TableToTables {
		oldTable := tableToTable.OldTable.Name.String()
		newTable := tableToTable.NewTable.Name.String()

		p.checkRenameTable(oldTable, newTable)
		if p.err != nil {
			return
		}
	}
}

func (p *preprocessor) checkRenameTable(oldTable, newTable string) {
	if util.IsInCorrectIdentifierName(oldTable) {
		p.err = dbterror.ErrWrongTableName.GenWithStackByArgs(oldTable)
		return
	}

	if util.IsInCorrectIdentifierName(newTable) {
		p.err = dbterror.ErrWrongTableName.GenWithStackByArgs(newTable)
		return
	}
}

func (p *preprocessor) checkRepairTableGrammar(stmt *ast.RepairTableStmt) {
	// Check create table stmt whether it's is in REPAIR MODE.
	if !domainutil.RepairInfo.InRepairMode() {
		p.err = dbterror.ErrRepairTableFail.GenWithStackByArgs("TiDB is not in REPAIR MODE")
		return
	}
	if len(domainutil.RepairInfo.GetRepairTableList()) == 0 {
		p.err = dbterror.ErrRepairTableFail.GenWithStackByArgs("repair list is empty")
		return
	}

	// Check rename action as the rename statement does.
	oldTable := stmt.Table.Name.String()
	newTable := stmt.CreateStmt.Table.Name.String()
	p.checkRenameTable(oldTable, newTable)
}

func (p *preprocessor) checkAlterTableGrammar(stmt *ast.AlterTableStmt) {
	tName := stmt.Table.Name.String()
	if util.IsInCorrectIdentifierName(tName) {
		p.err = dbterror.ErrWrongTableName.GenWithStackByArgs(tName)
		return
	}
	specs := stmt.Specs
	for _, spec := range specs {
		if spec.NewTable != nil {
			ntName := spec.NewTable.Name.String()
			if util.IsInCorrectIdentifierName(ntName) {
				p.err = dbterror.ErrWrongTableName.GenWithStackByArgs(ntName)
				return
			}
		}
		for _, colDef := range spec.NewColumns {
			if p.err = checkColumn(colDef); p.err != nil {
				return
			}
		}
		if p.err = checkUnsupportedTableOptions(spec.Options); p.err != nil {
			return
		}
		switch spec.Tp {
		case ast.AlterTableAddConstraint:
			switch spec.Constraint.Tp {
			case ast.ConstraintKey, ast.ConstraintIndex, ast.ConstraintUniq, ast.ConstraintUniqIndex,
				ast.ConstraintUniqKey, ast.ConstraintPrimaryKey:
				p.err = checkIndexInfo(spec.Constraint.Name, spec.Constraint.Keys)
				if p.err != nil {
					return
				}
			default:
				// Nothing to do now.
			}
		case ast.AlterTableAddStatistics, ast.AlterTableDropStatistics:
			statsName := spec.Statistics.StatsName
			if util.IsInCorrectIdentifierName(statsName) {
				msg := fmt.Sprintf("Incorrect statistics name: %s", statsName)
				p.err = plannererrors.ErrInternal.GenWithStack(msg)
				return
			}
		case ast.AlterTableAddPartitions:
			for _, def := range spec.PartDefinitions {
				pName := def.Name.String()
				if util.IsInCorrectIdentifierName(pName) {
					p.err = dbterror.ErrWrongPartitionName.GenWithStackByArgs()
					return
				}
			}
		default:
			// Nothing to do now.
		}
	}
}

// checkDuplicateColumnName checks if index exists duplicated columns.
func checkDuplicateColumnName(indexPartSpecifications []*ast.IndexPartSpecification) error {
	colNames := make(map[string]struct{}, len(indexPartSpecifications))
	for _, IndexColNameWithExpr := range indexPartSpecifications {
		if IndexColNameWithExpr.Column != nil {
			name := IndexColNameWithExpr.Column.Name
			if _, ok := colNames[name.L]; ok {
				return infoschema.ErrColumnExists.GenWithStackByArgs(name)
			}
			colNames[name.L] = struct{}{}
		}
	}
	return nil
}

// checkIndexInfo checks index name, index column names and prefix lengths.
func checkIndexInfo(indexName string, indexPartSpecifications []*ast.IndexPartSpecification) error {
	if strings.EqualFold(indexName, mysql.PrimaryKeyName) {
		return dbterror.ErrWrongNameForIndex.GenWithStackByArgs(indexName)
	}
	if len(indexPartSpecifications) > mysql.MaxKeyParts {
		return infoschema.ErrTooManyKeyParts.GenWithStackByArgs(mysql.MaxKeyParts)
	}
	for _, idxSpec := range indexPartSpecifications {
		// -1 => unspecified/full, > 0 OK, 0 => error
		if idxSpec.Expr == nil && idxSpec.Length == 0 {
			return plannererrors.ErrKeyPart0.GenWithStackByArgs(idxSpec.Column.Name.O)
		}
	}
	return checkDuplicateColumnName(indexPartSpecifications)
}

// checkUnsupportedTableOptions checks if there exists unsupported table options
func checkUnsupportedTableOptions(options []*ast.TableOption) error {
	var err error
	for _, option := range options {
		switch option.Tp {
		case ast.TableOptionUnion:
			err = dbterror.ErrTableOptionUnionUnsupported
		case ast.TableOptionInsertMethod:
			err = dbterror.ErrTableOptionInsertMethodUnsupported
		case ast.TableOptionEngine:
			err = checkTableEngine(option.StrValue)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

var mysqlValidTableEngineNames = map[string]struct{}{
	"archive":    {},
	"blackhole":  {},
	"csv":        {},
	"example":    {},
	"federated":  {},
	"innodb":     {},
	"memory":     {},
	"merge":      {},
	"mgr_myisam": {},
	"myisam":     {},
	"ndb":        {},
	"heap":       {},
	"aria":       {}, // https://mariadb.com/docs/server/server-usage/storage-engines/aria/aria-storage-engine
	"myrocks":    {}, // https://mariadb.com/docs/server/server-usage/storage-engines/myrocks
	"tokudb":     {}, // https://mariadb.com/docs/server/server-usage/storage-engines/legacy-storage-engines/tokudb
}

func checkTableEngine(engineName string) error {
	if _, have := mysqlValidTableEngineNames[strings.ToLower(engineName)]; !have {
		return dbterror.ErrUnknownEngine.GenWithStackByArgs(engineName)
	}
	return nil
}

func checkReferInfoForTemporaryTable(tableMetaInfo *model.TableInfo) error {
	if tableMetaInfo.AutoRandomBits != 0 {
		return plannererrors.ErrOptOnTemporaryTable.GenWithStackByArgs("auto_random")
	}
	if tableMetaInfo.PreSplitRegions != 0 {
		return plannererrors.ErrOptOnTemporaryTable.GenWithStackByArgs("pre split regions")
	}
	if tableMetaInfo.Partition != nil {
		return plannererrors.ErrPartitionNoTemporary
	}
	if tableMetaInfo.ShardRowIDBits != 0 {
		return plannererrors.ErrOptOnTemporaryTable.GenWithStackByArgs("shard_row_id_bits")
	}
	if tableMetaInfo.PlacementPolicyRef != nil {
		return plannererrors.ErrOptOnTemporaryTable.GenWithStackByArgs("placement")
	}

	return nil
}

// checkColumn checks if the column definition is valid.
// See https://dev.mysql.com/doc/refman/5.7/en/storage-requirements.html
func checkColumn(colDef *ast.ColumnDef) error {
	// Check column name.
	cName := colDef.Name.Name.String()
	if util.IsInCorrectIdentifierName(cName) {
		return dbterror.ErrWrongColumnName.GenWithStackByArgs(cName)
	}

	if isInvalidDefaultValue(colDef) {
		return types.ErrInvalidDefault.GenWithStackByArgs(colDef.Name.Name.O)
	}

	// Check column type.
	tp := colDef.Tp
	if tp == nil {
		return nil
	}
	if tp.GetFlen() > math.MaxUint32 {
		return types.ErrTooBigDisplayWidth.GenWithStack("Display width out of range for column '%s' (max = %d)", colDef.Name.Name.O, math.MaxUint32)
	}

	switch tp.GetType() {
	case mysql.TypeString:
		if tp.GetFlen() != types.UnspecifiedLength && tp.GetFlen() > mysql.MaxFieldCharLength {
			return types.ErrTooBigFieldLength.GenWithStack("Column length too big for column '%s' (max = %d); use BLOB or TEXT instead", colDef.Name.Name.O, mysql.MaxFieldCharLength)
		}
	case mysql.TypeVarchar:
		if len(tp.GetCharset()) == 0 {
			// It's not easy to get the schema charset and table charset here.
			// The charset is determined by the order ColumnDefaultCharset --> TableDefaultCharset-->DatabaseDefaultCharset-->SystemDefaultCharset.
			// return nil, to make the check in the ddl.CreateTable.
			return nil
		}
		err := types.IsVarcharTooBigFieldLength(colDef.Tp.GetFlen(), colDef.Name.Name.O, tp.GetCharset())
		if err != nil {
			return err
		}
	case mysql.TypeFloat, mysql.TypeDouble:
		// For FLOAT, the SQL standard permits an optional specification of the precision.
		// https://dev.mysql.com/doc/refman/8.0/en/floating-point-types.html
		if tp.GetDecimal() == -1 {
			switch tp.GetType() {
			case mysql.TypeDouble:
				// For Double type flen and decimal check is moved to parser component
			default:
				if tp.GetFlen() > mysql.MaxDoublePrecisionLength {
					return types.ErrWrongFieldSpec.GenWithStackByArgs(colDef.Name.Name.O)
				}
			}
		} else {
			if tp.GetDecimal() > mysql.MaxFloatingTypeScale {
				return types.ErrTooBigScale.GenWithStackByArgs(tp.GetDecimal(), colDef.Name.Name.O, mysql.MaxFloatingTypeScale)
			}
			if tp.GetFlen() > mysql.MaxFloatingTypeWidth || tp.GetFlen() == 0 {
				return types.ErrTooBigDisplayWidth.GenWithStackByArgs(colDef.Name.Name.O, mysql.MaxFloatingTypeWidth)
			}
			if tp.GetFlen() < tp.GetDecimal() {
				return types.ErrMBiggerThanD.GenWithStackByArgs(colDef.Name.Name.O)
			}
		}
	case mysql.TypeSet:
		if len(tp.GetElems()) > mysql.MaxTypeSetMembers {
			return types.ErrTooBigSet.GenWithStack("Too many strings for column %s and SET", colDef.Name.Name.O)
		}
		// Check set elements. See https://dev.mysql.com/doc/refman/5.7/en/set.html.
		for _, str := range colDef.Tp.GetElems() {
			if strings.Contains(str, ",") {
				return types.ErrIllegalValueForType.GenWithStackByArgs(types.TypeStr(tp.GetType()), str)
			}
		}
	case mysql.TypeNewDecimal:
		tpFlen := tp.GetFlen()
		tpDecimal := tp.GetDecimal()
		if tpDecimal > mysql.MaxDecimalScale {
			return types.ErrTooBigScale.GenWithStackByArgs(tpDecimal, colDef.Name.Name.O, mysql.MaxDecimalScale)
		}
		if tpFlen > mysql.MaxDecimalWidth {
			return types.ErrTooBigPrecision.GenWithStackByArgs(tpFlen, colDef.Name.Name.O, mysql.MaxDecimalWidth)
		}
		if tpFlen < tpDecimal {
			return types.ErrMBiggerThanD.GenWithStackByArgs(colDef.Name.Name.O)
		}
		// If decimal and flen all equals 0, just set flen to default value.
		if tpFlen == 0 && (tpDecimal == 0 || tpDecimal == types.UnspecifiedLength) {
			defaultFlen, _ := mysql.GetDefaultFieldLengthAndDecimal(mysql.TypeNewDecimal)
			tp.SetFlen(defaultFlen)
			tp.SetDecimal(0)
		}
	case mysql.TypeBit:
		if tp.GetFlen() <= 0 {
			return types.ErrInvalidFieldSize.GenWithStackByArgs(colDef.Name.Name.O)
		}
		if tp.GetFlen() > mysql.MaxBitDisplayWidth {
			return types.ErrTooBigDisplayWidth.GenWithStackByArgs(colDef.Name.Name.O, mysql.MaxBitDisplayWidth)
		}
	case mysql.TypeTiDBVectorFloat32:
		if tp.GetFlen() != types.UnspecifiedLength {
			if err := types.CheckVectorDimValid(tp.GetFlen()); err != nil {
				return err
			}
		}
	default:
		// TODO: Add more types.
	}
	return nil
}

// isDefaultValNowSymFunc checks whether default value is a NOW() builtin function.
func isDefaultValNowSymFunc(expr ast.ExprNode) bool {
	if funcCall, ok := expr.(*ast.FuncCallExpr); ok {
		// Default value NOW() is transformed to CURRENT_TIMESTAMP() in parser.
		if funcCall.FnName.L == ast.CurrentTimestamp {
			return true
		}
	}
	return false
}

func isInvalidDefaultValue(colDef *ast.ColumnDef) bool {
	tp := colDef.Tp
	// Check the last default value.
	for i := len(colDef.Options) - 1; i >= 0; i-- {
		columnOpt := colDef.Options[i]
		if columnOpt.Tp == ast.ColumnOptionDefaultValue {
			if !(tp.GetType() == mysql.TypeTimestamp || tp.GetType() == mysql.TypeDatetime) && isDefaultValNowSymFunc(columnOpt.Expr) {
				return true
			}
			break
		}
	}

	return false
}

// checkContainDotColumn checks field contains the table name.
// for example :create table t (c1.c2 int default null).
func (p *preprocessor) checkContainDotColumn(stmt *ast.CreateTableStmt) {
	tName := stmt.Table.Name.String()
	sName := stmt.Table.Schema.String()

	for _, colDef := range stmt.Cols {
		// check schema and table names.
		if colDef.Name.Schema.O != sName && len(colDef.Name.Schema.O) != 0 {
			p.err = dbterror.ErrWrongDBName.GenWithStackByArgs(colDef.Name.Schema.O)
			return
		}
		if colDef.Name.Table.O != tName && len(colDef.Name.Table.O) != 0 {
			p.err = dbterror.ErrWrongTableName.GenWithStackByArgs(colDef.Name.Table.O)
			return
		}
	}
}

func (p *preprocessor) stmtType() string {
	switch p.stmtTp {
	case TypeDelete:
		return "DELETE"
	case TypeUpdate:
		return "UPDATE"
	case TypeInsert:
		return "INSERT"
	case TypeDrop:
		return "DROP"
	case TypeCreate:
		return "CREATE"
	case TypeAlter:
		return "ALTER"
	case TypeRename:
		return "DROP, ALTER"
	case TypeRepair:
		return "SELECT, INSERT"
	case TypeShow:
		return "SHOW"
	case TypeImportInto:
		return "IMPORT INTO"
	default:
		return "SELECT" // matches Select and uncaught cases.
	}
}

func (p *preprocessor) handleTableName(tn *ast.TableName) {
	if tn.Schema.L == "" {
		if slices.Contains(p.preprocessWith.cteCanUsed, tn.Name.L) {
			p.preprocessWith.UpdateCTEConsumerCount(tn.Name.L)
			return
		}

		currentDB := p.sctx.GetSessionVars().CurrentDB
		if currentDB == "" {
			p.err = errors.Trace(plannererrors.ErrNoDB)
			return
		}

		tn.Schema = ast.NewCIStr(currentDB)
	}

	if p.flag&inCreateOrDropTable > 0 {
		// The table may not exist in create table or drop table statement.
		if p.flag&inRepairTable > 0 {
			// Create stmt is in repair stmt, skip resolving the table to avoid error.
			return
		}
		// Create stmt is not in repair stmt, check the table not in repair list.
		if domainutil.RepairInfo.InRepairMode() {
			p.checkNotInRepair(tn)
		}
		return
	}
	// repairStmt: admin repair table A create table B ...
	// repairStmt's tableName is whether `inCreateOrDropTable` or `inRepairTable` flag.
	if p.flag&inRepairTable > 0 {
		p.handleRepairName(tn)
		return
	}

	if p.stmtTp == TypeSelect {
		if p.err = p.staleReadProcessor.OnSelectTable(tn); p.err != nil {
			return
		}
		if p.err = p.updateStateFromStaleReadProcessor(); p.err != nil {
			return
		}
	}

	table, err := p.tableByName(tn)
	if err != nil {
		p.err = err
		return
	}

	if !p.skipLockMDL() && !p.useInfoSchemaAsIs {
		table, err = tryLockMDLAndUpdateSchemaIfNecessary(p.ctx, p.sctx.GetPlanCtx(), ast.NewCIStr(tn.Schema.L), table, p.ensureInfoSchema())
		if err != nil {
			p.err = err
			return
		}
	}

	tableInfo := table.Meta()
	dbInfo, _ := infoschema.SchemaByTable(p.ensureInfoSchema(), tableInfo)
	// tableName should be checked as sequence object.
	if p.flag&inSequenceFunction > 0 {
		if !tableInfo.IsSequence() {
			p.err = infoschema.ErrWrongObject.GenWithStackByArgs(dbInfo.Name.O, tableInfo.Name.O, "SEQUENCE")
			return
		}
	}
	p.resolveCtx.AddTableName(&resolve.TableNameW{
		TableName: tn,
		DBInfo:    dbInfo,
		TableInfo: tableInfo,
	})
}

// lockRef records the FROM table and its alias (if any) for lock-clause name resolution.
type lockRef struct {
	table *ast.TableName
	alias ast.CIStr
}

type lockSelectCtx struct {
	// lockClauseTables are the TableName nodes that syntactically belong to this SELECT's locking
	// clause. They skip handleTableName because they are resolved later against the FROM clause.
	lockClauseTables map[*ast.TableName]struct{}
	aliasMap         map[string]lockRef
	qualifiedMap     map[schemaTableKey]lockRef
	// orderedRefs preserves the left-to-right FROM order for unqualified OF fallback.
	// For example, `FROM db1.t, db2.t` records `db1.t` before `db2.t`, so fallback resolution for `FOR UPDATE OF t` will try `db1.t` first.
	// When both aliased and unaliased entries share the same base name, checkLockClauseTables first
	// searches orderedRefs for an exact unaliased match, and only then falls back to aliased entries
	// for backward compatibility.
	orderedRefs []lockRef
}

func newLockSelectCtx(lockTables []*ast.TableName) lockSelectCtx {
	lockClauseTables := make(map[*ast.TableName]struct{}, len(lockTables))
	for _, tn := range lockTables {
		lockClauseTables[tn] = struct{}{}
	}
	return lockSelectCtx{
		lockClauseTables: lockClauseTables,
		aliasMap:         make(map[string]lockRef),
		qualifiedMap:     make(map[schemaTableKey]lockRef),
		orderedRefs:      make([]lockRef, 0),
	}
}

func (c *lockSelectCtx) collect(tableName *ast.TableName, asName ast.CIStr) {
	ref := lockRef{
		table: tableName,
		alias: asName,
	}
	if asName.L != "" {
		c.aliasMap[asName.L] = ref
	}
	if tableName.Schema.L != "" {
		qualifiedKey := newSchemaTableKey(tableName.Schema, tableName.Name)
		// Prefer an exact unaliased `schema.table` entry. If only aliased references exist in FROM,
		// keep one as the backward-compatibility fallback for `OF schema.table`.
		if asName.L == "" || c.qualifiedMap[qualifiedKey].table == nil {
			c.qualifiedMap[qualifiedKey] = ref
		}
		if asName.L != "" {
			// Keep backward compatibility for `OF schema.table` while also supporting `OF schema.alias`.
			c.qualifiedMap[newSchemaTableKey(tableName.Schema, asName)] = ref
		}
	}
	c.orderedRefs = append(c.orderedRefs, ref)
}

func (p *preprocessor) pushLockSelectCtx(sel *ast.SelectStmt) {
	var lockTables []*ast.TableName
	if sel.LockInfo != nil {
		lockTables = sel.LockInfo.Tables
	}
	p.lockSelectCtxStack = append(p.lockSelectCtxStack, newLockSelectCtx(lockTables))
}

func (p *preprocessor) getLockSelectCtxStackTop() *lockSelectCtx {
	if len(p.lockSelectCtxStack) == 0 {
		return nil
	}
	return &p.lockSelectCtxStack[len(p.lockSelectCtxStack)-1]
}

func (p *preprocessor) popLockSelectCtx() {
	if len(p.lockSelectCtxStack) == 0 {
		return
	}
	p.lockSelectCtxStack = p.lockSelectCtxStack[:len(p.lockSelectCtxStack)-1]
}

// checkLockClauseTables validates/attaches tables referenced by SELECT ... FOR UPDATE/LOCK IN SHARE MODE.
// It binds lock targets to the tables in FROM and keeps backward compatibility by accepting
// base-table names even when aliases exist, with a warning to guide users to explicit aliases.
// It rejects MV-related lock targets within the current SELECT.
func (p *preprocessor) checkLockClauseTables(stmt *ast.SelectStmt, lockCtx *lockSelectCtx) {
	if stmt.LockInfo == nil || stmt.LockInfo.LockType == ast.SelectLockNone {
		return
	}
	if lockCtx == nil {
		emptyCtx := newLockSelectCtx(nil)
		lockCtx = &emptyCtx
	}
	checkMViewLockTarget := func(target *ast.TableName) error {
		tNameW := p.resolveCtx.GetTableName(target)
		if tNameW == nil {
			// CTE references have no resolved table metadata.
			return nil
		}
		return CheckMViewUpdatable(p.sctx.GetSessionVars(), tNameW.TableInfo, target.Name.O, "SELECT")
	}
	if len(stmt.LockInfo.Tables) == 0 {
		// Derived queries and CTE bodies have their own SELECT contexts, so their
		// underlying tables must not become lock targets of this SELECT.
		for _, ref := range lockCtx.orderedRefs {
			if err := checkMViewLockTarget(ref.table); err != nil {
				p.err = err
				return
			}
		}
		return
	}
	warnedCompatRefs := make(map[string]struct{})
	hasResolvedLockTarget := false

	for _, ref := range stmt.LockInfo.Tables {
		name := ref.Name.L
		var matched lockRef
		var matchedByAlias bool

		if ref.Schema.L != "" {
			matched = lockCtx.qualifiedMap[newSchemaTableKey(ref.Schema, ref.Name)]
			matchedByAlias = matched.alias.L != "" && ref.Name.L == matched.alias.L
			if matchedByAlias {
				ref.IsAlias = true
			}
		} else if t, ok := lockCtx.aliasMap[name]; ok {
			ref.IsAlias = true
			matched = t
			matchedByAlias = true
		}

		// If still not found and the lock clause is unqualified, first try an exact unaliased match.
		// For example, `SELECT * FROM db.t AS a, db.t FOR UPDATE OF t` should resolve `t` to the
		// unaliased `db.t`, not to `a`. Only if no unaliased entry exists do we fall back to aliased
		// entries for backward compatibility. `SELECT * FROM db1.t, db2.t FOR UPDATE OF t` still
		// resolves `t` to `db1.t` because lockCtx.orderedRefs preserves the left-to-right FROM order.
		if matched.table == nil && ref.Schema.L == "" {
			for _, tblRef := range lockCtx.orderedRefs {
				if tblRef.alias.L == "" && tblRef.table.Name.L == name {
					matched = tblRef
					break
				}
			}
			if matched.table == nil {
				for _, tblRef := range lockCtx.orderedRefs {
					if tblRef.alias.L != "" && tblRef.table.Name.L == name {
						matched = tblRef
						break
					}
				}
			}
		}

		if matched.table == nil {
			if ref.Schema.L != "" {
				name = ref.Schema.O + "." + ref.Name.O
			} else {
				name = ref.Name.O
			}
			p.err = plannererrors.ErrUnknownTable.GenWithStackByArgs(name, "locking clause")
			break
		}

		// Keep backward compatibility: if an aliased table is referenced by its base name
		// in OF, accept it and emit a warning to guide users to the alias form.
		if !matchedByAlias && matched.alias.L != "" {
			warnKey := ref.Schema.L + "." + ref.Name.L + "->" + matched.alias.L
			if _, seen := warnedCompatRefs[warnKey]; !seen {
				p.sctx.GetSessionVars().StmtCtx.AppendWarning(errors.NewNoStackErrorf(
					"FOR UPDATE OF references the base table name while the table is aliased. Use the alias '%s' in OF to make the lock target explicit.",
					matched.alias.O,
				))
				warnedCompatRefs[warnKey] = struct{}{}
			}
		}

		tNameW := p.resolveCtx.GetTableName(matched.table)
		if tNameW == nil {
			// CTE has no *model.HintedTable, we need to skip it.
			continue
		}
		hasResolvedLockTarget = true

		p.resolveCtx.AddTableName(&resolve.TableNameW{
			TableName: ref,
			DBInfo:    tNameW.DBInfo,
			TableInfo: tNameW.TableInfo,
		})
	}
	if p.err != nil {
		return
	}

	for _, target := range stmt.LockInfo.Tables {
		if err := checkMViewLockTarget(target); err != nil {
			p.err = err
			return
		}
	}
	if !hasResolvedLockTarget {
		// CTE-only OF targets leave the executor's lock-all fallback active. Check
		// this SELECT's direct references without descending into derived queries or CTE bodies.
		for _, ref := range lockCtx.orderedRefs {
			if err := checkMViewLockTarget(ref.table); err != nil {
				p.err = err
				return
			}
		}
	}
}

func (p *preprocessor) checkNotInRepair(tn *ast.TableName) {
	tableInfo, dbInfo := domainutil.RepairInfo.GetRepairedTableInfoByTableName(tn.Schema.L, tn.Name.L)
	if dbInfo == nil {
		return
	}
	if tableInfo != nil {
		p.err = dbterror.ErrWrongTableName.GenWithStackByArgs(tn.Name.L, "this table is in repair")
	}
}

func (p *preprocessor) handleRepairName(tn *ast.TableName) {
	// Check the whether the repaired table is system table.
	if metadef.IsMemOrSysDB(tn.Schema.L) {
		p.err = dbterror.ErrRepairTableFail.GenWithStackByArgs("memory or system database is not for repair")
		return
	}
	tableInfo, dbInfo := domainutil.RepairInfo.GetRepairedTableInfoByTableName(tn.Schema.L, tn.Name.L)
	// tableName here only has the schema rather than DBInfo.
	if dbInfo == nil {
		p.err = dbterror.ErrRepairTableFail.GenWithStackByArgs("database " + tn.Schema.L + " is not in repair")
		return
	}
	if tableInfo == nil {
		p.err = dbterror.ErrRepairTableFail.GenWithStackByArgs("table " + tn.Name.L + " is not in repair")
		return
	}
	p.sctx.SetValue(domainutil.RepairedTable, tableInfo)
	p.sctx.SetValue(domainutil.RepairedDatabase, dbInfo)
}

func (p *preprocessor) resolveShowStmt(node *ast.ShowStmt) {
	if node.DBName == "" {
		if node.Table != nil && node.Table.Schema.L != "" {
			node.DBName = node.Table.Schema.O
		} else {
			node.DBName = p.sctx.GetSessionVars().CurrentDB
		}
	} else if node.Table != nil && node.Table.Schema.L == "" {
		node.Table.Schema = ast.NewCIStr(node.DBName)
	}
	if node.User != nil && node.User.CurrentUser {
		// Fill the Username and Hostname with the current user.
		currentUser := p.sctx.GetSessionVars().User
		if currentUser != nil {
			node.User.Username = currentUser.Username
			node.User.Hostname = currentUser.Hostname
			node.User.AuthUsername = currentUser.AuthUsername
			node.User.AuthHostname = currentUser.AuthHostname
		}
	}
}

func (p *preprocessor) resolveExecuteStmt(node *ast.ExecuteStmt) {
	prepared, err := GetPreparedStmt(node, p.sctx.GetSessionVars())
	if err != nil {
		p.err = err
		return
	}

	if p.err = p.staleReadProcessor.OnExecutePreparedStmt(prepared.SnapshotTSEvaluator); p.err == nil {
		if p.err = p.updateStateFromStaleReadProcessor(); p.err != nil {
			return
		}
	}
}

func (*preprocessor) resolveCreateTableStmt(node *ast.CreateTableStmt) {
	for _, val := range node.Constraints {
		if val.Refer != nil && val.Refer.Table.Schema.String() == "" {
			val.Refer.Table.Schema = node.Table.Schema
		}
	}
}

func (p *preprocessor) resolveAlterTableStmt(node *ast.AlterTableStmt) {
	for _, spec := range node.Specs {
		if spec.Tp == ast.AlterTableRenameTable {
			p.flag |= inCreateOrDropTable
			break
		}
		if spec.Tp == ast.AlterTableAddConstraint && spec.Constraint.Refer != nil {
			table := spec.Constraint.Refer.Table
			if table.Schema.L == "" && node.Table.Schema.L != "" {
				table.Schema = ast.NewCIStr(node.Table.Schema.L)
			}
			if spec.Constraint.Tp == ast.ConstraintForeignKey {
				// when foreign_key_checks is off, should ignore err when refer table is not exists.
				p.flag |= inCreateOrDropTable
			}
		}
	}
}

func (p *preprocessor) resolveCreateSequenceStmt(stmt *ast.CreateSequenceStmt) {
	sName := stmt.Name.Name.String()
	if util.IsInCorrectIdentifierName(sName) {
		p.err = dbterror.ErrWrongTableName.GenWithStackByArgs(sName)
		return
	}
}

func (p *preprocessor) checkFuncCastExpr(node *ast.FuncCastExpr) {
	if node.Tp.ArrayType().GetType() == mysql.TypeGeometry {
		p.err = plannererrors.ErrNotSupportedYet.GenWithStackByArgs("spatial type casts")
		return
	}
	if node.Tp.EvalType() == types.ETDecimal {
		if node.Tp.GetFlen() >= node.Tp.GetDecimal() && node.Tp.GetFlen() <= mysql.MaxDecimalWidth && node.Tp.GetDecimal() <= mysql.MaxDecimalScale {
			// valid
			return
		}

		var buf strings.Builder
		restoreCtx := format.NewRestoreCtx(format.DefaultRestoreFlags, &buf)
		if err := node.Expr.Restore(restoreCtx); err != nil {
			p.err = err
			return
		}
		if node.Tp.GetFlen() < node.Tp.GetDecimal() {
			p.err = types.ErrMBiggerThanD.GenWithStackByArgs(buf.String())
			return
		}
		if node.Tp.GetFlen() > mysql.MaxDecimalWidth {
			p.err = types.ErrTooBigPrecision.GenWithStackByArgs(node.Tp.GetFlen(), buf.String(), mysql.MaxDecimalWidth)
			return
		}
		if node.Tp.GetDecimal() > mysql.MaxDecimalScale {
			p.err = types.ErrTooBigScale.GenWithStackByArgs(node.Tp.GetDecimal(), buf.String(), mysql.MaxDecimalScale)
			return
		}
	}
	if node.Tp.EvalType() == types.ETDatetime {
		if node.Tp.GetDecimal() > types.MaxFsp {
			p.err = types.ErrTooBigPrecision.GenWithStackByArgs(node.Tp.GetDecimal(), "CAST", types.MaxFsp)
			return
		}
	}
}

func (p *preprocessor) updateStateFromStaleReadProcessor() error {
	if p.initedLastSnapshotTS {
		return nil
	}

	if p.IsStaleness = p.staleReadProcessor.IsStaleness(); p.IsStaleness {
		p.LastSnapshotTS = p.staleReadProcessor.GetStalenessReadTS()
		p.SnapshotTSEvaluator = p.staleReadProcessor.GetStalenessTSEvaluatorForPrepare()
		p.InfoSchema = p.staleReadProcessor.GetStalenessInfoSchema()
		p.InfoSchema = &infoschema.SessionExtendedInfoSchema{InfoSchema: p.InfoSchema}
		// If the select statement was like 'select * from t as of timestamp ...' or in a stale read transaction
		// or is affected by the tidb_read_staleness session variable, then the statement will be makred as isStaleness
		// in stmtCtx
		if p.flag&initTxnContextProvider != 0 {
			p.sctx.GetSessionVars().StmtCtx.IsStaleness = true
			if !p.sctx.GetSessionVars().InTxn() {
				txnManager := sessiontxn.GetTxnManager(p.sctx)
				newTxnRequest := &sessiontxn.EnterNewTxnRequest{
					Type:     sessiontxn.EnterNewTxnWithReplaceProvider,
					Provider: staleread.NewStalenessTxnContextProvider(p.sctx, p.LastSnapshotTS, p.InfoSchema),
				}
				if err := txnManager.EnterNewTxn(context.TODO(), newTxnRequest); err != nil {
					return err
				}
				if err := txnManager.OnStmtStart(context.TODO(), txnManager.GetCurrentStmt()); err != nil {
					return err
				}
				p.sctx.GetSessionVars().TxnCtx.StaleReadTs = p.LastSnapshotTS
			}
		}
	}
	p.initedLastSnapshotTS = true
	return nil
}

// ensureInfoSchema get the infoschema from the preprocessor.
// there some situations:
//   - the stmt specifies the schema version.
//   - session variable
//   - transaction context
func (p *preprocessor) ensureInfoSchema() infoschema.InfoSchema {
	if p.InfoSchema != nil {
		return p.InfoSchema
	}

	p.InfoSchema = sessiontxn.GetTxnManager(p.sctx).GetTxnInfoSchema()
	return p.InfoSchema
}

func (p *preprocessor) hasAutoConvertWarning(colDef *ast.ColumnDef) bool {
	sessVars := p.sctx.GetSessionVars()
	if !sessVars.SQLMode.HasStrictMode() && colDef.Tp.GetType() == mysql.TypeVarchar {
		colDef.Tp.SetType(mysql.TypeBlob)
		if colDef.Tp.GetCharset() == charset.CharsetBin {
			sessVars.StmtCtx.AppendWarning(dbterror.ErrAutoConvert.FastGenByArgs(colDef.Name.Name.O, "VARBINARY", "BLOB"))
		} else {
			sessVars.StmtCtx.AppendWarning(dbterror.ErrAutoConvert.FastGenByArgs(colDef.Name.Name.O, "VARCHAR", "TEXT"))
		}
		return true
	}
	return false
}

func tryLockMDLAndUpdateSchemaIfNecessary(ctx context.Context, sctx base.PlanContext, dbName ast.CIStr, tbl table.Table, is infoschema.InfoSchema) (retTbl table.Table, err error) {
	sessVars := sctx.GetSessionVars()
	tblMeta := tbl.Meta()
	if sessVars.TxnCtx.EnableMDL &&
		is.SchemaMetaVersion() != 0 &&
		sessVars.SnapshotInfoschema == nil &&
		!sessVars.TxnCtx.IsStaleness &&
		tblMeta.TempTableType == model.TempTableNone &&
		tblMeta.State == model.StatePublic {
		if IsAutoCommitTxn(sessVars) && sessVars.StmtCtx.IsReadOnly {
			if sessVars.StmtCtx.RelatedTableIDs == nil {
				sessVars.StmtCtx.RelatedTableIDs = make(map[int64]struct{}, 1)
			}
			sessVars.StmtCtx.RelatedTableIDs[tblMeta.ID] = struct{}{}
			return tbl, nil
		}
		if !sessVars.InRestrictedSQL && sessVars.StmtCtx.IsReadOnly {
			if _, locked := sessVars.GetRelatedTableForMDL().Load(tblMeta.ID); locked {
				roTables := sessVars.GetRelatedTableForReadOnly()
				if _, roOK := roTables.Load(tblMeta.ID); !roOK {
					roTables.Store(tblMeta.ID, dbName)
				}
				if sessVars.StmtCtx.RelatedTableIDs == nil {
					sessVars.StmtCtx.RelatedTableIDs = make(map[int64]struct{}, 1)
				}
				sessVars.StmtCtx.RelatedTableIDs[tblMeta.ID] = struct{}{}
				return tbl, nil
			}
		}
	}

	skipLock := false
	var lockedID int64

	defer func() {
		// if the table is not in public state, avoid running any queries on it. This verification is actually
		// not related to the MDL, but it's a good place to put it.
		//
		// This function may return a new table, so we need to check the return value in the `defer` block.
		if err == nil {
			if retTbl.Meta().State != model.StatePublic {
				err = infoschema.ErrTableNotExists.FastGenByArgs(dbName.L, retTbl.Meta().Name.L)
				retTbl = nil
			}
		}

		if err == nil {
			if sctx.GetSessionVars().StmtCtx.RelatedTableIDs == nil {
				sctx.GetSessionVars().StmtCtx.RelatedTableIDs = make(map[int64]struct{})
			}
			sctx.GetSessionVars().StmtCtx.RelatedTableIDs[retTbl.Meta().ID] = struct{}{}
		}

		if lockedID != 0 && err != nil {
			// because `err != nil`, the `retTbl` is `nil` and the `tbl` can also be `nil` here. We use the `lockedID` instead.
			sctx.GetSessionVars().GetRelatedTableForMDL().Delete(lockedID)
		}
	}()

	if !sctx.GetSessionVars().TxnCtx.EnableMDL {
		vars := sctx.GetSessionVars()
		if vars.SnapshotInfoschema != nil || vars.TxnCtx.IsStaleness || tbl.Meta().TempTableType == model.TempTableLocal {
			return tbl, nil
		}
		// Publish the first access before checking the latest flag. Either the
		// DDL sees this transaction, or this access sees its published flag.
		tables := vars.GetRelatedTableForReadOnly()
		if _, loaded := tables.LoadOrStore(tbl.Meta().ID, dbName); !loaded {
			dbInfo, exists := is.SchemaByName(dbName)
			latestIS := sctx.GetLatestISWithoutSessExt()
			latestDB, latestExists := latestIS.SchemaByName(dbName)
			if exists && latestExists && dbInfo.ReadOnly != latestDB.ReadOnly {
				tables.Delete(tbl.Meta().ID)
				return nil, domain.ErrInfoSchemaChanged.GenWithStack("public schema %s read only state has changed", dbInfo.Name.L)
			}
		}
		failpoint.InjectCall("afterCheckSchemaReadOnlyWithoutMDL", dbName)
		return tbl, nil
	}
	if is.SchemaMetaVersion() == 0 {
		return tbl, nil
	}
	if sctx.GetSessionVars().SnapshotInfoschema != nil {
		return tbl, nil
	}
	if sctx.GetSessionVars().TxnCtx.IsStaleness {
		return tbl, nil
	}
	if tbl.Meta().TempTableType == model.TempTableLocal {
		// Don't attach, don't lock.
		return tbl, nil
	} else if tbl.Meta().TempTableType == model.TempTableGlobal {
		skipLock = true
	}
	if IsAutoCommitTxn(sctx.GetSessionVars()) && sctx.GetSessionVars().StmtCtx.IsReadOnly {
		return tbl, nil
	}
	// Internal sessions do not take MDL on DDL framework system tables
	// (`mysql.tidb_ddl_job`, `tidb_ddl_reorg`, `tidb_ddl_history`, `tidb_mdl_info`,
	// `tidb_ddl_notifier`): the DDL framework and MDL syncer read/write them on
	// internal sessions, so taking MDL there risks circular blocking when upgrade
	// DDL alters those tables (for example `mysql.tidb_mdl_info`). Place this above
	// the read-only skip so optimistic DDL transactions keep retry eligibility and
	// latest-table refresh, and validate non-readonly writes at commit via schema
	// deltas. Other system and user tables still take MDL, see issue #71055.
	if sctx.GetSessionVars().InRestrictedSQL && isDDLSystemTable(dbName.L, tbl.Meta().Name.L) {
		skipLock = true
		if !sctx.GetSessionVars().StmtCtx.IsReadOnly && tbl.Meta().TempTableType == model.TempTableNone {
			sctx.GetSessionVars().RecordSkippedMDL(tbl.Meta(), false)
		}
	}
	// Non-pessimistic read-only statements in internal explicit transactions skip MDL so
	// long scans (such as TTL scans) do not stall DDL. Active internal sessions keep GC
	// blocked at their startTS, keeping snapshot reads safe; if the transaction later
	// writes, the recorded table IDs are validated against schema deltas at commit and
	// transparent write-only retry is disabled.
	if sctx.GetSessionVars().InRestrictedSQL &&
		sctx.GetSessionVars().StmtCtx.IsReadOnly &&
		!sctx.GetSessionVars().TxnCtx.IsPessimistic &&
		!sctx.GetSessionVars().BulkDMLEnabled &&
		!isTxnPipelined(sctx) &&
		!skipLock {
		if _, locked := sctx.GetSessionVars().GetRelatedTableForMDL().Load(tbl.Meta().ID); locked {
			return tbl, nil
		}
		roTables := sctx.GetSessionVars().GetRelatedTableForReadOnly()
		if _, loaded := roTables.LoadOrStore(tbl.Meta().ID, dbName); !loaded {
			dbInfo, exists := is.SchemaByName(dbName)
			latestIS := sctx.GetLatestISWithoutSessExt()
			latestDB, latestExists := latestIS.SchemaByName(dbName)
			if exists && latestExists && dbInfo.ReadOnly != latestDB.ReadOnly {
				roTables.Delete(tbl.Meta().ID)
				return nil, domain.ErrInfoSchemaChanged.GenWithStack("public schema %s read only state has changed", dbInfo.Name.L)
			}
		}
		sctx.GetSessionVars().RecordSkippedMDL(tbl.Meta(), true)
		return tbl, nil
	}
	tableInfo := tbl.Meta()
	dbInfo, _ := is.SchemaByName(dbName)
	// Activation must recheck these accesses even with MDL: a database-level
	// read-only job does not acquire the table's metadata lock.
	sctx.GetSessionVars().GetRelatedTableForReadOnly().Store(tableInfo.ID, dbName)
	if _, ok := sctx.GetSessionVars().GetRelatedTableForMDL().Load(tableInfo.ID); !ok {
		if se, ok := is.(*infoschema.SessionExtendedInfoSchema); ok && skipLock && se.MdlTables != nil {
			if _, ok := se.MdlTables.TableByID(tableInfo.ID); ok {
				// Already attach.
				return tbl, nil
			}
		}

		// We need to write 0 to the map to block the txn.
		// If we don't write 0, consider the following case:
		// the background mdl check loop gets the mdl lock from this txn. But the domain infoSchema may be changed before writing the ver to the map.
		// In this case, this TiDB wrongly gets the mdl lock.
		if !skipLock {
			sctx.GetSessionVars().GetRelatedTableForMDL().Store(tableInfo.ID, int64(0))
			lockedID = tableInfo.ID
		}
		latestIS := sctx.GetLatestISWithoutSessExt().(infoschema.InfoSchema)
		domainSchemaVer := latestIS.SchemaMetaVersion()
		tbl, err = latestIS.TableByName(ctx, dbName, tableInfo.Name)
		if err != nil {
			return nil, err
		}
		dbInfoLatest, _ := latestIS.SchemaByName(dbName)
		if dbInfo == nil || dbInfoLatest == nil || dbInfo.ReadOnly != dbInfoLatest.ReadOnly {
			return nil, domain.ErrInfoSchemaChanged.GenWithStack("public schema %s read only state has changed", dbName.L)
		}
		if !skipLock {
			sctx.GetSessionVars().GetRelatedTableForMDL().Store(tbl.Meta().ID, domainSchemaVer)
			lockedID = tbl.Meta().ID
		}
		// Check the table change, if adding new public index or modify a column, we need to handle them.
		if tbl.Meta().Revision != tableInfo.Revision && !sctx.GetSessionVars().IsPessimisticReadConsistency() {
			var copyTableInfo *model.TableInfo

			infoIndices := make(map[string]int64, len(tableInfo.Indices))
			for _, idx := range tableInfo.Indices {
				infoIndices[idx.Name.L] = idx.ID
			}

			for i, idx := range tbl.Meta().Indices {
				if idx.State != model.StatePublic {
					continue
				}
				id, found := infoIndices[idx.Name.L]
				if !found || id != idx.ID {
					if copyTableInfo == nil {
						copyTableInfo = tbl.Meta().Clone()
					}
					copyTableInfo.Indices[i].State = model.StateWriteReorganization
					dbInfo, _ := latestIS.SchemaByName(dbName)
					allocs := autoid.NewAllocatorsFromTblInfo(latestIS.GetAutoIDRequirement(), dbInfo.ID, copyTableInfo)
					tbl, err = table.TableFromMeta(allocs, copyTableInfo)
					if err != nil {
						return nil, err
					}
				}
			}
			// Check the column change.
			infoColumns := make(map[string]int64, len(tableInfo.Columns))
			for _, col := range tableInfo.Columns {
				infoColumns[col.Name.L] = col.ID
			}
			for _, col := range tbl.Meta().Columns {
				if col.State != model.StatePublic {
					continue
				}
				colid, found := infoColumns[col.Name.L]
				if found && colid != col.ID {
					logutil.BgLogger().Info("public column changed",
						zap.String("column", col.Name.L), zap.String("old_col", col.Name.L),
						zap.Int64("new id", col.ID), zap.Int64("old id", col.ID))
					return nil, domain.ErrInfoSchemaChanged.GenWithStack("public column %s has changed", col.Name)
				}
			}
		}

		se, ok := is.(*infoschema.SessionExtendedInfoSchema)
		if !ok {
			logutil.BgLogger().Error("InfoSchema is not SessionExtendedInfoSchema", zap.Stack("stack"))
			return nil, errors.New("InfoSchema is not SessionExtendedInfoSchema")
		}
		if se.MdlTables != nil {
			if attachedTbl, attached := se.MdlTables.TableByID(tbl.Meta().ID); attached {
				if attachedTbl.Meta().Revision != tbl.Meta().Revision {
					return nil, domain.ErrInfoSchemaChanged.GenWithStack("table %s.%s has changed", dbName.L, tbl.Meta().Name.L)
				}
				return attachedTbl, nil
			}
		}
		db, _ := infoschema.SchemaByTable(latestIS, tbl.Meta())
		err = se.UpdateTableInfo(db, tbl)
		if err != nil {
			return nil, err
		}
		if tbl.Meta().ID != tableInfo.ID || hasNewColumnID(tableInfo, tbl.Meta()) {
			// The table was replaced under a new ID, for example by TRUNCATE
			// TABLE or EXCHANGE PARTITION, or has a column under an ID the
			// transaction's schema does not have, for example after a MODIFY
			// COLUMN that rewrites the rows. The DDL moved the masking policies
			// to the new IDs, which the transaction's schema has no policy for,
			// so resolve the policies of the table in the schema it was taken
			// from.
			se.SetMaskingPolicySchema(tableInfo.ID, tbl.Meta().ID, latestIS)
		}
		curTxn, err := sctx.Txn(false)
		if err != nil {
			return nil, err
		}
		if curTxn.Valid() {
			curTxn.SetOption(kv.TableToColumnMaps, nil)
		}
	}
	if mvBase := tbl.Meta().MaterializedViewBase; !skipLock && !sctx.GetSessionVars().StmtCtx.IsReadOnly &&
		tbl.Meta().State == model.StatePublic && mvBase != nil && mvBase.MLogID != 0 {
		// Writes also depend on the implicit MLog schema. Pin it in the same
		// transaction InfoSchema so execution and cached plans use the schema
		// protected by MDL until the transaction ends.
		mlogTable, ok := is.TableByID(ctx, mvBase.MLogID)
		if !ok {
			// The base table may have been upgraded to include a MLog that was
			// created after this transaction's original InfoSchema.
			mlogTable, ok = sctx.GetLatestISWithoutSessExt().(infoschema.InfoSchema).TableByID(ctx, mvBase.MLogID)
		}
		if !ok {
			return nil, errors.Errorf("cannot get materialized view log table id=%d (base=%s id=%d)",
				mvBase.MLogID, tbl.Meta().Name.O, tbl.Meta().ID)
		}
		if _, err = tryLockMDLAndUpdateSchemaIfNecessary(ctx, sctx, dbName, mlogTable, is); err != nil {
			return nil, err
		}
	}
	return tbl, nil
}

// hasNewColumnID reports whether newInfo has a public column whose ID is not
// a public column of oldInfo. During an online MODIFY COLUMN the new column
// takes its ID before it becomes public, and the policy moves to that ID only
// when it does, so only public columns are compared.
func hasNewColumnID(oldInfo, newInfo *model.TableInfo) bool {
	if oldInfo == newInfo || oldInfo.UpdateTS == newInfo.UpdateTS {
		return false
	}
	public := make(map[int64]struct{}, len(oldInfo.Columns))
	for _, col := range oldInfo.Columns {
		if col.State == model.StatePublic {
			public[col.ID] = struct{}{}
		}
	}
	for _, col := range newInfo.Columns {
		if col.State != model.StatePublic {
			continue
		}
		if _, ok := public[col.ID]; !ok {
			return true
		}
	}
	return false
}

func isTxnPipelined(sctx base.PlanContext) bool {
	txn, err := sctx.Txn(false)
	return err == nil && txn != nil && txn.Valid() && txn.IsPipelined()
}

func isDDLSystemTable(dbLowerName, tblLowerName string) bool {
	if !metadef.IsSystemDB(dbLowerName) {
		return false
	}
	switch tblLowerName {
	case metadef.TiDBDDLJobTableName,
		metadef.TiDBDDLReorgTableName,
		metadef.TiDBDDLHistoryTableName,
		metadef.TiDBMDLInfoTableName,
		metadef.TiDBDDLNotifierTableName:
		return true
	default:
		return false
	}
}

// skipLockMDL returns true if the preprocessor should skip the lock of MDL.
func (p *preprocessor) skipLockMDL() bool {
	// skip lock mdl for IMPORT INTO statement,
	// because it's a batch process and will do both DML and DDL.
	// skip lock mdl for ANALYZE statement.
	return p.flag&inImportInto > 0 || p.flag&inAnalyze > 0
}

// aliasChecker is used to check the alias of the table in delete statement.
//
//	for example: delete tt1 from t1 tt1,(select max(id) id from t2)tt2 where tt1.id<=tt2.id
//	  `delete tt1` will be transformed to `delete current_database.t1` by default.
//	   because `tt1` cannot be used as alias in delete statement.
//	   so we have to set `tt1` as alias by aliasChecker.
type aliasChecker struct{}

func (*aliasChecker) Enter(in ast.Node) bool {
	if deleteStmt, ok := in.(*ast.DeleteStmt); ok {
		// 1. check the tableRefs of deleteStmt to find the alias
		var aliases []*ast.CIStr
		if deleteStmt.TableRefs != nil && deleteStmt.TableRefs.TableRefs != nil {
			tableRefs := deleteStmt.TableRefs.TableRefs
			if val := getTableRefsAlias(tableRefs.Left); val != nil {
				aliases = append(aliases, val)
			}
			if val := getTableRefsAlias(tableRefs.Right); val != nil {
				aliases = append(aliases, val)
			}
		}
		// 2. check the Tables to tag the alias
		if deleteStmt.Tables != nil && deleteStmt.Tables.Tables != nil {
			for _, table := range deleteStmt.Tables.Tables {
				if table.Schema.String() != "" {
					continue
				}
				for _, alias := range aliases {
					if table.Name.L == alias.L {
						table.IsAlias = true
						break
					}
				}
			}
		}
		return true
	}
	return false
}

func getTableRefsAlias(tableRefs ast.ResultSetNode) *ast.CIStr {
	switch v := tableRefs.(type) {
	case *ast.Join:
		if v.Left != nil {
			return getTableRefsAlias(v.Left)
		}
	case *ast.TableSource:
		return &v.AsName
	}
	return nil
}

func (*aliasChecker) Leave(ast.Node) bool {
	return true
}
