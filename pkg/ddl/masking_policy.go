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

package ddl

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/ddl/logutil"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/meta"
	maskingmeta "github.com/pingcap/tidb/pkg/meta/masking"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/format"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/filter"
	"github.com/pingcap/tidb/pkg/util/mviewutil"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"go.uber.org/zap"
)

func (w *worker) onCreateMaskingPolicy(jobCtx *jobContext, job *model.Job) (ver int64, _ error) {
	args, err := model.GetMaskingPolicyArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	if args.Policy == nil {
		job.State = model.JobStateCancelled
		return ver, errors.New("masking policy args missing policy info")
	}
	policyInfo, replaceOnExist := args.Policy, args.ReplaceOnExist
	policyInfo.State = model.StateNone
	submittedColumn := policyInfo.ColumnName

	// Resolve the target on a copy: policyInfo is the job's args, which the
	// reschedule step persists, and the next run needs the submitted column
	// name to bind the expression to a renamed column.
	target := policyInfo.Clone()
	tblInfo, err := validateMaskingPolicyTarget(jobCtx.stepCtx, jobCtx.infoCache, target)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	if rescheduleMaskingPolicyJobForTarget(job, target) {
		return ver, nil
	}
	policyInfo.DBName, policyInfo.TableName, policyInfo.ColumnName = target.DBName, target.TableName, target.ColumnName
	// A rename may finish between submitter validation and worker execution.
	// Rebind and validate the expression against the refreshed column metadata.
	policyInfo.Expression, err = rewriteMaskingPolicyExprColumnName(policyInfo.Expression, submittedColumn, policyInfo.ColumnName)
	if err == nil {
		policyInfo.Expression, err = normalizeMaskingPolicyExprColumnNames(policyInfo.Expression)
	}
	if err == nil {
		col := findColumnInfoByID(tblInfo.Columns, policyInfo.ColumnID)
		err = validateMaskingPolicyExpression(w.sess.Context, tblInfo, col, policyInfo.Expression)
	}
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	rebindMaskingPolicyJob(job, policyInfo, submittedColumn)

	existPolicy, err := w.getMaskingPoliciesByTableIDFromSysTable(jobCtx.stepCtx, policyInfo.TableID)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}

	for _, p := range existPolicy {
		if p.Name.L == policyInfo.Name.L {
			if p.ColumnID != policyInfo.ColumnID {
				job.State = model.JobStateCancelled
				return ver, errors.WithMessage(meta.ErrMaskingPolicyExists, "masking policy already exists on another column")
			}
			if !replaceOnExist {
				job.State = model.JobStateCancelled
				return ver, errors.WithMessage(meta.ErrMaskingPolicyExists, "masking policy already exists")
			}

			replacePolicy := p.Clone()
			// Keep persisted names/IDs synced if table/column was renamed after policy creation.
			replacePolicy.DBName = policyInfo.DBName
			replacePolicy.TableName = policyInfo.TableName
			replacePolicy.TableID = policyInfo.TableID
			replacePolicy.ColumnName = policyInfo.ColumnName
			replacePolicy.ColumnID = policyInfo.ColumnID
			replacePolicy.Expression = policyInfo.Expression
			replacePolicy.Status = policyInfo.Status
			replacePolicy.MaskingType = policyInfo.MaskingType
			replacePolicy.RestrictOps = policyInfo.RestrictOps
			replacePolicy.UpdatedAt = policyInfo.UpdatedAt
			if err = checkMaskingPolicyMaterializedViewDependencies(jobCtx, tblInfo.DBID, replacePolicy); err != nil {
				job.State = model.JobStateCancelled
				return ver, err
			}
			if err = w.updateMaskingPolicyInSysTable(jobCtx, replacePolicy); err != nil {
				job.State = model.JobStateCancelled
				return ver, errors.Trace(err)
			}

			job.SchemaID = replacePolicy.ID
			ver, err = updateSchemaVersion(jobCtx, job)
			if err != nil {
				return ver, errors.Trace(err)
			}
			job.FinishDBJob(model.JobStateDone, model.StatePublic, ver, nil)
			return ver, nil
		}
	}

	switch policyInfo.State {
	case model.StateNone:
		if err = checkMaskingPolicyMaterializedViewDependencies(jobCtx, tblInfo.DBID, policyInfo); err != nil {
			job.State = model.JobStateCancelled
			return ver, err
		}
		policyInfo.State = model.StatePublic
		if err = w.insertMaskingPolicyIntoSysTable(jobCtx, policyInfo); err != nil {
			job.State = model.JobStateCancelled
			return ver, errors.Trace(err)
		}

		job.SchemaID = policyInfo.ID
		ver, err = updateSchemaVersion(jobCtx, job)
		if err != nil {
			return ver, errors.Trace(err)
		}
		job.FinishDBJob(model.JobStateDone, model.StatePublic, ver, nil)
		return ver, nil
	default:
		return ver, dbterror.ErrInvalidDDLState.GenWithStackByArgs("masking policy", policyInfo.State)
	}
}

func (w *worker) onAlterMaskingPolicy(jobCtx *jobContext, job *model.Job) (ver int64, _ error) {
	args, err := model.GetMaskingPolicyArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	if args.Policy == nil {
		job.State = model.JobStateCancelled
		return ver, errors.New("masking policy args missing policy info")
	}

	oldPolicy, err := w.getMaskingPolicyByIDFromSysTable(jobCtx.stepCtx, args.PolicyID)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	if oldPolicy == nil {
		job.State = model.JobStateCancelled
		policyName := args.PolicyName
		if args.Policy != nil {
			policyName = args.Policy.Name
		}
		return ver, meta.ErrMaskingPolicyNotExists.GenWithStackByArgs(policyName.O)
	}

	tblInfo, err := validateMaskingPolicyTarget(jobCtx.stepCtx, jobCtx.infoCache, oldPolicy)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	if rescheduleMaskingPolicyJobForTarget(job, oldPolicy) {
		return ver, nil
	}

	newPolicy := oldPolicy.Clone()
	submittedColumn := newPolicy.ColumnName
	checkDependencies := oldPolicy.Status != model.MaskingPolicyStatusEnable
	switch args.AlterAction {
	case model.MaskingPolicyAlterEnable, model.MaskingPolicyAlterDisable:
		newPolicy.Status = args.Policy.Status
	case model.MaskingPolicyAlterExpression:
		newPolicy.Expression = args.Policy.Expression
		newPolicy.MaskingType = args.Policy.MaskingType
	case model.MaskingPolicyAlterRestrictOn:
		newPolicy.RestrictOps = args.Policy.RestrictOps
	default:
		// Jobs written before AlterAction was introduced contain a full replacement.
		checkDependencies = true
		newPolicy.Expression = args.Policy.Expression
		newPolicy.Status = args.Policy.Status
		newPolicy.MaskingType = args.Policy.MaskingType
		newPolicy.RestrictOps = args.Policy.RestrictOps
	}
	if args.AlterAction != model.MaskingPolicyAlterEnable &&
		args.AlterAction != model.MaskingPolicyAlterDisable &&
		args.AlterAction != model.MaskingPolicyAlterRestrictOn {
		// A rename can finish after the submitter validated this expression.
		// Bind its column reference to the current name before validating again.
		submittedColumn = args.Policy.ColumnName
		if submittedColumn.L != newPolicy.ColumnName.L {
			newPolicy.Expression, err = rewriteMaskingPolicyExprColumnName(newPolicy.Expression, args.Policy.ColumnName, newPolicy.ColumnName)
			if err != nil {
				job.State = model.JobStateCancelled
				return ver, errors.Trace(err)
			}
		}
		col := findColumnInfoByID(tblInfo.Columns, newPolicy.ColumnID)
		if err := validateMaskingPolicyExpression(w.sess.Context, tblInfo, col, newPolicy.Expression); err != nil {
			job.State = model.JobStateCancelled
			return ver, errors.Trace(err)
		}
	}
	rebindMaskingPolicyJob(job, newPolicy, submittedColumn)
	if checkDependencies {
		if err = checkMaskingPolicyMaterializedViewDependencies(jobCtx, tblInfo.DBID, newPolicy); err != nil {
			job.State = model.JobStateCancelled
			return ver, err
		}
	}
	newPolicy.UpdatedAt = args.Policy.UpdatedAt
	if err = w.updateMaskingPolicyInSysTable(jobCtx, newPolicy); err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}

	ver, err = updateSchemaVersion(jobCtx, job)
	if err != nil {
		return ver, errors.Trace(err)
	}
	job.FinishDBJob(model.JobStateDone, model.StatePublic, ver, nil)
	return ver, nil
}

func (w *worker) onDropMaskingPolicy(jobCtx *jobContext, job *model.Job) (ver int64, _ error) {
	args, err := model.GetMaskingPolicyArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}

	policyInfo, err := w.getMaskingPolicyByIDFromSysTable(jobCtx.stepCtx, args.PolicyID)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	if policyInfo == nil {
		job.State = model.JobStateCancelled
		return ver, meta.ErrMaskingPolicyNotExists.GenWithStackByArgs(args.PolicyName.O)
	}
	// A table rename keeps the names of its policies in the system table synced.
	if rescheduleMaskingPolicyJobForTarget(job, policyInfo) {
		return ver, nil
	}
	policyInfo.State = model.StateNone
	rebindMaskingPolicyJob(job, policyInfo, policyInfo.ColumnName)
	if err = w.deleteMaskingPolicyFromSysTable(jobCtx, policyInfo.ID); err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}

	ver, err = updateSchemaVersion(jobCtx, job)
	if err != nil {
		return ver, errors.Trace(err)
	}
	job.FinishDBJob(model.JobStateDone, model.StateNone, ver, nil)
	return ver, nil
}

func (w *worker) getMaskingPolicyByNameFromSysTable(ctx context.Context, policyName ast.CIStr) (*model.MaskingPolicyInfo, error) {
	policies, err := w.queryMaskingPoliciesFromSysTable(ctx, queryMaskingPolicyByNameFromSysTable, policyName.O)
	if err != nil {
		return nil, err
	}
	if len(policies) == 0 {
		return nil, nil
	}
	return policies[0], nil
}

func (w *worker) getMaskingPolicyByTableColumnFromSysTable(ctx context.Context, tableID, columnID int64) (*model.MaskingPolicyInfo, error) {
	policies, err := w.queryMaskingPoliciesFromSysTable(ctx, queryMaskingPolicyByTableColumnFromSysTable, tableID, columnID)
	if err != nil {
		return nil, err
	}
	if len(policies) == 0 {
		return nil, nil
	}
	return policies[0], nil
}

func (w *worker) getMaskingPolicyByIDFromSysTable(ctx context.Context, policyID int64) (*model.MaskingPolicyInfo, error) {
	policies, err := w.queryMaskingPoliciesFromSysTable(ctx, queryMaskingPolicyByIDFromSysTable, policyID)
	if err != nil {
		return nil, err
	}
	if len(policies) == 0 {
		return nil, nil
	}
	return policies[0], nil
}

func (w *worker) getMaskingPoliciesByTableIDFromSysTable(ctx context.Context, tableID int64) ([]*model.MaskingPolicyInfo, error) {
	return w.queryMaskingPoliciesFromSysTable(ctx, queryMaskingPolicyByTableIDFromSysTable, tableID)
}

func (w *worker) getMaskingPoliciesByTableColumnFromSysTable(ctx context.Context, tableID, columnID int64) ([]*model.MaskingPolicyInfo, error) {
	return w.queryMaskingPoliciesFromSysTable(ctx, queryMaskingPolicyByTableColumnFromSysTable, tableID, columnID)
}

var (
	queryMaskingPolicyByNameFromSysTable        = strings.Join([]string{maskingmeta.SelectSQL(), "WHERE policy_name = %? ORDER BY policy_id"}, " ")
	queryMaskingPolicyByTableColumnFromSysTable = strings.Join([]string{maskingmeta.SelectSQL(), "WHERE table_id = %? AND column_id = %? ORDER BY policy_id"}, " ")
	queryMaskingPolicyByIDFromSysTable          = strings.Join([]string{maskingmeta.SelectSQL(), "WHERE policy_id = %? ORDER BY policy_id"}, " ")
	queryMaskingPolicyByTableIDFromSysTable     = strings.Join([]string{maskingmeta.SelectSQL(), "WHERE table_id = %? ORDER BY policy_id"}, " ")
)

func (w *worker) queryMaskingPoliciesFromSysTable(ctx context.Context, query string, args ...any) ([]*model.MaskingPolicyInfo, error) {
	failpoint.Inject("mockMissingMaskingPolicySysTable", func() {
		failpoint.Return(nil, infoschema.ErrTableNotExists.GenWithStackByArgs("mysql", "tidb_masking_policy"))
	})
	rows, err := w.sess.Execute(ctx, query, "query-masking-policy", args...)
	if err != nil {
		return nil, errors.Trace(err)
	}
	policies := make([]*model.MaskingPolicyInfo, 0, len(rows))
	for _, row := range rows {
		policy, err := maskingPolicyFromSysTableRow(row)
		if err != nil {
			return nil, errors.Trace(err)
		}
		policies = append(policies, policy)
	}
	return policies, nil
}

func checkMaskingPolicyMaterializedViewDependencies(jobCtx *jobContext, schemaID int64, policy *model.MaskingPolicyInfo) error {
	if policy.Status != model.MaskingPolicyStatusEnable {
		return nil
	}
	source, err := getTableInfo(jobCtx.metaMut, policy.TableID, schemaID)
	if err != nil {
		return err
	}
	if source.MaterializedViewBase == nil {
		return nil
	}
	loadTable := func(id int64) (*model.TableInfo, error) {
		if id == source.ID {
			return source, nil
		}
		return getTableInfo(jobCtx.metaMut, id, schemaID)
	}
	for _, id := range source.MaterializedViewBase.MViewIDs {
		view, err := loadTable(id)
		if err != nil {
			return err
		}
		if view.MaterializedView == nil {
			return dbterror.ErrInvalidDDLJob.GenWithStack("materialized view dependency %d has no definition", id)
		}
		deps, err := mviewutil.ViewColumnDependencies(policy.DBName, view.MaterializedView, loadTable)
		if err != nil {
			return err
		}
		if _, referenced := deps[policy.TableID][policy.ColumnID]; referenced {
			return dbterror.ErrGeneralUnsupportedDDL.GenWithStack(
				"materialized view %s.%s depends on masking policy target %s.%s.%s",
				policy.DBName.O, view.Name.O, policy.DBName.O, source.Name.O, policy.ColumnName.O)
		}
	}
	return nil
}

func validateMaskingPolicyTarget(ctx context.Context, infoCache *infoschema.InfoCache, policy *model.MaskingPolicyInfo) (*model.TableInfo, error) {
	is := infoCache.GetLatest()
	tbl, ok := is.TableByID(ctx, policy.TableID)
	if !ok {
		return nil, infoschema.ErrTableNotExists.GenWithStackByArgs(policy.DBName, policy.TableName)
	}
	tblInfo := tbl.Meta()

	dbInfo, ok := is.SchemaByID(tblInfo.DBID)
	if !ok {
		return nil, infoschema.ErrDatabaseNotExists.GenWithStackByArgs(policy.DBName)
	}

	col := findColumnInfoByID(tblInfo.Columns, policy.ColumnID)
	if col == nil {
		return nil, infoschema.ErrColumnNotExists.GenWithStackByArgs(policy.ColumnName, tblInfo.Name)
	}

	// Keep names in system table synced after table/column rename.
	policy.DBName = dbInfo.Name
	policy.TableName = tblInfo.Name
	policy.ColumnName = col.Name

	if err := checkMaskingPolicyTable(dbInfo, tblInfo); err != nil {
		return nil, err
	}
	return tblInfo, checkMaskingPolicyColumn(col)
}

func findColumnInfoByID(cols []*model.ColumnInfo, columnID int64) *model.ColumnInfo {
	for _, col := range cols {
		if col.ID == columnID {
			return col
		}
	}
	return nil
}

func checkMaskingPolicyTable(schema *model.DBInfo, tblInfo *model.TableInfo) error {
	if tblInfo.IsView() || tblInfo.IsSequence() {
		return dbterror.ErrWrongObject.GenWithStackByArgs(schema.Name, tblInfo.Name, "BASE TABLE")
	}
	if tblInfo.TempTableType != model.TempTableNone {
		return dbterror.ErrOptOnTemporaryTable.GenWithStackByArgs("masking policy")
	}
	if filter.IsSystemSchema(schema.Name.L) {
		return dbterror.ErrGeneralUnsupportedDDL.GenWithStackByArgs("masking policy on system table")
	}
	return nil
}

func checkMaskingPolicyColumn(col *model.ColumnInfo) error {
	if col.IsGenerated() {
		return dbterror.ErrUnsupportedOnGeneratedColumn.GenWithStackByArgs("masking policy on generated column")
	}
	if !isMaskingPolicySupportedType(&col.FieldType) {
		return dbterror.ErrGeneralUnsupportedDDL.GenWithStackByArgs("masking policy on unsupported column type")
	}
	return nil
}

func isMaskingPolicySupportedType(ft *types.FieldType) bool {
	tp := ft.GetType()
	if types.IsTypeChar(tp) || types.IsTypeVarchar(tp) {
		return true
	}
	if types.IsTypeBlob(tp) {
		return true
	}
	if types.IsTypeNumeric(tp) {
		return true
	}
	if types.IsTypeTime(tp) || tp == mysql.TypeDuration || tp == mysql.TypeYear {
		return true
	}
	return false
}

func buildMaskingPolicyInfo(
	ctx sessionctx.Context,
	schema *model.DBInfo,
	tbl table.Table,
	policyName ast.CIStr,
	columnName ast.CIStr,
	expr ast.ExprNode,
	restrictOps ast.MaskingPolicyRestrictOps,
	state ast.MaskingPolicyState,
) (*model.MaskingPolicyInfo, error) {
	// show create table will display the policy name in comment
	// Disable some special characters to avoid such case:
	// mysql> create masking policy `p*/x` on t(id) as case when ...
	//
	// mysql> show create table t;
	// +-------+---------------------------------------------------------------------------------------------------------------------------------------------+
	// | Table | Create Table                                                                                                                                |
	// +-------+---------------------------------------------------------------------------------------------------------------------------------------------+
	// | t     | CREATE TABLE `t` (
	//   `id` blob DEFAULT NULL /* MASKING POLICY `p*/x` ENABLED */
	// ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin |
	// +-------+---------------------------------------------------------------------------------------------------------------------------------------------+
	// 1 row in set (0.001 sec)
	//
	if strings.ContainsAny(policyName.O, "/*") {
		return nil, errors.New("Cannot use character * or / in masking policy name")
	}

	tblInfo := tbl.Meta()
	if err := checkMaskingPolicyTable(schema, tblInfo); err != nil {
		return nil, err
	}
	col := table.FindCol(tbl.Cols(), columnName.L)
	if col == nil {
		return nil, infoschema.ErrColumnNotExists.GenWithStackByArgs(columnName, tblInfo.Name)
	}
	if err := checkMaskingPolicyColumn(col.ColumnInfo); err != nil {
		return nil, err
	}
	exprStr, err := checkAndRestoreMaskingExpression(expr)
	if err != nil {
		return nil, err
	}

	if err := validateMaskingPolicyExpression(ctx, tblInfo, col.ColumnInfo, exprStr); err != nil {
		return nil, err
	}

	status := maskingPolicyStatusFromState(state)
	maskingType := maskingPolicyTypeFromExpr(expr)
	now := time.Now().UTC()
	createdBy := ""
	sessVars := ctx.GetSessionVars() //nolint:forbidigo
	if user := sessVars.User; user != nil {
		createdBy = user.String()
	}
	return &model.MaskingPolicyInfo{
		Name:        policyName,
		DBName:      schema.Name,
		TableName:   tblInfo.Name,
		TableID:     tblInfo.ID,
		ColumnName:  col.Name,
		ColumnID:    col.ID,
		Expression:  exprStr,
		Status:      status,
		MaskingType: maskingType,
		RestrictOps: restrictOps,
		CreatedAt:   now,
		UpdatedAt:   now,
		CreatedBy:   createdBy,
		State:       model.StateNone,
	}, nil
}

func checkAndRestoreMaskingExpression(expr ast.ExprNode) (string, error) {
	// Restoring a quoted sequence function can change how its SQL is parsed.
	if err := maskingmeta.CheckExpressionSyntax(expr); err != nil {
		return "", err
	}
	return restoreMaskingExpression(expr)
}

func restoreMaskingExpression(expr ast.ExprNode) (string, error) {
	var sb strings.Builder
	rCtx := format.NewRestoreCtx(format.DefaultRestoreFlags, &sb)
	if err := expr.Restore(rCtx); err != nil {
		return "", errors.Trace(err)
	}
	return sb.String(), nil
}

type maskingPolicyColumnVisitor struct {
	names []*ast.ColumnName
}

func (v *maskingPolicyColumnVisitor) Enter(in ast.Node) bool {
	if node, ok := in.(*ast.ColumnNameExpr); ok {
		// Simple-expression binding falls back to the source table without
		// checking the database qualifier. Match that lookup without changing the AST.
		name := *node.Name
		name.Schema = ast.CIStr{}
		v.names = append(v.names, &name)
	}
	return false
}

func (*maskingPolicyColumnVisitor) Leave(ast.Node) bool { return true }

// parseAndCheckMaskingPolicySyntax rejects unsupported syntax before expression
// construction can resolve DEFAULT() or access a sequence.
func parseAndCheckMaskingPolicySyntax(exprStr string) (ast.ExprNode, error) {
	// #nosec G202: the restored policy expression is parsed for validation, not executed against storage.
	stmt, err := parser.New().ParseOneStmt("SELECT "+exprStr, "", "")
	if err != nil {
		return nil, errors.Trace(err)
	}
	node := stmt.(*ast.SelectStmt).Fields.Fields[0].Expr
	if err := maskingmeta.CheckExpressionSyntax(node); err != nil {
		return nil, err
	}
	return node, nil
}

func validateMaskingPolicyExpression(ctx sessionctx.Context, tblInfo *model.TableInfo, targetCol *model.ColumnInfo, exprStr string) error {
	node, err := parseAndCheckMaskingPolicySyntax(exprStr)
	if err != nil {
		return err
	}
	// Worker sessions do not load common global variables. Supply the default
	// when validating an AES signature, without changing a submitter's setting.
	sessVars := ctx.GetSessionVars() //nolint:forbidigo
	if _, exists := sessVars.GetSystemVar(vardef.BlockEncryptionMode); !exists {
		if err := sessVars.SetSystemVar(vardef.BlockEncryptionMode, vardef.DefBlockEncryptionMode); err != nil {
			return err
		}
	}
	exprCtx := ctx.GetExprCtx()
	cols, names, err := expression.ColumnInfos2ColumnsAndNames(exprCtx, ast.CIStr{}, tblInfo.Name, tblInfo.Cols(), tblInfo)
	if err != nil {
		return errors.Trace(err)
	}
	// Function construction can remove dependencies even with folding disabled.
	// Check the stored syntax before those rewrites hide a reference to another column.
	var visitor maskingPolicyColumnVisitor
	ast.Walk(node, &visitor)
	for _, name := range visitor.names {
		idx, err := expression.FindFieldName(names, name)
		if err != nil {
			return errors.Trace(err)
		}
		if idx >= 0 && cols[idx].ID != targetCol.ID {
			return meta.ErrMaskingPolicyExprInvalidColumn.FastGenByArgs(targetCol.Name.O)
		}
	}
	expr, err := expression.BuildSimpleExpr(exprCtx, node,
		expression.WithInputSchemaAndNames(expression.NewSchema(cols...), names, tblInfo),
		expression.WithDisableConstantFolding())
	if err != nil {
		return errors.Trace(err)
	}
	// Ensure the expression only references the target column.
	// This prevents policies like ON t(a) AS b which would break if column b is dropped.
	for _, col := range expression.ExtractColumns(expr) {
		if col.ID != targetCol.ID {
			return meta.ErrMaskingPolicyExprInvalidColumn.FastGenByArgs(targetCol.Name.O)
		}
	}
	return nil
}

func maskingPolicyStatusFromState(state ast.MaskingPolicyState) model.MaskingPolicyStatus {
	if state.Explicit && !state.Enabled {
		return model.MaskingPolicyStatusDisable
	}
	return model.MaskingPolicyStatusEnable
}

func maskingPolicyTypeFromExpr(expr ast.ExprNode) model.MaskingPolicyType {
	fn, ok := expr.(*ast.FuncCallExpr)
	if !ok {
		return model.MaskingPolicyTypeCustom
	}
	switch strings.ToLower(fn.FnName.L) {
	case "mask_full":
		return model.MaskingPolicyTypeFull
	case "mask_partial":
		return model.MaskingPolicyTypePartial
	case "mask_null":
		return model.MaskingPolicyTypeNull
	case "mask_date":
		return model.MaskingPolicyTypeDate
	default:
		return model.MaskingPolicyTypeCustom
	}
}

func (w *worker) insertMaskingPolicyIntoSysTable(jobCtx *jobContext, policy *model.MaskingPolicyInfo) error {
	const insertSQL = `INSERT INTO mysql.tidb_masking_policy
		(policy_name, db_name, table_name, table_id, column_name, column_id, expression, status, masking_type, restrict_on, created_at, updated_at, created_by)
		VALUES (%?, %?, %?, %?, %?, %?, %?, %?, %?, %?, %?, %?, %?)`
	_, err := w.sess.Execute(jobCtx.stepCtx, insertSQL, "create-masking-policy",
		policy.Name.O,
		policy.DBName.O,
		policy.TableName.O,
		policy.TableID,
		policy.ColumnName.O,
		policy.ColumnID,
		policy.Expression,
		policy.Status.String(),
		string(policy.MaskingType),
		maskingmeta.RestrictOpsToString(policy.RestrictOps),
		policy.CreatedAt,
		policy.UpdatedAt,
		policy.CreatedBy,
	)
	if err != nil {
		return errors.Trace(err)
	}
	rows, err := w.sess.Execute(jobCtx.stepCtx, "SELECT LAST_INSERT_ID()", "last-insert-id-masking-policy")
	if err != nil {
		return errors.Trace(err)
	}
	if len(rows) != 1 {
		return errors.Errorf("unexpected last insert id row count: %d", len(rows))
	}
	policy.ID = rows[0].GetInt64(0)
	return nil
}

func (w *worker) updateMaskingPolicyInSysTable(jobCtx *jobContext, policy *model.MaskingPolicyInfo) error {
	failpoint.Inject("mockMaskingPolicyUpdateError", func(val failpoint.Value) {
		if enabled, ok := val.(bool); ok && enabled {
			failpoint.Return(errors.New("mock masking policy update error"))
		}
	})
	const updateSQL = `UPDATE mysql.tidb_masking_policy
		SET policy_name = %?, db_name = %?, table_name = %?, table_id = %?, column_name = %?, column_id = %?, expression = %?,
			status = %?, masking_type = %?, restrict_on = %?, updated_at = %?
		WHERE policy_id = %?`
	_, err := w.sess.Execute(jobCtx.stepCtx, updateSQL, "update-masking-policy",
		policy.Name.O,
		policy.DBName.O,
		policy.TableName.O,
		policy.TableID,
		policy.ColumnName.O,
		policy.ColumnID,
		policy.Expression,
		policy.Status.String(),
		string(policy.MaskingType),
		maskingmeta.RestrictOpsToString(policy.RestrictOps),
		policy.UpdatedAt,
		policy.ID,
	)
	return errors.Trace(err)
}

func (w *worker) deleteMaskingPolicyFromSysTable(jobCtx *jobContext, policyID int64) error {
	const deleteSQL = "DELETE FROM mysql.tidb_masking_policy WHERE policy_id = %?"
	_, err := w.sess.Execute(jobCtx.stepCtx, deleteSQL, "drop-masking-policy", policyID)
	return errors.Trace(err)
}

func (w *worker) dropMaskingPoliciesOnTable(jobCtx *jobContext, tableID int64) error {
	policies, err := w.getMaskingPoliciesByTableIDFromSysTable(jobCtx.stepCtx, tableID)
	if err != nil {
		return errors.Trace(err)
	}
	for _, policy := range policies {
		if err := w.deleteMaskingPolicyFromSysTable(jobCtx, policy.ID); err != nil {
			return errors.Trace(err)
		}
	}
	return nil
}

// restoreMaskingPoliciesForRecoveredTable reads policies before DROP removed
// them. Snapshot reads use a separate session, leaving the worker's metadata
// transaction intact for the policy writes and publication of the table.
func (w *worker) restoreMaskingPoliciesForRecoveredTable(jobCtx *jobContext, info *model.RecoverTableInfo) error {
	rows, _, err := w.sess.GetRestrictedSQLExecutor().ExecRestrictedSQL(jobCtx.stepCtx,
		[]sqlexec.OptionFuncAlias{sqlexec.ExecOptionWithSnapshot(info.SnapshotTS)},
		queryMaskingPolicyByTableIDFromSysTable, info.TableInfo.ID)
	if err != nil {
		// A table dropped before masking was introduced has no policy table in
		// its snapshot. Other failures must prevent an unprotected recovery.
		if infoschema.ErrTableNotExists.Equal(err) {
			return nil
		}
		return errors.Trace(err)
	}
	db, err := jobCtx.metaMut.GetDatabase(info.SchemaID)
	if err != nil {
		return errors.Trace(err)
	}
	for _, row := range rows {
		policy, err := maskingmeta.DecodeMaskingPolicyRow(row)
		if err != nil {
			return err
		}
		col := findColumnInfoByID(info.TableInfo.Columns, policy.ColumnID)
		if col == nil {
			return infoschema.ErrColumnNotExists.GenWithStackByArgs(policy.ColumnName, info.TableInfo.Name)
		}
		policy.DBName = db.Name
		policy.TableName = info.TableInfo.Name
		policy.ColumnName = col.Name
		policy.Expression, err = normalizeMaskingPolicyExprColumnNames(policy.Expression)
		if err != nil {
			return err
		}
		if err := w.insertMaskingPolicyIntoSysTable(jobCtx, policy); err != nil {
			return err
		}
		failpoint.Inject("mockRestoreMaskingPolicyError", func() {
			failpoint.Return(errors.New("mock masking policy recovery error"))
		})
	}
	return nil
}

// dropMaskingPoliciesByDBName deletes all masking policies for a given database
// in a single SQL statement using the db_name column.
func (w *worker) dropMaskingPoliciesByDBName(jobCtx *jobContext, dbName string) error {
	const deleteSQL = "DELETE FROM mysql.tidb_masking_policy WHERE LOWER(db_name) = %?"
	_, err := w.sess.Execute(jobCtx.stepCtx, deleteSQL, "drop-masking-policies-by-db", strings.ToLower(dbName))
	if err != nil {
		// Masking-policy cleanup for DROP DATABASE is best-effort. If the policy
		// system table does not exist, there are no policy rows to delete.
		if infoschema.ErrTableNotExists.Equal(err) {
			return nil
		}
		return errors.Trace(err)
	}
	return nil
}

// updateMaskingPolicyTableID updates the table_id in
// mysql.tidb_masking_policy when TRUNCATE, repartitioning or EXCHANGE PARTITION
// replaces the table ID. Column IDs remain the same, preserving column bindings.
func (w *worker) updateMaskingPolicyTableID(jobCtx *jobContext, oldTableID, newTableID int64) error {
	policies, err := w.getMaskingPoliciesByTableIDFromSysTable(jobCtx.stepCtx, oldTableID)
	if err != nil {
		return errors.Trace(err)
	}
	const updateSQL = `UPDATE mysql.tidb_masking_policy
		SET table_id = %?, updated_at = %?
		WHERE policy_id = %?`
	now := time.Now().UTC()
	for _, policy := range policies {
		failpoint.Inject("mockMaskingPolicyUpdateError", func(val failpoint.Value) {
			if enabled, ok := val.(bool); ok && enabled {
				failpoint.Return(errors.New("mock masking policy update error"))
			}
		})
		_, err := w.sess.Execute(jobCtx.stepCtx, updateSQL, "update-masking-policy-table-id",
			newTableID, now, policy.ID,
		)
		if err != nil {
			return errors.Trace(err)
		}
	}
	return nil
}

func (w *worker) dropMaskingPoliciesOnColumn(jobCtx *jobContext, tableID, columnID int64) error {
	policies, err := w.getMaskingPoliciesByTableColumnFromSysTable(jobCtx.stepCtx, tableID, columnID)
	if err != nil {
		return errors.Trace(err)
	}
	for _, policy := range policies {
		if err := w.deleteMaskingPolicyFromSysTable(jobCtx, policy.ID); err != nil {
			return errors.Trace(err)
		}
	}
	return nil
}

// updateMaskingPolicyNamesAfterRename updates the db_name and table_name in
// mysql.tidb_masking_policy after a table is renamed.
func (w *worker) updateMaskingPolicyNamesAfterRename(
	jobCtx *jobContext,
	tableID int64,
	_ /* oldDBName */, newDBName ast.CIStr,
	_ /* oldTableName */, newTableName ast.CIStr,
) error {
	policies, err := w.getMaskingPoliciesByTableIDFromSysTable(jobCtx.stepCtx, tableID)
	if err != nil {
		return errors.Trace(err)
	}
	for _, policy := range policies {
		if policy.DBName.O == newDBName.O && policy.TableName.O == newTableName.O {
			continue
		}

		newPolicy := policy.Clone()
		newPolicy.DBName = newDBName
		newPolicy.TableName = newTableName
		newPolicy.UpdatedAt = time.Now().UTC()

		newPolicy.Expression, err = normalizeMaskingPolicyExprColumnNames(policy.Expression)
		if err != nil {
			return errors.Trace(err)
		}
		if err = w.updateMaskingPolicyNamesInSysTable(jobCtx, newPolicy); err != nil {
			return errors.Trace(err)
		}
	}
	return nil
}

// updateMaskingPolicyNamesInSysTable updates names and the normalized expression.
func (w *worker) updateMaskingPolicyNamesInSysTable(jobCtx *jobContext, policy *model.MaskingPolicyInfo) error {
	failpoint.Inject("mockMaskingPolicyUpdateError", func(val failpoint.Value) {
		if enabled, ok := val.(bool); ok && enabled {
			failpoint.Return(errors.New("mock masking policy update error"))
		}
	})
	const updateSQL = `UPDATE mysql.tidb_masking_policy
		SET db_name = %?, table_name = %?, expression = %?, updated_at = %?
		WHERE policy_id = %?`
	_, err := w.sess.Execute(jobCtx.stepCtx, updateSQL, "update-masking-policy-names",
		policy.DBName.O,
		policy.TableName.O,
		policy.Expression,
		policy.UpdatedAt,
		policy.ID,
	)
	return errors.Trace(err)
}

// syncMaskingPolicyForModifiedColumn updates masking policy metadata in
// mysql.tidb_masking_policy when a column is renamed or its ID changes.
func (w *worker) syncMaskingPolicyForModifiedColumn(
	jobCtx *jobContext,
	tblInfo *model.TableInfo,
	oldCol *model.ColumnInfo,
	newCol *model.ColumnInfo,
) error {
	if tblInfo == nil || oldCol == nil || newCol == nil {
		return nil
	}

	policies, err := w.getMaskingPoliciesByTableIDFromSysTable(jobCtx.stepCtx, tblInfo.ID)
	if err != nil {
		return errors.Trace(err)
	}
	for _, policy := range policies {
		if policy.TableID != tblInfo.ID {
			continue
		}
		if policy.ColumnID != oldCol.ID && policy.ColumnName.L != oldCol.Name.L && policy.ColumnName.L != newCol.Name.L {
			continue
		}

		// Reject type changes that are unsupported by masking policy.
		if err := checkMaskingPolicyColumn(newCol); err != nil {
			return err
		}

		newPolicy := policy.Clone()
		newPolicy.TableName = tblInfo.Name
		newPolicy.ColumnID = newCol.ID
		newPolicy.ColumnName = newCol.Name
		if policy.ColumnName.L != newCol.Name.L {
			newExpr, err := rewriteMaskingPolicyExprColumnName(policy.Expression, policy.ColumnName, newCol.Name)
			if err != nil {
				return errors.Trace(err)
			}
			newPolicy.Expression = newExpr
		}
		newPolicy.UpdatedAt = time.Now().UTC()

		if err := w.updateMaskingPolicyInSysTable(jobCtx, newPolicy); err != nil {
			return errors.Trace(err)
		}
	}
	return nil
}

type renameMaskingExprVisitor struct {
	oldCol ast.CIStr
	newCol ast.CIStr
}

// Only the bound column may be referenced. Removing its qualifiers preserves
// that binding when a table is renamed, including a move to another database.
type normalizeMaskingExprVisitor struct{}

func (*normalizeMaskingExprVisitor) Enter(in ast.Node) (ast.Node, bool) {
	if col, ok := in.(*ast.ColumnNameExpr); ok {
		col.Name.Schema = ast.CIStr{}
		col.Name.Table = ast.CIStr{}
	}
	return in, false
}

func (*normalizeMaskingExprVisitor) Leave(in ast.Node) (ast.Node, bool) { return in, true }

func normalizeMaskingPolicyExprColumnNames(expr string) (string, error) {
	// #nosec G202: expression here is parsed as SQL AST for rewrite, not executed against storage.
	stmt, err := parser.New().ParseOneStmt("SELECT "+expr, "", "")
	if err != nil {
		return "", errors.Trace(err)
	}
	selectStmt, ok := stmt.(*ast.SelectStmt)
	if !ok || selectStmt.Fields == nil || len(selectStmt.Fields.Fields) != 1 {
		return "", errors.New("invalid masking policy expression")
	}
	out, ok := selectStmt.Fields.Fields[0].Expr.Accept(&normalizeMaskingExprVisitor{})
	if !ok {
		return "", errors.New("failed to normalize masking policy expression")
	}
	return restoreMaskingExpression(out.(ast.ExprNode))
}

func (v *renameMaskingExprVisitor) Enter(in ast.Node) bool {
	var name *ast.ColumnName
	switch expr := in.(type) {
	case *ast.ColumnNameExpr:
		name = expr.Name
	case *ast.DefaultExpr:
		// DefaultExpr does not visit its column name.
		name = expr.Name
	}
	if name != nil && name.Name.L == v.oldCol.L {
		name.Name = v.newCol
	}
	return false
}

func (*renameMaskingExprVisitor) Leave(ast.Node) bool {
	return true
}

func rewriteMaskingPolicyExprColumnName(expr string, oldCol, newCol ast.CIStr) (string, error) {
	if oldCol.L == newCol.L {
		return expr, nil
	}
	// #nosec G202: expression here is parsed as SQL AST for rewrite, not executed against storage.
	stmt, err := parser.New().ParseOneStmt("SELECT "+expr, "", "")
	if err != nil {
		return "", errors.Trace(err)
	}
	selectStmt, ok := stmt.(*ast.SelectStmt)
	if !ok || selectStmt.Fields == nil || len(selectStmt.Fields.Fields) != 1 {
		return "", errors.New("invalid masking policy expression")
	}
	outExpr := selectStmt.Fields.Fields[0].Expr
	if !ast.Walk(outExpr, &renameMaskingExprVisitor{oldCol: oldCol, newCol: newCol}) {
		return "", errors.New("failed to rewrite masking policy expression")
	}
	return restoreMaskingExpression(outExpr)
}

// rescheduleMaskingPolicyJobForTarget makes the job depend on the table the
// policy is bound to now. The scheduler serializes a job only with the DDL
// that involves the same names, and it registered this job under the names it
// was submitted with. A table renamed after submission can therefore be the
// target of other DDL, such as TRUNCATE, running alongside this job, which
// then would miss the policy written here and leave it bound to a dropped
// table ID. If the names differ, this replaces them in the involving schema
// info and returns true, and the caller must return without writing anything:
// the step commits the new dependency, and the scheduler delivers the job
// again once the DDL involving the new names finishes. The next run checks
// the target again, so each reschedule follows a rename that finished.
func rescheduleMaskingPolicyJobForTarget(job *model.Job, policy *model.MaskingPolicyInfo) bool {
	involving := job.GetInvolvingSchemaInfo()
	for i, info := range involving {
		if info.Table == "" {
			// The entry of the policy name.
			continue
		}
		if info.Database == policy.DBName.L && info.Table == policy.TableName.L {
			return false
		}
		involving = slices.Clone(involving)
		involving[i].Database, involving[i].Table = policy.DBName.L, policy.TableName.L
		job.InvolvingSchemaInfo = involving
		logutil.DDLLogger().Info("masking policy target was renamed, reschedule the job on the new name",
			zap.Int64("jobID", job.ID), zap.String("oldDB", info.Database), zap.String("oldTable", info.Table),
			zap.String("newDB", policy.DBName.L), zap.String("newTable", policy.TableName.L))
		return true
	}
	return false
}

// rebindMaskingPolicyJob replaces the submitted names and expression in
// job.Query, and the job's schema and table names, with the ones the worker
// bound, keeping the other options. A table or column renamed after submission
// no longer exists under the submitted name, so the submitted text would leave
// in DDL history a statement that names objects which are not there: the
// history records the statement as it took effect.
func rebindMaskingPolicyJob(job *model.Job, policy *model.MaskingPolicyInfo, submittedColumn ast.CIStr) {
	if job.SchemaName == policy.DBName.L && job.TableName == policy.TableName.L && submittedColumn.L == policy.ColumnName.L {
		return
	}
	job.SchemaName, job.TableName = policy.DBName.L, policy.TableName.L
	if job.Query == "" {
		return
	}
	query, err := buildReboundMaskingPolicyQuery(job, policy)
	if err != nil {
		logutil.DDLLogger().Warn("failed to rewrite masking policy job query",
			zap.Int64("jobID", job.ID), zap.String("query", job.Query), zap.Error(err))
		return
	}
	job.Query = query
}

func buildReboundMaskingPolicyQuery(job *model.Job, policy *model.MaskingPolicyInfo) (string, error) {
	p := parser.New()
	p.SetSQLMode(job.SQLMode)
	stmt, err := p.ParseOneStmt(job.Query, job.Charset, job.Collate)
	if err != nil {
		return "", errors.Trace(err)
	}
	// #nosec G202: expression here is parsed as SQL AST for rewrite, not executed against storage.
	exprStmt, err := parser.New().ParseOneStmt("SELECT "+policy.Expression, "", "")
	if err != nil {
		return "", errors.Trace(err)
	}
	selectStmt, ok := exprStmt.(*ast.SelectStmt)
	if !ok || selectStmt.Fields == nil || len(selectStmt.Fields.Fields) != 1 {
		return "", errors.New("invalid masking policy expression")
	}
	expr := selectStmt.Fields.Fields[0].Expr

	switch s := stmt.(type) {
	case *ast.CreateMaskingPolicyStmt:
		s.Table.Schema, s.Table.Name = policy.DBName, policy.TableName
		s.Column = &ast.ColumnName{Name: policy.ColumnName}
		s.Expr = expr
	case *ast.AlterTableStmt:
		if len(s.Specs) != 1 {
			return "", errors.New("unexpected masking policy statement")
		}
		s.Table.Schema, s.Table.Name = policy.DBName, policy.TableName
		switch spec := s.Specs[0]; spec.Tp {
		case ast.AlterTableAddMaskingPolicy:
			spec.MaskingPolicyColumn = &ast.ColumnName{Name: policy.ColumnName}
			spec.MaskingPolicyExpr = expr
		case ast.AlterTableModifyMaskingPolicyExpression:
			spec.MaskingPolicyExpr = expr
		}
	default:
		return "", errors.New("unexpected masking policy statement")
	}
	var sb strings.Builder
	if err := stmt.Restore(format.NewRestoreCtx(format.DefaultRestoreFlags, &sb)); err != nil {
		return "", errors.Trace(err)
	}
	return sb.String(), nil
}

func maskingPolicyFromSysTableRow(row chunk.Row) (*model.MaskingPolicyInfo, error) {
	return maskingmeta.DecodeMaskingPolicyRow(row)
}
