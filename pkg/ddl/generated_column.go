// Copyright 2017 PingCAP, Inc.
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
	"fmt"
	"strconv"
	"strings"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/expression/exprctx"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/format"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/types"
	driver "github.com/pingcap/tidb/pkg/types/parser_driver"
	contextutil "github.com/pingcap/tidb/pkg/util/context"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/generatedexpr"
)

// normalizeGeneratedColumnWeekMode captures the DDL session's default for WEEK
// calls without an explicit mode, so later evaluation and index maintenance do
// not depend on the executing session. The caller may reuse expr for another DDL.
func normalizeGeneratedColumnWeekMode(ctx exprctx.EvalContext, expr ast.ExprNode) (ast.ExprNode, error) {
	if expr == nil {
		return nil, nil
	}
	visitor := &generatedColumnWeekModeVisitor{}
	ast.Walk(expr, visitor)
	if len(visitor.calls) == 0 {
		return expr, nil
	}

	mode := 0
	if modeText := ctx.GetDefaultWeekFormatMode(); modeText != "" {
		var err error
		mode, err = strconv.Atoi(modeText)
		if err != nil {
			return nil, types.ErrInvalidWeekModeFormat.GenWithStackByArgs(modeText)
		}
	}

	// Restore and parse a private tree before rewriting. Preserve qualifications
	// here because the caller's name validation must still see them.
	var sb strings.Builder
	flags := format.RestoreStringSingleQuotes | format.RestoreKeyWordLowercase |
		format.RestoreNameBackQuotes | format.RestoreSpacesAroundBinaryOperation
	if err := expr.Restore(format.NewRestoreCtx(flags, &sb)); err != nil {
		return nil, errors.Trace(err)
	}
	normalized, err := generatedexpr.ParseExpression(sb.String())
	if err != nil {
		return nil, errors.Trace(err)
	}
	visitor.mode = &mode
	if !ast.Walk(normalized, visitor) || visitor.nextLiteral != len(visitor.literals) || visitor.nextCast != len(visitor.casts) {
		return nil, errors.New("generated expression shape changed during WEEK normalization")
	}
	return normalized, nil
}

type generatedColumnWeekModeVisitor struct {
	// A nil mode scans without modifying the caller's tree.
	mode        *int
	calls       []*ast.FuncCallExpr
	literals    []*driver.ValueExpr
	nextLiteral int
	casts       []*ast.FuncCastExpr
	nextCast    int
}

func (v *generatedColumnWeekModeVisitor) Enter(n ast.Node) bool {
	if cast, ok := n.(*ast.FuncCastExpr); ok {
		if v.mode == nil {
			v.casts = append(v.casts, cast)
		} else {
			v.nextCast++
			if v.nextCast > len(v.casts) {
				return true
			}
			// An implicit CHAR cast inherits the statement's charset and collation,
			// which Restore omits. Keep its type independent of the caller's tree.
			original := v.casts[v.nextCast-1]
			cast.Tp = original.Tp.Clone()
			cast.ExplicitCharSet = original.ExplicitCharSet
		}
	}
	if literal, ok := n.(*driver.ValueExpr); ok {
		if v.mode == nil {
			v.literals = append(v.literals, literal)
		} else {
			v.nextLiteral++
			if v.nextLiteral > len(v.literals) {
				return true
			}
			// Restore/reparse preserves literal AST order, but loses per-literal
			// collations and can replace TRIM's omitted NULL with a space. Copy
			// each original value and type without sharing mutable datum storage.
			original := v.literals[v.nextLiteral-1]
			original.Datum.Copy(&literal.Datum)
			literal.SetType(original.GetType().Clone())
		}
	}
	if fn, ok := n.(*ast.FuncCallExpr); ok && v.mode == nil && fn.FnName.L == ast.Week && len(fn.Args) == 1 {
		v.calls = append(v.calls, fn)
	}
	return false
}

func (v *generatedColumnWeekModeVisitor) Leave(n ast.Node) bool {
	if v.mode != nil {
		if v.nextLiteral > len(v.literals) || v.nextCast > len(v.casts) {
			return false
		}
		// Append after visiting the original arguments so the new mode is not
		// mistaken for another literal from the caller's tree.
		if fn, ok := n.(*ast.FuncCallExpr); ok && fn.FnName.L == ast.Week && len(fn.Args) == 1 {
			fn.Args = append(fn.Args, ast.NewValueExpr(int64(*v.mode), "", ""))
		}
	}
	return true
}

// rewriteGeneratedColumnWeekModeQuery carries the metadata's captured modes into
// the SQL consumed by DDL replay, including the final multi-schema parent job.
// Keeping the SQL self-contained lets existing TiCDC/BR versions replay the
// captured mode correctly. Relying only on Job.SessionVars would require users to
// upgrade those tools to restore default_week_format before executing the DDL.
func rewriteGeneratedColumnWeekModeQuery(ctx sessionctx.Context, jobW *JobWrapper) error {
	query := jobW.Query
	if !strings.Contains(strings.ToLower(query), ast.Week) {
		return nil
	}
	v := &generatedColumnWeekModeQueryVisitor{
		ctx: ctx.GetExprCtx().GetEvalCtx(), columns: make(map[string]string),
		offsets: make(map[int]struct{}),
	}
	addColumns := func(cols ...*model.ColumnInfo) {
		for _, col := range cols {
			if col == nil || !col.IsGenerated() {
				continue
			}
			if col.Hidden {
				v.hasHidden = true
			} else {
				v.columns[col.Name.L] = col.GeneratedExprString
			}
		}
	}
	addArgs := func(args model.JobArgs) {
		switch a := args.(type) {
		case *model.CreateTableArgs:
			addColumns(a.TableInfo.Columns...)
		case *model.TableColumnArgs:
			addColumns(a.Col)
		case *model.ModifyColumnArgs:
			addColumns(a.Column)
		case *model.ModifyIndexArgs:
			for _, index := range a.IndexArgs {
				addColumns(index.HiddenCols...)
			}
		}
	}
	addArgs(jobW.JobArgs)
	if jobW.Type == model.ActionMultiSchemaChange {
		for _, sub := range jobW.MultiSchemaInfo.SubJobs {
			addArgs(sub.JobArgs)
		}
	}
	if len(v.columns) == 0 && !v.hasHidden {
		return nil
	}
	p := parser.New()
	p.SetSQLMode(ctx.GetSessionVars().SQLMode)
	parserConfig := ctx.GetSessionVars().BuildParserConfig()
	parserConfig.SkipPositionRecording = false
	// The SQL has already been admitted. PREPARE may have used more permissive
	// settings than EXECUTE; only its structure and source positions are needed.
	parserConfig.EnableStrictDoubleTypeCheck = false
	parserConfig.EnableWindowFunction = false
	p.SetParserConfig(parserConfig)
	charset, collation := ctx.GetSessionVars().GetCharsetInfo()
	stmt, err := p.ParseOneStmt(query, charset, collation)
	if err != nil {
		// A prepared statement can outlive its parsing SQL mode. Its history
		// already requires that original mode to replay; do not introduce a
		// submission failure or guess a different interpretation of its text.
		return nil
	}
	if !ast.Walk(stmt, v) {
		return v.err
	}
	if len(v.offsets) == 0 {
		return nil
	}
	mode := v.ctx.GetDefaultWeekFormatMode()
	if mode == "" {
		mode = "0"
	}
	// Insert into the original text rather than restoring the AST: restoration
	// can change literals, TRIM arguments, and unrelated statement options.
	scanner := parser.NewScanner(query)
	scanner.SetSQLMode(ctx.GetSessionVars().SQLMode)
	var sb strings.Builder
	var stack []bool
	pending, last, inserted := false, 0, 0
	for {
		token, offset := scanner.LexWithOffset()
		if token == 0 {
			break
		}
		if _, ok := v.offsets[offset]; ok {
			pending = true
		}
		switch token {
		case '(':
			stack = append(stack, pending)
			pending = false
		case ')':
			if len(stack) == 0 {
				return errors.New("unbalanced DDL query during WEEK normalization")
			}
			if stack[len(stack)-1] {
				sb.WriteString(query[last:offset])
				sb.WriteString(", " + mode)
				last = offset
				inserted++
			}
			stack = stack[:len(stack)-1]
		}
	}
	if _, errs := scanner.Errors(); len(errs) > 0 {
		return errors.Trace(errs[0])
	}
	if inserted != len(v.offsets) {
		return errors.New("WEEK call positions changed during DDL query normalization")
	}
	sb.WriteString(query[last:])
	jobW.Query = sb.String()
	return nil
}

type generatedColumnWeekModeQueryVisitor struct {
	ctx       exprctx.EvalContext
	columns   map[string]string
	hasHidden bool
	offsets   map[int]struct{}
	err       error
}

func (v *generatedColumnWeekModeQueryVisitor) Enter(n ast.Node) bool {
	switch node := n.(type) {
	case *ast.ColumnDef:
		if expected, ok := v.columns[node.Name.Name.L]; ok {
			// Metadata construction applies repeated generated clauses in order.
			for i := len(node.Options) - 1; i >= 0; i-- {
				opt := node.Options[i]
				if opt.Tp == ast.ColumnOptionGenerated {
					v.err = v.collect(opt.Expr, expected)
					break
				}
			}
		}
		return true
	case *ast.IndexPartSpecification:
		if node.Expr != nil && v.hasHidden {
			// All new hidden columns pass through WEEK normalization. Unlike
			// MODIFY/CHANGE, expression indexes have no unchanged-legacy path.
			v.err = v.collect(node.Expr, "")
		}
		return true
	}
	return false
}

func (v *generatedColumnWeekModeQueryVisitor) Leave(ast.Node) bool {
	return v.err == nil
}

func (v *generatedColumnWeekModeQueryVisitor) collect(expr ast.ExprNode, expected string) error {
	calls := &generatedColumnWeekModeVisitor{}
	ast.Walk(expr, calls)
	if len(calls.calls) == 0 {
		return nil
	}
	if expected != "" {
		persisted, err := generatedexpr.ParseExpression(expected)
		if err != nil {
			return err
		}
		legacy := &generatedColumnWeekModeVisitor{}
		ast.Walk(persisted, legacy)
		if len(legacy.calls) > 0 {
			// Unchanged legacy MODIFY/CHANGE definitions retain raw WEEK calls.
			return nil
		}
	}
	// Do not compare complete expression strings: Stmt.Text can turn a control
	// character literal into hex without changing which WEEK calls need a mode.
	for _, call := range calls.calls {
		v.offsets[call.OriginTextPosition()] = struct{}{}
	}
	return nil
}

// columnGenerationInDDL is a struct for validating generated columns in DDL.
type columnGenerationInDDL struct {
	position    int
	generated   bool
	dependences map[string]struct{}
}

// verifyColumnGeneration is for CREATE TABLE, because we need verify all columns in the table.
func verifyColumnGeneration(colName2Generation map[string]columnGenerationInDDL, colName string) error {
	attribute := colName2Generation[colName]
	if attribute.generated {
		for depCol := range attribute.dependences {
			attr, ok := colName2Generation[depCol]
			if !ok {
				err := dbterror.ErrBadField.GenWithStackByArgs(depCol, "generated column function")
				return errors.Trace(err)
			}
			if attr.generated && attribute.position <= attr.position {
				// A generated column definition can refer to other
				// generated columns occurring earlier in the table.
				err := dbterror.ErrGeneratedColumnNonPrior.GenWithStackByArgs()
				return errors.Trace(err)
			}
		}
	}
	return nil
}

// verifyColumnGenerationSingle is for ADD GENERATED COLUMN, we just need verify one column itself.
func verifyColumnGenerationSingle(dependColNames map[string]struct{}, cols []*table.Column, position *ast.ColumnPosition) error {
	// Since the added column does not exist yet, we should derive it's offset from ColumnPosition.
	pos, err := findPositionRelativeColumn(cols, position)
	if err != nil {
		return errors.Trace(err)
	}
	// should check unknown column first, then the prior ones.
	for _, col := range cols {
		if _, ok := dependColNames[col.Name.L]; ok {
			if col.IsGenerated() && col.Offset >= pos {
				// Generated column can refer only to generated columns defined prior to it.
				return dbterror.ErrGeneratedColumnNonPrior.GenWithStackByArgs()
			}
		}
	}
	return nil
}

// checkDependedColExist ensure all depended columns exist and not hidden.
// NOTE: this will MODIFY parameter `dependCols`.
func checkDependedColExist(dependCols map[string]struct{}, cols []*table.Column) error {
	for _, col := range cols {
		if !col.Hidden {
			delete(dependCols, col.Name.L)
		}
	}
	if len(dependCols) != 0 {
		for arbitraryCol := range dependCols {
			return dbterror.ErrBadField.GenWithStackByArgs(arbitraryCol, "generated column function")
		}
	}
	return nil
}

// findPositionRelativeColumn returns a pos relative to added generated column position.
func findPositionRelativeColumn(cols []*table.Column, pos *ast.ColumnPosition) (int, error) {
	position := len(cols)
	// Get the column position, default is cols's length means appending.
	// For "alter table ... add column(...)", the position will be nil.
	// For "alter table ... add column ... ", the position will be default one.
	if pos == nil {
		return position, nil
	}
	if pos.Tp == ast.ColumnPositionFirst {
		position = 0
	} else if pos.Tp == ast.ColumnPositionAfter {
		var col *table.Column
		for _, c := range cols {
			if c.Name.L == pos.RelativeColumn.Name.L {
				col = c
				break
			}
		}
		if col == nil {
			return -1, dbterror.ErrBadField.GenWithStackByArgs(pos.RelativeColumn, "generated column function")
		}
		// Inserted position is after the mentioned column.
		position = col.Offset + 1
	}
	return position, nil
}

// findDependedColumnNames returns a set of string, which indicates
// the names of the columns that are depended by colDef.
func findDependedColumnNames(schemaName ast.CIStr, tableName ast.CIStr, colDef *ast.ColumnDef) (generated bool, colsMap map[string]struct{}, err error) {
	colsMap = make(map[string]struct{})
	for _, option := range colDef.Options {
		if option.Tp == ast.ColumnOptionGenerated {
			generated = true
			colNames := FindColumnNamesInExpr(option.Expr)
			for _, depCol := range colNames {
				if depCol.Schema.L != "" && schemaName.L != "" && depCol.Schema.L != schemaName.L {
					return false, nil, dbterror.ErrWrongDBName.GenWithStackByArgs(depCol.Schema.O)
				}
				if depCol.Table.L != "" && tableName.L != "" && depCol.Table.L != tableName.L {
					return false, nil, dbterror.ErrWrongTableName.GenWithStackByArgs(depCol.Table.O)
				}
				colsMap[depCol.Name.L] = struct{}{}
			}
			break
		}
	}
	return
}

// checkGeneratedColumnExprs builds new generated expressions against the table's
// column types before DDL persists them. For non-partitioned tables, TableFromMeta
// only resolves generated ASTs, so invalid argument types can otherwise persist.
func checkGeneratedColumnExprs(ctx expression.BuildContext, schemaName ast.CIStr, tblInfo *model.TableInfo, exprs ...ast.ExprNode) error {
	if len(exprs) == 0 {
		return nil
	}
	if expression.BuildSimpleExpr == nil {
		// Standalone metadata parsers may not initialize the planner.
		return nil
	}
	if schemaName.L == "" {
		schemaName = ast.NewCIStr(ctx.GetEvalCtx().CurrentDB())
	}
	// Use a flat schema so an older invalid virtual expression does not block
	// ALTER TABLE from replacing it with a valid definition.
	exprCols, names := expression.ColumnInfos2ColumnsNoExpr(ctx, schemaName, tblInfo.Name, tblInfo.Cols())
	options := []expression.BuildOption{
		expression.WithInputSchemaAndNames(expression.NewSchema(exprCols...), names, tblInfo),
		expression.WithAllowCastArray(true),
	}
	// Constant and implicit-cast folding can produce speculative warnings.
	// Record them separately without changing the statement's error policies.
	ctx = exprctx.CtxWithWarnHandler(ctx, contextutil.NewStaticWarnHandler(0))
	for _, expr := range exprs {
		if _, err := expression.BuildSimpleExpr(ctx, expr, options...); err != nil {
			return errors.Trace(err)
		}
	}
	return nil
}

// FindColumnNamesInExpr returns a slice of ast.ColumnName which is referred in expr.
func FindColumnNamesInExpr(expr ast.ExprNode) []*ast.ColumnName {
	var c generatedColumnChecker
	ast.Walk(expr, &c)
	return c.cols
}

// hasDependentByGeneratedColumn checks whether there are other columns depend on this column or not.
func hasDependentByGeneratedColumn(tblInfo *model.TableInfo, colName ast.CIStr) (bool, string, bool) {
	for _, col := range tblInfo.Columns {
		for dep := range col.Dependences {
			if dep == colName.L {
				return true, dep, col.Hidden
			}
		}
	}
	return false, "", false
}

func isGeneratedRelatedColumn(tblInfo *model.TableInfo, newCol, col *model.ColumnInfo) error {
	// TODO: Make it compatible with MySQL error.
	if newCol.IsGenerated() {
		return dbterror.ErrUnsupportedModifyColumn.GenWithStackByArgs("new column is generated")
	}
	if col.IsGenerated() {
		return dbterror.ErrUnsupportedModifyColumn.GenWithStackByArgs("old column is generated")
	}
	if ok, dep, _ := hasDependentByGeneratedColumn(tblInfo, col.Name); ok {
		msg := fmt.Sprintf("oldCol is a dependent column '%s' for generated column", dep)
		return dbterror.ErrUnsupportedModifyColumn.GenWithStackByArgs(msg)
	}
	return nil
}

type generatedColumnChecker struct {
	cols []*ast.ColumnName
}

func (*generatedColumnChecker) Enter(ast.Node) (skipChildren bool) {
	return false
}

func (c *generatedColumnChecker) Leave(inNode ast.Node) (proceed bool) {
	if x, ok := inNode.(*ast.ColumnName); ok {
		c.cols = append(c.cols, x)
	}
	return true
}

// checkModifyGeneratedColumn checks the modification between
// old and new is valid or not by such rules:
//  1. the modification can't change stored status;
//  2. if the new is generated, check its refer rules.
//  3. check if the modified expr contains non-deterministic functions
//  4. check whether new column refers to any auto-increment columns.
//  5. check if the new column is indexed or stored
func checkModifyGeneratedColumn(sctx sessionctx.Context, schemaName ast.CIStr, tbl table.Table, oldCol, newCol *table.Column, newColDef *ast.ColumnDef, pos *ast.ColumnPosition) error {
	// rule 1.
	oldColIsStored := !oldCol.IsVirtualGenerated()
	newColIsStored := !newCol.IsVirtualGenerated()
	if oldColIsStored != newColIsStored {
		return dbterror.ErrUnsupportedOnGeneratedColumn.GenWithStackByArgs("Changing the STORED status")
	}

	// rule 2.
	originCols := tbl.Cols()
	var err error
	var colName2Generation = make(map[string]columnGenerationInDDL, len(originCols))
	for i, column := range originCols {
		// We can compare the pointers simply.
		if column == oldCol {
			if pos != nil && pos.Tp != ast.ColumnPositionNone {
				i, err = findPositionRelativeColumn(originCols, pos)
				if err != nil {
					return errors.Trace(err)
				}
			}
			colName2Generation[newCol.Name.L] = columnGenerationInDDL{
				position:    i,
				generated:   newCol.IsGenerated(),
				dependences: newCol.Dependences,
			}
		} else if !column.IsGenerated() {
			colName2Generation[column.Name.L] = columnGenerationInDDL{
				position:  i,
				generated: false,
			}
		} else {
			colName2Generation[column.Name.L] = columnGenerationInDDL{
				position:    i,
				generated:   true,
				dependences: column.Dependences,
			}
		}
	}
	// We always need test all columns, even if it's not changed
	// because other can depend on it so its name can't be changed.
	for _, column := range originCols {
		var colName string
		if column == oldCol {
			colName = newCol.Name.L
		} else {
			colName = column.Name.L
		}
		if err := verifyColumnGeneration(colName2Generation, colName); err != nil {
			return errors.Trace(err)
		}
	}

	if newCol.IsGenerated() {
		// rule 3.
		if err := checkIllegalFn4Generated(newCol.Name.L, typeColumn, newCol.GeneratedExpr.Internal()); err != nil {
			return errors.Trace(err)
		}
		if err := checkEmbedTextGeneratedColumn(newCol.Name.L, newCol.GeneratedExpr.Internal(), newCol.GeneratedStored); err != nil {
			return errors.Trace(err)
		}

		// rule 4.
		_, dependColNames, err := findDependedColumnNames(schemaName, tbl.Meta().Name, newColDef)
		if err != nil {
			return errors.Trace(err)
		}
		//nolint:forbidigo
		if !sctx.GetSessionVars().EnableAutoIncrementInGenerated {
			if err := checkAutoIncrementRef(newColDef.Name.Name.L, dependColNames, tbl.Meta()); err != nil {
				return errors.Trace(err)
			}
		}
		if depCol, ok := findEmbedTextDependency(dependColNames, tbl.Cols()); ok {
			return embedTextDependencyErr(newCol.Name.L, depCol)
		}

		// rule 5.
		if err := checkIndexOrStored(tbl, oldCol, newCol); err != nil {
			return errors.Trace(err)
		}
		if err := checkGeneratedColumnExprs(sctx.GetExprCtx(), schemaName, tbl.Meta(), newCol.GeneratedExpr.Internal()); err != nil {
			return errors.Trace(err)
		}
	}
	return nil
}

type illegalFunctionChecker struct {
	hasIllegalFunc        bool
	hasMatchAgainst       bool
	hasAggFunc            bool
	hasRowVal             bool // hasRowVal checks whether the functional index refers to a row value
	hasWindowFunc         bool
	hasNotGAFunc4ExprIdx  bool
	hasCastArrayFunc      bool
	disallowCastArrayFunc bool
	otherErr              error
	allowEmbedText        bool
}

func (c *illegalFunctionChecker) Enter(inNode ast.Node) (skipChildren bool) {
	switch node := inNode.(type) {
	case *ast.FuncCallExpr:
		// Grouping function is not allowed, issue #49909.
		if node.FnName.L == ast.Grouping {
			c.hasAggFunc = true
			return true
		}
		// Blocked functions & non-builtin functions is not allowed
		_, isFunctionBlocked := expression.IllegalFunctions4GeneratedColumns[node.FnName.L]
		if (isFunctionBlocked && !(c.allowEmbedText && node.FnName.L == ast.EmbedText)) || !expression.IsFunctionSupported(node.FnName.L) {
			c.hasIllegalFunc = true
			return true
		}
		err := expression.VerifyArgsWrapper(node.FnName.L, len(node.Args))
		if err != nil {
			c.otherErr = err
			return true
		}
		_, isFuncGA := variable.GAFunction4ExpressionIndex[node.FnName.L]
		if !isFuncGA {
			c.hasNotGAFunc4ExprIdx = true
		}
	case *ast.SubqueryExpr, *ast.ValuesExpr, *ast.VariableExpr:
		// Subquery & `values(x)` & variable is not allowed
		c.hasIllegalFunc = true
		return true
	case *ast.MatchAgainst:
		c.hasMatchAgainst = true
		return true
	case *ast.AggregateFuncExpr:
		// Aggregate function is not allowed
		c.hasAggFunc = true
		return true
	case *ast.RowExpr:
		c.hasRowVal = true
		return true
	case *ast.WindowFuncExpr:
		c.hasWindowFunc = true
		return true
	case *ast.FuncCastExpr:
		c.hasCastArrayFunc = c.hasCastArrayFunc || node.Tp.IsArray()
		if c.disallowCastArrayFunc && node.Tp.IsArray() {
			c.otherErr = expression.ErrNotSupportedYet.GenWithStackByArgs("Use of CAST( .. AS .. ARRAY) outside of functional index in CREATE(non-SELECT)/ALTER TABLE or in general expressions")
			return true
		}
	case *ast.ParenthesesExpr:
		return false
	}
	c.disallowCastArrayFunc = true
	return false
}

func (*illegalFunctionChecker) Leave(ast.Node) (proceed bool) {
	return true
}

const (
	typeColumn = iota
	typeIndex
)

func checkIllegalFn4Generated(name string, genType int, expr ast.ExprNode) error {
	if expr == nil {
		return nil
	}
	// All generated-column call sites apply checkEmbedTextGeneratedColumn next,
	// which admits only the dedicated STORED EMBED_TEXT form. Functional
	// indexes keep EMBED_TEXT blocked by the general illegal-function list.
	c := illegalFunctionChecker{allowEmbedText: genType == typeColumn}
	ast.Walk(expr, &c)
	if c.hasIllegalFunc || c.hasMatchAgainst {
		switch genType {
		case typeColumn:
			if c.hasMatchAgainst && !c.hasIllegalFunc {
				return dbterror.ErrGeneratedColumnNamedFunctionIsNotAllowed.GenWithStackByArgs(name, "match")
			}
			return dbterror.ErrGeneratedColumnFunctionIsNotAllowed.GenWithStackByArgs(name)
		case typeIndex:
			return dbterror.ErrFunctionalIndexFunctionIsNotAllowed.GenWithStackByArgs(name)
		}
	}
	if c.hasAggFunc {
		return dbterror.ErrInvalidGroupFuncUse
	}
	if c.hasRowVal {
		switch genType {
		case typeColumn:
			return dbterror.ErrGeneratedColumnRowValueIsNotAllowed.GenWithStackByArgs(name)
		case typeIndex:
			return dbterror.ErrFunctionalIndexRowValueIsNotAllowed.GenWithStackByArgs(name)
		}
	}
	if c.hasWindowFunc {
		return dbterror.ErrWindowInvalidWindowFuncUse.GenWithStackByArgs(name)
	}
	if c.otherErr != nil {
		return c.otherErr
	}
	if genType == typeIndex && c.hasNotGAFunc4ExprIdx && !config.GetGlobalConfig().Experimental.AllowsExpressionIndex {
		return dbterror.ErrUnsupportedExpressionIndex
	}
	if genType == typeColumn && c.hasCastArrayFunc {
		return expression.ErrNotSupportedYet.GenWithStackByArgs("Use of CAST( .. AS .. ARRAY) outside of functional index in CREATE(non-SELECT)/ALTER TABLE or in general expressions")
	}
	return nil
}

func checkIndexOrStored(tbl table.Table, oldCol, newCol *table.Column) error {
	isIndexed := false
	for _, idx := range tbl.Indices() {
		for _, col := range idx.Meta().Columns {
			if col.Name.L == oldCol.Name.L || col.Name.L == newCol.Name.L {
				isIndexed = true
				break
			}
		}
		if isIndexed {
			break
		}
	}

	if oldCol.GeneratedExprString == newCol.GeneratedExprString {
		if oldCol.FieldType.Equal(&newCol.FieldType) || !isIndexed {
			return nil
		}
		return dbterror.ErrUnsupportedOnGeneratedColumn.GenWithStack("Unsupported modification for generated columns covered by an index")
	}

	if newCol.GeneratedStored {
		return dbterror.ErrUnsupportedOnGeneratedColumn.GenWithStackByArgs("modifying a stored column")
	}

	if isIndexed {
		return dbterror.ErrUnsupportedOnGeneratedColumn.GenWithStack("Unsupported modification for generated columns covered by an index")
	}
	return nil
}

// checkAutoIncrementRef checks if an generated column depends on an auto-increment column and raises an error if so.
// See https://dev.mysql.com/doc/refman/5.7/en/create-table-generated-columns.html for details.
func checkAutoIncrementRef(name string, dependencies map[string]struct{}, tbInfo *model.TableInfo) error {
	exists, autoIncrementColumn := infoschema.HasAutoIncrementColumn(tbInfo)
	if exists {
		if _, found := dependencies[autoIncrementColumn]; found {
			return dbterror.ErrGeneratedColumnRefAutoInc.GenWithStackByArgs(name)
		}
	}
	return nil
}

// checkExpressionIndexAutoIncrement checks if an generated column depends on an auto-increment column and raises an error if so.
func checkExpressionIndexAutoIncrement(name string, dependencies map[string]struct{}, tbInfo *model.TableInfo) error {
	exists, autoIncrementColumn := infoschema.HasAutoIncrementColumn(tbInfo)
	if exists {
		if _, found := dependencies[autoIncrementColumn]; found {
			return dbterror.ErrExpressionIndexCanNotRefer.GenWithStackByArgs(name)
		}
	}
	return nil
}

func checkEmbedTextGeneratedColumn(name string, expr ast.ExprNode, isStored bool) error {
	if !expression.ContainsEmbedTextFunc(expr) {
		return nil
	}
	if err := expression.CheckEmbedTextAllowed(); err != nil {
		return dbterror.ErrUnsupportedOnGeneratedColumn.GenWithStack(err.Error())
	}
	if !expression.IsEmbedTextFuncCall(expr) {
		return dbterror.ErrUnsupportedOnGeneratedColumn.GenWithStack("using EMBED_TEXT() as a nested expression inside other functions or expressions")
	}
	if !isStored {
		return dbterror.ErrUnsupportedOnGeneratedColumn.GenWithStack("using EMBED_TEXT() in a virtual generated column")
	}
	if _, err := expression.ExtractEmbedTextInfo(expr); err != nil {
		return dbterror.ErrUnsupportedOnGeneratedColumn.GenWithStack("EMBED_TEXT() usage in generated column '%s': %v", name, err)
	}
	return nil
}

func findEmbedTextDependency(dependColNames map[string]struct{}, cols []*table.Column) (string, bool) {
	for _, col := range cols {
		if _, ok := dependColNames[col.Name.L]; !ok {
			continue
		}
		if col.IsGenerated() && expression.IsEmbedTextFuncCall(col.GeneratedExpr.Internal()) {
			return col.Name.L, true
		}
	}
	return "", false
}

func embedTextDependencyErr(colName, depCol string) error {
	return dbterror.ErrUnsupportedOnGeneratedColumn.GenWithStack("generated column '%s' depends on generated column '%s' that uses EMBED_TEXT()", colName, depCol)
}
