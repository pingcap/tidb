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
	"fmt"
	"unicode/utf8"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/infoschema"
	infoschemactx "github.com/pingcap/tidb/pkg/infoschema/context"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/metabuild"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/dbterror"
)

// FK definition and schema-change rules live here. Callers choose their metadata
// view and retain responsibility for job cancellation and retry policy. Submission
// may plan a missing child index; execution must verify that index already exists.

func checkTableForeignKeysValid(sctx sessionctx.Context, is infoschema.InfoSchema, schema string, tbInfo *model.TableInfo) error {
	if !vardef.EnableForeignKey.Load() {
		return nil
	}
	//nolint:forbidigo
	fkCheck := sctx.GetSessionVars().ForeignKeyChecks
	for _, fk := range tbInfo.ForeignKeys {
		if fk.Version < model.FKVersion1 {
			continue
		}
		err := checkTableForeignKeyValid(is, schema, tbInfo, fk, fkCheck)
		if err != nil {
			return err
		}
	}

	ctx := infoschema.WithRefillOption(context.Background(), false)
	return checkForeignKeyChildren(ctx, is, schema, tbInfo)
}

func checkRecoverTableForeignKeys(is infoschema.InfoSchema, schema string, recoverInfo *model.RecoverTableInfo, snapshotMeta meta.Reader) error {
	tbInfo := recoverInfo.TableInfo
	for _, fk := range tbInfo.ForeignKeys {
		if fk.Version >= model.FKVersion1 {
			if err := checkRecoverForeignKeyOrigin(schema, recoverInfo, snapshotMeta); err != nil {
				return err
			}
			break
		}
	}
	// A standalone recovery cannot prove that an external FK endpoint still
	// identifies the same table or that rows on both sides still match.
	for _, fk := range tbInfo.ForeignKeys {
		if fk.Version >= model.FKVersion1 &&
			(fk.RefSchema.L != schema || fk.RefTable.L != tbInfo.Name.L) {
			return dbterror.ErrGeneralUnsupportedDDL.GenWithStackByArgs(
				"recover/flashback table with foreign keys")
		}
	}
	if len(is.GetTableReferredForeignKeys(schema, tbInfo.Name.L)) > 0 {
		return dbterror.ErrGeneralUnsupportedDDL.GenWithStackByArgs(
			"recover/flashback table referenced by foreign keys")
	}
	return nil
}

// checkRecoverForeignKeyOrigin validates historical identity before checking the
// restored definition. Call only for a table with enforced foreign keys.
func checkRecoverForeignKeyOrigin(schema string, recoverInfo *model.RecoverTableInfo, snapshotMeta meta.Reader) error {
	tbInfo := recoverInfo.TableInfo
	// A legacy submitter may already have renamed the table in the job.
	// Only the original metadata can distinguish a rewritten self-reference
	// from an external reference to the new name.
	if recoverInfo.OldSchemaName == "" || recoverInfo.OldTableName == "" || recoverInfo.SnapshotTS == 0 {
		return dbterror.ErrGeneralUnsupportedDDL.GenWithStackByArgs(
			"recover/flashback table without original table metadata")
	}
	if recoverInfo.OldSchemaName == schema && recoverInfo.OldTableName == tbInfo.Name.L {
		return nil
	}
	originalTable, err := snapshotMeta.GetTable(recoverInfo.SchemaID, tbInfo.ID)
	if err != nil {
		return errors.Trace(err)
	}
	if originalTable == nil {
		return infoschema.ErrTableNotExists.GenWithStackByArgs(recoverInfo.OldSchemaName, recoverInfo.OldTableName)
	}
	if originalTable.Name.L != recoverInfo.OldTableName {
		return dbterror.ErrGeneralUnsupportedDDL.GenWithStackByArgs(
			"recover/flashback table with mismatched original table metadata")
	}
	for _, originalFK := range originalTable.ForeignKeys {
		if originalFK.Version >= model.FKVersion1 &&
			(originalFK.RefSchema.L != recoverInfo.OldSchemaName || originalFK.RefTable.L != originalTable.Name.L) {
			return dbterror.ErrGeneralUnsupportedDDL.GenWithStackByArgs(
				"recover/flashback table with foreign keys")
		}
	}
	return nil
}

func isPermanentRecoverTableForeignKeyError(err error) bool {
	return dbterror.ErrGeneralUnsupportedDDL.Equal(err) ||
		infoschema.ErrTableNotExists.Equal(err) || meta.ErrDBNotExists.Equal(err)
}

// resolveForeignKeyParent uses the caller's metadata snapshot. Self-references
// must use the proposed table definition, which may not be in InfoSchema yet.
// A missing parent is allowed only when foreign_key_checks is disabled.
func resolveForeignKeyParent(
	ctx context.Context, is infoschema.InfoSchema, schema string,
	tbl *model.TableInfo, fk *model.FKInfo, fkCheck bool,
) (*model.TableInfo, error) {
	if fk.RefSchema.L == schema && fk.RefTable.L == tbl.Name.L {
		return tbl, nil
	}
	parent, err := is.TableByName(ctx, fk.RefSchema, fk.RefTable)
	if err != nil {
		if !fkCheck && (infoschema.ErrTableNotExists.Equal(err) || infoschema.ErrDatabaseNotExists.Equal(err)) {
			return nil, nil
		}
		return nil, err
	}
	return parent.Meta(), nil
}

func checkTableForeignKeyValid(is infoschema.InfoSchema, schema string, tbInfo *model.TableInfo, fk *model.FKInfo, fkCheck bool) error {
	var referTblInfo *model.TableInfo
	if fk.RefSchema.L == schema && fk.RefTable.L == tbInfo.Name.L {
		same := true
		for i, col := range fk.Cols {
			if col.L != fk.RefCols[i].L {
				same = false
				break
			}
		}
		if same {
			// self-reference with same columns is not support.
			return infoschema.ErrCannotAddForeign
		}
		referTblInfo = tbInfo
	} else {
		var err error
		referTblInfo, err = resolveForeignKeyParent(context.Background(), is, schema, tbInfo, fk, fkCheck)
		if err != nil {
			return infoschema.ErrForeignKeyCannotOpenParent.GenWithStackByArgs(fk.RefTable.O)
		}
		if referTblInfo == nil {
			return nil
		}
	}
	return checkTableForeignKey(referTblInfo, tbInfo, fk)
}

func checkTableForeignKeyValidInOwner(jobCtx *jobContext, job *model.Job, tbInfo *model.TableInfo, fkCheck bool) (retryable bool, _ error) {
	if !vardef.EnableForeignKey.Load() {
		return false, nil
	}
	is := jobCtx.infoCache.GetLatest()
	for _, fk := range tbInfo.ForeignKeys {
		if fk.Version < model.FKVersion1 {
			continue
		}
		referTableInfo, err := resolveForeignKeyParent(jobCtx.stepCtx, is, job.SchemaName, tbInfo, fk, fkCheck)
		if err != nil {
			return false, err
		}
		if referTableInfo == nil {
			continue
		}

		err = checkTableForeignKey(referTableInfo, tbInfo, fk)
		if err != nil {
			return false, err
		}
	}
	return false, checkForeignKeyChildren(jobCtx.stepCtx, is, job.SchemaName, tbInfo)
}

// checkForeignKeyChildren validates references that may have been created while
// this parent was absent with foreign_key_checks disabled. Both submission and
// owner validation must check them against the proposed parent definition.
func checkForeignKeyChildren(ctx context.Context, is infoschema.InfoSchema, schema string, tbInfo *model.TableInfo) error {
	for _, referredFK := range is.GetTableReferredForeignKeys(schema, tbInfo.Name.L) {
		childTable, err := is.TableByName(ctx, referredFK.ChildSchema, referredFK.ChildTable)
		if err != nil {
			return err
		}
		fk := model.FindFKInfoByName(childTable.Meta().ForeignKeys, referredFK.ChildFKName.L)
		if fk == nil {
			continue
		}
		err = checkTableForeignKey(tbInfo, childTable.Meta(), fk)
		if err != nil {
			return err
		}
	}
	return nil
}

func areForeignKeyColumnsCompatible(col, refCol *model.ColumnInfo) bool {
	return col.GetType() == refCol.GetType() &&
		mysql.HasUnsignedFlag(col.GetFlag()) == mysql.HasUnsignedFlag(refCol.GetFlag()) &&
		col.GetCharset() == refCol.GetCharset() &&
		col.GetCollate() == refCol.GetCollate()
}

func isPKHandleCoveringForeignKeyCols(tbInfo *model.TableInfo, cols []ast.CIStr) bool {
	if !tbInfo.PKIsHandle || len(cols) != 1 {
		return false
	}
	pkCol := tbInfo.GetPkColInfo()
	return pkCol != nil && pkCol.Name.L == cols[0].L
}

func hasForeignKeySupportingIndex(
	tbInfo *model.TableInfo, indices []*model.IndexInfo, cols []ast.CIStr,
	publicOnly, allowWriteReorg bool,
) bool {
	if isPKHandleCoveringForeignKeyCols(tbInfo, cols) {
		return true
	}
	for _, idx := range indices {
		if publicOnly {
			if idx.State != model.StatePublic &&
				!(allowWriteReorg && idx.State == model.StateWriteReorganization && !idx.IsRemoving()) {
				continue
			}
		}
		if model.IsIndexPrefixCoveredForForeignKey(tbInfo, idx, cols...) {
			return true
		}
	}
	return false
}

func checkTableForeignKey(referTblInfo, tblInfo *model.TableInfo, fkInfo *model.FKInfo) error {
	if referTblInfo.TempTableType != model.TempTableNone || tblInfo.TempTableType != model.TempTableNone {
		return infoschema.ErrCannotAddForeign
	}
	if referTblInfo.TTLInfo != nil {
		return dbterror.ErrUnsupportedTTLReferencedByFK
	}
	if referTblInfo.GetPartitionInfo() != nil || tblInfo.GetPartitionInfo() != nil {
		return infoschema.ErrForeignKeyOnPartitioned
	}

	// check refer columns in parent table.
	for i := range fkInfo.RefCols {
		refCol := model.FindColumnInfo(referTblInfo.Columns, fkInfo.RefCols[i].L)
		if refCol == nil {
			return infoschema.ErrForeignKeyNoColumnInParent.GenWithStackByArgs(fkInfo.RefCols[i], fkInfo.Name, fkInfo.RefTable)
		}
		if refCol.IsVirtualGenerated() {
			return infoschema.ErrForeignKeyCannotUseVirtualColumn.GenWithStackByArgs(fkInfo.Name, fkInfo.RefCols[i])
		}
		col := model.FindColumnInfo(tblInfo.Columns, fkInfo.Cols[i].L)
		if col == nil {
			return dbterror.ErrKeyColumnDoesNotExits.GenWithStackByArgs(fkInfo.Cols[i])
		}
		if !areForeignKeyColumnsCompatible(col, refCol) {
			return dbterror.ErrFKIncompatibleColumns.GenWithStackByArgs(col.Name, refCol.Name, fkInfo.Name)
		}
	}
	// check refer columns should have index.
	if !hasForeignKeySupportingIndex(referTblInfo, referTblInfo.Indices, fkInfo.RefCols, referTblInfo != tblInfo, false) {
		return infoschema.ErrForeignKeyNoIndexInParent.GenWithStackByArgs(fkInfo.Name, fkInfo.RefTable)
	}
	return nil
}

func checkModifyColumnWithForeignKeyConstraint(is infoschema.InfoSchema, dbName string, tbInfo *model.TableInfo, originalCol, newCol *model.ColumnInfo) error {
	// WARN: is maybe nil.
	if !vardef.EnableForeignKey.Load() || is == nil {
		return nil
	}
	typeLenChanged := newCol.GetType() != originalCol.GetType() ||
		newCol.GetFlen() != originalCol.GetFlen() ||
		newCol.GetDecimal() != originalCol.GetDecimal()
	fkShapeChanged := typeLenChanged ||
		mysql.HasUnsignedFlag(newCol.GetFlag()) != mysql.HasUnsignedFlag(originalCol.GetFlag()) ||
		newCol.GetCharset() != originalCol.GetCharset() ||
		newCol.GetCollate() != originalCol.GetCollate() ||
		(!mysql.HasNotNullFlag(originalCol.GetFlag()) && mysql.HasNotNullFlag(newCol.GetFlag()))
	if !fkShapeChanged {
		return nil
	}

	for _, fkInfo := range tbInfo.ForeignKeys {
		if fkInfo.Version < model.FKVersion1 {
			continue
		}
		for i, col := range fkInfo.Cols {
			if col.L != originalCol.Name.L {
				continue
			}
			if mysql.HasNotNullFlag(newCol.GetFlag()) &&
				(ast.ReferOptionType(fkInfo.OnDelete) == ast.ReferOptionSetNull ||
					ast.ReferOptionType(fkInfo.OnUpdate) == ast.ReferOptionSetNull) {
				return infoschema.ErrForeignKeyColumnNotNull.GenWithStackByArgs(newCol.Name.O, fkInfo.Name)
			}
			var referTblMeta *model.TableInfo
			if fkInfo.RefSchema.L == dbName && fkInfo.RefTable.L == tbInfo.Name.L {
				referTblMeta = tbInfo
			} else {
				referTable, err := is.TableByName(context.Background(), fkInfo.RefSchema, fkInfo.RefTable)
				if err != nil {
					return err
				}
				referTblMeta = referTable.Meta()
			}
			referCol := model.FindColumnInfo(referTblMeta.Columns, fkInfo.RefCols[i].L)
			if referTblMeta == tbInfo && fkInfo.RefCols[i].L == originalCol.Name.L {
				referCol = newCol
			}
			if referCol == nil {
				return infoschema.ErrColumnNotExists.GenWithStackByArgs(fkInfo.RefCols[i].L, referTblMeta.Name.L)
			}
			if !areForeignKeyColumnsCompatible(newCol, referCol) {
				return dbterror.ErrFKIncompatibleColumns.GenWithStackByArgs(newCol.Name, fkInfo.RefCols[i], fkInfo.Name)
			}
			if typeLenChanged && !isAcceptableForeignKeyColumnChange(newCol, originalCol, referCol) {
				return dbterror.ErrForeignKeyColumnCannotChange.GenWithStackByArgs(originalCol.Name, fkInfo.Name)
			}
		}
	}
	referredFKs := is.GetTableReferredForeignKeys(dbName, tbInfo.Name.L)
	for _, referredFK := range referredFKs {
		for i, col := range referredFK.Cols {
			if col.L != originalCol.Name.L {
				continue
			}
			var childMeta *model.TableInfo
			if referredFK.ChildSchema.L == dbName && referredFK.ChildTable.L == tbInfo.Name.L {
				childMeta = tbInfo
			} else {
				if !is.TableExists(referredFK.ChildSchema, referredFK.ChildTable) {
					continue
				}
				childTbl, err := is.TableByName(context.Background(), referredFK.ChildSchema, referredFK.ChildTable)
				if err != nil {
					return err
				}
				childMeta = childTbl.Meta()
			}
			fk := model.FindFKInfoByName(childMeta.ForeignKeys, referredFK.ChildFKName.L)
			if fk == nil || i >= len(fk.Cols) {
				continue
			}
			childCol := model.FindColumnInfo(childMeta.Columns, fk.Cols[i].L)
			if childMeta == tbInfo && fk.Cols[i].L == originalCol.Name.L {
				childCol = newCol
			}
			if childCol == nil {
				continue
			}
			if !areForeignKeyColumnsCompatible(childCol, newCol) {
				return dbterror.ErrFKIncompatibleColumns.GenWithStackByArgs(childCol.Name, originalCol.Name, referredFK.ChildFKName)
			}
			if typeLenChanged && !isAcceptableForeignKeyColumnChange(newCol, originalCol, childCol) {
				return dbterror.ErrForeignKeyColumnCannotChangeChild.GenWithStackByArgs(originalCol.Name, referredFK.ChildFKName, referredFK.ChildSchema.L+"."+referredFK.ChildTable.L)
			}
		}
	}

	return nil
}

func checkModifyColumnWithForeignKeyConstraintInOwner(
	infoCache *infoschema.InfoCache, job *model.Job, dbName string,
	tbInfo *model.TableInfo, originalCol, newCol *model.ColumnInfo,
) error {
	if !vardef.EnableForeignKey.Load() {
		return nil
	}
	err := checkModifyColumnWithForeignKeyConstraint(infoCache.GetLatest(), dbName, tbInfo, originalCol, newCol)
	if err != nil {
		job.State = model.JobStateCancelled
		return err
	}
	return nil
}

func isAcceptableForeignKeyColumnChange(newCol, originalCol, relatedCol *model.ColumnInfo) bool {
	switch newCol.GetType() {
	case mysql.TypeTiny, mysql.TypeShort, mysql.TypeInt24, mysql.TypeLong, mysql.TypeLonglong:
		// For integer data types, value from GetFlen indicates the minimum display width and is unrelated to the range of values a type can store.
		// We don't have to prevent the length change. See: https://dev.mysql.com/doc/refman/8.0/en/numeric-type-syntax.html
		return true
	}

	if newCol.GetFlen() < relatedCol.GetFlen() {
		return false
	}
	if newCol.GetFlen() < originalCol.GetFlen() {
		return false
	}
	if newCol.GetType() == mysql.TypeNewDecimal {
		if newCol.GetFlen() != originalCol.GetFlen() || newCol.GetDecimal() != originalCol.GetDecimal() {
			return false
		}
	}

	return true
}

func checkTableHasForeignKeyReferred(is infoschemactx.MetaOnlyInfoSchema, schema, tbl string, ignoreTables []ast.Ident, fkCheck bool) *model.ReferredFKInfo {
	if !fkCheck {
		return nil
	}
	ident := ast.Ident{Schema: ast.NewCIStr(schema), Name: ast.NewCIStr(tbl)}
	deps := loadForeignKeyDependencies(is, []ast.Ident{ident})
	return deps.firstReferenceOutside(schemaAndTable{schema: ident.Schema.L, table: ident.Name.L}, foreignKeyTableSet(ignoreTables))
}

func checkDropTableHasForeignKeyReferredInOwner(infoCache *infoschema.InfoCache, job *model.Job, tblName ast.CIStr, args *model.DropTableArgs) error {
	if !vardef.EnableForeignKey.Load() {
		return nil
	}
	// DROP TABLE jobs commit independently. Only a self-reference is safe to
	// ignore; another table named in the statement may survive a later job.
	objectIdents := []ast.Ident{{Schema: ast.NewCIStr(job.SchemaName), Name: ast.NewCIStr(job.TableName)}}
	fkCheck := args.FKCheck
	referredFK, err := checkTableHasForeignKeyReferredInOwner(infoCache, job.SchemaName, job.TableName, objectIdents, fkCheck)
	if err != nil {
		return err
	}
	if referredFK != nil {
		job.State = model.JobStateCancelled
		return errors.Trace(dbterror.ErrForeignKeyCannotDropParent.GenWithStackByArgs(
			tblName, referredFK.ChildFKName, referredFK.ChildTable))
	}
	return nil
}

func checkTruncateTableHasForeignKeyReferredInOwner(infoCache *infoschema.InfoCache, job *model.Job, tblInfo *model.TableInfo, fkCheck bool) error {
	referredFK, err := checkTableHasForeignKeyReferredInOwner(infoCache, job.SchemaName, job.TableName, []ast.Ident{{Name: tblInfo.Name, Schema: ast.NewCIStr(job.SchemaName)}}, fkCheck)
	if err != nil {
		return err
	}
	if referredFK != nil {
		job.State = model.JobStateCancelled
		msg := fmt.Sprintf("`%s`.`%s` CONSTRAINT `%s`", referredFK.ChildSchema, referredFK.ChildTable, referredFK.ChildFKName)
		return errors.Trace(dbterror.ErrTruncateIllegalForeignKey.GenWithStackByArgs(msg))
	}
	return nil
}

func checkTableHasForeignKeyReferredInOwner(infoCache *infoschema.InfoCache, schema, tbl string, ignoreTables []ast.Ident, fkCheck bool) (_ *model.ReferredFKInfo, _ error) {
	if !vardef.EnableForeignKey.Load() {
		return nil, nil
	}
	is := infoCache.GetLatest()
	referredFK := checkTableHasForeignKeyReferred(is, schema, tbl, ignoreTables, fkCheck)
	return referredFK, nil
}

// foreignKeyColumnUse describes a local column set, on either side of an FK.
// Unlike DROP TABLE planning, ALTER checks retain unresolved incoming references.
type foreignKeyColumnUse struct {
	columns    []ast.CIStr
	name       ast.CIStr
	childTable ast.CIStr
	incoming   bool
	enforced   bool
}

func foreignKeyColumnUses(is infoschema.InfoSchema, schema string, tbl *model.TableInfo) []foreignKeyColumnUse {
	uses := make([]foreignKeyColumnUse, 0, len(tbl.ForeignKeys))
	for _, fk := range tbl.ForeignKeys {
		uses = append(uses, foreignKeyColumnUse{columns: fk.Cols, name: fk.Name, enforced: fk.Version >= model.FKVersion1})
	}
	for _, ref := range is.GetTableReferredForeignKeys(schema, tbl.Name.L) {
		uses = append(uses, foreignKeyColumnUse{
			columns: ref.Cols, name: ref.ChildFKName, childTable: ref.ChildTable, incoming: true, enforced: true,
		})
	}
	return uses
}

func checkIndexNeededInForeignKey(is infoschema.InfoSchema, dbName string, tbInfo *model.TableInfo, idxInfo *model.IndexInfo) error {
	uses := foreignKeyColumnUses(is, dbName, tbInfo)
	if len(uses) == 0 {
		return nil
	}
	remainIdxs := make([]*model.IndexInfo, 0, len(tbInfo.Indices))
	for _, idx := range tbInfo.Indices {
		if idx.ID == idxInfo.ID {
			continue
		}
		remainIdxs = append(remainIdxs, idx)
	}
	checkFn := func(cols []ast.CIStr) error {
		if !model.IsIndexPrefixCoveredForForeignKey(tbInfo, idxInfo, cols...) {
			return nil
		}
		if hasForeignKeySupportingIndex(tbInfo, remainIdxs, cols, true, false) {
			return nil
		}
		return dbterror.ErrDropIndexNeededInForeignKey.GenWithStackByArgs(idxInfo.Name)
	}
	for _, use := range uses {
		if !use.enforced {
			continue
		}
		if err := checkFn(use.columns); err != nil {
			return err
		}
	}
	return nil
}

func checkIndexNeededInForeignKeyInOwner(infoCache *infoschema.InfoCache, job *model.Job, dbName string, tbInfo *model.TableInfo, idxInfo *model.IndexInfo) error {
	// Rollback of an ADD INDEX job must be able to remove its non-public index,
	// and a DROP INDEX past StatePublic is non-rollbackable and must roll forward.
	if !vardef.EnableForeignKey.Load() || job.IsRollingback() || idxInfo.State != model.StatePublic {
		return nil
	}
	is := infoCache.GetLatest()
	err := checkIndexNeededInForeignKey(is, dbName, tbInfo, idxInfo)
	if err != nil {
		job.State = model.JobStateCancelled
		return err
	}
	return nil
}

func checkDropColumnWithForeignKeyConstraint(is infoschema.InfoSchema, dbName string, tbInfo *model.TableInfo, colName string) error {
	for _, use := range foreignKeyColumnUses(is, dbName, tbInfo) {
		for _, col := range use.columns {
			if col.L != colName {
				continue
			}
			if use.incoming {
				return dbterror.ErrFkColumnCannotDropChild.GenWithStackByArgs(colName, use.name, use.childTable)
			}
			return dbterror.ErrFkColumnCannotDrop.GenWithStackByArgs(colName, use.name)
		}
	}
	return nil
}

func checkDropColumnWithForeignKeyConstraintInOwner(infoCache *infoschema.InfoCache, job *model.Job, tbInfo *model.TableInfo, colName string) error {
	if !vardef.EnableForeignKey.Load() {
		return nil
	}
	is := infoCache.GetLatest()
	err := checkDropColumnWithForeignKeyConstraint(is, job.SchemaName, tbInfo, colName)
	if err != nil {
		job.State = model.JobStateCancelled
		return errors.Trace(err)
	}
	return nil
}

func checkDatabaseHasForeignKeyReferred(ctx context.Context, is infoschema.InfoSchema, schema ast.CIStr, fkCheck bool) error {
	if !fkCheck {
		return nil
	}
	tableNameInfos, err := is.SchemaSimpleTableInfos(ctx, schema)
	if err != nil {
		return errors.Trace(err)
	}
	tableNames := make([]ast.Ident, len(tableNameInfos))
	for i := range tableNameInfos {
		tableNames[i] = ast.Ident{Schema: schema, Name: tableNameInfos[i].Name}
	}
	return loadForeignKeyDependencies(is, tableNames).checkDrop(tableNames)
}

func checkDatabaseHasForeignKeyReferredInOwner(jobCtx *jobContext, job *model.Job) error {
	if !vardef.EnableForeignKey.Load() {
		return nil
	}
	args, err := model.GetDropSchemaArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return errors.Trace(err)
	}
	fkCheck := args.FKCheck
	if !fkCheck {
		return nil
	}
	is := jobCtx.infoCache.GetLatest()
	err = checkDatabaseHasForeignKeyReferred(jobCtx.stepCtx, is, ast.NewCIStr(job.SchemaName), fkCheck)
	if err != nil {
		job.State = model.JobStateCancelled
	}
	return errors.Trace(err)
}

func checkFKDupName(tbInfo *model.TableInfo, fkName ast.CIStr) error {
	for _, fkInfo := range tbInfo.ForeignKeys {
		if fkName.L == fkInfo.Name.L {
			return dbterror.ErrFkDupName.GenWithStackByArgs(fkName.O)
		}
	}
	return nil
}

func checkAddForeignKeyValid(is infoschema.InfoSchema, schema string, tbInfo *model.TableInfo, fk *model.FKInfo, fkCheck bool) error {
	if !vardef.EnableForeignKey.Load() {
		return nil
	}
	err := checkTableForeignKeyValid(is, schema, tbInfo, fk, fkCheck)
	if err != nil {
		return err
	}
	return nil
}

func checkAddForeignKeyValidInOwner(infoCache *infoschema.InfoCache, schema string, tbInfo *model.TableInfo, fk *model.FKInfo, fkCheck, allowWriteReorg bool) error {
	err := checkFKDupName(tbInfo, fk.Name)
	if err != nil {
		return err
	}
	if !vardef.EnableForeignKey.Load() {
		return nil
	}
	is := infoCache.GetLatest()
	err = checkAddForeignKeyValid(is, schema, tbInfo, fk, fkCheck)
	if err != nil {
		return errors.Trace(err)
	}
	// check foreign key columns should have index.
	if !hasForeignKeySupportingIndex(tbInfo, tbInfo.Indices, fk.Cols, true, allowWriteReorg) {
		return errors.Errorf("Failed to add the foreign key constraint. Missing index for '%s' foreign key columns in the table '%s'", fk.Name, tbInfo.Name)
	}
	return nil
}

func buildFKInfo(fkName ast.CIStr, keys []*ast.IndexPartSpecification, refer *ast.ReferenceDef, cols []*table.Column) (*model.FKInfo, error) {
	if len(keys) != len(refer.IndexPartSpecifications) {
		return nil, infoschema.ErrForeignKeyNotMatch.GenWithStackByArgs(fkName, "Key reference and table reference don't match")
	}
	if err := checkTooLongForeignKey(fkName); err != nil {
		return nil, err
	}
	if err := checkTooLongSchema(refer.Table.Schema); err != nil {
		return nil, err
	}
	if err := checkTooLongTable(refer.Table.Name); err != nil {
		return nil, err
	}

	// all base columns of stored generated columns
	baseCols := make(map[string]struct{})
	for _, col := range cols {
		if col.IsGenerated() && col.GeneratedStored {
			for name := range col.Dependences {
				baseCols[name] = struct{}{}
			}
		}
	}

	fkInfo := &model.FKInfo{
		Name:      fkName,
		RefSchema: refer.Table.Schema,
		RefTable:  refer.Table.Name,
		Cols:      make([]ast.CIStr, len(keys)),
	}
	if vardef.EnableForeignKey.Load() {
		fkInfo.Version = model.FKVersion1
	}

	for i, key := range keys {
		// Check add foreign key to generated columns
		// For more detail, see https://dev.mysql.com/doc/refman/8.0/en/innodb-foreign-key-constraints.html#innodb-foreign-key-generated-columns
		for _, col := range cols {
			if col.Name.L != key.Column.Name.L {
				continue
			}
			if col.IsGenerated() {
				// Check foreign key on virtual generated columns
				if !col.GeneratedStored {
					return nil, infoschema.ErrForeignKeyCannotUseVirtualColumn.GenWithStackByArgs(fkInfo.Name.O, col.Name.O)
				}

				// Check wrong reference options of foreign key on stored generated columns
				switch refer.OnUpdate.ReferOpt {
				case ast.ReferOptionCascade, ast.ReferOptionSetNull, ast.ReferOptionSetDefault:
					//nolint: gosec
					return nil, dbterror.ErrWrongFKOptionForGeneratedColumn.GenWithStackByArgs("ON UPDATE " + refer.OnUpdate.ReferOpt.String())
				}
				switch refer.OnDelete.ReferOpt {
				case ast.ReferOptionSetNull, ast.ReferOptionSetDefault:
					//nolint: gosec
					return nil, dbterror.ErrWrongFKOptionForGeneratedColumn.GenWithStackByArgs("ON DELETE " + refer.OnDelete.ReferOpt.String())
				}
				continue
			}
			// Check wrong reference options of foreign key on base columns of stored generated columns
			if _, ok := baseCols[col.Name.L]; ok {
				switch refer.OnUpdate.ReferOpt {
				case ast.ReferOptionCascade, ast.ReferOptionSetNull, ast.ReferOptionSetDefault:
					return nil, infoschema.ErrCannotAddForeign
				}
				switch refer.OnDelete.ReferOpt {
				case ast.ReferOptionCascade, ast.ReferOptionSetNull, ast.ReferOptionSetDefault:
					return nil, infoschema.ErrCannotAddForeign
				}
			}
		}
		col := table.FindCol(cols, key.Column.Name.O)
		if col == nil {
			return nil, dbterror.ErrKeyColumnDoesNotExits.GenWithStackByArgs(key.Column.Name)
		}
		if mysql.HasNotNullFlag(col.GetFlag()) && (refer.OnDelete.ReferOpt == ast.ReferOptionSetNull || refer.OnUpdate.ReferOpt == ast.ReferOptionSetNull) {
			return nil, infoschema.ErrForeignKeyColumnNotNull.GenWithStackByArgs(col.Name.O, fkName)
		}
		fkInfo.Cols[i] = key.Column.Name
	}

	fkInfo.RefCols = make([]ast.CIStr, len(refer.IndexPartSpecifications))
	for i, key := range refer.IndexPartSpecifications {
		if err := checkTooLongColumn(key.Column.Name); err != nil {
			return nil, err
		}
		fkInfo.RefCols[i] = key.Column.Name
	}

	fkInfo.OnDelete = int(refer.OnDelete.ReferOpt)
	fkInfo.OnUpdate = int(refer.OnUpdate.ReferOpt)

	return fkInfo, nil
}

func checkTooLongForeignKey(fk ast.CIStr) error {
	if utf8.RuneCountInString(fk.L) > mysql.MaxForeignKeyIdentifierLen {
		return dbterror.ErrTooLongIdent.GenWithStackByArgs(fk)
	}
	return nil
}

// GetColumnForeignKeyInfo returns the wanted foreign key info
func GetColumnForeignKeyInfo(colName string, fkInfos []*model.FKInfo) *model.FKInfo {
	for _, fkInfo := range fkInfos {
		for _, col := range fkInfo.Cols {
			if col.L == colName {
				return fkInfo
			}
		}
	}
	return nil
}

// addIndexForForeignKey auto-creates a supporting index when the table has no
// eligible index covering the foreign key columns.
func addIndexForForeignKey(ctx *metabuild.Context, tbInfo *model.TableInfo) error {
	if len(tbInfo.ForeignKeys) == 0 {
		return nil
	}
	for _, fk := range tbInfo.ForeignKeys {
		if fk.Version < model.FKVersion1 {
			continue
		}
		if hasForeignKeySupportingIndex(tbInfo, tbInfo.Indices, fk.Cols, false, false) {
			continue
		}
		idxName := fk.Name
		if tbInfo.FindIndexByName(idxName.L) != nil {
			return dbterror.ErrDupKeyName.GenWithStack("duplicate key name %s", fk.Name.O)
		}
		keys := make([]*ast.IndexPartSpecification, 0, len(fk.Cols))
		for _, col := range fk.Cols {
			keys = append(keys, &ast.IndexPartSpecification{
				Column: &ast.ColumnName{Name: col},
				Length: types.UnspecifiedLength,
			})
		}
		idxInfo, err := BuildIndexInfo(ctx, tbInfo, idxName, false, false, model.ColumnarIndexTypeNA, keys, nil, model.StatePublic)
		if err != nil {
			return errors.Trace(err)
		}
		idxInfo.ID = AllocateIndexID(tbInfo)
		tbInfo.Indices = append(tbInfo.Indices, idxInfo)
	}
	return nil
}

func checkOperateDropIndexUseByForeignKey(info *model.MultiSchemaInfo, t table.Table) error {
	var remainIndexes, droppingIndexes []*model.IndexInfo
	tbInfo := t.Meta()
	for _, idx := range tbInfo.Indices {
		dropping := false
		for _, name := range info.DropIndexes {
			if name.L == idx.Name.L {
				dropping = true
				break
			}
		}
		if dropping {
			droppingIndexes = append(droppingIndexes, idx)
		} else {
			remainIndexes = append(remainIndexes, idx)
		}
	}

	for _, fk := range info.AddForeignKeys {
		if droppingIdx := model.FindIndexByColumnsForForeignKey(tbInfo, droppingIndexes, fk.Cols...); droppingIdx != nil &&
			!hasForeignKeySupportingIndex(tbInfo, remainIndexes, fk.Cols, true, false) {
			return dbterror.ErrDropIndexNeededInForeignKey.GenWithStackByArgs(droppingIdx.Name)
		}
	}
	return nil
}

func checkTablePartitioningForeignKeys(is infoschemactx.MetaOnlyInfoSchema, schema string, tbInfo *model.TableInfo) error {
	if !vardef.EnableForeignKey.Load() {
		return nil
	}
	for _, fk := range tbInfo.ForeignKeys {
		if fk.Version >= model.FKVersion1 {
			return infoschema.ErrForeignKeyOnPartitioned
		}
	}
	if is != nil {
		ident := ast.Ident{Schema: ast.NewCIStr(schema), Name: tbInfo.Name}
		deps := loadForeignKeyDependencies(is, []ast.Ident{ident})
		if len(deps[schemaAndTable{schema: ident.Schema.L, table: ident.Name.L}]) > 0 {
			return infoschema.ErrForeignKeyOnPartitioned
		}
	}
	return nil
}

func checkExchangePartitionForeignKeys(is infoschemactx.MetaOnlyInfoSchema, ntSchema string, nt *model.TableInfo) error {
	if len(nt.ForeignKeys) > 0 {
		return errors.Trace(dbterror.ErrPartitionExchangeForeignKey.GenWithStackByArgs(nt.Name))
	}
	if !vardef.EnableForeignKey.Load() || is == nil {
		return nil
	}
	ident := ast.Ident{Schema: ast.NewCIStr(ntSchema), Name: nt.Name}
	deps := loadForeignKeyDependencies(is, []ast.Ident{ident})
	if len(deps[schemaAndTable{schema: ident.Schema.L, table: ident.Name.L}]) > 0 {
		return errors.Trace(dbterror.ErrPartitionExchangeForeignKey.GenWithStackByArgs(nt.Name))
	}
	return nil
}
