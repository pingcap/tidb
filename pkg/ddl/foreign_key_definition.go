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
	"unicode/utf8"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/infoschema"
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

// FK definition construction, supporting-index primitives, and CREATE TABLE /
// ADD FOREIGN KEY parent-child invariants live here. Submission may plan a
// missing child index; owner validation verifies that index already exists.

func checkTableForeignKeysValid(sctx sessionctx.Context, is infoschema.InfoSchema, schema string, tbInfo *model.TableInfo) error {
	if !vardef.EnableForeignKey.Load() {
		return nil
	}
	//nolint:forbidigo
	fkCheck := sctx.GetSessionVars().ForeignKeyChecks
	childCtx := infoschema.WithRefillOption(context.Background(), false)
	return validateTableForeignKeys(context.Background(), childCtx, is, schema, tbInfo, fkCheck, true)
}

func checkTableForeignKeyValidInOwner(jobCtx *jobContext, job *model.Job, tbInfo *model.TableInfo, fkCheck bool) error {
	if !vardef.EnableForeignKey.Load() {
		return nil
	}
	is := jobCtx.infoCache.GetLatest()
	err := validateTableForeignKeys(jobCtx.stepCtx, jobCtx.stepCtx, is, job.SchemaName, tbInfo, fkCheck, false)
	return cancelJobOnForeignKeyError(job, err)
}

func validateTableForeignKeys(
	parentCtx, childCtx context.Context, is infoschema.InfoSchema,
	schema string, tbInfo *model.TableInfo, fkCheck, wrapOpenParentErr bool,
) error {
	for _, fk := range tbInfo.ForeignKeys {
		if fk.Version < model.FKVersion1 {
			continue
		}
		if err := checkForeignKeyConstraintWithParent(parentCtx, is, schema, tbInfo, fk, fkCheck, wrapOpenParentErr); err != nil {
			return err
		}
	}
	return checkForeignKeyChildren(childCtx, is, schema, tbInfo)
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

func checkForeignKeyConstraintWithParent(
	ctx context.Context, is infoschema.InfoSchema, schema string,
	tbInfo *model.TableInfo, fk *model.FKInfo, fkCheck, wrapOpenParentErr bool,
) error {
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
			// Self-reference on identical columns is not supported.
			return infoschema.ErrCannotAddForeign
		}
		referTblInfo = tbInfo
	} else {
		var err error
		referTblInfo, err = resolveForeignKeyParent(ctx, is, schema, tbInfo, fk, fkCheck)
		if err != nil {
			if wrapOpenParentErr {
				return infoschema.ErrForeignKeyCannotOpenParent.GenWithStackByArgs(fk.RefTable.O)
			}
			return err
		}
		if referTblInfo == nil {
			return nil
		}
	}
	return checkTableForeignKey(referTblInfo, tbInfo, fk)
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
		if err := checkTableForeignKey(tbInfo, childTable.Meta(), fk); err != nil {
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
	if !hasForeignKeySupportingIndex(referTblInfo, referTblInfo.Indices, fkInfo.RefCols, referTblInfo != tblInfo, false) {
		return infoschema.ErrForeignKeyNoIndexInParent.GenWithStackByArgs(fkInfo.Name, fkInfo.RefTable)
	}
	return nil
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
	return checkForeignKeyConstraintWithParent(context.Background(), is, schema, tbInfo, fk, fkCheck, true)
}

func checkAddForeignKeyValidInOwner(infoCache *infoschema.InfoCache, schema string, tbInfo *model.TableInfo, fk *model.FKInfo, fkCheck, allowWriteReorg bool) error {
	if err := checkFKDupName(tbInfo, fk.Name); err != nil {
		return err
	}
	if !vardef.EnableForeignKey.Load() {
		return nil
	}
	if err := checkAddForeignKeyValid(infoCache.GetLatest(), schema, tbInfo, fk, fkCheck); err != nil {
		return errors.Trace(err)
	}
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

	// All base columns of stored generated columns.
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
		// Check foreign keys referencing or using generated columns.
		// See https://dev.mysql.com/doc/refman/8.0/en/innodb-foreign-key-constraints.html#innodb-foreign-key-generated-columns
		for _, col := range cols {
			if col.Name.L != key.Column.Name.L {
				continue
			}
			if col.IsGenerated() {
				if !col.GeneratedStored {
					return nil, infoschema.ErrForeignKeyCannotUseVirtualColumn.GenWithStackByArgs(fkInfo.Name.O, col.Name.O)
				}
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
