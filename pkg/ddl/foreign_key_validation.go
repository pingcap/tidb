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

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/infoschema"
	infoschemactx "github.com/pingcap/tidb/pkg/infoschema/context"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/util/dbterror"
)

// Read-only schema-change guards that preserve existing foreign-key invariants
// across column, index, partition, and table-recovery DDLs live here.

func cancelJobOnForeignKeyError(job *model.Job, err error) error {
	if err != nil {
		job.State = model.JobStateCancelled
	}
	return err
}

func resolveRelatedTableForModifyColumn(
	is infoschema.InfoSchema, dbName string, tbInfo *model.TableInfo,
	targetSchema, targetTable ast.CIStr, skipMissing bool,
) (*model.TableInfo, error) {
	if targetSchema.L == dbName && targetTable.L == tbInfo.Name.L {
		return tbInfo, nil
	}
	if skipMissing && !is.TableExists(targetSchema, targetTable) {
		return nil, nil
	}
	tbl, err := is.TableByName(context.Background(), targetSchema, targetTable)
	if err != nil {
		return nil, err
	}
	return tbl.Meta(), nil
}

func findColumnAfterModify(tblMeta, changingTbl *model.TableInfo, colName ast.CIStr, originalCol, newCol *model.ColumnInfo) *model.ColumnInfo {
	if tblMeta == changingTbl && colName.L == originalCol.Name.L {
		return newCol
	}
	return model.FindColumnInfo(tblMeta.Columns, colName.L)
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
			referTblMeta, err := resolveRelatedTableForModifyColumn(is, dbName, tbInfo, fkInfo.RefSchema, fkInfo.RefTable, false)
			if err != nil {
				return err
			}
			referCol := findColumnAfterModify(referTblMeta, tbInfo, fkInfo.RefCols[i], originalCol, newCol)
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

	for _, referredFK := range is.GetTableReferredForeignKeys(dbName, tbInfo.Name.L) {
		for i, col := range referredFK.Cols {
			if col.L != originalCol.Name.L {
				continue
			}
			childMeta, err := resolveRelatedTableForModifyColumn(is, dbName, tbInfo, referredFK.ChildSchema, referredFK.ChildTable, true)
			if err != nil {
				return err
			}
			if childMeta == nil {
				continue
			}
			fk := model.FindFKInfoByName(childMeta.ForeignKeys, referredFK.ChildFKName.L)
			if fk == nil || i >= len(fk.Cols) {
				continue
			}
			childCol := findColumnAfterModify(childMeta, tbInfo, fk.Cols[i], originalCol, newCol)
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
	return cancelJobOnForeignKeyError(job, err)
}

func isAcceptableForeignKeyColumnChange(newCol, originalCol, relatedCol *model.ColumnInfo) bool {
	switch newCol.GetType() {
	case mysql.TypeTiny, mysql.TypeShort, mysql.TypeInt24, mysql.TypeLong, mysql.TypeLonglong:
		// Integer Flen is display width only and does not affect value range.
		return true
	}

	if newCol.GetFlen() < relatedCol.GetFlen() || newCol.GetFlen() < originalCol.GetFlen() {
		return false
	}
	if newCol.GetType() == mysql.TypeNewDecimal {
		if newCol.GetFlen() != originalCol.GetFlen() || newCol.GetDecimal() != originalCol.GetDecimal() {
			return false
		}
	}
	return true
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

func partitionDroppingIndexes(indices []*model.IndexInfo, isDropping func(*model.IndexInfo) bool) (dropping, remain []*model.IndexInfo) {
	remain = make([]*model.IndexInfo, 0, len(indices))
	for _, idx := range indices {
		if isDropping(idx) {
			dropping = append(dropping, idx)
		} else {
			remain = append(remain, idx)
		}
	}
	return dropping, remain
}

func checkIndexNeededInForeignKey(is infoschema.InfoSchema, dbName string, tbInfo *model.TableInfo, idxInfo *model.IndexInfo) error {
	uses := foreignKeyColumnUses(is, dbName, tbInfo)
	if len(uses) == 0 {
		return nil
	}
	_, remainIdxs := partitionDroppingIndexes(tbInfo.Indices, func(idx *model.IndexInfo) bool {
		return idx.ID == idxInfo.ID
	})
	for _, use := range uses {
		if !use.enforced || !model.IsIndexPrefixCoveredForForeignKey(tbInfo, idxInfo, use.columns...) {
			continue
		}
		if !hasForeignKeySupportingIndex(tbInfo, remainIdxs, use.columns, true, false) {
			return dbterror.ErrDropIndexNeededInForeignKey.GenWithStackByArgs(idxInfo.Name)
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
	err := checkIndexNeededInForeignKey(infoCache.GetLatest(), dbName, tbInfo, idxInfo)
	return cancelJobOnForeignKeyError(job, err)
}

func checkOperateDropIndexUseByForeignKey(info *model.MultiSchemaInfo, t table.Table) error {
	tbInfo := t.Meta()
	droppingIndexes, remainIndexes := partitionDroppingIndexes(tbInfo.Indices, func(idx *model.IndexInfo) bool {
		return slices.ContainsFunc(info.DropIndexes, func(name ast.CIStr) bool {
			return name.L == idx.Name.L
		})
	})
	for _, fk := range info.AddForeignKeys {
		if droppingIdx := model.FindIndexByColumnsForForeignKey(tbInfo, droppingIndexes, fk.Cols...); droppingIdx != nil &&
			!hasForeignKeySupportingIndex(tbInfo, remainIndexes, fk.Cols, true, false) {
			return dbterror.ErrDropIndexNeededInForeignKey.GenWithStackByArgs(droppingIdx.Name)
		}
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
	err := checkDropColumnWithForeignKeyConstraint(infoCache.GetLatest(), job.SchemaName, tbInfo, colName)
	return errors.Trace(cancelJobOnForeignKeyError(job, err))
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
	if hasIncomingForeignKeys(is, schema, tbInfo.Name) {
		return infoschema.ErrForeignKeyOnPartitioned
	}
	return nil
}

func checkExchangePartitionForeignKeys(is infoschemactx.MetaOnlyInfoSchema, ntSchema string, nt *model.TableInfo) error {
	if len(nt.ForeignKeys) > 0 {
		return errors.Trace(dbterror.ErrPartitionExchangeForeignKey.GenWithStackByArgs(nt.Name))
	}
	if vardef.EnableForeignKey.Load() && hasIncomingForeignKeys(is, ntSchema, nt.Name) {
		return errors.Trace(dbterror.ErrPartitionExchangeForeignKey.GenWithStackByArgs(nt.Name))
	}
	return nil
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
