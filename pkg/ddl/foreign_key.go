// Copyright 2016 PingCAP, Inc.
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
	"slices"
	"strings"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/infoschema"
	infoschemactx "github.com/pingcap/tidb/pkg/infoschema/context"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
)

func (w *worker) onCreateForeignKey(jobCtx *jobContext, job *model.Job) (ver int64, _ error) {
	schemaID := job.SchemaID
	tblInfo, err := GetTableInfoAndCancelFaultJob(jobCtx.metaMut, job, schemaID)
	if err != nil {
		return ver, errors.Trace(err)
	}

	args, err := model.GetAddForeignKeyArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	fkInfo, fkCheck := args.FkInfo, args.FkCheck

	if job.IsRollingback() {
		return dropForeignKey(jobCtx, job, tblInfo, fkInfo.Name)
	}
	switch job.SchemaState {
	case model.StateNone:
		err = checkAddForeignKeyValidInOwner(jobCtx.infoCache, job.SchemaName, tblInfo, fkInfo, fkCheck)
		if err != nil {
			job.State = model.JobStateCancelled
			return ver, err
		}
		fkInfo.State = model.StateWriteOnly
		fkInfo.ID = allocateFKIndexID(tblInfo)
		tblInfo.ForeignKeys = append(tblInfo.ForeignKeys, fkInfo)
		ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
		if err != nil {
			return ver, errors.Trace(err)
		}
		job.SchemaState = model.StateWriteOnly
		return ver, nil
	case model.StateWriteOnly:
		delayForAsyncCommit()
		err = checkForeignKeyConstrain(jobCtx.stepCtx, w, job.SchemaName, tblInfo.Name.L, fkInfo, fkCheck)
		if err != nil {
			job.State = model.JobStateRollingback
			return ver, err
		}
		failpoint.InjectCall("afterCheckForeignKeyConstrain")
		tblInfo.ForeignKeys[len(tblInfo.ForeignKeys)-1].State = model.StateWriteReorganization
		ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
		if err != nil {
			return ver, errors.Trace(err)
		}
		job.SchemaState = model.StateWriteReorganization
	case model.StateWriteReorganization:
		// Other foreign keys may have been staged since this one was added.
		fk := model.FindFKInfoByName(tblInfo.ForeignKeys, fkInfo.Name.L)
		if fk == nil {
			job.State = model.JobStateCancelled
			return ver, infoschema.ErrForeignKeyNotExists.GenWithStackByArgs(fkInfo.Name)
		}
		fk.State = model.StatePublic
		ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
		if err != nil {
			return ver, errors.Trace(err)
		}
		// Finish this job.
		job.SchemaState = model.StatePublic
		job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, tblInfo)
	default:
		return ver, dbterror.ErrInvalidDDLState.GenWithStack("foreign key", fkInfo.State)
	}
	return ver, nil
}

func getDropForeignKeyInfo(jobCtx *jobContext, job *model.Job) (*model.TableInfo, *model.DropForeignKeyArgs, error) {
	args, err := model.GetDropForeignKeyArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return nil, nil, err
	}
	tbl, err := GetTableInfoAndCancelFaultJob(jobCtx.metaMut, job, job.SchemaID)
	return tbl, args, err
}

func precheckDropForeignKey(_ *worker, jobCtx *jobContext, job *model.Job) (bool, error) {
	tbl, args, err := getDropForeignKeyInfo(jobCtx, job)
	if err != nil {
		return false, err
	}
	return false, checkForeignKeyExists(job, tbl, args.FkName)
}

func onDropForeignKey(jobCtx *jobContext, job *model.Job) (ver int64, _ error) {
	tblInfo, args, err := getDropForeignKeyInfo(jobCtx, job)
	if err != nil {
		return ver, errors.Trace(err)
	}
	return dropForeignKey(jobCtx, job, tblInfo, args.FkName)
}

func checkForeignKeyExists(job *model.Job, tblInfo *model.TableInfo, fkName ast.CIStr) error {
	fkInfo := model.FindFKInfoByName(tblInfo.ForeignKeys, fkName.L)
	if fkInfo == nil {
		job.State = model.JobStateCancelled
		return infoschema.ErrForeignKeyNotExists.GenWithStackByArgs(fkName)
	}
	return nil
}

func dropForeignKey(jobCtx *jobContext, job *model.Job, tblInfo *model.TableInfo, fkName ast.CIStr) (ver int64, err error) {
	if err := checkForeignKeyExists(job, tblInfo, fkName); err != nil {
		return ver, err
	}
	nfks := tblInfo.ForeignKeys[:0]
	for _, fk := range tblInfo.ForeignKeys {
		if fk.Name.L != fkName.L {
			nfks = append(nfks, fk)
		}
	}
	tblInfo.ForeignKeys = nfks
	ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
	if err != nil {
		return ver, errors.Trace(err)
	}
	// Finish this job.
	if job.IsRollingback() {
		job.FinishTableJob(model.JobStateRollbackDone, model.StateNone, ver, tblInfo)
	} else {
		job.FinishTableJob(model.JobStateDone, model.StateNone, ver, tblInfo)
	}
	job.SchemaState = model.StateNone
	return ver, err
}

func allocateFKIndexID(tblInfo *model.TableInfo) int64 {
	tblInfo.MaxForeignKeyID++
	return tblInfo.MaxForeignKeyID
}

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

	referredFKInfos := is.GetTableReferredForeignKeys(schema, tbInfo.Name.L)
	ctx := infoschema.WithRefillOption(context.Background(), false)
	for _, referredFK := range referredFKInfos {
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

func checkRecoverTableForeignKeys(is infoschema.InfoSchema, schema string, recoverInfo *model.RecoverTableInfo, snapshotMeta meta.Reader) error {
	tbInfo := recoverInfo.TableInfo
	for _, fk := range tbInfo.ForeignKeys {
		if fk.Version < model.FKVersion1 {
			continue
		}
		// A legacy submitter may already have renamed the table in the job.
		// Only the original metadata can distinguish a rewritten self-reference
		// from an external reference to the new name.
		if recoverInfo.OldSchemaName == "" || recoverInfo.OldTableName == "" || recoverInfo.SnapshotTS == 0 {
			return dbterror.ErrGeneralUnsupportedDDL.GenWithStackByArgs(
				"recover/flashback table without original table metadata")
		}
		if recoverInfo.OldTableName == tbInfo.Name.L {
			break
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
		break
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

func isPermanentRecoverTableForeignKeyError(err error) bool {
	return dbterror.ErrGeneralUnsupportedDDL.Equal(err) ||
		infoschema.ErrTableNotExists.Equal(err) || meta.ErrDBNotExists.Equal(err)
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
		referTable, err := is.TableByName(context.Background(), fk.RefSchema, fk.RefTable)
		if err != nil {
			if (infoschema.ErrTableNotExists.Equal(err) || infoschema.ErrDatabaseNotExists.Equal(err)) && !fkCheck {
				return nil
			}
			return infoschema.ErrForeignKeyCannotOpenParent.GenWithStackByArgs(fk.RefTable.O)
		}
		referTblInfo = referTable.Meta()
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
		var referTableInfo *model.TableInfo
		if fk.RefSchema.L == job.SchemaName && fk.RefTable.L == tbInfo.Name.L {
			referTableInfo = tbInfo
		} else {
			referTable, err := is.TableByName(jobCtx.stepCtx, fk.RefSchema, fk.RefTable)
			if err != nil {
				if !fkCheck && (infoschema.ErrTableNotExists.Equal(err) || infoschema.ErrDatabaseNotExists.Equal(err)) {
					continue
				}
				return false, err
			}
			referTableInfo = referTable.Meta()
		}

		err := checkTableForeignKey(referTableInfo, tbInfo, fk)
		if err != nil {
			return false, err
		}
	}
	referredFKInfos := is.GetTableReferredForeignKeys(job.SchemaName, tbInfo.Name.L)
	for _, referredFK := range referredFKInfos {
		childTable, err := is.TableByName(jobCtx.stepCtx, referredFK.ChildSchema, referredFK.ChildTable)
		if err != nil {
			return false, err
		}
		fk := model.FindFKInfoByName(childTable.Meta().ForeignKeys, referredFK.ChildFKName.L)
		if fk == nil {
			continue
		}
		err = checkTableForeignKey(tbInfo, childTable.Meta(), fk)
		if err != nil {
			return false, err
		}
	}
	return false, nil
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
		if col.GetType() != refCol.GetType() ||
			mysql.HasUnsignedFlag(col.GetFlag()) != mysql.HasUnsignedFlag(refCol.GetFlag()) ||
			col.GetCharset() != refCol.GetCharset() ||
			col.GetCollate() != refCol.GetCollate() {
			return dbterror.ErrFKIncompatibleColumns.GenWithStackByArgs(col.Name, refCol.Name, fkInfo.Name)
		}
		if len(fkInfo.RefCols) == 1 && mysql.HasPriKeyFlag(refCol.GetFlag()) && referTblInfo.PKIsHandle {
			return nil
		}
	}
	// check refer columns should have index.
	if model.FindIndexByColumnsForForeignKey(referTblInfo, referTblInfo.Indices, fkInfo.RefCols...) == nil {
		return infoschema.ErrForeignKeyNoIndexInParent.GenWithStackByArgs(fkInfo.Name, fkInfo.RefTable)
	}
	return nil
}

// checkModifyColumnWithForeignKeyConstraint checks that changing originalCol to newCol keeps
// every foreign key that uses the column valid, on both the referencing and the referenced side.
// Like MySQL, a charset or collation change that makes the column differ from the related column
// is rejected only when fkCheck (foreign_key_checks) is enabled. This function checks the charset
// and collation only against foreign keys of other tables that reference the column. The foreign
// keys of tbInfo itself can be dropped, and a self-referencing one can have both columns changed,
// in the same statement, so checkFKCollationsAfterAlter checks them against the definitions after
// the statement instead.
func checkModifyColumnWithForeignKeyConstraint(is infoschema.InfoSchema, dbName string, tbInfo *model.TableInfo, originalCol, newCol *model.ColumnInfo, fkCheck bool) error {
	typeChanged := newCol.GetType() != originalCol.GetType() || newCol.GetFlen() != originalCol.GetFlen() || newCol.GetDecimal() != originalCol.GetDecimal()
	collationChanged := fkCheck && (newCol.GetCharset() != originalCol.GetCharset() || newCol.GetCollate() != originalCol.GetCollate())
	if !typeChanged && !collationChanged {
		return nil
	}
	// WARN: is maybe nil.
	if is == nil {
		return nil
	}
	for _, fkInfo := range tbInfo.ForeignKeys {
		for i, col := range fkInfo.Cols {
			if col.L == originalCol.Name.L && typeChanged {
				referTable, err := is.TableByName(context.Background(), fkInfo.RefSchema, fkInfo.RefTable)
				if err != nil {
					return err
				}
				referCol := model.FindColumnInfo(referTable.Meta().Columns, fkInfo.RefCols[i].L)
				if referCol == nil {
					return infoschema.ErrColumnNotExists.GenWithStackByArgs(fkInfo.RefCols[i].L, referTable.Meta().Name.L)
				}
				if newCol.GetType() != referCol.GetType() {
					return dbterror.ErrFKIncompatibleColumns.GenWithStackByArgs(newCol.Name, fkInfo.RefCols[i], fkInfo.Name)
				}
				if !isAcceptableForeignKeyColumnChange(newCol, originalCol, referCol) {
					return dbterror.ErrForeignKeyColumnCannotChange.GenWithStackByArgs(originalCol.Name, fkInfo.Name)
				}
			}
		}
	}
	referredFKs := is.GetTableReferredForeignKeys(dbName, tbInfo.Name.L)
	for _, referredFK := range referredFKs {
		for i, col := range referredFK.Cols {
			if col.L == originalCol.Name.L {
				if !is.TableExists(referredFK.ChildSchema, referredFK.ChildTable) {
					continue
				}
				childTblInfo, err := is.TableByName(context.Background(), referredFK.ChildSchema, referredFK.ChildTable)
				if err != nil {
					return err
				}
				fk := model.FindFKInfoByName(childTblInfo.Meta().ForeignKeys, referredFK.ChildFKName.L)
				childCol := model.FindColumnInfo(childTblInfo.Meta().Columns, fk.Cols[i].L)
				if childCol == nil {
					continue
				}
				selfReferencing := referredFK.ChildSchema.L == dbName && referredFK.ChildTable.L == tbInfo.Name.L
				if collationChanged && !selfReferencing && !sameCharsetAndCollation(newCol, childCol) {
					return dbterror.ErrFKIncompatibleColumns.GenWithStackByArgs(childCol.Name, originalCol.Name, referredFK.ChildFKName)
				}
				if !typeChanged {
					continue
				}
				if newCol.GetType() != childCol.GetType() {
					return dbterror.ErrFKIncompatibleColumns.GenWithStackByArgs(childCol.Name, originalCol.Name, referredFK.ChildFKName)
				}
				if !isAcceptableForeignKeyColumnChange(newCol, originalCol, childCol) {
					return dbterror.ErrForeignKeyColumnCannotChangeChild.GenWithStackByArgs(originalCol.Name, referredFK.ChildFKName, referredFK.ChildSchema.L+"."+referredFK.ChildTable.L)
				}
			}
		}
	}

	return nil
}

func sameCharsetAndCollation(col, relatedCol *model.ColumnInfo) bool {
	return col.GetCharset() == relatedCol.GetCharset() && col.GetCollate() == relatedCol.GetCollate()
}

// collationKeepsEqualValues returns whether all values that are equal in collation from are also
// equal in collation to. It can return false for collations that it does not know to be safe.
func collationKeepsEqualValues(from, to string) bool {
	if !collate.NewCollationEnabled() || collate.CompatibleCollate(from, to) {
		return true
	}
	// Values that are equal in a binary collation are identical, except for the trailing spaces
	// that a PAD SPACE collation ignores.
	return collate.IsBinCollation(from) && (!collate.IsPadSpaceCollation(from) || collate.IsPadSpaceCollation(to))
}

func isSelfReferencingFK(dbName string, tbInfo *model.TableInfo, fkInfo *model.FKInfo) bool {
	return fkInfo.RefSchema.L == dbName && fkInfo.RefTable.L == tbInfo.Name.L
}

// checkFKCollationsAfterAlter checks the foreign keys of tbInfo against the column definitions
// after an ALTER TABLE statement. newCols maps the lower-case original name of each column the
// statement changes to its new definition. droppedFKs holds the lower-case names of the foreign
// keys the statement drops, which are not checked, and addedFKs the foreign keys it adds. For a
// self-referencing foreign key both columns can change, so both use their new definitions.
// It returns ErrFKIncompatibleColumns if the statement changes the charset or collation of one of
// the two columns and they end up different. Like MySQL, existing foreign keys are checked only
// when fkCheck is on, and added foreign keys are always checked, like ADD FOREIGN KEY.
//
// Unlike MySQL, it also rejects changing both columns of a self-referencing foreign key when fkCheck
// is on and the new collation can separate values that were equal, because a row could silently lose
// its parent. Checking the rows instead is not enough: until the new definitions are published, other
// sessions can still insert rows that match only in the old collation.
func checkFKCollationsAfterAlter(is infoschema.InfoSchema, dbName string, tbInfo *model.TableInfo, newCols map[string]*model.ColumnInfo, droppedFKs map[string]struct{}, addedFKs []*model.FKInfo, fkCheck bool) error {
	if len(newCols) == 0 {
		return nil
	}
	colAfterAlter := func(name ast.CIStr) (col *model.ColumnInfo, collationChanged, keepsEqualValues bool) {
		origCol := model.FindColumnInfo(tbInfo.Columns, name.L)
		if origCol == nil {
			return nil, false, true
		}
		if newCol, ok := newCols[name.L]; ok {
			return newCol, !sameCharsetAndCollation(newCol, origCol), collationKeepsEqualValues(origCol.GetCollate(), newCol.GetCollate())
		}
		return origCol, false, true
	}
	checkFK := func(fkInfo *model.FKInfo) error {
		selfReferencing := isSelfReferencingFK(dbName, tbInfo, fkInfo)
		var referTblInfo *model.TableInfo
		for i := 0; i < len(fkInfo.Cols) && i < len(fkInfo.RefCols); i++ {
			childCol, childChanged, childKeeps := colAfterAlter(fkInfo.Cols[i])
			if childCol == nil {
				continue
			}
			var referCol *model.ColumnInfo
			referChanged, referKeeps := false, true
			if selfReferencing {
				referCol, referChanged, referKeeps = colAfterAlter(fkInfo.RefCols[i])
			} else if childChanged {
				// WARN: is maybe nil. The referenced table may not exist if the foreign key was
				// created with foreign_key_checks off.
				if referTblInfo == nil {
					if is == nil || !is.TableExists(fkInfo.RefSchema, fkInfo.RefTable) {
						return nil
					}
					referTable, err := is.TableByName(context.Background(), fkInfo.RefSchema, fkInfo.RefTable)
					if err != nil {
						return err
					}
					referTblInfo = referTable.Meta()
				}
				referCol = model.FindColumnInfo(referTblInfo.Columns, fkInfo.RefCols[i].L)
			}
			if referCol == nil || !childChanged && !referChanged {
				continue
			}
			if !sameCharsetAndCollation(childCol, referCol) {
				return dbterror.ErrFKIncompatibleColumns.GenWithStackByArgs(fkInfo.Cols[i], fkInfo.RefCols[i], fkInfo.Name)
			}
			if fkCheck && childChanged && referChanged && !(childKeeps && referKeeps) {
				return dbterror.ErrUnsupportedModifyCollation.GenWithStack(
					"Unsupported modifying collation of column '%s' to '%s' when self-referencing foreign key '%s' is defined on it, because existing rows may no longer match. "+
						"Drop the foreign key, change the collation, and add the foreign key again in separate statements",
					fkInfo.Cols[i], childCol.GetCollate(), fkInfo.Name)
			}
		}
		return nil
	}
	if fkCheck {
		for _, fkInfo := range tbInfo.ForeignKeys {
			if _, ok := droppedFKs[fkInfo.Name.L]; ok {
				continue
			}
			if err := checkFK(fkInfo); err != nil {
				return err
			}
		}
	}
	if vardef.EnableForeignKey.Load() {
		for _, fkInfo := range addedFKs {
			if err := checkFK(fkInfo); err != nil {
				return err
			}
		}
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
	referredFKs := is.GetTableReferredForeignKeys(schema, tbl)
	for _, referredFK := range referredFKs {
		found := false
		for _, tb := range ignoreTables {
			if referredFK.ChildSchema.L == tb.Schema.L && referredFK.ChildTable.L == tb.Name.L {
				found = true
				break
			}
		}
		if found {
			continue
		}
		if is.TableExists(referredFK.ChildSchema, referredFK.ChildTable) {
			return referredFK
		}
	}
	return nil
}

func checkDropTableHasForeignKeyReferredInOwner(infoCache *infoschema.InfoCache, job *model.Job, args *model.DropTableArgs) error {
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
		msg := fmt.Sprintf("`%s`.`%s` CONSTRAINT `%s`", referredFK.ChildSchema, referredFK.ChildTable, referredFK.ChildFKName)
		return errors.Trace(dbterror.ErrTruncateIllegalForeignKey.GenWithStackByArgs(msg))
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

func checkIndexNeededInForeignKey(is infoschema.InfoSchema, dbName string, tbInfo *model.TableInfo, idxInfo *model.IndexInfo, planner *multiSchemaPlanner) error {
	referredFKs := is.GetTableReferredForeignKeys(dbName, tbInfo.Name.L)
	if len(tbInfo.ForeignKeys) == 0 && len(referredFKs) == 0 {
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
		if tbInfo.PKIsHandle && len(cols) == 1 {
			refColInfo := model.FindColumnInfo(tbInfo.Columns, cols[0].L)
			if refColInfo != nil && mysql.HasPriKeyFlag(refColInfo.GetFlag()) {
				return nil
			}
		}
		for _, index := range remainIdxs {
			if model.IsIndexPrefixCoveredForForeignKey(tbInfo, index, cols...) {
				return nil
			}
		}
		return dbterror.ErrDropIndexNeededInForeignKey.GenWithStackByArgs(idxInfo.Name)
	}
	for _, fk := range tbInfo.ForeignKeys {
		if fk.Version < model.FKVersion1 {
			continue
		}
		err := checkFn(fk.Cols)
		if err != nil {
			return err
		}
	}
	for _, referredFK := range referredFKs {
		cols := referredFK.Cols
		if planner != nil {
			cols = slices.Clone(cols)
			planner.projectForeignKeyColumns(cols)
		}
		err := checkFn(cols)
		if err != nil {
			return err
		}
	}
	return nil
}

func checkIndexNeededInForeignKeyInOwner(infoCache *infoschema.InfoCache, job *model.Job, dbName string, tbInfo *model.TableInfo, idxInfo *model.IndexInfo) error {
	if !vardef.EnableForeignKey.Load() {
		return nil
	}
	is := infoCache.GetLatest()
	err := checkIndexNeededInForeignKey(is, dbName, tbInfo, idxInfo, nil)
	if err != nil {
		job.State = model.JobStateCancelled
		return err
	}
	return nil
}

func checkDropColumnWithForeignKeyConstraint(is infoschema.InfoSchema, dbName string, tbInfo *model.TableInfo, colName string) error {
	for _, fkInfo := range tbInfo.ForeignKeys {
		for _, col := range fkInfo.Cols {
			if col.L == colName {
				return dbterror.ErrFkColumnCannotDrop.GenWithStackByArgs(colName, fkInfo.Name)
			}
		}
	}
	referredFKs := is.GetTableReferredForeignKeys(dbName, tbInfo.Name.L)
	for _, referredFK := range referredFKs {
		for _, col := range referredFK.Cols {
			if col.L == colName {
				return dbterror.ErrFkColumnCannotDropChild.GenWithStackByArgs(colName, referredFK.ChildFKName, referredFK.ChildTable)
			}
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

type foreignKeyHelper struct {
	loaded map[schemaAndTable]schemaIDAndTableInfo
}

type schemaAndTable struct {
	schema string
	table  string
}

func newForeignKeyHelper() foreignKeyHelper {
	return foreignKeyHelper{loaded: make(map[schemaAndTable]schemaIDAndTableInfo)}
}

func (h *foreignKeyHelper) addLoadedTable(schemaName, tableName string, schemaID int64, tblInfo *model.TableInfo) {
	k := schemaAndTable{schema: schemaName, table: tableName}
	h.loaded[k] = schemaIDAndTableInfo{schemaID: schemaID, tblInfo: tblInfo}
}

func (h *foreignKeyHelper) getLoadedTables() []schemaIDAndTableInfo {
	tableList := make([]schemaIDAndTableInfo, 0, len(h.loaded))
	for _, info := range h.loaded {
		tableList = append(tableList, info)
	}
	return tableList
}

func (h *foreignKeyHelper) getTableFromStorage(is infoschema.InfoSchema, t *meta.Mutator, schema, table ast.CIStr) (result schemaIDAndTableInfo, _ error) {
	k := schemaAndTable{schema: schema.L, table: table.L}
	if info, ok := h.loaded[k]; ok {
		return info, nil
	}
	db, ok := is.SchemaByName(schema)
	if !ok {
		return result, errors.Trace(infoschema.ErrDatabaseNotExists.GenWithStackByArgs(schema))
	}
	tb, err := is.TableByName(context.Background(), schema, table)
	if err != nil {
		return result, errors.Trace(err)
	}
	tbInfo, err := getTableInfo(t, tb.Meta().ID, db.ID)
	if err != nil {
		return result, errors.Trace(err)
	}
	result.schemaID, result.tblInfo = db.ID, tbInfo
	h.loaded[k] = result
	return result, nil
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
	for _, tbl := range tableNameInfos {
		if referredFK := checkTableHasForeignKeyReferred(is, schema.L, tbl.Name.L, tableNames, fkCheck); referredFK != nil {
			return errors.Trace(dbterror.ErrForeignKeyCannotDropParent.GenWithStackByArgs(tbl.Name, referredFK.ChildFKName, referredFK.ChildTable))
		}
	}
	return nil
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

func checkAddForeignKeyValidInOwner(infoCache *infoschema.InfoCache, schema string, tbInfo *model.TableInfo, fk *model.FKInfo, fkCheck bool) error {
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
	if len(fk.Cols) == 1 && tbInfo.PKIsHandle {
		pkCol := tbInfo.GetPkColInfo()
		if pkCol != nil && pkCol.Name.L == fk.Cols[0].L {
			return nil
		}
	}
	if model.FindIndexByColumnsForForeignKey(tbInfo, tbInfo.Indices, fk.Cols...) == nil {
		return errors.Errorf("Failed to add the foreign key constraint. Missing index for '%s' foreign key columns in the table '%s'", fk.Name, tbInfo.Name)
	}
	return nil
}

func checkForeignKeyConstrain(
	ctx context.Context,
	w *worker,
	schema, table string,
	fkInfo *model.FKInfo,
	fkCheck bool,
) error {
	if !fkCheck {
		return nil
	}
	sctx, err := w.sessPool.Get()
	if err != nil {
		return errors.Trace(err)
	}
	defer func() {
		w.sessPool.Put(sctx)
	}()

	var buf strings.Builder
	buf.WriteString("select 1 from %n.%n as c where ")
	paramsList := make([]any, 0, 4+len(fkInfo.Cols)*3)
	paramsList = append(paramsList, schema, table)
	for i, col := range fkInfo.Cols {
		if i == 0 {
			buf.WriteString("c.%n is not null")
			paramsList = append(paramsList, col.L)
		} else {
			buf.WriteString(" and c.%n is not null")
			paramsList = append(paramsList, col.L)
		}
	}
	// Use a correlated NOT EXISTS anti-join instead of NOT IN. If the referenced
	// key contains NULL, NOT IN can evaluate to UNKNOWN for an orphan child row,
	// so the child row would not be reported as a constraint violation.
	buf.WriteString(" and not exists (select 1 from %n.%n as r where ")
	paramsList = append(paramsList, fkInfo.RefSchema.L, fkInfo.RefTable.L)
	for i, refCol := range fkInfo.RefCols {
		if i > 0 {
			buf.WriteString(" and ")
		}
		buf.WriteString("r.%n = c.%n")
		paramsList = append(paramsList, refCol.L, fkInfo.Cols[i].L)
	}
	buf.WriteString(") limit 1")
	rows, _, err := sctx.GetRestrictedSQLExecutor().ExecRestrictedSQL(
		ctx,
		[]sqlexec.OptionFuncAlias{sqlexec.ExecOptionUseCurSession},
		buf.String(),
		paramsList...,
	)
	if err != nil {
		return errors.Trace(err)
	}
	rowCount := len(rows)
	if rowCount != 0 {
		return dbterror.ErrNoReferencedRow2.GenWithStackByArgs(fkInfo.String(schema, table))
	}
	return nil
}
