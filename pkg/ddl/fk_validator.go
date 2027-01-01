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
	goerrors "errors"
	"fmt"
	"slices"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/infoschema"
	infoschemactx "github.com/pingcap/tidb/pkg/infoschema/context"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/metabuild"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/dbterror"
)

type fkValidator struct {
	fkGraph
	job *model.Job
}

var errOwnerFKSchemaStale = errors.Cause(kv.ErrTxnRetryable.FastGenByArgs("owner FK schema is stale"))

// A stale reverse FK index can omit a new child or point to its old database.
// Version allocation commits separately, so gaps without a schema diff are safe.
func ownerFKInfoSchema(jobCtx *jobContext) (infoschemactx.MetaOnlyInfoSchema, error) {
	is := jobCtx.infoCache.GetLatest()
	if is == nil {
		return nil, kv.ErrTxnRetryable.GenWithStackByArgs("owner FK schema unavailable")
	}
	if jobCtx.metaMut == nil {
		return is, nil
	}
	metaVer, err := jobCtx.metaMut.GetSchemaVersion()
	if err != nil {
		return nil, err
	}
	for v := metaVer; v > is.SchemaMetaVersion(); v-- {
		diff, err := jobCtx.metaMut.GetSchemaDiff(v)
		if err != nil {
			return nil, err
		}
		if diff != nil {
			return nil, errors.Trace(errOwnerFKSchemaStale)
		}
	}
	return is, nil
}

func validateOwnerFK(jobCtx *jobContext, job *model.Job, op fkOp) error {
	is, err := ownerFKInfoSchema(jobCtx)
	if err != nil {
		return err
	}
	return validateFK(is, job, op)
}

func validateFK(is infoschemactx.MetaOnlyInfoSchema, job *model.Job, op fkOp) error {
	return fkValidator{
		fkGraph: fkGraph{is},
		job:     job,
	}.validate(op)
}

// fkLookupError carries a retryable metadata failure to the validation boundary.
type fkLookupError struct {
	error
}

// fkError marks a permanent owner-side FK failure so runOneJobStep can cancel
// or route the job through its action-specific rollback converter.
type fkError struct {
	err error
}

func (e fkError) Error() string { return e.err.Error() }
func (e fkError) Unwrap() error { return e.err }
func (e fkError) Cause() error  { return e.err }

func isFKError(err error) bool {
	var fkErr fkError
	return goerrors.As(err, &fkErr)
}

func handleFKError(job *model.Job, entrySchemaState model.SchemaState, err error) error {
	var fkErr fkError
	if !goerrors.As(err, &fkErr) {
		return err
	}
	if !job.IsRollingback() && !job.IsCancelled() && !job.IsCancelling() {
		// Recovery uses StateWriteOnly as a GC checkpoint with no staged schema metadata to undo.
		staged := entrySchemaState != model.StateNone && entrySchemaState != model.StatePublic &&
			job.Type != model.ActionRecoverTable && job.Type != model.ActionRecoverSchema
		if staged {
			job.SchemaState = entrySchemaState
		}
		if staged && job.IsRollbackable() {
			job.State = model.JobStateCancelling
		} else {
			job.State = model.JobStateCancelled
		}
	}
	return fkErr.err
}

type fkOp interface {
	isFKOp()
}

type fkOpRename map[fkTable]schemaIDAndTableInfo

type fkOpAdd struct {
	schema        string
	tbl           *model.TableInfo
	edge          *model.FKInfo // nil checks all outgoing and incoming edges on CREATE TABLE.
	fkCheck       bool
	checkChildIdx bool
}

type fkOpDrop struct {
	action  model.ActionType
	ctx     context.Context // Used to expand schema for DROP DATABASE.
	schema  ast.CIStr
	targets []ast.Ident
	fkCheck bool
}

type fkOpIsolate struct {
	action model.ActionType
	schema string
	tbl    *model.TableInfo
}

type fkOpRecoverSchema struct {
	oldSchema, schema string
	tables            []*model.RecoverTableInfo
}

type fkOpRecover struct {
	schema string
	info   *model.RecoverTableInfo
	snap   meta.Reader
}

// Single-table checks fail early. The owner also checks the published table transition.
type fkOpModifyCol struct {
	schema string
	tbl    *model.TableInfo
	oldCol *model.ColumnInfo
	newCol *model.ColumnInfo
}

type fkOpDropCol struct {
	schema string
	tbl    *model.TableInfo
	col    string
}

type fkOpDropIdx struct {
	schema      string
	tbl         *model.TableInfo
	idx         *model.IndexInfo
	projectCols func([]ast.CIStr)
}

type fkOpTransition struct {
	schema string
	oldTbl *model.TableInfo
	newTbl *model.TableInfo
}

func (fkOpRename) isFKOp()        {}
func (fkOpTransition) isFKOp()    {}
func (fkOpAdd) isFKOp()           {}
func (fkOpDrop) isFKOp()          {}
func (fkOpIsolate) isFKOp()       {}
func (fkOpRecoverSchema) isFKOp() {}
func (fkOpRecover) isFKOp()       {}
func (fkOpModifyCol) isFKOp()     {}
func (fkOpDropCol) isFKOp()       {}
func (fkOpDropIdx) isFKOp()       {}

func (v fkValidator) validate(op fkOp) error {
	var err error
	switch op := op.(type) {
	case fkOpRename:
		err = v.validateRename(op)
	case fkOpTransition:
		err = v.validateTableTransition(op)
	case fkOpAdd:
		err = v.validateAdd(op)
	case fkOpDrop:
		err = v.validateDrop(op)
	case fkOpIsolate:
		err = v.validateLifecycle(op.schema, op.tbl, op.action)
	case fkOpRecoverSchema:
		err = v.validateSchemaRecovery(op)
	case fkOpRecover:
		err = v.validateRecovery(op.schema, op.info, op.snap)
	case fkOpModifyCol:
		err = v.validateColumnChange(op.schema, op.tbl, op.oldCol, op.newCol)
	case fkOpDropCol:
		err = v.validateDropColumn(op.schema, op.tbl, op.col)
	case fkOpDropIdx:
		err = v.validateDropIndex(op.schema, op.tbl, op.idx, op.projectCols)
	default:
		err = errors.Errorf("unknown foreign key operation %T", op)
	}
	var lookup fkLookupError
	if goerrors.As(err, &lookup) {
		return lookup.error
	}
	if err == nil || v.job == nil {
		return err
	}
	return fkError{err: err}
}

func (v fkValidator) validateRename(renamed fkOpRename) error {
	for _, info := range renamed {
		db, ok := v.is.SchemaByID(info.schemaID)
		if !ok {
			return infoschema.ErrDatabaseNotExists.GenWithStackByArgs(info.schemaID)
		}
		dest := fkTable{db.Name.L, info.tblInfo.Name.L}
		// With enforcement disabled the incoming references stay at the old name.
		if prev, moved := renamed[dest]; moved && (vardef.EnableForeignKey.Load() || prev.tblInfo.ID == info.tblInfo.ID) {
			continue
		}
		if err := v.validateIncoming(dest.schema, info.tblInfo); err != nil {
			return err
		}
	}
	return nil
}

func (v fkValidator) validateAdd(op fkOpAdd) error {
	if op.edge == nil {
		if vardef.EnableForeignKey.Load() {
			for _, fk := range op.tbl.ForeignKeys {
				if fk.Version < model.FKVersion1 {
					continue
				}
				if err := v.validateEdge(op.schema, op.tbl, fk, op.fkCheck); err != nil {
					return err
				}
			}
		}
		return v.validateIncoming(op.schema, op.tbl)
	}
	if !vardef.EnableForeignKey.Load() {
		return nil
	}
	if err := v.validateEdge(op.schema, op.tbl, op.edge, op.fkCheck); err != nil {
		return err
	}
	if op.checkChildIdx &&
		!hasSupportingIndex(op.tbl, op.tbl.Indices, op.edge.Cols, fkIndexMatchForJob(v.job)) {
		return errors.Errorf(
			"Failed to add the foreign key constraint. Missing index for '%s' foreign key columns "+
				"in the table '%s'", op.edge.Name, op.tbl.Name,
		)
	}
	return nil
}

func (v fkValidator) validateIncoming(schema string, t *model.TableInfo) error {
	if !vardef.EnableForeignKey.Load() {
		ineligible := checkFKTableEligibility(t, true)
		if ineligible == nil {
			return nil
		}
		live, err := v.hasLiveIncomingRef(schema, t.Name.L)
		if err != nil || !live {
			return err
		}
		return ineligible
	}
	for _, ref := range v.incomingRefs(schema, t.Name.L) {
		child, fk, err := v.childConstraint(ref)
		if err != nil {
			return err
		}
		if fk == nil {
			continue
		}
		if err := checkTableForeignKey(t, child, fk); err != nil {
			return err
		}
	}
	return nil
}

func (v fkValidator) validateSchemaRecovery(op fkOpRecoverSchema) error {
	// Only endpoints restored together share the same snapshot.
	names := make(map[string]struct{}, len(op.tables))
	for _, info := range op.tables {
		names[info.TableInfo.Name.L] = struct{}{}
	}
	for _, info := range op.tables {
		tbl := info.TableInfo
		for _, fk := range tbl.ForeignKeys {
			if fk.Version < model.FKVersion1 {
				continue
			}
			if _, ok := names[fk.RefTable.L]; !ok || fk.RefSchema.L != op.oldSchema {
				return dbterror.ErrGeneralUnsupportedDDL.GenWithStackByArgs("flashback database with foreign keys outside the recovered tables")
			}
		}
		live, err := v.hasLiveIncomingRef(op.schema, tbl.Name.L)
		if err != nil {
			return err
		}
		if live {
			return dbterror.ErrGeneralUnsupportedDDL.GenWithStackByArgs("flashback database referenced by foreign keys")
		}
	}
	return nil
}

func (v fkValidator) validateRecovery(
	schema string, recoverInfo *model.RecoverTableInfo, snapshotMeta meta.Reader,
) error {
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
			if meta.ErrDBNotExists.Equal(err) {
				return err
			}
			return fkLookupError{err}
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
	live, err := v.hasLiveIncomingRef(schema, tbInfo.Name.L)
	if err != nil {
		return err
	}
	if live {
		return dbterror.ErrGeneralUnsupportedDDL.GenWithStackByArgs("recover/flashback table referenced by foreign keys")
	}
	return nil
}

func (v fkValidator) validateEdge(
	schema string, tbInfo *model.TableInfo, fk *model.FKInfo, fkCheck bool,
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
			// A self-reference must use different columns.
			return infoschema.ErrCannotAddForeign
		}
		referTblInfo = tbInfo
	} else {
		referTable, err := v.relatedTable(fk.RefSchema, fk.RefTable)
		if err != nil {
			if !isFKTableMissing(err) {
				return err
			}
			if !fkCheck {
				return nil
			}
			return infoschema.ErrForeignKeyCannotOpenParent.GenWithStackByArgs(fk.RefTable.O)
		}
		referTblInfo = referTable
	}
	return checkTableForeignKey(referTblInfo, tbInfo, fk)
}

func checkFKTableEligibility(tbl *model.TableInfo, asParent bool) error {
	if tbl.TempTableType != model.TempTableNone || tbl.IsView() || tbl.IsSequence() ||
		tbl.MaterializedView != nil || tbl.MaterializedViewLog != nil || tbl.MaterializedViewShadow != nil {
		return infoschema.ErrCannotAddForeign
	}
	if asParent && tbl.TTLInfo != nil {
		return dbterror.ErrUnsupportedTTLReferencedByFK
	}
	if tbl.GetPartitionInfo() != nil {
		return infoschema.ErrForeignKeyOnPartitioned
	}
	return nil
}

func checkTableForeignKey(referTblInfo, tblInfo *model.TableInfo, fkInfo *model.FKInfo) error {
	if err := checkFKTableEligibility(referTblInfo, true); err != nil {
		return err
	}
	if err := checkFKTableEligibility(tblInfo, false); err != nil {
		return err
	}

	for i := range fkInfo.RefCols {
		refCol := model.FindColumnInfo(referTblInfo.Columns, fkInfo.RefCols[i].L)
		if refCol == nil {
			return infoschema.ErrForeignKeyNoColumnInParent.GenWithStackByArgs(
				fkInfo.RefCols[i], fkInfo.Name, fkInfo.RefTable,
			)
		}
		if refCol.IsVirtualGenerated() {
			return infoschema.ErrForeignKeyCannotUseVirtualColumn.GenWithStackByArgs(fkInfo.Name, fkInfo.RefCols[i])
		}
		col := model.FindColumnInfo(tblInfo.Columns, fkInfo.Cols[i].L)
		if col == nil {
			return dbterror.ErrKeyColumnDoesNotExits.GenWithStackByArgs(fkInfo.Cols[i])
		}
		if !compatibleFKTypes(col, refCol) {
			return dbterror.ErrFKIncompatibleColumns.GenWithStackByArgs(col.Name, refCol.Name, fkInfo.Name)
		}
	}
	if !hasSupportingIndex(referTblInfo, referTblInfo.Indices, fkInfo.RefCols, fkIndexPublic) {
		return infoschema.ErrForeignKeyNoIndexInParent.GenWithStackByArgs(fkInfo.Name, fkInfo.RefTable)
	}
	return nil
}

func validateTableFKTransition(jobCtx *jobContext, job *model.Job, tblInfo *model.TableInfo) error {
	if tblInfo.State != model.StatePublic || job.IsRollingback() ||
		job.Type == model.ActionRefreshMeta || job.Type == model.ActionRepairTable {
		return nil
	}
	is, err := ownerFKInfoSchema(jobCtx)
	if err != nil {
		return err
	}
	oldTbl, ok := is.TableInfoByID(tblInfo.ID)
	if !ok {
		return nil
	}
	return validateFK(is, job, fkOpTransition{
		schema: job.SchemaName,
		oldTbl: oldTbl,
		newTbl: tblInfo,
	})
}

// validateTableTransition checks only newly broken invariants. Later DDL steps can
// legitimately see columns and indexes that have already left StatePublic.
func (v fkValidator) validateTableTransition(op fkOpTransition) error {
	schema, oldTbl, newTbl := op.schema, op.oldTbl, op.newTbl
	// The snapshot still indexes incoming references by the original table name.
	edges, err := v.liveTableEdges(schema, oldTbl.Name.L, newTbl.ForeignKeys)
	if err != nil {
		return err
	}
	if len(edges) == 0 {
		return nil
	}
	if oldTbl.GetPartitionInfo() == nil && newTbl.GetPartitionInfo() != nil {
		return infoschema.ErrForeignKeyOnPartitioned
	}
	if oldTbl.TTLInfo == nil && newTbl.TTLInfo != nil &&
		slices.ContainsFunc(edges, func(e fkEdge) bool {
			return e.child != nil
		}) {
		return dbterror.ErrUnsupportedTTLReferencedByFK
	}
	if !vardef.EnableForeignKey.Load() {
		return nil
	}

	match := fkIndexMatchForJob(v.job)
	var checked map[int64]bool
	for _, edge := range edges {
		oldNames, newNames := edge.cols, edge.cols
		renamed := false
		for i, name := range edge.cols {
			oldCol, newCol := transitionColumns(oldTbl, newTbl, name, edge.outgoing != nil)
			if oldCol == nil || oldCol.State != model.StatePublic {
				continue
			}
			if newCol == nil || newCol.State != model.StatePublic {
				if edge.child != nil {
					return dbterror.ErrFkColumnCannotDropChild.GenWithStackByArgs(
						name.L, edge.name, edge.child.ChildTable,
					)
				}
				return dbterror.ErrFkColumnCannotDrop.GenWithStackByArgs(name.L, edge.name)
			}
			if oldCol.Name.L != newCol.Name.L {
				if !renamed {
					oldNames, newNames = slices.Clone(edge.cols), slices.Clone(edge.cols)
					renamed = true
				}
				oldNames[i], newNames[i] = oldCol.Name, newCol.Name
			}
			if checked[oldCol.ID] || (sameFKColumnType(oldCol, newCol) &&
				mysql.HasNotNullFlag(oldCol.GetFlag()) == mysql.HasNotNullFlag(newCol.GetFlag())) {
				continue
			}
			if checked == nil {
				checked = make(map[int64]bool)
			}
			checked[oldCol.ID] = true
			if err := v.validateColumnEdges(edges, oldCol, newCol, newCol.Name, op); err != nil {
				return err
			}
		}
		if !hasSupportingIndex(newTbl, newTbl.Indices, newNames, match) {
			for _, idx := range oldTbl.Indices {
				if idx.State == model.StatePublic && model.IsIndexPrefixCoveredForForeignKey(oldTbl, idx, oldNames...) {
					return dbterror.ErrDropIndexNeededInForeignKey.GenWithStackByArgs(idx.Name)
				}
			}
		}
	}
	return nil
}

// Outgoing constraints already use the new name. Incoming references still use
// the old name. During a row reorg swap the non-public column in each snapshot
// points to its public counterpart through ChangeStateInfo.
func transitionColumns(
	oldTbl, newTbl *model.TableInfo, name ast.CIStr, outgoing bool,
) (oldCol, newCol *model.ColumnInfo) {
	if outgoing {
		newCol = model.FindColumnInfo(newTbl.Columns, name.L)
		if newCol == nil || newCol.State != model.StatePublic {
			return model.FindColumnInfo(oldTbl.Columns, name.L), newCol
		}
		return publicColumnByID(oldTbl, newCol.ID), newCol
	}
	oldCol = model.FindColumnInfo(oldTbl.Columns, name.L)
	if oldCol == nil || oldCol.State != model.StatePublic {
		return oldCol, nil
	}
	return oldCol, publicColumnByID(newTbl, oldCol.ID)
}

func publicColumnByID(tbl *model.TableInfo, id int64) *model.ColumnInfo {
	col := model.FindColumnInfoByID(tbl.Columns, id)
	if col != nil && col.State != model.StatePublic && col.ChangeStateInfo != nil {
		offset := col.ChangeStateInfo.DependencyColumnOffset
		if offset >= 0 && offset < len(tbl.Columns) {
			return tbl.Columns[offset]
		}
	}
	return col
}

func sameFKColumnType(a, b *model.ColumnInfo) bool {
	return compatibleFKTypes(a, b) && a.GetFlen() == b.GetFlen() && a.GetDecimal() == b.GetDecimal()
}

func (v fkValidator) validateColumnChange(
	dbName string, tbInfo *model.TableInfo, originalCol, newCol *model.ColumnInfo,
) error {
	if !vardef.EnableForeignKey.Load() {
		return nil
	}
	edges, err := v.liveTableEdges(dbName, tbInfo.Name.L, tbInfo.ForeignKeys)
	if err != nil {
		return err
	}
	return v.validateColumnEdges(edges, originalCol, newCol, originalCol.Name, fkOpTransition{
		schema: dbName,
		oldTbl: tbInfo,
		newTbl: tbInfo,
	})
}

// The handler sees the original outgoing names, while publication sees any renames.
func (v fkValidator) validateColumnEdges(
	edges []fkEdge, originalCol, newCol *model.ColumnInfo, outgoingName ast.CIStr,
	op fkOpTransition,
) error {
	unchanged := sameFKColumnType(newCol, originalCol)
	for _, edge := range edges {
		name := originalCol.Name
		if edge.outgoing != nil {
			name = outgoingName
		}
		for i, col := range edge.cols {
			if col.L != name.L {
				continue
			}
			if fk := edge.outgoing; fk != nil && mysql.HasNotNullFlag(newCol.GetFlag()) &&
				(fk.OnDelete == int(ast.ReferOptionSetNull) ||
					fk.OnUpdate == int(ast.ReferOptionSetNull)) {
				return infoschema.ErrForeignKeyColumnNotNull.GenWithStackByArgs(newCol.Name.O, fk.Name)
			}
			if unchanged {
				continue
			}
			other, err := v.transitionOppositeColumn(edge, i, op)
			if err != nil {
				return err
			}
			if other == nil {
				continue
			}
			if !compatibleFKTypes(newCol, other) {
				child, parent := newCol.Name, other.Name
				if edge.child != nil {
					child, parent = other.Name, originalCol.Name
				}
				return dbterror.ErrFKIncompatibleColumns.GenWithStackByArgs(child, parent, edge.name)
			}
			if !isAcceptableForeignKeyColumnChange(newCol, originalCol, other) {
				if ref := edge.child; ref != nil {
					return dbterror.ErrForeignKeyColumnCannotChangeChild.GenWithStackByArgs(
						originalCol.Name, edge.name, ref.ChildSchema.L+"."+ref.ChildTable.L,
					)
				}
				return dbterror.ErrForeignKeyColumnCannotChange.GenWithStackByArgs(
					originalCol.Name, edge.name,
				)
			}
		}
	}
	return nil
}

// Both endpoints of a self-reference may change in one charset conversion.
func (v fkValidator) transitionOppositeColumn(edge fkEdge, i int, op fkOpTransition) (*model.ColumnInfo, error) {
	schema, oldTbl, newTbl := op.schema, op.oldTbl, op.newTbl
	if fk := edge.outgoing; fk != nil && fk.RefSchema.L == schema && fk.RefTable.L == newTbl.Name.L {
		return model.FindColumnInfo(newTbl.Columns, fk.RefCols[i].L), nil
	}
	if ref := edge.child; ref != nil && ref.ChildSchema.L == schema && ref.ChildTable.L == oldTbl.Name.L {
		fk := model.FindFKInfoByName(newTbl.ForeignKeys, ref.ChildFKName.L)
		if fk == nil {
			return nil, nil
		}
		return model.FindColumnInfo(newTbl.Columns, fk.Cols[i].L), nil
	}
	return v.oppositeColumn(edge, i)
}

func compatibleFKTypes(a, b *model.ColumnInfo) bool {
	return a.GetType() == b.GetType() &&
		mysql.HasUnsignedFlag(a.GetFlag()) == mysql.HasUnsignedFlag(b.GetFlag()) &&
		a.GetCharset() == b.GetCharset() && a.GetCollate() == b.GetCollate()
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

func (v fkValidator) validateDropIndex(
	schema string,
	t *model.TableInfo,
	idx *model.IndexInfo,
	projectCols func([]ast.CIStr),
) error {
	// Rollback can remove a staged index that was never available for enforcement.
	if !vardef.EnableForeignKey.Load() || idx.State != model.StatePublic {
		return nil
	}
	remaining := slices.DeleteFunc(slices.Clone(t.Indices), func(other *model.IndexInfo) bool {
		return other.ID == idx.ID
	})
	edges, err := v.liveTableEdges(schema, t.Name.L, t.ForeignKeys)
	if err != nil {
		return err
	}
	for _, edge := range edges {
		cols := edge.cols
		if edge.child != nil && projectCols != nil {
			cols = slices.Clone(cols)
			projectCols(cols)
		}
		if model.IsIndexPrefixCoveredForForeignKey(t, idx, cols...) &&
			!hasSupportingIndex(t, remaining, cols, fkIndexPublic) {
			return dbterror.ErrDropIndexNeededInForeignKey.GenWithStackByArgs(idx.Name)
		}
	}
	return nil
}

func (v fkValidator) validateDropColumn(schema string, t *model.TableInfo, col string) error {
	if !vardef.EnableForeignKey.Load() {
		return nil
	}
	edges, err := v.liveTableEdges(schema, t.Name.L, t.ForeignKeys)
	if err != nil {
		return err
	}
	for _, edge := range edges {
		for _, c := range edge.cols {
			if c.L != col {
				continue
			}
			if edge.child != nil {
				return dbterror.ErrFkColumnCannotDropChild.GenWithStackByArgs(
					col, edge.name, edge.child.ChildTable,
				)
			}
			return dbterror.ErrFkColumnCannotDrop.GenWithStackByArgs(col, edge.name)
		}
	}
	return nil
}

func (v fkValidator) validateLifecycle(schema string, t *model.TableInfo, action model.ActionType) error {
	var violation error
	switch action {
	case model.ActionExchangeTablePartition:
		// Exchange also rejects legacy, syntax-only foreign keys.
		violation = dbterror.ErrPartitionExchangeForeignKey.GenWithStackByArgs(t.Name)
		if len(t.ForeignKeys) > 0 {
			return violation
		}
	case model.ActionAlterTablePartitioning:
		violation = infoschema.ErrForeignKeyOnPartitioned
		if slices.ContainsFunc(t.ForeignKeys, func(f *model.FKInfo) bool {
			return f.Version >= model.FKVersion1
		}) {
			return violation
		}
	case model.ActionAlterTTLInfo:
		violation = dbterror.ErrUnsupportedTTLReferencedByFK
	}
	live, err := v.hasLiveIncomingRef(schema, t.Name.L)
	if err != nil {
		return err
	}
	if live {
		return violation
	}
	return nil
}

func (v fkValidator) validateDrop(op fkOpDrop) error {
	if !op.fkCheck || !vardef.EnableForeignKey.Load() {
		return nil
	}
	if op.schema.L != "" {
		tables, err := v.is.SchemaSimpleTableInfos(op.ctx, op.schema)
		if err != nil {
			return fkLookupError{err}
		}
		op.targets = make([]ast.Ident, 0, len(tables))
		for _, t := range tables {
			op.targets = append(op.targets, ast.Ident{Schema: op.schema, Name: t.Name})
		}
	}
	name, ref, err := v.firstExternalIncoming(op.targets)
	if err != nil {
		return fkLookupError{err}
	}
	if ref == nil {
		return nil
	}
	if op.action == model.ActionTruncateTable {
		constraint := fmt.Sprintf("`%s`.`%s` CONSTRAINT `%s`",
			ref.ChildSchema, ref.ChildTable, ref.ChildFKName)
		return dbterror.ErrTruncateIllegalForeignKey.GenWithStackByArgs(constraint)
	}
	return dbterror.ErrForeignKeyCannotDropParent.GenWithStackByArgs(name, ref.ChildFKName, ref.ChildTable)
}

func checkFKDupName(tbInfo *model.TableInfo, fkName ast.CIStr) error {
	for _, fkInfo := range tbInfo.ForeignKeys {
		if fkName.L == fkInfo.Name.L {
			return dbterror.ErrFkDupName.GenWithStackByArgs(fkName.O)
		}
	}
	return nil
}

func buildFKInfo(
	fkName ast.CIStr, keys []*ast.IndexPartSpecification, refer *ast.ReferenceDef, cols []*table.Column,
) (*model.FKInfo, error) {
	if len(keys) != len(refer.IndexPartSpecifications) {
		return nil, infoschema.ErrForeignKeyNotMatch.GenWithStackByArgs(
			fkName, "Key reference and table reference don't match",
		)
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
		col := table.FindCol(cols, key.Column.Name.O)
		if col == nil {
			return nil, dbterror.ErrKeyColumnDoesNotExits.GenWithStackByArgs(key.Column.Name)
		}
		if col.IsGenerated() {
			if !col.GeneratedStored {
				return nil, infoschema.ErrForeignKeyCannotUseVirtualColumn.GenWithStackByArgs(
					fkInfo.Name.O, col.Name.O,
				)
			}

			switch refer.OnUpdate.ReferOpt {
			case ast.ReferOptionCascade, ast.ReferOptionSetNull, ast.ReferOptionSetDefault:
				//nolint: gosec
				opt := "ON UPDATE " + refer.OnUpdate.ReferOpt.String()
				err := dbterror.ErrWrongFKOptionForGeneratedColumn.GenWithStackByArgs(opt)
				return nil, err
			}
			switch refer.OnDelete.ReferOpt {
			case ast.ReferOptionSetNull, ast.ReferOptionSetDefault:
				//nolint: gosec
				opt := "ON DELETE " + refer.OnDelete.ReferOpt.String()
				err := dbterror.ErrWrongFKOptionForGeneratedColumn.GenWithStackByArgs(opt)
				return nil, err
			}
		} else if _, ok := baseCols[col.Name.L]; ok {
			switch refer.OnUpdate.ReferOpt {
			case ast.ReferOptionCascade, ast.ReferOptionSetNull, ast.ReferOptionSetDefault:
				return nil, infoschema.ErrCannotAddForeign
			}
			switch refer.OnDelete.ReferOpt {
			case ast.ReferOptionCascade, ast.ReferOptionSetNull, ast.ReferOptionSetDefault:
				return nil, infoschema.ErrCannotAddForeign
			}
		}
		if mysql.HasNotNullFlag(col.GetFlag()) &&
			(refer.OnDelete.ReferOpt == ast.ReferOptionSetNull ||
				refer.OnUpdate.ReferOpt == ast.ReferOptionSetNull) {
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

func addIndexForForeignKey(ctx *metabuild.Context, tbInfo *model.TableInfo) error {
	for _, fk := range tbInfo.ForeignKeys {
		if fk.Version < model.FKVersion1 {
			continue
		}
		if hasSupportingIndex(tbInfo, tbInfo.Indices, fk.Cols, fkIndexAny) {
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
		idxInfo, err := BuildIndexInfo(
			ctx, tbInfo, idxName, false, false, model.ColumnarIndexTypeNA, keys, nil, nil, model.StatePublic,
		)
		if err != nil {
			return errors.Trace(err)
		}
		idxInfo.ID = AllocateIndexID(tbInfo)
		tbInfo.Indices = append(tbInfo.Indices, idxInfo)
	}
	return nil
}
