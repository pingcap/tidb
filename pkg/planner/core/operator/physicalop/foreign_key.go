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

package physicalop

import (
	"context"
	"fmt"
	"sync"
	"unsafe"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core/access"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/property"
	"github.com/pingcap/tidb/pkg/privilege"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/table/temptable"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
	"github.com/pingcap/tidb/pkg/util/dbutil"
	"github.com/pingcap/tidb/pkg/util/plancodec"
)

// FKCheck indicates the foreign key constraint checker.
type FKCheck struct {
	BasePhysicalPlan
	FK         *model.FKInfo
	ReferredFK *model.ReferredFKInfo
	Tbl        table.Table
	Idx        table.Index
	Cols       []ast.CIStr

	IdxIsPrimaryKey bool
	IdxIsExclusive  bool

	CheckExist bool
	FailedErr  error
}

// Init initializes FKCheck.
func (f FKCheck) Init(ctx base.PlanContext) *FKCheck {
	f.BasePhysicalPlan = NewBasePhysicalPlan(ctx, plancodec.TypeForeignKeyCheck, &f, 0)
	f.SetStats(&property.StatsInfo{})
	return &f
}

// FKCascade indicates the foreign key constraint cascade behaviour.
type FKCascade struct {
	BasePhysicalPlan
	Tp         FKCascadeType
	ReferredFK *model.ReferredFKInfo
	ChildTable table.Table
	FK         *model.FKInfo
	FKCols     []*model.ColumnInfo
	FKIdx      *model.IndexInfo
	// CascadePlans contains the child cascade plan.
	// CascadePlans will be filled during execution, so only `explain analyze` statement result contains the cascade plan,
	// `explain` statement result doesn't contain the cascade plan.
	CascadePlans []base.Plan
}

// Init initializes FKCascade
func (f FKCascade) Init(ctx base.PlanContext) *FKCascade {
	f.BasePhysicalPlan = NewBasePhysicalPlan(ctx, plancodec.TypeForeignKeyCascade, &f, 0)
	f.SetStats(&property.StatsInfo{})
	return &f
}

// FKCascadeType indicates in which (delete/update) statements.
type FKCascadeType int8

const (
	// FKCascadeOnDelete indicates in delete statement.
	FKCascadeOnDelete FKCascadeType = 1
	// FKCascadeOnUpdate indicates in update statement.
	FKCascadeOnUpdate FKCascadeType = 2

	emptyFkCheckSize   = int64(unsafe.Sizeof(FKCheck{}))
	emptyFkCascadeSize = int64(unsafe.Sizeof(FKCascade{}))
)

// AccessObject implements DataAccesser interface.
func (f *FKCheck) AccessObject() base.AccessObject {
	if f.Idx == nil {
		return access.OtherAccessObject(fmt.Sprintf("table:%s", f.Tbl.Meta().Name))
	}
	return access.OtherAccessObject(fmt.Sprintf("table:%s, index:%s", f.Tbl.Meta().Name, f.Idx.Meta().Name))
}

// OperatorInfo implements DataAccesser interface.
func (f *FKCheck) OperatorInfo(bool) string {
	if f.FK != nil {
		return fmt.Sprintf("foreign_key:%s, check_exist", f.FK.Name)
	}
	if f.ReferredFK != nil {
		return fmt.Sprintf("foreign_key:%s, check_not_exist", f.ReferredFK.ChildFKName)
	}
	return ""
}

// ExplainInfo implement Plan interface.
func (f *FKCheck) ExplainInfo() string {
	return f.AccessObject().String() + ", " + f.OperatorInfo(false)
}

// MemoryUsage return the memory usage of FKCheck
func (f *FKCheck) MemoryUsage() (sum int64) {
	if f == nil {
		return
	}

	sum = emptyFkCheckSize
	for _, cis := range f.Cols {
		sum += cis.MemoryUsage()
	}
	return
}

// AccessObject implements DataAccesser interface.
func (f *FKCascade) AccessObject() base.AccessObject {
	if f.FKIdx == nil {
		return access.OtherAccessObject(fmt.Sprintf("table:%s", f.ChildTable.Meta().Name))
	}
	return access.OtherAccessObject(fmt.Sprintf("table:%s, index:%s", f.ChildTable.Meta().Name, f.FKIdx.Name))
}

// OperatorInfo implements dataAccesser interface.
func (f *FKCascade) OperatorInfo(bool) string {
	switch f.Tp {
	case FKCascadeOnDelete:
		return fmt.Sprintf("foreign_key:%s, on_delete:%s", f.FK.Name, ast.ReferOptionType(f.FK.OnDelete).String())
	case FKCascadeOnUpdate:
		return fmt.Sprintf("foreign_key:%s, on_update:%s", f.FK.Name, ast.ReferOptionType(f.FK.OnUpdate).String())
	}
	return ""
}

// ExplainInfo implement Plan interface.
func (f *FKCascade) ExplainInfo() string {
	return f.AccessObject().String() + ", " + f.OperatorInfo(false)
}

// MemoryUsage return the memory usage of FKCascade
func (f *FKCascade) MemoryUsage() (sum int64) {
	if f == nil {
		return
	}
	sum = emptyFkCascadeSize
	return
}

// ignoreFKOnTable returns true if modifying the table never triggers a foreign key.
// Foreign keys are defined between normal tables and refer to each other by name. A local
// temporary table with the same name as one of them is a different table.
func ignoreFKOnTable(tblInfo *model.TableInfo) bool {
	return tblInfo.TempTableType == model.TempTableLocal
}

// fkTableByName finds the parent or child table of a foreign key. The local temporary tables
// are ignored because they are never a part of a foreign key.
func fkTableByName(is infoschema.InfoSchema, schema, tbl ast.CIStr) (table.Table, error) {
	return temptable.DetachLocalTemporaryTableInfoSchema(is).TableByName(context.Background(), schema, tbl)
}

// fkParentTable finds the parent table of a foreign key defined on the table with ID childID.
//
// The definition of the child table is refreshed when the statement locks it. If the parent table was renamed after
// the transaction started, the foreign key refers to its new name, which is unknown to the schema of the transaction
// or belongs to another table there. So find the parent table in the latest schema, and then use its ID, which isn't
// changed by the rename, to find it in the schema of the transaction.
func fkParentTable(ctx base.PlanContext, is infoschema.InfoSchema, childID int64, fk *model.FKInfo) (table.Table, error) {
	parent, err := fkTableByName(is, fk.RefSchema, fk.RefTable)
	if err != nil && !isTableNotExistsErr(err) {
		return nil, err
	}
	latestIS := ctx.GetLatestISWithoutSessExt()
	if latestIS == nil || latestIS.SchemaMetaVersion() == is.SchemaMetaVersion() {
		return parent, err
	}
	refSchema, refTable := fk.RefSchema, fk.RefTable
	if latestChild, ok := latestIS.TableInfoByID(childID); ok && latestChild != nil {
		// The parent table may be renamed again after the child table is locked.
		if latestFK := model.FindFKInfoByName(latestChild.ForeignKeys, fk.Name.L); latestFK != nil {
			refSchema, refTable = latestFK.RefSchema, latestFK.RefTable
		}
	}
	latestParent, latestErr := latestIS.TableInfoByName(refSchema, refTable)
	if latestErr != nil {
		if isTableNotExistsErr(latestErr) {
			return parent, err
		}
		return nil, latestErr
	}
	if tbl, ok := is.TableByID(context.Background(), latestParent.ID); ok {
		return tbl, nil
	}
	if parent != nil {
		if _, ok := latestIS.TableInfoByID(parent.Meta().ID); !ok {
			// The parent table was replaced by a table with the same name, for example, by TRUNCATE TABLE.
			return parent, nil
		}
	}
	return nil, plannererrors.ErrSchemaChanged.GenWithStack("foreign key table %s.%s was created after the transaction started", refSchema.L, refTable.L)
}

func isTableNotExistsErr(err error) bool {
	return infoschema.ErrTableNotExists.Equal(err) || infoschema.ErrDatabaseNotExists.Equal(err)
}

// BuildOnInsertFKTriggers builds the foreign key triggers for insert statement.
func (p *Insert) BuildOnInsertFKTriggers(ctx base.PlanContext, is infoschema.InfoSchema, dbName string) error {
	if !ctx.GetSessionVars().ForeignKeyChecks {
		return nil
	}
	tblInfo := p.Table.Meta()
	if ignoreFKOnTable(tblInfo) {
		return nil
	}
	fkChecks := make([]*FKCheck, 0, len(tblInfo.ForeignKeys))
	fkCascades := make([]*FKCascade, 0, len(tblInfo.ForeignKeys))
	updateCols := p.buildOnDuplicateUpdateColumns()
	if len(updateCols) > 0 {
		referredFKChecks, referredFKCascades, err := buildOnUpdateReferredFKTriggers(ctx, is, dbName, tblInfo, updateCols)
		if err != nil {
			return err
		}
		if len(referredFKChecks) > 0 {
			fkChecks = append(fkChecks, referredFKChecks...)
		}
		if len(referredFKCascades) > 0 {
			fkCascades = append(fkCascades, referredFKCascades...)
		}
	} else if p.IsReplace {
		referredFKChecks, referredFKCascades, err := p.buildOnReplaceReferredFKTriggers(ctx, is, dbName, tblInfo)
		if err != nil {
			return err
		}
		if len(referredFKChecks) > 0 {
			fkChecks = append(fkChecks, referredFKChecks...)
		}
		if len(referredFKCascades) > 0 {
			fkCascades = append(fkCascades, referredFKCascades...)
		}
	}
	for _, fk := range tblInfo.ForeignKeys {
		if fk.Version < 1 {
			continue
		}
		failedErr := plannererrors.ErrNoReferencedRow2.FastGenByArgs(fk.String(dbName, tblInfo.Name.L))
		fkCheck, err := buildFKCheckOnModifyChildTable(ctx, is, tblInfo.ID, fk, failedErr)
		if err != nil {
			return err
		}
		if fkCheck != nil {
			fkChecks = append(fkChecks, fkCheck)
		}
	}
	if len(fkChecks) > 0 || len(fkCascades) > 0 {
		p.FKChecks = fkChecks
		p.FKCascades = fkCascades
	}
	return nil
}

func (p *Insert) buildOnDuplicateUpdateColumns() map[string]struct{} {
	m := make(map[string]struct{})
	for _, assign := range p.OnDuplicate {
		m[assign.ColName.L] = struct{}{}
	}
	if len(m) > 0 {
		// Mark columns with ON UPDATE CURRENT_TIMESTAMP (OnUpdateNowFlag),
		// which updateRecord implicitly updates when ON DUPLICATE KEY UPDATE modifies the row.
		var onUpdateNowCols map[string]struct{}
		for _, col := range p.Table.WritableCols() {
			if mysql.HasOnUpdateNowFlag(col.GetFlag()) {
				if onUpdateNowCols == nil {
					onUpdateNowCols = make(map[string]struct{})
				}
				m[col.Name.L] = struct{}{}
				onUpdateNowCols[col.Name.L] = struct{}{}
			}
		}
		// Mark STORED generated columns transitively affected by those ON UPDATE CURRENT_TIMESTAMP updates.
		// Propagate through intermediate generated columns via onUpdateNowCols, since WritableCols() is in
		// column order and a generated column can only reference earlier generated columns.
		if len(onUpdateNowCols) > 0 {
			for _, col := range p.Table.WritableCols() {
				if !col.IsGenerated() {
					continue
				}
				for depCol := range col.Dependences {
					if _, ok := onUpdateNowCols[depCol]; ok {
						onUpdateNowCols[col.Name.L] = struct{}{}
						if col.GeneratedStored {
							m[col.Name.L] = struct{}{}
						}
						break
					}
				}
			}
		}
	}
	return m
}

func (*Insert) buildOnReplaceReferredFKTriggers(ctx base.PlanContext, is infoschema.InfoSchema, dbName string, tblInfo *model.TableInfo) ([]*FKCheck, []*FKCascade, error) {
	referredFKs := is.GetTableReferredForeignKeys(dbName, tblInfo.Name.L)
	fkChecks := make([]*FKCheck, 0, len(referredFKs))
	fkCascades := make([]*FKCascade, 0, len(referredFKs))
	for _, referredFK := range referredFKs {
		fkCheck, fkCascade, err := buildOnDeleteOrUpdateFKTrigger(ctx, is, dbName, tblInfo.Name.L, nil, referredFK, FKCascadeOnDelete)
		if err != nil {
			return nil, nil, err
		}
		if fkCheck != nil {
			fkChecks = append(fkChecks, fkCheck)
		}
		if fkCascade != nil {
			fkCascades = append(fkCascades, fkCascade)
		}
	}
	return fkChecks, fkCascades, nil
}

// BuildOnUpdateFKTriggers builds the foreign key triggers for update statement.
func (updt *Update) BuildOnUpdateFKTriggers(ctx base.PlanContext, is infoschema.InfoSchema, tblID2table map[int64]table.Table) error {
	if !ctx.GetSessionVars().ForeignKeyChecks {
		return nil
	}
	tblID2UpdateColumns := updt.buildTbl2UpdateColumns()
	fkChecks := make(map[int64][]*FKCheck)
	fkCascades := make(map[int64][]*FKCascade)
	for tid, tbl := range tblID2table {
		tblInfo := tbl.Meta()
		if ignoreFKOnTable(tblInfo) {
			continue
		}
		dbInfo, exist := infoschema.SchemaByTable(is, tblInfo)
		if !exist {
			// Normally, it should never happen. Just check here to avoid panic here.
			return infoschema.ErrDatabaseNotExists
		}
		updateCols := tblID2UpdateColumns[tid]
		if len(updateCols) == 0 {
			continue
		}
		referredFKChecks, referredFKCascades, err := buildOnUpdateReferredFKTriggers(ctx, is, dbInfo.Name.L, tblInfo, updateCols)
		if err != nil {
			return err
		}
		if len(referredFKChecks) > 0 {
			fkChecks[tid] = append(fkChecks[tid], referredFKChecks...)
		}
		if len(referredFKCascades) > 0 {
			fkCascades[tid] = append(fkCascades[tid], referredFKCascades...)
		}
		childFKChecks, err := buildOnUpdateChildFKChecks(ctx, is, dbInfo.Name.L, tblInfo, updateCols)
		if err != nil {
			return err
		}
		if len(childFKChecks) > 0 {
			fkChecks[tid] = append(fkChecks[tid], childFKChecks...)
		}
	}
	if len(fkChecks) > 0 || len(fkCascades) > 0 {
		updt.FKChecks = fkChecks
		updt.FKCascades = fkCascades
	}
	return nil
}

// BuildOnDeleteFKTriggers builds the foreign key triggers for delete statement.
func (del *Delete) BuildOnDeleteFKTriggers(ctx base.PlanContext, is infoschema.InfoSchema, tblID2table map[int64]table.Table) error {
	if !ctx.GetSessionVars().ForeignKeyChecks {
		return nil
	}
	fkChecks := make(map[int64][]*FKCheck)
	fkCascades := make(map[int64][]*FKCascade)
	for tid, tbl := range tblID2table {
		tblInfo := tbl.Meta()
		if ignoreFKOnTable(tblInfo) {
			continue
		}
		dbInfo, exist := infoschema.SchemaByTable(is, tblInfo)
		if !exist {
			return infoschema.ErrDatabaseNotExists
		}
		referredFKs := is.GetTableReferredForeignKeys(dbInfo.Name.L, tblInfo.Name.L)
		for _, referredFK := range referredFKs {
			fkCheck, fkCascade, err := buildOnDeleteOrUpdateFKTrigger(ctx, is, dbInfo.Name.L, tblInfo.Name.L, nil, referredFK, FKCascadeOnDelete)
			if err != nil {
				return err
			}
			if fkCheck != nil {
				fkChecks[tid] = append(fkChecks[tid], fkCheck)
			}
			if fkCascade != nil {
				fkCascades[tid] = append(fkCascades[tid], fkCascade)
			}
		}
	}
	if len(fkChecks) > 0 || len(fkCascades) > 0 {
		del.FKChecks = fkChecks
		del.FKCascades = fkCascades
	}
	return nil
}

func buildOnUpdateReferredFKTriggers(ctx base.PlanContext, is infoschema.InfoSchema, dbName string, tblInfo *model.TableInfo, updateCols map[string]struct{}) ([]*FKCheck, []*FKCascade, error) {
	referredFKs := is.GetTableReferredForeignKeys(dbName, tblInfo.Name.L)
	fkChecks := make([]*FKCheck, 0, len(referredFKs))
	fkCascades := make([]*FKCascade, 0, len(referredFKs))
	for _, referredFK := range referredFKs {
		fkCheck, fkCascade, err := buildOnDeleteOrUpdateFKTrigger(ctx, is, dbName, tblInfo.Name.L, updateCols, referredFK, FKCascadeOnUpdate)
		if err != nil {
			return nil, nil, err
		}
		if fkCheck != nil {
			fkChecks = append(fkChecks, fkCheck)
		}
		if fkCascade != nil {
			fkCascades = append(fkCascades, fkCascade)
		}
	}
	return fkChecks, fkCascades, nil
}

func buildOnUpdateChildFKChecks(ctx base.PlanContext, is infoschema.InfoSchema, dbName string, tblInfo *model.TableInfo, updateCols map[string]struct{}) ([]*FKCheck, error) {
	fkChecks := make([]*FKCheck, 0, len(tblInfo.ForeignKeys))
	for _, fk := range tblInfo.ForeignKeys {
		if fk.Version < 1 {
			continue
		}
		if !isMapContainAnyCols(updateCols, fk.Cols...) {
			continue
		}
		failedErr := plannererrors.ErrNoReferencedRow2.FastGenByArgs(fk.String(dbName, tblInfo.Name.L))
		fkCheck, err := buildFKCheckOnModifyChildTable(ctx, is, tblInfo.ID, fk, failedErr)
		if err != nil {
			return nil, err
		}
		if fkCheck != nil {
			fkChecks = append(fkChecks, fkCheck)
		}
	}
	return fkChecks, nil
}

// GetUpdateColumnsInfo get the update columns info.
func GetUpdateColumnsInfo(tblID2Table map[int64]table.Table, tblColPosInfos TblColPosInfoSlice, size int) []*table.Column {
	colsInfo := make([]*table.Column, size)
	for _, content := range tblColPosInfos {
		tbl := tblID2Table[content.TblID]
		for i, c := range tbl.WritableCols() {
			colsInfo[content.Start+i] = c
		}
	}
	return colsInfo
}

func (updt *Update) buildTbl2UpdateColumns() map[int64]map[string]struct{} {
	colsInfo := GetUpdateColumnsInfo(updt.TblID2Table, updt.TblColPosInfos, len(updt.SelectPlan.Schema().Columns))
	tblID2UpdateColumns := make(map[int64]map[string]struct{})
	// OrderedList[:VirtualAssignmentsOffset] holds only explicit SET assignments,
	// excluding generated-column assignments appended by buildUpdateLists so read-only
	// joined tables in multi-table UPDATE are not mistakenly treated as updated.
	explicitAssigns := updt.OrderedList
	if updt.VirtualAssignmentsOffset > 0 && updt.VirtualAssignmentsOffset <= len(updt.OrderedList) {
		explicitAssigns = updt.OrderedList[:updt.VirtualAssignmentsOffset]
	}
	for _, assign := range explicitAssigns {
		col := colsInfo[assign.Col.Index]
		for _, content := range updt.TblColPosInfos {
			if assign.Col.Index >= content.Start && assign.Col.Index < content.End {
				if _, ok := tblID2UpdateColumns[content.TblID]; !ok {
					tblID2UpdateColumns[content.TblID] = make(map[string]struct{})
				}
				tblID2UpdateColumns[content.TblID][col.Name.L] = struct{}{}
				break
			}
		}
	}
	for tid, tbl := range updt.TblID2Table {
		updateCols := tblID2UpdateColumns[tid]
		if len(updateCols) == 0 {
			continue
		}
		// Mark columns with ON UPDATE CURRENT_TIMESTAMP (OnUpdateNowFlag)
		// for tables that actually have updated columns.
		for _, col := range tbl.WritableCols() {
			if mysql.HasOnUpdateNowFlag(col.GetFlag()) {
				updateCols[col.Name.L] = struct{}{}
			}
		}
		// Mark generated columns transitively affected by the updated columns
		// (including STORED generated columns depending on explicit assignments
		// or ON UPDATE CURRENT_TIMESTAMP columns).
		for _, col := range tbl.WritableCols() {
			if !col.IsGenerated() {
				continue
			}
			for depCol := range col.Dependences {
				if _, ok := updateCols[depCol]; ok {
					updateCols[col.Name.L] = struct{}{}
					break
				}
			}
		}
	}
	return tblID2UpdateColumns
}

// TryLockMDLAndUpdateSchemaIfNecessary refreshes unnamed table metadata and
// registers MDL dependencies for foreign-key checks/cascades; wired by core.
var TryLockMDLAndUpdateSchemaIfNecessary func(
	ctx context.Context,
	sctx base.PlanContext,
	dbName ast.CIStr,
	tbl table.Table,
	is infoschema.InfoSchema,
) (table.Table, error)

func buildOnDeleteOrUpdateFKTrigger(
	ctx base.PlanContext,
	is infoschema.InfoSchema,
	parentSchema, parentTable string,
	updateCols map[string]struct{},
	referredFK *model.ReferredFKInfo,
	tp FKCascadeType,
) (*FKCheck, *FKCascade, error) {
	childTable, err := fkTableByName(is, referredFK.ChildSchema, referredFK.ChildTable)
	if err != nil {
		if isTableNotExistsErr(err) {
			return nil, nil, nil
		}
		return nil, nil, err
	}
	fk := model.FindFKInfoByName(childTable.Meta().ForeignKeys, referredFK.ChildFKName.L)
	candidateFK := fk
	if latestIS := ctx.GetLatestISWithoutSessExt(); latestIS != nil {
		if latestChild, ok := latestIS.TableInfoByID(childTable.Meta().ID); ok && latestChild != nil {
			candidateFK = model.FindFKInfoByName(latestChild.ForeignKeys, referredFK.ChildFKName.L)
		} else if latestByName, err := latestIS.TableInfoByName(referredFK.ChildSchema, referredFK.ChildTable); err == nil && latestByName != nil {
			candidateFK = model.FindFKInfoByName(latestByName.ForeignKeys, referredFK.ChildFKName.L)
		}
	}
	if !fkMatchesReferredParent(candidateFK, parentSchema, parentTable, updateCols, tp) {
		return nil, nil, nil
	}
	childTable, undoMDL, err := pinAndCheckFKTable(context.Background(), ctx, referredFK.ChildSchema, childTable, is)
	if err != nil {
		if isTableNotExistsErr(err) {
			return nil, nil, nil
		}
		return nil, nil, err
	}
	fk = model.FindFKInfoByName(childTable.Meta().ForeignKeys, referredFK.ChildFKName.L)
	if !fkMatchesReferredParent(fk, parentSchema, parentTable, updateCols, tp) {
		undoMDL.restore(ctx.GetSessionVars().GetRelatedTableForMDL())
		return nil, nil, nil
	}
	refreshedReferredFK := *referredFK
	refreshedReferredFK.Cols = fk.RefCols
	// The local temporary tables keep the database info from when they were created, so ignore it.
	childDB, childDBExists := schemaByTableOrLatest(ctx, temptable.DetachLocalTemporaryTableInfoSchema(is), childTable.Meta())
	if childDBExists {
		refreshedReferredFK.ChildSchema = childDB.Name
	}
	refreshedReferredFK.ChildTable = childTable.Meta().Name
	refreshedReferredFK.ChildFKName = fk.Name
	referredFK = &refreshedReferredFK
	var fkReferOption ast.ReferOptionType
	if fk.State != model.StatePublic {
		fkReferOption = ast.ReferOptionRestrict
	} else {
		switch tp {
		case FKCascadeOnDelete:
			fkReferOption = ast.ReferOptionType(fk.OnDelete)
		case FKCascadeOnUpdate:
			fkReferOption = ast.ReferOptionType(fk.OnUpdate)
		}
	}
	switch fkReferOption {
	case ast.ReferOptionCascade, ast.ReferOptionSetNull:
		fkCascade, err := buildFKCascade(ctx, tp, referredFK, childTable, fk)
		if err != nil {
			return nil, nil, err
		}
		if childDBExists && childDB.ReadOnly && !privilege.CanWriteReadOnlySchema(ctx, childDB.Name.L) {
			return nil, nil, errors.Trace(infoschema.ErrSchemaInReadOnlyMode.GenWithStackByArgs(childDB.Name.O))
		}
		return nil, fkCascade, nil
	default:
		fkCheck, err := buildFKCheckForReferredFK(ctx, childTable, fk, referredFK)
		return fkCheck, nil, err
	}
}

func isMapContainAnyCols(colsMap map[string]struct{}, cols ...ast.CIStr) bool {
	for _, col := range cols {
		_, exist := colsMap[col.L]
		if exist {
			return true
		}
	}
	return false
}

func buildFKCheckOnModifyChildTable(ctx base.PlanContext, is infoschema.InfoSchema, childID int64, fk *model.FKInfo, failedErr error) (*FKCheck, error) {
	referTable, err := fkParentTable(ctx, is, childID, fk)
	if err != nil {
		if isTableNotExistsErr(err) {
			return nil, nil
		}
		return nil, err
	}
	referTable, _, err = pinAndCheckFKTable(context.Background(), ctx, fk.RefSchema, referTable, is)
	if err != nil {
		if isTableNotExistsErr(err) {
			return nil, nil
		}
		return nil, err
	}
	fkCheck, err := buildFKCheck(ctx, referTable, fk.RefCols, false, failedErr)
	if err != nil {
		return nil, err
	}
	fkCheck.CheckExist = true
	fkCheck.FK = fk
	return fkCheck, nil
}

func fkMatchesReferredParent(fk *model.FKInfo, parentSchema, parentTable string, updateCols map[string]struct{}, tp FKCascadeType) bool {
	if fk == nil || fk.Version < 1 {
		return false
	}
	if fk.RefSchema.L != parentSchema || fk.RefTable.L != parentTable {
		return false
	}
	if tp == FKCascadeOnUpdate && !isMapContainAnyCols(updateCols, fk.RefCols...) {
		return false
	}
	return true
}

type mdlEntryState struct {
	id      int64
	prev    any
	existed bool
}

type mdlUndo struct {
	orig  mdlEntryState
	extra mdlEntryState
}

func (u mdlUndo) restore(mdlMap *sync.Map) {
	if u.orig.id != 0 {
		if u.orig.existed {
			mdlMap.Store(u.orig.id, u.orig.prev)
		} else {
			mdlMap.Delete(u.orig.id)
		}
	}
	if u.extra.id != 0 && u.extra.id != u.orig.id {
		if u.extra.existed {
			mdlMap.Store(u.extra.id, u.extra.prev)
		} else {
			mdlMap.Delete(u.extra.id)
		}
	}
}

type renamedLookupTable struct {
	table.Table
	meta *model.TableInfo
}

func (t renamedLookupTable) Meta() *model.TableInfo {
	return t.meta
}

func schemaByTableOrLatest(ctx base.PlanContext, is infoschema.InfoSchema, tblInfo *model.TableInfo) (*model.DBInfo, bool) {
	if dbInfo, ok := infoschema.SchemaByTable(is, tblInfo); ok && dbInfo != nil {
		return dbInfo, true
	}
	if latestIS := ctx.GetLatestISWithoutSessExt(); latestIS != nil {
		if dbInfo, ok := latestIS.SchemaByID(tblInfo.DBID); ok && dbInfo != nil {
			return dbInfo, true
		}
	}
	return nil, false
}

// resolveCurrentFKTableLookup maps an FK table from the statement's snapshot
// InfoSchema to its current schema and name in latestIS when its table ID still
// exists (for example after a concurrent RENAME TABLE), while preserving the
// snapshot TableInfo fields needed for schema-diff checks.
func resolveCurrentFKTableLookup(
	sctx base.PlanContext,
	schemaName ast.CIStr,
	tbl table.Table,
) (ast.CIStr, table.Table) {
	latestIS := sctx.GetLatestISWithoutSessExt()
	if latestIS == nil {
		return schemaName, tbl
	}
	origInfo := tbl.Meta()
	latestInfo, ok := latestIS.TableInfoByID(origInfo.ID)
	if !ok || latestInfo == nil {
		return schemaName, tbl
	}
	lookupSchema := schemaName
	if latestInfo.DBID != origInfo.DBID {
		if dbInfo, ok := latestIS.SchemaByID(latestInfo.DBID); ok && dbInfo != nil {
			lookupSchema = dbInfo.Name
		}
	}
	if latestInfo.Name.L == origInfo.Name.L && lookupSchema.L == schemaName.L {
		return schemaName, tbl
	}
	metaCopy := *origInfo
	metaCopy.Name = latestInfo.Name
	metaCopy.DBID = latestInfo.DBID
	return lookupSchema, renamedLookupTable{Table: tbl, meta: &metaCopy}
}

// pinAndCheckFKTable refreshes unnamed FK table metadata, registers its MDL
// dependency when executing a statement, and verifies TableModeNormal.
// It does not record unnamed FK tables in StmtCtx.RelatedTableIDs so prepared
// statements do not freeze FK table names in PlanCacheStmt or acquire FK MDL
// before TableMode validation.
func pinAndCheckFKTable(
	ctx context.Context,
	sctx base.PlanContext,
	schemaName ast.CIStr,
	tbl table.Table,
	is infoschema.InfoSchema,
) (table.Table, mdlUndo, error) {
	vars := sctx.GetSessionVars()
	if vars.StmtCtx.StmtType == "Prepare" {
		return tbl, mdlUndo{}, nil
	}
	origTblInfo := tbl.Meta()
	if err := checkLatestFKTableModeIsNormal(sctx, schemaName, origTblInfo); err != nil {
		return nil, mdlUndo{}, err
	}
	mdlMap := vars.GetRelatedTableForMDL()
	var undo mdlUndo
	_, isSessExt := is.(*infoschema.SessionExtendedInfoSchema)
	if isSessExt && !vars.StmtCtx.InExplainStmt && TryLockMDLAndUpdateSchemaIfNecessary != nil {
		lookupSchema, lookupTbl := resolveCurrentFKTableLookup(sctx, schemaName, tbl)
		lookupName := lookupTbl.Meta().Name
		origPrev, origExisted := mdlMap.Load(origTblInfo.ID)
		undo = mdlUndo{
			orig: mdlEntryState{
				id:      origTblInfo.ID,
				prev:    origPrev,
				existed: origExisted,
			},
		}
		var candID int64
		if latestIS := sctx.GetLatestISWithoutSessExt(); latestIS != nil {
			if latestByName, err := latestIS.TableInfoByName(lookupSchema, lookupName); err == nil && latestByName != nil && latestByName.ID != origTblInfo.ID {
				candID = latestByName.ID
				candPrev, candExisted := mdlMap.Load(candID)
				undo.extra = mdlEntryState{
					id:      candID,
					prev:    candPrev,
					existed: candExisted,
				}
			}
		}
		_, hadOrigRelated := vars.StmtCtx.RelatedTableIDs[origTblInfo.ID]
		_, hadCandRelated := vars.StmtCtx.RelatedTableIDs[candID]
		refreshedTbl, err := TryLockMDLAndUpdateSchemaIfNecessary(ctx, sctx, lookupSchema, lookupTbl, is)
		if err != nil {
			if infoschema.ErrTableNotExists.Equal(err) || infoschema.ErrDatabaseNotExists.Equal(err) {
				if latestIS := sctx.GetLatestISWithoutSessExt(); latestIS != nil {
					if latestInfo, ok := latestIS.TableInfoByID(origTblInfo.ID); ok && latestInfo != nil {
						return nil, mdlUndo{}, plannererrors.ErrSchemaChanged.GenWithStack("foreign key table %s.%s changed during planning: %s", lookupSchema.L, lookupName.L, err.Error())
					}
				}
			}
			return nil, mdlUndo{}, err
		}
		refreshedID := refreshedTbl.Meta().ID
		if vars.StmtCtx.RelatedTableIDs != nil {
			if (refreshedID == origTblInfo.ID && !hadOrigRelated) ||
				(refreshedID != origTblInfo.ID && (refreshedID != candID || !hadCandRelated)) {
				delete(vars.StmtCtx.RelatedTableIDs, refreshedID)
			}
		}
		if refreshedID != origTblInfo.ID && refreshedID != undo.extra.id {
			undo.extra = mdlEntryState{id: refreshedID, existed: false}
		}
		if r, ok := refreshedTbl.(renamedLookupTable); ok {
			refreshedTbl = r.Table
		}
		schemaName = lookupSchema
		tbl = refreshedTbl
	}
	if err := checkFKTableModeIsNormal(sctx, schemaName, tbl.Meta()); err != nil {
		undo.restore(mdlMap)
		return nil, mdlUndo{}, err
	}
	return tbl, undo, nil
}

// PinAndCheckCachedPlanFKTables pins MDL entries, refreshes unnamed FK parent
// and child tables into the session InfoSchema when needed, and verifies
// TableModeNormal before reusing a cached DML plan.
//
// On a TableMode error, any MDL entry newly added by this check is reverted so
// the failed statement does not block DDL on the protected table. When it
// returns (false, nil) to trigger a plan rebuild because an FK table's schema
// changed in Normal mode, acquired MDL entries and session InfoSchema updates
// remain in effect for the rest of the transaction.
func PinAndCheckCachedPlanFKTables(ctx context.Context, sctx base.PlanContext, is infoschema.InfoSchema, plan base.Plan) (bool, error) {
	if !sctx.GetSessionVars().ForeignKeyChecks {
		return true, nil
	}
	checkTbl := func(tbl table.Table) (bool, error) {
		if tbl == nil {
			return true, nil
		}
		curTbl, ok := is.TableByID(ctx, tbl.Meta().ID)
		if !ok {
			return false, nil
		}
		var schemaName ast.CIStr
		if dbInfo, ok := schemaByTableOrLatest(sctx, is, curTbl.Meta()); ok && dbInfo != nil {
			schemaName = dbInfo.Name
		}
		refreshed, _, err := pinAndCheckFKTable(ctx, sctx, schemaName, curTbl, is)
		if err != nil {
			if infoschema.ErrTableNotExists.Equal(err) || infoschema.ErrDatabaseNotExists.Equal(err) {
				return false, nil
			}
			return false, err
		}
		if refreshed.Meta().ID != tbl.Meta().ID || refreshed.Meta().Revision != tbl.Meta().Revision {
			return false, nil
		}
		return true, nil
	}
	checkSlice := func(checks []*FKCheck, cascades []*FKCascade) (bool, error) {
		for _, fkc := range checks {
			if fkc == nil {
				continue
			}
			ok, err := checkTbl(fkc.Tbl)
			if !ok || err != nil {
				return false, err
			}
		}
		for _, fkcas := range cascades {
			if fkcas == nil {
				continue
			}
			ok, err := checkTbl(fkcas.ChildTable)
			if !ok || err != nil {
				return false, err
			}
		}
		return true, nil
	}
	switch p := plan.(type) {
	case *Insert:
		return checkSlice(p.FKChecks, p.FKCascades)
	case *Update:
		for _, checks := range p.FKChecks {
			ok, err := checkSlice(checks, nil)
			if !ok || err != nil {
				return false, err
			}
		}
		for _, cascades := range p.FKCascades {
			ok, err := checkSlice(nil, cascades)
			if !ok || err != nil {
				return false, err
			}
		}
	case *Delete:
		for _, checks := range p.FKChecks {
			ok, err := checkSlice(checks, nil)
			if !ok || err != nil {
				return false, err
			}
		}
		for _, cascades := range p.FKCascades {
			ok, err := checkSlice(nil, cascades)
			if !ok || err != nil {
				return false, err
			}
		}
	}
	return true, nil
}

func checkFKTableModeIsNormal(ctx base.PlanContext, schemaName ast.CIStr, tblInfo *model.TableInfo) error {
	if err := dbutil.CheckTableModeIsNormal(tblInfo.Name, tblInfo.Mode); err != nil {
		return err
	}
	return checkLatestFKTableModeIsNormal(ctx, schemaName, tblInfo)
}

func checkLatestFKTableModeIsNormal(ctx base.PlanContext, schemaName ast.CIStr, tblInfo *model.TableInfo) error {
	if latestIS := ctx.GetLatestISWithoutSessExt(); latestIS != nil {
		if latestTbl, ok := latestIS.TableInfoByID(tblInfo.ID); ok && latestTbl != nil {
			return dbutil.CheckTableModeIsNormal(latestTbl.Name, latestTbl.Mode)
		}
		if latestByName, err := latestIS.TableInfoByName(schemaName, tblInfo.Name); err == nil && latestByName != nil && latestByName.ID != tblInfo.ID {
			return dbutil.CheckTableModeIsNormal(latestByName.Name, latestByName.Mode)
		}
	}
	return nil
}

func buildFKCheckForReferredFK(ctx base.PlanContext, childTable table.Table, fk *model.FKInfo, referredFK *model.ReferredFKInfo) (*FKCheck, error) {
	failedErr := plannererrors.ErrRowIsReferenced2.GenWithStackByArgs(fk.String(referredFK.ChildSchema.L, referredFK.ChildTable.L))
	fkCheck, err := buildFKCheck(ctx, childTable, fk.Cols, fk.State != model.StatePublic, failedErr)
	if err != nil {
		return nil, err
	}
	fkCheck.CheckExist = false
	fkCheck.ReferredFK = referredFK
	return fkCheck, nil
}

func buildFKCheck(ctx base.PlanContext, tbl table.Table, cols []ast.CIStr, allowWriteReorg bool, failedErr error) (*FKCheck, error) {
	tblInfo := tbl.Meta()
	if tblInfo.PKIsHandle && len(cols) == 1 {
		refColInfo := model.FindColumnInfo(tblInfo.Columns, cols[0].L)
		if refColInfo != nil && mysql.HasPriKeyFlag(refColInfo.GetFlag()) {
			return FKCheck{
				Tbl:             tbl,
				IdxIsPrimaryKey: true,
				IdxIsExclusive:  true,
				FailedErr:       failedErr,
			}.Init(ctx), nil
		}
	}

	var referTbIdxInfo *model.IndexInfo
	if allowWriteReorg {
		referTbIdxInfo = model.FindPublicOrWriteReorgIndexByColumnsForForeignKey(tblInfo, tblInfo.Indices, cols...)
	} else {
		referTbIdxInfo = model.FindPublicIndexByColumnsForForeignKey(tblInfo, tblInfo.Indices, cols...)
	}
	if referTbIdxInfo == nil {
		return nil, failedErr
	}
	var tblIdx table.Index
	for _, idx := range tbl.Indices() {
		if idx.Meta().ID == referTbIdxInfo.ID {
			tblIdx = idx
		}
	}
	if tblIdx == nil {
		return nil, failedErr
	}

	return FKCheck{
		Tbl:             tbl,
		Idx:             tblIdx,
		IdxIsExclusive:  len(cols) == len(referTbIdxInfo.Columns),
		IdxIsPrimaryKey: referTbIdxInfo.Primary && tblInfo.IsCommonHandle,
		FailedErr:       failedErr,
	}.Init(ctx), nil
}

func buildFKCascade(ctx base.PlanContext, tp FKCascadeType, referredFK *model.ReferredFKInfo, childTable table.Table, fk *model.FKInfo) (*FKCascade, error) {
	cols := make([]*model.ColumnInfo, len(fk.Cols))
	childTableColumns := childTable.Meta().Columns
	for i, c := range fk.Cols {
		col := model.FindColumnInfo(childTableColumns, c.L)
		if col == nil {
			return nil, errors.Errorf("foreign key column %s is not found in table %s", c.L, childTable.Meta().Name)
		}
		cols[i] = col
	}
	fkCascade := FKCascade{
		Tp:         tp,
		ReferredFK: referredFK,
		ChildTable: childTable,
		FK:         fk,
		FKCols:     cols,
	}.Init(ctx)
	if childTable.Meta().PKIsHandle && len(cols) == 1 {
		refColInfo := model.FindColumnInfo(childTableColumns, cols[0].Name.L)
		if refColInfo != nil && mysql.HasPriKeyFlag(refColInfo.GetFlag()) {
			return fkCascade, nil
		}
	}
	indexForFK := model.FindPublicIndexByColumnsForForeignKey(childTable.Meta(), childTable.Meta().Indices, fk.Cols...)
	if indexForFK == nil {
		return nil, errors.Errorf("Missing index for '%s' foreign key columns in the table '%s'", fk.Name, childTable.Meta().Name)
	}
	fkCascade.FKIdx = indexForFK
	return fkCascade, nil
}
