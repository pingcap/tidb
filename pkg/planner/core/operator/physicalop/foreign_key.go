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

// BuildOnInsertFKTriggers builds the foreign key triggers for insert statement.
func (p *Insert) BuildOnInsertFKTriggers(ctx base.PlanContext, is infoschema.InfoSchema, dbName string) error {
	if !ctx.GetSessionVars().ForeignKeyChecks {
		return nil
	}
	tblInfo := p.Table.Meta()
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
		fkCheck, err := buildFKCheckOnModifyChildTable(ctx, is, fk, failedErr)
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
		fkCheck, err := buildFKCheckOnModifyChildTable(ctx, is, fk, failedErr)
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
	for _, assign := range updt.OrderedList {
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
		for _, col := range tbl.WritableCols() {
			if !col.IsGenerated() || !col.GeneratedStored {
				continue
			}
			for depCol := range col.Dependences {
				if _, ok := updateCols[depCol]; ok {
					tblID2UpdateColumns[tid][col.Name.L] = struct{}{}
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
	childTable, err := is.TableByName(context.Background(), referredFK.ChildSchema, referredFK.ChildTable)
	if err != nil {
		return nil, nil, nil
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
	origChildID := childTable.Meta().ID
	mdlMap := ctx.GetSessionVars().GetRelatedTableForMDL()
	mdlSnap := captureMDLForID(mdlMap, origChildID)
	childTable, err = PinAndCheckFKTable(context.Background(), ctx, referredFK.ChildSchema, childTable, is)
	if err != nil {
		if infoschema.ErrTableNotExists.Equal(err) || infoschema.ErrDatabaseNotExists.Equal(err) {
			return nil, nil, nil
		}
		return nil, nil, err
	}
	fk = model.FindFKInfoByName(childTable.Meta().ForeignKeys, referredFK.ChildFKName.L)
	if !fkMatchesReferredParent(fk, parentSchema, parentTable, updateCols, tp) {
		restoreMDLForIDs(mdlMap, mdlSnap, origChildID, childTable.Meta().ID)
		return nil, nil, nil
	}
	refreshedReferredFK := *referredFK
	refreshedReferredFK.Cols = fk.RefCols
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
		db, ok := infoschema.SchemaByTable(is, childTable.Meta())
		if ok && db.ReadOnly && !privilege.CanWriteReadOnlySchema(ctx, db.Name.L) {
			return nil, nil, errors.Trace(infoschema.ErrSchemaInReadOnlyMode.GenWithStackByArgs(db.Name.O))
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

func buildFKCheckOnModifyChildTable(ctx base.PlanContext, is infoschema.InfoSchema, fk *model.FKInfo, failedErr error) (*FKCheck, error) {
	referTable, err := is.TableByName(context.Background(), fk.RefSchema, fk.RefTable)
	if err != nil {
		return nil, nil
	}
	referTable, err = PinAndCheckFKTable(context.Background(), ctx, fk.RefSchema, referTable, is)
	if err != nil {
		if infoschema.ErrTableNotExists.Equal(err) || infoschema.ErrDatabaseNotExists.Equal(err) {
			return nil, nil
		}
		return nil, err
	}
	fkCheck, err := buildFKCheck(ctx, referTable, fk.RefCols, failedErr)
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

type mdlSnapshot struct {
	fastID  int64
	fastVal any
	hasFast bool
	entries map[int64]any
}

func captureMDLForID(mdlMap *sync.Map, origID int64) mdlSnapshot {
	if prev, ok := mdlMap.Load(origID); ok {
		return mdlSnapshot{fastID: origID, fastVal: prev, hasFast: true}
	}
	entries := make(map[int64]any, 4)
	mdlMap.Range(func(k, v any) bool {
		if id, ok := k.(int64); ok {
			entries[id] = v
		}
		return true
	})
	return mdlSnapshot{entries: entries}
}

func restoreMDLForIDs(mdlMap *sync.Map, snap mdlSnapshot, ids ...int64) {
	if snap.hasFast {
		for _, id := range ids {
			if id == 0 {
				continue
			}
			if id == snap.fastID {
				mdlMap.Store(id, snap.fastVal)
			} else {
				mdlMap.Delete(id)
			}
		}
		return
	}
	for _, id := range ids {
		if id == 0 {
			continue
		}
		if prev, ok := snap.entries[id]; ok {
			mdlMap.Store(id, prev)
		} else {
			mdlMap.Delete(id)
		}
	}
}

// PinAndCheckFKTable refreshes unnamed FK table metadata, registers its MDL
// dependency when executing a statement, and verifies TableModeNormal.
func PinAndCheckFKTable(
	ctx context.Context,
	sctx base.PlanContext,
	schemaName ast.CIStr,
	tbl table.Table,
	is infoschema.InfoSchema,
) (table.Table, error) {
	vars := sctx.GetSessionVars()
	if vars.StmtCtx.StmtType == "Prepare" {
		if vars.StmtCtx.RelatedTableIDs == nil {
			vars.StmtCtx.RelatedTableIDs = make(map[int64]struct{})
		}
		vars.StmtCtx.RelatedTableIDs[tbl.Meta().ID] = struct{}{}
		return tbl, nil
	}
	origTblInfo := tbl.Meta()
	if err := checkLatestFKTableModeIsNormal(sctx, schemaName, origTblInfo); err != nil {
		return nil, err
	}
	mdlMap := vars.GetRelatedTableForMDL()
	mdlSnap := captureMDLForID(mdlMap, origTblInfo.ID)
	_, isSessExt := is.(*infoschema.SessionExtendedInfoSchema)
	if isSessExt && !vars.StmtCtx.InExplainStmt && TryLockMDLAndUpdateSchemaIfNecessary != nil {
		refreshedTbl, err := TryLockMDLAndUpdateSchemaIfNecessary(ctx, sctx, schemaName, tbl, is)
		if err != nil {
			return nil, err
		}
		tbl = refreshedTbl
	}
	if err := checkFKTableModeIsNormal(sctx, schemaName, tbl.Meta()); err != nil {
		restoreMDLForIDs(mdlMap, mdlSnap, origTblInfo.ID, tbl.Meta().ID)
		return nil, err
	}
	return tbl, nil
}

// CheckCachedPlanFKTables refreshes and validates unnamed FK parent/child tables
// before reusing a cached DML plan. It returns (false, nil) when an FK table's
// schema changed in Normal mode so the caller rebuilds the plan.
func CheckCachedPlanFKTables(ctx context.Context, sctx base.PlanContext, is infoschema.InfoSchema, plan base.Plan) (bool, error) {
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
		if dbInfo, ok := infoschema.SchemaByTable(is, curTbl.Meta()); ok && dbInfo != nil {
			schemaName = dbInfo.Name
		} else if latestIS := sctx.GetLatestISWithoutSessExt(); latestIS != nil {
			if dbInfo, ok := latestIS.SchemaByID(curTbl.Meta().DBID); ok && dbInfo != nil {
				schemaName = dbInfo.Name
			}
		}
		refreshed, err := PinAndCheckFKTable(ctx, sctx, schemaName, curTbl, is)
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
			if err := dbutil.CheckTableModeIsNormal(latestTbl.Name, latestTbl.Mode); err != nil {
				return err
			}
		}
		if latestByName, err := latestIS.TableInfoByName(schemaName, tblInfo.Name); err == nil && latestByName != nil && latestByName.ID != tblInfo.ID {
			if err := dbutil.CheckTableModeIsNormal(latestByName.Name, latestByName.Mode); err != nil {
				return err
			}
		}
	}
	return nil
}

func buildFKCheckForReferredFK(ctx base.PlanContext, childTable table.Table, fk *model.FKInfo, referredFK *model.ReferredFKInfo) (*FKCheck, error) {
	failedErr := plannererrors.ErrRowIsReferenced2.GenWithStackByArgs(fk.String(referredFK.ChildSchema.L, referredFK.ChildTable.L))
	fkCheck, err := buildFKCheck(ctx, childTable, fk.Cols, failedErr)
	if err != nil {
		return nil, err
	}
	fkCheck.CheckExist = false
	fkCheck.ReferredFK = referredFK
	return fkCheck, nil
}

func buildFKCheck(ctx base.PlanContext, tbl table.Table, cols []ast.CIStr, failedErr error) (*FKCheck, error) {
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

	referTbIdxInfo := model.FindIndexByColumnsForForeignKey(tblInfo, tblInfo.Indices, cols...)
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
	indexForFK := model.FindIndexByColumnsForForeignKey(childTable.Meta(), childTable.Meta().Indices, fk.Cols...)
	if indexForFK == nil {
		return nil, errors.Errorf("Missing index for '%s' foreign key columns in the table '%s'", fk.Name, childTable.Meta().Name)
	}
	fkCascade.FKIdx = indexForFK
	return fkCascade, nil
}
