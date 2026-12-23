// Copyright 2019 PingCAP, Inc.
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

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/ddl/logutil"
	"github.com/pingcap/tidb/pkg/domain/infosync"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
	"github.com/tikv/client-go/v2/tikv"
	pdhttp "github.com/tikv/pd/client/http"
	"go.uber.org/zap"
)

func onCreateTableGroup(jobCtx *jobContext, job *model.Job) (ver int64, _ error) {
	args, err := model.GetTableGroupArgs(job)
	if err != nil {
		// Invalid arguments, cancel this job.
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}

	tgInfo := args.TableGroup
	tgInfo.State = model.StateNone
	metaMut := jobCtx.metaMut

	err = checkTableGroupNotExists(jobCtx.infoCache, metaMut, tgInfo.Name)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	if !tgInfo.Valid() {
		job.State = model.JobStateCancelled
		return ver, errors.Errorf("invalid tablegroup: %v", tgInfo)
	}

	switch tgInfo.State {
	case model.StateNone, model.StatePublic:
		// none -> public
		is := jobCtx.infoCache.GetLatest()
		physicalTables := make([][]model.PhysicalTableInfo, 0, len(tgInfo.Tables))
		for _, tn := range tgInfo.Tables {
			tbInfo, err := is.TableInfoByName(pmodel.NewCIStr(tn.DB), pmodel.NewCIStr(tn.Table))
			if err != nil {
				job.State = model.JobStateCancelled
				return ver, errors.Trace(err)
			}
			physicalTables = append(physicalTables, getPhysicalTableInfos(tn.DB, tbInfo))
		}
		agInfos, affinityGroups := buildAffinityGroups(jobCtx.store.GetCodec(), tgInfo.Name.L, physicalTables)
		state, err := infosync.CreateAffinityGroup(jobCtx.ctx, affinityGroups)
		if err != nil {
			job.State = model.JobStateCancelled
			return ver, errors.Trace(err)
		}
		tgInfo.AffinityGroups = agInfos
		tgInfo.GroupState = state
		tgInfo.State = model.StatePublic
		err = metaMut.CreateTableGroup(tgInfo)
		if err != nil {
			job.State = model.JobStateCancelled
			return ver, errors.Trace(err)
		}
		job.SchemaID = tgInfo.ID
		ver, err = updateSchemaVersion(jobCtx, job)
		if err != nil {
			return ver, errors.Trace(err)
		}
		job.FinishDBJob(model.JobStateDone, model.StatePublic, ver, nil)
		return ver, nil
	default:
		return ver, dbterror.ErrInvalidDDLState.GenWithStackByArgs("tablegroup", tgInfo.State)
	}
}

func buildAffinityGroups(regionKeyCodec tikv.Codec, groupName string, physicalTables [][]model.PhysicalTableInfo) ([]model.AffinityGroupInfo, map[string][]pdhttp.AffinityGroupKeyRange) {
	if len(physicalTables) == 0 {
		return nil, nil
	}
	count := len(physicalTables[0])
	agInfos := make([]model.AffinityGroupInfo, 0, count)
	affinityGroups := make(map[string][]pdhttp.AffinityGroupKeyRange, count)
	for i := 0; i < count; i++ {
		var name string
		if count > 1 {
			name = fmt.Sprintf("_tidb_ptg_%s_p%d", groupName, i)
		} else {
			name = "_tidb_tg_" + groupName
		}
		groupTables := make([]model.PhysicalTableInfo, 0, len(physicalTables))
		for _, physicals := range physicalTables {
			if i < len(physicals) {
				groupTables = append(groupTables, physicals[i])
			}
		}
		ranges := make([]pdhttp.AffinityGroupKeyRange, 0, len(groupTables))
		for _, tb := range groupTables {
			ranges = append(ranges, buildAffinityGroupKeyRange(regionKeyCodec, tb.PhysicalTableID))
		}
		agInfos = append(agInfos, model.AffinityGroupInfo{
			Name:   name,
			Tables: groupTables,
		})
		affinityGroups[name] = ranges
	}
	return agInfos, affinityGroups
}

func planAffinityGroupsToRemove(regionKeyCodec tikv.Codec, tgInfo *model.TableGroupInfo, tables []model.TableName) (map[string][]pdhttp.AffinityGroupKeyRange, [][]model.PhysicalTableInfo) {
	if len(tables) == 0 {
		return nil, nil
	}
	tablesToRemove := make(map[model.TableName]struct{}, len(tables))
	for _, tn := range tables {
		tablesToRemove[tn] = struct{}{}
	}

	affinityGroupsToRemove := make(map[string][]pdhttp.AffinityGroupKeyRange, len(tgInfo.AffinityGroups))
	newGroupTables := make([][]model.PhysicalTableInfo, len(tgInfo.AffinityGroups))
	for i, ag := range tgInfo.AffinityGroups {
		name := ag.Name
		ranges := make([]pdhttp.AffinityGroupKeyRange, 0, len(tables))
		newPhysicalTables := make([]model.PhysicalTableInfo, 0, len(ag.Tables))
		for _, physicalTable := range ag.Tables {
			_, exist := tablesToRemove[physicalTable.TableName]
			if exist {
				ranges = append(ranges, buildAffinityGroupKeyRange(regionKeyCodec, physicalTable.PhysicalTableID))
			} else {
				newPhysicalTables = append(newPhysicalTables, physicalTable)
			}
		}
		if len(ranges) > 0 {
			affinityGroupsToRemove[name] = ranges
		}
		newGroupTables[i] = newPhysicalTables
	}
	return affinityGroupsToRemove, newGroupTables
}

func buildAffinityGroupsToRemove(regionKeyCodec tikv.Codec, tgInfo *model.TableGroupInfo, tables []model.TableName) map[string][]pdhttp.AffinityGroupKeyRange {
	affinityGroupsToRemove, newGroupTables := planAffinityGroupsToRemove(regionKeyCodec, tgInfo, tables)
	for i, tablesInGroup := range newGroupTables {
		tgInfo.AffinityGroups[i].Tables = tablesInGroup
	}
	return affinityGroupsToRemove
}

// BuildTableGroupAffinityGroupsForTest is exported for testing.
func BuildTableGroupAffinityGroupsForTest(regionKeyCodec tikv.Codec, groupName string, physicalTables [][]model.PhysicalTableInfo) ([]model.AffinityGroupInfo, map[string][]pdhttp.AffinityGroupKeyRange) {
	return buildAffinityGroups(regionKeyCodec, groupName, physicalTables)
}

// BuildTableGroupAffinityGroupsToRemoveForTest is exported for testing.
func BuildTableGroupAffinityGroupsToRemoveForTest(regionKeyCodec tikv.Codec, tgInfo *model.TableGroupInfo, tables []model.TableName) map[string][]pdhttp.AffinityGroupKeyRange {
	return buildAffinityGroupsToRemove(regionKeyCodec, tgInfo, tables)
}

func getPhysicalTableInfos(dbName string, tbInfo *model.TableInfo) []model.PhysicalTableInfo {
	var physicalTables []model.PhysicalTableInfo
	tn := model.TableName{DB: dbName, Table: tbInfo.Name.L}
	if pi := tbInfo.GetPartitionInfo(); pi != nil {
		physicalTables = make([]model.PhysicalTableInfo, 0, len(pi.Definitions))
		for _, def := range pi.Definitions {
			physicalTables = append(physicalTables, model.PhysicalTableInfo{
				TableName:       tn,
				PartitionName:   def.Name.L,
				PhysicalTableID: def.ID,
			})
		}
	} else {
		physicalTables = []model.PhysicalTableInfo{{
			TableName:       tn,
			PhysicalTableID: tbInfo.ID,
		}}
	}
	return physicalTables
}

func checkTableGroupNotExists(infoCache *infoschema.InfoCache, t *meta.Mutator, name pmodel.CIStr) error {
	existTgInfo, err := getTableGroupByName(infoCache, t, name)
	if err != nil {
		return errors.Trace(err)
	}
	if existTgInfo != nil {
		return infoschema.ErrTableGroupExists.GenWithStackByArgs(existTgInfo.Name)
	}
	return nil
}

func getTableGroupByName(infoCache *infoschema.InfoCache, t *meta.Mutator, name pmodel.CIStr) (*model.TableGroupInfo, error) {
	currVer, err := t.GetSchemaVersion()
	if err != nil {
		return nil, err
	}

	is := infoCache.GetLatest()
	if is != nil && is.SchemaMetaVersion() == currVer {
		// Use cached.
		tg, ok := is.TableGroupByName(name)
		if ok {
			return tg, nil
		}
		return nil, nil
	}
	// Check in meta directly.
	tableGroups, err := t.ListTableGroups()
	if err != nil {
		return nil, errors.Trace(err)
	}
	for _, tg := range tableGroups {
		if tg.Name.L == name.L {
			return tg, nil
		}
	}
	return nil, nil
}

func onDropTableGroup(jobCtx *jobContext, job *model.Job) (ver int64, _ error) {
	metaMut := jobCtx.metaMut
	tgInfo, err := checkTableGroupExistAndCancelNotExistJob(metaMut, job, job.SchemaID)
	if err != nil {
		return ver, errors.Trace(err)
	}

	if err = infosync.BatchDeleteAffinityGroups(jobCtx.ctx, tgInfo.GetAffinityGroupIDs()); err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	if err = metaMut.DropTableGroup(tgInfo.ID); err != nil {
		return ver, errors.Trace(err)
	}
	ver, err = updateSchemaVersion(jobCtx, job)
	if err != nil {
		return ver, errors.Trace(err)
	}
	job.FinishDBJob(model.JobStateDone, model.StateNone, ver, nil)
	return ver, nil
}

func onAlterTableGroup(jobCtx *jobContext, job *model.Job) (ver int64, _ error) {
	args, err := model.GetAlterTableGroupArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	metaMut := jobCtx.metaMut
	tgInfo, err := checkTableGroupExistAndCancelNotExistJob(metaMut, job, job.SchemaID)
	if err != nil {
		return ver, errors.Trace(err)
	}

	err = checkAlterTableGroup(tgInfo, args.Option, args.Tables)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}

	switch args.Option {
	case ast.AlterTableGroupOptionAddTables:
		is := jobCtx.infoCache.GetLatest()
		err = handleTableGroupAddTables(jobCtx.ctx, jobCtx.store.GetCodec(), is, tgInfo, args.Tables...)
		if err != nil {
			job.State = model.JobStateCancelled
			return ver, errors.Trace(err)
		}
	case ast.AlterTableGroupOptionDropTables:
		_, err = handleTableGroupDropTables(jobCtx.ctx, jobCtx.store.GetCodec(), tgInfo, args.Tables...)
		if err != nil {
			job.State = model.JobStateCancelled
			return ver, errors.Trace(err)
		}
	}

	err = metaMut.UpdateTableGroup(tgInfo)
	if err != nil {
		return ver, errors.Trace(err)
	}
	ver, err = updateSchemaVersion(jobCtx, job)
	if err != nil {
		return ver, errors.Trace(err)
	}
	job.FinishDBJob(model.JobStateDone, model.StatePublic, ver, nil)
	job.SchemaState = model.StatePublic
	return ver, errors.Trace(err)
}

func updateTableGroupWhenDropTable(ctx context.Context, regionKeyCodec tikv.Codec, metaMut *meta.Mutator, infoCache *infoschema.InfoCache, tbInfo *model.TableInfo, schemaID int64) error {
	is := infoCache.GetLatest()
	dbInfo, ok := is.SchemaByID(schemaID)
	if !ok {
		return infoschema.ErrDatabaseNotExists.GenWithStackByArgs("")
	}
	return updateTableGroupWhenDropTableInDB(ctx, regionKeyCodec, metaMut, infoCache, dbInfo, tbInfo)
}

func updateTableGroupWhenDropTableInDB(ctx context.Context, regionKeyCodec tikv.Codec, metaMut *meta.Mutator, infoCache *infoschema.InfoCache, dbInfo *model.DBInfo, tbInfo *model.TableInfo) error {
	is := infoCache.GetLatest()
	tn := model.TableName{DB: dbInfo.Name.L, Table: tbInfo.Name.L}
	tg, ok := is.TableGroupByTableName(tn)
	if !ok {
		return nil
	}
	tgInfo, err := metaMut.GetTableGroup(tg.ID)
	if err != nil {
		return errors.Trace(err)
	}
	if tgInfo == nil {
		return nil
	}
	removed, err := handleTableGroupDropTables(ctx, regionKeyCodec, tgInfo, tn)
	if err != nil {
		return errors.Trace(err)
	}
	if err := metaMut.UpdateTableGroup(tgInfo); err != nil {
		if len(removed) > 0 {
			rollbackRemovedAffinityGroupRanges(ctx, []map[string][]pdhttp.AffinityGroupKeyRange{removed})
		}
		return errors.Trace(err)
	}
	return nil
}

func updateTableGroupsWhenDropDB(ctx context.Context, regionKeyCodec tikv.Codec, metaMut *meta.Mutator, infoCache *infoschema.InfoCache, dbInfo *model.DBInfo, tables []*model.TableInfo) error {
	is := infoCache.GetLatest()
	tgOrder := make([]int64, 0)
	tgTables := make(map[int64][]model.TableName)
	for _, tbInfo := range tables {
		if tbInfo.IsSequence() || tbInfo.IsView() {
			continue
		}
		tn := model.TableName{DB: dbInfo.Name.L, Table: tbInfo.Name.L}
		tg, ok := is.TableGroupByTableName(tn)
		if !ok {
			continue
		}
		if _, exists := tgTables[tg.ID]; !exists {
			tgOrder = append(tgOrder, tg.ID)
		}
		tgTables[tg.ID] = append(tgTables[tg.ID], tn)
	}
	if len(tgOrder) == 0 {
		return nil
	}

	removedRanges := make([]map[string][]pdhttp.AffinityGroupKeyRange, 0, len(tgOrder))
	for _, tgID := range tgOrder {
		tgInfo, err := metaMut.GetTableGroup(tgID)
		if err != nil {
			rollbackRemovedAffinityGroupRanges(ctx, removedRanges)
			return errors.Trace(err)
		}
		if tgInfo == nil {
			continue
		}
		rangesToRemove, err := handleTableGroupDropTables(ctx, regionKeyCodec, tgInfo, tgTables[tgID]...)
		if err != nil {
			rollbackRemovedAffinityGroupRanges(ctx, removedRanges)
			return errors.Trace(err)
		}
		if len(rangesToRemove) > 0 {
			removedRanges = append(removedRanges, rangesToRemove)
		}
		if err := metaMut.UpdateTableGroup(tgInfo); err != nil {
			rollbackRemovedAffinityGroupRanges(ctx, removedRanges)
			return errors.Trace(err)
		}
	}
	return nil
}

func rollbackRemovedAffinityGroupRanges(ctx context.Context, removedRanges []map[string][]pdhttp.AffinityGroupKeyRange) {
	for i := len(removedRanges) - 1; i >= 0; i-- {
		if len(removedRanges[i]) == 0 {
			continue
		}
		if _, err := infosync.AddAffinityGroupKeyRanges(ctx, removedRanges[i]); err != nil {
			logutil.DDLLogger().Warn("failed to restore removed affinity group key ranges", zap.Error(err))
		}
	}
}

func rollbackReplacedAffinityGroupRanges(ctx context.Context, removed, added map[string][]pdhttp.AffinityGroupKeyRange) {
	if len(added) > 0 {
		if _, err := infosync.RemoveAffinityGroupKeyRanges(ctx, added); err != nil {
			logutil.DDLLogger().Warn("failed to remove newly added affinity group key ranges during rollback", zap.Error(err))
		}
	}
	if len(removed) > 0 {
		if _, err := infosync.AddAffinityGroupKeyRanges(ctx, removed); err != nil {
			logutil.DDLLogger().Warn("failed to restore removed affinity group key ranges during rollback", zap.Error(err))
		}
	}
}

type tableGroupPhysicalIDUpdate struct {
	agIdx         int
	tableIdx      int
	newPhysicalID int64
}

func updateTableGroupWhenTruncateTable(ctx context.Context, regionKeyCodec tikv.Codec, metaMut *meta.Mutator, infoCache *infoschema.InfoCache, tbInfo *model.TableInfo, schemaID int64) error {
	is := infoCache.GetLatest()
	schema, ok := is.SchemaByID(schemaID)
	if !ok {
		return infoschema.ErrDatabaseNotExists.GenWithStackByArgs("")
	}
	tn := model.TableName{DB: schema.Name.L, Table: tbInfo.Name.L}
	tg, ok := is.TableGroupByTableName(tn)
	if !ok {
		return nil
	}
	tgInfo, err := metaMut.GetTableGroup(tg.ID)
	if err != nil {
		return errors.Trace(err)
	}
	if tgInfo == nil {
		return nil
	}

	newPhysicalTables := getPhysicalTableInfos(schema.Name.L, tbInfo)
	affinityGroupsToRemove := make(map[string][]pdhttp.AffinityGroupKeyRange, len(tgInfo.AffinityGroups))
	affinityGroupsToAdd := make(map[string][]pdhttp.AffinityGroupKeyRange, len(tgInfo.AffinityGroups))
	updates := make([]tableGroupPhysicalIDUpdate, 0, len(tgInfo.AffinityGroups))
	for i, ag := range tgInfo.AffinityGroups {
		for j, tableInGroup := range ag.Tables {
			if tableInGroup.TableName == tn {
				affinityGroupsToRemove[ag.Name] = []pdhttp.AffinityGroupKeyRange{
					buildAffinityGroupKeyRange(regionKeyCodec, tableInGroup.PhysicalTableID),
				}
				if i < len(newPhysicalTables) {
					newPhysicalID := newPhysicalTables[i].PhysicalTableID
					affinityGroupsToAdd[ag.Name] = []pdhttp.AffinityGroupKeyRange{
						buildAffinityGroupKeyRange(regionKeyCodec, newPhysicalID),
					}
					updates = append(updates, tableGroupPhysicalIDUpdate{
						agIdx:         i,
						tableIdx:      j,
						newPhysicalID: newPhysicalID,
					})
				}
				break
			}
		}
	}

	state, err := replaceAffinityGroupKeyRanges(ctx, affinityGroupsToRemove, affinityGroupsToAdd)
	if err != nil {
		return errors.Trace(err)
	}
	for _, u := range updates {
		tgInfo.AffinityGroups[u.agIdx].Tables[u.tableIdx].PhysicalTableID = u.newPhysicalID
	}
	if state != nil {
		tgInfo.GroupState = state
	}
	return metaMut.UpdateTableGroup(tgInfo)
}

func updateTableGroupWhenTruncatePartitions(ctx context.Context, regionKeyCodec tikv.Codec, metaMut *meta.Mutator, infoCache *infoschema.InfoCache, tbInfo *model.TableInfo, schemaID int64, oldIDs, newIDs []int64) (map[string][]pdhttp.AffinityGroupKeyRange, map[string][]pdhttp.AffinityGroupKeyRange, error) {
	is := infoCache.GetLatest()
	schema, ok := is.SchemaByID(schemaID)
	if !ok {
		return nil, nil, infoschema.ErrDatabaseNotExists.GenWithStackByArgs("")
	}
	tn := model.TableName{DB: schema.Name.L, Table: tbInfo.Name.L}
	tg, ok := is.TableGroupByTableName(tn)
	if !ok {
		return nil, nil, nil
	}
	tgInfo, err := metaMut.GetTableGroup(tg.ID)
	if err != nil {
		return nil, nil, errors.Trace(err)
	}
	if tgInfo == nil {
		return nil, nil, nil
	}

	affinityGroupsToRemove := make(map[string][]pdhttp.AffinityGroupKeyRange, len(tgInfo.AffinityGroups))
	affinityGroupsToAdd := make(map[string][]pdhttp.AffinityGroupKeyRange, len(tgInfo.AffinityGroups))
	updates := make([]tableGroupPhysicalIDUpdate, 0, len(oldIDs))
	for idx, oldID := range oldIDs {
		for i, ag := range tgInfo.AffinityGroups {
			found := false
			for j, tableInGroup := range ag.Tables {
				if tableInGroup.TableName == tn && tableInGroup.PhysicalTableID == oldID {
					found = true
					affinityGroupsToRemove[ag.Name] = []pdhttp.AffinityGroupKeyRange{
						buildAffinityGroupKeyRange(regionKeyCodec, tableInGroup.PhysicalTableID),
					}
					newPhysicalID := newIDs[idx]
					affinityGroupsToAdd[ag.Name] = []pdhttp.AffinityGroupKeyRange{
						buildAffinityGroupKeyRange(regionKeyCodec, newPhysicalID),
					}
					updates = append(updates, tableGroupPhysicalIDUpdate{
						agIdx:         i,
						tableIdx:      j,
						newPhysicalID: newPhysicalID,
					})
					break
				}
			}
			if found {
				break
			}
		}
	}

	state, err := replaceAffinityGroupKeyRanges(ctx, affinityGroupsToRemove, affinityGroupsToAdd)
	if err != nil {
		return nil, nil, errors.Trace(err)
	}
	for _, u := range updates {
		tgInfo.AffinityGroups[u.agIdx].Tables[u.tableIdx].PhysicalTableID = u.newPhysicalID
	}
	if state != nil {
		tgInfo.GroupState = state
	}
	if err := metaMut.UpdateTableGroup(tgInfo); err != nil {
		rollbackReplacedAffinityGroupRanges(ctx, affinityGroupsToRemove, affinityGroupsToAdd)
		return nil, nil, errors.Trace(err)
	}
	return affinityGroupsToRemove, affinityGroupsToAdd, nil
}

func replaceAffinityGroupKeyRanges(ctx context.Context, toRemove, toAdd map[string][]pdhttp.AffinityGroupKeyRange) (map[string]*pdhttp.AffinityGroupState, error) {
	if len(toRemove) == 0 && len(toAdd) == 0 {
		return nil, nil
	}
	var (
		state map[string]*pdhttp.AffinityGroupState
		err   error
	)
	if len(toRemove) > 0 {
		state, err = infosync.RemoveAffinityGroupKeyRanges(ctx, toRemove)
		if err != nil {
			return nil, errors.Trace(err)
		}
	}
	if len(toAdd) > 0 {
		state, err = infosync.AddAffinityGroupKeyRanges(ctx, toAdd)
		if err != nil {
			if len(toRemove) > 0 {
				if _, restoreErr := infosync.AddAffinityGroupKeyRanges(ctx, toRemove); restoreErr != nil {
					logutil.DDLLogger().Warn("failed to restore affinity group key ranges after add failure", zap.Error(restoreErr))
				}
			}
			return nil, errors.Trace(err)
		}
	}
	return state, nil
}

func handleTableGroupDropTables(ctx context.Context, regionKeyCodec tikv.Codec, tgInfo *model.TableGroupInfo, tables ...model.TableName) (map[string][]pdhttp.AffinityGroupKeyRange, error) {
	needDrop := make(map[model.TableName]struct{}, len(tables))
	for _, tn := range tables {
		needDrop[tn] = struct{}{}
	}
	newTables := make([]model.TableName, 0, max(len(tgInfo.Tables)-len(tables), 2))
	tablesNeedRemove := make([]model.TableName, 0, len(tables))
	for _, tn := range tgInfo.Tables {
		_, exist := needDrop[tn]
		if !exist {
			newTables = append(newTables, tn)
		} else {
			tablesNeedRemove = append(tablesNeedRemove, tn)
		}
	}
	if len(tablesNeedRemove) == 0 {
		return nil, nil
	}
	affinityGroups, newGroupTables := planAffinityGroupsToRemove(regionKeyCodec, tgInfo, tablesNeedRemove)
	if len(affinityGroups) > 0 {
		state, err := infosync.RemoveAffinityGroupKeyRanges(ctx, affinityGroups)
		if err != nil {
			return nil, errors.Trace(err)
		}
		tgInfo.GroupState = state
	}
	for i, tablesInGroup := range newGroupTables {
		tgInfo.AffinityGroups[i].Tables = tablesInGroup
	}
	tgInfo.Tables = newTables
	return affinityGroups, nil
}

func updateTableGroupWhenRenameTable(metaMut *meta.Mutator, oldSchemaName, oldTableName, newSchemaName, newTableName pmodel.CIStr) error {
	oldTN := model.TableName{DB: oldSchemaName.L, Table: oldTableName.L}
	newTN := model.TableName{DB: newSchemaName.L, Table: newTableName.L}
	if oldTN == newTN {
		return nil
	}
	tableGroups, err := metaMut.ListTableGroups()
	if err != nil {
		return errors.Trace(err)
	}
	for _, tgInfo := range tableGroups {
		changed := false
		for i, tn := range tgInfo.Tables {
			if tn == oldTN {
				tgInfo.Tables[i] = newTN
				changed = true
			}
		}
		for i := range tgInfo.AffinityGroups {
			for j := range tgInfo.AffinityGroups[i].Tables {
				if tgInfo.AffinityGroups[i].Tables[j].TableName == oldTN {
					tgInfo.AffinityGroups[i].Tables[j].TableName = newTN
					changed = true
				}
			}
		}
		if changed {
			if err := metaMut.UpdateTableGroup(tgInfo); err != nil {
				return errors.Trace(err)
			}
			return nil
		}
	}
	return nil
}

func checkTableNotInTableGroup(is infoschema.InfoSchema, dbName, tableName pmodel.CIStr, op string) error {
	if tg, ok := is.TableGroupByTableName(model.TableName{DB: dbName.L, Table: tableName.L}); ok {
		return infoschema.ErrTableGroupNotSupported.FastGenByArgs(
			fmt.Sprintf("%s is not supported for table in tablegroup '%s'", op, tg.Name.O),
		)
	}
	return nil
}

func checkTableNotInTableGroupInMeta(metaMut *meta.Mutator, dbName, tableName pmodel.CIStr, op string) error {
	tableGroups, err := metaMut.ListTableGroups()
	if err != nil {
		return errors.Trace(err)
	}
	target := model.TableName{DB: dbName.L, Table: tableName.L}
	for _, tg := range tableGroups {
		for _, tn := range tg.Tables {
			if tn == target {
				return infoschema.ErrTableGroupNotSupported.FastGenByArgs(
					fmt.Sprintf("%s is not supported for table in tablegroup '%s'", op, tg.Name.O),
				)
			}
		}
	}
	return nil
}

func checkRecoverTableNotConflictWithTableGroup(metaMut *meta.Mutator, dbName pmodel.CIStr, tblInfo *model.TableInfo) error {
	tableGroups, err := metaMut.ListTableGroups()
	if err != nil {
		return errors.Trace(err)
	}
	if len(tableGroups) == 0 {
		return nil
	}
	return checkRecoverTableInfoAgainstTableGroups(tableGroups, dbName, tblInfo)
}

func checkRecoverTableInfoAgainstTableGroups(tableGroups []*model.TableGroupInfo, dbName pmodel.CIStr, tblInfo *model.TableInfo) error {
	target := model.TableName{DB: dbName.L, Table: tblInfo.Name.L}
	physicalIDs := make(map[int64]struct{})
	if pi := tblInfo.GetPartitionInfo(); pi != nil {
		for _, def := range pi.Definitions {
			physicalIDs[def.ID] = struct{}{}
		}
	} else {
		physicalIDs[tblInfo.ID] = struct{}{}
	}
	for _, tg := range tableGroups {
		for _, tn := range tg.Tables {
			if tn == target {
				return infoschema.ErrTableGroupNotSupported.FastGenByArgs(
					fmt.Sprintf("RECOVER TABLE conflicts with table in tablegroup '%s'", tg.Name.O),
				)
			}
		}
		for _, ag := range tg.AffinityGroups {
			for _, pt := range ag.Tables {
				if _, exists := physicalIDs[pt.PhysicalTableID]; exists {
					return infoschema.ErrTableGroupNotSupported.FastGenByArgs(
						fmt.Sprintf("RECOVER TABLE physical table ID conflicts with tablegroup '%s'", tg.Name.O),
					)
				}
			}
		}
	}
	return nil
}

func handleTableGroupAddTables(ctx context.Context, regionKeyCodec tikv.Codec, is infoschema.InfoSchema, tgInfo *model.TableGroupInfo, tables ...model.TableName) error {
	newTables := make([]model.TableName, 0, len(tables))
	physicalTables := make([][]model.PhysicalTableInfo, 0, len(tgInfo.Tables))
	for _, tn := range tables {
		tbInfo, err := is.TableInfoByName(pmodel.NewCIStr(tn.DB), pmodel.NewCIStr(tn.Table))
		if err != nil {
			return errors.Trace(err)
		}
		physicalTables = append(physicalTables, getPhysicalTableInfos(tn.DB, tbInfo))
		newTables = append(newTables, tn)
	}
	agInfos, affinityGroups := buildAffinityGroups(regionKeyCodec, tgInfo.Name.L, physicalTables)
	state, err := infosync.AddAffinityGroupKeyRanges(ctx, affinityGroups)
	if err != nil {
		return errors.Trace(err)
	}
	for i := range tgInfo.AffinityGroups {
		if i < len(agInfos) {
			tgInfo.AffinityGroups[i].Tables = append(tgInfo.AffinityGroups[i].Tables, agInfos[i].Tables...)
		}
	}
	tgInfo.GroupState = state
	tgInfo.Tables = append(tgInfo.Tables, newTables...)
	return nil
}

func checkTableGroupExistAndCancelNotExistJob(t *meta.Mutator, job *model.Job, tableGroupID int64) (*model.TableGroupInfo, error) {
	tgInfo, err := t.GetTableGroup(tableGroupID)
	if err != nil {
		return nil, errors.Trace(err)
	}
	if tgInfo == nil {
		job.State = model.JobStateCancelled
		return nil, infoschema.ErrDatabaseDropExists.GenWithStackByArgs("")
	}
	return tgInfo, nil
}

func checkAlterTableGroup(tgInfo *model.TableGroupInfo, option ast.AlterTableGroupOptionType, tables []model.TableName) error {
	uniqueMap := make(map[model.TableName]struct{}, len(tgInfo.Tables))
	for _, tn := range tgInfo.Tables {
		uniqueMap[tn] = struct{}{}
	}
	for _, tn := range tables {
		if tn.DB == "" {
			return errors.Trace(plannererrors.ErrNoDB)
		}
		_, exist := uniqueMap[tn]
		switch option {
		case ast.AlterTableGroupOptionAddTables:
			if exist {
				return infoschema.ErrTableExists.GenWithStackByArgs(ast.Ident{Schema: pmodel.NewCIStr(tn.DB), Name: pmodel.NewCIStr(tn.Table)})
			}
		case ast.AlterTableGroupOptionDropTables:
			if !exist {
				return infoschema.ErrTableNotExists.GenWithStackByArgs(tn.DB, tn.Table)
			}
		default:
			return errors.New("invalid alter table group option")
		}
	}
	if option == ast.AlterTableGroupOptionDropTables && len(tables) == len(tgInfo.Tables) {
		return errors.New("drop all tables from tablegroup is not allowed, try drop tablegroup instead")
	}
	return nil
}
