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

package model

// ActionLifecycle classifies whether an ActionType is executable by DDL workers.
type ActionLifecycle uint8

const (
	// ActionLifecycleUnknown indicates an unregistered ActionType value.
	ActionLifecycleUnknown ActionLifecycle = iota
	// ActionLifecycleActive indicates an executable DDL action.
	ActionLifecycleActive
	// ActionLifecycleDeprecated indicates a retired tombstone ActionType kept for compatibility.
	ActionLifecycleDeprecated
	// ActionLifecycleReserved indicates a reserved or unused ActionType without a worker handler.
	ActionLifecycleReserved
)

// ReorgNeed describes whether a DDL action may require data reorganization.
type ReorgNeed uint8

const (
	// ReorgNeedNone indicates the action never requires reorg.
	ReorgNeedNone ReorgNeed = iota
	// ReorgNeedAlways indicates the action may always require reorg.
	ReorgNeedAlways
	// ReorgNeedByJobFlag indicates reorg depends on Job.NeedReorg.
	ReorgNeedByJobFlag
	// ReorgNeedSubJobs indicates reorg depends on any sub-job in MultiSchemaInfo.
	ReorgNeedSubJobs
)

// RollbackablePolicy describes the static rollbackability rule evaluated by Job.IsRollbackable.
type RollbackablePolicy uint8

const (
	// RollbackableAlways indicates IsRollbackable returns true for all schema states.
	RollbackableAlways RollbackablePolicy = iota
	// RollbackableAtStateNone indicates IsRollbackable returns true only in StateNone.
	RollbackableAtStateNone
	// RollbackableAtStatePublic indicates IsRollbackable returns true only in StatePublic.
	RollbackableAtStatePublic
	// RollbackableExceptPublic indicates IsRollbackable returns false only in StatePublic.
	RollbackableExceptPublic
	// RollbackableCustom delegates IsRollbackable to ActionTrait.IsRollbackable.
	RollbackableCustom
)

// ActionTrait holds static, package-independent metadata for a DDL ActionType.
type ActionTrait struct {
	Type           ActionType
	Lifecycle      ActionLifecycle
	Reorg          ReorgNeed
	Rollbackable   RollbackablePolicy
	IsRollbackable func(*Job) bool
}

func dropIndexRollbackable(job *Job) bool {
	// We can't cancel if index current state is in StateDeleteOnly or StateDeleteReorganization or StateWriteOnly,
	// otherwise there will be an inconsistent issue between record and index.
	// In WriteOnly state, we can rollback for normal index but can't rollback for expression index (need to drop
	// hidden column). Since we can't know the type of index here, we consider all indices except primary index as
	// non-rollbackable.
	return job.SchemaState != StateDeleteOnly &&
		job.SchemaState != StateDeleteReorganization &&
		job.SchemaState != StateWriteOnly
}

var actionTraits = [256]ActionTrait{
	ActionCreateSchema: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionDropSchema: {
		Lifecycle:    ActionLifecycleActive,
		Rollbackable: RollbackableAtStatePublic,
	},
	ActionCreateTable: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionDropTable: {
		Lifecycle:    ActionLifecycleActive,
		Rollbackable: RollbackableAtStatePublic,
	},
	ActionAddColumn: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionDropColumn: {
		Lifecycle:    ActionLifecycleActive,
		Rollbackable: RollbackableAtStatePublic,
	},
	ActionAddIndex: {
		Lifecycle: ActionLifecycleActive,
		Reorg:     ReorgNeedAlways,
	},
	ActionDropIndex: {
		Lifecycle:      ActionLifecycleActive,
		Rollbackable:   RollbackableCustom,
		IsRollbackable: dropIndexRollbackable,
	},
	ActionAddForeignKey: {
		Lifecycle:    ActionLifecycleActive,
		Rollbackable: RollbackableAtStateNone,
	},
	ActionDropForeignKey: {
		Lifecycle:    ActionLifecycleActive,
		Rollbackable: RollbackableAtStatePublic,
	},
	ActionTruncateTable: {
		Lifecycle:    ActionLifecycleActive,
		Rollbackable: RollbackableAtStateNone,
	},
	ActionModifyColumn: {
		Lifecycle:    ActionLifecycleActive,
		Reorg:        ReorgNeedByJobFlag,
		Rollbackable: RollbackableExceptPublic,
	},
	ActionRebaseAutoID: {
		Lifecycle:    ActionLifecycleActive,
		Rollbackable: RollbackableAtStateNone,
	},
	ActionRenameTable: {
		Lifecycle:    ActionLifecycleActive,
		Rollbackable: RollbackableAtStateNone,
	},
	ActionSetDefaultValue: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionShardRowID: {
		Lifecycle:    ActionLifecycleActive,
		Rollbackable: RollbackableAtStateNone,
	},
	ActionModifyTableComment: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionRenameIndex: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionAddTablePartition: {
		Lifecycle:    ActionLifecycleActive,
		Rollbackable: RollbackableCustom,
		IsRollbackable: func(job *Job) bool {
			return job.SchemaState == StateNone || job.SchemaState == StateReplicaOnly
		},
	},
	ActionDropTablePartition: {
		Lifecycle:    ActionLifecycleActive,
		Rollbackable: RollbackableAtStatePublic,
	},
	ActionCreateView: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionModifyTableCharsetAndCollate: {
		Lifecycle:    ActionLifecycleActive,
		Rollbackable: RollbackableAtStateNone,
	},
	ActionTruncateTablePartition: {
		Lifecycle:    ActionLifecycleActive,
		Rollbackable: RollbackableCustom,
		IsRollbackable: func(job *Job) bool {
			return job.SchemaState == StatePublic || job.SchemaState == StateWriteOnly
		},
	},
	ActionDropView: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionRecoverTable: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionModifySchemaCharsetAndCollate: {
		Lifecycle:    ActionLifecycleActive,
		Rollbackable: RollbackableAtStateNone,
	},
	ActionLockTable: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionUnlockTable: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionRepairTable: {
		Lifecycle:    ActionLifecycleActive,
		Rollbackable: RollbackableAtStateNone,
	},
	ActionSetTiFlashReplica: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionUpdateTiFlashReplicaStatus: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionAddPrimaryKey: {
		Lifecycle: ActionLifecycleActive,
		Reorg:     ReorgNeedAlways,
	},
	ActionDropPrimaryKey: {
		Lifecycle:      ActionLifecycleActive,
		Rollbackable:   RollbackableCustom,
		IsRollbackable: dropIndexRollbackable,
	},
	ActionCreateSequence: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionAlterSequence: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionDropSequence: {
		Lifecycle:    ActionLifecycleActive,
		Rollbackable: RollbackableAtStatePublic,
	},
	ActionAddColumns: {
		Lifecycle: ActionLifecycleDeprecated,
	},
	ActionDropColumns: {
		Lifecycle: ActionLifecycleDeprecated,
	},
	ActionModifyTableAutoIDCache: {
		Lifecycle:    ActionLifecycleActive,
		Rollbackable: RollbackableAtStateNone,
	},
	ActionRebaseAutoRandomBase: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionAlterIndexVisibility: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionExchangeTablePartition: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionAddCheckConstraint: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionDropCheckConstraint: {
		Lifecycle:    ActionLifecycleActive,
		Rollbackable: RollbackableAtStateNone,
	},
	ActionAlterCheckConstraint: {
		Lifecycle: ActionLifecycleActive,
	},
	_DEPRECATEDActionAlterTableAlterPartition: {
		Lifecycle: ActionLifecycleDeprecated,
	},
	ActionRenameTables: {
		Lifecycle:    ActionLifecycleActive,
		Rollbackable: RollbackableAtStateNone,
	},
	_DEPRECATEDActionDropIndexes: {
		Lifecycle: ActionLifecycleDeprecated,
	},
	ActionAlterTableAttributes: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionAlterTablePartitionAttributes: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionCreatePlacementPolicy: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionAlterPlacementPolicy: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionDropPlacementPolicy: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionAlterTablePartitionPlacement: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionModifySchemaDefaultPlacement: {
		Lifecycle:    ActionLifecycleActive,
		Rollbackable: RollbackableAtStateNone,
	},
	ActionAlterTablePlacement: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionAlterCacheTable: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionAlterTableStatsOptions: {
		Lifecycle: ActionLifecycleReserved,
	},
	ActionAlterNoCacheTable: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionCreateTables: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionMultiSchemaChange: {
		Lifecycle:    ActionLifecycleActive,
		Reorg:        ReorgNeedSubJobs,
		Rollbackable: RollbackableCustom,
		IsRollbackable: func(job *Job) bool {
			return job.MultiSchemaInfo != nil && job.MultiSchemaInfo.Revertible
		},
	},
	ActionFlashbackCluster: {
		Lifecycle:    ActionLifecycleActive,
		Rollbackable: RollbackableCustom,
		IsRollbackable: func(job *Job) bool {
			return job.SchemaState != StateWriteReorganization && job.SchemaState != StateWriteOnly
		},
	},
	ActionRecoverSchema: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionReorganizePartition: {
		Lifecycle:    ActionLifecycleActive,
		Reorg:        ReorgNeedAlways,
		Rollbackable: RollbackableExceptPublic,
	},
	ActionAlterTTLInfo: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionAlterTTLRemove: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionCreateResourceGroup: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionAlterResourceGroup: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionDropResourceGroup: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionAlterTablePartitioning: {
		Lifecycle:    ActionLifecycleActive,
		Reorg:        ReorgNeedAlways,
		Rollbackable: RollbackableExceptPublic,
	},
	ActionRemovePartitioning: {
		Lifecycle:    ActionLifecycleActive,
		Reorg:        ReorgNeedAlways,
		Rollbackable: RollbackableExceptPublic,
	},
	ActionAddColumnarIndex: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionModifyEngineAttribute: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionAlterTableMode: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionRefreshMeta: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionModifySchemaReadOnly: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionAlterTableAffinity: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionAlterTableSoftDeleteInfo: {
		Lifecycle: ActionLifecycleReserved,
	},
	ActionModifySchemaSoftDeleteAndActiveActive: {
		Lifecycle: ActionLifecycleReserved,
	},
	ActionCreateMaskingPolicy: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionAlterMaskingPolicy: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionDropMaskingPolicy: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionAlterTableSetRegionSplitPolicy: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionCreateMaterializedViewLog: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionCreateMaterializedView: {
		Lifecycle:    ActionLifecycleActive,
		Reorg:        ReorgNeedAlways,
		Rollbackable: RollbackableCustom,
		IsRollbackable: func(job *Job) bool {
			return job.SchemaState == StateNone || job.SchemaState == StateWriteReorganization
		},
	},
	ActionDropMaterializedViewLog: {
		Lifecycle:    ActionLifecycleActive,
		Rollbackable: RollbackableAtStatePublic,
	},
	ActionDropMaterializedView: {
		Lifecycle:    ActionLifecycleActive,
		Rollbackable: RollbackableAtStatePublic,
	},
	ActionAlterMaterializedViewRefresh: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionAlterMaterializedViewLogPurge: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionAlterMaterializedViewAttributes: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionMViewRefreshOutOfPlaceCutover: {
		Lifecycle:    ActionLifecycleActive,
		Rollbackable: RollbackableAtStateNone,
	},
	ActionCreateMaterializedViewShadow: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionDropMaterializedViewShadow: {
		Lifecycle:    ActionLifecycleActive,
		Rollbackable: RollbackableAtStatePublic,
	},
	ActionAlterTableAffinityPolicy: {
		Lifecycle: ActionLifecycleActive,
	},
	ActionRecalculateStorageClassInterval: {
		Lifecycle: ActionLifecycleActive,
	},
}

// LookupActionTrait returns the static ActionTrait registered for tp.
func LookupActionTrait(tp ActionType) (ActionTrait, bool) {
	trait := actionTraits[tp]
	if trait.Lifecycle == ActionLifecycleUnknown {
		return ActionTrait{}, false
	}
	trait.Type = tp
	return trait, true
}

// ActiveActionTypes returns a freshly allocated sorted slice of all active DDL ActionTypes.
func ActiveActionTypes() []ActionType {
	actions := make([]ActionType, 0, len(ActionMap))
	for i := range actionTraits {
		if actionTraits[i].Lifecycle == ActionLifecycleActive {
			actions = append(actions, ActionType(i))
		}
	}
	return actions
}
