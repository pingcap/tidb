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

type actionLifecycle uint8

const (
	actionLifecycleUnknown actionLifecycle = iota
	actionLifecycleActive
	actionLifecycleDeprecated
	actionLifecycleReserved
)

type reorgNeed uint8

const (
	reorgUnset reorgNeed = iota
	reorgNever
	reorgAlways
	reorgByJobFlag
	reorgSubJobs
)

// actionTrait holds static, package-independent metadata for a DDL ActionType.
type actionTrait struct {
	lifecycle      actionLifecycle
	reorg          reorgNeed
	isRollbackable func(*Job) bool
}

func activeActionTrait(reorg reorgNeed, isRollbackable func(*Job) bool) actionTrait {
	return actionTrait{
		lifecycle:      actionLifecycleActive,
		reorg:          reorg,
		isRollbackable: isRollbackable,
	}
}

func rollbackAlways(*Job) bool {
	return true
}

func rollbackAtStateNone(job *Job) bool {
	return job.SchemaState == StateNone
}

func rollbackAtStatePublic(job *Job) bool {
	return job.SchemaState == StatePublic
}

func rollbackExceptPublic(job *Job) bool {
	return job.SchemaState != StatePublic
}

func rollbackDropIndex(job *Job) bool {
	// We can't cancel if index current state is in StateDeleteOnly, StateDeleteReorganization, or StateWriteOnly,
	// otherwise there will be an inconsistent issue between record and index.
	// Both ActionDropIndex and ActionDropPrimaryKey share this rule and are non-rollbackable in StateWriteOnly
	// (expression indexes need hidden-column cleanup, and primary-key WriteOnly rollback is not enabled).
	return job.SchemaState != StateDeleteOnly &&
		job.SchemaState != StateDeleteReorganization &&
		job.SchemaState != StateWriteOnly
}

func rollbackAddTablePartition(job *Job) bool {
	return job.SchemaState == StateNone || job.SchemaState == StateReplicaOnly
}

func rollbackTruncateTablePartition(job *Job) bool {
	return job.SchemaState == StatePublic || job.SchemaState == StateWriteOnly
}

func rollbackMultiSchemaChange(job *Job) bool {
	return job.MultiSchemaInfo != nil && job.MultiSchemaInfo.Revertible
}

func rollbackFlashbackCluster(job *Job) bool {
	return job.SchemaState != StateWriteReorganization && job.SchemaState != StateWriteOnly
}

func rollbackCreateMaterializedView(job *Job) bool {
	return job.SchemaState == StateNone || job.SchemaState == StateWriteReorganization
}

var actionTraits = [256]actionTrait{
	ActionCreateSchema:                          activeActionTrait(reorgNever, rollbackAlways),
	ActionDropSchema:                            activeActionTrait(reorgNever, rollbackAtStatePublic),
	ActionCreateTable:                           activeActionTrait(reorgNever, rollbackAtStateNone),
	ActionDropTable:                             activeActionTrait(reorgNever, rollbackAtStatePublic),
	ActionAddColumn:                             activeActionTrait(reorgNever, rollbackAlways),
	ActionDropColumn:                            activeActionTrait(reorgNever, rollbackAtStatePublic),
	ActionAddIndex:                              activeActionTrait(reorgAlways, rollbackAlways),
	ActionDropIndex:                             activeActionTrait(reorgNever, rollbackDropIndex),
	ActionAddForeignKey:                         activeActionTrait(reorgNever, rollbackAtStateNone),
	ActionDropForeignKey:                        activeActionTrait(reorgNever, rollbackAtStatePublic),
	ActionTruncateTable:                         activeActionTrait(reorgNever, rollbackAtStateNone),
	ActionModifyColumn:                          activeActionTrait(reorgByJobFlag, rollbackExceptPublic),
	ActionRebaseAutoID:                          activeActionTrait(reorgNever, rollbackAtStateNone),
	ActionRenameTable:                           activeActionTrait(reorgNever, rollbackAtStateNone),
	ActionSetDefaultValue:                       activeActionTrait(reorgNever, rollbackAlways),
	ActionShardRowID:                            activeActionTrait(reorgNever, rollbackAtStateNone),
	ActionModifyTableComment:                    activeActionTrait(reorgNever, rollbackAlways),
	ActionRenameIndex:                           activeActionTrait(reorgNever, rollbackAlways),
	ActionAddTablePartition:                     activeActionTrait(reorgNever, rollbackAddTablePartition),
	ActionDropTablePartition:                    activeActionTrait(reorgNever, rollbackAtStatePublic),
	ActionCreateView:                            activeActionTrait(reorgNever, rollbackAlways),
	ActionModifyTableCharsetAndCollate:          activeActionTrait(reorgNever, rollbackAtStateNone),
	ActionTruncateTablePartition:                activeActionTrait(reorgNever, rollbackTruncateTablePartition),
	ActionDropView:                              activeActionTrait(reorgNever, rollbackAlways),
	ActionRecoverTable:                          activeActionTrait(reorgNever, rollbackAlways),
	ActionModifySchemaCharsetAndCollate:         activeActionTrait(reorgNever, rollbackAtStateNone),
	ActionLockTable:                             activeActionTrait(reorgNever, rollbackAlways),
	ActionUnlockTable:                           activeActionTrait(reorgNever, rollbackAlways),
	ActionRepairTable:                           activeActionTrait(reorgNever, rollbackAtStateNone),
	ActionSetTiFlashReplica:                     activeActionTrait(reorgNever, rollbackAlways),
	ActionUpdateTiFlashReplicaStatus:            activeActionTrait(reorgNever, rollbackAlways),
	ActionAddPrimaryKey:                         activeActionTrait(reorgAlways, rollbackAlways),
	ActionDropPrimaryKey:                        activeActionTrait(reorgNever, rollbackDropIndex),
	ActionCreateSequence:                        activeActionTrait(reorgNever, rollbackAlways),
	ActionAlterSequence:                         activeActionTrait(reorgNever, rollbackAlways),
	ActionDropSequence:                          activeActionTrait(reorgNever, rollbackAtStatePublic),
	ActionAddColumns:                            {lifecycle: actionLifecycleDeprecated},
	ActionDropColumns:                           {lifecycle: actionLifecycleDeprecated},
	ActionModifyTableAutoIDCache:                activeActionTrait(reorgNever, rollbackAtStateNone),
	ActionRebaseAutoRandomBase:                  activeActionTrait(reorgNever, rollbackAlways),
	ActionAlterIndexVisibility:                  activeActionTrait(reorgNever, rollbackAlways),
	ActionExchangeTablePartition:                activeActionTrait(reorgNever, rollbackAlways),
	ActionAddCheckConstraint:                    activeActionTrait(reorgNever, rollbackAlways),
	ActionDropCheckConstraint:                   activeActionTrait(reorgNever, rollbackAtStateNone),
	ActionAlterCheckConstraint:                  activeActionTrait(reorgNever, rollbackAlways),
	_DEPRECATEDActionAlterTableAlterPartition:   {lifecycle: actionLifecycleDeprecated},
	ActionRenameTables:                          activeActionTrait(reorgNever, rollbackAtStateNone),
	_DEPRECATEDActionDropIndexes:                {lifecycle: actionLifecycleDeprecated},
	ActionAlterTableAttributes:                  activeActionTrait(reorgNever, rollbackAlways),
	ActionAlterTablePartitionAttributes:         activeActionTrait(reorgNever, rollbackAlways),
	ActionCreatePlacementPolicy:                 activeActionTrait(reorgNever, rollbackAlways),
	ActionAlterPlacementPolicy:                  activeActionTrait(reorgNever, rollbackAlways),
	ActionDropPlacementPolicy:                   activeActionTrait(reorgNever, rollbackAlways),
	ActionAlterTablePartitionPlacement:          activeActionTrait(reorgNever, rollbackAlways),
	ActionModifySchemaDefaultPlacement:          activeActionTrait(reorgNever, rollbackAtStateNone),
	ActionAlterTablePlacement:                   activeActionTrait(reorgNever, rollbackAlways),
	ActionAlterCacheTable:                       activeActionTrait(reorgNever, rollbackAlways),
	ActionAlterTableStatsOptions:                {lifecycle: actionLifecycleReserved},
	ActionAlterNoCacheTable:                     activeActionTrait(reorgNever, rollbackAlways),
	ActionCreateTables:                          activeActionTrait(reorgNever, rollbackAlways),
	ActionMultiSchemaChange:                     activeActionTrait(reorgSubJobs, rollbackMultiSchemaChange),
	ActionFlashbackCluster:                      activeActionTrait(reorgNever, rollbackFlashbackCluster),
	ActionRecoverSchema:                         activeActionTrait(reorgNever, rollbackAlways),
	ActionReorganizePartition:                   activeActionTrait(reorgAlways, rollbackExceptPublic),
	ActionAlterTTLInfo:                          activeActionTrait(reorgNever, rollbackAlways),
	ActionAlterTTLRemove:                        activeActionTrait(reorgNever, rollbackAlways),
	ActionCreateResourceGroup:                   activeActionTrait(reorgNever, rollbackAlways),
	ActionAlterResourceGroup:                    activeActionTrait(reorgNever, rollbackAlways),
	ActionDropResourceGroup:                     activeActionTrait(reorgNever, rollbackAlways),
	ActionCreateAffinityTableGroup:              activeActionTrait(reorgNever, rollbackAlways),
	ActionDropAffinityTableGroup:                activeActionTrait(reorgNever, rollbackAtStatePublic),
	ActionAlterTablePartitioning:                activeActionTrait(reorgAlways, rollbackExceptPublic),
	ActionRemovePartitioning:                    activeActionTrait(reorgAlways, rollbackExceptPublic),
	ActionAddColumnarIndex:                      activeActionTrait(reorgNever, rollbackAlways),
	ActionModifyEngineAttribute:                 activeActionTrait(reorgNever, rollbackAlways),
	ActionAlterTableMode:                        activeActionTrait(reorgNever, rollbackAlways),
	ActionRefreshMeta:                           activeActionTrait(reorgNever, rollbackAlways),
	ActionModifySchemaReadOnly:                  activeActionTrait(reorgNever, rollbackAlways),
	ActionAlterTableAffinity:                    activeActionTrait(reorgNever, rollbackAlways),
	ActionAlterTableSoftDeleteInfo:              {lifecycle: actionLifecycleReserved},
	ActionModifySchemaSoftDeleteAndActiveActive: {lifecycle: actionLifecycleReserved},
	ActionCreateMaskingPolicy:                   activeActionTrait(reorgNever, rollbackAlways),
	ActionAlterMaskingPolicy:                    activeActionTrait(reorgNever, rollbackAlways),
	ActionDropMaskingPolicy:                     activeActionTrait(reorgNever, rollbackAlways),
	ActionAlterTableSetRegionSplitPolicy:        activeActionTrait(reorgNever, rollbackAlways),
	ActionCreateMaterializedViewLog:             activeActionTrait(reorgNever, rollbackAlways),
	ActionCreateMaterializedView:                activeActionTrait(reorgAlways, rollbackCreateMaterializedView),
	ActionDropMaterializedViewLog:               activeActionTrait(reorgNever, rollbackAtStatePublic),
	ActionDropMaterializedView:                  activeActionTrait(reorgNever, rollbackAtStatePublic),
	ActionAlterMaterializedViewRefresh:          activeActionTrait(reorgNever, rollbackAlways),
	ActionAlterMaterializedViewLogPurge:         activeActionTrait(reorgNever, rollbackAlways),
	ActionAlterMaterializedViewAttributes:       activeActionTrait(reorgNever, rollbackAlways),
	ActionMViewRefreshOutOfPlaceCutover:         activeActionTrait(reorgNever, rollbackAtStateNone),
	ActionCreateMaterializedViewShadow:          activeActionTrait(reorgNever, rollbackAlways),
	ActionDropMaterializedViewShadow:            activeActionTrait(reorgNever, rollbackAtStatePublic),
	ActionAlterTableAffinityPolicy:              activeActionTrait(reorgNever, rollbackAlways),
	ActionRecalculateStorageClassInterval:       activeActionTrait(reorgNever, rollbackAlways),
}

// IsActive reports whether tp is an executable DDL action handled by DDL workers.
func (tp ActionType) IsActive() bool {
	return actionTraits[tp].lifecycle == actionLifecycleActive
}
