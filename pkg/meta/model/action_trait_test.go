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

import (
	goast "go/ast"
	"go/parser"
	"go/token"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func isActionTypeConversion(expr goast.Expr) bool {
	call, ok := expr.(*goast.CallExpr)
	return ok && len(call.Args) == 1 && isIdentName(call.Fun, "ActionType")
}

func isActionConstName(name string) bool {
	return strings.HasPrefix(name, "Action") || strings.HasPrefix(name, "_DEPRECATEDAction")
}

func declaredActionTypes(t *testing.T) map[ActionType]string {
	t.Helper()

	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "job.go", jobSrc, 0)
	require.NoError(t, err)

	declared := make(map[ActionType]string)
	for _, decl := range f.Decls {
		genDecl, ok := decl.(*goast.GenDecl)
		if !ok || genDecl.Tok != token.CONST {
			continue
		}
		var prevType goast.Expr
		for _, spec := range genDecl.Specs {
			valueSpec, ok := spec.(*goast.ValueSpec)
			require.True(t, ok)
			if valueSpec.Type != nil {
				prevType = valueSpec.Type
			} else if len(valueSpec.Values) > 0 {
				// A new untyped expression resets inherited explicit type in Go const blocks.
				prevType = nil
			}
			explicitActionType := isIdentName(prevType, "ActionType")
			for i, name := range valueSpec.Names {
				var expr goast.Expr
				if len(valueSpec.Values) > 0 {
					expr = valueSpec.Values[min(i, len(valueSpec.Values)-1)]
				}
				inferredActionType := expr != nil && isActionTypeConversion(expr)
				if !explicitActionType && !inferredActionType {
					require.Falsef(t, isActionConstName(name.Name),
						"constant %s in job.go looks like an ActionType declaration with unsupported form", name.Name)
					continue
				}
				require.NotNilf(t, expr, "ActionType constant %s uses unsupported implicit/iota value form", name.Name)
				val, ok := int64Value(expr)
				require.Truef(t, ok, "unexpected ActionType value for %s: %T", name.Name, expr)
				require.GreaterOrEqualf(t, val, int64(0), "negative ActionType value for %s", name.Name)
				require.LessOrEqualf(t, val, int64(255), "out-of-range ActionType value for %s", name.Name)
				tp := ActionType(val)
				_, dup := declared[tp]
				require.Falsef(t, dup, "duplicate ActionType value %d (%s)", val, name.Name)
				declared[tp] = name.Name
			}
		}
	}
	require.NotEmpty(t, declared)
	return declared
}

func TestActionTraitsComplete(t *testing.T) {
	declared := declaredActionTypes(t)

	require.Equal(t, actionLifecycleUnknown, actionTraits[ActionNone].lifecycle, "ActionNone sentinel must not be registered in actionTraits")
	require.Equal(t, reorgUnset, actionTraits[ActionNone].reorg)
	require.Nil(t, actionTraits[ActionNone].isRollbackable)
	require.False(t, ActionNone.IsActive())

	// Independently pin intentionally deprecated/reserved ActionTypes so an executable
	// action cannot bypass worker spec checks by being misclassified as inactive.
	expectedInactiveLifecycle := map[ActionType]actionLifecycle{
		ActionAddColumns:                            actionLifecycleDeprecated,
		ActionDropColumns:                           actionLifecycleDeprecated,
		_DEPRECATEDActionAlterTableAlterPartition:   actionLifecycleDeprecated,
		_DEPRECATEDActionDropIndexes:                actionLifecycleDeprecated,
		ActionAlterTableStatsOptions:                actionLifecycleReserved,
		ActionAlterTableSoftDeleteInfo:              actionLifecycleReserved,
		ActionModifySchemaSoftDeleteAndActiveActive: actionLifecycleReserved,
	}
	for tp := range expectedInactiveLifecycle {
		_, isDeclared := declared[tp]
		require.Truef(t, isDeclared, "expectedInactiveLifecycle[%d] is no longer declared in job.go", tp)
	}

	validReorgModes := map[reorgNeed]bool{
		reorgNever:     true,
		reorgAlways:    true,
		reorgByJobFlag: true,
		reorgSubJobs:   true,
	}

	activeCount := 0
	for tp, name := range declared {
		if tp == ActionNone {
			continue
		}
		trait := actionTraits[tp]
		if expectedLifecycle, inactive := expectedInactiveLifecycle[tp]; inactive {
			require.Equalf(t, expectedLifecycle, trait.lifecycle, "ActionType %s (%d) lifecycle mismatch", name, tp)
			require.Equalf(t, reorgUnset, trait.reorg, "inactive ActionType %s (%d) must not set reorg", name, tp)
			require.Nilf(t, trait.isRollbackable, "inactive ActionType %s (%d) must not set isRollbackable", name, tp)
			require.Falsef(t, tp.IsActive(), "inactive ActionType %s (%d) must not report IsActive", name, tp)
			continue
		}
		activeCount++
		require.Equalf(t, actionLifecycleActive, trait.lifecycle,
			"ActionType %s (%d) must be active (or explicitly pinned in expectedInactiveLifecycle if deprecated/reserved)", name, tp)
		require.Truef(t, tp.IsActive(), "active ActionType %s (%d) must report IsActive", name, tp)
		require.Truef(t, validReorgModes[trait.reorg], "active ActionType %s (%d) must explicitly declare a valid reorg mode", name, tp)
		require.NotNilf(t, trait.isRollbackable, "active ActionType %s (%d) must explicitly declare isRollbackable", name, tp)
		require.NotEmptyf(t, ActionMap[tp], "active ActionType %s (%d) must have an ActionMap name", name, tp)
		_, hasBDR := ActionBDRMap[tp]
		require.Truef(t, hasBDR, "active ActionType %s (%d) must have an ActionBDRMap entry", name, tp)
	}
	require.Positive(t, activeCount)

	// Cross-check ActionMap and ActionBDRMap so an ActionType declared outside job.go cannot slip through.
	for tp := range ActionMap {
		_, isDeclared := declared[tp]
		require.Truef(t, isDeclared, "ActionMap[%d] (%s) must be declared as an ActionType in job.go", tp, ActionMap[tp])
		require.NotEqualf(t, actionLifecycleUnknown, actionTraits[tp].lifecycle, "ActionMap[%d] (%s) is missing an actionTraits entry", tp, ActionMap[tp])
	}
	for tp := range ActionBDRMap {
		_, isDeclared := declared[tp]
		require.Truef(t, isDeclared, "ActionBDRMap[%d] must be declared as an ActionType in job.go", tp)
		require.NotEqualf(t, actionLifecycleUnknown, actionTraits[tp].lifecycle, "ActionBDRMap[%d] is missing an actionTraits entry", tp)
	}

	// Ensure no stray entries exist for undeclared ActionType IDs.
	for i := range actionTraits {
		tp := ActionType(i)
		if tp != ActionNone {
			if _, isDeclared := declared[tp]; isDeclared {
				continue
			}
		}
		trait := actionTraits[i]
		require.Equalf(t, actionLifecycleUnknown, trait.lifecycle, "undeclared actionTraits[%d] must remain unknown", tp)
		require.Equalf(t, reorgUnset, trait.reorg, "undeclared actionTraits[%d] must not set reorg", tp)
		require.Nilf(t, trait.isRollbackable, "undeclared actionTraits[%d] must not set isRollbackable", tp)
	}
}

func expectedMayNeedReorg(job *Job) bool {
	switch job.Type {
	case ActionAddIndex, ActionAddPrimaryKey, ActionCreateMaterializedView,
		ActionReorganizePartition, ActionRemovePartitioning, ActionAlterTablePartitioning:
		return true
	case ActionModifyColumn:
		return job.NeedReorg
	case ActionMultiSchemaChange:
		if job.MultiSchemaInfo == nil {
			return false
		}
		for _, sub := range job.MultiSchemaInfo.SubJobs {
			if sub == nil {
				continue
			}
			if expectedMayNeedReorg(&Job{Type: sub.Type, NeedReorg: sub.NeedReorg}) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func expectedIsRollbackable(job *Job) bool {
	switch job.Type {
	case ActionDropIndex, ActionDropPrimaryKey:
		return job.SchemaState != StateDeleteOnly &&
			job.SchemaState != StateDeleteReorganization &&
			job.SchemaState != StateWriteOnly
	case ActionModifyColumn, ActionReorganizePartition, ActionRemovePartitioning, ActionAlterTablePartitioning:
		return job.SchemaState != StatePublic
	case ActionCreateMaterializedView:
		return job.SchemaState == StateNone || job.SchemaState == StateWriteReorganization
	case ActionAddTablePartition:
		return job.SchemaState == StateNone || job.SchemaState == StateReplicaOnly
	case ActionDropColumn, ActionDropSchema, ActionDropTable, ActionDropSequence,
		ActionDropMaterializedView, ActionDropMaterializedViewLog, ActionDropMaterializedViewShadow,
		ActionDropForeignKey, ActionDropTablePartition:
		return job.SchemaState == StatePublic
	case ActionTruncateTablePartition:
		return job.SchemaState == StatePublic || job.SchemaState == StateWriteOnly
	case ActionRebaseAutoID, ActionShardRowID, ActionMViewRefreshOutOfPlaceCutover,
		ActionCreateTable, ActionTruncateTable, ActionAddForeignKey, ActionRenameTable, ActionRenameTables,
		ActionModifyTableCharsetAndCollate,
		ActionModifySchemaCharsetAndCollate, ActionRepairTable,
		ActionModifyTableAutoIDCache, ActionModifySchemaDefaultPlacement, ActionDropCheckConstraint:
		return job.SchemaState == StateNone
	case ActionMultiSchemaChange:
		return job.MultiSchemaInfo != nil && job.MultiSchemaInfo.Revertible
	case ActionFlashbackCluster:
		return job.SchemaState != StateWriteReorganization && job.SchemaState != StateWriteOnly
	default:
		return true
	}
}

func TestActionTraitsBehaviorParity(t *testing.T) {
	declared := declaredActionTypes(t)
	allStates := []SchemaState{
		StateNone,
		StateDeleteOnly,
		StateWriteOnly,
		StateWriteReorganization,
		StateDeleteReorganization,
		StatePublic,
		StateReplicaOnly,
		StateGlobalTxnOnly,
		StatePendingReadOnly,
	}

	// Freeze this parity oracle at the ActionTypes migrated into actionTraits so
	// future DDL actions can add focused tests without duplicating rules here.
	const maxMigratedActionType = ActionRecalculateStorageClassInterval
	testTypes := make([]ActionType, 0, len(declared)+1)
	for tp := range declared {
		if tp <= maxMigratedActionType {
			testTypes = append(testTypes, tp)
		}
	}
	testTypes = append(testTypes, ActionType(255))

	for _, tp := range testTypes {
		for _, needReorg := range []bool{false, true} {
			job := &Job{Type: tp, NeedReorg: needReorg}
			require.Equalf(t, expectedMayNeedReorg(job), job.MayNeedReorg(),
				"MayNeedReorg mismatch for ActionType %d (NeedReorg=%t)", tp, needReorg)
		}
		for _, st := range allStates {
			job := &Job{Type: tp, SchemaState: st}
			if tp == ActionMultiSchemaChange {
				for _, revertible := range []bool{false, true} {
					job.MultiSchemaInfo = &MultiSchemaInfo{Revertible: revertible}
					require.Equalf(t, expectedIsRollbackable(job), job.IsRollbackable(),
						"IsRollbackable mismatch for MultiSchemaChange (state=%s, revertible=%t)", st, revertible)
				}
				job.MultiSchemaInfo = nil
			}
			require.Equalf(t, expectedIsRollbackable(job), job.IsRollbackable(),
				"IsRollbackable mismatch for ActionType %d (state=%s)", tp, st)
		}
	}

	// Verify multi-schema sub-job delegation and nil safety (including nil sub-job entries).
	require.False(t, (&Job{Type: ActionMultiSchemaChange}).MayNeedReorg())
	require.False(t, (&Job{Type: ActionMultiSchemaChange}).IsRollbackable())
	require.True(t, (&Job{
		Type: ActionMultiSchemaChange,
		MultiSchemaInfo: &MultiSchemaInfo{
			Revertible: true,
			SubJobs: []*SubJob{
				nil,
				{Type: ActionAddColumn},
				{Type: ActionModifyColumn, NeedReorg: true},
			},
		},
	}).MayNeedReorg())
	require.False(t, (&Job{
		Type: ActionMultiSchemaChange,
		MultiSchemaInfo: &MultiSchemaInfo{
			SubJobs: []*SubJob{
				nil,
				{Type: ActionAddColumn},
				{Type: ActionModifyColumn, NeedReorg: false},
			},
		},
	}).MayNeedReorg())
}
