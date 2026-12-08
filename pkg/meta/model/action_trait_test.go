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

	_, ok := LookupActionTrait(ActionNone)
	require.False(t, ok, "ActionNone sentinel must not be registered in actionTraits")

	// Independently pin intentionally deprecated/reserved ActionTypes so an executable
	// action cannot bypass worker spec checks by being misclassified as inactive.
	expectedInactiveLifecycle := map[ActionType]ActionLifecycle{
		ActionAddColumns:                            ActionLifecycleDeprecated,
		ActionDropColumns:                           ActionLifecycleDeprecated,
		_DEPRECATEDActionAlterTableAlterPartition:   ActionLifecycleDeprecated,
		_DEPRECATEDActionDropIndexes:                ActionLifecycleDeprecated,
		ActionAlterTableStatsOptions:                ActionLifecycleReserved,
		ActionAlterTableSoftDeleteInfo:              ActionLifecycleReserved,
		ActionModifySchemaSoftDeleteAndActiveActive: ActionLifecycleReserved,
	}
	for tp := range expectedInactiveLifecycle {
		_, isDeclared := declared[tp]
		require.Truef(t, isDeclared, "expectedInactiveLifecycle[%d] is no longer declared in job.go", tp)
	}

	for tp, name := range declared {
		if tp == ActionNone {
			continue
		}
		trait, ok := LookupActionTrait(tp)
		require.Truef(t, ok, "ActionType %s (%d) is missing an ActionTrait entry in action_trait.go", name, tp)
		require.Equal(t, tp, trait.Type)
		if expectedLifecycle, inactive := expectedInactiveLifecycle[tp]; inactive {
			require.Equalf(t, expectedLifecycle, trait.Lifecycle, "ActionType %s (%d) lifecycle mismatch", name, tp)
		} else {
			require.Equalf(t, ActionLifecycleActive, trait.Lifecycle,
				"ActionType %s (%d) must be ActionLifecycleActive (or explicitly pinned in expectedInactiveLifecycle if deprecated/reserved)", name, tp)
		}
		if trait.Rollbackable == RollbackableCustom {
			require.NotNilf(t, trait.IsRollbackable, "ActionType %s (%d) uses RollbackableCustom without IsRollbackable func", name, tp)
		} else {
			require.Nilf(t, trait.IsRollbackable, "ActionType %s (%d) sets IsRollbackable without RollbackableCustom", name, tp)
		}
		if trait.Lifecycle == ActionLifecycleActive {
			require.NotEmptyf(t, ActionMap[tp], "active ActionType %s (%d) must have an ActionMap name", name, tp)
			_, hasBDR := ActionBDRMap[tp]
			require.Truef(t, hasBDR, "active ActionType %s (%d) must have an ActionBDRMap entry", name, tp)
		}
	}

	// Cross-check ActionMap and ActionBDRMap so an ActionType declared outside job.go cannot slip through.
	for tp := range ActionMap {
		_, isDeclared := declared[tp]
		require.Truef(t, isDeclared, "ActionMap[%d] (%s) must be declared as an ActionType in job.go", tp, ActionMap[tp])
		_, hasTrait := LookupActionTrait(tp)
		require.Truef(t, hasTrait, "ActionMap[%d] (%s) is missing an ActionTrait entry", tp, ActionMap[tp])
	}
	for tp := range ActionBDRMap {
		_, isDeclared := declared[tp]
		require.Truef(t, isDeclared, "ActionBDRMap[%d] must be declared as an ActionType in job.go", tp)
		_, hasTrait := LookupActionTrait(tp)
		require.Truef(t, hasTrait, "ActionBDRMap[%d] is missing an ActionTrait entry", tp)
	}

	activeCount := 0
	for i := range actionTraits {
		tp := ActionType(i)
		trait := actionTraits[i]
		if trait.Lifecycle == ActionLifecycleUnknown {
			continue
		}
		_, isDeclared := declared[tp]
		require.Truef(t, isDeclared, "actionTraits[%d] is not declared as an ActionType constant in job.go", tp)
		if trait.Lifecycle == ActionLifecycleActive {
			activeCount++
		}
	}

	active := ActiveActionTypes()
	require.Len(t, active, activeCount)
	for i := 1; i < len(active); i++ {
		require.Less(t, active[i-1], active[i], "ActiveActionTypes must be strictly sorted")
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
		ActionTruncateTable, ActionAddForeignKey, ActionRenameTable, ActionRenameTables,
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

	testTypes := make([]ActionType, 0, len(declared)+1)
	for tp := range declared {
		testTypes = append(testTypes, tp)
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

	// Verify multi-schema sub-job delegation and nil safety.
	require.False(t, (&Job{Type: ActionMultiSchemaChange}).MayNeedReorg())
	require.False(t, (&Job{Type: ActionMultiSchemaChange}).IsRollbackable())
	require.True(t, (&Job{
		Type: ActionMultiSchemaChange,
		MultiSchemaInfo: &MultiSchemaInfo{
			Revertible: true,
			SubJobs: []*SubJob{
				{Type: ActionAddColumn},
				{Type: ActionModifyColumn, NeedReorg: true},
			},
		},
	}).MayNeedReorg())
	require.False(t, (&Job{
		Type: ActionMultiSchemaChange,
		MultiSchemaInfo: &MultiSchemaInfo{
			SubJobs: []*SubJob{
				{Type: ActionAddColumn},
				{Type: ActionModifyColumn, NeedReorg: false},
			},
		},
	}).MayNeedReorg())
}
