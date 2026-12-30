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
	"embed"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"reflect"
	"slices"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/stretchr/testify/require"
)

//go:embed *.go
var ddlPackageSources embed.FS

var intermediateSchemaStates = map[string]bool{
	"StateDeleteOnly":           true,
	"StateWriteOnly":            true,
	"StateWriteReorganization":  true,
	"StateDeleteReorganization": true,
	"StateReplicaOnly":          true,
	"StatePendingReadOnly":      true,
	"StateGlobalTxnOnly":        true,
}

// genericDispatchFuncs stops call-graph traversal at top-level DDL dispatchers
// so multi-schema orchestration does not pull unrelated actions into its graph.
var genericDispatchFuncs = map[string]bool{
	"worker.runOneJobStep":        true,
	"func:runCancelStep":          true,
	"func:convertJob2RollbackJob": true,
	"func:stageMultiSchemaSubJob": true,
}

type rollbackSymAction struct {
	name       string
	runFunc    string
	cancelFunc string
	cancelKind string // "cancelDirectly", "cancelAtStateNone", "cancelAtStatePublic", or "custom"
}

type rollbackSymFunc struct {
	callees                 map[string]bool
	writesIntermediateState bool
	setsRollingback         bool
	setsRollbackDone        bool
	checksIsRollingback     bool
	callsKeepRollback       bool
	writesSchemaMeta        bool
	createsAffinityGroups   bool
}

type rollbackSymModel struct {
	actions                      []rollbackSymAction
	funcs                        map[string]*rollbackSymFunc
	convertDelegatesToRunCancel  bool
	cancelAffinityHandledActions map[string]bool
	rollingbackFileFuncNames     []string
}

type rollbackSymAllowlist struct {
	multiStateCancelDirectly map[string]string
	rollbackEndsCancelled    map[string]string
	affinityCreateExempt     map[string]string
}

type rollbackSymStats struct {
	multiStateActions  int
	rollingbackActions int
	affinityActions    int
	forwardConverters  int
}

type runtimeRollbackSymStats struct {
	reorgActions           int
	nonRollbackableActions int
}

// defaultRollbackSymAllowlist pins verified pre-existing exemptions using a
// ratchet: when an exempted action is fixed, the guard fails until its entry
// is removed here.
var defaultRollbackSymAllowlist = rollbackSymAllowlist{
	multiStateCancelDirectly: map[string]string{
		"ActionCreateTable":         "only the FK path (createTableWithForeignKeys) enters StateDeleteOnly; pre-existing cancelDirectly behavior",
		"ActionRecoverTable":        "StateWriteOnly only records CheckFlag in args; GC barrier cleanup runs in finishRecoverTable",
		"ActionDropPlacementPolicy": "latent pre-existing gap: onDropPlacementPolicy transitions StateWriteOnly/StateDeleteOnly with cancelDirectly",
		"ActionFlashbackCluster":    "finishFlashbackCluster restores PD/GC/sysvars; IsRollbackable blocks cancel in WriteOnly/WriteReorg",
	},
	rollbackEndsCancelled: map[string]string{
		"ActionTruncateTablePartition": "metadata-only rollback finishes as JobStateCancelled so GC does not drop untouched OldPartitionIDs",
	},
	affinityCreateExempt: map[string]string{
		"ActionCreateMaterializedView":    "calls createTable with Affinity == nil; materialized views do not support table affinity",
		"ActionCreateMaterializedViewLog": "calls createTable with Affinity == nil; materialized view logs do not support table affinity",
	},
}

func parseRollbackSymModel(t *testing.T, fsys fs.FS) *rollbackSymModel {
	t.Helper()
	entries, err := fs.ReadDir(fsys, ".")
	require.NoError(t, err)

	fset := token.NewFileSet()
	m := &rollbackSymModel{
		funcs:                        make(map[string]*rollbackSymFunc, 512),
		cancelAffinityHandledActions: make(map[string]bool),
	}
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		src, err := fs.ReadFile(fsys, name)
		require.NoError(t, err)
		parsed, err := parser.ParseFile(fset, name, src, 0)
		require.NoError(t, err)
		for _, decl := range parsed.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			key, ok := funcDeclKey(fn)
			if !ok {
				continue
			}
			summary := analyzeFuncDecl(fn)
			m.funcs[key] = summary
			if name == "rollingback.go" {
				m.rollingbackFileFuncNames = append(m.rollingbackFileFuncNames, key)
			}
			switch {
			case name == "action_spec.go" && key == "func:buildActionSpecs":
				m.actions = extractActionSpecsAST(t, fn)
			case name == "rollingback.go" && key == "func:convertJob2RollbackJob":
				m.convertDelegatesToRunCancel = summary.callees["func:runCancelStep"]
			case name == "rollingback.go" && key == "func:deleteAffinityGroupsOfCancelledJob":
				m.cancelAffinityHandledActions = extractSwitchModelActions(fn)
			}
		}
	}
	return m
}

func funcDeclKey(fn *ast.FuncDecl) (string, bool) {
	if fn.Recv == nil || len(fn.Recv.List) == 0 {
		return "func:" + fn.Name.Name, true
	}
	if isWorkerType(fn.Recv.List[0].Type) {
		return "worker." + fn.Name.Name, true
	}
	return "", false
}

func isWorkerType(expr ast.Expr) bool {
	if star, ok := expr.(*ast.StarExpr); ok {
		expr = star.X
	}
	ident, ok := expr.(*ast.Ident)
	return ok && ident.Name == "worker"
}

func collectWorkerVarNames(fn *ast.FuncDecl) map[string]bool {
	vars := make(map[string]bool, 2)
	addFieldList := func(fl *ast.FieldList) {
		if fl == nil {
			return
		}
		for _, field := range fl.List {
			if !isWorkerType(field.Type) {
				continue
			}
			for _, name := range field.Names {
				vars[name.Name] = true
			}
		}
	}
	addFieldList(fn.Recv)
	addFieldList(fn.Type.Params)
	return vars
}

func analyzeFuncDecl(fn *ast.FuncDecl) *rollbackSymFunc {
	s := &rollbackSymFunc{callees: make(map[string]bool)}
	workerVars := collectWorkerVarNames(fn)
	ast.Inspect(fn.Body, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.AssignStmt:
			for i, rhs := range node.Rhs {
				selName, ok := modelSelectorName(rhs)
				if !ok {
					continue
				}
				if selName == "JobStateRollingback" {
					s.setsRollingback = true
				}
				if selName == "JobStateRollbackDone" {
					s.setsRollbackDone = true
				}
				if intermediateSchemaStates[selName] && i < len(node.Lhs) && isStateFieldLHS(node.Lhs[i]) {
					s.writesIntermediateState = true
				}
			}
		case *ast.CallExpr:
			switch fun := node.Fun.(type) {
			case *ast.Ident:
				s.callees["func:"+fun.Name] = true
				switch fun.Name {
				case "keepRollbackTransition":
					s.callsKeepRollback = true
				case "updateVersionAndTableInfo", "updateVersionAndTableInfoWithCheck", "updateSchemaVersion":
					s.writesSchemaMeta = true
				case "createTableAffinityGroupsInPD", "createReplacementAffinityGroupsInPD":
					s.createsAffinityGroups = true
				}
			case *ast.SelectorExpr:
				if fun.Sel.Name == "IsRollingback" {
					s.checksIsRollingback = true
				}
				if ident, ok := fun.X.(*ast.Ident); ok && workerVars[ident.Name] {
					s.callees["worker."+fun.Sel.Name] = true
				}
			}
			for _, arg := range node.Args {
				if selName, ok := modelSelectorName(arg); ok && selName == "JobStateRollbackDone" {
					s.setsRollbackDone = true
				}
			}
		}
		return true
	})
	return s
}

func modelSelectorName(expr ast.Expr) (string, bool) {
	sel, ok := expr.(*ast.SelectorExpr)
	if !ok {
		return "", false
	}
	ident, ok := sel.X.(*ast.Ident)
	if !ok || ident.Name != "model" {
		return "", false
	}
	return sel.Sel.Name, true
}

func isStateFieldLHS(expr ast.Expr) bool {
	sel, ok := expr.(*ast.SelectorExpr)
	return ok && (sel.Sel.Name == "State" || sel.Sel.Name == "SchemaState" || sel.Sel.Name == "DDLState")
}

func extractActionSpecsAST(t *testing.T, fn *ast.FuncDecl) []rollbackSymAction {
	t.Helper()
	var actions []rollbackSymAction
	ast.Inspect(fn.Body, func(n ast.Node) bool {
		comp, ok := n.(*ast.CompositeLit)
		if !ok {
			return true
		}
		arr, ok := comp.Type.(*ast.ArrayType)
		if !ok {
			return true
		}
		ident, ok := arr.Elt.(*ast.Ident)
		if !ok || ident.Name != "actionSpec" {
			return true
		}
		actions = make([]rollbackSymAction, 0, len(comp.Elts))
		for _, elt := range comp.Elts {
			kv, ok := elt.(*ast.KeyValueExpr)
			require.True(t, ok, "buildActionSpecs element must be keyed by model.Action*")
			actionName, ok := modelSelectorName(kv.Key)
			require.Truef(t, ok, "buildActionSpecs key must be model.Action*, got %T", kv.Key)
			specLit, ok := kv.Value.(*ast.CompositeLit)
			require.Truef(t, ok, "buildActionSpecs[%s] must be a composite literal", actionName)

			a := rollbackSymAction{name: actionName}
			for _, fieldElt := range specLit.Elts {
				fkv, ok := fieldElt.(*ast.KeyValueExpr)
				require.True(t, ok)
				fieldIdent, ok := fkv.Key.(*ast.Ident)
				require.True(t, ok)
				switch fieldIdent.Name {
				case "runStep":
					a.runFunc = extractStepFuncKey(t, actionName, "runStep", fkv.Value)
				case "cancelStep":
					a.cancelFunc = extractStepFuncKey(t, actionName, "cancelStep", fkv.Value)
					switch a.cancelFunc {
					case "func:cancelDirectly":
						a.cancelKind = "cancelDirectly"
					case "func:cancelAtStateNone":
						a.cancelKind = "cancelAtStateNone"
					case "func:cancelAtStatePublic":
						a.cancelKind = "cancelAtStatePublic"
					default:
						a.cancelKind = "custom"
					}
				}
			}
			actions = append(actions, a)
		}
		return false
	})
	return actions
}

func extractStepFuncKey(t *testing.T, actionName, field string, expr ast.Expr) string {
	t.Helper()
	// Unwrap single-argument adapters (statelessStep, sessStep, sessionCtxStep, errOnlyStep).
	if call, ok := expr.(*ast.CallExpr); ok && len(call.Args) == 1 {
		expr = call.Args[0]
	}
	switch e := expr.(type) {
	case *ast.Ident:
		return "func:" + e.Name
	case *ast.SelectorExpr:
		if paren, ok := e.X.(*ast.ParenExpr); ok && isWorkerType(paren.X) {
			return "worker." + e.Sel.Name
		}
	}
	t.Fatalf("unsupported %s expression for %s: %T", field, actionName, expr)
	return ""
}

func extractSwitchModelActions(fn *ast.FuncDecl) map[string]bool {
	handled := make(map[string]bool)
	ast.Inspect(fn.Body, func(n ast.Node) bool {
		cc, ok := n.(*ast.CaseClause)
		if !ok {
			return true
		}
		for _, expr := range cc.List {
			if name, ok := modelSelectorName(expr); ok && strings.HasPrefix(name, "Action") {
				handled[name] = true
			}
		}
		return true
	})
	return handled
}

func (m *rollbackSymModel) reachable(root string) map[string]*rollbackSymFunc {
	visited := make(map[string]*rollbackSymFunc)
	queue := []string{root}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		if _, seen := visited[cur]; seen {
			continue
		}
		fn, ok := m.funcs[cur]
		if !ok {
			continue
		}
		visited[cur] = fn
		if genericDispatchFuncs[cur] {
			continue
		}
		for callee := range fn.callees {
			if _, seen := visited[callee]; !seen && !genericDispatchFuncs[callee] {
				if _, exists := m.funcs[callee]; exists {
					queue = append(queue, callee)
				}
			}
		}
	}
	return visited
}

func appendStaleAllowlistViolations[K comparable](violations []string, label string, allow map[K]string, used map[K]bool) []string {
	for k := range allow {
		if !used[k] {
			violations = append(violations, fmt.Sprintf(
				"stale allowlist entry %s[%v]: remove it now that the action is clean", label, k,
			))
		}
	}
	return violations
}

func checkRollbackSymmetry(m *rollbackSymModel, allow rollbackSymAllowlist) ([]string, rollbackSymStats) {
	var violations []string
	var stats rollbackSymStats

	if !m.convertDelegatesToRunCancel {
		violations = append(violations, "convertJob2RollbackJob in pkg/ddl/rollingback.go must delegate to runCancelStep so actionSpecs remains the single rollback dispatch source")
	}

	usedMultiStateAllow := make(map[string]bool, len(allow.multiStateCancelDirectly))
	usedRollbackCancelledAllow := make(map[string]bool, len(allow.rollbackEndsCancelled))
	usedAffinityAllow := make(map[string]bool, len(allow.affinityCreateExempt))
	forwardReachable := make(map[string]bool, len(m.funcs))

	for _, a := range m.actions {
		runReach := m.reachable(a.runFunc)
		cancelReach := m.reachable(a.cancelFunc)
		if len(runReach) == 0 {
			violations = append(violations, fmt.Sprintf("%s: runStep target %q not found in pkg/ddl", a.name, a.runFunc))
			continue
		}
		if len(cancelReach) == 0 {
			violations = append(violations, fmt.Sprintf("%s: cancelStep target %q not found in pkg/ddl", a.name, a.cancelFunc))
			continue
		}

		var writesIntermediate, runSetsRollingback, runChecksRollingback, runSetsRollbackDone, runCreatesAffinity bool
		for fnKey, fn := range runReach {
			forwardReachable[fnKey] = true
			writesIntermediate = writesIntermediate || fn.writesIntermediateState
			runSetsRollingback = runSetsRollingback || fn.setsRollingback
			runChecksRollingback = runChecksRollingback || fn.checksIsRollingback
			runSetsRollbackDone = runSetsRollbackDone || fn.setsRollbackDone
			runCreatesAffinity = runCreatesAffinity || fn.createsAffinityGroups
		}
		cancelSetsRollingback := false
		for _, fn := range cancelReach {
			cancelSetsRollingback = cancelSetsRollingback || fn.setsRollingback
		}

		// Invariant 1: Multi-state forward DDL must not use cancelDirectly.
		if writesIntermediate {
			stats.multiStateActions++
			if a.cancelKind == "cancelDirectly" {
				if _, ok := allow.multiStateCancelDirectly[a.name]; ok {
					usedMultiStateAllow[a.name] = true
				} else {
					violations = append(violations, fmt.Sprintf(
						"%s: runStep (%s) writes intermediate SchemaState(s) but actionSpecs uses cancelDirectly; wire a rollback handler or cancelAtStateNone/cancelAtStatePublic in pkg/ddl/action_spec.go",
						a.name, a.runFunc,
					))
				}
			}
		}

		// Invariant 2: Any action entering JobStateRollingback must handle
		// job.IsRollingback() in runStep and reach rollback completion.
		if cancelSetsRollingback || runSetsRollingback {
			stats.rollingbackActions++
			if !runChecksRollingback {
				violations = append(violations, fmt.Sprintf(
					"%s: sets model.JobStateRollingback (cancel=%s, run=%s) but runStep never checks job.IsRollingback()",
					a.name, a.cancelFunc, a.runFunc,
				))
			}
			if !runSetsRollbackDone {
				if _, ok := allow.rollbackEndsCancelled[a.name]; ok {
					usedRollbackCancelledAllow[a.name] = true
				} else {
					violations = append(violations, fmt.Sprintf(
						"%s: sets model.JobStateRollingback but runStep (%s) never reaches model.JobStateRollbackDone",
						a.name, a.runFunc,
					))
				}
			}
		}

		// Invariant 3: Actions creating PD affinity groups must clean them up
		// on cancellation in deleteAffinityGroupsOfCancelledJob.
		if runCreatesAffinity {
			stats.affinityActions++
			if !m.cancelAffinityHandledActions[a.name] {
				if _, ok := allow.affinityCreateExempt[a.name]; ok {
					usedAffinityAllow[a.name] = true
				} else {
					violations = append(violations, fmt.Sprintf(
						"%s: runStep (%s) creates PD affinity groups but is not handled in deleteAffinityGroupsOfCancelledJob (pkg/ddl/rollingback.go)",
						a.name, a.runFunc,
					))
				}
			}
		}
	}

	// Invariant 4: Forward-reachable rollback converters in rollingback.go that
	// persist metadata and enter JobStateRollingback must call
	// keepRollbackTransition so step_savepoint does not discard the transition.
	for _, fnKey := range m.rollingbackFileFuncNames {
		if !forwardReachable[fnKey] {
			continue
		}
		fn := m.funcs[fnKey]
		if fn.writesSchemaMeta && fn.setsRollingback {
			stats.forwardConverters++
			if !fn.callsKeepRollback {
				violations = append(violations, fmt.Sprintf(
					"%s in pkg/ddl/rollingback.go is reachable from a forward runStep, writes metadata, and sets JobStateRollingback without calling keepRollbackTransition",
					fnKey,
				))
			}
		}
	}

	violations = appendStaleAllowlistViolations(violations, "multiStateCancelDirectly", allow.multiStateCancelDirectly, usedMultiStateAllow)
	violations = appendStaleAllowlistViolations(violations, "rollbackEndsCancelled", allow.rollbackEndsCancelled, usedRollbackCancelledAllow)
	violations = appendStaleAllowlistViolations(violations, "affinityCreateExempt", allow.affinityCreateExempt, usedAffinityAllow)
	slices.Sort(violations)
	return violations, stats
}

func checkRuntimeRollbackSymmetry(specs *[256]actionSpec, nonRollbackableCancelDirectlyAllow map[model.ActionType]string) ([]string, runtimeRollbackSymStats) {
	var violations []string
	var stats runtimeRollbackSymStats
	allStates := []model.SchemaState{
		model.StateNone, model.StateDeleteOnly, model.StateWriteOnly,
		model.StateWriteReorganization, model.StateDeleteReorganization,
		model.StatePublic, model.StateReplicaOnly, model.StateGlobalTxnOnly,
		model.StatePendingReadOnly,
	}

	cancelDirectlyPC := reflect.ValueOf(cancelDirectly).Pointer()
	cancelAtNonePC := reflect.ValueOf(cancelAtStateNone).Pointer()
	cancelAtPublicPC := reflect.ValueOf(cancelAtStatePublic).Pointer()
	usedAllow := make(map[model.ActionType]bool, len(nonRollbackableCancelDirectlyAllow))

	for i := range specs {
		tp := model.ActionType(i)
		if !tp.IsActive() {
			continue
		}
		spec := specs[i]
		cancelPC := reflect.ValueOf(spec.cancelStep).Pointer()
		isTrivialCancel := cancelPC == cancelDirectlyPC || cancelPC == cancelAtNonePC || cancelPC == cancelAtPublicPC

		// Invariant 5: Reorg/backfill actions must declare a dedicated cancelStep
		// rollback handler and delete-range GC cleanup for JobStateRollbackDone.
		if (&model.Job{Type: tp, NeedReorg: true}).MayNeedReorg() || tp == model.ActionMultiSchemaChange {
			stats.reorgActions++
			if isTrivialCancel {
				violations = append(violations, fmt.Sprintf(
					"%s: MayNeedReorg action must declare a dedicated cancelStep rollback handler instead of cancelDirectly/cancelAtStateNone/cancelAtStatePublic", tp,
				))
			}
			if spec.gc == nil || spec.gc == noActionGC || spec.gc.needGC == nil || spec.gc.insertDelRange == nil || spec.gc.expectedDelRangeCnt == nil {
				violations = append(violations, fmt.Sprintf(
					"%s: MayNeedReorg action must declare complete delete-range actionGC in pkg/ddl/action_spec.go (cannot use noActionGC)", tp,
				))
			} else {
				rollbackDoneJob := &model.Job{Type: tp, State: model.JobStateRollbackDone, TableID: 1}
				if tp == model.ActionMultiSchemaChange {
					rollbackDoneJob.MultiSchemaInfo = &model.MultiSchemaInfo{
						SubJobs: []*model.SubJob{{Type: model.ActionAddIndex, State: model.JobStateRollbackDone}},
					}
				}
				if !spec.gc.needGC(rollbackDoneJob) {
					violations = append(violations, fmt.Sprintf(
						"%s: MayNeedReorg action must report needGC == true for JobStateRollbackDone so backfilled artifacts are cleaned up", tp,
					))
				}
			}
		}

		// Invariant 6: ActionTrait.IsRollbackable must agree with actionSpec.cancelStep.
		hasNonRollbackableState := false
		for _, st := range allStates {
			if !(&model.Job{Type: tp, SchemaState: st}).IsRollbackable() {
				hasNonRollbackableState = true
				break
			}
		}
		if hasNonRollbackableState {
			stats.nonRollbackableActions++
			if cancelPC == cancelDirectlyPC {
				if _, ok := nonRollbackableCancelDirectlyAllow[tp]; ok {
					usedAllow[tp] = true
				} else {
					violations = append(violations, fmt.Sprintf(
						"%s: ActionTrait.IsRollbackable rejects at least one SchemaState, so actionSpecs must not use cancelDirectly", tp,
					))
				}
			}
		}
		if cancelPC == cancelAtNonePC && !(&model.Job{Type: tp, SchemaState: model.StateNone}).IsRollbackable() {
			violations = append(violations, fmt.Sprintf("%s: cancelAtStateNone contradicts ActionTrait.IsRollbackable(StateNone) == false", tp))
		}
		if cancelPC == cancelAtPublicPC && !(&model.Job{Type: tp, SchemaState: model.StatePublic}).IsRollbackable() {
			violations = append(violations, fmt.Sprintf("%s: cancelAtStatePublic contradicts ActionTrait.IsRollbackable(StatePublic) == false", tp))
		}
	}

	violations = appendStaleAllowlistViolations(violations, "nonRollbackableCancelDirectlyAllow", nonRollbackableCancelDirectlyAllow, usedAllow)
	slices.Sort(violations)
	return violations, stats
}

func TestRollbackSymmetry(t *testing.T) {
	m := parseRollbackSymModel(t, ddlPackageSources)

	specs := getActionSpecs()
	activeCount := 0
	for i := range specs {
		if model.ActionType(i).IsActive() {
			activeCount++
		}
	}
	require.Equal(t, activeCount, len(m.actions), "AST extraction of buildActionSpecs must match active ActionType count")

	astViolations, astStats := checkRollbackSymmetry(m, defaultRollbackSymAllowlist)
	require.Emptyf(t, astViolations, "DDL rollback symmetry violations:\n%s", strings.Join(astViolations, "\n"))
	require.Positive(t, astStats.multiStateActions)
	require.Positive(t, astStats.rollingbackActions)
	require.Positive(t, astStats.affinityActions)
	require.GreaterOrEqual(t, astStats.forwardConverters, 4)

	runtimeAllow := map[model.ActionType]string{
		model.ActionFlashbackCluster: "finishFlashbackCluster restores PD/GC/sysvars; pre-existing cancelDirectly policy",
	}
	runtimeViolations, runtimeStats := checkRuntimeRollbackSymmetry(specs, runtimeAllow)
	require.Emptyf(t, runtimeViolations, "DDL runtime rollback symmetry violations:\n%s", strings.Join(runtimeViolations, "\n"))
	require.GreaterOrEqual(t, runtimeStats.reorgActions, 7)
	require.Positive(t, runtimeStats.nonRollbackableActions)
}

func TestRollbackSymmetryGuardDetectsViolations(t *testing.T) {
	t.Run("synthetic Go sources catch all AST invariants", func(t *testing.T) {
		fsys := fstest.MapFS{
			"action_spec.go": &fstest.MapFile{Data: []byte(`package ddl
func buildActionSpecs() *[256]actionSpec {
	return &[256]actionSpec{
		model.ActionBrokenMultiState: {
			runStep:    (*worker).onBrokenMultiState,
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionBrokenRollback: {
			runStep:    (*worker).onBrokenRollback,
			cancelStep: statelessStep(rollingbackBroken),
			gc:         noActionGC,
		},
		model.ActionBrokenConverter: {
			runStep:    (*worker).onBrokenConverter,
			cancelStep: statelessStep(convertBroken2Rollback),
			gc:         noActionGC,
		},
		model.ActionBrokenAffinity: {
			runStep:    statelessStep(onBrokenAffinity),
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionAlreadyClean: {
			runStep:    statelessStep(onAlreadyClean),
			cancelStep: cancelAtStatePublic,
			gc:         noActionGC,
		},
	}
}
`)},
			"rollingback.go": &fstest.MapFile{Data: []byte(`package ddl
func cancelDirectly() {}
func cancelAtStatePublic() {}
func convertJob2RollbackJob() {}
func deleteAffinityGroupsOfCancelledJob() {
	switch job.Type {
	case model.ActionCreateTable:
	}
}
func rollingbackBroken() { job.State = model.JobStateRollingback }
func convertBroken2Rollback() {
	updateVersionAndTableInfo()
	job.State = model.JobStateRollingback
}
`)},
			"handlers.go": &fstest.MapFile{Data: []byte(`package ddl
func (w *worker) onBrokenMultiState() { job.SchemaState = model.StateWriteOnly }
func (w *worker) onBrokenRollback() { job.SchemaState = model.StateDeleteOnly }
func (w *worker) onBrokenConverter() {
	if job.IsRollingback() {
		job.State = model.JobStateRollbackDone
		return
	}
	convertBroken2Rollback()
}
func onBrokenAffinity() { createTableAffinityGroupsInPD() }
func onAlreadyClean() { job.SchemaState = model.StateDeleteOnly }
`)},
		}

		m := parseRollbackSymModel(t, fsys)
		violations, _ := checkRollbackSymmetry(m, rollbackSymAllowlist{
			multiStateCancelDirectly: map[string]string{"ActionAlreadyClean": "stale"},
		})
		joined := strings.Join(violations, "\n")
		require.Contains(t, joined, "convertJob2RollbackJob in pkg/ddl/rollingback.go must delegate to runCancelStep")
		require.Contains(t, joined, "ActionBrokenMultiState: runStep (worker.onBrokenMultiState) writes intermediate SchemaState(s) but actionSpecs uses cancelDirectly")
		require.Contains(t, joined, "ActionBrokenRollback: sets model.JobStateRollingback")
		require.Contains(t, joined, "never checks job.IsRollingback()")
		require.Contains(t, joined, "never reaches model.JobStateRollbackDone")
		require.Contains(t, joined, "func:convertBroken2Rollback in pkg/ddl/rollingback.go is reachable from a forward runStep")
		require.Contains(t, joined, "keepRollbackTransition")
		require.Contains(t, joined, "ActionBrokenAffinity: runStep (func:onBrokenAffinity) creates PD affinity groups")
		require.Contains(t, joined, "stale allowlist entry multiStateCancelDirectly[ActionAlreadyClean]")
	})

	t.Run("runtime reorg, GC, IsRollbackable, and stale allowlist mutations", func(t *testing.T) {
		mutated := *getActionSpecs()
		mutated[model.ActionAddIndex].cancelStep = cancelDirectly
		mutated[model.ActionAddIndex].gc = noActionGC
		mutated[model.ActionCreateMaterializedView].gc = &actionGC{
			needGC:              func(*model.Job) bool { return false },
			insertDelRange:      insertCreateMaterializedViewDelRange,
			expectedDelRangeCnt: expectedCreateMaterializedViewDelRangeCnt,
		}
		mutated[model.ActionDropTable].cancelStep = cancelDirectly
		mutated[model.ActionFlashbackCluster].cancelStep = cancelAtStateNone

		violations, _ := checkRuntimeRollbackSymmetry(&mutated, map[model.ActionType]string{
			model.ActionFlashbackCluster: "now stale",
		})
		joined := strings.Join(violations, "\n")
		require.Contains(t, joined, "add index: MayNeedReorg action must declare a dedicated cancelStep rollback handler")
		require.Contains(t, joined, "add index: MayNeedReorg action must declare complete delete-range actionGC")
		require.Contains(t, joined, "create materialized view: MayNeedReorg action must report needGC == true for JobStateRollbackDone")
		require.Contains(t, joined, "drop table: ActionTrait.IsRollbackable rejects at least one SchemaState")
		require.Contains(t, joined, "stale allowlist entry nonRollbackableCancelDirectlyAllow[flashback cluster]")
	})
}
