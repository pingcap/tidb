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

package readerclose

import (
	"go/constant"
	"go/token"
	"go/types"
	"strings"

	"github.com/pingcap/tidb/build/linter/util"
	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/passes/buildssa"
	"golang.org/x/tools/go/ssa"
)

const (
	objectIOPkgPath = "github.com/pingcap/tidb/pkg/objstore/objectio"
	readerTypeName  = "Reader"
)

// Analyzer checks that every github.com/pingcap/tidb/pkg/objstore/objectio.Reader
// returned from a call (e.g., store.Open) is either closed or transferred out
// of the current function (returned or stored in escaping state).
var Analyzer = newAnalyzer()

func newAnalyzer() *analysis.Analyzer {
	return &analysis.Analyzer{
		Name:     "readerclose",
		Doc:      "Check that opened objstore objectio.Reader values are closed or transferred to caller",
		Requires: []*analysis.Analyzer{buildssa.Analyzer},
		Run:      run,
	}
}

func run(pass *analysis.Pass) (any, error) {
	ssaRes, ok := pass.ResultOf[buildssa.Analyzer].(*buildssa.SSA)
	if !ok {
		return nil, nil
	}

	// Build set of active filenames after SkipAnalyzerByConfig / SkipAnalyzer filtering.
	allowedFiles := make(map[string]struct{}, len(pass.Files))
	for _, f := range pass.Files {
		allowedFiles[pass.Fset.PositionFor(f.Pos(), false).Filename] = struct{}{}
	}

	seen := make(map[*ssa.Function]struct{}, len(ssaRes.SrcFuncs)+1)
	for _, fn := range ssaRes.SrcFuncs {
		if fn.Synthetic != "" || fn.Pos() == token.NoPos {
			continue
		}
		if _, ok := allowedFiles[pass.Fset.PositionFor(fn.Pos(), false).Filename]; !ok {
			continue
		}
		seen[fn] = struct{}{}
		analyzeFunc(pass, fn, allowedFiles)
	}
	// Also inspect the synthetic package initializer (package-level var initializers).
	if ssaRes.Pkg != nil {
		if initFn := ssaRes.Pkg.Func("init"); initFn != nil {
			if _, already := seen[initFn]; !already {
				analyzeFunc(pass, initFn, allowedFiles)
			}
		}
	}
	return nil, nil
}

func reportOpenedReader(pass *analysis.Pass, pos token.Pos, allowedFiles map[string]struct{}) {
	if pos == token.NoPos {
		return
	}
	if _, ok := allowedFiles[pass.Fset.PositionFor(pos, false).Filename]; !ok {
		return
	}
	pass.Reportf(
		pos,
		"opened objectio.Reader must be closed (e.g., via defer r.Close()) or returned/transferred",
	)
}

func analyzeFunc(pass *analysis.Pass, fn *ssa.Function, allowedFiles map[string]struct{}) {
	for _, block := range fn.Blocks {
		for _, instr := range block.Instrs {
			switch ins := instr.(type) {
			case *ssa.Defer:
				if signatureReturnsReader(ins.Call.Signature()) {
					reportOpenedReader(pass, ins.Pos(), allowedFiles)
				}
			case *ssa.Go:
				if signatureReturnsReader(ins.Call.Signature()) {
					reportOpenedReader(pass, ins.Pos(), allowedFiles)
				}
			case *ssa.Call:
				readers := extractOpenedReaders(ins)
				for _, readerVal := range readers {
					if readerVal == nil || !isHandled(readerVal, 0, true, nil) {
						reportOpenedReader(pass, ins.Pos(), allowedFiles)
						break
					}
				}
			}
		}
	}
}

func signatureReturnsReader(sig *types.Signature) bool {
	if sig == nil || sig.Results() == nil {
		return false
	}
	results := sig.Results()
	for i := range results.Len() {
		if isObjectIOReader(results.At(i).Type()) {
			return true
		}
	}
	return false
}

// extractOpenedReaders returns one entry per objectio.Reader result produced by
// call (directly or as elements of a tuple). A nil entry means that specific
// reader result was discarded by the caller (no *ssa.Extract referrer).
func extractOpenedReaders(call *ssa.Call) []ssa.Value {
	t := call.Type()
	if t == nil {
		return nil
	}
	if isObjectIOReader(t) {
		return []ssa.Value{call}
	}
	tuple, ok := t.(*types.Tuple)
	if !ok {
		return nil
	}
	var readerIndices []int
	for i := range tuple.Len() {
		if isObjectIOReader(tuple.At(i).Type()) {
			readerIndices = append(readerIndices, i)
		}
	}
	if len(readerIndices) == 0 {
		return nil
	}
	extracts := make(map[int]ssa.Value, len(readerIndices))
	if refs := call.Referrers(); refs != nil {
		for _, r := range *refs {
			if ext, ok := r.(*ssa.Extract); ok {
				extracts[ext.Index] = ext
			}
		}
	}
	res := make([]ssa.Value, 0, len(readerIndices))
	for _, idx := range readerIndices {
		res = append(res, extracts[idx])
	}
	return res
}

func isObjectIOReader(t types.Type) bool {
	if t == nil {
		return false
	}
	t = types.Unalias(t)
	named, ok := t.(*types.Named)
	if !ok {
		return false
	}
	obj := named.Obj()
	return obj != nil && obj.Pkg() != nil && obj.Pkg().Path() == objectIOPkgPath && obj.Name() == readerTypeName
}

const maxDepth = 4

// isHandled returns true if v (or a wrapper holding v) is closed, stored into
// escaping state, passed to a same-package function that closes/stores it, or
// (when allowReturn is true) returned to the caller.
// When inspecting a callee (depth > 0), onParamStore resolves stores into
// callee parameters against the caller's argument bindings.
func isHandled(start ssa.Value, depth int, allowReturn bool, onParamStore func(paramIdx int) bool) bool {
	if start == nil || depth > maxDepth {
		return false
	}

	visited := map[ssa.Value]bool{start: true}
	queue := []ssa.Value{start}

	enqueue := func(v ssa.Value) {
		if v != nil && !visited[v] {
			visited[v] = true
			queue = append(queue, v)
		}
	}

	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]

		refs := cur.Referrers()
		if refs == nil {
			continue
		}
		for _, instr := range *refs {
			switch ins := instr.(type) {
			case *ssa.Return:
				if allowReturn {
					return true
				}

			case *ssa.Send:
				// Ownership transferred over a channel.
				if ins.X == cur {
					return true
				}

			case *ssa.MapUpdate:
				if ins.Value == cur {
					if escapesContainer(ins.Map, visited, onParamStore) {
						return true
					}
					enqueueMapLookups(ins, enqueue)
					enqueue(ins.Map)
				}

			case *ssa.Store:
				if ins.Val != cur {
					continue
				}
				if addrEscapes(ins.Addr, visited, onParamStore) {
					return true
				}
				// If stored into a local variable or local struct/slice allocation,
				// continue tracking the base local container(s).
				enqueueLocalStoreTargets(ins.Addr, enqueue)

			case *ssa.ChangeInterface:
				enqueue(ins)
			case *ssa.MakeInterface:
				enqueue(ins)
			case *ssa.ChangeType:
				enqueue(ins)
			case *ssa.TypeAssert:
				if ins.CommaOk {
					if arefs := ins.Referrers(); arefs != nil {
						for _, ar := range *arefs {
							if ext, ok := ar.(*ssa.Extract); ok && ext.Index == 0 {
								enqueue(ext)
							}
						}
					}
				} else {
					enqueue(ins)
				}
			case *ssa.Phi:
				enqueue(ins)
			case *ssa.UnOp:
				// Loading back from a local pointer variable (e.g., *alloc).
				enqueue(ins)
			case *ssa.Field:
				enqueue(ins)
			case *ssa.FieldAddr:
				enqueue(ins)
			case *ssa.IndexAddr:
				enqueue(ins)
			case *ssa.Slice:
				enqueue(ins)

			case *ssa.MakeClosure:
				if closureMayBeCalled(ins) {
					for i, b := range ins.Bindings {
						if b != cur {
							continue
						}
						if fn, ok := ins.Fn.(*ssa.Function); ok && i < len(fn.FreeVars) {
							if isHandled(fn.FreeVars[i], depth+1, false, nil) {
								return true
							}
						}
					}
				}
				// Also trace the closure value itself in case it is returned or stored.
				enqueue(ins)

			case *ssa.Defer:
				if handleCallCommon(&ins.Call, cur, depth, visited, enqueue, onParamStore) {
					return true
				}

			case *ssa.Go:
				if handleCallCommon(&ins.Call, cur, depth, visited, enqueue, onParamStore) {
					return true
				}

			case *ssa.Call:
				if handleCallCommon(&ins.Call, cur, depth, visited, enqueue, onParamStore) {
					return true
				}
				// If cur is passed as an argument to a constructor/wrapper call (e.g.,
				// NewCompressedReader(r) or file.NewParquetReader(wrapper)), track
				// the returned value(s) that can carry ownership: if the wrapper itself
				// is closed/returned/stored, treat cur as handled; if the wrapper is
				// abandoned (like #70929), it will NOT be treated as handled.
				// For method calls where cur is the receiver (e.g., pr.NumRows(),
				// pr.MetaData()), only propagate if the return type itself has Close().
				if isMethodRecv(&ins.Call, cur) {
					enqueueCallResults(ins, enqueue, true, nil)
				} else if isPassedAsArg(&ins.Call, cur) {
					var allowedResults map[int]bool
					if callee := ins.Call.StaticCallee(); callee != nil && len(callee.Blocks) > 0 && depth < maxDepth {
						allowedResults = computeCalleeFlowResults(callee, &ins.Call, cur, depth+1)
					}
					enqueueCallResults(ins, enqueue, false, allowedResults)
				}
			}
		}
	}
	return false
}

// closureMayBeCalled checks whether closure c is invoked directly, deferred,
// launched in a goroutine, or passed as an argument to a call (e.g., eg.Go / terror.Call),
// following stores into local variables, slices, or struct fields.
func closureMayBeCalled(c ssa.Value) bool {
	visited := map[ssa.Value]bool{c: true}
	queue := []ssa.Value{c}
	enqueue := func(v ssa.Value) {
		if v != nil && !visited[v] {
			visited[v] = true
			queue = append(queue, v)
		}
	}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		refs := cur.Referrers()
		if refs == nil {
			continue
		}
		for _, instr := range *refs {
			switch ins := instr.(type) {
			case *ssa.Call, *ssa.Defer, *ssa.Go:
				return true
			case *ssa.Store:
				if ins.Val == cur {
					enqueueLocalStoreTargets(ins.Addr, enqueue)
				}
			case *ssa.UnOp:
				enqueue(ins)
			case *ssa.Phi:
				enqueue(ins)
			case *ssa.ChangeType:
				enqueue(ins)
			case *ssa.MakeInterface:
				enqueue(ins)
			case *ssa.FieldAddr:
				enqueue(ins)
			case *ssa.IndexAddr:
				enqueue(ins)
			case *ssa.Field:
				enqueue(ins)
			case *ssa.Slice:
				enqueue(ins)
			}
		}
	}
	return false
}

// enqueueMapLookups enqueues lookup results on store.Map matching store.Key (provided
// no intervening MapUpdate overwrites that key before the lookup), as well as
// value elements from range iterations over store.Map.
func enqueueMapLookups(store *ssa.MapUpdate, enqueue func(ssa.Value)) {
	m := store.Map
	storedKey := store.Key
	maps := []ssa.Value{m}
	if unop, ok := m.(*ssa.UnOp); ok && unop.Op == token.MUL {
		if alloc, ok := unop.X.(*ssa.Alloc); ok {
			if arefs := alloc.Referrers(); arefs != nil {
				for _, r := range *arefs {
					if load, ok := r.(*ssa.UnOp); ok && load.Op == token.MUL && load != m {
						maps = append(maps, load)
					}
				}
			}
		}
	}
	for _, mv := range maps {
		refs := mv.Referrers()
		if refs == nil {
			continue
		}
		for _, r := range *refs {
			switch ins := r.(type) {
			case *ssa.Lookup:
				if ins.X != mv || !mapKeysMatch(storedKey, ins.Index) {
					continue
				}
				if mapKeyOverwrittenBefore(store, ins, maps) {
					continue
				}
				if ins.CommaOk {
					if lrefs := ins.Referrers(); lrefs != nil {
						for _, lr := range *lrefs {
							if ext, ok := lr.(*ssa.Extract); ok && ext.Index == 0 {
								enqueue(ext)
							}
						}
					}
				} else {
					enqueue(ins)
				}
			case *ssa.Range:
				if ins.X != mv || mapKeyOverwrittenBefore(store, ins, maps) {
					continue
				}
				if rrefs := ins.Referrers(); rrefs != nil {
					for _, rr := range *rrefs {
						if next, ok := rr.(*ssa.Next); ok {
							if nrefs := next.Referrers(); nrefs != nil {
								for _, nr := range *nrefs {
									if ext, ok := nr.(*ssa.Extract); ok && ext.Index == 2 {
										enqueue(ext)
									}
								}
							}
						}
					}
				}
			}
		}
	}
}

func mapKeyOverwrittenBefore(store *ssa.MapUpdate, use ssa.Instruction, mapAliases []ssa.Value) bool {
	if store == nil || use == nil || store.Block() == nil || use.Block() == nil {
		return false
	}
	isAlias := func(v ssa.Value) bool {
		for _, m := range mapAliases {
			if m == v {
				return true
			}
		}
		return false
	}
	isOverwrite := func(instr ssa.Instruction) bool {
		upd, ok := instr.(*ssa.MapUpdate)
		return ok && upd != store && isAlias(upd.Map) && mapKeysMatch(store.Key, upd.Key)
	}

	// Scan instructions after store in store.Block().
	seenStore := false
	for _, instr := range store.Block().Instrs {
		if instr == store {
			seenStore = true
			continue
		}
		if !seenStore {
			continue
		}
		if instr == use {
			return false
		}
		if isOverwrite(instr) {
			return true
		}
	}

	// If use is in a different block, also reject if that block overwrites the same key before use.
	if use.Block() != store.Block() {
		for _, instr := range use.Block().Instrs {
			if instr == use {
				return false
			}
			if isOverwrite(instr) {
				return true
			}
		}
	}
	return false
}

func mapKeysMatch(a, b ssa.Value) bool {
	if a == nil || b == nil {
		return false
	}
	if a == b {
		return true
	}
	if ma, oka := a.(*ssa.MakeInterface); oka {
		if mb, okb := b.(*ssa.MakeInterface); okb {
			return types.Identical(ma.X.Type(), mb.X.Type()) && mapKeysMatch(ma.X, mb.X)
		}
	}
	ca, oka := a.(*ssa.Const)
	cb, okb := b.(*ssa.Const)
	if oka && okb && ca.Value != nil && cb.Value != nil && ca.Value.Kind() == cb.Value.Kind() {
		return constant.Compare(ca.Value, token.EQL, cb.Value)
	}
	return false
}

// computeCalleeFlowResults returns the set of return indices of callee that
// can carry cur (for any parameter receiving cur).
func computeCalleeFlowResults(callee *ssa.Function, common *ssa.CallCommon, cur ssa.Value, depth int) map[int]bool {
	allowed := make(map[int]bool)
	for i, arg := range common.Args {
		if arg == cur && i < len(callee.Params) {
			for idx := range paramFlowsToReturns(callee.Params[i], depth, nil) {
				allowed[idx] = true
			}
		}
	}
	return allowed
}

func paramFlowsToReturns(param *ssa.Parameter, depth int, onParamStore func(paramIdx int)) map[int]bool {
	flows := make(map[int]bool)
	if param == nil || depth > maxDepth {
		return flows
	}
	visited := map[ssa.Value]bool{param: true}
	queue := []ssa.Value{param}
	enqueue := func(v ssa.Value) {
		if v != nil && !visited[v] {
			visited[v] = true
			queue = append(queue, v)
		}
	}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		refs := cur.Referrers()
		if refs == nil {
			continue
		}
		for _, instr := range *refs {
			switch ins := instr.(type) {
			case *ssa.Return:
				for idx, res := range ins.Results {
					if res == cur {
						flows[idx] = true
					}
				}
			case *ssa.Store:
				if ins.Val == cur {
					if onParamStore != nil {
						if p := baseParam(ins.Addr); p != nil {
							onParamStore(paramIndex(p))
						}
					}
					enqueueLocalStoreTargets(ins.Addr, enqueue)
				}
			case *ssa.MapUpdate:
				if ins.Value == cur {
					if onParamStore != nil {
						if p := baseParam(ins.Map); p != nil {
							onParamStore(paramIndex(p))
						}
					}
					enqueueMapLookups(ins, enqueue)
					enqueue(ins.Map)
				}
			case *ssa.ChangeInterface:
				enqueue(ins)
			case *ssa.MakeInterface:
				enqueue(ins)
			case *ssa.ChangeType:
				enqueue(ins)
			case *ssa.TypeAssert:
				if ins.CommaOk {
					if arefs := ins.Referrers(); arefs != nil {
						for _, ar := range *arefs {
							if ext, ok := ar.(*ssa.Extract); ok && ext.Index == 0 {
								enqueue(ext)
							}
						}
					}
				} else {
					enqueue(ins)
				}
			case *ssa.Phi:
				enqueue(ins)
			case *ssa.UnOp:
				enqueue(ins)
			case *ssa.Field:
				enqueue(ins)
			case *ssa.FieldAddr:
				enqueue(ins)
			case *ssa.IndexAddr:
				enqueue(ins)
			case *ssa.Slice:
				enqueue(ins)
			case *ssa.MakeClosure:
				enqueue(ins)
			case *ssa.Call:
				if isMethodRecv(&ins.Call, cur) {
					enqueueCallResults(ins, enqueue, true, nil)
				} else if isPassedAsArg(&ins.Call, cur) {
					var subAllowed map[int]bool
					if callee := ins.Call.StaticCallee(); callee != nil && len(callee.Blocks) > 0 && depth < maxDepth {
						subAllowed = make(map[int]bool)
						for i, arg := range ins.Call.Args {
							if arg == cur && i < len(callee.Params) {
								subFlows := paramFlowsToReturns(callee.Params[i], depth+1, func(destParamIdx int) {
									if destParamIdx >= 0 && destParamIdx < len(ins.Call.Args) {
										dest := ins.Call.Args[destParamIdx]
										if onParamStore != nil {
											if p := baseParam(dest); p != nil {
												onParamStore(paramIndex(p))
											}
										}
										enqueueLocalStoreTargets(dest, enqueue)
									}
								})
								for idx := range subFlows {
									subAllowed[idx] = true
								}
							}
						}
					}
					enqueueCallResults(ins, enqueue, false, subAllowed)
				}
			}
		}
	}
	return flows
}

func baseParam(v ssa.Value) *ssa.Parameter {
	cur := v
	for cur != nil {
		switch x := cur.(type) {
		case *ssa.Parameter:
			return x
		case *ssa.FieldAddr:
			cur = x.X
		case *ssa.IndexAddr:
			cur = x.X
		case *ssa.Slice:
			cur = x.X
		case *ssa.UnOp:
			cur = x.X
		case *ssa.Field:
			cur = x.X
		default:
			return nil
		}
	}
	return nil
}

func isMethodRecv(common *ssa.CallCommon, cur ssa.Value) bool {
	if common.IsInvoke() {
		return common.Value == cur
	}
	callee := common.StaticCallee()
	if callee != nil && callee.Signature.Recv() != nil && len(common.Args) > 0 && common.Args[0] == cur {
		return true
	}
	return false
}

func isPassedAsArg(common *ssa.CallCommon, cur ssa.Value) bool {
	start := 0
	if !common.IsInvoke() {
		if callee := common.StaticCallee(); callee != nil && callee.Signature.Recv() != nil {
			start = 1
		}
	}
	for _, arg := range common.Args[start:] {
		if arg == cur {
			return true
		}
	}
	return false
}

func enqueueCallResults(call *ssa.Call, enqueue func(ssa.Value), requireCloser bool, allowedIndices map[int]bool) {
	if call.Type() == nil {
		return
	}
	shouldTrack := func(t types.Type, idx int) bool {
		if allowedIndices != nil && !allowedIndices[idx] {
			return false
		}
		if requireCloser {
			return hasCloseMethod(t)
		}
		return canHoldResource(t)
	}
	if _, isTuple := call.Type().(*types.Tuple); !isTuple {
		if shouldTrack(call.Type(), 0) {
			enqueue(call)
		}
		return
	}
	if refs := call.Referrers(); refs != nil {
		for _, r := range *refs {
			if ext, ok := r.(*ssa.Extract); ok {
				if shouldTrack(ext.Type(), ext.Index) {
					enqueue(ext)
				}
			}
		}
	}
}

func hasCloseMethod(t types.Type) bool {
	if t == nil {
		return false
	}
	mset := types.NewMethodSet(t)
	if mset.Lookup(nil, "Close") != nil {
		return true
	}
	if _, isPtr := t.(*types.Pointer); !isPtr {
		if types.NewMethodSet(types.NewPointer(t)).Lookup(nil, "Close") != nil {
			return true
		}
	}
	return false
}

func canHoldResource(t types.Type) bool {
	if t == nil || isErrorType(t) {
		return false
	}
	u := t.Underlying()
	switch x := u.(type) {
	case *types.Basic:
		return false
	case *types.Slice:
		// Ignore []byte (e.g., io.ReadAll(r)).
		if b, ok := x.Elem().Underlying().(*types.Basic); ok && b.Kind() == types.Byte {
			return false
		}
		return true
	case *types.Pointer:
		if _, isBasic := x.Elem().Underlying().(*types.Basic); isBasic {
			return false
		}
		return true
	case *types.Struct, *types.Interface, *types.Map, *types.Chan, *types.Signature:
		return true
	default:
		return false
	}
}

func isErrorType(t types.Type) bool {
	if t == nil {
		return false
	}
	return t.String() == "error"
}

func handleCallCommon(
	common *ssa.CallCommon,
	cur ssa.Value,
	depth int,
	visited map[ssa.Value]bool,
	enqueue func(ssa.Value),
	onParamStore func(paramIdx int) bool,
) bool {
	if common.IsInvoke() {
		if common.Value == cur && common.Method != nil && common.Method.Name() == "Close" {
			return true
		}
		if common.Method != nil && isExternalClosingFuncName(common.Method.Name()) && isPassedAsArg(common, cur) {
			return true
		}
		return false
	}

	// Direct function/method call.
	callee := common.StaticCallee()
	if callee == nil {
		// Builtin (e.g. append(readers, r)).
		if builtin, ok := common.Value.(*ssa.Builtin); ok && builtin.Name() == "append" {
			return false // result is tracked via enqueueCallResults
		}
		return false
	}

	// Direct call to Close() method on cur.
	if callee.Name() == "Close" && len(common.Args) >= 1 && common.Args[0] == cur {
		return true
	}

	// Prefer inspecting the callee's SSA body when available instead of guessing by name.
	if len(callee.Blocks) > 0 {
		if depth < maxDepth {
			callerParamStore := func(paramIdx int) bool {
				if paramIdx < 0 || paramIdx >= len(common.Args) {
					return false
				}
				dest := common.Args[paramIdx]
				if addrEscapes(dest, visited, onParamStore) {
					return true
				}
				enqueueLocalStoreTargets(dest, enqueue)
				return false
			}
			for i, arg := range common.Args {
				if arg == cur && i < len(callee.Params) {
					if isHandled(callee.Params[i], depth+1, false, callerParamStore) {
						return true
					}
				}
			}
		}
		return false
	}

	// Body is unavailable (external package): only accept explicit close helpers.
	if isExternalClosingFuncName(callee.Name()) && isPassedAsArg(common, cur) {
		return true
	}
	return false
}

// isExternalClosingFuncName matches external helper names that explicitly
// indicate closing (e.g., Close, CloseReader, MustClose, SafeClose), avoiding
// unrelated words like "enclose".
func isExternalClosingFuncName(name string) bool {
	return name == "Close" ||
		name == "close" ||
		strings.HasPrefix(name, "Close") ||
		strings.HasSuffix(name, "Close")
}

func paramIndex(p *ssa.Parameter) int {
	if p == nil || p.Parent() == nil {
		return -1
	}
	for i, param := range p.Parent().Params {
		if param == p {
			return i
		}
	}
	return -1
}

// addrEscapes checks whether storing into addr transfers ownership out of the
// current function (e.g., into a parameter's struct field, a global, or a slice/map
// owned by a parameter/global).
func addrEscapes(addr ssa.Value, visited map[ssa.Value]bool, onParamStore func(paramIdx int) bool) bool {
	cur := addr
	for cur != nil {
		switch x := cur.(type) {
		case *ssa.Global:
			return true
		case *ssa.Parameter:
			if onParamStore != nil {
				return onParamStore(paramIndex(x))
			}
			return true
		case *ssa.FreeVar:
			return true
		case *ssa.FieldAddr:
			cur = x.X
		case *ssa.IndexAddr:
			cur = x.X
		case *ssa.Slice:
			cur = x.X
		case *ssa.Alloc, *ssa.MakeSlice:
			// Local stack/heap or slice alloc does not escape by itself unless the
			// container value itself is returned/stored elsewhere.
			return false
		case *ssa.UnOp:
			cur = x.X
		default:
			// Address derived from a call result or external pointer.
			return !visited[cur]
		}
	}
	return false
}

func escapesContainer(c ssa.Value, visited map[ssa.Value]bool, onParamStore func(paramIdx int) bool) bool {
	switch x := c.(type) {
	case *ssa.Global, *ssa.FreeVar:
		return true
	case *ssa.Parameter:
		if onParamStore != nil {
			return onParamStore(paramIndex(x))
		}
		return true
	case *ssa.MakeMap:
		return false
	case *ssa.UnOp:
		return addrEscapes(x.X, visited, onParamStore)
	case *ssa.Field:
		return escapesContainer(x.X, visited, onParamStore)
	default:
		return false
	}
}

func enqueueLocalStoreTargets(addr ssa.Value, enqueue func(ssa.Value)) {
	cur := addr
	for cur != nil {
		switch x := cur.(type) {
		case *ssa.Alloc, *ssa.MakeSlice:
			enqueue(x)
			return
		case *ssa.Slice:
			enqueue(x)
			cur = x.X
		case *ssa.FieldAddr:
			cur = x.X
		case *ssa.IndexAddr:
			cur = x.X
		case *ssa.UnOp:
			cur = x.X
		default:
			return
		}
	}
}

func init() {
	util.SkipAnalyzerByConfig(Analyzer)
	util.SkipAnalyzer(Analyzer)
}
