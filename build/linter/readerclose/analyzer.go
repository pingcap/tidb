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
					if readerVal == nil {
						reportOpenedReader(pass, ins.Pos(), allowedFiles)
						break
					}
					if borrowedFromHandledInput(ins, readerVal) {
						continue
					}
					if !isHandled(readerVal, 0, true, nil) {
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

// borrowedFromHandledInput reports whether readerVal is returned unchanged from
// a same-package helper's input parameter whose caller argument is already handled.
func borrowedFromHandledInput(call *ssa.Call, readerVal ssa.Value) bool {
	callee := call.Call.StaticCallee()
	if callee == nil || len(callee.Blocks) == 0 {
		return false
	}
	resIdx := 0
	if ext, ok := readerVal.(*ssa.Extract); ok {
		resIdx = ext.Index
	}
	paramIdx, ok := returnedUnchangedParam(callee, resIdx)
	if !ok || paramIdx < 0 || paramIdx >= len(call.Call.Args) {
		return false
	}
	return isHandled(call.Call.Args[paramIdx], 0, true, nil)
}

type unchangedParamRes struct {
	param *ssa.Parameter
	isNil bool
	ok    bool
}

func returnedUnchangedParam(fn *ssa.Function, resIdx int) (int, bool) {
	var matched *ssa.Parameter
	seenReturn := false
	memo := map[ssa.Value]unchangedParamRes{}
	for _, block := range fn.Blocks {
		for _, instr := range block.Instrs {
			ret, ok := instr.(*ssa.Return)
			if !ok {
				continue
			}
			seenReturn = true
			if resIdx >= len(ret.Results) {
				return -1, false
			}
			res, _ := resolveUnchangedParam(ret.Results[resIdx], map[ssa.Value]bool{}, memo)
			if !res.ok {
				return -1, false
			}
			if res.isNil {
				continue
			}
			if matched == nil {
				matched = res.param
			} else if matched != res.param {
				return -1, false
			}
		}
	}
	if !seenReturn || matched == nil {
		return -1, false
	}
	idx := paramIndex(matched)
	return idx, idx >= 0
}

func resolveUnchangedParam(v ssa.Value, onPath map[ssa.Value]bool, memo map[ssa.Value]unchangedParamRes) (unchangedParamRes, bool) {
	if v == nil {
		return unchangedParamRes{}, false
	}
	if onPath[v] {
		return unchangedParamRes{}, true
	}
	if cached, ok := memo[v]; ok {
		return cached, false
	}
	onPath[v] = true
	defer delete(onPath, v)
	var res unchangedParamRes
	var hitCycle bool
	switch x := v.(type) {
	case *ssa.Parameter:
		res = unchangedParamRes{param: x, ok: true}
	case *ssa.Const:
		res = unchangedParamRes{isNil: x.IsNil(), ok: x.IsNil()}
	case *ssa.ChangeInterface:
		res, hitCycle = resolveUnchangedParam(x.X, onPath, memo)
	case *ssa.ChangeType:
		res, hitCycle = resolveUnchangedParam(x.X, onPath, memo)
	case *ssa.Phi:
		var matched *ssa.Parameter
		allOK := true
		for _, edge := range x.Edges {
			edgeRes, cyc := resolveUnchangedParam(edge, onPath, memo)
			if cyc {
				hitCycle = true
			}
			if !edgeRes.ok {
				allOK = false
				break
			}
			if edgeRes.isNil {
				continue
			}
			if matched == nil {
				matched = edgeRes.param
			} else if matched != edgeRes.param {
				allOK = false
				break
			}
		}
		if allOK {
			if matched == nil {
				res = unchangedParamRes{isNil: true, ok: true}
			} else {
				res = unchangedParamRes{param: matched, ok: true}
			}
		}
	}
	if !hitCycle {
		memo[v] = res
	}
	return res, hitCycle
}

const maxDepth = 4

// isHandled returns true if v (or a wrapper holding v) is closed, stored into
// escaping state, passed to a same-package function that closes/stores it, or
// (when allowReturn is true) returned to the caller.
// When inspecting a callee (depth > 0), onParamStore resolves stores into
// callee parameters (and optional struct field index, or -1 for whole/non-field)
// against the caller's argument bindings.
func isHandled(start ssa.Value, depth int, allowReturn bool, onParamStore func(paramIdx, fieldIdx int) bool) bool {
	if start == nil || depth > maxDepth {
		return false
	}

	visited := map[ssa.Value]bool{start: true}
	unrestricted := map[ssa.Value]bool{start: true}
	restrictedFields := map[ssa.Value]map[int]bool{}
	restrictedIndices := map[ssa.Value]map[int64]bool{}
	queue := []ssa.Value{start}

	enqueue := func(v ssa.Value) {
		if v == nil {
			return
		}
		if !unrestricted[v] {
			unrestricted[v] = true
			visited[v] = true
			queue = append(queue, v)
		}
	}
	enqueueField := func(v ssa.Value, fieldIdx int) {
		if v == nil {
			return
		}
		if fieldIdx < 0 {
			enqueue(v)
			return
		}
		if unrestricted[v] {
			return
		}
		if restrictedFields[v] == nil {
			restrictedFields[v] = map[int]bool{}
		}
		if !restrictedFields[v][fieldIdx] {
			restrictedFields[v][fieldIdx] = true
			visited[v] = true
			queue = append(queue, v)
		}
	}
	enqueueIndex := func(v ssa.Value, elemIdx int64) {
		if v == nil {
			return
		}
		if unrestricted[v] {
			return
		}
		if restrictedIndices[v] == nil {
			restrictedIndices[v] = map[int64]bool{}
		}
		if !restrictedIndices[v][elemIdx] {
			restrictedIndices[v][elemIdx] = true
			visited[v] = true
			queue = append(queue, v)
		}
	}
	fieldAllowed := func(v ssa.Value, fieldIdx int) bool {
		if unrestricted[v] {
			return true
		}
		return restrictedFields[v][fieldIdx]
	}
	indexAllowed := func(v ssa.Value, idxVal ssa.Value) bool {
		if unrestricted[v] || len(restrictedIndices[v]) == 0 {
			return true
		}
		if k, ok := constIntVal(idxVal); ok {
			return restrictedIndices[v][k]
		}
		return true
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
				// continue tracking the base local container(s) with field precision.
				if alloc, ok := ins.Addr.(*ssa.Alloc); ok && !unrestricted[cur] {
					for f := range restrictedFields[cur] {
						enqueueField(alloc, f)
					}
					for idx := range restrictedIndices[cur] {
						enqueueIndex(alloc, idx)
					}
				} else {
					enqueueLocalStoreTargets(ins.Addr, enqueue, enqueueField, enqueueIndex)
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
				if unrestricted[cur] {
					enqueue(ins)
				} else {
					for f := range restrictedFields[cur] {
						enqueueField(ins, f)
					}
					for idx := range restrictedIndices[cur] {
						enqueueIndex(ins, idx)
					}
				}
			case *ssa.UnOp:
				// Loading back from a local pointer variable (e.g., *alloc).
				if unrestricted[cur] {
					enqueue(ins)
				} else {
					for f := range restrictedFields[cur] {
						enqueueField(ins, f)
					}
					for idx := range restrictedIndices[cur] {
						enqueueIndex(ins, idx)
					}
				}
			case *ssa.Field:
				if fieldAllowed(cur, ins.Field) {
					enqueue(ins)
				}
			case *ssa.FieldAddr:
				if fieldAllowed(cur, ins.Field) {
					enqueue(ins)
				}
			case *ssa.IndexAddr:
				if indexAllowed(cur, ins.Index) {
					enqueue(ins)
				}
			case *ssa.Slice:
				if unrestricted[cur] || len(restrictedIndices[cur]) == 0 {
					enqueue(ins)
				} else if off, ok := sliceLowOffset(ins.Low); ok {
					if off >= 0 {
						for idx := range restrictedIndices[cur] {
							if idx >= off {
								enqueueIndex(ins, idx-off)
							}
						}
					}
				} else {
					enqueue(ins)
				}

			case *ssa.MakeClosure:
				if closureMayBeCalled(ins, depth) {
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
				if handleCallCommon(&ins.Call, cur, depth, visited, enqueue, enqueueField, onParamStore) {
					return true
				}

			case *ssa.Go:
				if handleCallCommon(&ins.Call, cur, depth, visited, enqueue, enqueueField, onParamStore) {
					return true
				}

			case *ssa.Call:
				if handleCallCommon(&ins.Call, cur, depth, visited, enqueue, enqueueField, onParamStore) {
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
// following stores into local variables, slices, or matching struct fields/indices
// (including across same-package helper calls that receive the container).
func closureMayBeCalled(c ssa.Value, depth int) bool {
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
				if ins.Val != cur {
					continue
				}
				enqueueMatchingClosureSlot(ins, depth, enqueue)
			case *ssa.UnOp:
				enqueue(ins)
			case *ssa.Phi:
				enqueue(ins)
			case *ssa.ChangeType:
				enqueue(ins)
			case *ssa.MakeInterface:
				enqueue(ins)
			}
		}
	}
	return false
}

// enqueueMatchingClosureSlot follows only the matching struct field or slice/array
// element slot when a closure is stored into a local container, rejecting reads
// that occur before the store or after an intervening overwrite of the same slot.
func enqueueMatchingClosureSlot(origStore *ssa.Store, depth int, enqueue func(ssa.Value)) {
	switch a := origStore.Addr.(type) {
	case *ssa.Alloc:
		isInvalid := func(read ssa.Instruction) bool {
			isOverwrite := func(instr ssa.Instruction) bool {
				st, ok := instr.(*ssa.Store)
				return ok && st != origStore && st.Addr == a && !valueMustEqual(st.Val, origStore.Val, map[ssa.Value]bool{})
			}
			if _, isDefer := read.(*ssa.Defer); isDefer {
				return useInvalidatedBeforeDeferRun(origStore, read, isOverwrite)
			}
			return useInvalidatedByStoreOrder(origStore, read, isOverwrite)
		}
		enqueueValidAddrLoads(a, depth, isInvalid, enqueue)
	case *ssa.FieldAddr:
		enqueueStructFieldReads(a.X, a.Field, origStore, nil, depth, enqueue, map[ssa.Value]int{})
	case *ssa.IndexAddr:
		enqueueSliceIndexReads(a.X, a.Index, origStore, nil, depth, enqueue, map[ssa.Value]int{})
	}
}

func callCommonOf(instr ssa.Instruction) *ssa.CallCommon {
	switch ins := instr.(type) {
	case *ssa.Call:
		return &ins.Call
	case *ssa.Defer:
		return &ins.Call
	case *ssa.Go:
		return &ins.Call
	default:
		return nil
	}
}

func constIntVal(v ssa.Value) (int64, bool) {
	c, ok := v.(*ssa.Const)
	if !ok || c.Value == nil || c.Value.Kind() != constant.Int {
		return 0, false
	}
	return c.Int64(), true
}

func sliceLowOffset(low ssa.Value) (int64, bool) {
	if low == nil {
		return 0, true
	}
	return constIntVal(low)
}

func isZeroOffset(low ssa.Value) bool {
	off, ok := sliceLowOffset(low)
	return ok && off == 0
}

func structSlotOverwritten(base ssa.Value, field int, origStore, readInstr ssa.Instruction) bool {
	if readInstr == nil {
		return false
	}
	if origStore != nil && origStore.Parent() != readInstr.Parent() {
		return false
	}
	isOverwrite := func(instr ssa.Instruction) bool {
		st, ok := instr.(*ssa.Store)
		if !ok || st == origStore {
			return false
		}
		if st.Addr == base {
			return true
		}
		if fa, ok := st.Addr.(*ssa.FieldAddr); ok && fa.X == base && fa.Field == field {
			return true
		}
		return false
	}
	if _, isDefer := readInstr.(*ssa.Defer); isDefer {
		return useInvalidatedBeforeDeferRun(origStore, readInstr, isOverwrite)
	}
	return useInvalidatedByStoreOrder(origStore, readInstr, isOverwrite)
}

func sliceSlotOverwritten(containers []ssa.Value, idx ssa.Value, origStore, readInstr ssa.Instruction) bool {
	if readInstr == nil {
		return false
	}
	if origStore != nil && origStore.Parent() != readInstr.Parent() {
		return false
	}
	inContainers := func(v ssa.Value) bool {
		for _, c := range containers {
			if c == v {
				return true
			}
		}
		return false
	}
	isOverwrite := func(instr ssa.Instruction) bool {
		st, ok := instr.(*ssa.Store)
		if !ok || st == origStore {
			return false
		}
		if ia, ok := st.Addr.(*ssa.IndexAddr); ok && inContainers(ia.X) && mapKeysMatch(idx, ia.Index) {
			return true
		}
		return false
	}
	if _, isDefer := readInstr.(*ssa.Defer); isDefer {
		return useInvalidatedBeforeDeferRun(origStore, readInstr, isOverwrite)
	}
	return useInvalidatedByStoreOrder(origStore, readInstr, isOverwrite)
}

// useInvalidatedBeforeDeferRun checks both registration-time invalidation (e.g.,
// overwritten before defer) and exit-time invalidation (overwritten between defer
// registration and a reachable Return, where the deferred helper actually executes).
func useInvalidatedBeforeDeferRun(origStore, deferInstr ssa.Instruction, isOverwrite func(ssa.Instruction) bool) bool {
	if useInvalidatedByStoreOrder(origStore, deferInstr, isOverwrite) {
		return true
	}
	fn := deferInstr.Parent()
	if fn == nil {
		return false
	}
	for _, b := range fn.Blocks {
		for _, instr := range b.Instrs {
			switch instr.(type) {
			case *ssa.Return, *ssa.Panic:
			default:
				continue
			}
			// Only check exits reachable from deferInstr.
			if useInvalidatedByStoreOrder(deferInstr, instr, func(ssa.Instruction) bool { return false }) {
				continue
			}
			if useInvalidatedByStoreOrder(origStore, instr, isOverwrite) {
				return true
			}
		}
	}
	return false
}

func valueMayAlias(v, target ssa.Value, seen map[ssa.Value]bool) bool {
	if v == nil || target == nil || seen[v] {
		return false
	}
	if v == target {
		return true
	}
	seen[v] = true
	switch x := v.(type) {
	case *ssa.ChangeType:
		return valueMayAlias(x.X, target, seen)
	case *ssa.Phi:
		for _, e := range x.Edges {
			if valueMayAlias(e, target, seen) {
				return true
			}
		}
	}
	return false
}

// valueMustEqual reports whether every runtime value of v is proven to equal
// target (requiring all edges of a Phi to match rather than any single edge).
func valueMustEqual(v, target ssa.Value, onPath map[ssa.Value]bool) bool {
	if v == nil || target == nil {
		return false
	}
	if v == target {
		return true
	}
	if onPath[v] {
		return false
	}
	onPath[v] = true
	defer delete(onPath, v)
	switch x := v.(type) {
	case *ssa.ChangeType:
		return valueMustEqual(x.X, target, onPath)
	case *ssa.Phi:
		if len(x.Edges) == 0 {
			return false
		}
		for _, e := range x.Edges {
			if !valueMustEqual(e, target, onPath) {
				return false
			}
		}
		return true
	}
	return false
}

func sameSlotPointerLoad(a, b ssa.Value) bool {
	if valueMayAlias(a, b, map[ssa.Value]bool{}) {
		return true
	}
	ua, oka := a.(*ssa.UnOp)
	ub, okb := b.(*ssa.UnOp)
	if !oka || !okb || ua.Op != token.MUL || ub.Op != token.MUL {
		return false
	}
	var isSlotReassign func(ssa.Instruction) bool
	switch xa := ua.X.(type) {
	case *ssa.FieldAddr:
		xb, ok := ub.X.(*ssa.FieldAddr)
		if !ok || xa.Field != xb.Field || !valueMayAlias(xa.X, xb.X, map[ssa.Value]bool{}) {
			return false
		}
		isSlotReassign = func(instr ssa.Instruction) bool {
			st, ok := instr.(*ssa.Store)
			if !ok {
				return false
			}
			if valueMustEqual(st.Val, a, map[ssa.Value]bool{}) || valueMustEqual(st.Val, b, map[ssa.Value]bool{}) {
				return false
			}
			if valueMayAlias(st.Addr, xa.X, map[ssa.Value]bool{}) {
				return true
			}
			fa, ok := st.Addr.(*ssa.FieldAddr)
			return ok && fa.Field == xa.Field && valueMayAlias(fa.X, xa.X, map[ssa.Value]bool{})
		}
	case *ssa.IndexAddr:
		xb, ok := ub.X.(*ssa.IndexAddr)
		if !ok || !valueMayAlias(xa.X, xb.X, map[ssa.Value]bool{}) || !mapKeysMatch(xa.Index, xb.Index) {
			return false
		}
		isSlotReassign = func(instr ssa.Instruction) bool {
			st, ok := instr.(*ssa.Store)
			if !ok {
				return false
			}
			if valueMustEqual(st.Val, a, map[ssa.Value]bool{}) || valueMustEqual(st.Val, b, map[ssa.Value]bool{}) {
				return false
			}
			ia, ok := st.Addr.(*ssa.IndexAddr)
			return ok && valueMayAlias(ia.X, xa.X, map[ssa.Value]bool{}) && mapKeysMatch(ia.Index, xa.Index)
		}
	default:
		return false
	}
	// If the pointer slot itself is reassigned between the two loads (e.g., saved := p.addr;
	// p.addr = &noop; *p.addr = ...), the two loads do not necessarily point to the same callback.
	if ua.Parent() == ub.Parent() {
		if !useInvalidatedByStoreOrder(ua, ub, func(ssa.Instruction) bool { return false }) &&
			useInvalidatedByStoreOrder(ua, ub, isSlotReassign) {
			return false
		}
		if !useInvalidatedByStoreOrder(ub, ua, func(ssa.Instruction) bool { return false }) &&
			useInvalidatedByStoreOrder(ub, ua, isSlotReassign) {
			return false
		}
	}
	return true
}

// helperOverwritesParamSlot reports whether fn may modify *param, recursively
// inspecting same-package callees up to maxDepth (including tracking pointer
// aliases returned by nested read-only calls) and conservatively returning true
// when a callee body is unavailable or param escapes via store/send/closure.
func helperOverwritesParamSlot(fn *ssa.Function, param *ssa.Parameter, depth int) bool {
	if fn == nil || param == nil {
		return false
	}
	aliases := map[ssa.Value]bool{param: true}
	queue := []ssa.Value{param}
	addAlias := func(v ssa.Value) {
		if v != nil && !aliases[v] {
			aliases[v] = true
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
		for _, r := range *refs {
			switch ins := r.(type) {
			case *ssa.Phi:
				addAlias(ins)
			case *ssa.ChangeType:
				addAlias(ins)
			case *ssa.Store:
				if ins.Addr == cur || ins.Val == cur {
					return true
				}
			case *ssa.Send:
				if ins.X == cur {
					return true
				}
			case *ssa.MapUpdate:
				if ins.Value == cur {
					return true
				}
			case *ssa.MakeClosure:
				for _, bind := range ins.Bindings {
					if bind == cur {
						return true
					}
				}
			case *ssa.Call, *ssa.Defer, *ssa.Go:
				common := callCommonOf(ins)
				if common.Value == cur {
					return true
				}
				callee := common.StaticCallee()
				for i, arg := range common.Args {
					if arg != cur {
						continue
					}
					if callee == nil || len(callee.Blocks) == 0 || depth >= maxDepth || i >= len(callee.Params) {
						return true
					}
					if helperOverwritesParamSlot(callee, callee.Params[i], depth+1) {
						return true
					}
					// Only track call results that can actually carry/alias the input parameter.
					if callIns, ok := ins.(*ssa.Call); ok && callIns.Type() != nil {
						flows := paramFlowsToReturns(callee.Params[i], depth+1, nil)
						if _, isTuple := callIns.Type().(*types.Tuple); !isTuple {
							if flows[0] && canHoldResource(callIns.Type()) {
								addAlias(callIns)
							}
						} else if crefs := callIns.Referrers(); crefs != nil {
							for _, cr := range *crefs {
								if ext, ok := cr.(*ssa.Extract); ok && flows[ext.Index] && canHoldResource(ext.Type()) {
									addAlias(ext)
								}
							}
						}
					}
				}
			}
		}
	}
	return false
}

// enqueueValidAddrLoads follows local aliases of a callback address (FieldAddr/IndexAddr)
// and same-package helper pointer parameters, checking ordering/overwrites on the actual
// value loads (*ssa.UnOp MUL) rather than address creation or inert address passing.
func enqueueValidAddrLoads(addr ssa.Value, depth int, isInvalid func(ssa.Instruction) bool, enqueue func(ssa.Value)) {
	type workItem struct {
		val       ssa.Value
		depth     int
		isInvalid func(ssa.Instruction) bool
	}
	bestDepth := map[ssa.Value]int{addr: depth}
	queue := []workItem{{val: addr, depth: depth, isInvalid: isInvalid}}

	push := func(v ssa.Value, d int, inv func(ssa.Instruction) bool) {
		if v == nil {
			return
		}
		if prev, ok := bestDepth[v]; ok && prev <= d {
			return
		}
		bestDepth[v] = d
		queue = append(queue, workItem{val: v, depth: d, isInvalid: inv})
	}

	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		refs := cur.val.Referrers()
		if refs == nil {
			continue
		}
		for _, r := range *refs {
			switch x := r.(type) {
			case *ssa.Phi:
				push(x, cur.depth, cur.isInvalid)
			case *ssa.ChangeType:
				push(x, cur.depth, cur.isInvalid)
			case *ssa.Store:
				// Storing the pointer itself into a local variable or aggregate slot
				// (e.g., var p *func(); p = &c.fn, or p := struct{ addr *func() }{addr: &c.fn}).
				if x.Val != cur.val {
					continue
				}
				switch dst := x.Addr.(type) {
				case *ssa.Alloc:
					if arefs := dst.Referrers(); arefs != nil {
						for _, ar := range *arefs {
							loadPtr, ok := ar.(*ssa.UnOp)
							if !ok || loadPtr.Op != token.MUL || loadPtr.X != dst {
								continue
							}
							if useInvalidatedByStoreOrder(x, loadPtr, func(instr ssa.Instruction) bool {
								st, ok := instr.(*ssa.Store)
								return ok && st != x && st.Addr == dst
							}) {
								continue
							}
							push(loadPtr, cur.depth, cur.isInvalid)
						}
					}
				case *ssa.FieldAddr:
					if cur.depth < maxDepth {
						enqueueStructFieldReads(dst.X, dst.Field, x, cur.isInvalid, cur.depth+1, func(ptrLoad ssa.Value) {
							inv := cur.isInvalid
							if instr, ok := ptrLoad.(ssa.Instruction); ok && instr.Parent() != x.Parent() {
								inv = func(read ssa.Instruction) bool {
									return useInvalidatedByStoreOrder(nil, read, func(si ssa.Instruction) bool {
										st, ok := si.(*ssa.Store)
										return ok && sameSlotPointerLoad(st.Addr, ptrLoad)
									})
								}
							}
							push(ptrLoad, cur.depth+1, inv)
						}, map[ssa.Value]int{})
					}
				case *ssa.IndexAddr:
					if cur.depth < maxDepth {
						enqueueSliceIndexReads(dst.X, dst.Index, x, cur.isInvalid, cur.depth+1, func(ptrLoad ssa.Value) {
							inv := cur.isInvalid
							if instr, ok := ptrLoad.(ssa.Instruction); ok && instr.Parent() != x.Parent() {
								inv = func(read ssa.Instruction) bool {
									return useInvalidatedByStoreOrder(nil, read, func(si ssa.Instruction) bool {
										st, ok := si.(*ssa.Store)
										return ok && sameSlotPointerLoad(st.Addr, ptrLoad)
									})
								}
							}
							push(ptrLoad, cur.depth+1, inv)
						}, map[ssa.Value]int{})
					}
				}
			case *ssa.UnOp:
				if x.Op == token.MUL && x.X == cur.val && !cur.isInvalid(x) {
					enqueue(x)
				}
			case *ssa.Call, *ssa.Defer, *ssa.Go:
				if cur.depth >= maxDepth || cur.isInvalid(x) {
					continue
				}
				common := callCommonOf(x)
				callee := common.StaticCallee()
				if callee == nil || len(callee.Blocks) == 0 {
					continue
				}
				for i, arg := range common.Args {
					if arg == cur.val && i < len(callee.Params) {
						param := callee.Params[i]
						helperInvalid := func(read ssa.Instruction) bool {
							return useInvalidatedByStoreOrder(nil, read, func(instr ssa.Instruction) bool {
								st, ok := instr.(*ssa.Store)
								return ok && valueMayAlias(st.Addr, param, map[ssa.Value]bool{})
							})
						}
						push(param, cur.depth+1, helperInvalid)
						// If the call returns this unchanged pointer back to the caller without
						// overwriting *param, propagate it to the corresponding caller-side result.
						if callIns, ok := x.(*ssa.Call); ok && !helperOverwritesParamSlot(callee, param, cur.depth+1) {
							if _, isTuple := callIns.Type().(*types.Tuple); !isTuple {
								if pIdx, matched := returnedUnchangedParam(callee, 0); matched && pIdx == i {
									push(callIns, cur.depth, cur.isInvalid)
								}
							} else if crefs := callIns.Referrers(); crefs != nil {
								for _, cr := range *crefs {
									if ext, ok := cr.(*ssa.Extract); ok {
										if pIdx, matched := returnedUnchangedParam(callee, ext.Index); matched && pIdx == i {
											push(ext, cur.depth, cur.isInvalid)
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
}

func enqueueStructFieldReads(base ssa.Value, field int, origStore ssa.Instruction, callerInvalid func(ssa.Instruction) bool, depth int, enqueue func(ssa.Value), bestDepth map[ssa.Value]int) {
	if base == nil {
		return
	}
	if prev, ok := bestDepth[base]; ok && prev <= depth {
		return
	}
	bestDepth[base] = depth
	refs := base.Referrers()
	if refs == nil {
		return
	}
	for _, r := range *refs {
		switch x := r.(type) {
		case *ssa.FieldAddr:
			if x.X == base && x.Field == field {
				enqueueValidAddrLoads(x, depth, func(read ssa.Instruction) bool {
					return structSlotOverwritten(base, field, origStore, read)
				}, enqueue)
			}
		case *ssa.Field:
			if x.X == base && x.Field == field && !structSlotOverwritten(base, field, origStore, x) {
				enqueue(x)
			}
		case *ssa.UnOp:
			if x.Op == token.MUL && x.X == base && !structSlotOverwritten(base, field, origStore, x) {
				enqueueStructFieldReads(x, field, origStore, callerInvalid, depth, enqueue, bestDepth)
			}
		case *ssa.Store:
			if x.Val == base {
				enqueueStructFieldReads(x.Addr, field, x, callerInvalid, depth, enqueue, bestDepth)
			}
		case *ssa.Call, *ssa.Defer, *ssa.Go:
			if depth >= maxDepth || structSlotOverwritten(base, field, origStore, x) || (callerInvalid != nil && callerInvalid(x)) {
				continue
			}
			common := callCommonOf(x)
			callee := common.StaticCallee()
			if callee == nil || len(callee.Blocks) == 0 {
				continue
			}
			for i, arg := range common.Args {
				if arg == base && i < len(callee.Params) {
					enqueueStructFieldReads(callee.Params[i], field, nil, nil, depth+1, enqueue, bestDepth)
				}
			}
		}
	}
}

func enqueueSliceIndexReads(base ssa.Value, idx ssa.Value, origStore ssa.Instruction, callerInvalid func(ssa.Instruction) bool, depth int, enqueue func(ssa.Value), bestDepth map[ssa.Value]int) {
	if base == nil {
		return
	}
	if prev, ok := bestDepth[base]; ok && prev <= depth {
		return
	}
	bestDepth[base] = depth
	_, idxIsConst := idx.(*ssa.Const)
	containers := []ssa.Value{base}
	if refs := base.Referrers(); refs != nil {
		for _, r := range *refs {
			if sl, ok := r.(*ssa.Slice); ok && sl.X == base && isZeroOffset(sl.Low) {
				containers = append(containers, sl)
			}
		}
	}
	for _, c := range containers {
		refs := c.Referrers()
		if refs == nil {
			continue
		}
		for _, r := range *refs {
			switch x := r.(type) {
			case *ssa.IndexAddr:
				if x.X != c {
					continue
				}
				_, otherIsConst := x.Index.(*ssa.Const)
				if !idxIsConst || !otherIsConst || mapKeysMatch(idx, x.Index) {
					enqueueValidAddrLoads(x, depth, func(read ssa.Instruction) bool {
						return sliceSlotOverwritten(containers, idx, origStore, read)
					}, enqueue)
				}
			case *ssa.Store:
				if x.Val == c {
					enqueueSliceIndexReads(x.Addr, idx, x, callerInvalid, depth, enqueue, bestDepth)
				}
			case *ssa.UnOp:
				if x.Op == token.MUL && x.X == c && !sliceSlotOverwritten(containers, idx, origStore, x) {
					enqueueSliceIndexReads(x, idx, origStore, callerInvalid, depth, enqueue, bestDepth)
				}
			case *ssa.Call, *ssa.Defer, *ssa.Go:
				if depth >= maxDepth || sliceSlotOverwritten(containers, idx, origStore, x) || (callerInvalid != nil && callerInvalid(x)) {
					continue
				}
				common := callCommonOf(x)
				callee := common.StaticCallee()
				if callee == nil || len(callee.Blocks) == 0 {
					continue
				}
				for i, arg := range common.Args {
					if arg == c && i < len(callee.Params) {
						enqueueSliceIndexReads(callee.Params[i], idx, nil, nil, depth+1, enqueue, bestDepth)
					}
				}
			}
		}
	}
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
				// Treat sibling loads of alloc as aliases for the same map object only
				// when alloc is never reassigned, or when both loads observe the exact
				// same preceding store to alloc in the same basic block.
				stores := 0
				for _, r := range *arefs {
					if st, ok := r.(*ssa.Store); ok && st.Addr == alloc {
						stores++
					}
				}
				baseStore := precedingAllocStore(alloc, unop)
				for _, r := range *arefs {
					load, ok := r.(*ssa.UnOp)
					if !ok || load.Op != token.MUL || load == m {
						continue
					}
					if stores <= 1 || (baseStore != nil && load.Block() == unop.Block() && precedingAllocStore(alloc, load) == baseStore) {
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

func precedingAllocStore(alloc *ssa.Alloc, load *ssa.UnOp) *ssa.Store {
	if alloc == nil || load == nil || load.Block() == nil {
		return nil
	}
	var last *ssa.Store
	for _, instr := range load.Block().Instrs {
		if instr == load {
			return last
		}
		if st, ok := instr.(*ssa.Store); ok && st.Addr == alloc {
			last = st
		}
	}
	return nil
}

func blockCanReach(from, target *ssa.BasicBlock) bool {
	if from == nil || target == nil {
		return false
	}
	visited := map[*ssa.BasicBlock]bool{}
	queue := make([]*ssa.BasicBlock, 0, len(from.Succs))
	for _, succ := range from.Succs {
		if succ == target {
			return true
		}
		if !visited[succ] {
			visited[succ] = true
			queue = append(queue, succ)
		}
	}
	for len(queue) > 0 {
		b := queue[0]
		queue = queue[1:]
		for _, succ := range b.Succs {
			if succ == target {
				return true
			}
			if !visited[succ] {
				visited[succ] = true
				queue = append(queue, succ)
			}
		}
	}
	return false
}

// useInvalidatedByStoreOrder reports whether use cannot validly observe store,
// either because use executes before store (with no loop backedge) or because
// an intervening overwrite executes on a path from store (or function entry when
// store is nil) to use.
func useInvalidatedByStoreOrder(store, use ssa.Instruction, isOverwrite func(ssa.Instruction) bool) bool {
	if use == nil || use.Block() == nil {
		return false
	}
	if store == nil {
		fn := use.Parent()
		if fn == nil || len(fn.Blocks) == 0 {
			return false
		}
		entry := fn.Blocks[0]
		for _, instr := range use.Block().Instrs {
			if instr == use {
				break
			}
			if isOverwrite(instr) {
				return true
			}
		}
		if entry == use.Block() {
			return false
		}
		canReachUse := map[*ssa.BasicBlock]bool{use.Block(): true}
		backQueue := []*ssa.BasicBlock{use.Block()}
		for len(backQueue) > 0 {
			b := backQueue[0]
			backQueue = backQueue[1:]
			for _, pred := range b.Preds {
				if !canReachUse[pred] {
					canReachUse[pred] = true
					backQueue = append(backQueue, pred)
				}
			}
		}
		seen := map[*ssa.BasicBlock]bool{use.Block(): true}
		fwdQueue := []*ssa.BasicBlock{}
		if canReachUse[entry] {
			seen[entry] = true
			fwdQueue = append(fwdQueue, entry)
		}
		for len(fwdQueue) > 0 {
			b := fwdQueue[0]
			fwdQueue = fwdQueue[1:]
			for _, instr := range b.Instrs {
				if isOverwrite(instr) {
					return true
				}
			}
			for _, succ := range b.Succs {
				if !seen[succ] && canReachUse[succ] {
					seen[succ] = true
					fwdQueue = append(fwdQueue, succ)
				}
			}
		}
		return false
	}
	if store.Block() == nil {
		return false
	}
	if store.Block() == use.Block() {
		storeIdx, useIdx := -1, -1
		for i, instr := range store.Block().Instrs {
			if instr == store {
				storeIdx = i
			}
			if instr == use {
				useIdx = i
			}
		}
		if storeIdx < 0 || useIdx < 0 {
			return false
		}
		if useIdx > storeIdx {
			for i := storeIdx + 1; i < useIdx; i++ {
				if isOverwrite(store.Block().Instrs[i]) {
					return true
				}
			}
			return false
		}
		// use precedes store in the same block: only possible via a loop backedge.
		if !blockCanReach(store.Block(), store.Block()) {
			return true
		}
		for i := storeIdx + 1; i < len(store.Block().Instrs); i++ {
			if isOverwrite(store.Block().Instrs[i]) {
				return true
			}
		}
		for i := range useIdx {
			if isOverwrite(store.Block().Instrs[i]) {
				return true
			}
		}
	} else {
		if !blockCanReach(store.Block(), use.Block()) {
			return true
		}
		seenStore := false
		for _, instr := range store.Block().Instrs {
			if instr == store {
				seenStore = true
				continue
			}
			if seenStore && isOverwrite(instr) {
				return true
			}
		}
		for _, instr := range use.Block().Instrs {
			if instr == use {
				break
			}
			if isOverwrite(instr) {
				return true
			}
		}
	}

	// Check intermediate blocks on any path from store.Block() to use.Block().
	canReachUse := map[*ssa.BasicBlock]bool{use.Block(): true}
	backQueue := []*ssa.BasicBlock{use.Block()}
	for len(backQueue) > 0 {
		b := backQueue[0]
		backQueue = backQueue[1:]
		for _, pred := range b.Preds {
			if pred != store.Block() && !canReachUse[pred] {
				canReachUse[pred] = true
				backQueue = append(backQueue, pred)
			}
		}
	}
	seenMid := map[*ssa.BasicBlock]bool{store.Block(): true, use.Block(): true}
	fwdQueue := make([]*ssa.BasicBlock, 0, len(store.Block().Succs))
	for _, succ := range store.Block().Succs {
		if !seenMid[succ] && canReachUse[succ] {
			seenMid[succ] = true
			fwdQueue = append(fwdQueue, succ)
		}
	}
	for len(fwdQueue) > 0 {
		b := fwdQueue[0]
		fwdQueue = fwdQueue[1:]
		for _, instr := range b.Instrs {
			if isOverwrite(instr) {
				return true
			}
		}
		for _, succ := range b.Succs {
			if !seenMid[succ] && canReachUse[succ] {
				seenMid[succ] = true
				fwdQueue = append(fwdQueue, succ)
			}
		}
	}
	return false
}

func mapKeyOverwrittenBefore(store *ssa.MapUpdate, use ssa.Instruction, mapAliases []ssa.Value) bool {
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
	return useInvalidatedByStoreOrder(store, use, isOverwrite)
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

func paramFlowsToReturns(param *ssa.Parameter, depth int, onParamStore func(paramIdx, fieldIdx int)) map[int]bool {
	flows := make(map[int]bool)
	if param == nil || depth > maxDepth {
		return flows
	}
	unrestricted := map[ssa.Value]bool{param: true}
	restrictedFields := map[ssa.Value]map[int]bool{}
	restrictedIndices := map[ssa.Value]map[int64]bool{}
	queue := []ssa.Value{param}
	enqueue := func(v ssa.Value) {
		if v != nil && !unrestricted[v] {
			unrestricted[v] = true
			queue = append(queue, v)
		}
	}
	enqueueField := func(v ssa.Value, fieldIdx int) {
		if v == nil {
			return
		}
		if fieldIdx < 0 {
			enqueue(v)
			return
		}
		if unrestricted[v] {
			return
		}
		if restrictedFields[v] == nil {
			restrictedFields[v] = map[int]bool{}
		}
		if !restrictedFields[v][fieldIdx] {
			restrictedFields[v][fieldIdx] = true
			queue = append(queue, v)
		}
	}
	enqueueIndex := func(v ssa.Value, elemIdx int64) {
		if v == nil || unrestricted[v] {
			return
		}
		if restrictedIndices[v] == nil {
			restrictedIndices[v] = map[int64]bool{}
		}
		if !restrictedIndices[v][elemIdx] {
			restrictedIndices[v][elemIdx] = true
			queue = append(queue, v)
		}
	}
	fieldAllowed := func(v ssa.Value, fieldIdx int) bool {
		if unrestricted[v] {
			return true
		}
		return restrictedFields[v][fieldIdx]
	}
	indexAllowed := func(v ssa.Value, idxVal ssa.Value) bool {
		if unrestricted[v] || len(restrictedIndices[v]) == 0 {
			return true
		}
		if k, ok := constIntVal(idxVal); ok {
			return restrictedIndices[v][k]
		}
		return true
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
						if p, fidx := paramStoreTarget(ins.Addr); p != nil {
							onParamStore(paramIndex(p), fidx)
						}
					}
					if alloc, ok := ins.Addr.(*ssa.Alloc); ok && !unrestricted[cur] {
						for f := range restrictedFields[cur] {
							enqueueField(alloc, f)
						}
						for idx := range restrictedIndices[cur] {
							enqueueIndex(alloc, idx)
						}
					} else {
						enqueueLocalStoreTargets(ins.Addr, enqueue, enqueueField, enqueueIndex)
					}
				}
			case *ssa.MapUpdate:
				if ins.Value == cur {
					if onParamStore != nil {
						if p, fidx := paramStoreTarget(ins.Map); p != nil {
							onParamStore(paramIndex(p), fidx)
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
				if unrestricted[cur] {
					enqueue(ins)
				} else {
					for f := range restrictedFields[cur] {
						enqueueField(ins, f)
					}
					for idx := range restrictedIndices[cur] {
						enqueueIndex(ins, idx)
					}
				}
			case *ssa.UnOp:
				if unrestricted[cur] {
					enqueue(ins)
				} else {
					for f := range restrictedFields[cur] {
						enqueueField(ins, f)
					}
					for idx := range restrictedIndices[cur] {
						enqueueIndex(ins, idx)
					}
				}
			case *ssa.Field:
				if fieldAllowed(cur, ins.Field) {
					enqueue(ins)
				}
			case *ssa.FieldAddr:
				if fieldAllowed(cur, ins.Field) {
					enqueue(ins)
				}
			case *ssa.IndexAddr:
				if indexAllowed(cur, ins.Index) {
					enqueue(ins)
				}
			case *ssa.Slice:
				if unrestricted[cur] || len(restrictedIndices[cur]) == 0 {
					enqueue(ins)
				} else if off, ok := sliceLowOffset(ins.Low); ok {
					if off >= 0 {
						for idx := range restrictedIndices[cur] {
							if idx >= off {
								enqueueIndex(ins, idx-off)
							}
						}
					}
				} else {
					enqueue(ins)
				}
			case *ssa.MakeClosure:
				enqueue(ins)
			case *ssa.Call:
				if isMethodRecv(&ins.Call, cur) {
					if callee := ins.Call.StaticCallee(); callee != nil && len(callee.Blocks) > 0 && depth < maxDepth && len(callee.Params) > 0 {
						subFlows := paramFlowsToReturns(callee.Params[0], depth+1, nil)
						enqueueCallResults(ins, enqueue, false, subFlows)
					} else {
						enqueueCallResults(ins, enqueue, true, nil)
					}
				} else if isPassedAsArg(&ins.Call, cur) {
					var subAllowed map[int]bool
					if callee := ins.Call.StaticCallee(); callee != nil && len(callee.Blocks) > 0 && depth < maxDepth {
						subAllowed = make(map[int]bool)
						for i, arg := range ins.Call.Args {
							if arg == cur && i < len(callee.Params) {
								subFlows := paramFlowsToReturns(callee.Params[i], depth+1, func(destParamIdx, fieldIdx int) {
									if destParamIdx >= 0 && destParamIdx < len(ins.Call.Args) {
										dest := ins.Call.Args[destParamIdx]
										if onParamStore != nil {
											if p, outerField := paramStoreTarget(dest); p != nil {
												if outerField >= 0 {
													onParamStore(paramIndex(p), outerField)
												} else {
													onParamStore(paramIndex(p), fieldIdx)
												}
											}
										}
										enqueueHelperStoreDest(dest, fieldIdx, enqueue, enqueueField, enqueueIndex)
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

// paramStoreTarget resolves addr to its base *ssa.Parameter and, when the store
// targets a direct struct field of that parameter, returns that field index (or -1).
func paramStoreTarget(v ssa.Value) (*ssa.Parameter, int) {
	cur := v
	fieldIdx := -1
	for cur != nil {
		switch x := cur.(type) {
		case *ssa.Parameter:
			return x, fieldIdx
		case *ssa.FieldAddr:
			fieldIdx = x.Field
			cur = x.X
		case *ssa.Field:
			fieldIdx = x.Field
			cur = x.X
		case *ssa.IndexAddr:
			fieldIdx = -1
			cur = x.X
		case *ssa.Slice:
			fieldIdx = -1
			cur = x.X
		case *ssa.UnOp:
			cur = x.X
		default:
			return nil, -1
		}
	}
	return nil, -1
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
	enqueueField func(ssa.Value, int),
	onParamStore func(paramIdx, fieldIdx int) bool,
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

	// Direct call to Close() method on cur (must be a receiver method, not a free function).
	if callee.Name() == "Close" && callee.Signature.Recv() != nil && len(common.Args) >= 1 && common.Args[0] == cur {
		return true
	}

	// Prefer inspecting the callee's SSA body when available instead of guessing by name.
	if len(callee.Blocks) > 0 {
		if depth < maxDepth {
			callerParamStore := func(paramIdx, fieldIdx int) bool {
				if paramIdx < 0 || paramIdx >= len(common.Args) {
					return false
				}
				dest := common.Args[paramIdx]
				if addrEscapesWithField(dest, fieldIdx, visited, onParamStore) {
					return true
				}
				enqueueHelperStoreDest(dest, fieldIdx, enqueue, enqueueField, nil)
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
func addrEscapes(addr ssa.Value, visited map[ssa.Value]bool, onParamStore func(paramIdx, fieldIdx int) bool) bool {
	return addrEscapesWithField(addr, -1, visited, onParamStore)
}

func addrEscapesWithField(addr ssa.Value, innerField int, visited map[ssa.Value]bool, onParamStore func(paramIdx, fieldIdx int) bool) bool {
	cur := addr
	fieldIdx := innerField
	for cur != nil {
		switch x := cur.(type) {
		case *ssa.Global:
			return true
		case *ssa.Parameter:
			if onParamStore != nil {
				return onParamStore(paramIndex(x), fieldIdx)
			}
			return true
		case *ssa.FreeVar:
			return true
		case *ssa.FieldAddr:
			fieldIdx = x.Field
			cur = x.X
		case *ssa.IndexAddr:
			fieldIdx = -1
			cur = x.X
		case *ssa.Slice:
			fieldIdx = -1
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

func escapesContainer(c ssa.Value, visited map[ssa.Value]bool, onParamStore func(paramIdx, fieldIdx int) bool) bool {
	switch x := c.(type) {
	case *ssa.Global, *ssa.FreeVar:
		return true
	case *ssa.Parameter:
		if onParamStore != nil {
			return onParamStore(paramIndex(x), -1)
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

func enqueueLocalStoreTargets(addr ssa.Value, enqueue func(ssa.Value), enqueueField func(ssa.Value, int), enqueueIndex func(ssa.Value, int64)) {
	enqueueHelperStoreDest(addr, -1, enqueue, enqueueField, enqueueIndex)
}

func enqueueHelperStoreDest(addr ssa.Value, innerField int, enqueue func(ssa.Value), enqueueField func(ssa.Value, int), enqueueIndex func(ssa.Value, int64)) {
	cur := addr
	fieldIdx := innerField
	var sliceIdx int64
	hasSliceIdx := false
	for cur != nil {
		switch x := cur.(type) {
		case *ssa.Alloc:
			if hasSliceIdx && enqueueIndex != nil {
				enqueueIndex(x, sliceIdx)
			} else if fieldIdx >= 0 {
				enqueueField(x, fieldIdx)
			} else {
				enqueue(x)
			}
			return
		case *ssa.MakeSlice:
			if hasSliceIdx && enqueueIndex != nil {
				enqueueIndex(x, sliceIdx)
			} else {
				enqueue(x)
			}
			return
		case *ssa.Slice:
			if hasSliceIdx && enqueueIndex != nil {
				enqueueIndex(x, sliceIdx)
			} else {
				enqueue(x)
			}
			if hasSliceIdx {
				if off, ok := sliceLowOffset(x.Low); ok {
					sliceIdx += off
				} else {
					hasSliceIdx = false
				}
			}
			fieldIdx = -1
			cur = x.X
		case *ssa.FieldAddr:
			fieldIdx = x.Field
			hasSliceIdx = false
			cur = x.X
		case *ssa.IndexAddr:
			fieldIdx = -1
			if k, ok := constIntVal(x.Index); ok {
				sliceIdx = k
				hasSliceIdx = true
			} else {
				hasSliceIdx = false
			}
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
