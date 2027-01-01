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
	cache := newAnalysisCache()
	for _, fn := range ssaRes.SrcFuncs {
		isRangeOverFunc := strings.HasPrefix(fn.Synthetic, "range-over-func")
		if fn.Synthetic != "" && !isRangeOverFunc {
			continue
		}
		if fn.Pos() != token.NoPos {
			if _, ok := allowedFiles[pass.Fset.PositionFor(fn.Pos(), false).Filename]; !ok {
				continue
			}
		} else if !isRangeOverFunc {
			continue
		}
		seen[fn] = struct{}{}
		analyzeFunc(pass, fn, allowedFiles, cache)
	}
	// Also inspect the synthetic package initializer (package-level var initializers).
	if ssaRes.Pkg != nil {
		if initFn := ssaRes.Pkg.Func("init"); initFn != nil {
			if _, already := seen[initFn]; !already {
				analyzeFunc(pass, initFn, allowedFiles, cache)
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

func analyzeFunc(pass *analysis.Pass, fn *ssa.Function, allowedFiles map[string]struct{}, cache *analysisCache) {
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
					if borrowedFromHandledInput(ins, readerVal, cache) {
						continue
					}
					if !isHandled(readerVal, 0, true, nil, cache) {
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
func borrowedFromHandledInput(call *ssa.Call, readerVal ssa.Value, cache *analysisCache) bool {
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
	return isHandled(call.Call.Args[paramIdx], 0, true, nil, cache)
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

const (
	maxDepth          = 4
	maxTrackedIndices = 64
)

type paramDepthKey struct {
	param *ssa.Parameter
	depth int
}

type paramFlowSummary struct {
	flows          map[int]bool
	storesToParams bool
}

// analysisCache memoizes caller-independent helper summaries within a single
// analysis pass so repeated calls across deep helper chains stay fast.
type analysisCache struct {
	handled    map[paramDepthKey]bool
	paramFlows map[paramDepthKey]paramFlowSummary
}

func newAnalysisCache() *analysisCache {
	return &analysisCache{
		handled:    make(map[paramDepthKey]bool),
		paramFlows: make(map[paramDepthKey]paramFlowSummary),
	}
}

// isHandled returns true if v (or a wrapper holding v) is closed, stored into
// escaping state, passed to a same-package function that closes/stores it, or
// (when allowReturn is true) returned to the caller.
// When inspecting a callee (depth > 0), onParamStore resolves stores into
// callee parameters (and optional struct field index, or -1 for whole/non-field)
// against the caller's argument bindings.
func isHandled(start ssa.Value, depth int, allowReturn bool, onParamStore func(paramIdx, fieldIdx int) bool, cache *analysisCache) bool {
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
			delete(restrictedFields, v)
			delete(restrictedIndices, v)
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
		if v == nil || unrestricted[v] {
			return
		}
		if restrictedIndices[v] == nil {
			restrictedIndices[v] = map[int64]bool{}
		}
		if restrictedIndices[v][elemIdx] {
			return
		}
		if len(restrictedIndices[v]) >= maxTrackedIndices {
			// Widen to unrestricted once a value accumulates too many distinct
			// indices (e.g. a slice-draining loop) to avoid O(N^2) work.
			enqueue(v)
			return
		}
		restrictedIndices[v][elemIdx] = true
		visited[v] = true
		queue = append(queue, v)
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
				if closureMayBeCalled(ins) {
					for i, b := range ins.Bindings {
						if b != cur {
							continue
						}
						if fn, ok := ins.Fn.(*ssa.Function); ok && i < len(fn.FreeVars) {
							if isHandled(fn.FreeVars[i], depth+1, false, nil, cache) {
								return true
							}
						}
					}
				}
				// Also trace the closure value itself in case it is returned or stored.
				enqueue(ins)

			case *ssa.Defer:
				if handleCallCommon(&ins.Call, cur, depth, visited, enqueue, enqueueField, onParamStore, cache) {
					return true
				}

			case *ssa.Go:
				if handleCallCommon(&ins.Call, cur, depth, visited, enqueue, enqueueField, onParamStore, cache) {
					return true
				}

			case *ssa.Call:
				if handleCallCommon(&ins.Call, cur, depth, visited, enqueue, enqueueField, onParamStore, cache) {
					return true
				}
				// If cur is passed as an argument to a constructor/wrapper call (e.g.,
				// NewLimitedInterceptReader(r, ...) or file.NewParquetReader(wrapper)), track
				// the returned value(s) that can carry ownership: if the wrapper itself
				// is closed/returned/stored, treat cur as handled; if the wrapper is
				// abandoned (like #70929), it will NOT be treated as handled.
				// Known non-owning adapters (e.g., compressedio.NewReader, io.NopCloser)
				// do not close the underlying reader when closed and are skipped.
				// For method calls where cur is the receiver (e.g., pr.NumRows(),
				// pr.MetaData()), only propagate if the return type itself has Close().
				if isMethodRecv(&ins.Call, cur) {
					enqueueCallResults(ins, enqueue, true, nil)
				} else if isPassedAsArg(&ins.Call, cur) && !isNonOwningReaderWrapper(&ins.Call) {
					var allowedResults map[int]bool
					if callee := ins.Call.StaticCallee(); callee != nil && len(callee.Blocks) > 0 && depth < maxDepth {
						if callee.Signature.Results().Len() == 0 {
							break
						}
						allowedResults = computeCalleeFlowResults(callee, &ins.Call, cur, depth+1, cache)
					}
					enqueueCallResults(ins, enqueue, false, allowedResults)
				}
			}
		}
	}
	return false
}

// closureMayBeCalled reports whether closure c is directly invoked, deferred,
// launched in a goroutine, or passed as an argument to a call (e.g.,
// defer func(){...}(), go func(){...}(), eg.Go(...), terror.Call(r.Close)).
// It intentionally does not track closures stored indirectly through mutable
// callback structs/slices or pointer-to-func aliases; escaping/returned closures
// remain handled by enqueue(ins) in isHandled.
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
// an intervening overwrite executes on a path from store to use.
func useInvalidatedByStoreOrder(store, use ssa.Instruction, isOverwrite func(ssa.Instruction) bool) bool {
	if store == nil || use == nil || store.Block() == nil || use.Block() == nil {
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
		switch ins := instr.(type) {
		case *ssa.MapUpdate:
			return ins != store && isAlias(ins.Map) && mapKeysMatch(store.Key, ins.Key)
		case *ssa.Call:
			if ins.Call.IsInvoke() {
				return false
			}
			builtin, ok := ins.Call.Value.(*ssa.Builtin)
			if !ok {
				return false
			}
			switch builtin.Name() {
			case "delete":
				return len(ins.Call.Args) == 2 && isAlias(ins.Call.Args[0]) && mapKeysMatch(store.Key, ins.Call.Args[1])
			case "clear":
				return len(ins.Call.Args) == 1 && isAlias(ins.Call.Args[0])
			}
		}
		return false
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
func computeCalleeFlowResults(callee *ssa.Function, common *ssa.CallCommon, cur ssa.Value, depth int, cache *analysisCache) map[int]bool {
	allowed := make(map[int]bool)
	for i, arg := range common.Args {
		if arg == cur && i < len(callee.Params) {
			for idx := range paramFlowsToReturns(callee.Params[i], depth, nil, cache) {
				allowed[idx] = true
			}
		}
	}
	return allowed
}

func paramFlowsToReturns(param *ssa.Parameter, depth int, onParamStore func(paramIdx, fieldIdx int), cache *analysisCache) map[int]bool {
	flows := make(map[int]bool)
	if param == nil || depth > maxDepth {
		return flows
	}
	key := paramDepthKey{param: param, depth: depth}
	if cache != nil {
		if cached, ok := cache.paramFlows[key]; ok && (onParamStore == nil || !cached.storesToParams) {
			return cached.flows
		}
	}
	storesToParams := false
	unrestricted := map[ssa.Value]bool{param: true}
	restrictedFields := map[ssa.Value]map[int]bool{}
	restrictedIndices := map[ssa.Value]map[int64]bool{}
	queue := []ssa.Value{param}
	enqueue := func(v ssa.Value) {
		if v != nil && !unrestricted[v] {
			unrestricted[v] = true
			delete(restrictedFields, v)
			delete(restrictedIndices, v)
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
		if restrictedIndices[v][elemIdx] {
			return
		}
		if len(restrictedIndices[v]) >= maxTrackedIndices {
			enqueue(v)
			return
		}
		restrictedIndices[v][elemIdx] = true
		queue = append(queue, v)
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
					if p, fidx := paramStoreTarget(ins.Addr); p != nil {
						storesToParams = true
						if onParamStore != nil {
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
					if p, fidx := paramStoreTarget(ins.Map); p != nil {
						storesToParams = true
						if onParamStore != nil {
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
					enqueueCallResults(ins, enqueue, true, nil)
				} else if isPassedAsArg(&ins.Call, cur) && !isNonOwningReaderWrapper(&ins.Call) {
					var subAllowed map[int]bool
					if callee := ins.Call.StaticCallee(); callee != nil && len(callee.Blocks) > 0 && depth < maxDepth {
						if callee.Signature.Results().Len() == 0 && len(callee.Params) <= 1 {
							break
						}
						subAllowed = make(map[int]bool)
						for i, arg := range ins.Call.Args {
							if arg == cur && i < len(callee.Params) {
								subFlows := paramFlowsToReturns(callee.Params[i], depth+1, func(destParamIdx, fieldIdx int) {
									if destParamIdx >= 0 && destParamIdx < len(ins.Call.Args) {
										dest := ins.Call.Args[destParamIdx]
										if p, outerField := paramStoreTarget(dest); p != nil {
											storesToParams = true
											if onParamStore != nil {
												if outerField >= 0 {
													onParamStore(paramIndex(p), outerField)
												} else {
													onParamStore(paramIndex(p), fieldIdx)
												}
											}
										}
										enqueueHelperStoreDest(dest, fieldIdx, enqueue, enqueueField, enqueueIndex)
									}
								}, cache)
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
	if cache != nil {
		cache.paramFlows[key] = paramFlowSummary{
			flows:          flows,
			storesToParams: storesToParams,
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

// isNonOwningReaderWrapper reports whether common calls a known adapter that
// wraps an underlying reader without closing it when the adapter is closed
// (e.g., compressedio.NewReader, io.NopCloser).
func isNonOwningReaderWrapper(common *ssa.CallCommon) bool {
	callee := common.StaticCallee()
	if callee == nil || callee.Pkg == nil || callee.Pkg.Pkg == nil {
		return false
	}
	switch callee.Pkg.Pkg.Path() {
	case "github.com/pingcap/tidb/pkg/objstore/compressedio":
		return callee.Name() == "NewReader"
	case "io":
		return callee.Name() == "NopCloser"
	default:
		return false
	}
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
	cache *analysisCache,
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
					key := paramDepthKey{param: callee.Params[i], depth: depth + 1}
					if cache != nil {
						if res, ok := cache.handled[key]; ok {
							if res {
								return true
							}
							continue
						}
					}
					paramStoreCalled := false
					trackedParamStore := func(paramIdx, fieldIdx int) bool {
						paramStoreCalled = true
						return callerParamStore(paramIdx, fieldIdx)
					}
					res := isHandled(callee.Params[i], depth+1, false, trackedParamStore, cache)
					if cache != nil && !paramStoreCalled {
						cache.handled[key] = res
					}
					if res {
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
		case *ssa.Field:
			fieldIdx = x.Field
			cur = x.X
		case *ssa.IndexAddr:
			fieldIdx = -1
			cur = x.X
		case *ssa.Slice:
			fieldIdx = -1
			cur = x.X
		case *ssa.Alloc, *ssa.MakeSlice, *ssa.MakeMap:
			// Local stack/heap, slice, or map alloc does not escape by itself unless
			// the container value itself is returned/stored elsewhere.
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
		case *ssa.MakeMap:
			enqueue(x)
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
