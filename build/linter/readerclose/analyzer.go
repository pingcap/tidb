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

	for _, fn := range ssaRes.SrcFuncs {
		if fn.Synthetic != "" || fn.Pos() == token.NoPos {
			continue
		}
		if _, ok := allowedFiles[pass.Fset.PositionFor(fn.Pos(), false).Filename]; !ok {
			continue
		}
		analyzeFunc(pass, fn)
	}
	return nil, nil
}

func analyzeFunc(pass *analysis.Pass, fn *ssa.Function) {
	for _, block := range fn.Blocks {
		for _, instr := range block.Instrs {
			call, ok := instr.(*ssa.Call)
			if !ok {
				continue
			}
			// Skip calls to Close itself or type conversions.
			readerVal, found := extractOpenedReader(call)
			if !found {
				continue
			}
			if readerVal == nil {
				// Return value was completely discarded (e.g. `_, err := store.Open(...)`).
				pass.Reportf(
					call.Pos(),
					"opened objectio.Reader must be closed (e.g., via defer r.Close()) or returned/transferred",
				)
				continue
			}
			if !isHandled(readerVal, 0, true) {
				pass.Reportf(
					call.Pos(),
					"opened objectio.Reader must be closed (e.g., via defer r.Close()) or returned/transferred",
				)
			}
		}
	}
}

// extractOpenedReader checks whether call returns an objectio.Reader (directly
// or as an element of a tuple) and returns the SSA value representing it.
// If the return type includes objectio.Reader but the caller discarded it,
// returns (nil, true).
func extractOpenedReader(call *ssa.Call) (ssa.Value, bool) {
	t := call.Type()
	if t == nil {
		return nil, false
	}
	if isObjectIOReader(t) {
		return call, true
	}
	tuple, ok := t.(*types.Tuple)
	if !ok {
		return nil, false
	}
	readerIdx := -1
	for i := range tuple.Len() {
		if isObjectIOReader(tuple.At(i).Type()) {
			readerIdx = i
			break
		}
	}
	if readerIdx < 0 {
		return nil, false
	}
	// Look for the *ssa.Extract instruction for readerIdx.
	if refs := call.Referrers(); refs != nil {
		for _, r := range *refs {
			if ext, ok := r.(*ssa.Extract); ok && ext.Index == readerIdx {
				return ext, true
			}
		}
	}
	return nil, true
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
func isHandled(start ssa.Value, depth int, allowReturn bool) bool {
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
					if escapesContainer(ins.Map, visited) {
						return true
					}
					enqueue(ins.Map)
				}

			case *ssa.Store:
				if ins.Val != cur {
					continue
				}
				if addrEscapes(ins.Addr, visited) {
					return true
				}
				// If stored into a local variable or local struct/slice allocation,
				// continue tracking the base local container.
				enqueue(localBaseAlloc(ins.Addr))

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
				for i, b := range ins.Bindings {
					if b != cur {
						continue
					}
					if fn, ok := ins.Fn.(*ssa.Function); ok && i < len(fn.FreeVars) {
						if isHandled(fn.FreeVars[i], depth+1, false) {
							return true
						}
					}
				}
				// Also trace the closure value itself in case it is returned or stored.
				enqueue(ins)

			case *ssa.Defer:
				if handleCallCommon(&ins.Call, cur, depth) {
					return true
				}

			case *ssa.Go:
				if handleCallCommon(&ins.Call, cur, depth) {
					return true
				}

			case *ssa.Call:
				if handleCallCommon(&ins.Call, cur, depth) {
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
					enqueueCallResults(ins, enqueue, true)
				} else if isPassedAsArg(&ins.Call, cur) {
					enqueueCallResults(ins, enqueue, false)
				}
			}
		}
	}
	return false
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

func enqueueCallResults(call *ssa.Call, enqueue func(ssa.Value), requireCloser bool) {
	if call.Type() == nil {
		return
	}
	shouldTrack := func(t types.Type) bool {
		if requireCloser {
			return hasCloseMethod(t)
		}
		return canHoldResource(t)
	}
	if _, isTuple := call.Type().(*types.Tuple); !isTuple {
		if shouldTrack(call.Type()) {
			enqueue(call)
		}
		return
	}
	if refs := call.Referrers(); refs != nil {
		for _, r := range *refs {
			if ext, ok := r.(*ssa.Extract); ok {
				if shouldTrack(ext.Type()) {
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

func handleCallCommon(common *ssa.CallCommon, cur ssa.Value, depth int) bool {
	if common.IsInvoke() {
		if common.Value == cur && common.Method != nil && common.Method.Name() == "Close" {
			return true
		}
		// Method call on an interface receiver taking cur as an arg (e.g., mock/writer/storage method):
		// check if method name clearly implies closing.
		if common.Method != nil && isClosingFuncName(common.Method.Name()) && isPassedAsArg(common, cur) {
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

	// Helper clearly named for closing/releasing (e.g., terror.Call(r.Close), closeReader(r)).
	if isClosingFuncName(callee.Name()) && isPassedAsArg(common, cur) {
		return true
	}

	// If cur is passed into a same-package function whose SSA body is available,
	// inspect whether that function closes or transfers the parameter.
	if len(callee.Blocks) > 0 && depth < maxDepth {
		for i, arg := range common.Args {
			if arg == cur && i < len(callee.Params) {
				if isHandled(callee.Params[i], depth+1, false) {
					return true
				}
			}
		}
	}

	return false
}

func isClosingFuncName(name string) bool {
	lower := strings.ToLower(name)
	return lower == "close" || strings.HasPrefix(lower, "close") || strings.HasSuffix(lower, "close")
}

// addrEscapes checks whether storing into addr transfers ownership out of the
// current function (e.g., into a parameter's struct field, a global, or a slice/map
// owned by a parameter/global).
func addrEscapes(addr ssa.Value, visited map[ssa.Value]bool) bool {
	cur := addr
	for cur != nil {
		switch x := cur.(type) {
		case *ssa.Global:
			return true
		case *ssa.Parameter:
			return true
		case *ssa.FreeVar:
			return true
		case *ssa.FieldAddr:
			cur = x.X
		case *ssa.IndexAddr:
			cur = x.X
		case *ssa.Alloc:
			// Local stack/heap alloc does not escape by itself unless the alloc
			// value itself is returned/stored elsewhere (tracked via localBaseAlloc).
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

func escapesContainer(c ssa.Value, visited map[ssa.Value]bool) bool {
	switch x := c.(type) {
	case *ssa.Global, *ssa.Parameter, *ssa.FreeVar:
		return true
	case *ssa.UnOp:
		return addrEscapes(x.X, visited)
	case *ssa.Field:
		return escapesContainer(x.X, visited)
	default:
		return false
	}
}

func localBaseAlloc(addr ssa.Value) ssa.Value {
	cur := addr
	for cur != nil {
		switch x := cur.(type) {
		case *ssa.Alloc:
			return x
		case *ssa.FieldAddr:
			cur = x.X
		case *ssa.IndexAddr:
			cur = x.X
		default:
			return nil
		}
	}
	return nil
}

func init() {
	util.SkipAnalyzerByConfig(Analyzer)
	util.SkipAnalyzer(Analyzer)
}
