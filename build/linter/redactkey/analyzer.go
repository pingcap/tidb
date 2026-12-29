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

package redactkey

import (
	"go/ast"
	"go/types"

	"github.com/pingcap/tidb/build/linter/util"
	"golang.org/x/tools/go/analysis"
)

const (
	kvPkgPath  = "github.com/pingcap/tidb/pkg/kv"
	zapPkgPath = "go.uber.org/zap"
)

// Analyzer disallows passing raw github.com/pingcap/tidb/pkg/kv.Key values
// directly to go.uber.org/zap field constructors without redaction.
var Analyzer = newAnalyzer()

func newAnalyzer() *analysis.Analyzer {
	return &analysis.Analyzer{
		Name: "redactkey",
		Doc:  "Disallow logging unredacted kv.Key values via go.uber.org/zap",
		Run:  run,
	}
}

func run(pass *analysis.Pass) (any, error) {
	for _, f := range pass.Files {
		ast.Inspect(f, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok || len(call.Args) < 2 {
				return true
			}
			zapFunc := zapFieldFuncName(pass.TypesInfo, call.Fun)
			if zapFunc == "" {
				return true
			}

			valArg := call.Args[1]
			switch zapFunc {
			case "Stringer", "Stringers", "Binary", "ByteString", "Any", "Reflect":
				isKey, isSlice := classifyKVKeyExpr(pass.TypesInfo, valArg)
				if isKey {
					if isSlice {
						pass.Reportf(
							valArg.Pos(),
							"avoid logging unredacted kv.Key slice via zap.%s; redact each key with redact.Key(...) before logging (e.g., via zap.Strings)",
							zapFunc,
						)
					} else {
						pass.Reportf(
							valArg.Pos(),
							"avoid logging unredacted kv.Key via zap.%s; use redact.Key(...)",
							zapFunc,
						)
					}
				}
			case "String":
				if isUnredactedKVKeyStringExpr(pass.TypesInfo, valArg) {
					pass.Reportf(
						valArg.Pos(),
						"avoid logging unredacted kv.Key via zap.String; use redact.Key(...)",
					)
				}
			}
			return true
		})
	}
	return nil, nil
}

func zapFieldFuncName(info *types.Info, fun ast.Expr) string {
	fun = ast.Unparen(fun)
	// Unwrap generic instantiation (e.g., zap.Stringers[kv.Key]).
	switch x := fun.(type) {
	case *ast.IndexExpr:
		fun = ast.Unparen(x.X)
	case *ast.IndexListExpr:
		fun = ast.Unparen(x.X)
	}
	sel, ok := fun.(*ast.SelectorExpr)
	if !ok || sel.Sel == nil {
		return ""
	}
	obj, ok := info.Uses[sel.Sel].(*types.Func)
	if !ok || obj.Pkg() == nil || obj.Pkg().Path() != zapPkgPath {
		return ""
	}
	// Only match package-level zap field constructors, not Logger methods.
	if sig, ok := obj.Type().(*types.Signature); !ok || sig.Recv() != nil {
		return ""
	}
	return obj.Name()
}

// classifyKVKeyType reports whether t is kv.Key, *kv.Key, []kv.Key, or []*kv.Key
// (resolving type aliases), and whether a slice layer was unwrapped.
func classifyKVKeyType(t types.Type) (isKey bool, isSlice bool) {
	if t == nil {
		return false, false
	}
	for {
		t = types.Unalias(t)
		switch tt := t.(type) {
		case *types.Pointer:
			t = tt.Elem()
		case *types.Slice:
			isSlice = true
			t = tt.Elem()
		default:
			named, ok := t.(*types.Named)
			if !ok {
				return false, false
			}
			obj := named.Obj()
			if obj != nil && obj.Pkg() != nil && obj.Pkg().Path() == kvPkgPath && obj.Name() == "Key" {
				return true, isSlice
			}
			return false, false
		}
	}
}

// classifyKVKeyExpr classifies expr as a kv.Key (or slice thereof), unwrapping
// explicit type conversions such as []byte(k) or any(k).
func classifyKVKeyExpr(info *types.Info, expr ast.Expr) (isKey bool, isSlice bool) {
	if expr == nil {
		return false, false
	}
	expr = ast.Unparen(expr)
	if isKey, isSlice = classifyKVKeyType(info.TypeOf(expr)); isKey {
		return true, isSlice
	}
	if call, ok := expr.(*ast.CallExpr); ok && len(call.Args) == 1 {
		if tv, ok := info.Types[ast.Unparen(call.Fun)]; ok && tv.IsType() {
			return classifyKVKeyExpr(info, call.Args[0])
		}
	}
	return false, false
}

func isKVKeyExpr(info *types.Info, expr ast.Expr) bool {
	isKey, _ := classifyKVKeyExpr(info, expr)
	return isKey
}

// isUnredactedKVKeyStringExpr detects direct string conversions of kv.Key passed
// to zap.String, such as k.String(), string(k), hex.EncodeToString(k), or
// fmt.Sprintf(..., k). Calls wrapped in redact.Key / redact.String return false.
func isUnredactedKVKeyStringExpr(info *types.Info, expr ast.Expr) bool {
	expr = ast.Unparen(expr)
	call, ok := expr.(*ast.CallExpr)
	if !ok {
		return false
	}
	callFun := ast.Unparen(call.Fun)
	// string(k) (must refer to the predeclared string type, not a shadowed identifier).
	if ident, ok := callFun.(*ast.Ident); ok && info.Uses[ident] == types.Universe.Lookup("string") && len(call.Args) == 1 {
		return isKVKeyExpr(info, call.Args[0])
	}
	sel, ok := callFun.(*ast.SelectorExpr)
	if !ok || sel.Sel == nil {
		return false
	}
	// k.String()
	if sel.Sel.Name == "String" && len(call.Args) == 0 && isKVKeyExpr(info, sel.X) {
		return true
	}
	fn, ok := info.Uses[sel.Sel].(*types.Func)
	if !ok || fn.Pkg() == nil {
		return false
	}
	pkgPath := fn.Pkg().Path()
	switch {
	case pkgPath == "encoding/hex" && fn.Name() == "EncodeToString" && len(call.Args) == 1:
		return isKVKeyExpr(info, call.Args[0])
	case pkgPath == "strings" && (fn.Name() == "ToUpper" || fn.Name() == "ToLower") && len(call.Args) == 1:
		return isUnredactedKVKeyStringExpr(info, call.Args[0])
	case pkgPath == "fmt" && (fn.Name() == "Sprintf" || fn.Name() == "Sprint" || fn.Name() == "Sprintln"):
		for _, arg := range call.Args {
			if isKVKeyExpr(info, arg) || isUnredactedKVKeyStringExpr(info, arg) {
				return true
			}
		}
	}
	return false
}

func init() {
	util.SkipAnalyzerByConfig(Analyzer)
	util.SkipAnalyzer(Analyzer)
}
