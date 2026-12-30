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

package util

import (
	"bytes"
	goast "go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const parserFormatImportPath = "github.com/pingcap/tidb/pkg/parser/format"

// TestRestoreCtxBoundary forbids calling (*format.RestoreCtx).WriteString or
// WriteName outside pkg/parser/ and pkg/types/parser_driver/. Non-AST callers
// should use format.QuoteIdent / format.QuoteIdentWithANSIQuotes / format.QuoteString.
func TestRestoreCtxBoundary(t *testing.T) {
	_, thisFile, _, ok := runtime.Caller(0)
	require.True(t, ok)
	repoRoot := filepath.Join(filepath.Dir(thisFile), "..", "..")
	if _, err := os.Stat(filepath.Join(repoRoot, "go.mod")); err != nil {
		t.Skip("repository root not available in test sandbox")
	}

	var violations []string
	fset := token.NewFileSet()
	err := filepath.WalkDir(repoRoot, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(repoRoot, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if d.IsDir() {
			switch rel {
			case ".git", "vendor", "pkg/parser", "pkg/types/parser_driver":
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(rel, ".go") || strings.HasSuffix(rel, "_test.go") || strings.HasSuffix(rel, "_generated.go") {
			return nil
		}
		content, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if !bytes.Contains(content, []byte(parserFormatImportPath)) {
			return nil
		}
		f, err := parser.ParseFile(fset, path, content, 0)
		if err != nil {
			return err
		}
		formatAliases := map[string]struct{}{}
		for _, imp := range f.Imports {
			importPath, err := strconv.Unquote(imp.Path.Value)
			if err != nil || importPath != parserFormatImportPath {
				continue
			}
			if imp.Name != nil && imp.Name.Name != "_" && imp.Name.Name != "." {
				formatAliases[imp.Name.Name] = struct{}{}
			} else if imp.Name == nil {
				formatAliases["format"] = struct{}{}
			}
		}
		if len(formatAliases) == 0 {
			return nil
		}

		isRestoreCtxType := func(expr goast.Expr) bool {
			star, ok := expr.(*goast.StarExpr)
			if !ok {
				return false
			}
			sel, ok := star.X.(*goast.SelectorExpr)
			if !ok {
				return false
			}
			pkgIdent, ok := sel.X.(*goast.Ident)
			if !ok || sel.Sel.Name != "RestoreCtx" {
				return false
			}
			_, matched := formatAliases[pkgIdent.Name]
			return matched
		}

		isNewRestoreCtxCall := func(expr goast.Expr) bool {
			call, ok := expr.(*goast.CallExpr)
			if !ok {
				return false
			}
			sel, ok := call.Fun.(*goast.SelectorExpr)
			if !ok || sel.Sel.Name != "NewRestoreCtx" {
				return false
			}
			pkgIdent, ok := sel.X.(*goast.Ident)
			if !ok {
				return false
			}
			_, matched := formatAliases[pkgIdent.Name]
			return matched
		}

		// Track struct fields typed *format.RestoreCtx and local/param variables.
		restoreFields := map[string]struct{}{}
		goast.Inspect(f, func(n goast.Node) bool {
			st, ok := n.(*goast.StructType)
			if !ok || st.Fields == nil {
				return true
			}
			for _, field := range st.Fields.List {
				if isRestoreCtxType(field.Type) {
					for _, name := range field.Names {
						restoreFields[name.Name] = struct{}{}
					}
				}
			}
			return true
		})

		checkExprIsRestoreCtx := func(expr goast.Expr, vars map[string]struct{}) bool {
			switch x := expr.(type) {
			case *goast.Ident:
				_, ok := vars[x.Name]
				return ok
			case *goast.SelectorExpr:
				_, ok := restoreFields[x.Sel.Name]
				return ok
			case *goast.CallExpr:
				return isNewRestoreCtxCall(x)
			}
			return false
		}

		checkBody := func(body *goast.BlockStmt, params *goast.FieldList) {
			if body == nil {
				return
			}
			vars := map[string]struct{}{}
			if params != nil {
				for _, field := range params.List {
					if isRestoreCtxType(field.Type) {
						for _, name := range field.Names {
							vars[name.Name] = struct{}{}
						}
					}
				}
			}
			goast.Inspect(body, func(n goast.Node) bool {
				switch node := n.(type) {
				case *goast.AssignStmt:
					for i, rhs := range node.Rhs {
						if i < len(node.Lhs) && isNewRestoreCtxCall(rhs) {
							if lhs, ok := node.Lhs[i].(*goast.Ident); ok {
								vars[lhs.Name] = struct{}{}
							}
						}
					}
				case *goast.ValueSpec:
					if isRestoreCtxType(node.Type) {
						for _, name := range node.Names {
							vars[name.Name] = struct{}{}
						}
					}
					for i, val := range node.Values {
						if i < len(node.Names) && isNewRestoreCtxCall(val) {
							vars[node.Names[i].Name] = struct{}{}
						}
					}
				case *goast.CallExpr:
					sel, ok := node.Fun.(*goast.SelectorExpr)
					if !ok {
						return true
					}
					if sel.Sel.Name != "WriteString" && sel.Sel.Name != "WriteName" {
						return true
					}
					if checkExprIsRestoreCtx(sel.X, vars) {
						pos := fset.Position(sel.Pos())
						violations = append(violations, rel+":"+strconv.Itoa(pos.Line)+": (*format.RestoreCtx)."+sel.Sel.Name)
					}
				}
				return true
			})
		}

		for _, decl := range f.Decls {
			if fn, ok := decl.(*goast.FuncDecl); ok {
				checkBody(fn.Body, fn.Type.Params)
			}
		}
		return nil
	})
	require.NoError(t, err)
	require.Empty(t, violations, "disallowed RestoreCtx.WriteString/WriteName calls outside pkg/parser/ and pkg/types/parser_driver/")
}
