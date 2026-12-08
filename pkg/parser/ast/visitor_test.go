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
// See the License for the specific language governing permissions and
// limitations under the License.

package ast_test

import (
	"bytes"
	"embed"
	"fmt"
	goast "go/ast"
	goformat "go/format"
	goparser "go/parser"
	"go/token"
	"os"
	"sort"
	"strings"
	"testing"

	parserast "github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/test_driver"
	"github.com/stretchr/testify/require"
)

//go:embed *.go
var traversalSources embed.FS

type testInPlaceVisitor struct {
	enter func(parserast.Node) bool
	leave func(parserast.Node) bool
}

func (v *testInPlaceVisitor) Enter(n parserast.Node) bool {
	return v.enter(n)
}

func (v *testInPlaceVisitor) Leave(n parserast.Node) bool {
	return v.leave(n)
}

var _ parserast.InPlaceVisitor = (*testInPlaceVisitor)(nil)

type testVisitor struct {
	enter func(parserast.Node) (parserast.Node, bool)
	leave func(parserast.Node) (parserast.Node, bool)
}

func (v *testVisitor) Enter(n parserast.Node) (parserast.Node, bool) {
	return v.enter(n)
}

func (v *testVisitor) Leave(n parserast.Node) (parserast.Node, bool) {
	return v.leave(n)
}

type benchmarkVisitor struct{}

func (*benchmarkVisitor) Enter(n parserast.Node) (parserast.Node, bool) {
	return n, false
}

func (*benchmarkVisitor) Leave(n parserast.Node) (parserast.Node, bool) {
	return n, true
}

type benchmarkInPlaceVisitor struct{}

func (*benchmarkInPlaceVisitor) Enter(parserast.Node) bool {
	return false
}

func (*benchmarkInPlaceVisitor) Leave(parserast.Node) bool {
	return true
}

func BenchmarkVisitorTraversal(b *testing.B) {
	for _, replaceableNodes := range []int{10, 100, 500, 1000} {
		root := newBenchmarkSelect(replaceableNodes)
		visitedNodes := 0
		visitor := &testInPlaceVisitor{
			enter: func(parserast.Node) bool {
				visitedNodes++
				return false
			},
			leave: func(parserast.Node) bool {
				return true
			},
		}
		if !parserast.Walk(root, visitor) {
			b.Fatal("benchmark fixture traversal stopped")
		}
		if visitedNodes != replaceableNodes+1 {
			b.Fatalf("expected %d visited nodes, got %d", replaceableNodes+1, visitedNodes)
		}

		b.Run(fmt.Sprintf("%dReplaceableNodes", replaceableNodes), func(b *testing.B) {
			b.Run("Visitor", func(b *testing.B) {
				root := newBenchmarkSelect(replaceableNodes)
				visitor := &benchmarkVisitor{}
				var ok bool
				b.ReportAllocs()
				for b.Loop() {
					_, ok = root.Accept(visitor)
				}
				if !ok {
					b.Fatal("visitor traversal stopped")
				}
			})

			b.Run("Candidate", func(b *testing.B) {
				root := newBenchmarkSelect(replaceableNodes)
				visitor := &benchmarkInPlaceVisitor{}
				var ok bool
				b.ReportAllocs()
				for b.Loop() {
					ok = parserast.Walk(root, visitor)
				}
				if !ok {
					b.Fatal("in-place visitor traversal stopped")
				}
			})
		})
	}
}

// newBenchmarkSelect returns a select with exactly replaceableNodes children.
// The legacy Visitor writes every returned child back into its parent, while
// InPlaceVisitor traverses the same nodes without those framework writes.
func newBenchmarkSelect(replaceableNodes int) *parserast.SelectStmt {
	fields := make([]*parserast.SelectField, 0, replaceableNodes/3+1)
	remaining := replaceableNodes - 1 // SelectStmt.Fields accounts for one child.
	for remaining > 0 {
		switch {
		case remaining == 4:
			fields = append(fields,
				&parserast.SelectField{Expr: &parserast.DefaultExpr{}},
				&parserast.SelectField{Expr: &parserast.DefaultExpr{}},
			)
			remaining = 0
		case remaining >= 3:
			fields = append(fields, &parserast.SelectField{
				Expr: &parserast.ColumnNameExpr{Name: &parserast.ColumnName{}},
			})
			remaining -= 3
		case remaining == 2:
			fields = append(fields, &parserast.SelectField{Expr: &parserast.DefaultExpr{}})
			remaining = 0
		default:
			panic("replaceableNodes must be at least 3")
		}
	}
	return &parserast.SelectStmt{Fields: &parserast.FieldList{Fields: fields}}
}

func TestWalk(t *testing.T) {
	t.Run("benchmark_master_fixture_matches", func(t *testing.T) {
		candidateSource, err := traversalSources.ReadFile("visitor_test.go")
		require.NoError(t, err)
		masterSource, err := os.ReadFile("testdata/visitor_benchmark_master_test.go")
		require.NoError(t, err)

		require.Equal(t,
			normalizedFunction(t, "visitor_test.go", candidateSource, "newBenchmarkSelect"),
			normalizedFunction(t, "visitor_benchmark_master_test.go", masterSource, "newBenchmarkSelect"),
		)
	})

	t.Run("traversal_order", func(t *testing.T) {
		leafA := &parserast.DefaultExpr{}
		leafB := &parserast.DefaultExpr{}
		leafC := &parserast.DefaultExpr{}
		unary := &parserast.UnaryOperationExpr{V: leafA}
		root := &parserast.BetweenExpr{Expr: unary, Left: leafB, Right: leafC}

		var events []string
		visitor := &testInPlaceVisitor{
			enter: func(n parserast.Node) bool {
				events = append(events, "enter "+walkNodeName(n, root, unary, leafA, leafB, leafC))
				return false
			},
			leave: func(n parserast.Node) bool {
				events = append(events, "leave "+walkNodeName(n, root, unary, leafA, leafB, leafC))
				return true
			},
		}

		require.True(t, parserast.Walk(root, visitor))
		require.Equal(t, []string{
			"enter root",
			"enter unary",
			"enter A",
			"leave A",
			"leave unary",
			"enter B",
			"leave B",
			"enter C",
			"leave C",
			"leave root",
		}, events)
	})

	t.Run("skip_children", func(t *testing.T) {
		leafA := &parserast.DefaultExpr{}
		leafB := &parserast.DefaultExpr{}
		leafC := &parserast.DefaultExpr{}
		unary := &parserast.UnaryOperationExpr{V: leafA}
		root := &parserast.BetweenExpr{Expr: unary, Left: leafB, Right: leafC}

		var events []string
		visitor := &testInPlaceVisitor{
			enter: func(n parserast.Node) bool {
				events = append(events, "enter "+walkNodeName(n, root, unary, leafA, leafB, leafC))
				return n == unary
			},
			leave: func(n parserast.Node) bool {
				events = append(events, "leave "+walkNodeName(n, root, unary, leafA, leafB, leafC))
				return true
			},
		}

		require.True(t, parserast.Walk(root, visitor))
		require.Equal(t, []string{
			"enter root",
			"enter unary",
			"leave unary",
			"enter B",
			"leave B",
			"enter C",
			"leave C",
			"leave root",
		}, events)
	})

	t.Run("query_watch_skip_children", func(t *testing.T) {
		root := &parserast.AddQueryWatchStmt{
			QueryWatchOptionList: []*parserast.QueryWatchOption{{}},
		}
		var entered, left []parserast.Node
		visitor := &testInPlaceVisitor{
			enter: func(n parserast.Node) bool {
				entered = append(entered, n)
				return n == root
			},
			leave: func(n parserast.Node) bool {
				left = append(left, n)
				return true
			},
		}

		require.True(t, parserast.Walk(root, visitor))
		require.Equal(t, []parserast.Node{root}, entered)
		require.Equal(t, []parserast.Node{root}, left)
	})

	t.Run("stop_traversal", func(t *testing.T) {
		leafA := &parserast.DefaultExpr{}
		leafB := &parserast.DefaultExpr{}
		leafC := &parserast.DefaultExpr{}
		unary := &parserast.UnaryOperationExpr{V: leafA}
		root := &parserast.BetweenExpr{Expr: unary, Left: leafB, Right: leafC}

		var events []string
		visitor := &testInPlaceVisitor{
			enter: func(n parserast.Node) bool {
				events = append(events, "enter "+walkNodeName(n, root, unary, leafA, leafB, leafC))
				return false
			},
			leave: func(n parserast.Node) bool {
				events = append(events, "leave "+walkNodeName(n, root, unary, leafA, leafB, leafC))
				return n != leafB
			},
		}

		require.False(t, parserast.Walk(root, visitor))
		require.Equal(t, []string{
			"enter root",
			"enter unary",
			"enter A",
			"leave A",
			"leave unary",
			"enter B",
			"leave B",
		}, events)
	})

	t.Run("as_of_child_stop_propagation", func(t *testing.T) {
		t.Run("visitor", func(t *testing.T) {
			asOf := &parserast.AsOfClause{TsExpr: &test_driver.ValueExpr{}}
			root := &parserast.TableName{AsOf: asOf}
			visitor := &testVisitor{
				enter: func(n parserast.Node) (parserast.Node, bool) {
					return n, false
				},
				leave: func(n parserast.Node) (parserast.Node, bool) {
					return n, n != asOf
				},
			}

			_, ok := root.Accept(visitor)
			require.False(t, ok)
		})

		t.Run("in_place_visitor", func(t *testing.T) {
			asOf := &parserast.AsOfClause{TsExpr: &test_driver.ValueExpr{}}
			root := &parserast.TableName{AsOf: asOf}
			visitor := &testInPlaceVisitor{
				enter: func(parserast.Node) bool { return false },
				leave: func(n parserast.Node) bool {
					return n != asOf
				},
			}

			require.False(t, parserast.Walk(root, visitor))
		})
	})

	t.Run("in_place_mutation", func(t *testing.T) {
		column := &parserast.ColumnName{Name: parserast.NewCIStr("original")}
		root := &parserast.ColumnNameExpr{Name: column}
		visitor := &testInPlaceVisitor{
			enter: func(n parserast.Node) bool {
				if n == column {
					column.Name = parserast.NewCIStr("changed")
				}
				return false
			},
			leave: func(parserast.Node) bool {
				return true
			},
		}

		require.True(t, parserast.Walk(root, visitor))
		require.Equal(t, parserast.NewCIStr("changed"), column.Name)
	})

	t.Run("value_stored_child_mutates_original_storage", func(t *testing.T) {
		root := &parserast.SelectStmt{WindowSpecs: []parserast.WindowSpec{{}}}
		visitor := &testInPlaceVisitor{
			enter: func(n parserast.Node) bool {
				if spec, ok := n.(*parserast.WindowSpec); ok {
					spec.OnlyAlias = true
				}
				return false
			},
			leave: func(parserast.Node) bool {
				return true
			},
		}

		require.True(t, parserast.Walk(root, visitor))
		require.True(t, root.WindowSpecs[0].OnlyAlias)
	})

	t.Run("package_local_composite_is_allocation_free", func(t *testing.T) {
		root := newBenchmarkSelect(100)
		visitor := &benchmarkInPlaceVisitor{}
		var ok bool
		allocations := testing.AllocsPerRun(100, func() {
			ok = parserast.Walk(root, visitor)
		})
		require.True(t, ok)
		require.Zero(t, allocations)
	})

	t.Run("parser_driver_nodes", func(t *testing.T) {
		testCases := []struct {
			name string
			node parserast.Node
		}{
			{name: "test_driver_value_expr", node: &test_driver.ValueExpr{}},
			{name: "test_driver_param_marker_expr", node: &test_driver.ParamMarkerExpr{}},
		}

		for _, testCase := range testCases {
			t.Run(testCase.name, func(t *testing.T) {
				var events []string
				visitor := &testInPlaceVisitor{
					enter: func(node parserast.Node) bool {
						require.Same(t, testCase.node, node)
						events = append(events, "enter")
						return true
					},
					leave: func(node parserast.Node) bool {
						require.Same(t, testCase.node, node)
						events = append(events, "leave")
						return true
					},
				}

				require.True(t, parserast.Walk(testCase.node, visitor))
				require.Equal(t, []string{"enter", "leave"}, events)

				allocationVisitor := &benchmarkInPlaceVisitor{}
				var ok bool
				allocations := testing.AllocsPerRun(100, func() {
					ok = parserast.Walk(testCase.node, allocationVisitor)
				})
				require.True(t, ok)
				require.Zero(t, allocations)
			})
		}
	})

	t.Run("existing_visitor_replaces_child", func(t *testing.T) {
		original := &parserast.DefaultExpr{}
		replacement := &parserast.DefaultExpr{}
		root := &parserast.ParenthesesExpr{Expr: original}
		visitor := &testVisitor{
			enter: func(n parserast.Node) (parserast.Node, bool) {
				return n, false
			},
			leave: func(n parserast.Node) (parserast.Node, bool) {
				if n == original {
					return replacement, true
				}
				return n, true
			},
		}

		_, ok := root.Accept(visitor)
		require.True(t, ok)
		require.Same(t, replacement, root.Expr)
	})

	t.Run("fts_field_preserves_analyzer_on_expression_replacement", func(t *testing.T) {
		column := &parserast.ColumnNameExpr{Name: &parserast.ColumnName{}}
		field := &parserast.FTSQueryFieldExpr{Expr: column, ParserName: "NGRAM"}
		replacement := &parserast.BinaryOperationExpr{}
		node, ok := field.Accept(&testVisitor{
			enter: func(n parserast.Node) (parserast.Node, bool) { return n, false },
			leave: func(n parserast.Node) (parserast.Node, bool) {
				if n == column {
					return replacement, true
				}
				return n, true
			},
		})
		require.True(t, ok)
		require.Same(t, field, node)
		require.Same(t, replacement, field.Expr)
		require.Equal(t, "NGRAM", field.ParserName)
	})

	t.Run("existing_visitor_replaces_table_hints", func(t *testing.T) {
		original := &parserast.TableOptimizerHint{}
		replacement := &parserast.TableOptimizerHint{}
		root := &parserast.SelectStmt{TableHints: []*parserast.TableOptimizerHint{original}}
		visitor := &testVisitor{
			enter: func(n parserast.Node) (parserast.Node, bool) {
				return n, false
			},
			leave: func(n parserast.Node) (parserast.Node, bool) {
				if n == original {
					return replacement, true
				}
				return n, true
			},
		}

		_, ok := root.Accept(visitor)
		require.True(t, ok)
		require.Same(t, replacement, root.TableHints[0])
	})

	t.Run("no_framework_writes", func(t *testing.T) {
		child := &parserast.DefaultExpr{}
		root := &parserast.BetweenExpr{Expr: child, Left: &parserast.DefaultExpr{}, Right: &parserast.DefaultExpr{}}
		enteredChild := make(chan struct{})
		readerReady := make(chan struct{})
		releaseChild := make(chan struct{})
		readerDone := make(chan struct{})
		readerResult := make(chan parserast.ExprNode, 1)
		walkDone := make(chan bool, 1)
		visitor := &testInPlaceVisitor{
			enter: func(n parserast.Node) bool {
				if n == child {
					close(enteredChild)
					<-releaseChild
				}
				return false
			},
			leave: func(parserast.Node) bool {
				return true
			},
		}

		go func() {
			walkDone <- parserast.Walk(root, visitor)
		}()
		<-enteredChild
		go func() {
			close(readerReady)
			<-releaseChild
			readerResult <- root.Expr
			close(readerDone)
		}()
		<-readerReady
		close(releaseChild)
		<-readerDone
		require.Same(t, child, <-readerResult)
		require.True(t, <-walkDone)
	})
}

func normalizedFunction(t *testing.T, filename string, source []byte, name string) string {
	t.Helper()
	fset := token.NewFileSet()
	file, err := goparser.ParseFile(fset, filename, source, 0)
	require.NoError(t, err)
	for _, decl := range file.Decls {
		function, ok := decl.(*goast.FuncDecl)
		if !ok || function.Name.Name != name {
			continue
		}
		function.Doc = nil
		var normalized bytes.Buffer
		require.NoError(t, goformat.Node(&normalized, fset, function))
		return normalized.String()
	}
	require.FailNow(t, "function not found", "%s does not define %s", filename, name)
	return ""
}

func walkNodeName(n parserast.Node, root, unary, leafA, leafB, leafC parserast.Node) string {
	switch n {
	case root:
		return "root"
	case unary:
		return "unary"
	case leafA:
		return "A"
	case leafB:
		return "B"
	case leafC:
		return "C"
	default:
		return fmt.Sprintf("unexpected %T", n)
	}
}

type writebackCandidate struct {
	file     string
	line     int
	receiver string
	method   string
	lhs      string
	guarded  bool
}

type leafAcceptMethod struct {
	file     string
	line     int
	receiver string
	decl     *goast.FuncDecl
}

func TestWalkWritebackInventory(t *testing.T) {
	entries, err := traversalSources.ReadDir(".")
	require.NoError(t, err)

	var acceptCount, acceptInPlaceCount, legacyHelperCount int
	var functionsWithWritebacks int
	var candidates []writebackCandidate
	var cacheIssues []string
	var forbiddenSymbols []string
	var leafAcceptMethods []leafAcceptMethod
	var acceptInPlaceContractViolations []string
	var inPlaceStopContractViolations []string
	var inPlaceTraversalCallCount int
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}

		source, err := traversalSources.ReadFile(name)
		require.NoError(t, err)

		fset := token.NewFileSet()
		file, err := goparser.ParseFile(fset, name, source, 0)
		require.NoError(t, err)
		goast.Inspect(file, func(node goast.Node) bool {
			identifier, ok := node.(*goast.Ident)
			if !ok {
				return true
			}
			switch identifier.Name {
			case "shouldReplaceNode", "inPlaceVisitorMarker", "inPlaceVisitor":
				forbiddenSymbols = append(forbiddenSymbols, fmt.Sprintf("%s:%d %s", name, fset.Position(identifier.Pos()).Line, identifier.Name))
			}
			return true
		})
		for _, decl := range file.Decls {
			function, ok := decl.(*goast.FuncDecl)
			if !ok || function.Recv == nil || function.Body == nil {
				continue
			}

			switch function.Name.Name {
			case "Accept":
				acceptCount++
				if !hasChildTraversalCall(function.Body) {
					leafAcceptMethods = append(leafAcceptMethods, leafAcceptMethod{
						file:     name,
						line:     fset.Position(function.Pos()).Line,
						receiver: renderExpr(t, fset, function.Recv.List[0].Type),
						decl:     function,
					})
				}
			case "accept":
				if function.Type.Params == nil || len(function.Type.Params.List) != 1 ||
					renderExpr(t, fset, function.Type.Params.List[0].Type) != "Visitor" {
					continue
				}
				legacyHelperCount++
			case "AcceptInPlace":
				acceptInPlaceCount++
				if !hasAcceptInPlaceSkipChildrenGuard(function) {
					acceptInPlaceContractViolations = append(acceptInPlaceContractViolations, fmt.Sprintf(
						"%s:%d %s", name, fset.Position(function.Pos()).Line, renderExpr(t, fset, function.Recv.List[0].Type),
					))
				}
				callCount, violations := unpropagatedInPlaceTraversalCalls(function)
				inPlaceTraversalCallCount += callCount
				for _, call := range violations {
					inPlaceStopContractViolations = append(inPlaceStopContractViolations, fmt.Sprintf(
						"%s:%d %s", name, fset.Position(call.Pos()).Line, renderExpr(t, fset, call),
					))
				}
				continue
			case "acceptInPlace":
				callCount, violations := unpropagatedInPlaceTraversalCalls(function)
				inPlaceTraversalCallCount += callCount
				for _, call := range violations {
					inPlaceStopContractViolations = append(inPlaceStopContractViolations, fmt.Sprintf(
						"%s:%d %s", name, fset.Position(call.Pos()).Line, renderExpr(t, fset, call),
					))
				}
				continue
			default:
				continue
			}

			receiver := renderExpr(t, fset, function.Recv.List[0].Type)
			var functionCandidates []writebackCandidate
			collectWritebackCandidates(function.Body, func(lhs goast.Expr, guarded bool) {
				functionCandidates = append(functionCandidates, writebackCandidate{
					file:     name,
					line:     fset.Position(lhs.Pos()).Line,
					receiver: receiver,
					method:   function.Name.Name,
					lhs:      renderExpr(t, fset, lhs),
					guarded:  guarded,
				})
			})
			candidates = append(candidates, functionCandidates...)

			topLevelCaches, cacheCalls, cacheWrites := inspectReplacementModeCache(function.Body)
			if len(functionCandidates) > 0 {
				functionsWithWritebacks++
			}
			if topLevelCaches != 0 || cacheCalls != 0 || cacheWrites != 0 {
				cacheIssues = append(cacheIssues, fmt.Sprintf(
					"%s (%s).%s: top-level caches=%d calls=%d writes=%d",
					name, receiver, function.Name.Name, topLevelCaches, cacheCalls, cacheWrites,
				))
			}
		}
	}

	t.Run("stop_contract_checker_rejects_ignored_result", func(t *testing.T) {
		const source = `package fixture

func (n *fixtureNode) AcceptInPlace(v InPlaceVisitor) bool {
	n.First.AcceptInPlace(v)
	if n.Child.AcceptInPlace(v) {
		return true
	}
	return true
}`
		fset := token.NewFileSet()
		file, err := goparser.ParseFile(fset, "fixture.go", source, 0)
		require.NoError(t, err)
		function := file.Decls[0].(*goast.FuncDecl)

		callCount, violations := unpropagatedInPlaceTraversalCalls(function)
		require.Equal(t, 2, callCount)
		require.Len(t, violations, 2)
	})

	t.Run("leaf_accept_fast_path", func(t *testing.T) {
		sort.Slice(leafAcceptMethods, func(i, j int) bool {
			if leafAcceptMethods[i].file != leafAcceptMethods[j].file {
				return leafAcceptMethods[i].file < leafAcceptMethods[j].file
			}
			return leafAcceptMethods[i].line < leafAcceptMethods[j].line
		})
		require.Len(t, leafAcceptMethods, 72)

		var fastPaths []string
		for _, method := range leafAcceptMethods {
			if isLeafAcceptFastPath(method.decl) {
				fastPaths = append(fastPaths, method.receiver)
			}
		}
		require.ElementsMatch(t, []string{
			"*CancelDistributionJobStmt",
			"*ImportIntoActionStmt",
		}, fastPaths)
	})

<<<<<<< HEAD
	require.Equal(t, 213, acceptCount)
	require.Equal(t, 213, acceptInPlaceCount)
	require.Equal(t, 6, legacyHelperCount)
	require.Equal(t, 219, acceptCount+legacyHelperCount)
	require.Equal(t, 140, functionsWithWritebacks)
=======
	require.Equal(t, 228, acceptCount)
	require.Equal(t, 228, acceptInPlaceCount)
	require.Equal(t, 6, legacyHelperCount)
	require.Equal(t, 234, acceptCount+legacyHelperCount)
	require.Equal(t, 154, functionsWithWritebacks)
>>>>>>> c1919ac105d (parser: support per-column analyzers in FTS_MATCH_WORD (#74293))
	require.Empty(t, cacheIssues, "replacement-mode cache issues: %s", formatCacheIssues(cacheIssues))
	require.Empty(t, forbiddenSymbols, "removed in-place replacement symbols remain: %s", strings.Join(forbiddenSymbols, ", "))
	require.Empty(t, acceptInPlaceContractViolations,
		"AcceptInPlace methods must branch on Enter's skipChildren result and call Leave: %s",
		strings.Join(acceptInPlaceContractViolations, ", "))
	require.Positive(t, inPlaceTraversalCallCount)
	require.Empty(t, inPlaceStopContractViolations,
		"in-place child traversal results must stop the current traversal when false: %s",
		strings.Join(inPlaceStopContractViolations, ", "))
<<<<<<< HEAD
	require.Len(t, candidates, 271, "writeback candidates: %s", formatWritebackCandidates(candidates))
=======
	require.Len(t, candidates, 301, "writeback candidates: %s", formatWritebackCandidates(candidates))
>>>>>>> c1919ac105d (parser: support per-column analyzers in FTS_MATCH_WORD (#74293))

	var guarded []writebackCandidate
	for _, candidate := range candidates {
		if candidate.guarded {
			guarded = append(guarded, candidate)
		}
	}
	require.Empty(t, guarded, "guarded writebacks: %s", formatWritebackCandidates(guarded))
<<<<<<< HEAD
	require.Equal(t, 271, len(candidates)-len(guarded), "unguarded writebacks: %s", formatWritebackCandidates(candidates))
=======
	require.Equal(t, 301, len(candidates)-len(guarded), "unguarded writebacks: %s", formatWritebackCandidates(candidates))
>>>>>>> c1919ac105d (parser: support per-column analyzers in FTS_MATCH_WORD (#74293))
}

func unpropagatedInPlaceTraversalCalls(function *goast.FuncDecl) (int, []*goast.CallExpr) {
	allCalls := make(map[*goast.CallExpr]struct{})
	propagatedCalls := make(map[*goast.CallExpr]struct{})
	goast.Inspect(function.Body, func(node goast.Node) bool {
		call, ok := node.(*goast.CallExpr)
		if ok && isInPlaceTraversalCall(call) {
			allCalls[call] = struct{}{}
		}
		return true
	})
	goast.Inspect(function.Body, func(node goast.Node) bool {
		switch node := node.(type) {
		case *goast.ReturnStmt:
			if len(node.Results) != 1 {
				return true
			}
			if call, ok := unparen(node.Results[0]).(*goast.CallExpr); ok && isInPlaceTraversalCall(call) {
				propagatedCalls[call] = struct{}{}
			}
		case *goast.IfStmt:
			if call := stoppedInPlaceTraversalCall(node); call != nil {
				propagatedCalls[call] = struct{}{}
			}
		}
		return true
	})

	violations := make([]*goast.CallExpr, 0, len(allCalls))
	for call := range allCalls {
		if _, ok := propagatedCalls[call]; !ok {
			violations = append(violations, call)
		}
	}
	sort.Slice(violations, func(i, j int) bool { return violations[i].Pos() < violations[j].Pos() })
	return len(allCalls), violations
}

func stoppedInPlaceTraversalCall(statement *goast.IfStmt) *goast.CallExpr {
	if len(statement.Body.List) != 1 {
		return nil
	}
	result, ok := statement.Body.List[0].(*goast.ReturnStmt)
	if !ok || len(result.Results) != 1 || !isIdentifierNamed(result.Results[0], "false") {
		return nil
	}
	return falseStoppingInPlaceTraversalCall(statement.Cond)
}

func falseStoppingInPlaceTraversalCall(condition goast.Expr) *goast.CallExpr {
	condition = unparen(condition)
	if conjunction, ok := condition.(*goast.BinaryExpr); ok && conjunction.Op == token.LAND {
		if containsInPlaceTraversalCall(conjunction.X) {
			return nil
		}
		return falseStoppingInPlaceTraversalCall(conjunction.Y)
	}
	negation, ok := condition.(*goast.UnaryExpr)
	if !ok || negation.Op != token.NOT {
		return nil
	}
	call, ok := unparen(negation.X).(*goast.CallExpr)
	if !ok || !isInPlaceTraversalCall(call) {
		return nil
	}
	return call
}

func containsInPlaceTraversalCall(node goast.Node) bool {
	var found bool
	goast.Inspect(node, func(node goast.Node) bool {
		call, ok := node.(*goast.CallExpr)
		if ok && isInPlaceTraversalCall(call) {
			found = true
			return false
		}
		return true
	})
	return found
}

func isInPlaceTraversalCall(call *goast.CallExpr) bool {
	selector, ok := call.Fun.(*goast.SelectorExpr)
	return ok && len(call.Args) == 1 &&
		(selector.Sel.Name == "AcceptInPlace" || selector.Sel.Name == "acceptInPlace")
}

func unparen(expression goast.Expr) goast.Expr {
	for {
		parenthesized, ok := expression.(*goast.ParenExpr)
		if !ok {
			return expression
		}
		expression = parenthesized.X
	}
}

func hasAcceptInPlaceSkipChildrenGuard(function *goast.FuncDecl) bool {
	if len(function.Recv.List) != 1 || len(function.Recv.List[0].Names) != 1 ||
		function.Type.Params == nil || len(function.Type.Params.List) != 1 || len(function.Type.Params.List[0].Names) != 1 ||
		len(function.Body.List) == 0 {
		return false
	}
	receiverName := function.Recv.List[0].Names[0].Name
	visitorName := function.Type.Params.List[0].Names[0].Name

	guard, ok := function.Body.List[0].(*goast.IfStmt)
	if !ok || guard.Else != nil || len(guard.Body.List) != 1 {
		return false
	}
	assignment, ok := guard.Init.(*goast.AssignStmt)
	if !ok || assignment.Tok != token.DEFINE || len(assignment.Lhs) != 1 || len(assignment.Rhs) != 1 {
		return false
	}
	skipChildren, ok := assignment.Lhs[0].(*goast.Ident)
	if !ok || !isIdentifierNamed(guard.Cond, skipChildren.Name) ||
		!isMethodCall(assignment.Rhs[0], visitorName, "Enter", receiverName) || countMethodCalls(function.Body, visitorName, "Enter") != 1 {
		return false
	}
	returnStatement, ok := guard.Body.List[0].(*goast.ReturnStmt)
	return ok && len(returnStatement.Results) == 1 && isMethodCall(returnStatement.Results[0], visitorName, "Leave", receiverName)
}

func countMethodCalls(body *goast.BlockStmt, receiver, method string) int {
	count := 0
	goast.Inspect(body, func(node goast.Node) bool {
		call, ok := node.(*goast.CallExpr)
		if !ok {
			return true
		}
		selector, ok := call.Fun.(*goast.SelectorExpr)
		if ok && selector.Sel.Name == method && isIdentifierNamed(selector.X, receiver) {
			count++
		}
		return true
	})
	return count
}

func hasChildTraversalCall(body *goast.BlockStmt) bool {
	var found bool
	goast.Inspect(body, func(node goast.Node) bool {
		call, ok := node.(*goast.CallExpr)
		if !ok {
			return true
		}
		selector, ok := call.Fun.(*goast.SelectorExpr)
		if ok {
			switch selector.Sel.Name {
			case "Accept", "accept":
				found = true
				return false
			case "Enter":
				if len(call.Args) == 1 {
					if _, childSelector := call.Args[0].(*goast.SelectorExpr); childSelector {
						found = true
						return false
					}
				}
			}
		}
		return true
	})
	return found
}

func isLeafAcceptFastPath(function *goast.FuncDecl) bool {
	if len(function.Recv.List) != 1 || len(function.Recv.List[0].Names) != 1 || len(function.Body.List) != 2 {
		return false
	}
	receiverName := function.Recv.List[0].Names[0].Name

	assignment, ok := function.Body.List[0].(*goast.AssignStmt)
	if !ok || assignment.Tok != token.DEFINE || len(assignment.Lhs) != 2 || len(assignment.Rhs) != 1 {
		return false
	}
	newNode, ok := assignment.Lhs[0].(*goast.Ident)
	if !ok || newNode.Name != "newNode" || !isIdentifierNamed(assignment.Lhs[1], "_") ||
		!isVisitorCall(assignment.Rhs[0], "Enter", receiverName) {
		return false
	}

	returnStatement, ok := function.Body.List[1].(*goast.ReturnStmt)
	return ok && len(returnStatement.Results) == 1 && isVisitorCall(returnStatement.Results[0], "Leave", newNode.Name)
}

func isVisitorCall(expr goast.Expr, method, argument string) bool {
	return isMethodCall(expr, "v", method, argument)
}

func isMethodCall(expr goast.Expr, receiver, method, argument string) bool {
	call, ok := expr.(*goast.CallExpr)
	if !ok || len(call.Args) != 1 || !isIdentifierNamed(call.Args[0], argument) {
		return false
	}
	selector, ok := call.Fun.(*goast.SelectorExpr)
	return ok && selector.Sel.Name == method && isIdentifierNamed(selector.X, receiver)
}

func isIdentifierNamed(expr goast.Expr, name string) bool {
	identifier, ok := expr.(*goast.Ident)
	return ok && identifier.Name == name
}

func inspectReplacementModeCache(body *goast.BlockStmt) (topLevelCaches, cacheCalls, cacheWrites int) {
	for _, statement := range body.List {
		if isReplacementModeCacheInitialization(statement) {
			topLevelCaches++
		}
	}

	goast.Inspect(body, func(node goast.Node) bool {
		switch node := node.(type) {
		case *goast.CallExpr:
			if isShouldReplaceNodeCall(node) {
				cacheCalls++
			}
		case *goast.AssignStmt:
			for _, lhs := range node.Lhs {
				if isReplacementModeIdentifier(lhs) {
					cacheWrites++
				}
			}
		case *goast.IncDecStmt:
			if isReplacementModeIdentifier(node.X) {
				cacheWrites++
			}
		case *goast.RangeStmt:
			if isReplacementModeIdentifier(node.Key) {
				cacheWrites++
			}
			if isReplacementModeIdentifier(node.Value) {
				cacheWrites++
			}
		}
		return true
	})
	return topLevelCaches, cacheCalls, cacheWrites
}

func isReplacementModeCacheInitialization(statement goast.Stmt) bool {
	assignment, ok := statement.(*goast.AssignStmt)
	return ok &&
		assignment.Tok == token.DEFINE &&
		len(assignment.Lhs) == 1 &&
		len(assignment.Rhs) == 1 &&
		isReplacementModeIdentifier(assignment.Lhs[0]) &&
		isShouldReplaceNodeCall(assignment.Rhs[0])
}

func collectWritebackCandidates(body *goast.BlockStmt, add func(goast.Expr, bool)) {
	goast.Walk(writebackVisitor{add: add}, body)
}

type writebackVisitor struct {
	guarded bool
	add     func(goast.Expr, bool)
}

func (v writebackVisitor) Visit(node goast.Node) goast.Visitor {
	if node == nil {
		return nil
	}

	if ifStmt, ok := node.(*goast.IfStmt); ok {
		if ifStmt.Init != nil {
			goast.Walk(v, ifStmt.Init)
		}
		goast.Walk(v, ifStmt.Cond)
		goast.Walk(writebackVisitor{guarded: v.guarded || isReplacementModeIdentifier(ifStmt.Cond), add: v.add}, ifStmt.Body)
		if ifStmt.Else != nil {
			goast.Walk(v, ifStmt.Else)
		}
		return nil
	}

	if assign, ok := node.(*goast.AssignStmt); ok {
		for _, lhs := range assign.Lhs {
			if _, isIdentifier := lhs.(*goast.Ident); !isIdentifier {
				v.add(lhs, v.guarded)
			}
		}
	}
	return v
}

func isShouldReplaceNodeCall(expr goast.Expr) bool {
	call, ok := expr.(*goast.CallExpr)
	if !ok {
		return false
	}
	name, ok := call.Fun.(*goast.Ident)
	if !ok || name.Name != "shouldReplaceNode" || len(call.Args) != 1 {
		return false
	}
	argument, ok := call.Args[0].(*goast.Ident)
	return ok && argument.Name == "v"
}

func isReplacementModeIdentifier(expr goast.Expr) bool {
	identifier, ok := expr.(*goast.Ident)
	return ok && identifier.Name == "replaceNode"
}

func renderExpr(t *testing.T, fset *token.FileSet, expr goast.Expr) string {
	t.Helper()
	var buffer bytes.Buffer
	require.NoError(t, goformat.Node(&buffer, fset, expr))
	return buffer.String()
}

func formatWritebackCandidates(candidates []writebackCandidate) string {
	if len(candidates) == 0 {
		return "none"
	}
	var buffer bytes.Buffer
	for i, candidate := range candidates {
		if i > 0 {
			buffer.WriteString(", ")
		}
		fmt.Fprintf(&buffer, "%s:%d (%s).%s %s", candidate.file, candidate.line, candidate.receiver, candidate.method, candidate.lhs)
	}
	return buffer.String()
}

func formatCacheIssues(issues []string) string {
	if len(issues) == 0 {
		return "none"
	}
	const maxIssues = 10
	if len(issues) <= maxIssues {
		return strings.Join(issues, ", ")
	}
	return fmt.Sprintf("%s, and %d more", strings.Join(issues[:maxIssues], ", "), len(issues)-maxIssues)
}
