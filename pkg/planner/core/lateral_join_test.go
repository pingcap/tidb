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

package core

import (
	"context"
	"testing"

	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
	"github.com/pingcap/tidb/pkg/planner/core/resolve"
	"github.com/pingcap/tidb/pkg/planner/util/coretestsdk"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
	"github.com/stretchr/testify/require"
)

// TestLateralJoinPlanBuilding tests that LATERAL joins build LogicalApply plans correctly
func TestLateralJoinPlanBuilding(t *testing.T) {
	s := coretestsdk.CreatePlannerSuiteElems()
	defer s.Close()
	ctx := context.Background()

	testCases := []struct {
		name              string
		sql               string
		expectApply       bool
		expectError       bool
		expectedErrorCode int
	}{
		{
			name:        "LATERAL with comma syntax builds LogicalApply",
			sql:         "SELECT * FROM t, LATERAL (SELECT t.a) AS dt",
			expectApply: true,
		},
		{
			name:        "LATERAL with LEFT JOIN builds LogicalApply",
			sql:         "SELECT * FROM t LEFT JOIN LATERAL (SELECT t.b) AS dt ON true",
			expectApply: true,
		},
		{
			name:        "LATERAL with CROSS JOIN builds LogicalApply",
			sql:         "SELECT * FROM t CROSS JOIN LATERAL (SELECT t.a + t.b as sum) AS dt",
			expectApply: true,
		},
		{
			name:        "LATERAL with RIGHT JOIN not yet supported",
			sql:         "SELECT * FROM t RIGHT JOIN LATERAL (SELECT t.a) AS dt ON true",
			expectError: true,
		},
		{
			name:        "Non-LATERAL derived table does not build LogicalApply",
			sql:         "SELECT * FROM t, (SELECT a FROM t) AS dt",
			expectApply: false,
		},
		{
			name:        "LATERAL with correlation builds LogicalApply",
			sql:         "SELECT * FROM t t1, LATERAL (SELECT * FROM t WHERE t.a = t1.a) AS dt",
			expectApply: true,
		},
		{
			name:        "Multiple LATERAL joins",
			sql:         "SELECT * FROM t, LATERAL (SELECT t.a) AS dt1, LATERAL (SELECT t.b) AS dt2",
			expectApply: true,
		},
		{
			name:        "LATERAL with aggregate and correlation",
			sql:         "SELECT * FROM t t1, LATERAL (SELECT COUNT(*) FROM t WHERE t.a = t1.a) AS dt",
			expectApply: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := s.GetParser().ParseOneStmt(tc.sql, "", "")
			require.NoError(t, err, "Failed to parse SQL: %s", tc.sql)

			nodeW := resolve.NewNodeW(stmt)
			p, err := BuildLogicalPlanForTest(ctx, s.GetSCtx(), nodeW, s.GetIS())

			if tc.expectError {
				require.Error(t, err, "Expected error for: %s", tc.sql)
				if tc.expectedErrorCode != 0 {
					require.True(t, plannererrors.ErrInvalidLateralJoin.Equal(err),
						"Expected ErrInvalidLateralJoin error, got: %v", err)
				}
				return
			}

			require.NoError(t, err, "Failed to build plan for: %s", tc.sql)
			require.NotNil(t, p)

			// Check if LogicalApply is in the plan
			lp, ok := p.(base.LogicalPlan)
			require.True(t, ok, "Expected Plan to be LogicalPlan")
			hasApply := findLogicalApply(lp)

			if tc.expectApply {
				require.True(t, hasApply, "Expected LogicalApply in plan for: %s\nPlan: %s", tc.sql, ToString(p))
			} else {
				require.False(t, hasApply, "Did not expect LogicalApply in plan for: %s\nPlan: %s", tc.sql, ToString(p))
			}
		})
	}
}

// TestLateralJoinOptimization tests decorrelation and optimization behavior
func TestLateralJoinOptimization(t *testing.T) {
	s := coretestsdk.CreatePlannerSuiteElems()
	defer s.Close()
	ctx := context.Background()

	testCases := []struct {
		name string
		sql  string
	}{
		{
			name: "Simple LATERAL may decorrelate",
			sql:  "SELECT * FROM t, LATERAL (SELECT 1 as x) AS dt",
		},
		{
			name: "LATERAL with correlation attempts decorrelation",
			sql:  "SELECT * FROM t, LATERAL (SELECT t.a) AS dt",
		},
		{
			name: "LATERAL with aggregate stays as Apply",
			sql:  "SELECT * FROM t t1, LATERAL (SELECT COUNT(*) FROM t WHERE t.a = t1.a) AS dt",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := s.GetParser().ParseOneStmt(tc.sql, "", "")
			require.NoError(t, err)

			nodeW := resolve.NewNodeW(stmt)
			p, err := BuildLogicalPlanForTest(ctx, s.GetSCtx(), nodeW, s.GetIS())
			require.NoError(t, err)
			require.NotNil(t, p)

			// Verify plan is valid
			require.NotNil(t, p.Schema())
		})
	}
}

// TestLateralJoinReordering tests that LATERAL joins prevent join reordering
func TestLateralJoinReordering(t *testing.T) {
	s := coretestsdk.CreatePlannerSuiteElems()
	defer s.Close()
	ctx := context.Background()

	testCases := []struct {
		name             string
		sql              string
		expectApply      bool
		expectedMinApply int // minimum number of Apply nodes expected
	}{
		{
			name:             "Multiple LATERAL joins prevent reordering",
			sql:              "SELECT * FROM t, LATERAL (SELECT t.a) AS dt1, LATERAL (SELECT t.b) AS dt2",
			expectApply:      true,
			expectedMinApply: 2, // Two LATERAL subqueries → two Apply nodes
		},
		{
			name:             "LATERAL with multiple left tables",
			sql:              "SELECT * FROM t t1, t t2, LATERAL (SELECT t1.a + t2.a) AS dt",
			expectApply:      true,
			expectedMinApply: 1,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := s.GetParser().ParseOneStmt(tc.sql, "", "")
			require.NoError(t, err)

			nodeW := resolve.NewNodeW(stmt)
			p, err := BuildLogicalPlanForTest(ctx, s.GetSCtx(), nodeW, s.GetIS())
			require.NoError(t, err)
			require.NotNil(t, p)

			lp, ok := p.(base.LogicalPlan)
			require.True(t, ok, "Expected Plan to be LogicalPlan")
			hasApply := findLogicalApply(lp)
			if tc.expectApply {
				require.True(t, hasApply, "Expected LogicalApply in plan")
				applyCount := countLogicalApply(lp)
				require.GreaterOrEqual(t, applyCount, tc.expectedMinApply,
					"Expected at least %d Apply nodes, got %d", tc.expectedMinApply, applyCount)
			}
		})
	}
}

// TestLateralJoinSchemaResolution tests column resolution in LATERAL joins
func TestLateralJoinSchemaResolution(t *testing.T) {
	s := coretestsdk.CreatePlannerSuiteElems()
	defer s.Close()
	ctx := context.Background()

	testCases := []struct {
		name        string
		sql         string
		expectError bool
	}{
		{
			name:        "LATERAL can reference left-side columns",
			sql:         "SELECT * FROM t, LATERAL (SELECT t.a + 1 AS x) AS dt",
			expectError: false,
		},
		{
			name:        "LATERAL with WHERE clause",
			sql:         "SELECT * FROM t t1, LATERAL (SELECT * FROM t WHERE t.a = t1.a) AS dt WHERE dt.b > 10",
			expectError: false,
		},
		{
			name:        "Nested LATERAL subquery",
			sql:         "SELECT * FROM t, LATERAL (SELECT * FROM (SELECT t.a) AS inner_dt) AS dt",
			expectError: false,
		},
		{
			name:        "Deep join tree - LATERAL sees all left tables",
			sql:         "SELECT * FROM t AS t1 JOIN t AS t2 ON t1.a=t2.a JOIN t AS t3 ON t2.b=t3.b, LATERAL (SELECT t1.c, t3.d) AS dt",
			expectError: false,
		},
		{
			name:        "Deep join tree with USING - LATERAL sees columns from all tables",
			sql:         "SELECT * FROM t AS t1 JOIN t AS t2 USING(a) JOIN t AS t3 ON t2.b=t3.b, LATERAL (SELECT t1.c, t3.d) AS dt",
			expectError: false,
		},
		{
			name:        "Deep join tree with USING - LATERAL sees merged USING column by table qualifier",
			sql:         "SELECT * FROM t AS t1 JOIN t AS t2 USING(a) JOIN t AS t3 ON t2.b=t3.b, LATERAL (SELECT t1.a, t3.d) AS dt",
			expectError: false,
		},
		{
			name:        "NATURAL JOIN in deep tree - LATERAL sees all columns",
			sql:         "SELECT * FROM t AS t1 NATURAL JOIN t AS t2 JOIN t AS t3 ON t1.b=t3.b, LATERAL (SELECT t1.c, t3.d) AS dt",
			expectError: false,
		},
		{
			name:        "Simple USING - LATERAL references merged column by table qualifier",
			sql:         "SELECT * FROM t AS t1 JOIN t AS t2 USING(a), LATERAL (SELECT t2.a) AS dt",
			expectError: false,
		},
		{
			name:        "Deep tree with USING - LATERAL references merged column by table qualifier",
			sql:         "SELECT * FROM t AS t1 JOIN t AS t2 USING(a) JOIN t AS t3 ON t1.b=t3.b, LATERAL (SELECT t2.a, t3.d) AS dt",
			expectError: false,
		},
		{
			name:        "Deep tree with NATURAL - LATERAL references merged column by table qualifier",
			sql:         "SELECT * FROM t AS t1 NATURAL JOIN t AS t2 JOIN t AS t3 ON t1.b=t3.b, LATERAL (SELECT t2.a, t3.d) AS dt",
			expectError: false,
		},
		{
			name:        "Nested LATERAL - second LATERAL sees first LATERAL columns",
			sql:         "SELECT * FROM t, LATERAL (SELECT t.a) AS dt1, LATERAL (SELECT dt1.a) AS dt2",
			expectError: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := s.GetParser().ParseOneStmt(tc.sql, "", "")
			require.NoError(t, err)

			nodeW := resolve.NewNodeW(stmt)
			p, err := BuildLogicalPlanForTest(ctx, s.GetSCtx(), nodeW, s.GetIS())

			if tc.expectError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.NotNil(t, p)
			}
		})
	}
}

// TestLateralJoinExplain tests EXPLAIN output for LATERAL joins
func TestLateralJoinExplain(t *testing.T) {
	s := coretestsdk.CreatePlannerSuiteElems()
	defer s.Close()
	ctx := context.Background()

	sql := "SELECT * FROM t, LATERAL (SELECT t.a) AS dt"
	stmt, err := s.GetParser().ParseOneStmt(sql, "", "")
	require.NoError(t, err)

	nodeW := resolve.NewNodeW(stmt)
	p, err := BuildLogicalPlanForTest(ctx, s.GetSCtx(), nodeW, s.GetIS())
	require.NoError(t, err)
	require.NotNil(t, p)

	// Verify plan string representation
	planStr := ToString(p)
	require.NotEmpty(t, planStr)

	// LATERAL should use Apply operator
	lp, ok := p.(base.LogicalPlan)
	require.True(t, ok, "Expected Plan to be LogicalPlan")
	require.True(t, findLogicalApply(lp))
}

// TestLateralJoinErrorPaths tests various error scenarios
func TestLateralJoinErrorPaths(t *testing.T) {
	s := coretestsdk.CreatePlannerSuiteElems()
	defer s.Close()
	ctx := context.Background()

	testCases := []struct {
		name              string
		sql               string
		expectError       bool
		expectedErrorCode int
	}{
		{
			name:        "RIGHT JOIN with LATERAL not yet supported",
			sql:         "SELECT * FROM t RIGHT JOIN LATERAL (SELECT t.a) AS dt ON true",
			expectError: true,
		},
		{
			name:        "LEFT JOIN with LATERAL is valid",
			sql:         "SELECT * FROM t LEFT JOIN LATERAL (SELECT t.a) AS dt ON true",
			expectError: false,
		},
		{
			name:        "CROSS JOIN with LATERAL is valid",
			sql:         "SELECT * FROM t CROSS JOIN LATERAL (SELECT t.a) AS dt",
			expectError: false,
		},
		{
			name:        "INNER JOIN with LATERAL is valid",
			sql:         "SELECT * FROM t JOIN LATERAL (SELECT t.a) AS dt ON true",
			expectError: false,
		},
		{
			name:        "Comma syntax with LATERAL is valid",
			sql:         "SELECT * FROM t, LATERAL (SELECT t.a) AS dt",
			expectError: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := s.GetParser().ParseOneStmt(tc.sql, "", "")
			require.NoError(t, err, "Failed to parse: %s", tc.sql)

			nodeW := resolve.NewNodeW(stmt)
			p, err := BuildLogicalPlanForTest(ctx, s.GetSCtx(), nodeW, s.GetIS())

			if tc.expectError {
				require.Error(t, err, "Expected error for: %s", tc.sql)
				if tc.expectedErrorCode != 0 {
					require.True(t, plannererrors.ErrInvalidLateralJoin.Equal(err),
						"Expected ErrInvalidLateralJoin error, got: %v", err)
				}
			} else {
				require.NoError(t, err, "Unexpected error for: %s", tc.sql)
				require.NotNil(t, p)
			}
		})
	}
}

// TestLateralJoinEdgeCases tests edge cases and corner scenarios
func TestLateralJoinEdgeCases(t *testing.T) {
	s := coretestsdk.CreatePlannerSuiteElems()
	defer s.Close()
	ctx := context.Background()

	testCases := []struct {
		name        string
		sql         string
		expectError bool
	}{
		{
			name:        "LATERAL with constant subquery",
			sql:         "SELECT * FROM t, LATERAL (SELECT 1) AS dt",
			expectError: false,
		},
		{
			name:        "LATERAL with empty result set",
			sql:         "SELECT * FROM t, LATERAL (SELECT t.a WHERE false) AS dt",
			expectError: false,
		},
		{
			name:        "LATERAL with UNION",
			sql:         "SELECT * FROM t, LATERAL (SELECT t.a UNION SELECT t.b) AS dt",
			expectError: false,
		},
		{
			name:        "LATERAL referencing multiple columns",
			sql:         "SELECT * FROM t, LATERAL (SELECT t.a, t.b, t.c) AS dt",
			expectError: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := s.GetParser().ParseOneStmt(tc.sql, "", "")
			require.NoError(t, err, "Failed to parse: %s", tc.sql)

			nodeW := resolve.NewNodeW(stmt)
			_, err = BuildLogicalPlanForTest(ctx, s.GetSCtx(), nodeW, s.GetIS())

			if tc.expectError {
				require.Error(t, err, "Expected error for: %s", tc.sql)
			} else {
				require.NoError(t, err, "Unexpected error for: %s", tc.sql)
			}
		})
	}
}

// TestLateralJoinWithAggregates tests LATERAL with aggregate functions
func TestLateralJoinWithAggregates(t *testing.T) {
	s := coretestsdk.CreatePlannerSuiteElems()
	defer s.Close()
	ctx := context.Background()

	testCases := []struct {
		name string
		sql  string
	}{
		{
			name: "LATERAL with COUNT",
			sql:  "SELECT * FROM t t1, LATERAL (SELECT COUNT(*) as cnt FROM t WHERE t.a = t1.a) AS dt",
		},
		{
			name: "LATERAL with SUM",
			sql:  "SELECT * FROM t t1, LATERAL (SELECT SUM(a) as total FROM t WHERE t.a = t1.a) AS dt",
		},
		{
			name: "LATERAL with GROUP BY",
			sql:  "SELECT * FROM t t1, LATERAL (SELECT t.b, COUNT(*) FROM t WHERE t.a = t1.a GROUP BY t.b) AS dt",
		},
		{
			name: "LATERAL with MAX/MIN",
			sql:  "SELECT * FROM t t1, LATERAL (SELECT MAX(a), MIN(b) FROM t WHERE t.a = t1.a) AS dt",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := s.GetParser().ParseOneStmt(tc.sql, "", "")
			require.NoError(t, err)

			nodeW := resolve.NewNodeW(stmt)
			p, err := BuildLogicalPlanForTest(ctx, s.GetSCtx(), nodeW, s.GetIS())
			require.NoError(t, err)
			require.NotNil(t, p)

			// Should use LogicalApply for correlated aggregates
			lp, ok := p.(base.LogicalPlan)
			require.True(t, ok, "Expected Plan to be LogicalPlan")
			require.True(t, findLogicalApply(lp), "Expected LogicalApply for: %s", tc.sql)
		})
	}
}

// TestLateralJoinComplexScenarios tests complex real-world LATERAL join patterns
func TestLateralJoinComplexScenarios(t *testing.T) {
	s := coretestsdk.CreatePlannerSuiteElems()
	defer s.Close()
	ctx := context.Background()

	testCases := []struct {
		name string
		sql  string
	}{
		{
			name: "LATERAL with nested aggregates",
			sql:  "SELECT * FROM t t1, LATERAL (SELECT AVG(cnt) FROM (SELECT COUNT(*) as cnt FROM t WHERE t.a = t1.a GROUP BY t.b) sub) AS dt",
		},
		{
			name: "Multiple LATERAL with comma syntax",
			sql:  "SELECT * FROM t t1, LATERAL (SELECT t1.a) AS dt1, LATERAL (SELECT t1.b) AS dt2",
		},
		{
			name: "LATERAL with complex WHERE conditions",
			sql:  "SELECT * FROM t t1, LATERAL (SELECT * FROM t WHERE t.a = t1.a AND t.b > t1.b OR t.c < t1.c) AS dt",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := s.GetParser().ParseOneStmt(tc.sql, "", "")
			require.NoError(t, err, "Failed to parse: %s", tc.sql)

			nodeW := resolve.NewNodeW(stmt)
			p, err := BuildLogicalPlanForTest(ctx, s.GetSCtx(), nodeW, s.GetIS())
			require.NoError(t, err, "Failed to build plan for: %s", tc.sql)
			require.NotNil(t, p)

			// Verify plan is well-formed
			require.NotNil(t, p.Schema())
		})
	}
}

// TestLateralJoinScopeIsolationForNonLateralDerivedTable verifies that adding a
// LATERAL sibling does not make non-LATERAL derived tables see outer columns.
func TestLateralJoinScopeIsolationForNonLateralDerivedTable(t *testing.T) {
	s := coretestsdk.CreatePlannerSuiteElems()
	defer s.Close()
	ctx := context.Background()

	sql := "SELECT * FROM t AS t1 JOIN ((SELECT t1.a) AS s JOIN LATERAL (SELECT 1) AS l ON true) ON true"
	stmt, err := s.GetParser().ParseOneStmt(sql, "", "")
	require.NoError(t, err)

	nodeW := resolve.NewNodeW(stmt)
	_, err = BuildLogicalPlanForTest(ctx, s.GetSCtx(), nodeW, s.GetIS())
	require.Error(t, err, "non-LATERAL derived table must not capture outer columns")
	require.Contains(t, err.Error(), "Unknown column 't1.a' in 'field list'")
}

// TestLateralJoinDecorrelateWithUSINGAndON verifies that DecorrelateSolver correctly
// identifies correlated columns on merged USING columns when the outer plan is wrapped
// by LogicalSelection (from ON clauses). Without the fix, CorCols would be empty and
// the Apply would be incorrectly rewritten to a Join, producing wrong results.
func TestLateralJoinDecorrelateWithUSINGAndON(t *testing.T) {
	s := coretestsdk.CreatePlannerSuiteElems()
	defer s.Close()
	ctx := context.Background()

	// t1 JOIN t2 USING(a) produces a merged column; JOIN t3 ON ... wraps in LogicalSelection.
	// The LATERAL subquery references t2.a (the merged column).
	sql := "SELECT * FROM t AS t1 JOIN t AS t2 USING(a) JOIN t AS t3 ON t2.b=t3.b, LATERAL (SELECT COUNT(*) AS c FROM t AS t4 WHERE t4.a=t2.a) AS dt"
	stmt, err := s.GetParser().ParseOneStmt(sql, "", "")
	require.NoError(t, err)

	nodeW := resolve.NewNodeW(stmt)
	p, err := BuildLogicalPlanForTest(ctx, s.GetSCtx(), nodeW, s.GetIS())
	require.NoError(t, err)

	lp, ok := p.(base.LogicalPlan)
	require.True(t, ok)

	// Run DecorrelateSolver on the plan.
	solver := &DecorrelateSolver{}
	optimized, _, err := solver.Optimize(ctx, lp)
	require.NoError(t, err)

	// The LATERAL subquery correlates on t2.a, so it must remain a LogicalApply
	// after decorrelation (not be converted to a plain Join).
	apply := findFirstLogicalApply(optimized)
	require.NotNil(t, apply, "Expected LogicalApply to survive decorrelation")
	require.Greater(t, len(apply.CorCols), 0,
		"CorCols must not be empty; the LATERAL subquery references a merged USING column")
}

// TestLeftJoinLateralBuildsOuterApply verifies that LEFT JOIN LATERAL produces a
// LeftOuterJoin Apply whose inner columns are nullable: the LATERAL subquery may
// return no row for an outer row, and that row is then NULL-extended.
func TestLeftJoinLateralBuildsOuterApply(t *testing.T) {
	s := coretestsdk.CreatePlannerSuiteElems()
	defer s.Close()
	ctx := context.Background()

	// t.a is NOT NULL in the test schema, so the inner side carries the flag until
	// the outer join clears it.
	sql := "SELECT * FROM t AS t1 LEFT JOIN LATERAL (SELECT a FROM t AS t2 WHERE t2.a=t1.a) AS dt ON TRUE"
	stmt, err := s.GetParser().ParseOneStmt(sql, "", "")
	require.NoError(t, err)

	nodeW := resolve.NewNodeW(stmt)
	p, err := BuildLogicalPlanForTest(ctx, s.GetSCtx(), nodeW, s.GetIS())
	require.NoError(t, err)

	lp, ok := p.(base.LogicalPlan)
	require.True(t, ok)
	apply := findFirstLogicalApply(lp)
	require.NotNil(t, apply, "LEFT JOIN LATERAL must build a LogicalApply")
	require.Equal(t, base.LeftOuterJoin, apply.JoinType)
	require.True(t, apply.IsLateral)

	outerLen := apply.Children()[0].Schema().Len()
	for i := outerLen; i < apply.Schema().Len(); i++ {
		require.False(t, mysql.HasNotNullFlag(apply.Schema().Columns[i].RetType.GetFlag()),
			"inner column %d of a LEFT JOIN LATERAL must be nullable", i)
	}
	// FullSchema's left half is the left child's own FullSchema, which is longer than
	// Children()[0].Schema() when the outer side is a USING/NATURAL join, so it needs its
	// own offset, derived the way buildLateralJoin derives it.
	require.NotNil(t, apply.FullSchema)
	outerFullLen := outerLen
	if lFullSchema, _ := findJoinFullSchema(apply.Children()[0]); lFullSchema != nil {
		outerFullLen = lFullSchema.Len()
	}
	for i := outerFullLen; i < apply.FullSchema.Len(); i++ {
		require.False(t, mysql.HasNotNullFlag(apply.FullSchema.Columns[i].RetType.GetFlag()),
			"inner FullSchema column %d of a LEFT JOIN LATERAL must be nullable", i)
	}
}

// Helper functions

// findLogicalApply recursively searches for LogicalApply in a plan tree
func findLogicalApply(p base.LogicalPlan) bool {
	if p == nil {
		return false
	}

	if _, ok := p.(*logicalop.LogicalApply); ok {
		return true
	}

	for _, child := range p.Children() {
		if findLogicalApply(child) {
			return true
		}
	}

	return false
}

// findFirstLogicalApply finds the first LogicalApply in a plan tree
func findFirstLogicalApply(p base.LogicalPlan) *logicalop.LogicalApply {
	if p == nil {
		return nil
	}

	if apply, ok := p.(*logicalop.LogicalApply); ok {
		return apply
	}

	for _, child := range p.Children() {
		if apply := findFirstLogicalApply(child); apply != nil {
			return apply
		}
	}

	return nil
}

// countLogicalApply counts the number of LogicalApply operators in a plan tree
func countLogicalApply(p base.LogicalPlan) int {
	if p == nil {
		return 0
	}

	count := 0
	if _, ok := p.(*logicalop.LogicalApply); ok {
		count = 1
	}

	for _, child := range p.Children() {
		count += countLogicalApply(child)
	}

	return count
}

// TestRecursiveCTEWithLateralOrderByLimit tests that ORDER BY and LIMIT are allowed
// within LATERAL subqueries in recursive CTEs
func TestRecursiveCTEWithLateralOrderByLimit(t *testing.T) {
	s := coretestsdk.CreatePlannerSuiteElems()
	defer s.Close()
	ctx := context.Background()

	testCases := []struct {
		name        string
		sql         string
		expectError bool
		errorMsg    string
	}{
		{
			name: "Recursive CTE with LATERAL ORDER BY - should work",
			sql: `
WITH RECURSIVE hierarchy AS (
  SELECT a, b FROM t WHERE a = 1
  UNION ALL
  SELECT n.a, n.b
  FROM hierarchy h
  CROSS JOIN LATERAL (
    SELECT a, b FROM t WHERE a = h.a + 1
    ORDER BY b DESC
    LIMIT 3
  ) AS n
  WHERE h.a < 5
)
SELECT * FROM hierarchy`,
			expectError: false,
		},
		{
			name: "Recursive CTE with LATERAL LIMIT only - should work",
			sql: `
WITH RECURSIVE cte AS (
  SELECT a FROM t WHERE a = 1
  UNION ALL
  SELECT n.a
  FROM cte c
  CROSS JOIN LATERAL (
    SELECT a FROM t WHERE a = c.a + 1
    LIMIT 5
  ) AS n
)
SELECT * FROM cte`,
			expectError: false,
		},
		{
			name: "Recursive CTE with LATERAL ORDER BY only - should work",
			sql: `
WITH RECURSIVE cte AS (
  SELECT a, b FROM t WHERE a = 1
  UNION ALL
  SELECT n.a, n.b
  FROM cte c
  CROSS JOIN LATERAL (
    SELECT a, b FROM t WHERE a = c.a + 1
    ORDER BY b ASC
  ) AS n
)
SELECT * FROM cte`,
			expectError: false,
		},
		{
			name: "Recursive CTE with non-LATERAL ORDER BY - should fail",
			sql: `
WITH RECURSIVE cte AS (
  SELECT a FROM t WHERE a = 1
  UNION ALL
  (SELECT t.a FROM t, cte WHERE t.a = cte.a + 1 ORDER BY t.a)
)
SELECT * FROM cte`,
			expectError: true,
			errorMsg:    "ORDER BY / LIMIT in recursive query block",
		},
		{
			name: "Recursive CTE with non-LATERAL LIMIT - should fail",
			sql: `
WITH RECURSIVE cte AS (
  SELECT a FROM t WHERE a = 1
  UNION ALL
  (SELECT t.a FROM t, cte WHERE t.a = cte.a + 1 LIMIT 10)
)
SELECT * FROM cte`,
			expectError: true,
			errorMsg:    "ORDER BY / LIMIT in recursive query block",
		},
		{
			name: "Recursive CTE with set operation LIMIT - should fail",
			sql: `
WITH RECURSIVE cte AS (
  SELECT a FROM t WHERE a = 1
  UNION ALL
  (SELECT cte.a + 1 AS a FROM cte WHERE cte.a < 3 UNION ALL SELECT cte.a + 10 FROM cte WHERE cte.a < 3 LIMIT 1)
)
SELECT * FROM cte`,
			expectError: true,
			errorMsg:    "ORDER BY / LIMIT in recursive query block",
		},
		{
			name: "Recursive CTE with set operation ORDER BY - should fail",
			sql: `
WITH RECURSIVE cte AS (
  SELECT a FROM t WHERE a = 1
  UNION ALL
  (SELECT cte.a + 1 AS a FROM cte WHERE cte.a < 3 UNION ALL SELECT cte.a + 10 FROM cte WHERE cte.a < 3 ORDER BY 1)
)
SELECT * FROM cte`,
			expectError: true,
			errorMsg:    "ORDER BY / LIMIT in recursive query block",
		},
		{
			name: "Recursive CTE with set operation without ORDER BY/LIMIT - should work",
			sql: `
WITH RECURSIVE cte AS (
  SELECT a FROM t WHERE a = 1
  UNION ALL
  (SELECT cte.a + 1 AS a FROM cte WHERE cte.a < 3 UNION ALL SELECT cte.a + 10 FROM cte WHERE cte.a < 3)
)
SELECT * FROM cte`,
			expectError: false,
		},
		{
			name: "Recursive CTE with set operation LIMIT in the seed part - should work",
			sql: `
WITH RECURSIVE cte AS (
  (SELECT 1 AS a UNION ALL SELECT 2 ORDER BY 1 LIMIT 1)
  UNION ALL
  SELECT cte.a + 1 FROM cte WHERE cte.a < 3
)
SELECT * FROM cte`,
			expectError: false,
		},
		{
			name: "Recursive CTE with nested set operation LIMIT - should fail",
			sql: `
WITH RECURSIVE cte AS (
  SELECT a FROM t WHERE a = 1
  UNION ALL
  (SELECT cte.a + 1 AS a FROM cte WHERE cte.a < 3 UNION ALL (SELECT cte.a + 10 FROM cte WHERE cte.a < 3 UNION ALL SELECT cte.a + 10 FROM cte WHERE cte.a < 3 LIMIT 1))
)
SELECT * FROM cte`,
			expectError: true,
			errorMsg:    "ORDER BY / LIMIT in recursive query block",
		},
		{
			name: "Recursive CTE with nested set operation ORDER BY - should fail",
			sql: `
WITH RECURSIVE cte AS (
  SELECT a FROM t WHERE a = 1
  UNION ALL
  ((SELECT cte.a + 1 AS a FROM cte WHERE cte.a < 3 UNION ALL SELECT cte.a + 10 FROM cte WHERE cte.a < 3 ORDER BY 1) UNION ALL SELECT cte.a + 10 FROM cte WHERE cte.a < 3)
)
SELECT * FROM cte`,
			expectError: true,
			errorMsg:    "ORDER BY / LIMIT in recursive query block",
		},
		{
			name: "Recursive CTE with set operation LIMIT nested in INTERSECT - should fail",
			sql: `
WITH RECURSIVE cte AS (
  SELECT a FROM t WHERE a = 1
  UNION ALL
  (SELECT cte.a + 1 AS a FROM cte WHERE cte.a < 3 INTERSECT (SELECT cte.a + 10 FROM cte WHERE cte.a < 3 UNION ALL SELECT cte.a + 10 FROM cte WHERE cte.a < 3 LIMIT 1))
)
SELECT * FROM cte`,
			expectError: true,
			errorMsg:    "ORDER BY / LIMIT in recursive query block",
		},
		{
			name: "Recursive CTE with set operation LIMIT nested two levels deep - should fail",
			sql: `
WITH RECURSIVE cte AS (
  SELECT a FROM t WHERE a = 1
  UNION ALL
  (SELECT cte.a + 1 AS a FROM cte WHERE cte.a < 3 UNION ALL (SELECT cte.a + 10 FROM cte WHERE cte.a < 3 UNION ALL (SELECT cte.a + 10 FROM cte WHERE cte.a < 3 UNION ALL SELECT cte.a + 10 FROM cte WHERE cte.a < 3 LIMIT 1)))
)
SELECT * FROM cte`,
			expectError: true,
			errorMsg:    "ORDER BY / LIMIT in recursive query block",
		},
		{
			name: "Recursive CTE with nested set operation without ORDER BY/LIMIT - should work",
			sql: `
WITH RECURSIVE cte AS (
  SELECT a FROM t WHERE a = 1
  UNION ALL
  (SELECT cte.a + 1 AS a FROM cte WHERE cte.a < 3 UNION ALL (SELECT cte.a + 10 FROM cte WHERE cte.a < 3 UNION ALL SELECT cte.a + 10 FROM cte WHERE cte.a < 3))
)
SELECT * FROM cte`,
			expectError: false,
		},
		{
			name: "Recursive CTE with nested set operation LIMIT in the seed part - should work",
			sql: `
WITH RECURSIVE cte AS (
  (SELECT 1 AS a UNION ALL (SELECT 2 UNION ALL SELECT 3 ORDER BY 1 LIMIT 1))
  UNION ALL
  SELECT cte.a + 1 AS a FROM cte WHERE cte.a < 3
)
SELECT * FROM cte`,
			expectError: false,
		},
		{
			name: "Recursive CTE with set operation ORDER BY/LIMIT in a derived table - should work",
			sql: `
WITH RECURSIVE cte AS (
  SELECT a FROM t WHERE a = 1
  UNION ALL
  (SELECT cte.a + dt.a FROM cte JOIN (SELECT 1 AS a UNION ALL SELECT 2 ORDER BY 1 LIMIT 1) dt WHERE cte.a < 3 UNION ALL SELECT cte.a + 10 FROM cte WHERE cte.a < 3)
)
SELECT * FROM cte`,
			expectError: false,
		},
		{
			name: "Recursive CTE with nested set operation ORDER BY/LIMIT in a derived table - should work",
			sql: `
WITH RECURSIVE cte AS (
  SELECT a FROM t WHERE a = 1
  UNION ALL
  (SELECT cte.a + dt.a FROM cte JOIN (SELECT 1 AS a UNION ALL (SELECT 1 AS a UNION ALL SELECT 2 ORDER BY 1 LIMIT 1)) dt WHERE cte.a < 3 UNION ALL SELECT cte.a + 10 FROM cte WHERE cte.a < 3)
)
SELECT * FROM cte`,
			expectError: false,
		},
		{
			name: "Recursive CTE with nested set operation ORDER BY/LIMIT in a subquery - should work",
			sql: `
WITH RECURSIVE cte AS (
  SELECT a FROM t WHERE a = 1
  UNION ALL
  (SELECT cte.a + 1 FROM cte WHERE cte.a < 3 AND cte.a IN (SELECT 1 UNION ALL (SELECT 1 AS a UNION ALL SELECT 2 ORDER BY 1 LIMIT 1)) UNION ALL SELECT cte.a + 10 FROM cte WHERE cte.a < 3)
)
SELECT * FROM cte`,
			expectError: false,
		},
		{
			name: "Recursive CTE with set operation ORDER BY/LIMIT in LATERAL - should work",
			sql: `
WITH RECURSIVE cte AS (
  SELECT a FROM t WHERE a = 1
  UNION ALL
  (SELECT dt.a FROM cte, LATERAL (SELECT cte.a + 1 AS a UNION ALL (SELECT cte.a + 2 UNION ALL SELECT cte.a + 3 ORDER BY 1 LIMIT 1)) dt WHERE cte.a < 3 UNION ALL SELECT cte.a + 10 FROM cte WHERE cte.a < 3)
)
SELECT * FROM cte`,
			expectError: false,
		},
		{
			name: "Recursive CTE with comma LATERAL and ORDER BY/LIMIT - should work",
			sql: `
WITH RECURSIVE hierarchy AS (
  SELECT a, b FROM t WHERE a = 1
  UNION ALL
  SELECT n.a, n.b
  FROM hierarchy h,
  LATERAL (
    SELECT a, b FROM t WHERE a = h.a + 1
    ORDER BY b DESC
    LIMIT 2
  ) AS n
)
SELECT * FROM hierarchy`,
			expectError: false,
		},
		{
			name: "Recursive CTE with multiple comma LATERAL and ORDER BY/LIMIT - should work",
			sql: `
WITH RECURSIVE cte AS (
  SELECT a FROM t WHERE a = 1
  UNION ALL
  SELECT n2.a
  FROM cte c,
  LATERAL (
    SELECT a FROM t WHERE a = c.a + 1
    ORDER BY a
    LIMIT 2
  ) AS n1,
  LATERAL (
    SELECT a FROM t WHERE a = n1.a + 1
    ORDER BY a DESC
    LIMIT 1
  ) AS n2
)
SELECT * FROM cte`,
			expectError: false,
		},
		{
			name: "Recursive CTE with non-LATERAL subquery with ORDER BY - should fail",
			sql: `
WITH RECURSIVE cte AS (
  SELECT a FROM t WHERE a = 1
  UNION ALL
  SELECT a FROM (
    SELECT a FROM t, cte WHERE t.a = cte.a + 1
    ORDER BY a
  ) AS sub
)
SELECT * FROM cte`,
			expectError: true,
			errorMsg:    "ORDER BY / LIMIT in recursive query block",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := s.GetParser().ParseOneStmt(tc.sql, "", "")
			require.NoError(t, err, "Failed to parse SQL: %s", tc.sql)

			nodeW := resolve.NewNodeW(stmt)
			p, err := BuildLogicalPlanForTest(ctx, s.GetSCtx(), nodeW, s.GetIS())

			if tc.expectError {
				require.Error(t, err, "Expected error for: %s", tc.sql)
				if tc.errorMsg != "" {
					require.Contains(t, err.Error(), tc.errorMsg, "Error message mismatch")
				}
			} else {
				require.NoError(t, err, "Unexpected error for: %s\nError: %v", tc.sql, err)
				require.NotNil(t, p, "Plan should not be nil")
			}
		})
	}
}

// TestLateralJoinMySQLCompatibility tests MySQL-compatible behaviors for LATERAL joins
func TestLateralJoinMySQLCompatibility(t *testing.T) {
	s := coretestsdk.CreatePlannerSuiteElems()
	defer s.Close()
	ctx := context.Background()

	testCases := []struct {
		name        string
		sql         string
		expectError bool
		errorMsg    string
	}{
		{
			// RIGHT JOIN LATERAL not yet supported (planned for PR 3)
			name:        "RIGHT JOIN LATERAL not yet supported",
			sql:         "SELECT * FROM t RIGHT JOIN LATERAL (SELECT 1 AS x) AS dt ON true",
			expectError: true,
			errorMsg:    "RIGHT JOIN is not supported with LATERAL",
		},
		{
			// LATERAL should see derived table alias columns
			name:        "LATERAL references derived table alias column",
			sql:         "SELECT * FROM (SELECT a FROM t) AS j, LATERAL (SELECT j.a) AS dt",
			expectError: false,
		},
		{
			// Inner table aliases from derived tables must NOT leak to LATERAL
			name:        "Inner alias t1 must not leak from derived table",
			sql:         "SELECT * FROM (SELECT t1.a FROM t AS t1 JOIN t AS t2 USING(a)) AS j, LATERAL (SELECT t1.a) AS dt",
			expectError: true,
			errorMsg:    "Unknown column",
		},
		{
			// Inner table aliases from derived tables must NOT leak to LATERAL
			name:        "Inner alias t2 must not leak from derived table",
			sql:         "SELECT * FROM (SELECT t1.a FROM t AS t1 JOIN t AS t2 USING(a)) AS j, LATERAL (SELECT t2.a) AS dt",
			expectError: true,
			errorMsg:    "Unknown column",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := s.GetParser().ParseOneStmt(tc.sql, "", "")
			require.NoError(t, err, "Failed to parse SQL: %s", tc.sql)

			nodeW := resolve.NewNodeW(stmt)
			_, err = BuildLogicalPlanForTest(ctx, s.GetSCtx(), nodeW, s.GetIS())

			if tc.expectError {
				require.Error(t, err, "Expected error for: %s", tc.sql)
				if tc.errorMsg != "" {
					require.Contains(t, err.Error(), tc.errorMsg, "Error message mismatch for: %s", tc.sql)
				}
			} else {
				require.NoError(t, err, "Unexpected error for: %s\nError: %v", tc.sql, err)
			}
		})
	}
}
