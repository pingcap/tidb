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

package logicalop

import (
	"math"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/rule/util"
	"github.com/pingcap/tidb/pkg/planner/property"
)

// capInnerJoinCardinalityByUniqueKey applies a semantic upper bound to the
// final output cardinality without changing the equality-only candidate count.
//
// A side can match at most one row when its equality join columns together
// with columns fixed to constants cover a unique key. For example, after
// filtering a table with UNIQUE(a, b) by a = 1, joining on b cannot produce
// more rows than the other side has.
func capInnerJoinCardinalityByUniqueKey(
	count float64,
	children []base.LogicalPlan,
	childStats []*property.StatsInfo,
	leftJoinKeys, rightJoinKeys []*expression.Column,
) float64 {
	if len(children) != 2 || len(childStats) != 2 || childStats[0] == nil || childStats[1] == nil {
		return count
	}
	if dataSourceLookupIsUnique(children[0], leftJoinKeys) {
		count = math.Min(count, childStats[1].RowCount)
	}
	if dataSourceLookupIsUnique(children[1], rightJoinKeys) {
		count = math.Min(count, childStats[0].RowCount)
	}
	return count
}

func dataSourceLookupIsUnique(child base.LogicalPlan, joinKeys []*expression.Column) bool {
	dataSource, ok := child.(*DataSource)
	if !ok || len(joinKeys) == 0 {
		return false
	}

	joinKeyColumns := make(map[int64]struct{}, len(joinKeys))
	for _, joinKey := range joinKeys {
		joinKeyColumns[joinKey.UniqueID] = struct{}{}
	}

	schema := dataSource.Schema().Clone()
	schema.Keys = nil
	schema.UniqueKeys = nil
	dataSource.BuildKeyInfo(schema, nil)
	// Keep the established equality-only estimate when the join keys already
	// cover a unique key. The cap is for the narrower case where predicates on
	// the data source complete a composite unique key.
	if util.CheckMaxOneRowCond(joinKeyColumns, schema) {
		return false
	}

	boundColumns := make(map[int64]struct{}, len(joinKeys)+len(dataSource.AllConds))
	for columnID := range joinKeyColumns {
		boundColumns[columnID] = struct{}{}
	}
	for _, condition := range dataSource.AllConds {
		column, ok := columnEqualToConstant(condition)
		if ok {
			boundColumns[column.UniqueID] = struct{}{}
		}
	}
	return util.CheckMaxOneRowCond(boundColumns, schema)
}

func columnEqualToConstant(condition expression.Expression) (*expression.Column, bool) {
	scalar, ok := condition.(*expression.ScalarFunction)
	if !ok || scalar.FuncName.L != ast.EQ || len(scalar.GetArgs()) != 2 {
		return nil, false
	}
	for index, argument := range scalar.GetArgs() {
		column, isColumn := argument.(*expression.Column)
		if !isColumn {
			continue
		}
		if _, isConstant := scalar.GetArgs()[1-index].(*expression.Constant); isConstant {
			return column, true
		}
	}
	return nil, false
}
