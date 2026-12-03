// Copyright 2017 PingCAP, Inc.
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
	"slices"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
	"github.com/pingcap/tidb/pkg/planner/util"
)

// preparePossibleProperties traverses the plan tree by a post-order method,
// recursively calls base.LogicalPlan PreparePossibleProperties interface.
func preparePossibleProperties(lp base.LogicalPlan) [][]*expression.Column {
	childrenProperties := make([][][]*expression.Column, 0, len(lp.Children()))
	for _, child := range lp.Children() {
		if ds, ok := child.(*logicalop.DataSource); ok {
			// Only these consumers can use a narrower ordinary index reader.
			// Pass-through and positional consumers keep the full child schema.
			switch lp.(type) {
			case *logicalop.LogicalProjection, *logicalop.LogicalAggregation, *logicalop.LogicalJoin,
				*logicalop.LogicalTopN, *logicalop.LogicalLimit:
				ds.PartialIndexParentSchema = lp.Schema()
			}
		}
		childrenProperties = append(childrenProperties, preparePossibleProperties(child))
		if proj, ok := lp.(*logicalop.LogicalProjection); ok {
			prepareProjectedTopNIndexSchema(proj, child)
		}
	}
	return lp.PreparePossibleProperties(lp.Schema(), childrenProperties...)
}

// A v8.5 TopN forwards its child's schema. When a projection consumes that
// TopN, only projected columns, order keys and partition keys are required.
// Keep them in the child's order for PhysicalLimit.ResolveIndices.
func prepareProjectedTopNIndexSchema(proj *logicalop.LogicalProjection, child base.LogicalPlan) {
	topN, ok := child.(*logicalop.LogicalTopN)
	if !ok {
		return
	}
	ds, ok := topN.Children()[0].(*logicalop.DataSource)
	if !ok || !slices.ContainsFunc(ds.PossibleAccessPaths, func(path *util.AccessPath) bool {
		return path.NotNullPredicate != nil
	}) {
		return
	}
	required := expression.ExtractColumnsFromExpressions(nil, proj.Exprs, nil)
	for _, item := range topN.ByItems {
		required = append(required, expression.ExtractColumns(item.Expr)...)
	}
	for _, item := range topN.GetPartitionBy() {
		required = append(required, item.Col)
	}
	needed := expression.NewSchema(required...)
	output := expression.NewSchema()
	for _, col := range ds.Schema().Columns {
		if needed.Contains(col) {
			output.Append(col)
		}
	}
	if output.Len() > 0 {
		ds.PartialIndexParentSchema = output
	}
}
