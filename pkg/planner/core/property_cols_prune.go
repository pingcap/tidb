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
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
)

// preparePossibleProperties traverses the plan tree by a post-order method,
// recursively calls base.LogicalPlan PreparePossibleProperties interface.
func preparePossibleProperties(lp base.LogicalPlan) [][]*expression.Column {
	childrenProperties := make([][][]*expression.Column, 0, len(lp.Children()))
	for _, child := range lp.Children() {
<<<<<<< HEAD
		childrenProperties = append(childrenProperties, preparePossibleProperties(child))
=======
		if ds, ok := child.(*logicalop.DataSource); ok {
			// Only these consumers can use a narrower ordinary index reader.
			// Pass-through and positional consumers keep the full child schema.
			switch lp.(type) {
			case *logicalop.LogicalProjection, *logicalop.LogicalAggregation, *logicalop.LogicalJoin,
				*logicalop.LogicalTopN, *logicalop.LogicalLimit:
				ds.PartialIndexParentSchema = lp.Schema()
			}
		}
		childProps := preparePossibleProperties(child)
		if childProps == nil {
			childProps = &base.PossiblePropertiesInfo{}
		}
		childrenProperties = append(childrenProperties, childProps)
>>>>>>> 15c040c615d (planner: allow single-scan index reads for IS NOT NULL partial indexes (#73740))
	}
	return lp.PreparePossibleProperties(lp.Schema(), childrenProperties...)
}
