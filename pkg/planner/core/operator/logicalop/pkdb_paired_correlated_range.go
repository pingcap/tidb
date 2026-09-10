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
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/cardinality"
)

// PairedCorrelatedRangeStatsColumns returns the columns whose full statistics
// can be consumed by the paired correlated-range estimator. It intentionally
// returns no columns unless the join is statically eligible for that estimator.
func (p *LogicalJoin) PairedCorrelatedRangeStatsColumns() []*expression.Column {
	children := p.Children()
	if p.JoinType != InnerJoin || len(children) != 2 {
		return nil
	}
	pairedRange, ok := cardinality.MatchPairedCorrelatedRange(
		p.SCtx(),
		p.OtherConditions,
		[]*expression.Schema{children[0].Schema(), children[1].Schema()},
	)
	if !ok || !pairedRangeChildMaxOneRow(children[1-pairedRange.InnerChild]) {
		return nil
	}

	columns := []*expression.Column{pairedRange.InnerColumn}
	if !mysql.HasNotNullFlag(pairedRange.OuterColumn.RetType.GetFlag()) {
		columns = append(columns, pairedRange.OuterColumn)
	}
	return columns
}
