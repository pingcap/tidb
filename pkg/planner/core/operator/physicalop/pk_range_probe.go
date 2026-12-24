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

package physicalop

import (
	"strings"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/planner/util/utilfuncp"
)

// PKRangeProbe lets the executor bound the handles a scan has to read.
// Every row the scan returns satisfies EqConds, which fix the leading columns
// of Index. The index columns they leave free, if any, are primary key
// columns in primary key order, so the entries Index holds under the key
// EqConds select are ordered by handle. The executor reads the first and the
// last of them when the scan starts: a table scan skips the parts of the
// table outside the two handles, an index lookup skips the table lookup of
// the index entries outside them. The probe never changes which plan is
// chosen.
type PKRangeProbe struct {
	Index *model.IndexInfo
	// EqConds hold one `column = constant` condition per leading index
	// column, in index column order. The constants may be parameter markers.
	EqConds []expression.Expression
	// IdxCols and IdxColLens describe those leading index columns for the ranger.
	IdxCols    []*expression.Column
	IdxColLens []int
}

// PKRangeBound limits the record keys of a table scan to [Lo, Hi). Empty is
// set when no row can match.
type PKRangeBound struct {
	Lo, Hi kv.Key
	Empty  bool
}

// Intersect returns the parts of ranges within the bound.
func (b *PKRangeBound) Intersect(ranges []kv.KeyRange) []kv.KeyRange {
	result := make([]kv.KeyRange, 0, len(ranges))
	if b.Empty {
		return result
	}
	for _, r := range ranges {
		start, end := r.StartKey, r.EndKey
		if start.Cmp(b.Lo) < 0 {
			start = b.Lo
		}
		if len(end) == 0 || end.Cmp(b.Hi) > 0 {
			end = b.Hi
		}
		if start.Cmp(end) < 0 {
			result = append(result, kv.KeyRange{StartKey: start, EndKey: end})
		}
	}
	return result
}

func (p *PKRangeProbe) cloneForPlanCache() *PKRangeProbe {
	cloned := *p
	cloned.EqConds = utilfuncp.CloneExpressionsForPlanCache(p.EqConds, nil)
	cloned.IdxCols = utilfuncp.CloneColumnsForPlanCache(p.IdxCols, nil)
	cloned.IdxColLens = make([]int, len(p.IdxColLens))
	copy(cloned.IdxColLens, p.IdxColLens)
	return &cloned
}

func clonePKRangeProbesForPlanCache(probes []*PKRangeProbe) []*PKRangeProbe {
	if probes == nil {
		return nil
	}
	cloned := make([]*PKRangeProbe, 0, len(probes))
	for _, p := range probes {
		cloned = append(cloned, p.cloneForPlanCache())
	}
	return cloned
}

// JoinKeyProbe lets an index join bound the outer rows it looks up. Every
// inner row the join can match satisfies EqConds, which fix the leading
// columns of Index, a secondary index of the inner table. The next column of
// Index is the inner join key number JoinKeyIdx, so the first and the last
// entry Index holds under the key EqConds select carry the smallest and the
// largest value of that join key. An outer row whose key is outside them has
// no match, and the executor doesn't look it up.
type JoinKeyProbe struct {
	PKRangeProbe
	Table      *model.TableInfo
	JoinKeyIdx int
}

func cloneJoinKeyProbesForPlanCache(probes []*JoinKeyProbe) []*JoinKeyProbe {
	if probes == nil {
		return nil
	}
	cloned := make([]*JoinKeyProbe, 0, len(probes))
	for _, p := range probes {
		cloned = append(cloned, &JoinKeyProbe{PKRangeProbe: *p.cloneForPlanCache(), Table: p.Table, JoinKeyIdx: p.JoinKeyIdx})
	}
	return cloned
}

func explainJoinKeyProbes(probes []*JoinKeyProbe) string {
	if len(probes) == 0 {
		return ""
	}
	names := make([]string, 0, len(probes))
	for _, p := range probes {
		names = append(names, p.Index.Name.O)
	}
	return ", join_key_probe(" + strings.Join(names, ", ") + ")"
}

// explainPKRangeProbes returns the EXPLAIN text for the probes of a scan.
func explainPKRangeProbes(probes []*PKRangeProbe) string {
	if len(probes) == 0 {
		return ""
	}
	names := make([]string, 0, len(probes))
	for _, p := range probes {
		names = append(names, p.Index.Name.O)
	}
	return ", pk_range_probe(" + strings.Join(names, ", ") + ")"
}
