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
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
	"github.com/pingcap/tidb/pkg/util/plancodec"
	"github.com/pingcap/tidb/pkg/util/size"
)

var (
	_ base.PhysicalPlan = &PhysicalOneLineJoin{}
	_ PhysicalJoin      = &PhysicalOneLineJoin{}
)

// PhysicalOneLineJoin represents a PingKaiDB root inner-join fast path whose
// two children are direct point gets and whose physical join has no remaining
// predicates.
type PhysicalOneLineJoin struct {
	basePhysicalJoin

	// LeftUsedCols and RightUsedCols map the join output to child columns. After
	// ResolveIndices, both slices are non-nil; an empty slice means that the
	// corresponding child contributes no output columns.
	LeftUsedCols  []int
	RightUsedCols []int
}

func tryConvertToOneLineJoin(p *PhysicalHashJoin) *PhysicalOneLineJoin {
	if p == nil || !p.canUseOneLineJoin() {
		return nil
	}
	if val, err := failpoint.Eval("github.com/pingcap/tidb/pkg/planner/core/disableOneLineJoin"); err == nil {
		disabled, _ := val.(bool)
		if disabled {
			return nil
		}
	}

	oneLine := &PhysicalOneLineJoin{basePhysicalJoin: p.basePhysicalJoin}
	oneLine.Self = oneLine
	oneLine.SetTP(plancodec.TypeOneLineJoin)
	return oneLine
}

func (p *PhysicalHashJoin) canUseOneLineJoin() bool {
	if p.storeTp != kv.TiKV || p.JoinType != logicalop.InnerJoin || len(p.Children()) != 2 {
		return false
	}
	if len(p.EqualConditions) != 0 || len(p.NAEqualConditions) != 0 ||
		len(p.LeftConditions) != 0 || len(p.RightConditions) != 0 || len(p.OtherConditions) != 0 {
		return false
	}
	if len(p.LeftJoinKeys) != 0 || len(p.RightJoinKeys) != 0 || len(p.LeftNAJoinKeys) != 0 || len(p.RightNAJoinKeys) != 0 ||
		len(p.OuterJoinKeys) != 0 || len(p.InnerJoinKeys) != 0 || len(p.IsNullEQ) != 0 || len(p.DefaultValues) != 0 {
		return false
	}
	_, leftOK := p.Children()[0].(*PointGetPlan)
	_, rightOK := p.Children()[1].(*PointGetPlan)
	return leftOK && rightOK
}

// Clone implements op.PhysicalPlan interface.
func (p *PhysicalOneLineJoin) Clone(newCtx base.PlanContext) (base.PhysicalPlan, error) {
	cloned := new(PhysicalOneLineJoin)
	cloned.SetSCtx(newCtx)
	basePlan, err := p.basePhysicalJoin.cloneWithSelf(newCtx, cloned)
	if err != nil {
		return nil, err
	}
	cloned.basePhysicalJoin = *basePlan
	cloned.LeftUsedCols = make([]int, len(p.LeftUsedCols))
	copy(cloned.LeftUsedCols, p.LeftUsedCols)
	cloned.RightUsedCols = make([]int, len(p.RightUsedCols))
	copy(cloned.RightUsedCols, p.RightUsedCols)
	return cloned, nil
}

// MemoryUsage returns the memory usage of PhysicalOneLineJoin.
func (p *PhysicalOneLineJoin) MemoryUsage() int64 {
	if p == nil {
		return 0
	}
	return p.basePhysicalJoin.MemoryUsage() +
		size.SizeOfSlice*2 + int64(cap(p.LeftUsedCols)+cap(p.RightUsedCols))*size.SizeOfInt
}

// ExplainInfo implements Plan interface.
func (p *PhysicalOneLineJoin) ExplainInfo() string {
	return "CARTESIAN " + p.JoinType.String()
}

// ExplainNormalizedInfo implements Plan interface.
func (p *PhysicalOneLineJoin) ExplainNormalizedInfo() string {
	return p.ExplainInfo()
}
