// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package joinorder

import (
	"maps"
	"math"
	"slices"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
	"github.com/pingcap/tidb/pkg/util/intset"
)

// This file implements the CD-C (Conflict Detection C) algorithm
// from the paper:
//
//	"On the Correct and Complete Enumeration of the Core Search Space"
//	  — Guido Moerkotte, Pit Fender, Marius Eich (2013)
//
// # Overview
//
// CD-C determines which join reorderings are semantically valid when outer joins
// (and semi/anti joins) are present. The key insight is that, unlike pure inner
// joins, outer joins are neither associative nor commutative in general.
// Rearranging them arbitrarily can change query results.
//
// # Core Concepts
//
// TES (Total Eligibility Set):
//
//	For each join predicate (edge), the TES records which base relations must be
//	present in a candidate subgraph for that predicate to be applicable. It starts
//	as the SES (Syntactic Eligibility Set, i.e. the relations referenced by the
//	predicate) and is extended by conflict rules.
//
// Conflict Rules:
//
//	A conflict rule {from → to} states: "if any relation in `from` appears in a
//	candidate join's input set S, then every relation in `to` must also appear in S."
//	These rules are derived by checking, for each pair of a parent edge and a child
//	edge, whether the three properties — associativity (assoc), left-asscom, and
//	right-asscom — hold for their join-type combination. When a property does NOT
//	hold, a conflict rule is generated to prevent the invalid reordering.
//
// Validity Check:
//
//	When the join enumerator proposes connecting two subgraphs (S1, S2), each edge
//	checks: (1) its TES is a subset of S1 ∪ S2, (2) it intersects both S1 and S2,
//	and (3) all conflict rules are satisfied. Only then is the join considered valid.
//
// # Rule Tables
//
// The three rule tables (assocRuleTable, leftAsscomRuleTable, rightAsscomRuleTable)
// encode, for every pair of join types, whether the corresponding algebraic property
// holds. They are derived from Table 2 and Table 3 of the paper. Since TiDB does not
// support FULL OUTER JOIN, many conditional entries (requiring null-rejection checks)
// reduce to unconditional values. See the comments on each table for details.

// ConflictDetector builds a join graph from the original plan tree and attaches
// conflict rules to each edge. It is then used by the join enumerator (greedy or
// DP) to validate candidate join pairs at enumeration time.
//
// # Workflow
//
// The lifecycle has two phases:
//
// Phase 1 — Build (called once per join group):
//
//	Build() walks the plan tree bottom-up via buildRecursive(). At each join
//	node it creates one or more edges:
//	  - Inner join: each conjunct becomes a separate edge (makeInnerEdge()),
//	    expanding the search space.
//	  - Non-inner join: all predicates stay in a single edge (makeNonInnerEdge()),
//	    keeping the join atomic.
//	For every new edge, makeEdge() computes its TES(calcSES()) and generates conflict rules
//	by comparing it against child edges from both subtrees.
//
// Phase 2 — CheckConnection (called repeatedly by the join enumerator):
//
//	CheckConnection(node1, node2) iterates over all edges and tests whether
//	each edge can validly connect the two nodes. The check differs by join kind:
//	  - Inner edge (checkInnerEdgeApplicable): TES ⊆ (S1 ∪ S2) and TES intersects both
//	    S1 and S2, plus all conflict rules pass.
//	  - Non-inner edge (checkNonInnerEdgeApplicable): additionally requires that the
//	    original left/right vertexes (intersected with TES) are fully contained
//	    in node1/node2 respectively, preserving outer-join side semantics.
//	When edges pass, MakeJoin() constructs the actual LogicalJoin plan from the
//	collected edges and returns a new merged Node.
type ConflictDetector struct {
	ctx           base.PlanContext
	groupRoot     base.LogicalPlan
	groupVertexes []*Node
	innerEdges    []*edge
	nonInnerEdges []*edge
	allInnerJoin  bool
}

// edge represents a single join predicate (or a group of predicates for non-inner
// joins) in the join graph. Each edge knows its join type, conditions, the base
// relations it originally connects (leftVertexes, rightVertexes), its TES, and
// any conflict rules that constrain how it may be applied.
type edge struct {
	idx      uint64
	joinType base.JoinType
	eqConds  []*expression.ScalarFunction
	// nonEQConds are used in two situations:
	// 1. store all non-eq conds for LogicalJoin, like otherCond, leftCond, or rightCond.
	// 2. store selection conditions for LogicalSelection-derived edge, which are looked through during buildRecursive.
	nonEQConds expression.CNFExprs

	// TES is the Total Eligibility Set: the set of base relations that must be
	// present in the candidate subgraph for this edge to be applicable.
	// For now, TES is totally same with SES, check the TODO in makeEdge().
	// Note: didn't use pointer for TES because FastIntSet is relatively small and copying it is cheap.
	tes intset.FastIntSet
	// rules are conflict rules {from → to} derived during Build. They encode
	// reordering constraints imposed by non-assoc/l-asscom/r-asscom join-type combinations.
	rules []*rule
	// skipRules is true when the entire join group is inner-join-only, in which
	// case conflict rules are unnecessary.
	skipRules bool

	// leftEdges/rightEdges are the child edges from the left/right subtrees at
	// build time. They are used to derive conflict rules for this edge.
	leftEdges     []*edge
	rightEdges    []*edge
	leftVertexes  intset.FastIntSet
	rightVertexes intset.FastIntSet
}

// TryCreateCartesianCheckResult creates a CheckConnectionResult representing a
// cartesian product between left and right nodes.
//
// When checkResult.Connected() returns false, there are actually two situations:
//  1. The two nodes are truly invalid to join (e.g. conflict rules forbid it).
//  2. The two nodes have no shared edge, but a cartesian join is still legal.
//
// checkResult.Connected() itself does not distinguish them — both return false.
// We can handle case 2 by adding a fallback "cross edge" when building the ConflictDetector,
// so that Connected() returns true.
// But for now, we take a simpler approach: checkResult.Connected() return false for above both situations,
// and let the caller explicitly call TryCreateCartesianCheckResult to construct a
// cartesian edge when the join group is all-inner-join.
//
// The cartesian edge is created in two situations (callers that pass allowNoEQ=true
// to checkConnectionAndMakeJoin):
//  1. A leading hint forces the connection (e.g. LEADING(R1, R3) when there is no
//     predicate between R1 and R3).
//  2. The greedy enumerator's second pass, where allowing cartesian joins may find
//     a better plan. See https://github.com/pingcap/tidb/issues/63290.
func (d *ConflictDetector) TryCreateCartesianCheckResult(left, right *Node) *CheckConnectionResult {
	if !d.allInnerJoin {
		return nil
	}
	cartesianEdge := d.makeEdge(base.InnerJoin, []expression.Expression{}, left.bitSet, right.bitSet, nil, nil)
	return &CheckConnectionResult{
		node1:             left,
		node2:             right,
		appliedInnerEdges: []*edge{cartesianEdge},
		hasEQCond:         false,
	}
}

func (d *ConflictDetector) iterateEdges(fn func(e *edge) bool) {
	for _, e := range d.innerEdges {
		if !fn(e) {
			return
		}
	}
	for _, e := range d.nonInnerEdges {
		if !fn(e) {
			return
		}
	}
}

// rule is a conflict rule {from → to}: if any relation in `from` appears in the
// candidate set S, then every relation in `to` must also appear in S. Violating
// this would produce a semantically invalid join reordering.
type rule struct {
	from intset.FastIntSet
	to   intset.FastIntSet
}

// Node represents either a leaf vertex (a single base relation) or an
// intermediate result (a join of two nodes). During enumeration, the greedy
// algorithm repeatedly merges two Nodes into one via MakeJoin().
type Node struct {
	// bitSet tracks which base relations (by index) are contained in this node.
	bitSet intset.FastIntSet
	p      base.LogicalPlan
	// cumCost combines the costs of join group leaves and estimated rows from intermediate joins.
	cumCost float64
	// usedEdges records which edges have already been consumed by joins that
	// produced this node. An edge must not be applied twice.
	usedEdges map[uint64]struct{}
}

func validateCumCost(cost float64) error {
	switch {
	case math.IsNaN(cost):
		return errors.New("invalid cumulative cost: NaN")
	case math.IsInf(cost, -1):
		return errors.New("invalid cumulative cost: -Inf")
	case cost < 0:
		return errors.Errorf("invalid cumulative cost: negative value %v", cost)
	default:
		return nil
	}
}

// calcCumCost sums estimated row counts, reusing the cost of each input
// subtree so that penalties applied during earlier join choices are preserved.
func calcCumCost(p base.LogicalPlan, node1, node2 *Node) float64 {
	if p == node1.p {
		return node1.cumCost
	}
	if p == node2.p {
		return node2.cumCost
	}
	cost := p.StatsInfo().RowCount
	for _, child := range p.Children() {
		cost += calcCumCost(child, node1, node2)
	}
	return cost
}

// outputRowsLeafCost costs a join group input by its estimated output rows.
func outputRowsLeafCost(p base.LogicalPlan) float64 {
	return p.StatsInfo().RowCount
}

// LegacyLeafCost sums the estimated row counts of a leaf's whole subtree.
func LegacyLeafCost(p base.LogicalPlan) float64 {
	cost := p.StatsInfo().RowCount
	for _, child := range p.Children() {
		cost += LegacyLeafCost(child)
	}
	return cost
}

func (n *Node) checkUsedEdges(edgeIdx uint64) bool {
	_, used := n.usedEdges[edgeIdx]
	return used
}

func newConflictDetector(ctx base.PlanContext) *ConflictDetector {
	return &ConflictDetector{
		ctx: ctx,
	}
}

// Build constructs the join graph (edges + conflict rules) from a joinGroup.
// It returns the list of leaf Nodes (vertexes) of current join group, which will be merged to new join by the enumerator.
func (d *ConflictDetector) Build(group *joinGroup, costLeaf func(base.LogicalPlan) float64) ([]*Node, error) {
	d.groupRoot = group.root
	d.allInnerJoin = group.allInnerJoin

	vertexMap := make(map[int]*Node, len(group.vertexes))
	for i, v := range group.vertexes {
		if _, _, err := v.RecursiveDeriveStats(nil); err != nil {
			return nil, err
		}
		vertexMap[v.ID()] = &Node{
			bitSet:  intset.NewFastIntSet(i),
			p:       v,
			cumCost: costLeaf(v),
		}
		if err := validateCumCost(vertexMap[v.ID()].cumCost); err != nil {
			return nil, err
		}
	}

	if _, _, err := d.buildRecursive(group, group.root, vertexMap); err != nil {
		return nil, err
	}
	return d.groupVertexes, nil
}

// buildRecursive walks the plan tree bottom-up. For each join node, it:
//  1. Recurses into left and right children to collect their edges and vertex sets.
//  2. Creates new edge(s) for the current join operator.
//  3. Returns the accumulated edges and the union of all vertex sets seen so far.
//
// The returned edges list is used by parent calls to generate conflict rules.
func (d *ConflictDetector) buildRecursive(group *joinGroup, p base.LogicalPlan, vertexMap map[int]*Node) ([]*edge, intset.FastIntSet, error) {
	if vertexNode, ok := vertexMap[p.ID()]; ok {
		d.groupVertexes = append(d.groupVertexes, vertexNode)
		return nil, vertexNode.bitSet, nil
	}
	// Projections not accepted by extraction are already handled as vertices.
	// Accepted projections only define derived columns; substitute those columns
	// in predicates below and restore their outputs after reordering.
	if proj, ok := p.(*logicalop.LogicalProjection); ok {
		return d.buildRecursive(group, proj.Children()[0], vertexMap)
	}

	// Look through Selection nodes that were kept in the original tree
	// (e.g., Selection between two joins in a nested case).
	if sel, ok := p.(*logicalop.LogicalSelection); ok {
		childEdges, childVertexes, err := d.buildRecursive(group, sel.Children()[0], vertexMap)
		if err != nil {
			return nil, intset.FastIntSet{}, err
		}
		selID := sel.ID()
		conds, ok := group.selConds[selID]
		if !ok {
			return nil, intset.FastIntSet{}, errors.Errorf("unexpected Selection node (ID: %d) found in buildRecursive", selID)
		}
		// Create a Selection edge for filter conditions collected from Selection
		// operators that were looked through during extractJoinGroup.
		// Selection-derived edge doesn't have child-edges and child-vertexes,
		// because no need to generate ConflictRule for this edge.
		// But its TES is its all children vertexes for correctness.
		selEdge := d.makeEdgeInternal(base.InnerJoin, intset.FastIntSet{}, intset.FastIntSet{}, nil, nil, childVertexes)
		selEdge.nonEQConds = conds
		if len(group.colExprMap) > 0 {
			selEdge.nonEQConds = SubstituteColsInExprs(conds, group.colExprMap)
		}
		return append(childEdges, selEdge), childVertexes, nil
	}

	var curVertexes intset.FastIntSet
	// All internal nodes in the join group should be join operators.
	joinop, ok := p.(*logicalop.LogicalJoin)
	if !ok {
		return nil, intset.FastIntSet{}, errors.New("unexpected plan type in conflict detector")
	}
	if len(group.colExprMap) > 0 {
		// Keep the original tree and its expression slices intact: it is also
		// used for fallback and can be visited by multiple search attempts.
		rewritten := *joinop
		rewritten.EqualConditions = SubstituteColsInEqEdges(joinop.EqualConditions, group.colExprMap)
		rewritten.LeftConditions = SubstituteColsInExprs(joinop.LeftConditions, group.colExprMap)
		rewritten.RightConditions = SubstituteColsInExprs(joinop.RightConditions, group.colExprMap)
		rewritten.OtherConditions = SubstituteColsInExprs(joinop.OtherConditions, group.colExprMap)
		joinop = &rewritten
	}

	leftEdges, leftVertexes, err := d.buildRecursive(group, joinop.Children()[0], vertexMap)
	if err != nil {
		return nil, curVertexes, err
	}
	rightEdges, rightVertexes, err := d.buildRecursive(group, joinop.Children()[1], vertexMap)
	if err != nil {
		return nil, curVertexes, err
	}

	var curEdges []*edge
	if joinop.JoinType == base.InnerJoin {
		if curEdges, err = d.makeInnerEdge(joinop, leftVertexes, rightVertexes, leftEdges, rightEdges); err != nil {
			return nil, curVertexes, err
		}
	} else {
		curEdge, err := d.makeNonInnerEdge(joinop, leftVertexes, rightVertexes, leftEdges, rightEdges)
		if err != nil {
			return nil, curVertexes, err
		}
		curEdges = []*edge{curEdge}
	}
	if leftVertexes.Intersects(rightVertexes) {
		return nil, curVertexes, errors.New("conflicting join edges detected")
	}
	curVertexes = leftVertexes.Union(rightVertexes)

	return append(leftEdges, append(rightEdges, curEdges...)...), curVertexes, nil
}

// makeInnerEdge splits an inner join into one edge per conjunct (eq-cond or
// non-eq-cond). We can enlarges the search space by allowing each predicate
// to be applied independently.
// For example: (R1 INNER JOIN R2 on P12) INNER JOIN R3 on P13 and P23
// By spliting the CNF join condition of INNER JOIN, R2 and R3 can also be connected using P23.
func (d *ConflictDetector) makeInnerEdge(joinop *logicalop.LogicalJoin, leftVertexes, rightVertexes intset.FastIntSet, leftEdges, rightEdges []*edge) (res []*edge, err error) {
	if len(joinop.NAEQConditions) > 0 {
		return nil, errors.New("NAEQConditions not supported in conflict detector yet")
	}

	conds := expression.ScalarFuncs2Exprs(joinop.EqualConditions)
	nonEQConds := make([]expression.Expression, 0, len(joinop.LeftConditions)+len(joinop.RightConditions)+len(joinop.OtherConditions))
	nonEQConds = append(nonEQConds, joinop.OtherConditions...)
	nonEQConds = append(nonEQConds, joinop.LeftConditions...)
	nonEQConds = append(nonEQConds, joinop.RightConditions...)

	if len(conds) == 0 && len(nonEQConds) == 0 {
		tmp := d.makeEdge(base.InnerJoin, []expression.Expression{}, leftVertexes, rightVertexes, leftEdges, rightEdges)
		res = append(res, tmp)
	}

	condArg := make([]expression.Expression, 1)
	for _, cond := range conds {
		condArg[0] = cond
		tmp := d.makeEdge(base.InnerJoin, condArg, leftVertexes, rightVertexes, leftEdges, rightEdges)
		tmp.eqConds = append(tmp.eqConds, cond.(*expression.ScalarFunction))
		res = append(res, tmp)
	}

	for _, cond := range nonEQConds {
		condArg[0] = cond
		tmp := d.makeEdge(base.InnerJoin, condArg, leftVertexes, rightVertexes, leftEdges, rightEdges)
		tmp.nonEQConds = append(tmp.nonEQConds, cond)
		res = append(res, tmp)
	}
	return
}

// makeNonInnerEdge creates a single edge for a non-inner join. Unlike inner
// joins, all predicates are kept together because outer/semi/anti joins are
// atomic — their predicates cannot be applied independently.
func (d *ConflictDetector) makeNonInnerEdge(joinop *logicalop.LogicalJoin, leftVertexes, rightVertexes intset.FastIntSet, leftEdges, rightEdges []*edge) (*edge, error) {
	if len(joinop.NAEQConditions) > 0 {
		return nil, errors.New("NAEQConditions not supported in conflict detector yet")
	}

	nonEQConds := make([]expression.Expression, 0, len(joinop.LeftConditions)+len(joinop.RightConditions)+len(joinop.OtherConditions))
	nonEQConds = append(nonEQConds, joinop.LeftConditions...)
	nonEQConds = append(nonEQConds, joinop.RightConditions...)
	nonEQConds = append(nonEQConds, joinop.OtherConditions...)

	conds := expression.ScalarFuncs2Exprs(joinop.EqualConditions)
	if len(conds) == 0 && len(nonEQConds) == 0 {
		return d.makeEdge(joinop.JoinType, []expression.Expression{}, leftVertexes, rightVertexes, leftEdges, rightEdges), nil
	}

	conds = append(conds, nonEQConds...)

	e := d.makeEdge(joinop.JoinType, conds, leftVertexes, rightVertexes, leftEdges, rightEdges)
	e.eqConds = make([]*expression.ScalarFunction, len(joinop.EqualConditions))
	copy(e.eqConds, joinop.EqualConditions)
	e.nonEQConds = nonEQConds

	return e, nil
}

// makeEdge basically implements the pseudocode for CD-C in paper(Figure-11).
func (d *ConflictDetector) makeEdge(joinType base.JoinType, conds []expression.Expression, leftVertexes, rightVertexes intset.FastIntSet, leftEdges, rightEdges []*edge) *edge {
	// The following implements the first part of the pseudocode for CD-C in the paper(Figure-11):
	// calc the SES(Syntactic Eligibility Set) and init TES(Total Eligibility Set) as SES.
	tes := d.calcSES(conds)
	return d.makeEdgeInternal(joinType, leftVertexes, rightVertexes, leftEdges, rightEdges, tes)
}

func (d *ConflictDetector) makeEdgeInternal(joinType base.JoinType, leftVertexes, rightVertexes intset.FastIntSet, leftEdges, rightEdges []*edge, tes intset.FastIntSet) *edge {
	e := &edge{
		// Each new edge is appended to either d.innerEdges or d.nonInnerEdges
		// (see below), so their combined length before the append is the next
		// available unique index.
		idx:           uint64(len(d.innerEdges) + len(d.nonInnerEdges)),
		joinType:      joinType,
		leftVertexes:  leftVertexes,
		rightVertexes: rightVertexes,
		leftEdges:     leftEdges,
		rightEdges:    rightEdges,
		skipRules:     d.allInnerJoin,
		tes:           tes.Copy(),
	}

	// The following corresponds to the secion 6.2 in the paper(Cross Products and Degenerate Predicates).
	// For degenerate predicates (only one side referenced), force TES to include
	// both sides so the edge can't connect unrelated subsets.
	if !e.tes.Intersects(e.leftVertexes) {
		e.tes = e.tes.Union(e.leftVertexes)
	}
	if !e.tes.Intersects(e.rightVertexes) {
		e.tes = e.tes.Union(e.rightVertexes)
	}

	if joinType == base.InnerJoin {
		d.innerEdges = append(d.innerEdges, e)
	} else {
		d.nonInnerEdges = append(d.nonInnerEdges, e)
	}

	// The following implements the conflict rule part of the pseudocode for CD-C in the paper(Figure-11).
	// Conflict rules are generated by checking assoc / l-asscom / r-asscom for every
	// (child, parent) edge pair. Skipped when all joins are inner joins, because
	// inner joins are freely reorderable.
	//
	// TODO: Implement TES extension via conflict rules later.
	// In the section 5.5 of the paper, TES will be extended by conflict rules.
	// The current implementation does not do this step for now.
	// We defer this because the greedy enumerator has a much smaller search space than DP, so the rule-check overhead is low.
	if d.allInnerJoin {
		return e
	}
	for _, child := range leftEdges {
		if !assoc(child, e) {
			e.rules = append(e.rules, rightToLeftRule(child))
		}
		if !leftAsscom(child, e) {
			e.rules = append(e.rules, leftToRightRule(child))
		}
	}
	for _, child := range rightEdges {
		if !assoc(e, child) {
			e.rules = append(e.rules, leftToRightRule(child))
		}
		if !rightAsscom(e, child) {
			e.rules = append(e.rules, rightToLeftRule(child))
		}
	}

	return e
}

// rightToLeftRule creates a conflict rule: if child's right vertexes appear in S,
// then child's left vertexes (or the subset intersecting TES) must also be in S.
// The name means "from right to left": the presence of right-side relations
// requires the presence of left-side relations.
func rightToLeftRule(child *edge) *rule {
	rule := &rule{from: child.rightVertexes}
	if child.leftVertexes.Intersects(child.tes) {
		rule.to = child.leftVertexes.Intersection(child.tes)
	} else {
		rule.to = child.leftVertexes
	}
	return rule
}

// leftToRightRule creates a conflict rule: if child's left vertexes appear in S,
// then child's right vertexes (or the subset intersecting TES) must also be in S.
// The name means "from left to right": the presence of left-side relations
// requires the presence of right-side relations.
func leftToRightRule(child *edge) *rule {
	rule := &rule{from: child.leftVertexes}
	if child.rightVertexes.Intersects(child.tes) {
		rule.to = child.rightVertexes.Intersection(child.tes)
	} else {
		rule.to = child.rightVertexes
	}
	return rule
}

func (d *ConflictDetector) calcSES(conds []expression.Expression) intset.FastIntSet {
	var res intset.FastIntSet
	for _, cond := range conds {
		for _, node := range d.groupVertexes {
			if expression.ExprReferenceSchema(cond, node.p.Schema()) {
				res = res.Union(node.bitSet)
			}
		}
	}
	return res
}

// joinTypeConvertTable maps base.JoinType to indices used in rule tables.
var joinTypeConvertTable = []int{
	0, // INNER
	1, // LEFT OUTER
	2, // RIGHT OUTER
	3, // LEFT SEMI
	4, // LEFT ANTI
	3, // LEFT OUTER SEMI
	4, // ANTI LEFT OUTER SEMI
}

func assoc(e1, e2 *edge) bool {
	j1 := joinTypeConvertTable[e1.joinType]
	j2 := joinTypeConvertTable[e2.joinType]
	return assocRuleTable[j1][j2] == 1
}

func leftAsscom(e1, e2 *edge) bool {
	j1 := joinTypeConvertTable[e1.joinType]
	j2 := joinTypeConvertTable[e2.joinType]
	return leftAsscomRuleTable[j1][j2] == 1
}

func rightAsscom(e1, e2 *edge) bool {
	j1 := joinTypeConvertTable[e1.joinType]
	j2 := joinTypeConvertTable[e2.joinType]
	return rightAsscomRuleTable[j1][j2] == 1
}

// CheckConnectionResult contains the result of checking connection between two nodes.
type CheckConnectionResult struct {
	node1               *Node
	node2               *Node
	appliedInnerEdges   []*edge
	appliedNonInnerEdge *edge
	hasEQCond           bool
}

// Connected checks if two nodes are connected.
func (r *CheckConnectionResult) Connected() bool {
	return len(r.appliedInnerEdges) > 0 || r.appliedNonInnerEdge != nil
}

// NoEQEdge checks if there is no EQ edge between two nodes.
func (r *CheckConnectionResult) NoEQEdge() bool {
	return !r.hasEQCond
}

// CheckConnection tests whether any edge can validly connect node1 and node2.
// It's corresponding to the pseudocode for APPLICABLE(b/c) in the paper(Figure-9).
// The basic idea is: It collects all applicable inner edges (there can be many) and at most one
// non-inner edge. The result is later passed to MakeJoin() to build the plan.
func (d *ConflictDetector) CheckConnection(node1, node2 *Node) (*CheckConnectionResult, error) {
	if node1 == nil || node2 == nil {
		return nil, errors.Errorf("nil node found in CheckConnection, node1: %v, node2: %v", node1, node2)
	}

	result := &CheckConnectionResult{}
	for _, e := range d.innerEdges {
		if node1.checkUsedEdges(e.idx) || node2.checkUsedEdges(e.idx) {
			continue
		}
		if e.checkInnerEdgeApplicable(node1, node2) {
			result.appliedInnerEdges = append(result.appliedInnerEdges, e)
			result.hasEQCond = result.hasEQCond || len(e.eqConds) > 0
		}
	}
	var swapNode bool
	for _, e := range d.nonInnerEdges {
		if node1.checkUsedEdges(e.idx) || node2.checkUsedEdges(e.idx) {
			continue
		}
		ok1 := e.checkNonInnerEdgeApplicable(node1, node2)
		ok2 := e.checkNonInnerEdgeApplicable(node2, node1)
		if ok1 && ok2 {
			return nil, errors.New("node1 and node2 cannot be connected by non-inner edges of different direction")
		}
		if ok1 || ok2 {
			if result.appliedNonInnerEdge != nil {
				return nil, errors.New("multiple non-inner edges applied between two nodes")
			}
			result.appliedNonInnerEdge = e
			result.hasEQCond = result.hasEQCond || len(e.eqConds) > 0
			// No need to worry about `swapNode` changing from true to false in the next loop,
			// because an error will be returned if there are multiple different non-inner edges.
			swapNode = ok2
		}
	}
	if swapNode {
		result.node1 = node2
		result.node2 = node1
	} else {
		result.node1 = node1
		result.node2 = node2
	}
	return result, nil
}

// checkInnerEdgeApplicable validates that this inner edge can connect node1 and node2.
// For inner joins the two sides are symmetric, so we only require:
//   - All conflict rules are satisfied.
//   - TES ⊆ (S1 ∪ S2): all required relations are present.
//   - TES ∩ S1 ≠ ∅ and TES ∩ S2 ≠ ∅: the edge truly connects both sides.
func (e *edge) checkInnerEdgeApplicable(node1, node2 *Node) bool {
	if !e.skipRules && !e.checkRules(node1, node2) {
		return false
	}
	return e.tes.SubsetOf(node1.bitSet.Union(node2.bitSet)) &&
		e.tes.Intersects(node1.bitSet) &&
		e.tes.Intersects(node2.bitSet)
}

// checkNonInnerEdgeApplicable validates that this non-inner edge can connect node1 (left)
// and node2 (right). Beyond the inner-edge checks, it enforces side semantics:
// the original left vertexes (∩ TES) must land entirely in node1, and the
// original right vertexes (∩ TES) must land entirely in node2. This prevents
// the outer-join's preserved side from being split across the two inputs.
func (e *edge) checkNonInnerEdgeApplicable(node1, node2 *Node) bool {
	if !e.skipRules && !e.checkRules(node1, node2) {
		return false
	}
	return e.leftVertexes.Intersection(e.tes).SubsetOf(node1.bitSet) &&
		e.rightVertexes.Intersection(e.tes).SubsetOf(node2.bitSet) &&
		e.tes.Intersects(node1.bitSet) &&
		e.tes.Intersects(node2.bitSet)
}

// checkRules verifies that all conflict rules are satisfied for the candidate
// set S = S1 ∪ S2. A rule {from → to} fails if from ∩ S ≠ ∅ but to ⊄ S.
func (e *edge) checkRules(node1, node2 *Node) bool {
	s := node1.bitSet.Union(node2.bitSet)
	for _, r := range e.rules {
		if r.from.Intersects(s) && !r.to.SubsetOf(s) {
			return false
		}
	}
	return true
}

// MakeJoin construct a join plan from the check result.
func (d *ConflictDetector) MakeJoin(checkResult *CheckConnectionResult, vertexHints map[int]*JoinMethodHint) (*Node, error) {
	numInnerEdges := len(checkResult.appliedInnerEdges)
	var numNonInnerEdges int
	if checkResult.appliedNonInnerEdge != nil {
		numNonInnerEdges = 1
	}

	var err error
	var p base.LogicalPlan
	var newJoin *logicalop.LogicalJoin
	// Note that non-inner edges should be processed first then inner edges,
	// because inner joins can be appended to existing non-inner join as selections.
	if numNonInnerEdges > 0 {
		if newJoin, err = makeNonInnerJoin(d.ctx, checkResult, vertexHints); err != nil {
			return nil, err
		}
	}
	if numInnerEdges > 0 {
		if p, err = makeInnerJoin(d.ctx, checkResult, newJoin, vertexHints); err != nil {
			return nil, err
		}
	} else {
		p = newJoin
	}
	if p == nil {
		return nil, errors.New("failed to make join plan")
	}
	if _, _, err := p.RecursiveDeriveStats(nil); err != nil {
		return nil, err
	}

	node1 := checkResult.node1
	node2 := checkResult.node2
	usedEdges := make(map[uint64]struct{}, numInnerEdges+numNonInnerEdges+len(node1.usedEdges)+len(node2.usedEdges))
	for _, e := range checkResult.appliedInnerEdges {
		usedEdges[e.idx] = struct{}{}
	}
	if checkResult.appliedNonInnerEdge != nil {
		usedEdges[checkResult.appliedNonInnerEdge.idx] = struct{}{}
	}
	maps.Copy(usedEdges, node1.usedEdges)
	maps.Copy(usedEdges, node2.usedEdges)
	cumCost := calcCumCost(p, node1, node2)
	if err := validateCumCost(cumCost); err != nil {
		return nil, err
	}
	return &Node{
		bitSet:    node1.bitSet.Union(node2.bitSet),
		p:         p,
		cumCost:   cumCost,
		usedEdges: usedEdges,
	}, nil
}

func alignEQConds(ctx base.PlanContext, left, right base.LogicalPlan, eqConds []*expression.ScalarFunction) (newLeft base.LogicalPlan, newRight base.LogicalPlan, alignedEQConds []*expression.ScalarFunction, err error) {
	if len(eqConds) == 0 {
		return left, right, nil, nil
	}
	res := make([]*expression.ScalarFunction, 0, len(eqConds))
	var leftProj, rightProj *logicalop.LogicalProjection
	materialize := func(input base.LogicalPlan, proj *logicalop.LogicalProjection, expr expression.Expression) (*logicalop.LogicalProjection, *expression.Column) {
		if proj == nil {
			// Inputs are shared by search candidates. Always add an owned projection
			// instead of appending to an existing one, which could also duplicate
			// evaluation of volatile expressions in that input projection.
			proj = logicalop.LogicalProjection{Exprs: expression.Column2Exprs(input.Schema().Columns)}.Init(ctx, input.QueryBlockOffset())
			proj.SetSchema(input.Schema().Clone())
			proj.SetChildren(input)
		}
		return proj, proj.AppendExpr(expr)
	}
	for _, cond := range eqConds {
		args := cond.GetArgs()
		if len(args) != 2 {
			return nil, nil, nil, errors.Errorf("unexpected eq condition args: %d", len(args))
		}
		leftExpr, rightExpr := args[0], args[1]
		if !expression.ExprFromSchema(args[0], left.Schema()) || !expression.ExprFromSchema(args[1], right.Schema()) {
			if !expression.ExprFromSchema(args[1], left.Schema()) || !expression.ExprFromSchema(args[0], right.Schema()) {
				return nil, nil, nil, errors.New("eq condition does not match join sides")
			}
			leftExpr, rightExpr = args[1], args[0]
		}
		// Projection inlining can expose expression keys in either orientation.
		// LogicalJoin requires its equality arguments to be materialized columns.
		if _, isCol := leftExpr.(*expression.Column); !isCol {
			leftProj, leftExpr = materialize(left, leftProj, leftExpr)
			left = leftProj
		}
		if _, isCol := rightExpr.(*expression.Column); !isCol {
			rightProj, rightExpr = materialize(right, rightProj, rightExpr)
			right = rightProj
		}
		if leftExpr == args[0] && rightExpr == args[1] {
			res = append(res, cond)
			continue
		}
		aligned, ok := expression.NewFunctionInternal(ctx.GetExprCtx(), cond.FuncName.L, cond.GetStaticType(), leftExpr, rightExpr).(*expression.ScalarFunction)
		if !ok {
			return nil, nil, nil, errors.New("failed to build aligned eq condition")
		}
		res = append(res, aligned)
	}
	return left, right, res, nil
}

func makeJoinWithEQConds(ctx base.PlanContext, joinType base.JoinType, left, right base.LogicalPlan, eqConds []*expression.ScalarFunction, vertexHints map[int]*JoinMethodHint) (*logicalop.LogicalJoin, error) {
	newLeft, newRight, aligned, err := alignEQConds(ctx, left, right, eqConds)
	if err != nil {
		return nil, err
	}
	// Restore method hints against the original vertices before installing
	// projections used only by this candidate's expression keys.
	join, err := newCartesianJoin(ctx, joinType, left, right, vertexHints)
	if err != nil {
		return nil, err
	}
	if newLeft != left || newRight != right {
		join.SetChildren(newLeft, newRight)
		join.MergeSchema()
	}
	join.EqualConditions = aligned
	return join, nil
}

func makeNonInnerJoin(ctx base.PlanContext, checkResult *CheckConnectionResult, vertexHints map[int]*JoinMethodHint) (*logicalop.LogicalJoin, error) {
	e := checkResult.appliedNonInnerEdge
	join, err := makeJoinWithEQConds(ctx, e.joinType, checkResult.node1.p, checkResult.node2.p, e.eqConds, vertexHints)
	if err != nil {
		return nil, err
	}
	// After join reorder, the NOT_NULL flag of the null-producing side should be removed.
	// We've done this for new join's output schema in LogicalJoin.MergeSchema().
	// Here we do the same thing for expressions in join conditions.
	// For example:
	//   Before reorder: t1 left (t2 left t3 on t2.c2 = t3.c2) on t1.c1 = t2.c1
	//   After reorder, (t1 left t2 on t1.c1 = t2.c1) left t3 on t2.c2 = t3.c2;
	//   We should make sure there is no NOT_NULL flag in `t2.c1`.
	for i, cond := range join.EqualConditions {
		newCond, _ := alignNotNullWithSchema(cond, join.Schema())
		join.EqualConditions[i] = newCond.(*expression.ScalarFunction)
	}
	alignedNonEQConds := make([]expression.Expression, len(e.nonEQConds))
	for i, cond := range e.nonEQConds {
		alignedNonEQConds[i], _ = alignNotNullWithSchema(cond, join.Schema())
	}
	left, right := join.Children()[0], join.Children()[1]
	for _, cond := range alignedNonEQConds {
		if expression.IsMutableEffectsExpr(cond) {
			join.OtherConditions = append(join.OtherConditions, cond)
			continue
		}
		fromLeft := expression.ExprFromSchema(cond, left.Schema())
		fromRight := expression.ExprFromSchema(cond, right.Schema())
		if fromLeft && !fromRight {
			join.LeftConditions = append(join.LeftConditions, cond)
		} else if !fromLeft && fromRight {
			join.RightConditions = append(join.RightConditions, cond)
		} else {
			join.OtherConditions = append(join.OtherConditions, cond)
		}
	}
	return join, nil
}

// alignNotNullWithSchema update the columns in expression with the one from schema,
// whose NOT_NULL flag has already been updated by LogicalJoin.MergeSchema().
func alignNotNullWithSchema(expr expression.Expression, schema *expression.Schema) (expression.Expression, bool) {
	if schema == nil || expr == nil {
		return expr, false
	}
	tryUpdateNotNullFlag := func(dstCol, srcCol *expression.Column) (*expression.Column, bool) {
		srcNotNullFlag := mysql.HasNotNullFlag(srcCol.RetType.GetFlag())
		dstNotNullFlag := mysql.HasNotNullFlag(dstCol.RetType.GetFlag())
		if srcNotNullFlag != dstNotNullFlag {
			newTp := dstCol.RetType.DeepCopy()
			// Make sure NOT_NULL flag of dstCol be same with srcCol.
			if srcNotNullFlag {
				newTp.AddFlag(mysql.NotNullFlag)
			} else {
				newTp.DelFlag(mysql.NotNullFlag)
			}
			newCol := dstCol.Clone().(*expression.Column)
			newCol.RetType = newTp
			return newCol, true
		}
		return dstCol, false
	}
	switch e := expr.(type) {
	case *expression.Column:
		if schemaCol := schema.RetrieveColumn(e); schemaCol != nil {
			return tryUpdateNotNullFlag(e, schemaCol)
		}
		return e, false
	case *expression.CorrelatedColumn:
		if schemaCol := schema.RetrieveColumn(&e.Column); schemaCol != nil {
			if newCol, updated := tryUpdateNotNullFlag(&e.Column, schemaCol); updated {
				clone := e.Clone().(*expression.CorrelatedColumn)
				clone.Column = *newCol
				return clone, true
			}
		}
		return e, false
	case *expression.ScalarFunction:
		var needClone bool
		newArgs := slices.Clone(e.GetArgs())
		for i, arg := range newArgs {
			if newArg, updated := alignNotNullWithSchema(arg, schema); updated {
				newArgs[i] = newArg
				needClone = true
			}
		}
		if needClone {
			clone := e.Clone().(*expression.ScalarFunction)
			for i, arg := range newArgs {
				clone.GetArgs()[i] = arg
			}
			return clone, true
		}
		return e, false
	default:
		return expr, false
	}
}

func makeInnerJoin(ctx base.PlanContext, checkResult *CheckConnectionResult, existingJoin *logicalop.LogicalJoin, vertexHints map[int]*JoinMethodHint) (base.LogicalPlan, error) {
	if existingJoin != nil {
		// Append selections to existing join.
		// For example: (R1 LEFT JOIN R2 ON R1.c1 = R2.c1) INNER JOIN R3 ON R2.c2 = R3.c2 and (R1.c3 = R2.c3 and R1.c4 IS NULL)
		// there will be two edges for R1 and R2, one is R1.c1 = R2.c1, the other is R1.c3 = R2.c3 and R1.c4 IS NULL,
		// the second edge is a INNER JOIN edge, and we will append it as selection to the first LEFT JOIN edge.
		condCap := 0
		for _, e := range checkResult.appliedInnerEdges {
			condCap += len(e.eqConds) + len(e.nonEQConds)
		}
		selection := logicalop.LogicalSelection{
			Conditions: make([]expression.Expression, 0, condCap),
		}
		for _, e := range checkResult.appliedInnerEdges {
			eqExprs := expression.ScalarFuncs2Exprs(e.eqConds)
			selection.Conditions = append(selection.Conditions, eqExprs...)
			selection.Conditions = append(selection.Conditions, e.nonEQConds...)
		}
		resSelection := selection.Init(ctx, existingJoin.QueryBlockOffset())
		resSelection.SetChildren(existingJoin)
		return resSelection, nil
	}

	newEqConds := make([]*expression.ScalarFunction, 0, 8)
	newOtherConds := make([]expression.Expression, 0, 8)
	for _, e := range checkResult.appliedInnerEdges {
		newEqConds = append(newEqConds, e.eqConds...)
		newOtherConds = append(newOtherConds, e.nonEQConds...)
	}
	join, err := makeJoinWithEQConds(ctx, checkResult.appliedInnerEdges[0].joinType, checkResult.node1.p, checkResult.node2.p, newEqConds, vertexHints)
	if err != nil {
		return nil, err
	}
	join.OtherConditions = append(join.OtherConditions, newOtherConds...)

	return join, nil
}

func newCartesianJoin(ctx base.PlanContext, joinType base.JoinType, left, right base.LogicalPlan, vertexHints map[int]*JoinMethodHint) (*logicalop.LogicalJoin, error) {
	offset := left.QueryBlockOffset()
	if offset != right.QueryBlockOffset() {
		offset = -1
	}

	join := logicalop.LogicalJoin{
		JoinType:  joinType,
		Reordered: true,
	}.Init(ctx, offset)
	join.SetSchema(expression.MergeSchema(left.Schema(), right.Schema()))
	join.SetChildren(left, right)
	join.MergeSchema()
	SetNewJoinWithHint(join, vertexHints)
	return join, nil
}

// HasRemainingEdges checks if there are remaining edges not in usedEdges.
func (d *ConflictDetector) HasRemainingEdges(usedEdges map[uint64]struct{}) (remaining bool) {
	d.iterateEdges(func(e *edge) bool {
		if len(e.eqConds) > 0 || len(e.nonEQConds) > 0 {
			if _, ok := usedEdges[e.idx]; !ok {
				remaining = true
				return false
			}
		}
		return true
	})
	return
}

// HasRemainingEdgesInSubset checks whether a subset still misses any real edge
// whose referenced relations are fully contained in the subset.
func (d *ConflictDetector) HasRemainingEdgesInSubset(subset intset.FastIntSet, usedEdges map[uint64]struct{}) (remaining bool) {
	d.iterateEdges(func(e *edge) bool {
		if len(e.eqConds) == 0 && len(e.nonEQConds) == 0 {
			return true
		}
		if _, ok := usedEdges[e.idx]; ok {
			return true
		}
		if !e.tes.SubsetOf(subset) {
			return true
		}
		if !e.leftVertexes.Union(e.rightVertexes).SubsetOf(subset) {
			return true
		}
		remaining = true
		return false
	})
	return
}

// ruleTableEntry encodes whether a given algebraic property holds for a pair of
// join types (see Table 2 and Table 3 in the paper):
//
//	0 — property does NOT hold; a conflict rule must be generated.
//	1 — property holds unconditionally.
//	2 — property holds only when the null-rejection condition is satisfied.
//
// Currently, value 2 is unused because:
//  1. TiDB does not support FULL OUTER JOIN, which is the main source of
//     conditional entries in the paper's tables.
//  2. extractJoinGroup() only admits non-inner joins that have at least one
//     equi-condition, which implicitly guarantees null-rejection on both sides.
//     This allows assoc(LEFT, LEFT) and assoc(RIGHT, RIGHT) to be treated as
//     unconditional (value 1). If non-inner joins without equi-conditions are
//     admitted in the future, null-rejection checks must be added here.
//
// The value 2 is retained as a placeholder for future extension.
type ruleTableEntry int

// assocRuleTable[e1][e2] indicates whether the associativity transformation
//
//	(R1 ⋈_e1 R2) ⋈_e2 R3  ⟺  R1 ⋈_e1 (R2 ⋈_e2 R3)
//
// is valid for the given pair of join types.
// Rows = join type of e1 (left/child edge), Columns = join type of e2 (right/parent edge).
var assocRuleTable = [][]ruleTableEntry{
	//           INNER  LEFT   RIGHT  SEMI   ANTI
	/* INNER  */ {1, 1, 0, 1, 1},
	/* LEFT   */ {0, 1, 0, 0, 0}, // assoc(LEFT,LEFT)=1: see NOTE above.
	/* RIGHT  */ {1, 1, 1, 1, 1}, // assoc(RIGHT,RIGHT)=1: see NOTE above.
	/* SEMI   */ {0, 0, 0, 0, 0},
	/* ANTI   */ {0, 0, 0, 0, 0},
}

// leftAsscomRuleTable[e1][e2] indicates whether the left-asscom transformation
//
//	(R1 ⋈_e1 R2) ⋈_e2 R3  ⟺  (R1 ⋈_e2 R3) ⋈_e1 R2
//
// is valid. Here e1 is the child edge (in leftEdges) and e2 is the parent edge.
var leftAsscomRuleTable = [][]ruleTableEntry{
	//           INNER  LEFT   RIGHT  SEMI   ANTI
	/* INNER  */ {1, 1, 0, 1, 1},
	/* LEFT   */ {1, 1, 1, 1, 1}, // l-asscom(LEFT, RIGHT)=1; see NOTE above.
	/* RIGHT  */ {0, 1, 0, 0, 0}, // l-asscom(RIGHT, LEFT)=1; see NOTE above.
	/* SEMI   */ {1, 1, 0, 1, 1},
	/* ANTI   */ {1, 1, 0, 1, 1},
}

// rightAsscomRuleTable[e1][e2] indicates whether the right-asscom transformation
//
//	R1 ⋈_e1 (R2 ⋈_e2 R3)  ⟺  R2 ⋈_e2 (R1 ⋈_e1 R3)
//
// is valid. Here e1 is the parent edge and e2 is the child edge (in rightEdges).
var rightAsscomRuleTable = [][]ruleTableEntry{
	//           INNER  LEFT   RIGHT  SEMI   ANTI
	/* INNER  */ {1, 0, 1, 0, 0},
	/* LEFT   */ {0, 0, 1, 0, 0}, // r-asscom(LEFT, RIGHT)=1; see NOTE above.
	/* RIGHT  */ {1, 1, 1, 0, 0}, // r-asscom(RIGHT, LEFT)=1; see NOTE above.
	/* SEMI   */ {0, 0, 0, 0, 0},
	/* ANTI   */ {0, 0, 0, 0, 0},
}
