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

//! Go `pkg/planner/core/flat_plan.go`'s `FlatPhysicalPlan` and
//! `FlattenPhysicalPlan`: a physical plan serialized in preorder, each
//! operator holding the indexes of its children, the task it runs in and its
//! relationship to its parent.
//!
//! Go's `Origin` is a `base.Plan`; three of the plans Go flattens are not
//! `PhysicalPlan` nodes here, so [`FlatOrigin`] names them: a CTE's
//! definition (Go `CTEDefinition`, here the `PhysicalCTE` it is built from),
//! a scalar subquery's evaluation context and a DML's foreign-key check or
//! cascade. Go's `Explain` and `Execute` wrappers are statement plans, not
//! physical nodes; their target is flattened directly.

use tidb_kv::store_type::StoreType;
use tidb_planner_core_base::LogicalJoinType;
use tidb_planner_core_operator_physicalop::physical_table_reader::ReadReqType;
use tidb_planner_core_operator_physicalop::{FkTriggerNode, PhysicalPlan};

use crate::optimize::ScalarSubqueryEvalCtx;

/// Go `OperatorLabel`: some additional information to the name, usually its
/// relationship with its parent.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum FlatOperatorLabel {
    /// Go `Empty`.
    #[default]
    Empty,
    /// Go `BuildSide`.
    BuildSide,
    /// Go `ProbeSide`.
    ProbeSide,
    /// Go `SeedPart`.
    SeedPart,
    /// Go `RecursivePart`.
    RecursivePart,
}

impl FlatOperatorLabel {
    /// Go `OperatorLabel.String`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Empty => "",
            Self::BuildSide => "(Build)",
            Self::ProbeSide => "(Probe)",
            Self::SeedPart => "(Seed Part)",
            Self::RecursivePart => "(Recursive Part)",
        }
    }
}

/// Go `FlatOperator.Origin`.
#[derive(Clone, Copy, Debug)]
pub enum FlatOrigin<'a> {
    /// A physical operator.
    Plan(&'a PhysicalPlan),
    /// Go `CTEDefinition`: the `PhysicalPlan::CTE` whose seed and recursive
    /// parts it owns.
    CteDefinition(&'a PhysicalPlan),
    /// Go `ScalarSubqueryEvalCtx`.
    ScalarSubquery(&'a ScalarSubqueryEvalCtx),
    /// Go `physicalop.FKCheck` / `physicalop.FKCascade`.
    FkTrigger(&'a FkTriggerNode),
    /// Go `plannercore.Analyze`, a statement plan without children.
    Analyze(&'a crate::plan_builder::analyze::Analyze),
}

impl FlatOrigin<'_> {
    /// Go `Origin.ID()`.
    #[must_use]
    pub fn id(&self) -> i32 {
        match self {
            Self::Plan(plan) => plan.id(),
            Self::CteDefinition(plan) => match plan {
                PhysicalPlan::CTE(cte) => {
                    cte.cte
                        .read()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .id_for_storage
                }
                other => other.id(),
            },
            Self::ScalarSubquery(subquery) => subquery.plan_id,
            Self::FkTrigger(trigger) => trigger.id,
            Self::Analyze(analyze) => analyze.id,
        }
    }

    /// Go `Origin.ExplainID()`.
    #[must_use]
    pub fn explain_id(&self) -> String {
        match self {
            Self::Plan(plan) => plan.explain_id(false),
            Self::CteDefinition(_) => format!("CTE_{}", self.id()),
            Self::ScalarSubquery(subquery) => format!("ScalarSubQuery_{}", subquery.plan_id),
            Self::FkTrigger(trigger) => format!("{}_{}", trigger.operator, trigger.id),
            Self::Analyze(analyze) => format!("{}_{}", tidb_plancodec::TYPE_ANALYZE, analyze.id),
        }
    }

    /// The physical operator, when this origin is one.
    #[must_use]
    pub const fn plan(&self) -> Option<&PhysicalPlan> {
        match self {
            Self::Plan(plan) => Some(plan),
            _ => None,
        }
    }

    /// Go's `Origin == plan` identity test.
    #[must_use]
    pub fn is_plan(&self, plan: &PhysicalPlan) -> bool {
        matches!(self, Self::Plan(origin) if std::ptr::eq(*origin, plan))
    }
}

/// Go `FlatOperator`: one operator of a flattened plan tree.
#[derive(Clone, Debug)]
pub struct FlatOperator<'a> {
    /// Go `Origin`: a reference to the original operator.
    pub origin: FlatOrigin<'a>,
    /// Go `ChildrenIdx`: this operator's children in the tree, ascending.
    pub children_idx: Vec<usize>,
    /// Go `ChildrenEndIdx`: the last operator of this operator's children
    /// subtrees.
    pub children_end_idx: usize,
    /// Go `NeedReverseDriverSide`.
    pub need_reverse_driver_side: bool,
    /// Go `Depth`.
    pub depth: u32,
    /// Go `Label`.
    pub label: FlatOperatorLabel,
    /// Go `IsRoot`.
    pub is_root: bool,
    /// Go `StoreType`.
    pub store_type: StoreType,
    /// Go `ReqType`, meaningful only when `is_root` is false.
    pub req_type: ReadReqType,
    /// Go `TextTreeIndent`, for text tree formatting
    /// (`texttree.PrettyIdentifier`).
    pub text_tree_indent: String,
    /// Go `IsLastChild`.
    pub is_last_child: bool,
    /// Go `IsINLProbeChild`: in an index lookup / index merge reader's inner
    /// side.
    pub is_inl_probe_child: bool,
    /// Go `IsPhysicalPlan`.
    pub is_physical_plan: bool,
}

/// Go `FlatPlanTree`.
pub type FlatPlanTree<'a> = Vec<FlatOperator<'a>>;

/// Go `FlatPhysicalPlan`.
#[derive(Clone, Debug, Default)]
pub struct FlatPhysicalPlan<'a> {
    /// Go `Main`.
    pub main: FlatPlanTree<'a>,
    /// Go `CTEs`.
    pub ctes: Vec<FlatPlanTree<'a>>,
    /// Go `ScalarSubQueries`.
    pub scalar_sub_queries: Vec<FlatPlanTree<'a>>,
    /// Go `buildSideFirst`.
    build_side_first: bool,
    /// Go `ctesToFlatten`.
    ctes_to_flatten: Vec<&'a PhysicalPlan>,
}

/// Go `operatorCtx`.
#[derive(Clone)]
struct OperatorCtx {
    depth: u32,
    label: FlatOperatorLabel,
    is_root: bool,
    store_type: StoreType,
    req_type: ReadReqType,
    indent: String,
    is_last_child: bool,
    is_inl_probe_child: bool,
}

impl OperatorCtx {
    const fn init() -> Self {
        Self {
            depth: 0,
            label: FlatOperatorLabel::Empty,
            is_root: true,
            store_type: StoreType::TiDb,
            req_type: ReadReqType::Cop,
            indent: String::new(),
            is_last_child: true,
            is_inl_probe_child: false,
        }
    }
}

/// Go `texttree.Indent4Child(indent, isLastChild)`.
fn indent_4_child(indent: &str, is_last_child: bool) -> String {
    tidb_texttree::indent_4_child(indent, is_last_child)
        .as_utf8()
        .expect("text tree indents are valid UTF-8")
        .to_owned()
}

/// Go `FlattenPhysicalPlan`: a `FlatPhysicalPlan` from a physical plan, its
/// CTE definitions and the statement's scalar subqueries (Go's
/// `SessionVars.MapScalarSubQ`).
#[must_use]
pub fn flatten_physical_plan<'a>(
    plan: &'a PhysicalPlan,
    build_side_first: bool,
    scalar_subqueries: &'a [std::sync::Arc<ScalarSubqueryEvalCtx>],
) -> FlatPhysicalPlan<'a> {
    let mut res = FlatPhysicalPlan {
        build_side_first,
        ..FlatPhysicalPlan::default()
    };
    let init = OperatorCtx::init();
    let mut main = Vec::new();
    res.flatten_recursively(FlatOrigin::Plan(plan), init.clone(), &mut main);
    res.main = main;

    let mut flattened = std::collections::HashSet::new();
    // `ctes_to_flatten` may grow during the loop.
    let mut i = 0;
    while i < res.ctes_to_flatten.len() {
        let cte = res.ctes_to_flatten[i];
        i += 1;
        let id_for_storage = FlatOrigin::CteDefinition(cte).id();
        if !flattened.insert(id_for_storage) {
            continue;
        }
        let mut tree = Vec::new();
        res.flatten_cte_recursively(cte, init.clone(), &mut tree);
        res.ctes.push(tree);
    }
    for subquery in scalar_subqueries {
        let mut tree = Vec::new();
        res.flatten_scalar_sub_q_recursively(subquery, init.clone(), &mut tree);
        res.scalar_sub_queries.push(tree);
    }
    res
}

/// Go `FlattenPhysicalPlan` over an `Analyze` statement plan: its single
/// operator.
#[must_use]
pub fn flatten_analyze_plan(
    analyze: &crate::plan_builder::analyze::Analyze,
) -> FlatPhysicalPlan<'_> {
    let mut res = FlatPhysicalPlan::default();
    let mut main = Vec::new();
    res.flatten_recursively(FlatOrigin::Analyze(analyze), OperatorCtx::init(), &mut main);
    res.main = main;
    res
}

impl<'a> FlatPhysicalPlan<'a> {
    /// Go `flattenSingle`.
    fn flatten_single(origin: FlatOrigin<'a>, info: &OperatorCtx) -> FlatOperator<'a> {
        FlatOperator {
            origin,
            children_idx: Vec::new(),
            children_end_idx: 0,
            need_reverse_driver_side: false,
            depth: info.depth,
            label: info.label,
            is_root: info.is_root,
            store_type: info.store_type,
            req_type: info.req_type,
            text_tree_indent: info.indent.clone(),
            is_last_child: info.is_last_child,
            is_inl_probe_child: info.is_inl_probe_child,
            // Go: every origin but `ScalarSubqueryEvalCtx` is a
            // `base.PhysicalPlan` (`CTEDefinition` is a `PhysicalCTE`, and
            // `FKCheck` / `FKCascade` embed `BasePhysicalPlan`).
            is_physical_plan: !matches!(
                origin,
                FlatOrigin::ScalarSubquery(_) | FlatOrigin::Analyze(_)
            ),
        }
    }

    /// Go `flattenRecursively`: appends `origin`'s subtree to `target` and
    /// answers the operator's index.
    fn flatten_recursively(
        &mut self,
        origin: FlatOrigin<'a>,
        info: OperatorCtx,
        target: &mut FlatPlanTree<'a>,
    ) -> usize {
        target.push(Self::flatten_single(origin, &info));
        let idx = target.len() - 1;
        let mut child_idxs = Vec::new();
        let mut child_ctx = OperatorCtx {
            depth: info.depth + 1,
            label: FlatOperatorLabel::Empty,
            indent: indent_4_child(&info.indent, info.is_last_child),
            is_last_child: false,
            ..info.clone()
        };
        match origin {
            FlatOrigin::Plan(plan) => {
                self.flatten_plan_children(plan, &info, child_ctx, idx, target, &mut child_idxs)
            }
            FlatOrigin::FkTrigger(trigger) => {
                // Go `physicalop.FKCascade`: its `CascadePlans`.
                for (i, child) in trigger.cascade_plans.iter().enumerate() {
                    child_ctx.label = FlatOperatorLabel::Empty;
                    child_ctx.is_last_child = i == trigger.cascade_plans.len() - 1;
                    child_idxs.push(self.flatten_recursively(
                        FlatOrigin::Plan(child),
                        child_ctx.clone(),
                        target,
                    ));
                }
            }
            FlatOrigin::CteDefinition(_)
            | FlatOrigin::ScalarSubquery(_)
            | FlatOrigin::Analyze(_) => {}
        }
        target[idx].children_idx = child_idxs;
        target[idx].children_end_idx = target.len() - 1;
        idx
    }

    fn flatten_plan_children(
        &mut self,
        plan: &'a PhysicalPlan,
        info: &OperatorCtx,
        mut child_ctx: OperatorCtx,
        idx: usize,
        target: &mut FlatPlanTree<'a>,
        child_idxs: &mut Vec<usize>,
    ) {
        use FlatOperatorLabel::{BuildSide, Empty, ProbeSide};
        // Go: for physical operators, enumerate their children. Readers,
        // the shuffle stub and DML roots own their subtrees outside
        // `Children()`, handled below.
        let enumerates_children = !matches!(
            plan,
            PhysicalPlan::TableReader(_)
                | PhysicalPlan::IndexReader(_)
                | PhysicalPlan::IndexLookUpReader(_)
                | PhysicalPlan::IndexMergeReader(_)
                | PhysicalPlan::ShuffleReceiver(_)
                | PhysicalPlan::Dml(_)
        );
        if enumerates_children {
            let mut children: Vec<&'a PhysicalPlan> = plan.children().iter().collect();
            let mut label = vec![Empty; children.len()];
            let mut index_of_inl_probe_child = None;
            let mut sides = |inner: usize, inner_label, outer_label| {
                if inner < label.len() && label.len() == 2 {
                    label[inner] = inner_label;
                    label[1 - inner] = outer_label;
                }
            };
            match plan {
                PhysicalPlan::Apply(apply) => {
                    sides(apply.hash_join.inner_child_idx, ProbeSide, BuildSide)
                }
                PhysicalPlan::HashJoin(join) => {
                    if join.use_outer_to_build {
                        sides(join.inner_child_idx, ProbeSide, BuildSide);
                    } else {
                        sides(join.inner_child_idx, BuildSide, ProbeSide);
                    }
                }
                PhysicalPlan::MergeJoin(join) => {
                    if label.len() == 2 {
                        if join.join_type == LogicalJoinType::RightOuter {
                            label[0] = BuildSide;
                            label[1] = ProbeSide;
                        } else {
                            label[0] = ProbeSide;
                            label[1] = BuildSide;
                        }
                    }
                }
                PhysicalPlan::IndexJoin(join) => sides(join.inner_child_idx, ProbeSide, BuildSide),
                PhysicalPlan::IndexHashJoin(join) => sides(
                    join.physical_index_join.inner_child_idx,
                    ProbeSide,
                    BuildSide,
                ),
                PhysicalPlan::LocalIndexLookUp(_) => {
                    if label.len() == 2 {
                        label[0] = BuildSide;
                        label[1] = ProbeSide;
                        index_of_inl_probe_child = Some(1);
                    }
                }
                _ => {}
            }
            if label.len() == 2 && label[0] == ProbeSide && label[1] == BuildSide {
                if self.build_side_first {
                    // Put the build side before the probe side.
                    label.swap(0, 1);
                    children.swap(0, 1);
                } else {
                    target[idx].need_reverse_driver_side = true;
                }
            }
            let len = children.len();
            for (i, child) in children.into_iter().enumerate() {
                child_ctx.label = label[i];
                child_ctx.is_last_child = i == len - 1;
                child_ctx.is_inl_probe_child =
                    child_ctx.is_inl_probe_child || index_of_inl_probe_child == Some(i);
                child_idxs.push(self.flatten_recursively(
                    FlatOrigin::Plan(child),
                    child_ctx.clone(),
                    target,
                ));
            }
        }

        // Go: the special operators' "children".
        match plan {
            PhysicalPlan::TableReader(reader) => {
                child_ctx.is_root = false;
                child_ctx.store_type = reader.store_type;
                child_ctx.req_type = reader.read_req_type;
                child_ctx.label = Empty;
                child_ctx.is_last_child = true;
                if let Some(child) = reader.table_plan.as_deref() {
                    child_idxs.push(self.flatten_recursively(
                        FlatOrigin::Plan(child),
                        child_ctx,
                        target,
                    ));
                }
            }
            PhysicalPlan::IndexReader(reader) => {
                child_ctx.is_root = false;
                child_ctx.req_type = ReadReqType::Cop;
                child_ctx.store_type = StoreType::TiKv;
                child_ctx.label = Empty;
                child_ctx.is_last_child = true;
                if let Some(child) = reader.index_plan.as_deref() {
                    child_idxs.push(self.flatten_recursively(
                        FlatOrigin::Plan(child),
                        child_ctx,
                        target,
                    ));
                }
            }
            PhysicalPlan::IndexLookUpReader(reader) => {
                child_ctx.is_root = false;
                child_ctx.req_type = ReadReqType::Cop;
                child_ctx.store_type = StoreType::TiKv;
                child_ctx.label = BuildSide;
                child_ctx.is_last_child = false;
                if let Some(child) = reader.index_plan.as_deref() {
                    child_idxs.push(self.flatten_recursively(
                        FlatOrigin::Plan(child),
                        child_ctx.clone(),
                        target,
                    ));
                }
                child_ctx.label = ProbeSide;
                child_ctx.is_last_child = true;
                // The index lookup child signal.
                child_ctx.is_inl_probe_child = true;
                if let Some(child) = reader.table_plan.as_deref() {
                    child_idxs.push(self.flatten_recursively(
                        FlatOrigin::Plan(child),
                        child_ctx,
                        target,
                    ));
                }
            }
            PhysicalPlan::IndexMergeReader(reader) => {
                child_ctx.is_root = false;
                child_ctx.req_type = ReadReqType::Cop;
                child_ctx.store_type = StoreType::TiKv;
                let has_probe = reader.table_plan.is_some();
                for (i, child) in reader.partial_plans_raw.iter().enumerate() {
                    child_ctx.label = BuildSide;
                    child_ctx.is_last_child = !has_probe && i == reader.partial_plans_raw.len() - 1;
                    child_idxs.push(self.flatten_recursively(
                        FlatOrigin::Plan(child),
                        child_ctx.clone(),
                        target,
                    ));
                }
                if let Some(child) = reader.table_plan.as_deref() {
                    child_ctx.label = ProbeSide;
                    child_ctx.is_last_child = true;
                    // The index merge child signal.
                    child_ctx.is_inl_probe_child = true;
                    child_idxs.push(self.flatten_recursively(
                        FlatOrigin::Plan(child),
                        child_ctx,
                        target,
                    ));
                }
            }
            PhysicalPlan::ShuffleReceiver(receiver) => {
                child_ctx.is_root = true;
                child_ctx.label = Empty;
                child_ctx.is_last_child = true;
                child_idxs.push(self.flatten_recursively(
                    FlatOrigin::Plan(&receiver.data_source),
                    child_ctx,
                    target,
                ));
            }
            PhysicalPlan::CTE(_) => {
                // A CTE executed in TiDB has no producer and consumer of its
                // own: its definition is flattened as a separate tree.
                if info.is_root {
                    self.ctes_to_flatten.push(plan);
                }
            }
            PhysicalPlan::Dml(root) => {
                // Go `Insert` / `Update` / `Delete` (and master's MView
                // roots): the select source, the full-update inner source,
                // then the foreign-key checks and cascades.
                child_ctx.is_root = true;
                child_ctx.label = Empty;
                // Go: the select source is last only without a full-update
                // inner source (MViewDeltaMerge) or foreign-key children;
                // the checks precede the cascades, sorted by table id.
                let no_triggers = root.fk_triggers.is_empty();
                if let Some(child) = root.select_plan.as_deref() {
                    child_ctx.is_last_child = root.full_update_inner.is_none() && no_triggers;
                    child_idxs.push(self.flatten_recursively(
                        FlatOrigin::Plan(child),
                        child_ctx.clone(),
                        target,
                    ));
                }
                if let Some(child) = root.full_update_inner.as_deref() {
                    child_ctx.is_last_child = no_triggers;
                    child_idxs.push(self.flatten_recursively(
                        FlatOrigin::Plan(child),
                        child_ctx.clone(),
                        target,
                    ));
                }
                for (i, trigger) in root.fk_triggers.iter().enumerate() {
                    child_ctx.is_root = true;
                    child_ctx.label = Empty;
                    child_ctx.is_last_child = i == root.fk_triggers.len() - 1;
                    child_idxs.push(self.flatten_recursively(
                        FlatOrigin::FkTrigger(trigger),
                        child_ctx.clone(),
                        target,
                    ));
                }
            }
            _ => {}
        }
    }

    /// Go `flattenCTERecursively`.
    fn flatten_cte_recursively(
        &mut self,
        cte_plan: &'a PhysicalPlan,
        info: OperatorCtx,
        target: &mut FlatPlanTree<'a>,
    ) {
        let PhysicalPlan::CTE(cte) = cte_plan else {
            return;
        };
        target.push(Self::flatten_single(
            FlatOrigin::CteDefinition(cte_plan),
            &info,
        ));
        let idx = target.len() - 1;
        let mut child_info = OperatorCtx {
            depth: info.depth + 1,
            label: FlatOperatorLabel::SeedPart,
            is_root: true,
            store_type: StoreType::TiDb,
            req_type: ReadReqType::Cop,
            indent: indent_4_child(&info.indent, info.is_last_child),
            is_last_child: cte.recur_plan.is_none(),
            is_inl_probe_child: false,
        };
        let mut child_idxs = vec![self.flatten_recursively(
            FlatOrigin::Plan(&cte.seed_plan),
            child_info.clone(),
            target,
        )];
        if let Some(recursive) = cte.recur_plan.as_deref() {
            child_info.label = FlatOperatorLabel::RecursivePart;
            child_info.is_last_child = true;
            child_idxs.push(self.flatten_recursively(
                FlatOrigin::Plan(recursive),
                child_info,
                target,
            ));
        }
        target[idx].children_idx = child_idxs;
    }

    /// Go `flattenScalarSubQRecursively`.
    fn flatten_scalar_sub_q_recursively(
        &mut self,
        subquery: &'a ScalarSubqueryEvalCtx,
        info: OperatorCtx,
        target: &mut FlatPlanTree<'a>,
    ) {
        target.push(Self::flatten_single(
            FlatOrigin::ScalarSubquery(subquery),
            &info,
        ));
        let idx = target.len() - 1;
        let child_info = OperatorCtx {
            depth: info.depth + 1,
            label: FlatOperatorLabel::Empty,
            is_root: true,
            store_type: StoreType::TiDb,
            req_type: ReadReqType::Cop,
            indent: indent_4_child(&info.indent, info.is_last_child),
            is_last_child: true,
            is_inl_probe_child: false,
        };
        let child =
            self.flatten_recursively(FlatOrigin::Plan(&subquery.physical), child_info, target);
        target[idx].children_idx = vec![child];
    }
}

#[cfg(test)]
#[path = "flat_plan_flatten_test.rs"]
mod tests;
