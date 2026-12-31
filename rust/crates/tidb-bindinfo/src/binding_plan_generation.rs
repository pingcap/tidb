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

//! Go `pkg/bindinfo/binding_plan_generation.go`: `EXPLAIN EXPLORE`'s new
//! plan candidates, found by a breadth-first search over optimizer
//! variables, fix controls, leading-2 join orders, index hints and
//! `NO_DECORRELATE` hints.

use std::any::Any;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};

use tidb_ast::{
    Expr, Hint, HintKind, HintTable, Join, JoinNode, QueryStmt, SelectStmt,
    SetOprTermBody, Stmt, TableRef, Visitable, Visitor,
};
use tidb_driver_error::{sql_exec_driver_error, DriverError};
use tidb_syssession::GetSessionVars as _;
use tidb_vardef::defaults as def;
use tidb_vardef::tidb_vars as vars;

use crate::binding::Binding;
use crate::binding_auto::BindingPlanInfo;
use crate::binding_handle::{BindingSessionContext, BindingSessionPool};
use crate::binding_utils::{call_with_sctx, without_plan_baselines};

/// Go `Binding.Source` of a generated plan candidate.
pub const SOURCE_GENERATED: &str = "generated";

fn plain_error(message: impl Into<String>) -> DriverError {
    DriverError::Mysql(tidb_terror::MysqlError::unknown(message.into()))
}

/// Go `planGenerator.Generate`: new plan candidates for a SELECT, made by
/// adjusting optimizer variables and fixes. `redact_log` is the caller's
/// `tidb_redact_log`: "Plan text must follow it: pooled sessions otherwise
/// keep the process default, which does not match the session that issued
/// EXPLAIN EXPLORE."
///
/// # Errors
///
/// A plan generation error.
pub(crate) fn generate(
    s_pool: &BindingSessionPool,
    default_schema: &str,
    sql: &str,
    charset: &str,
    collation: &str,
    redact_log: &str,
) -> Result<Vec<BindingPlanInfo>, DriverError> {
    // Only SQL starting with SELECT is supported for now.
    let sql = sql.trim();
    const PREFIX: &str = "SELECT";
    if sql.len() < PREFIX.len() || !sql.as_bytes()[..PREFIX.len()].eq_ignore_ascii_case(PREFIX.as_bytes()) {
        return Ok(Vec::new()); // not a SELECT statement
    }
    call_with_sctx(s_pool, false, |sctx| {
        let set_redact_log = |redact_log: String| {
            sctx.session_vars(|vars| {
                let previous = vars.enable_redact_log().to_owned();
                vars.set_enable_redact_log(redact_log);
                Ok::<_, tidb_sqlexec::SqlExecError>(previous)
            })
            .map_err(sql_exec_driver_error)
        };
        let orig_redact_log = set_redact_log(redact_log.to_owned())?;
        // `generatePlanWithSCtx` changes the session's `CurrentDB` for the
        // hints' check too; Go leaves the pooled session with it.
        let plans = crate::binding_utils::with_current_db(sctx, default_schema, || {
            generate_plans_in(sctx, default_schema, sql, charset, collation)
        });
        set_redact_log(orig_redact_log)?;
        plans
    })
}

/// The part of `planGenerator.Generate` its session runs.
fn generate_plans_in(
    sctx: &dyn BindingSessionContext,
    default_schema: &str,
    sql: &str,
    charset: &str,
    collation: &str,
) -> Result<Vec<BindingPlanInfo>, DriverError> {
    let (select, rest) = sql.split_at("SELECT".len());
    generate_plan_with_sctx(sctx, default_schema, sql, charset, collation)?
        .into_iter()
        .map(|gened_plan| {
            let mut binding = Binding {
                original_sql: sql.to_owned(),
                bind_sql: format!("{select} /*+ {} */ {rest}", gened_plan.plan_hints),
                db: default_schema.to_owned(),
                source: SOURCE_GENERATED,
                plan_digest: gened_plan.plan_digest.clone(),
                ..Binding::default()
            };
            prepare_hints(&mut binding, &mut |sql| check_binding_validation(sctx, sql))?;
            Ok(BindingPlanInfo { binding, plan: gened_plan.plan_text(), ..BindingPlanInfo::default() })
        })
        .collect()
}

/// Go `prepareHints` (`binding.go`): the binding's hints, tables and digest
/// from its bind SQL, which `check_binding_validation` plans.
///
/// # Errors
///
/// The bind SQL does not parse, does not plan, or has only invalid hints.
pub fn prepare_hints(
    binding: &mut Binding,
    check_binding_validation: &mut dyn FnMut(&str) -> Result<(), DriverError>,
) -> Result<(), DriverError> {
    if binding.status == crate::binding::STATUS_DELETED {
        return Ok(());
    }
    let stmt = tidb_parser::parse(&binding.bind_sql).map_err(|error| plain_error(error.compatibility_message(&binding.bind_sql)))?;
    let table_names = crate::binding::collect_table_names(&stmt);
    let is_cross_db = table_names.iter().any(|(schema, _)| schema == "*");
    // A cross-database binding uses '*' as its database.
    let db_name = if is_cross_db { "*" } else { binding.db.as_str() };
    let (hints_set, stmt, warns) =
        tidb_hint::parse_hints_set(&binding.bind_sql, &binding.charset, &binding.collation, db_name)
            .map_err(plain_error)?;
    if !is_cross_db && !has_param(&stmt) {
        check_binding_validation(&binding.bind_sql)?;
    }
    binding.hints = valid_hints(hints_set, warns)?;
    binding.no_db_digest = crate::binding::no_db_digest(&stmt);
    binding.table_names = table_names;
    Ok(())
}

/// `hints`, unless all of them were invalid: the first warning about them is
/// an error then.
fn valid_hints(hints: tidb_hint::HintsSet, warns: Vec<tidb_parser::HintDiagnostic>) -> Result<tidb_hint::HintsSet, DriverError> {
    if hints.restore().is_empty() {
        if let Some(warn) = warns.into_iter().next() {
            return Err(match warn.terror {
                Some(terror) => DriverError::from(terror.gen_with_stack(warn.body())),
                None => plain_error(warn.message),
            });
        }
    }
    Ok(hints)
}

/// Go `checkHintedSQL` (`planbuilder.go`): `sql`'s hints as they were written.
///
/// # Errors
///
/// `sql` does not parse, or has only invalid hints.
pub fn check_hinted_sql(sql: &str, charset: &str, collation: &str, db: &str) -> Result<(), DriverError> {
    let (hints, _, warns) = tidb_hint::parse_hints_set(sql, charset, collation, db).map_err(plain_error)?;
    valid_hints(hints, warns).map(|_| ())
}

/// Go `checkBindingValidation` (`binding.go`): `EXPLAIN FORMAT='hint'` of the
/// bind SQL, an internal statement planned without bindings.
pub(crate) fn check_binding_validation(sctx: &dyn BindingSessionContext, binding_sql: &str) -> Result<(), DriverError> {
    without_plan_baselines(sctx, || {
        crate::binding_utils::exec(sctx, &format!("EXPLAIN FORMAT='hint' {binding_sql}"), &[]).map(drop)
    })
}

/// Go `hasParam`: whether the statement holds a `?` parameter marker.
#[must_use]
pub fn has_param(stmt: &Stmt) -> bool {
    struct ParamChecker(bool);
    impl Visitor for ParamChecker {
        fn enter(&mut self, node: &mut dyn Any) -> bool {
            if matches!(node.downcast_ref::<Expr>(), Some(Expr::ParamMarker { .. })) {
                self.0 = true;
                return true;
            }
            false
        }
        fn leave(&mut self, _node: &mut dyn Any) -> bool {
            true
        }
    }
    let mut checker = ParamChecker(false);
    stmt.clone().accept(&mut checker);
    checker.0
}

/// Go `tableName`.
#[derive(Clone, Debug, PartialEq, Eq)]
struct TableName {
    schema: String,
    name: String,
    alias: String,
}

impl TableName {
    /// Go `HintName`.
    fn hint_name(&self) -> &str {
        if self.alias.is_empty() {
            &self.name
        } else {
            &self.alias
        }
    }
}

impl std::fmt::Display for TableName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}.{}", self.schema, self.hint_name())
    }
}

/// Go `indexHint`.
#[derive(Clone, Debug, PartialEq, Eq)]
struct IndexHint {
    table: TableName,
    index: String,
}

impl std::fmt::Display for IndexHint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}", self.table, self.index)
    }
}

/// Go `genedPlan`.
struct GenedPlan {
    plan_digest: String,
    plan_hints: String,
    plan_text: Vec<Vec<String>>,
}

impl GenedPlan {
    /// Go `PlanText`: the rows tab-separated, one per line.
    fn plan_text(&self) -> String {
        self.plan_text.iter().map(|row| row.join("\t")).collect::<Vec<_>>().join("\n")
    }
}

/// A variable's value in a [`State`]: Go keeps them as `any`, a float64
/// or a bool.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum OptVarValue {
    /// A float64 variable.
    Float(f64),
    /// A boolean variable.
    Bool(bool),
}

impl std::fmt::Display for OptVarValue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            // Only 4 decimal digits, which is enough for optimizer tuning.
            OptVarValue::Float(value) => write!(f, "{value:.4}"),
            OptVarValue::Bool(value) => write!(f, "{value}"),
        }
    }
}

/// Go `state`: one setting of the optimizer variables, fixes and hints.
#[derive(Clone, Debug)]
struct State {
    leading2: [Option<TableName>; 2],
    index_hints: Vec<Option<IndexHint>>,
    no_decorrelate_qb: String,
    var_names: Vec<String>,
    var_values: Vec<OptVarValue>,
    fix_ids: Vec<u64>,
    fix_values: Vec<String>,
}

impl State {
    /// Go `Encode`.
    fn encode(&self) -> String {
        let mut parts: Vec<String> = Vec::new();
        parts.extend(self.leading2.iter().flatten().map(ToString::to_string));
        parts.extend(self.index_hints.iter().flatten().map(ToString::to_string));
        if !self.no_decorrelate_qb.is_empty() {
            parts.push(format!("no_decorrelate@{}", self.no_decorrelate_qb));
        }
        parts.extend(self.var_values.iter().map(ToString::to_string));
        parts.extend(self.fix_values.iter().cloned());
        parts.join(",")
    }

    /// Go `newStateWithLeading2`.
    fn with_leading2(&self, leading2: [Option<TableName>; 2]) -> State {
        State {
            leading2,
            ..self.clone()
        }
    }

    /// Go `newStateWithIndexHint`.
    fn new_state_with_index_hint(&self, table_idx: usize, hint: Option<IndexHint>) -> State {
        let mut state = self.clone();
        if table_idx < state.index_hints.len() {
            state.index_hints[table_idx] = hint;
        }
        state
    }

    /// Go `newStateWithNoDecorrelateQB`.
    fn new_state_with_no_decorrelate_qb(&self, qb_name: &str) -> State {
        State {
            no_decorrelate_qb: qb_name.to_owned(),
            ..self.clone()
        }
    }

    /// Go `newStateWithNewVar`.
    fn new_state_with_new_var(&self, var_name: &str, var_val: OptVarValue) -> State {
        let mut state = self.clone();
        if let Some(i) = state.var_names.iter().position(|name| name == var_name) {
            state.var_values[i] = var_val;
        }
        state
    }

    /// Go `newStateWithNewFix`.
    fn new_state_with_new_fix(&self, fix_id: u64, fix_val: String) -> State {
        let mut state = self.clone();
        if let Some(i) = state.fix_ids.iter().position(|id| *id == fix_id) {
            state.fix_values[i] = fix_val;
        }
        state
    }
}

/// Go `generatePlanWithSCtx`.
fn generate_plan_with_sctx(
    sctx: &dyn BindingSessionContext,
    default_schema: &str,
    sql: &str,
    _charset: &str,
    _collation: &str,
) -> Result<Vec<GenedPlan>, DriverError> {
    let stmt = tidb_parser::parse(sql).map_err(|error| plain_error(error.message))?;
    restoring_explored_settings(sctx, || explore_plans(sctx, default_schema, sql, &stmt))
}

/// `explore` with Go `defer restoreExploredSettings(vars)()`: everything plan
/// generation may change on the session is put back after it.
fn restoring_explored_settings<T>(
    sctx: &dyn BindingSessionContext,
    explore: impl FnOnce() -> Result<T, DriverError>,
) -> Result<T, DriverError> {
    let names = [vars::TIDB_COST_MODEL_VERSION, vars::TIDB_OPT_FIX_CONTROL];
    let names = names.into_iter().chain(EXPLORE_VARS.iter().map(|(name, _)| *name));
    let values = names
        .map(|name| Ok((name, sctx.get_system_var(name)?)))
        .collect::<Result<Vec<_>, _>>()
        .map_err(sql_exec_driver_error)?;
    let explored = explore();
    for (name, value) in values {
        sctx.set_system_var(name, value).map_err(sql_exec_driver_error)?;
    }
    explored
}

/// The search of `generatePlanWithSCtx`.
fn explore_plans(
    sctx: &dyn BindingSessionContext,
    default_schema: &str,
    sql: &str,
    stmt: &Stmt,
) -> Result<Vec<GenedPlan>, DriverError> {
    // Cost factors only work on cost model v2.
    sctx.set_system_var(vars::TIDB_COST_MODEL_VERSION, "2").map_err(sql_exec_driver_error)?;
    let (vars, fixes) = sctx.record_relevant_opt_vars_and_fixes(stmt)?;
    // The optimizer records every variable relevant to this statement; only
    // tune the known ones.
    let (vars, fixes) = explorable_vars_and_fixes(vars, fixes);
    let table_names = extract_select_table_names(default_schema, stmt);
    // Enumerate all possible leading-2 table pairs.
    let mut possible_leading2 = Vec::with_capacity(8);
    for i in 0..table_names.len() {
        for j in 0..table_names.len() {
            if i == j {
                continue;
            }
            possible_leading2.push([Some(table_names[i].clone()), Some(table_names[j].clone())]);
        }
    }
    let index_hint_options = extract_select_index_hints(sctx, default_schema, stmt);
    let possible_no_decorrelate_qbs = extract_no_decorrelate_qbs(stmt);
    breadth_first_plan_search(
        sctx,
        sql,
        &vars,
        &fixes,
        &possible_leading2,
        &index_hint_options,
        &possible_no_decorrelate_qbs,
    )
}

/// Go `breadthFirstPlanSearch`.
fn breadth_first_plan_search(
    sctx: &dyn BindingSessionContext,
    sql: &str,
    vars: &[String],
    fixes: &[u64],
    possible_leading2: &[[Option<TableName>; 2]],
    index_hint_options: &[Vec<Option<IndexHint>>],
    possible_no_decorrelate_qbs: &[String],
) -> Result<Vec<GenedPlan>, DriverError> {
    let mut visited_states: HashSet<String> = HashSet::new();
    let mut visited_plans: HashMap<String, GenedPlan> = HashMap::new();
    let mut state_list: VecDeque<State> = VecDeque::new();

    // The start state: no leading hint and the default values of every
    // variable and fix control.
    let start_state = get_start_state(vars, fixes, index_hint_options.len())?;
    visited_states.insert(start_state.encode());
    state_list.push_back(start_state);

    let push = |state: State, visited_states: &mut HashSet<String>, state_list: &mut VecDeque<State>| {
        if visited_states.insert(state.encode()) {
            state_list.push_back(state);
        }
    };
    // Fix controls which aren't explored keep the values configured by the user.
    let base_fix_control = sctx
        .session_vars(|vars| Ok::<_, tidb_sqlexec::SqlExecError>(vars.optimizer_fix_control().as_map().clone()))
        .map_err(sql_exec_driver_error)?;
    let (max_plans, max_explore_state) = (30, 10000);
    while visited_plans.len() < max_plans && visited_states.len() < max_explore_state {
        let Some(curr_state) = state_list.pop_front() else {
            break;
        };
        let plan = gen_plan_under_state(sctx, sql, &curr_state, &base_fix_control)?;
        visited_plans.insert(plan.plan_digest.clone(), plan);

        // In each step, adjust one variable, fix or join order.
        for qb_name in possible_no_decorrelate_qbs {
            push(curr_state.new_state_with_no_decorrelate_qb(qb_name), &mut visited_states, &mut state_list);
        }
        for leading2 in possible_leading2 {
            push(curr_state.with_leading2(leading2.clone()), &mut visited_states, &mut state_list);
        }
        for (table_idx, options) in index_hint_options.iter().enumerate() {
            for index_hint in options {
                push(curr_state.new_state_with_index_hint(table_idx, index_hint.clone()), &mut visited_states, &mut state_list);
            }
        }
        for (i, var_name) in vars.iter().enumerate() {
            let new_var_val = adjust_var(var_name, curr_state.var_values[i])?;
            push(curr_state.new_state_with_new_var(var_name, new_var_val), &mut visited_states, &mut state_list);
        }
        for (i, fix_id) in fixes.iter().enumerate() {
            let new_fix_val = adjust_fix(*fix_id, &curr_state.fix_values[i])?;
            push(curr_state.new_state_with_new_fix(*fix_id, new_fix_val), &mut visited_states, &mut state_list);
        }
    }

    // Sorted by digest to make the result stable.
    let mut plans: Vec<GenedPlan> = visited_plans.into_values().collect();
    plans.sort_by(|left, right| left.plan_digest.cmp(&right.plan_digest));
    Ok(plans)
}

/// Go `genPlanUnderState`: a plan generated under `state`. The SQL is parsed
/// again for every state: Go plans one tree for all, and leaves a state's
/// `NO_DECORRELATE` hint in it for the states after it.
fn gen_plan_under_state(
    sctx: &dyn BindingSessionContext,
    sql: &str,
    state: &State,
    base_fix_control: &BTreeMap<u64, String>,
) -> Result<GenedPlan, DriverError> {
    let mut stmt = tidb_parser::parse(sql).map_err(|error| plain_error(error.message))?;
    for (var_name, value) in state.var_names.iter().zip(&state.var_values) {
        explore_var(var_name)?;
        let text = match value {
            OptVarValue::Float(value) => value.to_string(),
            OptVarValue::Bool(value) => if *value { "ON" } else { "OFF" }.to_owned(),
        };
        sctx.set_system_var(var_name, text).map_err(sql_exec_driver_error)?;
    }

    let mut fix_control: BTreeMap<u64, &str> =
        base_fix_control.iter().map(|(fix_id, fix_val)| (*fix_id, fix_val.as_str())).collect();
    fix_control.extend(state.fix_ids.iter().copied().zip(state.fix_values.iter().map(String::as_str)));
    let fix_control =
        fix_control.iter().map(|(fix_id, fix_val)| format!("{fix_id}:{fix_val}")).collect::<Vec<_>>().join(",");
    sctx.set_system_var(vars::TIDB_OPT_FIX_CONTROL, fix_control).map_err(sql_exec_driver_error)?;

    if let Stmt::Query(query) = &mut stmt {
        if let QueryStmt::Select(select) = query.as_mut() {
            let has_index_hint = state.index_hints.iter().any(Option::is_some);
            if let [Some(first), Some(second)] = &state.leading2 {
                let table = |table: &TableName| HintTable {
                    db_name: Some(table.schema.clone()),
                    name: table.hint_name().to_owned(),
                    qb_name: None,
                    partitions: Vec::new(),
                };
                // Go builds the hint with `Tables` only and no `HintData`
                // leading list, which this table-list shape is.
                select.hints.push(Hint {
                    name: "LEADING".to_owned(),
                    written_name: None,
                    kind: HintKind::Tables {
                        qb_name: None,
                        tables: vec![table(first), table(second)].into(),
                    },
                });
            }
            if has_index_hint || state.leading2.iter().all(Option::is_some) {
                for index_hint in state.index_hints.iter().flatten() {
                    select.hints.push(Hint {
                        name: "USE_INDEX".to_owned(),
                        written_name: None,
                        kind: HintKind::Index {
                            qb_name: None,
                            table: HintTable {
                                db_name: Some(index_hint.table.schema.clone()),
                                name: index_hint.table.hint_name().to_owned(),
                                qb_name: None,
                                partitions: Vec::new(),
                            },
                            indexes: vec![index_hint.index.clone()],
                        },
                    });
                }
            }
            if !state.no_decorrelate_qb.is_empty() {
                select.hints.push(Hint {
                    name: "NO_DECORRELATE".to_owned(),
                    written_name: None,
                    kind: HintKind::Nullary {
                        qb_name: Some(state.no_decorrelate_qb.clone()),
                    },
                });
            }
        }
    }

    let (plan_digest, plan_hints, plan_text) = sctx.gen_brief_plan_with_sctx(&stmt)?;
    Ok(GenedPlan {
        plan_digest,
        plan_hints,
        plan_text,
    })
}

/// Go `exploreVar`: how plan generation explores one optimizer variable, with
/// its value in the start state.
enum ExploreVar {
    /// Go `costFactorVar`: each step adds a penalty of 5 times its current
    /// value.
    CostFactor(f64),
    /// Go `ratioVar`: a ratio in [0, 1] where "<=0" means disabled; each step
    /// increases it by 0.1.
    Ratio(f64),
    /// Go `switchVar`: an ON/OFF switch, which each step flips.
    Switch(bool),
}

/// Go `exploreVars`: the optimizer variables plan generation knows how to
/// tune. The optimizer may record more variables as relevant to a statement;
/// those are left untouched.
///
/// `tidb_opt_always_keep_join_key` is recorded but deliberately not explored:
/// it changes which join conditions the plan keeps, and the hints of a
/// generated binding cannot reproduce that.
const EXPLORE_VARS: &[(&str, ExploreVar)] = &[
    (vars::TIDB_OPT_INDEX_SCAN_COST_FACTOR, ExploreVar::CostFactor(def::DEF_OPT_INDEX_SCAN_COST_FACTOR)),
    (vars::TIDB_OPT_INDEX_READER_COST_FACTOR, ExploreVar::CostFactor(def::DEF_OPT_INDEX_READER_COST_FACTOR)),
    (vars::TIDB_OPT_TABLE_READER_COST_FACTOR, ExploreVar::CostFactor(def::DEF_OPT_TABLE_READER_COST_FACTOR)),
    (vars::TIDB_OPT_TABLE_FULL_SCAN_COST_FACTOR, ExploreVar::CostFactor(def::DEF_OPT_TABLE_FULL_SCAN_COST_FACTOR)),
    (vars::TIDB_OPT_TABLE_RANGE_SCAN_COST_FACTOR, ExploreVar::CostFactor(def::DEF_OPT_TABLE_RANGE_SCAN_COST_FACTOR)),
    (vars::TIDB_OPT_TABLE_ROW_ID_SCAN_COST_FACTOR, ExploreVar::CostFactor(def::DEF_OPT_TABLE_ROW_ID_SCAN_COST_FACTOR)),
    (vars::TIDB_OPT_TABLE_TIFLASH_SCAN_COST_FACTOR, ExploreVar::CostFactor(def::DEF_OPT_TABLE_TIFLASH_SCAN_COST_FACTOR)),
    (vars::TIDB_OPT_INDEX_LOOKUP_COST_FACTOR, ExploreVar::CostFactor(def::DEF_OPT_INDEX_LOOKUP_COST_FACTOR)),
    (vars::TIDB_OPT_INDEX_MERGE_COST_FACTOR, ExploreVar::CostFactor(def::DEF_OPT_INDEX_MERGE_COST_FACTOR)),
    (vars::TIDB_OPT_SORT_COST_FACTOR, ExploreVar::CostFactor(def::DEF_OPT_SORT_COST_FACTOR)),
    (vars::TIDB_OPT_TOP_N_COST_FACTOR, ExploreVar::CostFactor(def::DEF_OPT_TOP_N_COST_FACTOR)),
    (vars::TIDB_OPT_LIMIT_COST_FACTOR, ExploreVar::CostFactor(def::DEF_OPT_LIMIT_COST_FACTOR)),
    (vars::TIDB_OPT_STREAM_AGG_COST_FACTOR, ExploreVar::CostFactor(def::DEF_OPT_STREAM_AGG_COST_FACTOR)),
    (vars::TIDB_OPT_HASH_AGG_COST_FACTOR, ExploreVar::CostFactor(def::DEF_OPT_HASH_AGG_COST_FACTOR)),
    (vars::TIDB_OPT_MERGE_JOIN_COST_FACTOR, ExploreVar::CostFactor(def::DEF_OPT_MERGE_JOIN_COST_FACTOR)),
    (vars::TIDB_OPT_HASH_JOIN_COST_FACTOR, ExploreVar::CostFactor(def::DEF_OPT_HASH_JOIN_COST_FACTOR)),
    (vars::TIDB_OPT_INDEX_JOIN_COST_FACTOR, ExploreVar::CostFactor(def::DEF_OPT_INDEX_JOIN_COST_FACTOR)),
    (vars::TIDB_OPT_ORDERING_IDX_SEL_RATIO, ExploreVar::Ratio(def::DEF_TIDB_OPT_ORDERING_IDX_SEL_RATIO)),
    (vars::TIDB_OPT_RISK_EQ_SKEW_RATIO, ExploreVar::Ratio(def::DEF_OPT_RISK_EQ_SKEW_RATIO)),
    (vars::TIDB_OPT_RISK_RANGE_SKEW_RATIO, ExploreVar::Ratio(def::DEF_OPT_RISK_RANGE_SKEW_RATIO)),
    (vars::TIDB_OPT_RISK_GROUP_NDV_SKEW_RATIO, ExploreVar::Ratio(def::DEF_OPT_RISK_GROUP_NDV_SKEW_RATIO)),
    (vars::TIDB_OPT_SELECTIVITY_FACTOR, ExploreVar::Ratio(def::DEF_OPT_SELECTIVITY_FACTOR)),
    (vars::TIDB_OPT_PREFER_RANGE_SCAN, ExploreVar::Switch(def::DEF_OPT_PREFER_RANGE_SCAN)),
    (vars::TIDB_OPT_ENABLE_NO_DECORRELATE_IN_SELECT, ExploreVar::Switch(def::DEF_OPT_ENABLE_NO_DECORRELATE_IN_SELECT)),
    (vars::TIDB_OPT_ENABLE_SEMI_JOIN_REWRITE, ExploreVar::Switch(def::DEF_OPT_ENABLE_SEMI_JOIN_REWRITE)),
    (vars::TIDB_OPT_ENABLE_ALTERNATIVE_LOGICAL_PLANS, ExploreVar::Switch(def::DEF_OPT_ENABLE_ALTERNATIVE_LOGICAL_PLANS)),
];

/// The entry of `var_name` in [`EXPLORE_VARS`].
fn explore_var(var_name: &str) -> Result<&'static ExploreVar, DriverError> {
    EXPLORE_VARS
        .iter()
        .find(|(name, _)| *name == var_name)
        .map(|(_, var)| var)
        .ok_or_else(|| plain_error(format!("unsupported variable {var_name} in plan generation")))
}

/// Go `explorableFixes`: the fix controls plan generation knows how to tune,
/// with their values in the start state.
const EXPLORABLE_FIXES: &[(u64, &str)] =
    &[(tidb_fixcontrol::FIX_44855, "OFF"), (tidb_fixcontrol::FIX_45132, "1000"), (tidb_fixcontrol::FIX_52869, "OFF")];

/// Go `explorableVarsAndFixes`: drops the variables and fix controls that
/// plan generation cannot tune.
fn explorable_vars_and_fixes(mut vars: Vec<String>, mut fixes: Vec<u64>) -> (Vec<String>, Vec<u64>) {
    vars.retain(|name| explore_var(name).is_ok());
    fixes.retain(|id| EXPLORABLE_FIXES.iter().any(|(fix, _)| fix == id));
    (vars, fixes)
}

/// Go `adjustVar`: the variable's next value in plan generation.
fn adjust_var(var_name: &str, var_val: OptVarValue) -> Result<OptVarValue, DriverError> {
    Ok(match (explore_var(var_name)?, var_val) {
        // Avoid too large a penalty.
        (ExploreVar::CostFactor(_), OptVarValue::Float(v)) if v >= 1e6 => OptVarValue::Float(v),
        (ExploreVar::CostFactor(_), OptVarValue::Float(v)) => OptVarValue::Float(v * 5.0),
        (ExploreVar::Ratio(_), OptVarValue::Float(v)) if v <= 0.0 => OptVarValue::Float(0.1),
        (ExploreVar::Ratio(_), OptVarValue::Float(v)) if v + 0.1 > 1.0 => OptVarValue::Float(v),
        (ExploreVar::Ratio(_), OptVarValue::Float(v)) => OptVarValue::Float(v + 0.1),
        // Go `flipSwitch`.
        (ExploreVar::Switch(_), OptVarValue::Bool(v)) => OptVarValue::Bool(!v),
        (_, value) => unreachable!("{var_name} never holds {value:?}"),
    })
}

/// Go `adjustFix`: the fix control's next value in plan generation.
fn adjust_fix(fix_id: u64, fix_val: &str) -> Result<String, DriverError> {
    match fix_id {
        // Flip the switch.
        tidb_fixcontrol::FIX_44855 | tidb_fixcontrol::FIX_52869 => {
            if fix_val.trim().to_uppercase() == tidb_vardef::tidb_vars::OFF {
                Ok(tidb_vardef::tidb_vars::ON.to_owned())
            } else {
                Ok(tidb_vardef::tidb_vars::OFF.to_owned())
            }
        }
        tidb_fixcontrol::FIX_45132 => {
            let num = tidb_go_strconv::parse_int(fix_val, 10, 64)
                .map_err(|(_, error)| plain_error(error.to_string()))?;
            if num <= 10 {
                return Ok(fix_val.to_owned());
            }
            // Each time 50% more aggressive.
            Ok((num / 2).to_string())
        }
        _ => Err(plain_error(format!("unsupported fix-control {fix_id} in plan generation"))),
    }
}

/// Go `getStartState`: the default values of the variables and fix controls.
fn get_start_state(vars: &[String], fixes: &[u64], index_hint_count: usize) -> Result<State, DriverError> {
    let mut state = State {
        leading2: [None, None],
        index_hints: vec![None; index_hint_count],
        no_decorrelate_qb: String::new(),
        var_names: vars.to_vec(),
        var_values: Vec::with_capacity(vars.len()),
        fix_ids: fixes.to_vec(),
        fix_values: Vec::with_capacity(fixes.len()),
    };
    for var_name in vars {
        state.var_values.push(match explore_var(var_name)? {
            ExploreVar::CostFactor(def) | ExploreVar::Ratio(def) => OptVarValue::Float(*def),
            ExploreVar::Switch(def) => OptVarValue::Bool(*def),
        });
    }
    for fix_id in fixes {
        let (_, value) = EXPLORABLE_FIXES
            .iter()
            .find(|(fix, _)| fix == fix_id)
            .ok_or_else(|| plain_error(format!("unsupported fix-control {fix_id} in plan generation")))?;
        state.fix_values.push((*value).to_owned());
    }
    Ok(state)
}

fn select_of(stmt: &Stmt) -> Option<&SelectStmt> {
    match stmt {
        Stmt::Query(query) => match query.as_ref() {
            QueryStmt::Select(select) => Some(select),
            _ => None,
        },
        _ => None,
    }
}

/// A table reference's `(schema, name)` lowercased, the schema defaulted.
fn table_ref_name(default_schema: &str, table: &TableRef) -> (String, String) {
    let lower = |name: &str| tidb_hack::go_to_lower(&name);
    match table.name.as_slice() {
        [schema, name] => {
            let schema = lower(schema);
            (if schema.is_empty() { default_schema.to_owned() } else { schema }, lower(name))
        }
        [.., name] => (default_schema.to_owned(), lower(name)),
        [] => (default_schema.to_owned(), String::new()),
    }
}

/// Go `extractSelectTableNames`: every table name in the SELECT statement,
/// by `schema.name`, sorted.
fn extract_select_table_names(default_schema: &str, stmt: &Stmt) -> Vec<TableName> {
    struct Extractor<'a> {
        default_schema: &'a str,
        table_names: BTreeMap<String, TableName>,
    }
    impl Visitor for Extractor<'_> {
        fn enter(&mut self, node: &mut dyn Any) -> bool {
            if let Some(table) = node.downcast_ref::<TableRef>() {
                let (schema, name) = table_ref_name(self.default_schema, table);
                let table = TableName {
                    schema,
                    name,
                    alias: String::new(),
                };
                self.table_names.entry(table.to_string()).or_insert(table);
            }
            false
        }
        fn leave(&mut self, _node: &mut dyn Any) -> bool {
            true
        }
    }
    let Some(select) = select_of(stmt) else {
        return Vec::new(); // only SELECT statements are supported for now
    };
    let mut extractor = Extractor {
        default_schema,
        table_names: BTreeMap::new(),
    };
    select.clone().accept(&mut extractor);
    extractor.table_names.into_values().collect()
}

/// Go `extractNoDecorrelateQBs`: the query-block names of the subqueries
/// below the top SELECT, sorted.
fn extract_no_decorrelate_qbs(stmt: &Stmt) -> Vec<String> {
    let Some(select) = select_of(stmt) else {
        return Vec::new(); // only SELECT statements are supported for now
    };
    let mut select = select.clone();
    // Go `selectOffsetAssigner`.
    struct OffsetAssigner(i32);
    impl Visitor for OffsetAssigner {
        fn enter(&mut self, node: &mut dyn Any) -> bool {
            if let Some(select) = node.downcast_mut::<SelectStmt>() {
                self.0 += 1;
                select.query_block_offset = self.0.into();
            }
            false
        }
        fn leave(&mut self, _node: &mut dyn Any) -> bool {
            true
        }
    }
    select.accept(&mut OffsetAssigner(0));

    // Go `subqueryOffsetExtractor`.
    struct SubqueryOffsets(std::collections::BTreeSet<i32>);
    impl Visitor for SubqueryOffsets {
        fn enter(&mut self, node: &mut dyn Any) -> bool {
            if let Some(expr) = node.downcast_ref::<Expr>() {
                let query = match expr {
                    Expr::Subquery(query) => Some(query.as_ref()),
                    Expr::Exists { subquery, .. }
                    | Expr::InSubquery { subquery, .. }
                    | Expr::CompareSubquery { subquery, .. } => Some(subquery.as_ref()),
                    _ => None,
                };
                if let Some(query) = query {
                    collect_subquery_offsets(query, &mut self.0);
                }
            }
            false
        }
        fn leave(&mut self, _node: &mut dyn Any) -> bool {
            true
        }
    }
    let mut extractor = SubqueryOffsets(std::collections::BTreeSet::new());
    select.accept(&mut extractor);
    let top_offset = select.query_block_offset.get();
    let mut qb_names: Vec<String> = extractor
        .0
        .into_iter()
        .filter(|offset| *offset != top_offset)
        .filter_map(|offset| tidb_hint::generate_qb_name(tidb_hint::NodeType::Select, offset).ok())
        .collect();
    qb_names.sort_by_key(|name| tidb_hack::go_to_lower(&name));
    qb_names
}

/// Go `collectSubqueryOffsets` / `collectSubqueryOffsetsFromSelectList`.
fn collect_subquery_offsets(query: &QueryStmt, offsets: &mut std::collections::BTreeSet<i32>) {
    match query {
        QueryStmt::Select(select) => {
            if select.query_block_offset.get() > 0 {
                offsets.insert(select.query_block_offset.get());
            }
        }
        QueryStmt::SetOpr(set_opr) => {
            for term in &set_opr.terms {
                collect_term_offsets(&term.body, offsets);
            }
        }
    }
}

fn collect_term_offsets(body: &SetOprTermBody, offsets: &mut std::collections::BTreeSet<i32>) {
    match body {
        SetOprTermBody::Select(select) => {
            if select.query_block_offset.get() > 0 {
                offsets.insert(select.query_block_offset.get());
            }
        }
        SetOprTermBody::Nested(set_opr) => {
            for term in &set_opr.terms {
                collect_term_offsets(&term.body, offsets);
            }
        }
    }
}

/// Go `predicateColumnExtractor`: the columns of `table` the predicates
/// name, subqueries excluded.
struct PredicateColumnExtractor<'a> {
    table: &'a TableName,
    columns: HashSet<String>,
    allow_any_table: bool,
}

impl Visitor for PredicateColumnExtractor<'_> {
    fn enter(&mut self, node: &mut dyn Any) -> bool {
        // Only the current SELECT's predicates; inner queries are skipped.
        if node.is::<QueryStmt>() || node.is::<SelectStmt>() {
            return true;
        }
        let Some(Expr::Column(path)) = node.downcast_ref::<Expr>() else {
            return false;
        };
        let lower = |name: &str| tidb_hack::go_to_lower(name);
        let (schema, table, name) = match path.as_slice() {
            [schema, table, name] => (lower(schema), lower(table), lower(name)),
            [table, name] => (String::new(), lower(table), lower(name)),
            [name] => (String::new(), String::new(), lower(name)),
            _ => return false,
        };
        if !self.allow_any_table {
            if table.is_empty() || !matches_column_table(self.table, &schema, &table) {
                return false;
            }
        } else if !schema.is_empty() && schema != self.table.schema {
            return false;
        }
        self.columns.insert(name);
        false
    }

    fn leave(&mut self, _node: &mut dyn Any) -> bool {
        true
    }
}

/// Go `matchesColumnTable`.
fn matches_column_table(target: &TableName, schema: &str, table: &str) -> bool {
    if !schema.is_empty() && schema != target.schema {
        return false;
    }
    if table.is_empty() {
        return false;
    }
    if table == target.name {
        return true;
    }
    !target.alias.is_empty() && table == target.alias
}

/// Go `extractSelectTableNamesWithAlias`: the FROM clause's tables with
/// their aliases, sorted.
fn extract_select_table_names_with_alias(default_schema: &str, select: &SelectStmt) -> Vec<TableName> {
    fn collect_node(default_schema: &str, node: &JoinNode, tables: &mut BTreeMap<String, TableName>) {
        match node {
            JoinNode::Table(table) => {
                let (schema, name) = table_ref_name(default_schema, table);
                let alias = table.alias.as_deref().map(|alias| tidb_hack::go_to_lower(&alias)).unwrap_or_default();
                let key = format!("{schema}.{name}:{alias}");
                tables.insert(key, TableName { schema, name, alias });
            }
            JoinNode::Join(join) => collect_join(default_schema, join, tables),
            _ => {}
        }
    }
    fn collect_join(default_schema: &str, join: &Join, tables: &mut BTreeMap<String, TableName>) {
        collect_node(default_schema, &join.left, tables);
        if let Some(right) = &join.right {
            collect_node(default_schema, right, tables);
        }
    }
    let Some(from) = &select.from else {
        return Vec::new();
    };
    let mut tables = BTreeMap::new();
    collect_join(default_schema, from, &mut tables);
    let mut names: Vec<TableName> = tables.into_values().collect();
    names.sort_by_key(ToString::to_string);
    names
}

/// Go `collectJoinPredicates`: the ON conditions of the FROM clause.
fn collect_join_predicates(join: &Join, extractor: &mut PredicateColumnExtractor<'_>) {
    if let Some(on) = &join.on {
        on.clone().accept(extractor);
    }
    for node in std::iter::once(&join.left).chain(join.right.as_ref()) {
        if let JoinNode::Join(join) = node {
            collect_join_predicates(join, extractor);
        }
    }
}

/// Go `extractSelectIndexHints`: per FROM table, the index hints worth
/// trying (an empty option first, so no index path is forced).
fn extract_select_index_hints(
    sctx: &dyn BindingSessionContext,
    default_schema: &str,
    stmt: &Stmt,
) -> Vec<Vec<Option<IndexHint>>> {
    let Some(select) = select_of(stmt) else {
        return Vec::new();
    };
    let table_names = extract_select_table_names_with_alias(default_schema, select);
    if table_names.is_empty() {
        return Vec::new();
    }
    let allow_any_table = table_names.len() == 1;
    let mut hint_options = Vec::with_capacity(table_names.len());
    for target in &table_names {
        let mut options: Vec<Option<IndexHint>> = vec![None];
        let mut extractor = PredicateColumnExtractor {
            table: target,
            columns: HashSet::new(),
            allow_any_table,
        };
        if let Some(where_clause) = &select.where_clause {
            where_clause.clone().accept(&mut extractor);
        }
        if let Some(from) = &select.from {
            collect_join_predicates(from, &mut extractor);
        }
        if extractor.columns.is_empty() {
            hint_options.push(options);
            continue;
        }
        let Some(table_info) = sctx.table_info_by_name(&target.schema, &target.name) else {
            hint_options.push(options);
            continue;
        };
        let use_invisible = sctx
            .get_system_var(vars::TIDB_OPT_USE_INVISIBLE_INDEXES)
            .is_ok_and(|value| value.eq_ignore_ascii_case("ON") || value == "1");
        let table_info = table_info.read();
        let mut seen = HashSet::new();
        for index in table_info.indices.iter_deref() {
            let index = index.read();
            if index.state != tidb_model::SchemaState::PUBLIC {
                continue;
            }
            if !use_invisible && index.invisible {
                continue;
            }
            if index.is_columnar_index() || index.inverted_info.is_some() {
                continue;
            }
            if table_info.is_common_handle && index.primary {
                continue;
            }
            let Some(first) = index.columns.get(0) else {
                continue;
            };
            if !extractor.columns.contains(first.read().name.lowercase()) {
                continue;
            }
            let hint = IndexHint {
                table: target.clone(),
                index: index.name.original().to_owned(),
            };
            if !seen.insert(hint.index.clone()) {
                continue;
            }
            options.push(Some(hint));
        }
        hint_options.push(options);
    }
    hint_options
}

/// Go `binding_plan_generation_test.go`.
#[cfg(test)]
mod tests {
    use super::*;

    fn round_to_4_decimal(value: OptVarValue) -> f64 {
        let OptVarValue::Float(num) = value else { panic!("a float") };
        (num * 1e4).round() / 1e4
    }

    #[test]
    fn test_adjust_fixes() {
        assert_eq!(adjust_fix(tidb_fixcontrol::FIX_44855, "on").unwrap(), tidb_vardef::tidb_vars::OFF);
        assert_eq!(adjust_fix(tidb_fixcontrol::FIX_44855, "off      ").unwrap(), tidb_vardef::tidb_vars::ON);
        assert_eq!(adjust_fix(tidb_fixcontrol::FIX_45132, "1000").unwrap(), "500");
        assert_eq!(adjust_fix(tidb_fixcontrol::FIX_45132, "30").unwrap(), "15");
        assert_eq!(adjust_fix(tidb_fixcontrol::FIX_45132, "8").unwrap(), "8");
    }

    #[test]
    fn test_adjust_vars() {
        // Cost factors.
        let f = OptVarValue::Float;
        assert_eq!(adjust_var(vars::TIDB_OPT_INDEX_SCAN_COST_FACTOR, f(1.0)).unwrap(), f(5.0));
        assert_eq!(adjust_var(vars::TIDB_OPT_INDEX_SCAN_COST_FACTOR, f(5.0)).unwrap(), f(25.0));
        assert_eq!(adjust_var(vars::TIDB_OPT_INDEX_SCAN_COST_FACTOR, f(1e5)).unwrap(), f(5e5));
        assert_eq!(adjust_var(vars::TIDB_OPT_INDEX_SCAN_COST_FACTOR, f(2e6)).unwrap(), f(2e6));

        let ratio = vars::TIDB_OPT_ORDERING_IDX_SEL_RATIO;
        assert_eq!(round_to_4_decimal(adjust_var(ratio, f(-1.0)).unwrap()), 0.1);
        assert_eq!(round_to_4_decimal(adjust_var(ratio, f(0.2)).unwrap()), 0.3);
        assert_eq!(round_to_4_decimal(adjust_var(ratio, f(0.55)).unwrap()), 0.65);
        assert_eq!(round_to_4_decimal(adjust_var(ratio, f(0.95)).unwrap()), 0.95);

        assert!(adjust_var(vars::TIFLASH_REPLICA_READ, f(-1.0)).is_err()); // unsupported
    }

    #[test]
    fn test_start_state() {
        let vars: Vec<String> = [
            vars::TIDB_OPT_INDEX_SCAN_COST_FACTOR,
            vars::TIDB_OPT_INDEX_READER_COST_FACTOR,
            vars::TIDB_OPT_TABLE_READER_COST_FACTOR,
            vars::TIDB_OPT_TABLE_FULL_SCAN_COST_FACTOR,
            vars::TIDB_OPT_TABLE_RANGE_SCAN_COST_FACTOR,
            vars::TIDB_OPT_TABLE_ROW_ID_SCAN_COST_FACTOR,
            vars::TIDB_OPT_TABLE_TIFLASH_SCAN_COST_FACTOR,
            vars::TIDB_OPT_INDEX_LOOKUP_COST_FACTOR,
            vars::TIDB_OPT_INDEX_MERGE_COST_FACTOR,
            vars::TIDB_OPT_SORT_COST_FACTOR,
            vars::TIDB_OPT_TOP_N_COST_FACTOR,
            vars::TIDB_OPT_LIMIT_COST_FACTOR,
            vars::TIDB_OPT_STREAM_AGG_COST_FACTOR,
            vars::TIDB_OPT_HASH_AGG_COST_FACTOR,
            vars::TIDB_OPT_MERGE_JOIN_COST_FACTOR,
            vars::TIDB_OPT_HASH_JOIN_COST_FACTOR,
            vars::TIDB_OPT_INDEX_JOIN_COST_FACTOR,
            vars::TIDB_OPT_ORDERING_IDX_SEL_RATIO,
            vars::TIDB_OPT_RISK_EQ_SKEW_RATIO,
            vars::TIDB_OPT_RISK_RANGE_SKEW_RATIO,
            vars::TIDB_OPT_RISK_GROUP_NDV_SKEW_RATIO,
            vars::TIDB_OPT_SELECTIVITY_FACTOR,
            vars::TIDB_OPT_PREFER_RANGE_SCAN,
            vars::TIDB_OPT_ENABLE_NO_DECORRELATE_IN_SELECT,
            vars::TIDB_OPT_ENABLE_SEMI_JOIN_REWRITE,
        ]
        .iter()
        .map(|name| (*name).to_owned())
        .collect();
        let fixes = [tidb_fixcontrol::FIX_44855, tidb_fixcontrol::FIX_45132, tidb_fixcontrol::FIX_52869];
        let state = get_start_state(&vars, &fixes, 0).unwrap();
        assert_eq!(
            state.encode(),
            "1.0000,1.0000,1.0000,1.0000,1.0000,1.0000,1.0000,1.0000,1.0000,1.0000,1.0000,1.0000,1.0000,1.0000,1.0000,1.0000,1.0000,0.0100,0.0000,0.0000,0.0000,0.8000,true,false,false,OFF,1000,OFF"
        );
    }

    /// Go `TestExploreVarsRegistry`: every variable's start value and its
    /// adjusted one are of one type, and what is recorded but cannot be tuned
    /// is dropped.
    #[test]
    fn test_explore_vars_registry() {
        let names: Vec<String> = EXPLORE_VARS.iter().map(|(name, _)| (*name).to_owned()).collect();
        let state = get_start_state(&names, &[], 0).unwrap();
        for (name, value) in names.iter().zip(&state.var_values) {
            adjust_var(name, *value).unwrap();
        }
        let (vars, fixes) = explorable_vars_and_fixes(
            [
                vars::TIDB_OPT_ENABLE_SKIP_SCAN,
                vars::TIDB_OPT_HASH_JOIN_COST_FACTOR,
                vars::TIDB_OPT_AGG_PUSH_DOWN,
                vars::TIDB_OPT_CARTESIAN_JOIN_ORDER_THRESHOLD,
            ]
            .map(str::to_owned)
            .to_vec(),
            vec![tidb_fixcontrol::FIX_45822, tidb_fixcontrol::FIX_44855],
        );
        assert_eq!(vars, [tidb_vardef::tidb_vars::TIDB_OPT_HASH_JOIN_COST_FACTOR]);
        assert_eq!(fixes, [tidb_fixcontrol::FIX_44855]);
    }
}
