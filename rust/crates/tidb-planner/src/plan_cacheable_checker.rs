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

//! Plan-cache admission: Go `plan_cacheable_checker.go`'s `IsASTCacheable`,
//! decided at `PREPARE`, and its non-prepared half
//! (`NonPreparedPlanCacheableWithCtx`, `isSelectStmtNonPrepCacheableFastCheck`,
//! `extractTableNames`, the `nonPreparedPlanCacheableChecker` visitor) with
//! `plan_cache_param.go`'s `GetParamSQLFromAST` and `paramReplacer`, which
//! the walk applies as it admits.
//!
//! The retained physical trees and execute-time recursive rebuild live in
//! the executor's `PreparedSelectPlan`; this module only decides whether
//! a statement may enter that cache.

use std::any::Any;
use std::borrow::Cow;

use tidb_ast::{
    Expr, GroupByItem, IsTarget, JoinNode, OrderItem, QueryStmt, SelectField, SelectStmt, Stmt, Visitable, Visitor,
};
use tidb_charset::Collation;
use tidb_datatype::{Datum, Decimal, StringDatum};
use tidb_filter::is_system_schema;
use tidb_hack::{GoCaseCompare, GoToLower};
use tidb_infoschema::{SessionExtendedInfoSchema, TableEntry};
use tidb_mysql::to_lowercase as go_simple_lowercase;

/// Go `getMaxParamLimit`'s default: more than this many values in one IN
/// list, or `rows * cols` in one `INSERT`, refuses caching to save memory.
pub const MAX_NUM_PARAM: usize = 200;

/// Why a statement of any other kind has no cached plan.
pub const NOT_CACHEABLE_STATEMENT: &str = "not a SELECT/UPDATE/INSERT/DELETE/SET statement";

/// Go `expression.UnCacheableFunctions`: names whose value depends on session
/// state the cache key does not carry.
const UNCACHEABLE_FUNCTIONS: &[&str] = &[
    "database",
    "current_user",
    "current_role",
    "current_resource_group",
    "user",
    "connection_id",
    "last_insert_id",
    "row_count",
    "version",
    "version_with_update",
    "like",
    // Go: "SETVAR called by name is a user variable assignment, which is not
    // cached either. Its masking policy check depends on the session
    // planning it, and so do those of GET_LOCK and SETVAL."
    "setvar",
    "get_lock",
    "setval",
    "json_object",
    "json_array",
    "coalesce",
    "convert",
    "aes_encrypt",
    "aes_decrypt",
];

/// Go's `ast.DateLiteral`, `ast.TimeLiteral` and `ast.TimestampLiteral`, the
/// functions of `DATE '..'`, `TIME '..'` and `TIMESTAMP '..'` that
/// `UnCacheableFunctions` lists; `None` for any other cast.
fn time_literal_function(style: tidb_ast::CastStyle) -> Option<&'static str> {
    match style {
        tidb_ast::CastStyle::DateLiteral => Some("'tidb`.(dateliteral"),
        tidb_ast::CastStyle::TimeLiteral => Some("'tidb`.(timeliteral"),
        tidb_ast::CastStyle::TimestampLiteral => Some("'tidb`.(timestampliteral"),
        _ => None,
    }
}

/// Go `IsASTCacheable`: whether Go's prepared plan cache would admit this
/// statement, with Go's reason when it would not.
///
/// The kind gate comes first, as Go's does: only `SELECT`/`UPDATE`/`INSERT`/
/// `DELETE` and a set operation are cacheable at all. The `EXECUTE` of any
/// other kind re-plans every time and reports 0 -- which is also what a
/// DISABLED cache reports, so a refusal here is never observable as an error.
pub fn stmt_cacheable(
    stmt: &mut tidb_ast::Stmt,
    context: CacheableContext<'_>,
) -> Result<(), String> {
    let kind_ok = match stmt {
        tidb_ast::Stmt::Query(_) => true,
        tidb_ast::Stmt::Dml(dml) => cacheable_dml_kind(dml),
        _ => false,
    };
    if !kind_ok {
        return Err(NOT_CACHEABLE_STATEMENT.to_owned());
    }
    let mut checker = CacheableChecker {
        context,
        refusal: None,
        sum_in_list_len: 0,
        cte_can_use: Vec::new(),
        with_scope_offsets: Vec::new(),
    };
    stmt.accept(&mut checker);
    match checker.refusal {
        Some(reason) => Err(reason),
        None => Ok(()),
    }
}

fn cacheable_dml_kind(dml: &tidb_ast::DmlStmt) -> bool {
    match dml {
        tidb_ast::DmlStmt::Insert(_)
        | tidb_ast::DmlStmt::Update(_)
        | tidb_ast::DmlStmt::Delete(_) => true,
        _ => false,
    }
}

/// Session and infoschema state read by Go's `IsASTCacheable` visitor.
#[derive(Clone, Copy)]
pub struct CacheableContext<'a> {
    /// The statement's schema.
    pub catalog: &'a SessionExtendedInfoSchema,
    /// The current database.
    pub current_database: &'a str,
    /// Go `tidb_enable_plan_cache_for_param_limit`.
    pub enable_param_limit: bool,
    /// Go `tidb_enable_plan_cache_for_subquery`.
    pub enable_subquery: bool,
    /// Whether partitions prune dynamically (`tidb_partition_prune_mode`).
    pub dynamic_partition_prune: bool,
    /// Whether partitioned tables are uncacheable.
    pub disable_partition_cache: bool,
    /// Go `tidb_enable_plan_cache_for_generated_columns`.
    pub enable_generated_columns: bool,
    /// Go `MaxNumParam`: the most parameters a cacheable statement may have.
    pub max_num_param: usize,
}

/// Go's `cacheableChecker` visitor, over this tier's AST.
struct CacheableChecker<'a> {
    context: CacheableContext<'a>,
    refusal: Option<String>,
    /// Go `sumInListLen`: IN-list lengths accumulate across the statement.
    sum_in_list_len: usize,
    /// Unqualified CTE names visible at the current traversal point.
    cte_can_use: Vec<String>,
    /// CTE visibility length on entry to each query block owning a WITH.
    with_scope_offsets: Vec<usize>,
}

impl CacheableChecker<'_> {
    fn refuse(&mut self, reason: impl Into<Cow<'static, str>>) -> bool {
        self.refusal = Some(reason.into().into_owned());
        // Skipping children is enough; `leave` keeps returning `true` so the
        // walk winds down without visiting further subtrees' contents, and
        // the FIRST reason -- Go's -- is the one reported.
        true
    }

    fn enter_with_scope(&mut self, with: &tidb_ast::WithClause) {
        self.with_scope_offsets.push(self.cte_can_use.len());
        if with.recursive {
            self.cte_can_use
                .extend(with.ctes.iter().map(|cte| cte.name.go_to_lower()));
        }
    }

    fn leave_with_scope(&mut self) {
        if let Some(offset) = self.with_scope_offsets.pop() {
            self.cte_can_use.truncate(offset);
        }
    }

    fn check_table(&mut self, path: &[tidb_ast::Name]) -> bool {
        let Some(table) = path.last() else {
            return false;
        };
        if path.len() == 1 && self.cte_can_use.iter().any(|cte| cte.go_lower_eq(table)) {
            return false;
        }
        let database = if path.len() > 1 {
            &path[path.len() - 2]
        } else {
            self.context.current_database
        };
        match check_table_cacheable(&self.context, database, table, false) {
            Ok(()) => false,
            Err(reason) => self.refuse(reason),
        }
    }
}

/// Go `checkTableCacheable`: whether a plan over this table may be cached;
/// the non-prepared cache also refuses a table that stores no rows.
fn check_table_cacheable(
    context: &CacheableContext<'_>,
    database: &str,
    table: &str,
    is_non_prep: bool,
) -> Result<(), Cow<'static, str>> {
    let Some(entry) = context.catalog.table_in(database, table) else {
        return Err(format!(
            "find table {database}.{table} failed: [schema:1146]Table '{database}.{table}' doesn't exist"
        )
        .into());
    };
    if let TableEntry::Kv(table) = entry {
        if table.partition().is_some() {
            if !context.dynamic_partition_prune {
                return Err(
                    "query accesses partitioned tables is un-cacheable if tidb_partition_pruning_mode = 'static'".into(),
                );
            }
            if context.disable_partition_cache {
                return Err("Fix33031 fix-control set and partitioned table".into());
            }
        }
        if !context.enable_generated_columns
            && table.columns().iter().any(|column| column.generated.is_some())
        {
            return Err("query accesses generated columns is un-cacheable".into());
        }
        if table.temp_table_type() != tidb_model::TempTableType::NONE {
            return Err("query accesses temporary tables is un-cacheable".into());
        }
    }
    if is_non_prep {
        if entry.is_view() {
            return Err("queries that access views are not supported".into());
        }
        if entry.is_sequence() {
            return Err("queries that access in-memory tables".into());
        }
    }
    Ok(())
}

impl Visitor for CacheableChecker<'_> {
    fn enter(&mut self, node: &mut dyn Any) -> bool {
        if self.refusal.is_some() {
            return true;
        }
        if let Some(select) = node.downcast_ref::<tidb_ast::SelectStmt>() {
            if let Some(with) = &select.with {
                self.enter_with_scope(with);
            }
        }
        if let Some(set_opr) = node.downcast_ref::<tidb_ast::SetOprStmt>() {
            if let Some(with) = &set_opr.with {
                self.enter_with_scope(with);
            }
        }
        // Go opens no WITH scope for UPDATE/DELETE; a recursive CTE still
        // exposes its name before its own query is walked.
        let dml_with = node
            .downcast_ref::<tidb_ast::UpdateStmt>()
            .and_then(|update| update.with.as_ref())
            .or_else(|| {
                node.downcast_ref::<tidb_ast::DeleteStmt>()
                    .and_then(|delete| delete.with.as_ref())
            });
        if let Some(with) = dml_with.filter(|with| with.recursive) {
            self.cte_can_use
                .extend(with.ctes.iter().map(|cte| cte.name.go_to_lower()));
        }
        if let Some(insert) = node.downcast_ref::<tidb_ast::InsertStmt>() {
            if insert.source.is_none() {
                let rows = insert.rows.len();
                let columns = insert.rows.first().map_or(0, Vec::len);
                if rows.saturating_mul(columns) > self.context.max_num_param {
                    return self.refuse("too many values in the insert statement");
                }
            }
            if self.check_table(&insert.table) {
                return true;
            }
        }
        if let Some(table) = node.downcast_ref::<tidb_ast::TableRef>() {
            if self.check_table(&table.name) {
                return true;
            }
        }
        if let Some(expr) = node.downcast_ref::<tidb_ast::Expr>() {
            match expr {
                // Go `*ast.VariableExpr`, a user or a system variable: its
                // value is not in the cache key.
                tidb_ast::Expr::UserVar(_)
                | tidb_ast::Expr::SysVar { .. }
                | tidb_ast::Expr::Assign { .. } => {
                    return self.refuse("query has user-defined variables is un-cacheable");
                }
                tidb_ast::Expr::In { list, .. } => {
                    self.sum_in_list_len += list.len();
                    if self.sum_in_list_len > self.context.max_num_param {
                        return self.refuse("too many values in in-list");
                    }
                }
                tidb_ast::Expr::Subquery(_)
                | tidb_ast::Expr::Exists { .. }
                | tidb_ast::Expr::InSubquery { .. }
                | tidb_ast::Expr::CompareSubquery { .. }
                    if !self.context.enable_subquery =>
                {
                    return self.refuse("query has sub-queries is un-cacheable");
                }
                tidb_ast::Expr::Func { name, .. }
                | tidb_ast::Expr::GenericFuncCall { name, .. } => {
                    let lowered = name.to_ascii_lowercase();
                    if UNCACHEABLE_FUNCTIONS.contains(&lowered.as_str()) {
                        return self.refuse(format!("query has '{lowered}' is un-cacheable"));
                    }
                }
                // Go parses `CONVERT(expr USING charset)` as a FuncCallExpr
                // named `convert`, which is in UnCacheableFunctions. Rust
                // keeps the custom restore syntax in a dedicated AST node.
                tidb_ast::Expr::ConvertUsing { .. } => {
                    return self.refuse("query has 'convert' is un-cacheable");
                }
                tidb_ast::Expr::Cast(cast) => {
                    if let Some(name) = time_literal_function(cast.style) {
                        return self.refuse(format!("query has '{name}' is un-cacheable"));
                    }
                }
                _ => {}
            }
        }
        // Go `*ast.OrderByClause` / `*ast.GroupByClause`: a marker AS the
        // by-item re-sorts per execution, which no cached plan can express.
        if let Some(order) = node.downcast_ref::<tidb_ast::OrderItem>() {
            if matches!(order.expr, tidb_ast::Expr::ParamMarker { .. }) {
                return self.refuse("query has 'order by ?' is un-cacheable");
            }
        }
        if let Some(group) = node.downcast_ref::<tidb_ast::GroupByItem>() {
            if matches!(group.expr, tidb_ast::Expr::ParamMarker { .. }) {
                return self.refuse("query has 'group by ?' is un-cacheable");
            }
        }
        if let Some(limit) = node.downcast_ref::<tidb_ast::Limit>() {
            if !self.context.enable_param_limit {
                if matches!(limit.count, tidb_ast::Expr::ParamMarker { .. }) {
                    return self.refuse("query has 'limit ?' is un-cacheable");
                }
                if limit
                    .offset
                    .as_ref()
                    .is_some_and(|offset| matches!(offset, tidb_ast::Expr::ParamMarker { .. }))
                {
                    return self.refuse("query has 'limit ?, 10' is un-cacheable");
                }
            }
        }
        if let Some(bound) = node.downcast_ref::<tidb_ast::FrameBound>() {
            let expression = match bound {
                tidb_ast::FrameBound::Preceding(expression)
                | tidb_ast::FrameBound::Following(expression) => Some(expression.as_ref()),
                _ => None,
            };
            // Go keeps an INTERVAL's unit beside the bound: `node.Expr` is its
            // magnitude.
            if expression.is_some_and(|expr| {
                matches!(crate::plan_builder::window::interval_value(expr), tidb_ast::Expr::ParamMarker { .. })
            }) {
                return self.refuse("query has ? in window function frames is un-cacheable");
            }
        }
        false
    }

    fn leave(&mut self, node: &mut dyn Any) -> bool {
        if let Some(cte) = node.downcast_ref::<tidb_ast::Cte>() {
            if !self
                .cte_can_use
                .iter()
                .any(|name| name.go_lower_eq(&cte.name))
            {
                self.cte_can_use.push(cte.name.go_to_lower());
            }
        }
        if node
            .downcast_ref::<tidb_ast::SelectStmt>()
            .is_some_and(|select| select.with.is_some())
            || node
                .downcast_ref::<tidb_ast::SetOprStmt>()
                .is_some_and(|set_opr| set_opr.with.is_some())
        {
            self.leave_with_scope();
        }
        true
    }
}

/// Why a statement may not enter the non-prepared plan cache.
///
/// The payload is Go's own reason string, verbatim, so a future
/// `tidb_last_plan_cache_reason`-style surface reports what TiDB reports and
/// so a divergence in the refusal itself is visible rather than silent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
    /// Go's own reason string, verbatim.
    pub reason: Cow<'static, str>,
    /// Whether Go increments `GetNonPrepPlanCacheUnsupportedCounter` for
    /// this refusal: checker-walk refusals set `cacheable=false` and count
    /// (`plan_cacheable_checker.go:470-476`), while the clause-level
    /// fast-check refusals and the statement-kind top gate return before
    /// the counter exists to them.
    pub counted: bool,
}

impl Refusal {
    /// A checker-walk refusal: counted by the unsupported counter.
    pub fn walk(reason: impl Into<Cow<'static, str>>) -> Self {
        Self {
            reason: reason.into(),
            counted: true,
        }
    }

    /// A clause-level fast-check refusal: not counted.
    pub fn fast(reason: impl Into<Cow<'static, str>>) -> Self {
        Self {
            reason: reason.into(),
            counted: false,
        }
    }
}

/// One parameterized statement and its execute-time literal values.
pub struct ParameterizedSelect {
    /// The cache key: the current database and the parameterized statement's
    /// restored text.
    pub key: String,
    /// The statement with its parameterized literals replaced by markers.
    pub statement: Stmt,
    /// The replaced literals, in marker order.
    pub values: Vec<Datum>,
    /// Go `PlanCacheStmt.exactDecimalParamOffsets` (e953a09d9d5): the
    /// markers inside an admitted UPDATE assignment's COALESCE, whose
    /// DECIMAL precision and scale a cached plan must match exactly.
    pub exact_decimal_param_offsets: Vec<usize>,
}

/// Go `NonPreparedPlanCacheableWithCtx` followed by `GetParamSQLFromAST`: the
/// statement-kind and clause refusals, the checker's walk, then a copy of the
/// statement whose literals are ordered markers, and those literals.
///
/// # Errors
///
/// Go's reason for a statement the non-prepared plan cache does not take.
pub fn get_param_sql_from_ast(
    stmt: &Stmt,
    context: CacheableContext<'_>,
    enable_for_dml: bool,
    string_collation: Collation,
) -> Result<ParameterizedSelect, Refusal> {
    let plain_select = matches!(stmt, Stmt::Query(query)
        if matches!(&**query, QueryStmt::Select(select) if select.lock.is_none()));
    if !enable_for_dml && !plain_select {
        return Err(Refusal::fast("not a SELECT statement"));
    }
    let mut walk = Walk {
        context,
        tables: Vec::new(),
        params: Vec::new(),
        string_collation,
        const_count: 0,
        filter_depth: 0,
        admit_coalesce: false,
        exact_decimal_param_offsets: Vec::new(),
    };
    let admitted = walk.check(stmt)?;
    let mut statement = stmt.clone();
    walk.replace(&mut statement, &admitted)?;
    let mut key = String::with_capacity(64);
    key.push_str(context.current_database);
    key.push('|');
    key.push_str(&statement.restore());
    Ok(ParameterizedSelect {
        key,
        statement,
        values: walk.params,
        exact_decimal_param_offsets: walk.exact_decimal_param_offsets,
    })
}

impl Walk<'_> {
    /// Go `NonPreparedPlanCacheableWithCtx` past its first gate, visiting in
    /// the order `ast.Walk` does: the first refusal is the one reported.
    /// Answers, for an UPDATE, which assignments may keep their COALESCE.
    fn check(&mut self, stmt: &Stmt) -> Result<Vec<bool>, Refusal> {
        let unsupported = || Refusal::fast("not a SELECT/UPDATE/INSERT/DELETE statement");
        let dml = match stmt {
            Stmt::Query(query) => {
                let QueryStmt::Select(select) = &**query else {
                    return Err(unsupported());
                };
                self.is_select_stmt_non_prep_cacheable_fast_check(select)?;
                self.check_select(select)?;
                return Ok(Vec::new());
            }
            Stmt::Dml(dml) => &**dml,
            _ => return Err(unsupported()),
        };
        match dml {
            tidb_ast::DmlStmt::Update(update) => {
                if !update.hints.is_empty() {
                    return Err(Refusal::fast("not support update statement with table hints"));
                }
                // Go has a refusal for `UpdateStmt.MultipleTable`, which its
                // parser never sets: an UPDATE over a join is taken.
                let join = match &update.kind {
                    tidb_ast::UpdateKind::Single(table) => {
                        self.push_table(&table.name);
                        None
                    }
                    tidb_ast::UpdateKind::Multi { from, .. } => {
                        self.extract_table_names(from)?;
                        Some(from)
                    }
                };
                let one_table = self.tables.len() == 1;
                let admitted: Vec<bool> = update
                    .assignments
                    .iter()
                    .map(|assignment| one_table && self.supported_coalesce_assignment(assignment))
                    .collect();
                self.check_dml_with(update.with.is_some())?;
                self.check_tables(0)?;
                if let Some(join) = join {
                    self.check_join_conditions(join)?;
                }
                for (assignment, &admitted) in update.assignments.iter().zip(&admitted) {
                    self.admit_coalesce = admitted;
                    let checked = self.check_expr(&assignment.value);
                    self.admit_coalesce = false;
                    checked?;
                }
                self.check_filter_order_limit(
                    update.where_clause.as_ref(),
                    &update.order_by,
                    update.limit.as_ref(),
                )?;
                Ok(admitted)
            }
            tidb_ast::DmlStmt::Insert(insert) => {
                if !insert.hints.is_empty() {
                    return Err(Refusal::fast("not support insert statement with table hints"));
                }
                if let Some(source) = insert.source.as_deref() {
                    let QueryStmt::Select(select) = source else {
                        return Err(Refusal::fast("not a select statement"));
                    };
                    self.is_select_stmt_non_prep_cacheable_fast_check(select)?;
                    self.push_table(&insert.table);
                    // Go `extractTableNames` counts the target with the
                    // tables the SELECT reads.
                    self.check_table_count()?;
                    self.check_select(select)?;
                    // The target follows the SELECT's own tables.
                    self.check_tables(self.tables.len() - 1)?;
                } else {
                    let columns = insert.rows.first().map_or(0, Vec::len);
                    if insert.rows.len() * columns > self.context.max_num_param {
                        return Err(Refusal::fast("too many values in the insert statement"));
                    }
                    self.push_table(&insert.table);
                    self.check_tables(0)?;
                }
                for value in insert.rows.iter().flatten() {
                    self.check_expr(value)?;
                }
                for assignment in &insert.on_duplicate {
                    self.check_expr(&assignment.value)?;
                }
                Ok(Vec::new())
            }
            tidb_ast::DmlStmt::Delete(delete) => {
                if !delete.hints.is_empty() {
                    // Go's own message names INSERT here.
                    return Err(Refusal::fast("not support insert statement with table hints"));
                }
                let tidb_ast::DeleteKind::Single(table) = &delete.kind else {
                    return Err(Refusal::fast("not support multiple tables delete statements"));
                };
                self.push_table(&table.name);
                self.check_dml_with(delete.with.is_some())?;
                self.check_tables(0)?;
                self.check_filter_order_limit(
                    delete.where_clause.as_ref(),
                    &delete.order_by,
                    delete.limit.as_ref(),
                )?;
                Ok(Vec::new())
            }
            _ => Err(unsupported()),
        }
    }

    /// Go `ParameterizeAST` over a statement [`Self::check`] admitted.
    fn replace(&mut self, stmt: &mut Stmt, admitted: &[bool]) -> Result<(), Refusal> {
        match stmt {
            Stmt::Query(query) => {
                if let QueryStmt::Select(select) = &mut **query {
                    self.replace_select(select)?;
                }
            }
            Stmt::Dml(dml) => match &mut **dml {
                tidb_ast::DmlStmt::Update(update) => {
                    if let tidb_ast::UpdateKind::Multi { from, .. } = &mut update.kind {
                        self.replace_join_conditions(from)?;
                    }
                    for (assignment, &admitted) in update.assignments.iter_mut().zip(admitted) {
                        let first = self.params.len();
                        self.replace_expr(&mut assignment.value)?;
                        // Go `GeneratePlanCacheStmtWithAST`: every marker of
                        // an admitted assignment sits inside its COALESCE.
                        if admitted {
                            self.exact_decimal_param_offsets.extend(first..self.params.len());
                        }
                    }
                    if let Some(where_clause) = update.where_clause.as_mut() {
                        self.replace_expr(where_clause)?;
                    }
                }
                tidb_ast::DmlStmt::Insert(insert) => {
                    if let Some(QueryStmt::Select(select)) = insert.source.as_deref_mut() {
                        self.replace_select(select)?;
                    }
                    for value in insert.rows.iter_mut().flatten() {
                        self.replace_expr(value)?;
                    }
                    for assignment in &mut insert.on_duplicate {
                        self.replace_expr(&mut assignment.value)?;
                    }
                }
                tidb_ast::DmlStmt::Delete(delete) => {
                    if let Some(where_clause) = delete.where_clause.as_mut() {
                        self.replace_expr(where_clause)?;
                    }
                }
                _ => {}
            },
            _ => {}
        }
        Ok(())
    }

    /// Go's visitor enters `UpdateStmt.With` and `DeleteStmt.With` first, a
    /// node its checker does not list.
    fn check_dml_with(&self, has_with: bool) -> Result<(), Refusal> {
        if has_with {
            return Err(Refusal::walk("query has some unsupported Node"));
        }
        Ok(())
    }

    /// The clauses an UPDATE, a DELETE and a SELECT end with.
    fn check_filter_order_limit(
        &mut self,
        where_clause: Option<&Expr>,
        order_by: &[OrderItem],
        limit: Option<&tidb_ast::Limit>,
    ) -> Result<(), Refusal> {
        if let Some(where_clause) = where_clause {
            self.check_expr(where_clause)?;
        }
        self.order_by(order_by)?;
        if let Some(limit) = limit {
            if !self.context.enable_param_limit {
                return Err(Refusal::walk("query has 'limit ?' is un-cacheable"));
            }
            self.check_expr(&limit.count)?;
            if let Some(offset) = limit.offset.as_ref() {
                self.check_expr(offset)?;
            }
        }
        Ok(())
    }

    /// Go `extractTableNames`'s `*ast.TableName`: the name with the current
    /// database filled in.
    fn push_table(&mut self, name: &[tidb_ast::Name]) {
        let table = name.last().map_or("", tidb_ast::Name::as_str);
        let schema = match name {
            [.., schema, _] => schema.as_str(),
            _ => self.context.current_database,
        };
        self.tables.push((go_simple_lowercase(schema), go_simple_lowercase(table)));
    }

    fn check_table_count(&self) -> Result<(), Refusal> {
        if self.tables.len() > 2 {
            return Err(Refusal::fast("queries that have more than 2 tables are not supported"));
        }
        Ok(())
    }
}

/// The admitting walk: Go's `nonPreparedPlanCacheableChecker`, whose `Enter`
/// admits a fixed node list and refuses everything else.
struct Walk<'a> {
    context: CacheableContext<'a>,
    /// Go `checker.tableNodes`: the at-most-two tables the query reads, whose
    /// schemas the filter-column rule consults.
    tables: Vec<(String, String)>,
    params: Vec<Datum>,
    string_collation: Collation,
    const_count: usize,
    /// Go `checker.filterCnt`: non-zero while inside a filter, which is what
    /// makes the column-type rule apply to `col = 1` but not to a select
    /// field.
    filter_depth: usize,
    /// Go `checker.coalesceAssignments`: set while checking an UPDATE
    /// assignment whose whole COALESCE tree `supported_coalesce_assignment`
    /// admitted, so its COALESCE nodes are not un-cacheable functions.
    admit_coalesce: bool,
    /// Go `paramMarkerExtractor.coalesceMarkers`, as marker orders.
    exact_decimal_param_offsets: Vec<usize>,
}

impl Walk<'_> {
    /// Go `isSelectStmtNonPrepCacheableFastCheck`: the clause-level refusals
    /// taken before any node is visited.
    fn is_select_stmt_non_prep_cacheable_fast_check(&mut self, select: &SelectStmt) -> Result<(), Refusal> {
        if select.kind != tidb_ast::SelectStatementKind::Select {
            return Err(Refusal::fast("not a select statement"));
        }
        if select.having.is_some() {
            return Err(Refusal::fast(
                "queries with HAVING clauses are not supported",
            ));
        }
        if !select.windows.is_empty() {
            return Err(Refusal::fast(
                "queries using window-functions are not supported",
            ));
        }
        if select.limit.is_some() && !self.context.enable_param_limit {
            return Err(Refusal::fast(
                "queries with limit clauses are not supported",
            ));
        }
        let Some(from) = &select.from else {
            return Err(Refusal::fast(
                "queries that have sub-queries are not supported",
            ));
        };
        self.extract_table_names(from)
    }

    /// Go `extractTableNames`: collects the plain table names of the join
    /// tree, refusing a derived table and a tree wider than two tables.
    fn extract_table_names(&mut self, join: &tidb_ast::Join) -> Result<(), Refusal> {
        self.extract_from_node(&join.left)?;
        if let Some(right) = &join.right {
            self.extract_from_node(right)?;
        }
        self.check_table_count()
    }

    fn extract_from_node(&mut self, node: &JoinNode) -> Result<(), Refusal> {
        match node {
            JoinNode::Table(table) => {
                self.push_table(&table.name);
                Ok(())
            }
            JoinNode::Join(inner) => self.extract_table_names(inner),
            // Go's `extractTableNames` default arm: a derived table is a
            // sub-query as far as this checker is concerned.
            JoinNode::Derived { .. } => Err(Refusal::fast(
                "queries that have sub-queries are not supported",
            )),
        }
    }

    /// Go's checker over the `SELECT` shape [`Self::is_select_stmt_non_prep_cacheable_fast_check`] let through,
    /// in `SelectStmt.Accept`'s order.
    fn check_select(&mut self, select: &SelectStmt) -> Result<(), Refusal> {
        self.check_dml_with(select.with.is_some())?;
        for field in select.fields.fields() {
            if let SelectField::Expr { expr, .. } = field {
                self.check_expr(expr)?;
            }
        }
        self.check_tables(0)?;
        if let Some(from) = select.from.as_ref() {
            self.check_join_conditions(from)?;
        }
        if let Some(where_clause) = select.where_clause.as_ref() {
            self.check_expr(where_clause)?;
        }
        self.group_by(&select.group_by)?;
        self.check_filter_order_limit(None, &select.order_by, select.limit.as_ref())
    }

    /// Go `paramReplacer` over a `SELECT`: it skips the select fields, GROUP
    /// BY, ORDER BY and LIMIT, whose literals stay.
    fn replace_select(&mut self, select: &mut SelectStmt) -> Result<(), Refusal> {
        if let Some(from) = select.from.as_mut() {
            self.replace_join_conditions(from)?;
        }
        if let Some(where_clause) = select.where_clause.as_mut() {
            self.replace_expr(where_clause)?;
        }
        Ok(())
    }

    fn check_join_conditions(&mut self, join: &tidb_ast::Join) -> Result<(), Refusal> {
        if let Some(on) = join.on.as_ref() {
            self.check_expr(on)?;
        }
        if let JoinNode::Join(inner) = &join.left {
            self.check_join_conditions(inner)?;
        }
        if let Some(JoinNode::Join(inner)) = join.right.as_ref() {
            self.check_join_conditions(inner)?;
        }
        Ok(())
    }

    fn replace_join_conditions(&mut self, join: &mut tidb_ast::Join) -> Result<(), Refusal> {
        if let Some(on) = join.on.as_mut() {
            self.replace_expr(on)?;
        }
        if let JoinNode::Join(inner) = &mut join.left {
            self.replace_join_conditions(inner)?;
        }
        if let Some(JoinNode::Join(inner)) = join.right.as_mut() {
            self.replace_join_conditions(inner)?;
        }
        Ok(())
    }

    /// Go's `GroupByClause` arm: only bare columns are admitted.
    fn group_by(&mut self, items: &[GroupByItem]) -> Result<(), Refusal> {
        for item in items {
            if !matches!(item.expr, Expr::Column(_)) {
                return Err(Refusal::walk("only support group by {columns}'"));
            }
        }
        Ok(())
    }

    /// Go's `OrderByClause` arm: only bare columns are admitted.
    fn order_by(&mut self, items: &[OrderItem]) -> Result<(), Refusal> {
        for item in items {
            if !matches!(item.expr, Expr::Column(_)) {
                return Err(Refusal::walk("only support order by {columns}'"));
            }
        }
        Ok(())
    }

    /// Go raises `filterCnt` only for the four AST node types returned by
    /// `isFilterNode`, not for the WHERE/ON clause as a whole.
    fn check_inside_filter(
        &mut self,
        check: impl FnOnce(&mut Self) -> Result<(), Refusal>,
    ) -> Result<(), Refusal> {
        self.filter_depth += 1;
        let result = check(self);
        self.filter_depth -= 1;
        result
    }

    /// Go `nonPreparedPlanCacheableChecker.Enter`: admitted nodes recurse and
    /// every AST shape absent from its switch is refused.
    fn check_expr(&mut self, expr: &Expr) -> Result<(), Refusal> {
        match expr {
            Expr::Column(name) => self.column(name),
            Expr::Int(_)
            | Expr::Decimal(_)
            | Expr::Float(_)
            | Expr::String(_)
            | Expr::RawString(_)
            | Expr::Bool(_) => self.count_literal(),
            // Go refuses a NULL constant explicitly: `not-null-col = NULL`
            // folds to a table-dual plan that `not-null-col = ?` cannot
            // reproduce, so sharing the entry would change the plan shape.
            Expr::Null => Err(Refusal::walk("query has null constants")),
            // Go refuses BIT and HEX literals "for safety" -- their binary
            // kind survives parameterization badly.
            Expr::Hex(_) | Expr::Bit(_) => Err(Refusal::walk(
                "query has BIT / HEX literals are not supported",
            )),
            // Go refuses an underscore-charset value for the same reason.
            Expr::CharsetString { .. } | Expr::CharsetBinary { .. } => {
                Err(Refusal::walk("query has values with under-score charset"))
            }
            Expr::Paren(inner) => self.check_expr(inner),
            Expr::Binary(_, left, right) => self.check_inside_filter(|walk| {
                walk.check_expr(left)?;
                walk.check_expr(right)
            }),
            Expr::Is {
                expr,
                target: IsTarget::Null,
                ..
            } => self.check_inside_filter(|walk| walk.check_expr(expr)),
            Expr::Between {
                expr, low, high, ..
            } => self.check_inside_filter(|walk| {
                walk.check_expr(expr)?;
                walk.check_expr(low)?;
                walk.check_expr(high)
            }),
            Expr::In { expr, list, .. } => self.check_inside_filter(|walk| {
                walk.check_expr(expr)?;
                for item in list {
                    walk.check_expr(item)?;
                }
                Ok(())
            }),
            Expr::Row(items) => {
                for item in items {
                    self.check_expr(item)?;
                }
                Ok(())
            }
            Expr::Func { name, args, .. } | Expr::GenericFuncCall { name, args, .. } => {
                // Go parses `VALUES(col)` as a node of its own, which the
                // checker does not list.
                if name.eq_ignore_ascii_case("values") {
                    return Err(Refusal::walk("query has some unsupported Node"));
                }
                let admitted = self.admit_coalesce && name.eq_ignore_ascii_case("coalesce");
                if !admitted && UNCACHEABLE_FUNCTIONS.contains(&name.to_ascii_lowercase().as_str()) {
                    return Err(Refusal::walk("query has un-cacheable functions"));
                }
                for arg in args {
                    self.check_expr(arg)?;
                }
                Ok(())
            }
            Expr::Aggregate { args, .. } => {
                for arg in args {
                    self.check_expr(arg)?;
                }
                Ok(())
            }
            Expr::GroupConcat { args, order_by, .. } => {
                for arg in args {
                    self.check_expr(arg)?;
                }
                for item in order_by {
                    self.check_expr(&item.expr)?;
                }
                Ok(())
            }
            // Rust gives these Go FuncCallExpr spellings dedicated variants
            // solely to preserve their custom SQL restore syntax. Their
            // cache admission remains FuncCallExpr admission. A TRIM
            // direction is the exception: Go exposes its TrimDirectionExpr
            // child, which is not in the admitted-node switch.
            Expr::Position { substr, str, .. } => {
                self.check_expr(substr)?;
                self.check_expr(str)
            }
            Expr::Trim {
                expr,
                remstr,
                direction: None,
                ..
            } => {
                self.check_expr(expr)?;
                if let Some(remstr) = remstr {
                    self.check_expr(remstr)?;
                }
                Ok(())
            }
            Expr::MemberOf { expr, array } => {
                self.check_expr(expr)?;
                self.check_expr(array)
            }
            // `DATE 'x'` and its kin are calls of `dateliteral` in Go.
            Expr::Cast(cast) if time_literal_function(cast.style).is_some() => {
                Err(Refusal::walk("query has un-cacheable functions"))
            }
            // Everything else -- unary operations, CASE, casts, windows,
            // LIKE, REGEXP, variables, sub-queries, and specialized nodes absent
            // from Go's admitted-node switch -- lands on Go's final
            // "unexpected cases" arm. This catch-all is the whole reason the
            // port is safe: a node this walk has never been taught cannot
            // silently join a shared key.
            _ => Err(Refusal::walk("query has some unsupported Node")),
        }
    }

    /// Go `paramReplacer`: replaces values everywhere except SelectField,
    /// GroupByClause, OrderByClause and Limit. The checker above has already
    /// proved this tree consists only of admitted nodes.
    fn replace_expr(&mut self, expr: &mut Expr) -> Result<(), Refusal> {
        match expr {
            Expr::Int(_)
            | Expr::Decimal(_)
            | Expr::Float(_)
            | Expr::String(_)
            | Expr::RawString(_)
            | Expr::Bool(_) => self.parameterize(expr),
            Expr::Column(_) => Ok(()),
            Expr::Paren(inner) => self.replace_expr(inner),
            Expr::Binary(_, left, right) => {
                self.replace_expr(left)?;
                self.replace_expr(right)
            }
            Expr::Is {
                expr,
                target: IsTarget::Null,
                ..
            } => self.replace_expr(expr),
            Expr::Between {
                expr, low, high, ..
            } => {
                self.replace_expr(expr)?;
                self.replace_expr(low)?;
                self.replace_expr(high)
            }
            Expr::In { expr, list, .. } => {
                self.replace_expr(expr)?;
                for item in list {
                    self.replace_expr(item)?;
                }
                Ok(())
            }
            Expr::Row(items) => {
                for item in items {
                    self.replace_expr(item)?;
                }
                Ok(())
            }
            Expr::Func { name, args, .. } | Expr::GenericFuncCall { name, args, .. } => {
                let format_function = matches!(
                    name.to_ascii_uppercase().as_str(),
                    "DATE_FORMAT" | "STR_TO_DATE" | "TIME_FORMAT" | "FROM_UNIXTIME"
                );
                for (index, arg) in args.iter_mut().enumerate() {
                    if !format_function || index == 0 {
                        self.replace_expr(arg)?;
                    }
                }
                Ok(())
            }
            Expr::Aggregate { args, .. } => {
                for arg in args {
                    self.replace_expr(arg)?;
                }
                Ok(())
            }
            Expr::GroupConcat { args, order_by, .. } => {
                for arg in args {
                    self.replace_expr(arg)?;
                }
                for item in order_by {
                    self.replace_expr(&mut item.expr)?;
                }
                Ok(())
            }
            Expr::Position { substr, str, .. } => {
                self.replace_expr(substr)?;
                self.replace_expr(str)
            }
            Expr::Trim {
                expr,
                remstr,
                direction: None,
                ..
            } => {
                self.replace_expr(expr)?;
                if let Some(remstr) = remstr {
                    self.replace_expr(remstr)?;
                }
                Ok(())
            }
            Expr::MemberOf { expr, array } => {
                self.replace_expr(expr)?;
                self.replace_expr(array)
            }
            _ => Err(Refusal::walk("query has some unsupported Node")),
        }
    }

    fn count_literal(&mut self) -> Result<(), Refusal> {
        self.const_count += 1;
        if self.const_count > self.context.max_num_param {
            Err(Refusal::walk("query has too many constants"))
        } else {
            Ok(())
        }
    }

    /// Go's `ColumnName` arm: inside a filter the column must resolve, and its
    /// type must not be one whose comparison Go declines to parameterize.
    /// Go `supportedCoalesceAssignment`: whether every node of an UPDATE
    /// assignment is a two-argument COALESCE whose first argument is an
    /// integer or decimal literal (or a nested COALESCE) and whose second is
    /// a column of the target's exact type (or a nested COALESCE), the
    /// target being an integer or DECIMAL column. A valid subtree of an
    /// unsupported assignment is never admitted.
    fn supported_coalesce_assignment(&self, assignment: &tidb_ast::Assignment) -> bool {
        fn coalesce_args(expr: &Expr) -> Option<&[Expr]> {
            match expr {
                Expr::Func { name, args, .. } | Expr::GenericFuncCall { name, args, .. }
                    if name.eq_ignore_ascii_case("coalesce") =>
                {
                    Some(args)
                }
                _ => None,
            }
        }
        fn check(expr: &Expr, target: &tidb_datatype::FieldType, columns: &[(String, tidb_datatype::FieldType)]) -> bool {
            let Some([first, second]) = coalesce_args(expr) else {
                return false;
            };
            let first_ok = match first {
                Expr::Int(_) | Expr::Decimal(_) => true,
                other => check(other, target, columns),
            };
            if !first_ok {
                return false;
            }
            match second {
                Expr::Column(name) => {
                    let fallback = name
                        .last()
                        .and_then(|name| columns.iter().find(|(held, _)| held.go_lower_eq(name)))
                        .map(|(_, field_type)| field_type);
                    // Equal covers precision, signedness, charset and
                    // collation. Keep scale and value-related flags identical
                    // at every fallback leaf.
                    let flags = (tidb_mysql::NotNullFlag | tidb_mysql::UnsignedFlag | tidb_mysql::ZerofillFlag) as u32;
                    fallback.is_some_and(|fallback| {
                        target.equal(fallback)
                            && target.decimal() == fallback.decimal()
                            && target.flags() & flags == fallback.flags() & flags
                    })
                }
                other => check(other, target, columns),
            }
        }
        if coalesce_args(&assignment.value).is_none() {
            return false;
        }
        let [(schema, table)] = self.tables.as_slice() else {
            return false;
        };
        let Some(entry) = self.context.catalog.table_in(schema, table) else {
            return false;
        };
        let columns = entry.column_types();
        let Some((_, target)) = assignment
            .col
            .last()
            .and_then(|name| columns.iter().find(|(held, _)| held.go_lower_eq(name)))
        else {
            return false;
        };
        use tidb_datatype::FieldTypeCode;
        if !matches!(
            target.code(),
            FieldTypeCode::Tiny
                | FieldTypeCode::Short
                | FieldTypeCode::Int24
                | FieldTypeCode::Long
                | FieldTypeCode::LongLong
                | FieldTypeCode::NewDecimal
        ) {
            return false;
        }
        check(&assignment.value, target, &columns)
    }

    fn column(&mut self, name: &[tidb_ast::Name]) -> Result<(), Refusal> {
        if self.filter_depth == 0 {
            return Ok(());
        }
        let Some(column) = name.last() else {
            return Err(Refusal::walk("some column is not found in table schema"));
        };
        let mut found = false;
        for (schema, table) in &self.tables {
            let Some(entry) = self.context.catalog.table_in(schema, table) else {
                continue;
            };
            for (held, field_type) in entry.column_types() {
                if !held.go_lower_eq(column) {
                    continue;
                }
                found = true;
                if is_unparameterizable_type(&field_type) {
                    return Err(Refusal::walk(
                        "query has some filters with JSON, Enum, Set or Bit columns",
                    ));
                }
            }
        }
        if found {
            Ok(())
        } else {
            Err(Refusal::walk("some column is not found in table schema"))
        }
    }

    /// Go's `TableName` arm over the statement's tables from the `first`th on.
    fn check_tables(&self, first: usize) -> Result<(), Refusal> {
        for (schema, table) in &self.tables[first..] {
            if is_system_schema(schema) {
                return Err(Refusal::walk("access tables in system schema"));
            }
            check_table_cacheable(&self.context, schema, table, true).map_err(Refusal::walk)?;
        }
        Ok(())
    }

    /// Replaces one literal by a `?` marker and counts it against Go's
    /// `maxNumberParam`. Literal types deliberately do not enter the
    /// parameterized-SQL descriptor; the shared physical cache matches them
    /// through its parameter-type key, as Go's `SessionPlanCache.Get` does.
    fn parameterize(&mut self, expr: &mut Expr) -> Result<(), Refusal> {
        let value = match expr {
            Expr::Int(text) => text
                .parse::<i64>()
                .map(Datum::Int)
                .or_else(|_| text.parse::<u64>().map(Datum::UInt))
                .map_err(|_| Refusal::walk("query has some unsupported Node"))?,
            Expr::Decimal(text) => Datum::Decimal(Decimal::from_literal(text)),
            Expr::Float(value) => Datum::Real(*value),
            Expr::String(value) => {
                Datum::String(StringDatum::new(value.as_bytes(), self.string_collation))
            }
            Expr::RawString(value) => {
                Datum::String(StringDatum::new(value.as_bytes(), self.string_collation))
            }
            Expr::Bool(value) => Datum::Int(i64::from(*value)),
            _ => return Ok(()),
        };
        self.params.push(value);
        *expr = Expr::ParamMarker {
            offset: 0,
            order: self.params.len() - 1,
            state: tidb_ast::ParamSlot::default(),
            projection_offset: 0,
        };
        Ok(())
    }
}

/// Go's `mysql.TypeJSON / TypeEnum / TypeSet / TypeBit` filter-column refusal.
fn is_unparameterizable_type(field_type: &tidb_datatype::FieldType) -> bool {
    use tidb_datatype::FieldTypeCode;
    matches!(
        field_type.code(),
        FieldTypeCode::Json | FieldTypeCode::Enum | FieldTypeCode::Set | FieldTypeCode::Bit
    )
}

/// The session state both checkers read.
pub fn cacheable_context<'a, S: crate::plan_cache_utils::PlanCacheSessionContext + ?Sized>(
    session: &'a S,
    catalog: &'a tidb_infoschema::SessionExtendedInfoSchema,
) -> CacheableContext<'a> {
    let vars = session.get_session_vars();
    let fix_control = vars.optimizer_fix_control();
    CacheableContext {
        catalog,
        current_database: vars.current_db.as_str(),
        enable_param_limit: vars.system_bool(
            tidb_vardef::tidb_vars::TIDB_ENABLE_PLAN_CACHE_FOR_PARAM_LIMIT,
            tidb_vardef::defaults::DEF_TIDB_ENABLE_PLAN_CACHE_FOR_PARAM_LIMIT,
        ),
        enable_subquery: vars.system_bool(
            tidb_vardef::tidb_vars::TIDB_ENABLE_PLAN_CACHE_FOR_SUBQUERY,
            tidb_vardef::defaults::DEF_TIDB_ENABLE_PLAN_CACHE_FOR_SUBQUERY,
        ),
        dynamic_partition_prune: vars.is_dynamic_partition_prune_enabled(),
        disable_partition_cache: fix_control.get_bool_with_default(tidb_fixcontrol::FIX_33031, false),
        enable_generated_columns: fix_control.get_bool_with_default(tidb_fixcontrol::FIX_45798, true),
        // Go `getMaxParamLimit`: zero is no limit.
        max_num_param: match fix_control
            .get_int_with_default(tidb_fixcontrol::FIX_44823, MAX_NUM_PARAM as i64)
        {
            0 => usize::MAX,
            value => usize::try_from(value).unwrap_or(MAX_NUM_PARAM),
        },
    }
}

/// Go `IsASTCacheable` with the session's variables and current infoschema:
/// the single PREPARE-time admission authority for SQL and binary-protocol
/// prepared statements.
///
/// # Errors
///
/// Why the statement is not cacheable.
pub fn prepared_statement_cacheable<S: crate::plan_cache_utils::PlanCacheSessionContext + ?Sized>(
    session: &S,
    stmt: &mut tidb_ast::Stmt,
    catalog: &tidb_infoschema::SessionExtendedInfoSchema,
) -> Result<(), String> {
    let verdict = stmt_cacheable(stmt, cacheable_context(session, catalog));
    if verdict.is_err()
        && session
            .get_session_vars()
            .optimizer_fix_control()
            .get_bool_with_default(tidb_fixcontrol::FIX_49736, false)
    {
        Ok(())
    } else {
        verdict
    }
}
