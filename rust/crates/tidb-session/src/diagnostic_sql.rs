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

//! Go `pkg/session/diagnostic_sql.go`: the SQL a diagnostic instance runs for
//! its users.

use std::collections::HashSet;

use tidb_ast::{
    AdminStmt, Cte, ExplainStmt, Expr, Hint, QueryStmt, RecommendIndexStmt, SelectStatementKind,
    SelectStmt, SessionStmt, SetOprStmt, ShowStmtType, Stmt, TableRef, Visitable, VisitorRef,
};
use tidb_hack::go_to_lower_cow;

/// Go `isDiagnosticSQLAllowed`: whether `stmt` is safe for the user-facing
/// diagnostic SQL endpoint. Internal restricted SQL is handled by the caller.
///
/// An allowlist: a non-ANALYZE EXPLAIN over a SELECT (or a SELECT set
/// operation), USE, the listed metadata SHOW statements, SELECTs over system
/// tables, and RECOMMEND INDEX RETURN RESULT FOR over SELECT statements, which
/// plans them and persists nothing. A generic read-only check is not enough: a
/// SELECT can acquire locks, write a file, assign a variable, or call
/// functions that change session, sequence or advisory-lock state.
///
/// `is_view` tells whether the schema's table of that name is a view.
pub(crate) fn is_diagnostic_sql_allowed(
    stmt: &Stmt,
    current_db: &str,
    is_view: &dyn Fn(&str, &str) -> bool,
) -> bool {
    match stmt {
        Stmt::Query(query) => {
            let mut checker = DiagnosticSqlChecker {
                system_tables: Some(SystemTables { current_db, is_view }),
                ..DiagnosticSqlChecker::default()
            };
            query.accept_ref(&mut checker);
            !checker.denied && checker.has_table
        }
        Stmt::Session(session) => matches!(&**session, SessionStmt::Use(_)),
        Stmt::Admin(admin) => match &**admin {
            AdminStmt::Show(show) => is_read_only_show_type(show.tp) && walk_allowed(&**show, false),
            AdminStmt::Explain(explain) => diagnostic_explain_allowed(explain),
            AdminStmt::RecommendIndex(recommend) => diagnostic_recommend_index_allowed(recommend),
            _ => false,
        },
        _ => false,
    }
}

fn walk_allowed(node: &impl Visitable, allow_subqueries: bool) -> bool {
    let mut checker = DiagnosticSqlChecker { allow_subqueries, ..DiagnosticSqlChecker::default() };
    node.accept_ref(&mut checker);
    !checker.denied
}

fn diagnostic_explain_allowed(explain: &ExplainStmt) -> bool {
    !explain.analyze
        && matches!(explain.statement(), Some(child) if is_select_query(child))
        && walk_allowed(explain, false)
}

/// Whether `stmt` is a SELECT or a set operation; the walk checks the query
/// blocks of either.
fn is_select_query(stmt: &Stmt) -> bool {
    let Stmt::Query(query) = stmt else { return false };
    match &**query {
        QueryStmt::Select(select) => select.kind == SelectStatementKind::Select,
        QueryStmt::SetOpr(_) => true,
    }
}

/// Go `diagnosticRecommendIndexAllowed` accepts only RETURN RESULT. The
/// advisor plans each statement with fix-control 43817, which refuses to
/// evaluate non-correlated subqueries, and does not persist the result.
/// Statements that fail to parse are rejected here: the executor splits the
/// string on semicolons and would still plan any earlier statement.
fn diagnostic_recommend_index_allowed(stmt: &RecommendIndexStmt) -> bool {
    let RecommendIndexStmt::ReturnResult { sql, .. } = stmt else { return false };
    if sql.is_empty() {
        return true;
    }
    tidb_parser::parse_multi(sql).is_ok_and(|statements| {
        !statements.is_empty()
            && statements.iter().all(|inner| is_select_query(inner) && walk_allowed(inner, true))
    })
}

/// What a query restricted to system tables resolves its names with.
struct SystemTables<'a> {
    current_db: &'a str,
    is_view: &'a dyn Fn(&str, &str) -> bool,
}

/// Go `diagnosticSQLChecker`.
#[derive(Default)]
struct DiagnosticSqlChecker<'a> {
    denied: bool,
    /// Go `onlyAllowSystemTables`, with the names it resolves by.
    system_tables: Option<SystemTables<'a>>,
    allow_subqueries: bool,
    has_table: bool,
    /// The CTE names in scope, a set per open query block.
    cte_scopes: Vec<HashSet<String>>,
}

impl DiagnosticSqlChecker<'_> {
    fn check_table(&mut self, table: &TableRef) {
        let Some(tables) = &self.system_tables else { return };
        let (schema, name) = match &*table.name {
            [name] => {
                let name = go_to_lower_cow(name);
                if self.cte_scopes.iter().any(|scope| scope.contains(&*name)) {
                    return;
                }
                (tables.current_db, name)
            }
            [.., schema, name] => (schema.as_str(), go_to_lower_cow(name)),
            [] => return,
        };
        let schema = go_to_lower_cow(schema);
        if !tidb_metadef::is_mem_db(&schema) && !tidb_metadef::is_system_db(&schema) {
            self.denied = true;
            return;
        }
        self.has_table = true;
        // A view in mysql can read ordinary tables: its schema name must not
        // bypass the restriction on the underlying data.
        self.denied |= (tables.is_view)(&schema, &name);
    }

    /// Match CTE visibility: a recursive definition sees itself, any other
    /// becomes visible after its query.
    fn add_cte(&mut self, cte: &Cte) {
        if let Some(scope) = self.cte_scopes.last_mut() {
            scope.insert(go_to_lower_cow(&cte.name).into_owned());
        }
    }
}

/// Whether `node` opens a scope of CTE names.
fn opens_cte_scope(node: &dyn std::any::Any) -> bool {
    node.is::<SelectStmt>() || node.is::<SetOprStmt>()
}

impl VisitorRef for DiagnosticSqlChecker<'_> {
    fn enter(&mut self, node: &dyn std::any::Any) -> bool {
        if opens_cte_scope(node) {
            self.cte_scopes.push(HashSet::new());
        }
        if let Some(table) = node.downcast_ref::<TableRef>() {
            self.check_table(table);
        } else if let Some(with) = node.downcast_ref::<tidb_ast::WithClause>() {
            for cte in &with.ctes {
                if with.recursive {
                    self.add_cte(cte);
                }
                if !cte.query.accept_ref(self) {
                    break;
                }
                self.add_cte(cte);
            }
            return true;
        } else if let Some(select) = node.downcast_ref::<SelectStmt>() {
            // Any lock clause can make TiKV resolve or write locks even though
            // the statement is syntactically a SELECT.
            self.denied |= select.kind != SelectStatementKind::Select
                || select.lock.is_some()
                || select.into_outfile.is_some();
        } else if let Some(hint) = node.downcast_ref::<Hint>() {
            self.denied |= hint.name.eq_ignore_ascii_case("set_var");
        } else if let Some(expr) = node.downcast_ref::<Expr>() {
            self.denied |= match expr {
                // The optimizer may evaluate a subquery while it compiles the
                // EXPLAIN. RECOMMEND INDEX refuses that evaluation; its
                // subqueries are still walked for locks and side effects.
                Expr::Subquery(_)
                | Expr::Exists { .. }
                | Expr::InSubquery { .. }
                | Expr::CompareSubquery { .. } => self.system_tables.is_none() && !self.allow_subqueries,
                Expr::Assign { .. } => true,
                Expr::Func { name, .. } | Expr::GenericFuncCall { name, .. } => {
                    is_side_effect_function(&go_to_lower_cow(name))
                }
                _ => false,
            };
        }
        self.denied
    }

    fn leave(&mut self, node: &dyn std::any::Any) -> bool {
        if opens_cte_scope(node) {
            self.cte_scopes.pop();
        }
        !self.denied
    }
}

/// Go `diagnosticSQLSideEffectFunctions`.
fn is_side_effect_function(name: &str) -> bool {
    matches!(
        name,
        "get_lock"
            | "release_lock"
            | "release_all_locks"
            | "last_insert_id"
            | "nextval"
            | "lastval"
            | "setval"
            | "sleep"
            | "setvar"
    )
}

/// Go `diagnosticSQLReadOnlyShowTypes`: the SHOW forms that only inspect
/// metadata, session state, or already available status information. An
/// unreviewed form must not become available because the parser learned it.
fn is_read_only_show_type(tp: ShowStmtType) -> bool {
    use ShowStmtType as T;
    matches!(
        tp,
        T::Engines
            | T::Databases
            | T::Tables
            | T::TableStatus
            | T::Columns
            | T::Warnings
            | T::Charset
            | T::Variables
            | T::Status
            | T::Collation
            | T::CreateTable
            | T::CreateView
            | T::CreateUser
            | T::CreateSequence
            | T::CreatePlacementPolicy
            | T::CreateDatabase
            | T::CreateResourceGroup
            | T::CreateProcedure
            | T::Grants
            | T::MaskingPolicies
            | T::Triggers
            | T::ProcedureStatus
            | T::FunctionStatus
            | T::Index
            | T::ProcessList
            | T::OpenTables
            | T::Events
            | T::Plugins
            | T::Privileges
            | T::Errors
            | T::Builtins
            | T::MasterStatus
            | T::BinlogStatus
            | T::ReplicaStatus
    )
}

impl crate::Session {
    /// Go `executeStmtImpl`'s first check: a diagnostic instance refuses user
    /// SQL before a transaction is prepared or statement state is reset.
    /// Internal restricted SQL, which diagnostic startup and the metadata
    /// readers run, continues.
    pub(crate) fn check_diagnostic_sql(&self, stmt: &Stmt) -> Result<(), crate::DriverError> {
        let is_view = |schema: &str, table: &str| {
            tidb_executor::analyze::exec::AnalyzeExec::table_info_by_name(self, schema, table)
                .is_some_and(|table| table.read().is_view())
        };
        self.diagnostic_mode_allows(|| is_diagnostic_sql_allowed(stmt, &self.vars.current_db, &is_view))
    }

    /// Go `PrepareStmt`'s check: prepared statements are outside the
    /// allowlist, and refused before they allocate transaction state.
    pub(crate) fn check_diagnostic_prepare(&self) -> Result<(), crate::DriverError> {
        self.diagnostic_mode_allows(|| false)
    }

    fn diagnostic_mode_allows(&self, allowed: impl FnOnce() -> bool) -> Result<(), crate::DriverError> {
        if tidb_config_diagnosticmode::enabled() && !self.vars.restricted_sql && !allowed() {
            return Err(crate::DriverError::from(
                tidb_plannererrors::ERR_SQLIN_READ_ONLY_MODE.gen_with_stack_by_args(&[]),
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go `TestDiagnosticSQLAllowlist`.
    #[test]
    fn test_diagnostic_sql_allowlist() {
        #[rustfmt::skip]
        let tests = [
            ("select", "explain select 1", true),
            ("system information schema", "select * from information_schema.tables", true),
            ("system scalar subquery", "select (select count(*) from mysql.user) from information_schema.tables", true),
            ("system recursive cte", "with recursive cte as (select user from mysql.user union all select user from cte) select * from cte", true),
            ("cte without table", "with cte as (select 1) select * from cte", false),
            ("system exists", "select * from mysql.user where exists (select * from information_schema.tables)", true),
            ("user scalar subquery", "select (select a from test.t) from mysql.user", false),
            ("system subquery assignment", "select (select @x := 1) from mysql.user", false),
            ("system cte", "with cte as (select * from mysql.user) select * from cte", true),
            ("user cte", "with cte as (select * from test.t) select * from cte", false),
            ("cte base table shadow", "with t as (select * from t) select * from t", false),
            ("cte union scope", "(with cte as (select user from mysql.user) select user from cte) union all select user from cte", false),
            ("cte nested user", "with cte as (select * from mysql.user) select * from (with cte as (select * from test.t) select * from cte) t", false),
            ("system mysql", "select * from mysql.user", true),
            ("system performance schema", "select * from performance_schema.setup_actors", true),
            ("system metrics schema", "select * from metrics_schema.tidb_query_duration", true),
            ("plain select", "select 1", false),
            ("user table", "select * from test.t", false),
            ("mixed join", "select * from information_schema.tables join test.t", false),
            ("system lock", "select * from mysql.user for update", false),
            ("system assignment", "select @x := 1 from mysql.user", false),
            ("system outfile", "select * from mysql.user into outfile '/tmp/diagnostic.out'", false),
            ("system set var", "select /*+ set_var(max_execution_time=1) */ * from mysql.user", false),
            ("system function", "select get_lock('x', 0) from mysql.user", false),
            ("mixed union", "select * from mysql.user union all select * from test.t", false),
            ("system union", "select user from mysql.user union all select user from mysql.user", true),
            ("system nested user", "select * from (select * from test.t) t join mysql.user", false),
            ("union", "explain select 1 union all select 2", true),
            ("cte", "explain with cte as (select 1 as a) select a from cte", true),
            ("stored generated column", "explain select stored_col from t where stored_col > 0", true),
            ("virtual generated column", "explain select virtual_col from t where virtual_col > 0", true),
            ("inner join", "explain select * from t1 join t2 on t1.a = t2.a", true),
            ("left outer join", "explain select * from t1 left join t2 on t1.a = t2.a", true),
            ("right outer join", "explain select * from t1 right join t2 on t1.a = t2.a", true),
            ("union all", "explain select a from t1 union all select a from t2", true),
            ("union distinct", "explain select a from t1 union select a from t2", true),
            ("tiflash table scan", "explain select /*+ read_from_storage(tiflash[t]) */ * from t", true),
            ("tiflash mpp one phase aggregation", "explain select /*+ read_from_storage(tiflash[t]), mpp_1phase_agg() */ count(*) from t group by a", true),
            ("tiflash mpp two phase aggregation", "explain select /*+ read_from_storage(tiflash[t]), mpp_2phase_agg() */ count(*) from t group by a", true),
            ("tiflash mpp broadcast join", "explain select /*+ read_from_storage(tiflash[t1, t2]), broadcast_join(t1, t2) */ * from t1 join t2 on t1.a = t2.a", true),
            ("tiflash mpp shuffle join", "explain select /*+ read_from_storage(tiflash[t1, t2]), shuffle_join(t1, t2) */ * from t1 join t2 on t1.a = t2.a", true),
            ("scalar subquery", "explain select (select 1)", false),
            ("where scalar subquery", "explain select * from rider_reputation where lifetime_score < (select min(country_code) from rider_reputation)", false),
            ("exists subquery", "explain select 1 where exists (select 1)", false),
            ("use", "use test", true),
            ("show databases", "show databases", true),
            ("show tables", "show tables", true),
            ("show create table", "show create table mysql.user", true),
            ("show create database", "show create database test", true),
            ("show where assignment", "show tables where @x := 1", false),
            ("show regions", "show table t regions", false),
            ("show backups", "show backups", false),
            ("analyze", "explain analyze select 1", false),
            ("insert", "explain insert into t values (1)", false),
            ("update", "explain update t set a = 1", false),
            ("delete", "explain delete from t", false),
            ("show unsupported", "show profile", false),
            ("transaction", "begin", false),
            ("ddl", "create table t (a int)", false),
            ("prepared", "prepare s from 'select 1'", false),
            ("lock", "explain select * from t for update", false),
            ("outfile", "explain select 1 into outfile '/tmp/diagnostic.out'", false),
            ("nextval", "explain select nextval(seq)", false),
            ("setval", "explain select setval(seq, 1)", false),
            ("advisory lock", "explain select get_lock('diagnostic', 0)", false),
            ("last insert id assignment", "explain select last_insert_id(1)", false),
            ("set var hint", "explain select /*+ set_var(max_execution_time=1) */ 1", false),
            ("variable assignment", "explain select @x := 1", false),
            ("nested assignment", "explain select * from (select @x := 1 as a) t", false),
            ("union values", "explain select 1 union all values row(2)", false),
            ("recommend return", "recommend index return result for 'select * from t where a=1'", true),
            ("recommend return options", "recommend index return result for 'select * from t where a=1' with max_num_index = 1", true),
            ("recommend return union", "recommend index return result for 'select a from t1 union all select a from t2'", true),
            ("recommend return multi", "recommend index return result for 'select * from t where a=1; select * from t where b=1'", true),
            ("recommend return subquery", "recommend index return result for 'select * from t where a = (select max(a) from t)'", true),
            ("recommend return empty", "recommend index return result for ''", true),
            ("recommend return invalid", "recommend index return result for 'not sql'", false),
            ("recommend return lock", "recommend index return result for 'select * from t for update'", false),
            ("recommend return function", "recommend index return result for 'select get_lock(''x'', 0)'", false),
            ("recommend return outfile", "recommend index return result for 'select 1 into outfile ''/tmp/diagnostic.out'''", false),
            ("recommend return insert", "recommend index return result for 'insert into t values (1)'", false),
            ("recommend return mixed", "recommend index return result for 'select * from t where a=1; delete from t'", false),
            ("recommend return partial", "recommend index return result for 'select * from t for update; not sql'", false),
            ("recommend run", "recommend index run for 'select * from t where a=1'", false),
            ("recommend run no sql", "recommend index run", false),
            ("recommend set", "recommend index set max_num_index = 1", false),
            ("recommend show", "recommend index show option", false),
            ("recommend apply", "recommend index apply 1", false),
        ];
        for (name, sql, want) in tests {
            let stmt = tidb_parser::parse(sql).unwrap_or_else(|error| panic!("{name}: {error:?}"));
            assert_eq!(is_diagnostic_sql_allowed(&stmt, "test", &|_, _| false), want, "{name}: {sql}");
        }
    }
}
