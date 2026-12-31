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

//! Go `pkg/bindinfo/utils.go`: how this package runs SQL on the domain's
//! pooled sessions, the SQL text stored as a binding
//! ([`generate_binding_sql`]), and the reads of `mysql.bind_info` and its
//! last-used times' writes. Its `getBindingPlanDigest` is in
//! [`crate::binding_auto`].
//!
//! Where Go measures a restored `WITH` clause to find the query after it,
//! [`generate_binding_sql`] looks for the first `SELECT` outside parentheses
//! and quotes, which is the same place: every CTE body is parenthesised.
//!
//! `Binding.Status` and `Binding.Source` are `&'static str`: a stored row of
//! an unknown status is skipped and an unknown source becomes `manual`,
//! where Go keeps the text.

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use tidb_ast::{DmlStmt, QueryStmt, Stmt};
use tidb_datatype::Datum;
use tidb_driver_error::DriverError;
use tidb_sqlescape::SqlArg;
use tidb_syssession::GetSessionVars as _;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use tikv_client::trace::TraceContext;
use tikv_client::util::with_internal_source_type;

use crate::binding::{Binding, STATUS_DISABLED, STATUS_ENABLED, STATUS_USING};
use crate::binding_handle::{BindingSessionContext, BindingSessionPool, BUILTIN_PSEUDO_SQL_4_BIND_LOCK};
use tidb_hint::HintsSet;
use tidb_hack::go_to_lower;

/// Go `UpdateBindingUsageInfoBatchSize`: how many bindings' usage one
/// transaction writes.
static UPDATE_BINDING_USAGE_INFO_BATCH_SIZE: AtomicUsize = AtomicUsize::new(100);

/// Go `MaxWriteInterval`, in microseconds: how long a binding may go unsaved
/// before a use forces a write.
static MAX_WRITE_INTERVAL: AtomicU64 = AtomicU64::new(6 * 60 * 60 * 1_000_000);

/// Sets Go `UpdateBindingUsageInfoBatchSize`, as Go's tests do.
pub fn set_update_binding_usage_info_batch_size(size: usize) {
    UPDATE_BINDING_USAGE_INFO_BATCH_SIZE.store(size, Ordering::Relaxed);
}

/// Sets Go `MaxWriteInterval`, as Go's tests do.
pub fn set_max_write_interval(interval: Duration) {
    MAX_WRITE_INTERVAL.store(interval.as_micros() as u64, Ordering::Relaxed);
}

/// The columns `readBindingsFromStorage` selects (line 146), in order.
pub const BINDING_STORAGE_COLUMNS: &str = "original_sql, bind_sql, default_db, status, create_time,\n       update_time, charset, collation, source, sql_digest, plan_digest";

/// Go `bindingLogger`.
pub(crate) fn binding_logger() -> tidb_logutil::Logger {
    tidb_logutil::with_category(&tidb_logutil::bg_logger(), "sql-bind")
}

/// Go `kv.WithInternalSourceType(context.Background(), kv.InternalTxnBindInfo)`.
fn bind_info_ctx() -> TraceContext {
    with_internal_source_type(&TraceContext::new(), tidb_kv::INTERNAL_TXN_BIND_INFO)
}

/// Go `exec`: `GetSQLExecutor().ExecuteInternal(ctx, sql, args...)`. Its
/// record set is drained and closed, and the statement's affected-row count
/// -- what the callers read next -- answered.
///
/// # Errors
///
/// The statement's error.
pub(crate) fn exec(sctx: &dyn BindingSessionContext, sql: &str, args: &[SqlArg<'_>]) -> Result<u64, DriverError> {
    tidb_sqlexec::exec_sql(&bind_info_ctx(), &*sctx.sql_executor(), sql, args)
        .map_err(tidb_driver_error::sql_exec_driver_error)?;
    Ok(sctx.affected_rows())
}

/// Go `execRows`: `GetRestrictedSQLExecutor().ExecRestrictedSQL` with
/// `ExecOptionUseCurSession`; no caller in this package reads the fields.
///
/// # Errors
///
/// The statement's error.
pub(crate) fn exec_rows(
    sctx: &dyn BindingSessionContext,
    sql: &str,
    args: &[SqlArg<'_>],
) -> Result<Vec<Vec<Datum>>, DriverError> {
    sctx.restricted_sql_executor()
        .exec_restricted_sql(
            &bind_info_ctx(),
            &[std::sync::Arc::new(tidb_sqlexec::exec_option_use_cur_session)],
            sql,
            args,
        )
        .map(|(rows, _)| rows)
        .map_err(tidb_driver_error::sql_exec_driver_error)
}

/// Go `callWithSCtx`: `f` on one of the pool's sessions, which goes back
/// only when all succeeds. With `wrap_txn` it runs inside `BEGIN PESSIMISTIC`
/// and is committed, or rolled back when it fails; the rollback's own error
/// is dropped (Go `terror.Log`).
///
/// # Errors
///
/// No session could be got, the transaction's error, or `f`'s.
pub(crate) fn call_with_sctx<T>(
    s_pool: &BindingSessionPool,
    wrap_txn: bool,
    f: impl FnOnce(&dyn BindingSessionContext) -> Result<T, DriverError>,
) -> Result<T, DriverError> {
    struct Failed(DriverError);
    impl From<tidb_syssession::SysSessionError> for Failed {
        fn from(error: tidb_syssession::SysSessionError) -> Self {
            Self(DriverError::Mysql(tidb_terror::MysqlError::unknown(String::from(error))))
        }
    }
    let called = |sctx: &dyn BindingSessionContext| {
        if !wrap_txn {
            return f(sctx);
        }
        exec(sctx, "BEGIN PESSIMISTIC", &[])?;
        match f(sctx) {
            Ok(value) => exec(sctx, "COMMIT", &[]).map(|_| value),
            Err(error) => {
                let _ = exec(sctx, "ROLLBACK", &[]);
                Err(error)
            }
        }
    };
    s_pool.call_or_destroy(|sctx| called(sctx).map_err(Failed)).map_err(|Failed(error)| error)
}

/// `f` with Go `vars.UsePlanBaselines = false`, which its `defer` puts back.
pub(crate) fn without_plan_baselines<T>(sctx: &dyn BindingSessionContext, f: impl FnOnce() -> T) -> T {
    let set = |enabled: bool| {
        sctx.session_vars(|vars| {
            let previous = vars.use_plan_baselines();
            vars.set_use_plan_baselines(enabled);
            Ok::<_, tidb_sqlexec::SqlExecError>(previous)
        })
        .unwrap_or(enabled)
    };
    let use_plan_baselines = set(false);
    let answer = f();
    set(use_plan_baselines);
    answer
}

/// `f` with Go `vars.CurrentDB = db`, which its `defer` puts back.
pub(crate) fn with_current_db<T>(sctx: &dyn BindingSessionContext, db: &str, f: impl FnOnce() -> T) -> T {
    let set = |db: String| {
        sctx.session_vars(|vars| Ok::<_, tidb_sqlexec::SqlExecError>(std::mem::replace(&mut vars.current_db, db)))
            .unwrap_or_default()
    };
    let current_db = set(db.to_owned());
    let answer = f();
    set(current_db);
    answer
}

/// Go `GenerateBindingSQL` (lines 91-143): the statement's own hints are
/// ERASED and `plan_hint` is injected in their place, producing the text that
/// gets stored as `bind_sql`.
///
/// Returns `""` for a statement kind Go's switch does not cover (Go logs
/// "unexpected statement type when generating bind SQL" and returns `""`), and
/// for the two shapes noted in the module header.
#[must_use]
pub fn generate_binding_sql(stmt: &Stmt, plan_hint: &str, default_db: &str) -> String {
    // "We need to evolve plan based on the current sql, not the original sql
    // which may have different parameters. So here we would remove the hint
    // and inject the current best plan hint."
    let mut stmt = stmt.clone();
    crate::binding::bind_hints(&mut stmt, &HintsSet::default());
    let bind_sql = crate::binding::restore_with_default_db(&stmt, default_db);
    if bind_sql.is_empty() {
        return String::new();
    }

    // Go's `switch` is over the statement node itself; a `WITH ... <DML>` is
    // the DML node carrying its `With` field.
    match &stmt {
        Stmt::Dml(dml) => {
            match dml.as_ref() {
                DmlStmt::Delete(_) => splice_after_keyword(&bind_sql, "DELETE", plan_hint),
                DmlStmt::Update(_) => splice_after_keyword(&bind_sql, "UPDATE", plan_hint),
                // Go slices from `REPLACE`/`INSERT` to drop a possible
                // `explain` prefix, but then injects the hint at the first
                // `SELECT` -- an `INSERT ... VALUES` therefore gets no hint at
                // all, which is Go's behaviour, not an omission here.
                DmlStmt::Insert(insert) => {
                    let head = if insert.replace { "REPLACE" } else { "INSERT" };
                    let Some(start) = bind_sql.find(head) else {
                        return String::new();
                    };
                    replace_first(&bind_sql[start..], "SELECT", &hinted("SELECT", plan_hint))
                }
                _ => String::new(),
            }
        }
        Stmt::Query(query) => match query.as_ref() {
            QueryStmt::Select(select) if select.with.is_some() => {
                let Some(with_idx) = bind_sql.find("WITH") else {
                    return String::new();
                };
                // Go computes this offset by restoring the CTE prefix and
                // measuring it; see the module header for why this scans
                // instead.
                let Some(select_idx) = top_level_select_index(&bind_sql[with_idx..]) else {
                    return String::new();
                };
                let tail = &bind_sql[with_idx + select_idx..];
                let mut out = bind_sql[with_idx..with_idx + select_idx].to_owned();
                out.push_str(&replace_first(tail, "SELECT", &hinted("SELECT", plan_hint)));
                out
            }
            QueryStmt::Select(_) => splice_after_keyword(&bind_sql, "SELECT", plan_hint),
            // Go's switch has no `*ast.SetOprStmt` case.
            QueryStmt::SetOpr(_) => String::new(),
        },
        _ => String::new(),
    }
}

/// Go's per-case body: drop everything before `keyword` (a possible `explain`
/// prefix) and inject the hint at its first occurrence.
///
/// Go indexes unconditionally and would panic on a missing keyword; returning
/// `""` here is the same answer its `default` branch gives for a statement it
/// cannot handle.
fn splice_after_keyword(bind_sql: &str, keyword: &str, plan_hint: &str) -> String {
    let Some(start) = bind_sql.find(keyword) else {
        return String::new();
    };
    replace_first(&bind_sql[start..], keyword, &hinted(keyword, plan_hint))
}

/// Go's `fmt.Sprintf("%s /*+ %s*/", keyword, planHint)` -- no space before the
/// closing `*/`, exactly as written there.
fn hinted(keyword: &str, plan_hint: &str) -> String {
    format!("{keyword} /*+ {plan_hint}*/")
}

/// Go `strings.Replace(s, old, new, 1)`.
fn replace_first(haystack: &str, needle: &str, replacement: &str) -> String {
    match haystack.find(needle) {
        Some(at) => {
            let mut out = haystack[..at].to_owned();
            out.push_str(replacement);
            out.push_str(&haystack[at + needle.len()..]);
            out
        }
        None => haystack.to_owned(),
    }
}

/// The byte offset of the first `SELECT` at parenthesis depth zero and outside
/// any quoted token: the start of the query a `WITH` clause prefixes.
///
/// Restored SQL spells keywords in upper case and quotes identifiers with
/// backticks, so the scan only has to respect `` ` ``, `'` and `"` (with
/// backslash escapes inside the latter two) and paren nesting.
fn top_level_select_index(text: &str) -> Option<usize> {
    let bytes = text.as_bytes();
    let mut depth = 0i32;
    let mut quote: Option<u8> = None;
    let mut i = 0usize;
    while i < bytes.len() {
        let byte = bytes[i];
        if let Some(open) = quote {
            if byte == b'\\' && open != b'`' {
                i += 2;
                continue;
            }
            if byte == open {
                quote = None;
            }
            i += 1;
            continue;
        }
        match byte {
            b'`' | b'\'' | b'"' => quote = Some(byte),
            b'(' => depth += 1,
            b')' => depth -= 1,
            b'S' if depth == 0 && text[i..].starts_with("SELECT") => return Some(i),
            _ => {}
        }
        i += 1;
    }
    None
}

/// Go's `selectStmt` in `readBindingsFromStorage` (lines 146-148).
#[must_use]
pub fn read_bindings_sql(condition: &str) -> String {
    format!("SELECT {BINDING_STORAGE_COLUMNS} FROM mysql.bind_info\n       {condition}")
}

/// Go `readBindingsFromStorage` (lines 145-171).
///
/// The builtin lock row is skipped, and so is a row whose `bind_sql` no
/// longer parses, no longer plans or has no valid hint (`prepareHints`).
///
/// # Errors
///
/// The read's failure, or `check`'s of a binding that is not deleted.
pub(crate) fn read_bindings_from_storage(
    s_pool: &BindingSessionPool,
    mut check: Option<&mut dyn FnMut(&Binding) -> Result<(), DriverError>>,
    condition: &str,
    args: &[SqlArg<'_>],
) -> Result<Vec<Binding>, DriverError> {
    call_with_sctx(s_pool, false, |sctx| {
        let rows = exec_rows(sctx, &read_bindings_sql(condition), args)?;
        let mut bindings = Vec::with_capacity(rows.len());
        for row in &rows {
            if row.first().and_then(Datum::text).as_deref() == Some(BUILTIN_PSEUDO_SQL_4_BIND_LOCK) {
                continue;
            }
            let Some(mut binding) = new_binding_from_storage(row) else {
                continue;
            };
            // prepareHints may run an internal EXPLAIN on the stored SQL.
            if let Some(check) = check.as_mut().filter(|_| binding.status != crate::binding::STATUS_DELETED) {
                check(&binding)?;
            }
            let prepared = crate::binding_plan_generation::prepare_hints(&mut binding, &mut |sql| {
                crate::binding_plan_generation::check_binding_validation(sctx, sql)
            });
            if let Err(error) = prepared {
                binding_logger()
                    .warn("failed to generate bind record from data row", &[tidb_logutil::zap_error(error)]);
                continue;
            }
            bindings.push(binding);
        }
        Ok(bindings)
    })
}

/// Go `newBindingFromStorage` (lines 294-314); `prepare_hints` derives the
/// rest. `None` is a missing column or an unrepresentable status.
#[must_use]
pub fn new_binding_from_storage(row: &[Datum]) -> Option<Binding> {
    let text = |index: usize| row.get(index).and_then(Datum::text);
    // "For compatibility, the 'Using' status binding will be converted to the
    // 'Enabled' status binding."
    let status = match text(3)?.as_str() {
        s if s == STATUS_ENABLED || s == STATUS_USING => STATUS_ENABLED,
        s if s == STATUS_DISABLED => STATUS_DISABLED,
        s if s == crate::binding::STATUS_DELETED => crate::binding::STATUS_DELETED,
        _ => return None,
    };
    let original_sql = text(0)?;
    let bind_sql = text(1)?;
    Some(Binding {
        original_sql,
        // Go lowercases the schema on the way out of storage as well as in.
        db: go_to_lower(text(2)?),
        status,
        create_time: text(4).unwrap_or_default(),
        update_time: text(5).unwrap_or_default(),
        charset: text(6).unwrap_or_default(),
        collation: text(7).unwrap_or_default(),
        source: binding_source(text(8).unwrap_or_default().as_str()),
        sql_digest: text(9).unwrap_or_default(),
        plan_digest: text(10).unwrap_or_default(),
        bind_sql,
        ..Binding::default()
    })
}

/// The `source` column narrowed to this crate's `&'static str` set. Go keeps
/// the raw column text; an unrecognised value falls back to `manual`, which is
/// the source every binding this tier creates carries anyway.
pub fn binding_source(source: &str) -> &'static str {
    match source {
        "capture" => "capture",
        "evolve" => "evolve",
        "history" => "history",
        "builtin" => "builtin",
        _ => crate::binding::SOURCE_MANUAL,
    }
}

/// Go `shouldUpdateBinding`.
///
/// A binding that has never been saved is always written. Otherwise it is
/// written only once Go's `MaxWriteInterval` has passed since the last save AND
/// it has been used in between.
#[must_use]
pub fn should_update_binding(
    now: DateTime<Utc>,
    last_saved: Option<DateTime<Utc>>,
    last_used: DateTime<Utc>,
) -> bool {
    let Some(last_saved) = last_saved else {
        // "If it has never been written before, it will be written."
        return true;
    };
    let elapsed = now
        .signed_duration_since(last_saved)
        .to_std()
        .unwrap_or_default();
    elapsed >= Duration::from_micros(MAX_WRITE_INTERVAL.load(Ordering::Relaxed)) && last_used > last_saved
}

/// Go `updateBindingUsageInfoToStorage`: writes the last-used time of the
/// bindings that are due a write, Go's `UpdateBindingUsageInfoBatchSize` in a
/// transaction.
///
/// # Errors
///
/// The first failing batch's; the batches before it stay written.
pub(crate) fn update_binding_usage_info_to_storage(
    s_pool: &BindingSessionPool,
    bindings: &[Arc<Binding>],
) -> Result<(), DriverError> {
    let (begin, now) = (std::time::Instant::now(), Utc::now());
    let batch_size = UPDATE_BINDING_USAGE_INFO_BATCH_SIZE.load(Ordering::Relaxed);
    let (mut to_write, mut count) = (Vec::with_capacity(batch_size), 0_i64);
    let written = (|| {
        for binding in bindings {
            let Some(last_used) = binding.last_used_at() else {
                continue;
            };
            if should_update_binding(now, binding.last_saved_at(), last_used) {
                to_write.push(&**binding);
                count += 1;
            }
            if to_write.len() == batch_size {
                update_binding_usage_info_to_storage_internal(s_pool, &to_write)?;
                to_write.clear();
            }
        }
        if to_write.is_empty() {
            return Ok(());
        }
        update_binding_usage_info_to_storage_internal(s_pool, &to_write)
    })();
    if count > 0 {
        binding_logger().info(
            "update binding usage info to storage",
            &[
                tidb_log::Field::new("count", tidb_log::Value::I64(count)),
                tidb_log::Field::duration("duration", begin.elapsed()),
            ],
        );
    }
    written
}

/// Go `updateBindingUsageInfoToStorageInternal`.
fn update_binding_usage_info_to_storage_internal(
    s_pool: &BindingSessionPool,
    bindings: &[&Binding],
) -> Result<(), DriverError> {
    call_with_sctx(s_pool, true, |sctx| {
        crate::binding_operator::lock_bind_info_table(sctx)?;
        // "lockBindInfoTable is to prefetch the rows and lock them, it is good
        // for performance when there are many bindings to update with multi
        // tidb nodes."
        add_lock_for_binds(sctx, bindings)?;
        for binding in bindings {
            let last_used = binding.last_used_at().expect("a binding due a write was used");
            save_binding_usage(sctx, &binding.sql_digest, &binding.plan_digest, last_used)?;
        }
        Ok(())
    })?;
    let now = Utc::now();
    for binding in bindings {
        binding.update_last_saved_at(now);
    }
    Ok(())
}

/// Go `addLockForBinds`. The `IN` list names `(plan_digest, sql_digest)` but
/// each literal is `('<sqlDigest>', <planDigest>)`: Go's, kept.
fn add_lock_for_binds(sctx: &dyn BindingSessionContext, bindings: &[&Binding]) -> Result<(), DriverError> {
    let condition: Vec<String> = bindings
        .iter()
        .map(|binding| {
            if binding.plan_digest.is_empty() {
                format!("('{}',NULL)", binding.sql_digest)
            } else {
                format!("('{}','{}')", binding.sql_digest, binding.plan_digest)
            }
        })
        .collect();
    let lock_sql = format!(
        "select 1 from mysql.bind_info use index(digest_index) where (plan_digest, sql_digest) in ({}) for update",
        condition.join(" , ")
    );
    exec(sctx, &lock_sql, &[]).map(drop)
}

/// Go `saveBindingUsage`.
fn save_binding_usage(
    sctx: &dyn BindingSessionContext,
    sql_digest: &str,
    plan_digest: &str,
    ts: DateTime<Utc>,
) -> Result<(), DriverError> {
    // Go `types.TimeFormat`.
    let last_used_time = ts.format("%Y-%m-%d %H:%M:%S").to_string();
    let mut sql = "UPDATE mysql.bind_info USE INDEX(digest_index) SET last_used_date = CONVERT_TZ(%?, '+00:00', @@TIME_ZONE) WHERE sql_digest = %?".to_owned();
    if plan_digest.is_empty() {
        sql.push_str(" AND plan_digest IS NULL");
    } else {
        sql.push_str(&format!(" AND plan_digest = '{plan_digest}'"));
    }
    exec(sctx, &sql, &[SqlArg::from(last_used_time.as_str()), SqlArg::from(sql_digest)]).map(drop)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(sql: &str) -> Stmt {
        tidb_parser::parse(sql).expect("test SQL parses")
    }

    /// Go `TestExtractTableName` (`binding_cache_test.go:173`).
    ///
    /// Go collects with `CollectTableNames` and renders each `*ast.TableName`
    /// with `format.RestoreKeyWordLowercase` only -- no quoting and no default
    /// DB -- which for these statements is just the bare table name. The
    /// equivalent here is [`crate::binding::collect_table_names`], whose pairs
    /// are already lower-cased.
    #[test]
    fn extract_table_name() {
        let cases: [(&str, &[&str]); 6] = [
            (
                "select /*+ HASH_JOIN(t1, t2) */ * from t1 t1 join t1 t2 on t1.a=t2.a where t1.b is not null;",
                &["t1", "t1"],
            ),
            ("select * from t", &["t"]),
            ("select * from t1, t2, t3;", &["t1", "t2", "t3"]),
            ("select * from t1 where t1.a > (select max(a) from t2);", &["t1", "t2"]),
            (
                "select * from t1 where t1.a > (select max(a) from t2 where t2.a > (select max(a) from t3));",
                &["t1", "t2", "t3"],
            ),
            (
                "select a,b,c,d,* from t1 where t1.a > (select max(a) from t2 where t2.a > (select max(a) from t3));",
                &["t1", "t2", "t3"],
            ),
        ];
        for (sql, tables) in cases {
            let names: Vec<String> = crate::binding::collect_table_names(&parse(sql))
                .into_iter()
                .map(|(schema, table)| {
                    if schema.is_empty() {
                        table
                    } else {
                        format!("{schema}.{table}")
                    }
                })
                .collect();
            assert_eq!(names, tables, "sql: {sql}");
        }
    }

    /// New coverage: `GenerateBindingSQL`'s restore shape and hint injection
    /// for every statement kind Go's switch names. Go's own coverage of this
    /// function is testkit-based (`binding_operator_test.go`).
    #[test]
    fn generate_binding_sql_injects_the_hint_per_statement_kind() {
        let hint = "use_index(@`sel_1` `test`.`t` )";
        let cases = [
            (
                "select a from t where a > 1",
                "SELECT /*+ use_index(@`sel_1` `test`.`t` )*/ `a` FROM `test`.`t` WHERE `a` > 1",
            ),
            (
                "delete from t where a = 1",
                "DELETE /*+ use_index(@`sel_1` `test`.`t` )*/ FROM `test`.`t` WHERE `a` = 1",
            ),
            (
                "update t set a = 1 where b = 2",
                "UPDATE /*+ use_index(@`sel_1` `test`.`t` )*/ `test`.`t` SET `a`=1 WHERE `b` = 2",
            ),
            (
                "insert into t select * from t2",
                "INSERT INTO `test`.`t` SELECT /*+ use_index(@`sel_1` `test`.`t` )*/ * FROM `test`.`t2`",
            ),
        ];
        for (sql, expected) in cases {
            assert_eq!(
                generate_binding_sql(&parse(sql), hint, "test"),
                expected,
                "sql: {sql}"
            );
        }
    }

    /// New coverage: the statement's OWN hints are erased before the plan hint
    /// is injected -- Go's `hint.BindHint(stmtNode, &hint.HintsSet{})`.
    #[test]
    fn generate_binding_sql_erases_the_statements_own_hints() {
        let sql = "select /*+ use_index(t, k) */ a from t where a > 1";
        assert_eq!(
            generate_binding_sql(&parse(sql), "hash_join(`t`)", "test"),
            "SELECT /*+ hash_join(`t`)*/ `a` FROM `test`.`t` WHERE `a` > 1"
        );
    }

    /// New coverage: the `WITH` branch splices at the query's own `SELECT`,
    /// NOT at the one inside the CTE body -- the whole point of Go's
    /// `withEnd` arithmetic (lines 115-124).
    #[test]
    fn generate_binding_sql_skips_the_cte_body_select() {
        let sql = "with c as (select * from t2) select * from c join t3 on 1";
        assert_eq!(
            generate_binding_sql(&parse(sql), "hash_join(`c`)", "test"),
            "WITH `c` AS (SELECT * FROM `test`.`t2`) SELECT /*+ hash_join(`c`)*/ * FROM `c` JOIN `test`.`t3` ON 1"
        );
    }

    /// New coverage: `REPLACE` takes Go's `IsReplace` branch, and a
    /// `VALUES`-form insert gets NO hint because Go injects at `SELECT`.
    #[test]
    fn generate_binding_sql_handles_replace_and_valueless_inserts() {
        assert_eq!(
            generate_binding_sql(&parse("replace into t select * from t2"), "h", "test"),
            "REPLACE INTO `test`.`t` SELECT /*+ h*/ * FROM `test`.`t2`"
        );
        assert_eq!(
            generate_binding_sql(&parse("insert into t values (1)"), "h", "test"),
            "INSERT INTO `test`.`t` VALUES (1)"
        );
    }

    /// New coverage: statement kinds Go's switch does not name answer `""`.
    #[test]
    fn generate_binding_sql_declines_unhandled_statements() {
        assert_eq!(
            generate_binding_sql(&parse("select 1 union select 2"), "h", "test"),
            ""
        );
        assert_eq!(generate_binding_sql(&parse("show tables"), "h", "test"), "");
    }

    /// New coverage: DB restoration and last-semicolon handling, the two
    /// properties `RestoreDBForBinding` contributes to every stored binding.
    /// A trailing `;` is part of the user's text, never of the restored
    /// statement (Go reaches the same state through `eraseLastSemicolon`).
    #[test]
    fn generate_binding_sql_qualifies_schemas_and_drops_the_last_semicolon() {
        // Unqualified names take the default DB.
        assert_eq!(
            generate_binding_sql(&parse("select * from t"), "h", "test"),
            "SELECT /*+ h*/ * FROM `test`.`t`"
        );
        // An explicit schema is kept as written, not overwritten.
        assert_eq!(
            generate_binding_sql(&parse("select * from d.t"), "h", "test"),
            "SELECT /*+ h*/ * FROM `d`.`t`"
        );
        // A trailing semicolon leaves no trace.
        assert_eq!(
            generate_binding_sql(&parse("select * from t;"), "h", "test"),
            generate_binding_sql(&parse("select * from t"), "h", "test")
        );
        // No default DB: names stay unqualified.
        assert_eq!(
            generate_binding_sql(&parse("select * from t"), "h", ""),
            "SELECT /*+ h*/ * FROM `t`"
        );
    }

    /// New coverage: `newBindingFromStorage`'s three observable rules --
    /// `using` becomes `enabled`, the schema is lower-cased, and the derived
    #[test]
    fn new_binding_from_storage_normalizes_status_and_schema() {
        let row: Vec<Datum> = [
            "select * from `test` . `t`",
            "SELECT /*+ use_index(`t` ) */ * FROM `test`.`t`",
            "TeSt",
            "using",
            "2026-01-01 00:00:00.000000",
            "2026-01-02 00:00:00.000000",
            "utf8mb4",
            "utf8mb4_bin",
            "capture",
            "digest-1",
            "plan-1",
        ]
        .into_iter()
        .map(|text| Datum::new_string_datum(text.to_owned()))
        .collect();

        let binding = new_binding_from_storage(&row).expect("the row maps to a binding");
        assert_eq!(
            binding.status, STATUS_ENABLED,
            "`using` is stored as `enabled`"
        );
        assert_eq!(binding.db, "test");
        assert_eq!(binding.source, "capture");
        assert_eq!(binding.sql_digest, "digest-1");
        assert_eq!(binding.create_time, "2026-01-01 00:00:00.000000");
        // A status this crate cannot represent drops the row.
        let mut broken = row;
        broken[3] = Datum::new_string_datum("pending verify".to_owned());
        assert!(new_binding_from_storage(&broken).is_none());
    }

    /// New coverage: `shouldUpdateBinding`'s three branches.
    #[test]
    fn should_update_binding_follows_the_write_interval() {
        let at = |secs: i64| DateTime::from_timestamp(secs, 0).unwrap();
        let now = at(1_000_000);
        // Never saved -> always written.
        assert!(should_update_binding(now, None, at(0)));
        // Saved recently -> not written, even though it was used since.
        let recent = now - chrono::TimeDelta::hours(1);
        assert!(!should_update_binding(now, Some(recent), now));
        // Saved long ago but unused since -> not written.
        let old = now - chrono::TimeDelta::hours(7);
        assert!(!should_update_binding(now, Some(old), old));
        // Saved long ago and used since -> written.
        assert!(should_update_binding(
            now,
            Some(old),
            old + chrono::TimeDelta::seconds(1)
        ));
        // Exactly at the interval boundary is inclusive (Go's `>=`).
        let boundary = now - chrono::TimeDelta::hours(6);
        assert!(should_update_binding(
            now,
            Some(boundary),
            boundary + chrono::TimeDelta::seconds(1)
        ));
    }
}
