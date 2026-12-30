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

//! Transcreation of Go `pkg/timer/tablestore/store.go`: the `TimerStoreCore`
//! implementation that keeps timers in a TiDB table, driven through an
//! internal SQL session.
//!
//! Everything this file borrows from outside `pkg/timer` uses its ordinary
//! owner: `tidb-sqlexec` for SQL execution, [`Row`]/[`Datum`] for the values
//! this package reads from `pkg/util/chunk.Row`,
//! [`SysSession`]/[`SessionPool`] for `pkg/session/syssession`,
//! and [`SessionContext`] for `pkg/sessionctx.Context`'s session variables.

use std::sync::Arc;


use tidb_datatype::{Datum, DatumRow as _, Time};
use tidb_kv::INTERNAL_TIMER;
use tidb_sqlescape::SqlArg;
use tidb_timeutil::{parse_time_zone, system_location, SessionTimeZone};

use tidb_timer::error::{Result, TimerError};
use tidb_timer::go_time::GoTime;
use tidb_timer::mem_store::new_mem_timer_watch_event_notifier;
use crate::notifier::new_etcd_notifier;
use tidb_timer::store::{
    Cond, Context, TimerStore, TimerStoreCore, TimerUpdate, TimerWatchEventNotifier,
    WatchTimerChan, WatchTimerEventType,
};
use tidb_timer::timer::{
    create_sched_event_policy, validate_time_zone, SchedEventStatus, SchedPolicyType, TimerRecord,
    TimerSpec,
};
use tidb_pd_client::EtcdClient;
use tidb_vardef::sysvar::TIME_ZONE;

use super::sql::{
    build_delete_timer_sql, build_insert_timer_sql, build_select_timer_sql, build_update_timer_sql,
    indent_string, EventExtObj, ManualRequestObj, TimerExt,
};

/// Go `types.Time.GoTime(loc)`: a stored wall clock resolved in `location`.
pub fn mysql_time_to_go(time: Time, location: &SessionTimeZone) -> GoTime {
    let core = time.core_time();
    GoTime::date(
        core.year(),
        i32::from(core.month()),
        i32::from(core.day()),
        i32::from(core.hour()),
        i32::from(core.minute()),
        i32::from(core.second()),
        i64::from(core.microsecond()) * 1000,
        location,
    )
}

/// Go `executeSQL`, including its `WithInternalSourceType` tagging and its
/// `sqlexec.DrainRecordSet` of the returned set.
pub fn execute_sql(
    exec: &dyn tidb_sqlexec::SqlExecutor,
    sql: &str,
    args: &[SqlArg<'_>],
) -> Result<Vec<Vec<Datum>>> {
    // Go `clitutil.WithInternalSourceType(ctx, kv.InternalTimer)`.
    let ctx = tikv_client::util::with_internal_source_type(
        &tikv_client::trace::TraceContext::new(),
        INTERNAL_TIMER,
    );
    tidb_sqlexec::exec_sql(&ctx, exec, sql, args).map_err(|error| TimerError::message(error.to_string()))
}

/// `boundary:` Go `pkg/sessionctx.Context`, restricted to the session
/// variables `listWithSctx` touches.
pub trait SessionContext: tidb_syssession::SessionContext {
    /// Go `sessVars.GetEnableIndexMerge()`.
    fn get_enable_index_merge(&self) -> bool;
    /// Go `sessVars.SetEnableIndexMerge(v)`.
    fn set_enable_index_merge(&self, enable: bool);
    /// Go `sessVars.Location()`.
    fn location(&self) -> SessionTimeZone;
    /// Go `sessVars.GetGlobalSystemVar(ctx, name)`.
    fn get_global_system_var(&self, name: &str) -> Result<String>;
}

/// Go `pkg/session/syssession.Session` retaining the concrete session-context
/// capability used by this package.
pub type SysSession<C = dyn SessionContext> = tidb_syssession::Session<C>;

/// Go `pkg/session/syssession.Pool`.

/// Go `tableTimerStoreCore`.
///
/// Generic over the pool's session context, as Go's `syssession.Pool` hands
/// out whatever `sessionctx.Context` its factory built; the store only uses
/// the [`SessionContext`] surface of it.
pub struct TableTimerStoreCore<C: SessionContext + ?Sized + 'static = dyn SessionContext> {
    pool: Arc<dyn tidb_syssession::Pool<C>>,
    db_name: String,
    tbl_name: String,
    notifier: Arc<dyn TimerWatchEventNotifier>,
}

impl<C: SessionContext + ?Sized + 'static> TableTimerStoreCore<C> {
    /// The core behind [`new_table_timer_store`].
    pub fn new(
        pool: Arc<dyn tidb_syssession::Pool<C>>,
        db_name: &str,
        tbl_name: &str,
    ) -> Self {
        Self::with_notifier(
            pool,
            db_name,
            tbl_name,
            new_mem_timer_watch_event_notifier(),
        )
    }

    /// The same core with a caller-supplied notifier.
    pub fn with_notifier(
        pool: Arc<dyn tidb_syssession::Pool<C>>,
        db_name: &str,
        tbl_name: &str,
        notifier: Arc<dyn TimerWatchEventNotifier>,
    ) -> Self {
        Self {
            pool,
            db_name: db_name.to_string(),
            tbl_name: tbl_name.to_string(),
            notifier,
        }
    }

    /// Go `(*tableTimerStoreCore).withSession`.
    ///
    /// Go's `defer` for the time-zone restore becomes [`RestoreGuard`], whose
    /// `Drop` runs on the normal path, on the error path, and while a panic
    /// unwinds — the three cases the upstream test exercises.
    pub fn with_session(&self, callback: &mut dyn FnMut(&SysSession<C>) -> Result<()>) -> Result<()> {
        let result = self.pool.with_session(&mut |se| {
            // rollback first to terminate unexpected transactions
            execute_sql(se, "ROLLBACK", &[])?;
            // we should force to set time zone to UTC to make sure time
            // operations are consistent.
            let rows = execute_sql(se, "SELECT @@time_zone", &[])?;
            if rows.is_empty() || rows[0].is_empty() {
                return Err(Box::new(TimerError::message(
                    "failed to get original time zone of session",
                )) as tidb_sqlexec::SqlExecError);
            }
            let original_time_zone = rows[0].get_string(0);

            execute_sql(se, "SET @@time_zone='UTC'", &[])?;

            let _restore = RestoreGuard {
                session: se,
                original_time_zone,
            };
            callback(se).map_err(|error| Box::new(error) as tidb_sqlexec::SqlExecError)
        });
        match result {
            Ok(()) => Ok(()),
            Err(error) => match error.downcast::<TimerError>() {
                Ok(error) => Err(*error),
                Err(error) => Err(TimerError::message(error.to_string())),
            },
        }
    }

    /// Go `(*tableTimerStoreCore).withSctx`.
    pub fn with_sctx(
        &self,
        callback: &mut dyn FnMut(&C) -> Result<()>,
    ) -> Result<()> {
        self.with_session(&mut |se| se.with_session_context(|context| callback(context)))
    }

    /// Go `(*tableTimerStoreCore).createWithSession`.
    fn create_with_session(&self, se: &SysSession<C>, record: &TimerRecord) -> Result<String> {
        let (sql, args) = build_insert_timer_sql(&self.db_name, &self.tbl_name, record)?;
        execute_sql(se, &sql, &args)?;

        let rows = execute_sql(se, "select @@last_insert_id", &[])?;
        let timer_id = rows
            .first()
            .map(|row| row.get_uint64(0))
            .unwrap_or_default()
            .to_string();
        self.notifier.notify(WatchTimerEventType::Create, &timer_id);
        Ok(timer_id)
    }

    /// Go `(*tableTimerStoreCore).listWithSctx`.
    fn list_with_sctx(
        &self,
        sctx: &C,
        cond: Option<&dyn Cond>,
    ) -> Result<Vec<TimerRecord>> {
        // Enable index merge is used to make sure filtering timers with tags
        // quickly. Currently, we are using multi-value index to index tags for
        // timers which requires index merge enabled.
        let restore_index_merge = !sctx.get_enable_index_merge();
        if restore_index_merge {
            sctx.set_enable_index_merge(true);
        }
        let result = self.list_with_sctx_inner(sctx, cond);
        if restore_index_merge {
            sctx.set_enable_index_merge(false);
        }
        result
    }

    fn list_with_sctx_inner(
        &self,
        sctx: &C,
        cond: Option<&dyn Cond>,
    ) -> Result<Vec<TimerRecord>> {
        let se_tz = sctx.location();
        let (sql, args) = build_select_timer_sql(&self.db_name, &self.tbl_name, cond)?;
        let exec = sctx.sql_executor();
        let rows = execute_sql(exec.as_ref(), &sql, &args)?;
        let tidb_time_zone = sctx.get_global_system_var(TIME_ZONE)?;

        let mut timers = Vec::with_capacity(rows.len());
        for row in &rows {
            let timer_data = row.get_bytes(3).to_vec();

            let tz = row.get_string(4);
            // handling value "TIDB" is for compatibility of version 7.3.0
            let tz_parse = if tz.is_empty() || tz.eq_ignore_ascii_case("TIDB") {
                tidb_time_zone.clone()
            } else {
                tz.clone()
            };

            let loc = parse_time_zone(&tz_parse).unwrap_or_else(|_| system_location());

            let go_time = |index: usize| {
                if row.is_null(index) {
                    return Ok(GoTime::zero());
                }
                let time = row.get_time(index);
                match time.core_time().naive_datetime() {
                    Ok(_) => Ok(mysql_time_to_go(time, &se_tz).in_location(&loc)),
                    Err(_) => Err(TimerError::message(format!("invalid timer result time: {time}"))),
                }
            };
            let watermark = go_time(8)?;

            let ext = if row.is_null(10) {
                TimerExt::default()
            } else {
                TimerExt::unmarshal(&row[10].text().unwrap_or_default())?
            };

            let event_data = row.get_bytes(13).to_vec();

            let event_start = go_time(14)?;

            let summary_data = row.get_bytes(15).to_vec();

            let create_time = go_time(16)?;

            timers.push(TimerRecord {
                id: row.get_uint64(0).to_string(),
                spec: TimerSpec {
                    namespace: row.get_string(1),
                    key: row.get_string(2),
                    tags: ext.tags.clone(),
                    data: timer_data,
                    time_zone: tz,
                    sched_policy_type: SchedPolicyType(row.get_string(5)),
                    sched_policy_expr: row.get_string(6),
                    hook_class: row.get_string(7),
                    watermark,
                    enable: row.get_int64(9) != 0,
                },
                manual_request: ManualRequestObj::to_manual_request(ext.manual.as_ref()),
                event_status: SchedEventStatus(row.get_string(11)),
                event_id: row.get_string(12),
                event_data,
                event_start,
                event_extra: EventExtObj::to_event_extra(ext.event.as_ref()),
                summary_data,
                location: Some(loc),
                create_time,
                version: row.get_uint64(18),
            });
        }
        Ok(timers)
    }

    /// Go `(*tableTimerStoreCore).updateWithSession`.
    fn update_with_session(
        &self,
        se: &SysSession<C>,
        timer_id: &str,
        update: &TimerUpdate,
    ) -> Result<()> {
        run_in_txn(se, &mut || {
            let get_check_cols_sql = format!(
                "SELECT EVENT_ID, VERSION, SCHED_POLICY_TYPE, SCHED_POLICY_EXPR FROM {} WHERE ID=%?",
                indent_string(&self.db_name, &self.tbl_name),
            );

            let rows = execute_sql(se, &get_check_cols_sql, &[SqlArg::from(timer_id)])?;
            if rows.is_empty() {
                return Err(TimerError::TimerNotExist);
            }

            check_update_constraints(
                update,
                &rows[0].get_string(0),
                rows[0].get_uint64(1),
                &SchedPolicyType(rows[0].get_string(2)),
                &rows[0].get_string(3),
            )?;

            let (update_sql, args) =
                build_update_timer_sql(&self.db_name, &self.tbl_name, timer_id, update)?;
            execute_sql(se, &update_sql, &args)?;
            Ok(())
        })?;

        self.notifier.notify(WatchTimerEventType::Update, timer_id);
        Ok(())
    }

    /// Go `(*tableTimerStoreCore).deleteWithSession`.
    fn delete_with_session(&self, se: &SysSession<C>, timer_id: &str) -> Result<bool> {
        let (delete_sql, args) = build_delete_timer_sql(&self.db_name, &self.tbl_name, timer_id);
        execute_sql(se, &delete_sql, &args)?;

        let rows = execute_sql(se, "SELECT ROW_COUNT()", &[])?;
        let exist = rows.first().map(|row| row.get_int64(0)).unwrap_or_default() > 0;
        if exist {
            self.notifier.notify(WatchTimerEventType::Delete, timer_id);
        }
        Ok(exist)
    }
}

/// The `defer` in `withSession` that restores the session's original time zone
/// and marks the session unreusable when the restore itself fails.
struct RestoreGuard<'session, C: SessionContext + ?Sized + 'static> {
    session: &'session SysSession<C>,
    original_time_zone: String,
}

impl<C: SessionContext + ?Sized + 'static> Drop for RestoreGuard<'_, C> {
    fn drop(&mut self) {
        // Though `pool.WithSession` will discard a not committed transaction,
        // we still rollback here so the assertion in `Pool.Put` passes.
        if let Err(err) = execute_sql(self.session, "ROLLBACK", &[]) {
            tidb_logutil::terror_log(&err);
            self.session.avoid_reuse();
            return;
        }

        if let Err(err) = execute_sql(
            self.session,
            "SET @@time_zone=%?",
            &[SqlArg::from(&self.original_time_zone)],
        ) {
            tidb_logutil::terror_log(&err);
            self.session.avoid_reuse();
        }
    }
}

/// Go `runInTxn`.
pub fn run_in_txn(
    exec: &dyn tidb_sqlexec::SqlExecutor,
    body: &mut dyn FnMut() -> Result<()>,
) -> Result<()> {
    execute_sql(exec, "BEGIN PESSIMISTIC", &[])?;

    let result = body().and_then(|()| execute_sql(exec, "COMMIT", &[]).map(|_| ()));
    if result.is_err() {
        if let Err(err) = execute_sql(exec, "ROLLBACK", &[]) {
            tidb_logutil::terror_log(&err);
        }
    }
    result
}

/// Go `checkUpdateConstraints`.
pub fn check_update_constraints(
    update: &TimerUpdate,
    event_id: &str,
    version: u64,
    policy: &SchedPolicyType,
    expr: &str,
) -> Result<()> {
    if let Some(value) = update.check_event_id.get() {
        if event_id != value {
            return Err(TimerError::EventIDNotMatch);
        }
    }

    if let Some(value) = update.check_version.get() {
        if version != *value {
            return Err(TimerError::VersionNotMatch);
        }
    }

    if let Some(value) = update.time_zone.get() {
        validate_time_zone(value)?;
    }

    let mut check_policy = false;
    let mut policy = policy.clone();
    let mut expr = expr.to_string();
    if let Some(value) = update.sched_policy_type.get() {
        check_policy = true;
        policy = value.clone();
    }

    if let Some(value) = update.sched_policy_expr.get() {
        check_policy = true;
        expr = value.clone();
    }

    if check_policy {
        create_sched_event_policy(&policy, &expr)
            .map_err(|err| err.wrap("schedule event configuration is not valid"))?;
    }

    Ok(())
}

impl<C: SessionContext + ?Sized + 'static> TimerStoreCore for TableTimerStoreCore<C> {
    fn create(&self, _ctx: &Context, record: &TimerRecord) -> Result<String> {
        if !record.id.is_empty() {
            return Err(TimerError::message(
                "ID should not be specified when create record",
            ));
        }

        if record.version != 0 {
            return Err(TimerError::message(
                "Version should not be specified when create record",
            ));
        }

        if !record.create_time.is_zero() {
            return Err(TimerError::message(
                "CreateTime should not be specified when create record",
            ));
        }

        record.validate()?;

        let mut timer_id = String::new();
        self.with_session(&mut |se| {
            timer_id = self.create_with_session(se, record)?;
            Ok(())
        })?;
        Ok(timer_id)
    }

    fn list(&self, _ctx: &Context, cond: Option<&dyn Cond>) -> Result<Vec<TimerRecord>> {
        let mut result = Vec::new();
        self.with_sctx(&mut |sctx| {
            result = self.list_with_sctx(sctx, cond)?;
            Ok(())
        })?;
        Ok(result)
    }

    fn update(&self, _ctx: &Context, timer_id: &str, update: &TimerUpdate) -> Result<()> {
        self.with_session(&mut |se| self.update_with_session(se, timer_id, update))
    }

    fn delete(&self, _ctx: &Context, timer_id: &str) -> Result<bool> {
        let mut ok = false;
        self.with_session(&mut |se| {
            ok = self.delete_with_session(se, timer_id)?;
            Ok(())
        })?;
        Ok(ok)
    }

    fn watch_supported(&self) -> bool {
        true
    }

    fn watch(&self, ctx: &Context) -> WatchTimerChan {
        self.notifier.watch(ctx)
    }

    fn close(&self) {
        self.notifier.close();
    }
}

/// Go `NewTableTimerStore`.
///
/// A supplied etcd client selects the source-compatible notifier and a `None`
/// client selects the in-memory notifier, matching Go's nil branch.
pub fn new_table_timer_store<C: SessionContext + ?Sized + 'static>(
    cluster_id: u64,
    pool: Arc<dyn tidb_syssession::Pool<C>>,
    db_name: &str,
    tbl_name: &str,
    etcd: Option<Arc<EtcdClient>>,
) -> TimerStore {
    let notifier: Arc<dyn TimerWatchEventNotifier> = match etcd {
        Some(etcd) => new_etcd_notifier(cluster_id, etcd),
        None => new_mem_timer_watch_event_notifier(),
    };
    TimerStore::new(Arc::new(TableTimerStoreCore::with_notifier(
        pool, db_name, tbl_name, notifier,
    )))
}

