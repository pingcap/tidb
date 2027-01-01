// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Go `snapshot.go`.

use std::sync::Arc;
use std::time::Duration;

use tidb_domain_core::sys_session::DomainSysSession;
use tidb_gocontext::{Context, GoContext as _};
use tidb_goruntime::chan::never;
use tidb_goruntime::select;
use tidb_log::{Field, Value};
use tidb_logutil::bg_logger;
use tidb_mysql::consts::WorkloadSchema;
use tidb_owner::Manager;
use tidb_pd_client::{EtcdClient, WatchOptions, WatchResponse};
use tidb_sqlescape::{must_escape_sql_text, SqlArg};
use tidb_terror::MysqlError;

use crate::consts::{ERR_KEY_NOT_FOUND, ETCD_OP_TIMEOUT, HIST_SNAPSHOTS_TABLE, SNAPSHOT_RETRIES, SNAP_ID_KEY};
use crate::table::build_insert_query;
use crate::utils::join_errors;
use crate::worker::{
    atoi_unless_failed, err_field, run_query, wrong_value_for_var, RepositoryTable, TableType, Worker, REPOSITORY_SNAPSHOT_INTERVAL,
};

/// Go `queryMaxSnapID`.
pub(crate) fn query_max_snap_id(ctx: &Context, sctx: &dyn DomainSysSession) -> Result<u64, String> {
    let query = must_escape_sql_text(
        "SELECT MAX(`SNAP_ID`) FROM %n.%n",
        &[WorkloadSchema.into(), HIST_SNAPSHOTS_TABLE.into()],
    );
    let rs = run_query(ctx, sctx, &query, &[])?;
    let max = rs.first().and_then(|row| row.first());
    max.map(|max| if max.is_null() { 0 } else { max.get_uint64() })
        .ok_or_else(|| "no rows returned when querying max snap id".to_owned())
}

/// Go `upsertHistSnapshot`.
fn upsert_hist_snapshot(ctx: &Context, sctx: &dyn DomainSysSession, snap_id: u64) -> Result<(), String> {
    // TODO: fill DB_VER, WR_VER
    let snapshots_insert = must_escape_sql_text(
        "INSERT INTO %n.%n (`BEGIN_TIME`, `SNAP_ID`) VALUES (now(), %%?) ON DUPLICATE KEY UPDATE `BEGIN_TIME` = now()",
        &[WorkloadSchema.into(), HIST_SNAPSHOTS_TABLE.into()],
    );
    run_query(ctx, sctx, &snapshots_insert, &[SqlArg::Unsigned(snap_id)]).map(drop)
}

impl Worker {
    fn etcd(&self) -> &EtcdClient {
        self.etcd_client.as_deref().expect("a worker without etcd does not start")
    }

    /// Go `etcdCreate`.
    fn etcd_create(&self, key: &str, val: &str) -> Result<(), String> {
        match self.etcd().create(key.as_bytes(), val.as_bytes()) {
            Ok(true) => Ok(()),
            Ok(false) => Err(format!("failed to create etcd [{key}:{val}]")),
            Err(error) => Err(error.to_string()),
        }
    }

    /// Go `etcdGet`: empty for a key that does not exist.
    pub(crate) fn etcd_get(&self, key: &str) -> Result<String, String> {
        let value = self.etcd().get_with_timeout(key.as_bytes(), ETCD_OP_TIMEOUT).map_err(|error| error.to_string())?;
        Ok(String::from_utf8_lossy(&value.unwrap_or_default()).into_owned())
    }

    /// Go `etcdCAS`.
    fn etcd_cas(&self, key: &str, oval: &str, nval: &str) -> Result<(), String> {
        match self.etcd().compare_value_and_put(key.as_bytes(), oval.as_bytes(), nval.as_bytes()) {
            Ok(true) => Ok(()),
            Ok(false) => Err(format!("failed to update etcd [{key}:{oval}] to [{key}:{nval}]")),
            Err(error) => Err(error.to_string()),
        }
    }

    /// Go `getSnapID`.
    pub(crate) fn get_snap_id(&self) -> Result<u64, String> {
        let snap_id = self.etcd_get(SNAP_ID_KEY)?;
        if snap_id.is_empty() {
            return Err(ERR_KEY_NOT_FOUND.to_owned());
        }
        parse_snap_id(&snap_id)
    }

    /// Go `updateHistSnapshot`.
    fn update_hist_snapshot(&self, ctx: &Context, snap_id: u64, errs: Vec<String>) -> Result<(), String> {
        let nerr = join_errors(errs).map_or(SqlArg::Null, SqlArg::from);
        let snapshots_update = must_escape_sql_text(
            "UPDATE %n.%n SET `END_TIME` = now(), `ERROR` = COALESCE(CONCAT(ERROR, %%?), ERROR, %%?) WHERE `SNAP_ID` = %%?",
            &[WorkloadSchema.into(), HIST_SNAPSHOTS_TABLE.into()],
        );
        self.with_session(|sctx| {
            run_query(ctx, sctx, &snapshots_update, &[nerr.clone(), nerr, SqlArg::Unsigned(snap_id)]).map(drop)
        })
    }

    /// Go `snapshotTable`.
    fn snapshot_table(&self, ctx: &Context, snap_id: u64, rt: &RepositoryTable) -> Result<(), String> {
        self.with_session(|sess| {
            let insert = build_insert_query(sess, rt)
                .map_err(|error| format!("could not generate insert statement for `{}`: {error}", rt.dest_table))?;
            run_query(ctx, sess, insert, &[SqlArg::Unsigned(snap_id), SqlArg::from(self.instance_id())])
                .map(drop)
                .map_err(|error| format!("could not run insert statement for `{}`: {error}", rt.dest_table))
        })
    }

    /// Go `worker.takeSnapshot`: increments the value of `snapIDKey`, which
    /// triggers the tidb nodes to run the snapshot process. See the code in
    /// [`Self::start_snapshot`].
    pub(crate) fn take_snapshot(&self, ctx: &Context) -> Result<u64, String> {
        self.with_session(|sess| {
            let mut last = Ok(0);
            for _ in 0..SNAPSHOT_RETRIES {
                last = self.try_take_snapshot(ctx, sess);
                if last.is_ok() {
                    break;
                }
            }
            // the last error seen, if it ended on an error
            last
        })
    }

    /// One round of Go `takeSnapshot`'s loop.
    fn try_take_snapshot(&self, ctx: &Context, sess: &dyn DomainSysSession) -> Result<u64, String> {
        // Sometimes, a new etcd cluster without persisted snap_id may be used,
        // e.g. serverless TiDB or manually cleaned PD. In such case, we can
        // query the maximum snap_id in the table, and try to recover that
        // snap_id directly by a etcd transaction.
        let stored = self.get_snap_id();
        let is_empty = stored.as_ref().is_err_and(|error| error == ERR_KEY_NOT_FOUND);
        let snap_id = if is_empty { query_max_snap_id(ctx, sess) } else { stored };
        let snap_id = snap_id.map_err(|error| format!("cannot get current snapid: {error}"))?;
        let next = snap_id.wrapping_add(1);

        // Use UPSERT to ensure this SQL doesn't fail on duplicate snapID.
        //
        // NOTE: In a highly unlikely corner case, there could be two owners.
        // This might occur if the upsert succeeds but the etcd update fails
        // due to another owner winning the etcd CAS loop. While undesirable,
        // this scenario is acceptable since both owners would likely share
        // similar datetime values and same cluster version.
        upsert_hist_snapshot(ctx, sess, next).map_err(|error| format!("could not insert into hist_snapshots: {error}"))?;

        let updated = if is_empty {
            self.etcd_create(SNAP_ID_KEY, &next.to_string())
        } else {
            self.etcd_cas(SNAP_ID_KEY, &snap_id.to_string(), &next.to_string())
        };
        updated.map_err(|error| format!("cannot update current snapid to {snap_id}: {error}"))?;
        Ok(snap_id)
    }

    /// Go `startSnapshot`.
    pub(crate) fn start_snapshot(self: Arc<Self>, ctx: Context, owner: Arc<dyn Manager>) -> impl FnOnce() + Send {
        move || {
            {
                let settings = self.settings();
                self.reset_snapshot_interval(settings.snapshot_interval);
            }
            let done = ctx.done();
            let watch = self.etcd().watch(&ctx, SNAP_ID_KEY, WatchOptions::default());
            let mut snap_id_ch = (*watch).clone();
            loop {
                select! {
                    recv(done) -> _ => return,
                    // This case is triggered by both by the snapshot interval
                    // and the SQL command, which calls take_snapshot directly.
                    recv(snap_id_ch) -> resp => {
                        self.on_snap_id_update(&ctx, resp.as_ref().ok());
                        if resp.is_err() {
                            // Go reads the closed channel over and over.
                            snap_id_ch = never();
                        }
                    }
                    recv(self.snapshot_ticker.c) -> _ => {
                        if owner.is_owner() {
                            match self.take_snapshot(&ctx) {
                                Err(error) => bg_logger().info("workload repository snapshot failed", &[err_field(error)]),
                                Ok(snap_id) => self.log_snapshot("workload repository ran snapshot", snap_id),
                            }
                        }
                    }
                }
            }
        }
    }

    /// The `resp := <-snapIDCh` case of Go `startSnapshot`.
    fn on_snap_id_update(&self, ctx: &Context, resp: Option<&WatchResponse>) {
        let Some(event) = resp.and_then(|resp| resp.events.last()) else {
            // since there is no event, we don't know the latest snapid either
            // really should not happen except creation
            // but let us just skip
            bg_logger().debug("workload repository cannot get snap ID update", &[]);
            return;
        };

        // there probably will be multiple events
        // e.g. this node got stuck somehow
        // it eventually got notified by more than two snapid
        // if that's the case, let us just take a snap for the last one
        let snap_id_str = String::from_utf8_lossy(&event.value);
        let snap_id = match parse_snap_id(&snap_id_str) {
            Ok(snap_id) => snap_id,
            Err(error) => {
                bg_logger().info(
                    "workload repository snapshot failed: could not parse snapID",
                    &[Field::string("snapID", snap_id_str), err_field(error)],
                );
                return;
            }
        };

        let tables = self.workload_tables();
        let errs = tidb_goruntime::thread::scope(|wg| {
            let snapshot_tables = tables.iter().filter(|rt| rt.table_type == TableType::Snapshot);
            let running: Vec<_> = snapshot_tables.map(|rt| wg.spawn(move || self.snapshot_table(ctx, snap_id, rt))).collect();
            let done = running.into_iter().map(|table| table.join().unwrap_or_else(|panic| std::panic::resume_unwind(panic)));
            done.filter_map(Result::err).collect()
        });

        if let Err(error) = self.update_hist_snapshot(ctx, snap_id, errs) {
            bg_logger().info("workload repository snapshot failed: could not update hist_snapshots", &[err_field(error)]);
        }
    }

    /// The line of a snapshot taken.
    pub(crate) fn log_snapshot(&self, message: &str, snap_id: u64) {
        bg_logger().info(message, &[Field::string("owner", self.instance_id()), Field::new("snapID", Value::U64(snap_id))]);
    }

    /// Go `resetSnapshotInterval`.
    fn reset_snapshot_interval(&self, new_rate: i32) {
        self.snapshot_ticker.reset(Duration::from_secs(new_rate.unsigned_abs().into()));
    }

    /// Go `changeSnapshotInterval`.
    pub(crate) fn change_snapshot_interval(&self, d: &str) -> Result<(), MysqlError> {
        let n = atoi_unless_failed(d).ok_or_else(|| wrong_value_for_var(REPOSITORY_SNAPSHOT_INTERVAL, d))?;
        let mut settings = self.settings();
        if n != settings.snapshot_interval {
            settings.snapshot_interval = n;
            self.reset_snapshot_interval(n);
        }
        Ok(())
    }
}

/// Go `strconv.ParseUint(snapIDStr, 10, 64)`.
fn parse_snap_id(snap_id: &str) -> Result<u64, String> {
    tidb_go_strconv::parse_uint(snap_id, 10, 64).map_err(|(_, error)| error.to_string())
}
