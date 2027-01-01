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

//! Go `housekeeper.go`.

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Days, Local, NaiveTime};
use tidb_domain_core::sys_session::DomainSysSession;
use tidb_gocontext::{Context, GoContext as _};
use tidb_goruntime::chan;
use tidb_goruntime::select;
use tidb_infoschema::SessionExtendedInfoSchema;
use tidb_logutil::bg_logger;
use tidb_mysql::consts::WorkloadSchema;
use tidb_owner::Manager;
use tidb_sqlescape::must_escape_sql_text;

use crate::table::table_by_name;
use tidb_util::misc::join_errors;
use crate::utils::{generate_partition_ranges, parse_partition_name, partition_names};
use crate::worker::{err_field, exec_retry, RepositoryTable, Worker};

/// Go `calcNextTick`: only activated at 2am.
pub(crate) fn calc_next_tick(now: DateTime<Local>) -> Duration {
    let two = NaiveTime::from_hms_opt(2, 0, 0).expect("2am is a time");
    let next = [0, 1]
        .map(|days| tidb_go_zoneinfo::date(&Local, (now.date_naive() + Days::new(days)).and_time(two)))
        .into_iter()
        .find(|next| *next > now);
    next.and_then(|next| (next - now).to_std().ok()).expect("tomorrow's 2am is ahead")
}

/// Go `createPartition`.
pub(crate) fn create_partition(
    ctx: &Context,
    is: &SessionExtendedInfoSchema,
    tbl: &RepositoryTable,
    sess: &dyn DomainSysSession,
    now: DateTime<Local>,
) -> Result<(), String> {
    let tb_schema = table_by_name(is, WorkloadSchema, &tbl.dest_table).inspect_err(|error| {
        bg_logger().info(
            "workload repository cannot get table",
            &[tidb_log::Field::string("tbl", &tbl.dest_table), err_field(error)],
        );
    })?;
    let mut sb = must_escape_sql_text(
        "ALTER TABLE %n.%n ADD PARTITION (",
        &[WorkloadSchema.into(), tbl.dest_table.as_str().into()],
    );
    let skip = generate_partition_ranges(&mut sb, Some(&tb_schema.meta().read()), now).inspect_err(|error| {
        bg_logger().info(
            "workload repository cannot generate partition definitions",
            &[tidb_log::Field::string("table", &tbl.dest_table), err_field(error)],
        );
    })?;
    if !skip {
        sb.push(')');
        exec_retry(ctx, sess, &sb, &[]).inspect_err(|error| {
            bg_logger().info(
                "workload repository cannot add partitions",
                &[tidb_log::Field::string("parts", &sb), err_field(error)],
            );
        })?;
    }
    Ok(())
}

/// Go `dropOldPartition`.
pub(crate) fn drop_old_partition(
    ctx: &Context,
    is: &SessionExtendedInfoSchema,
    tbl: &RepositoryTable,
    now: DateTime<Local>,
    retention: i64,
    sess: &dyn DomainSysSession,
) -> Result<(), String> {
    let table = &tbl.dest_table;
    let tb_schema = table_by_name(is, WorkloadSchema, table)
        .map_err(|error| format!("workload repository could not find table `{table}`: {error}"))?;
    let partitions = partition_names(&tb_schema.meta().read());
    if partitions.is_empty() {
        return Err(format!("workload repository could not load partition information for '{table}'"));
    }
    for pt in partitions {
        let ot = parse_partition_name(&pt).map_err(|error| {
            format!("workload repository could not cannot parse partition name ({pt}) for '{table}': {error}")
        })?;
        if (now - ot).num_hours() / 24 < retention {
            continue;
        }
        let sql = must_escape_sql_text(
            "ALTER TABLE %n.%n DROP PARTITION %n",
            &[WorkloadSchema.into(), table.as_str().into(), pt.as_str().into()],
        );
        exec_retry(ctx, sess, &sql, &[])
            .map_err(|error| format!("workload repository cannot drop partition ({pt}) on '{table}': {error}"))?;
    }
    Ok(())
}

impl Worker {
    /// Go `createAllPartitions`.
    pub(crate) fn create_all_partitions(
        &self,
        ctx: &Context,
        sess: &dyn DomainSysSession,
        is: &SessionExtendedInfoSchema,
        now: DateTime<Local>,
    ) -> Result<(), String> {
        self.workload_tables().iter().try_for_each(|tbl| create_partition(ctx, is, tbl, sess, now))
    }

    /// Go `dropOldPartitions`.
    fn drop_old_partitions(
        &self,
        ctx: &Context,
        sess: &dyn DomainSysSession,
        is: &SessionExtendedInfoSchema,
        now: DateTime<Local>,
        retention: i32,
    ) -> Result<(), String> {
        if retention == 0 {
            // disabled housekeeping
            return Ok(());
        }
        let tables = self.workload_tables();
        let errors = tables.iter().filter_map(|tbl| {
            drop_old_partition(ctx, is, tbl, now, retention.into(), sess)
                .inspect_err(|error| {
                    bg_logger().warn("workload repository could not drop partitions", &[err_field(error)]);
                })
                .err()
        });
        join_errors(errors).map_or(Ok(()), Err)
    }

    /// Go `getHouseKeeper`: one session for as long as it runs. A tick on a
    /// node that is not the owner, or one that failed, is the last.
    pub(crate) fn get_house_keeper(
        self: Arc<Self>,
        ctx: Context,
        owner: Arc<dyn Manager>,
        next: impl Fn(DateTime<Local>) -> Duration + Send,
    ) -> impl FnOnce() + Send {
        move || {
            let mut timer = chan::after(next(Local::now()));
            let done = ctx.done();
            let _ = self.with_session(|sess| loop {
                select! {
                    recv(done) -> _ => return Ok(()),
                    recv(timer) -> _ => {
                        let now = Local::now();
                        if owner.is_owner() && self.keep_house(&ctx, sess, now).is_ok() {
                            timer = chan::after(next(now));
                        }
                    }
                }
            });
        }
    }

    /// One tick of the owner's housekeeper.
    fn keep_house(&self, ctx: &Context, sess: &dyn DomainSysSession, now: DateTime<Local>) -> Result<(), String> {
        // get the latest infoschema
        let is = sess.get_txn_info_schema();
        // create new partitions
        self.create_all_partitions(ctx, sess, &is, now)?;
        // drop old partitions
        let retention = self.settings().retention_days;
        self.drop_old_partitions(ctx, sess, &is, now, retention)
    }

    /// Go `startHouseKeeper`.
    pub(crate) fn start_house_keeper(self: Arc<Self>, ctx: Context, owner: Arc<dyn Manager>) -> impl FnOnce() + Send {
        self.get_house_keeper(ctx, owner, calc_next_tick)
    }
}
