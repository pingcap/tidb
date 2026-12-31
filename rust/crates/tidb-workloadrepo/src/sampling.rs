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

//! Go `sampling.go`.

use std::sync::Arc;
use std::time::Duration;

use tidb_gocontext::{Context, GoContext as _};
use tidb_goruntime::select;
use tidb_logutil::bg_logger;
use tidb_sqlescape::SqlArg;
use tidb_terror::MysqlError;

use crate::table::build_insert_query;
use crate::worker::{
    atoi_unless_failed, err_field, run_query, wrong_value_for_var, RepositoryTable, TableType, Worker, REPOSITORY_SAMPLING_INTERVAL,
};

impl Worker {
    /// Go `samplingTable`.
    fn sampling_table(&self, ctx: &Context, rt: &RepositoryTable) {
        let failed = |message: &str, error: String| {
            bg_logger().info(message, &[tidb_log::Field::string("tbl", &rt.dest_table), err_field(error)]);
        };
        let _ = self.with_session(|sess| {
            match build_insert_query(sess, rt) {
                Ok(insert) => {
                    if let Err(error) = run_query(ctx, sess, insert, &[SqlArg::from(self.instance_id())]) {
                        failed("workload repository sampling failed: could not run insert statement", error);
                    }
                }
                Err(error) => failed("workload repository sampling failed: could not generate insert statement", error),
            }
            Ok(())
        });
    }

    /// Go `startSample`.
    pub(crate) fn start_sample(self: Arc<Self>, ctx: Context) -> impl FnOnce() + Send {
        move || {
            {
                let settings = self.settings();
                self.reset_sampling_interval(settings.sampling_interval);
            }
            let done = ctx.done();
            loop {
                select! {
                    recv(done) -> _ => return,
                    recv(self.sampling_ticker.c) -> _ => {
                        // sample thread
                        let tables = self.workload_tables();
                        tidb_goruntime::thread::scope(|wg| {
                            for rt in tables.iter().filter(|rt| rt.table_type == TableType::Sampling) {
                                let (worker, ctx) = (&self, &ctx);
                                wg.spawn(move || worker.sampling_table(ctx, rt));
                            }
                        });
                    }
                }
            }
        }
    }

    /// Go `resetSamplingInterval`.
    fn reset_sampling_interval(&self, new_rate: i32) {
        match u64::try_from(new_rate) {
            Ok(rate @ 1..) => self.sampling_ticker.reset(Duration::from_secs(rate)),
            _ => self.sampling_ticker.stop(),
        }
    }

    /// Go `changeSamplingInterval`.
    pub(crate) fn change_sampling_interval(&self, d: &str) -> Result<(), MysqlError> {
        let n = atoi_unless_failed(d).ok_or_else(|| wrong_value_for_var(REPOSITORY_SAMPLING_INTERVAL, d))?;
        let mut settings = self.settings();
        if n != settings.sampling_interval {
            settings.sampling_interval = n;
            self.reset_sampling_interval(n);
        }
        Ok(())
    }
}
