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

//! Go `expired_file_daemon.go`: the owner's cleanup of expired
//! conflict-row files.

use std::sync::{Arc, RwLock};
use std::time::Duration;

use tidb_dxf_scheduler::{run_periodic, Daemon, DaemonParam};
use tidb_gocontext::Context;

/// Go `DefaultExpiredFileCleanInterval`: the interval of owner-side
/// expired-file cleanup.
pub static DEFAULT_EXPIRED_FILE_CLEAN_INTERVAL: RwLock<Duration> =
    RwLock::new(Duration::from_secs(3 * 60 * 60));

/// Go `expiredFileDaemon`.
pub(crate) struct ExpiredFileDaemon {
    pub(crate) param: DaemonParam,
}

impl Daemon for ExpiredFileDaemon {
    fn run(&mut self, ctx: &Context) {
        let interval = *DEFAULT_EXPIRED_FILE_CLEAN_INTERVAL
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        run_periodic(ctx, interval, |ctx| self.clean(ctx));
    }
}

impl ExpiredFileDaemon {
    /// Go `clean`.
    fn clean(&self, ctx: &Context) {
        if let Err(err) = self.run_once(ctx) {
            if ctx.err().is_none() {
                self.param.logger.warn(
                    "expired file cleanup failed",
                    &[tidb_log::Field::new(
                        "error",
                        tidb_log::Value::Str(err.to_string()),
                    )],
                );
            }
        }
    }

    /// Go `runOnce`.
    pub(crate) fn run_once(&self, ctx: &Context) -> Result<(), crate::Error> {
        let uri = tidb_dxf_handle::get_cloud_storage_uri(tidb_dxf_handle::cluster_id());
        if uri.is_empty() {
            return Ok(());
        }
        let Some(task_mgr) = self.param.task_manager.as_ref() else {
            return Err(crate::plain("no task manager"));
        };
        let getter: &dyn tidb_dxf_storage::TaskCleanupInfoGetter = task_mgr.as_ref();
        let err = crate::clean_up::ImportCleaner.clean_expired_files(ctx, getter, &uri);
        if err.is_err() && ctx.err().is_none() {
            tidb_dxf_dxfmetric::SCHEDULE_EVENT_COUNTER
                .with_label_values(&["-", tidb_dxf_dxfmetric::EVENT_EXPIRED_FILE_CLEANUP_FAILED])
                .inc();
        }
        err
    }
}

/// Go `newExpiredFileDaemon`.
pub(crate) fn new_expired_file_daemon(param: DaemonParam) -> Option<Box<dyn Daemon>> {
    if !tidb_config_kerneltype::is_next_gen() {
        return None;
    }
    Some(Box::new(ExpiredFileDaemon { param }))
}

/// Go `init`: registers the daemon.
pub(crate) fn register() {
    tidb_dxf_scheduler::register_daemon("expired-file-cleaner", Arc::new(new_expired_file_daemon));
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go `TestExpiredFileDaemon`: next-gen only; an empty URI does nothing,
    /// and a failed cleanup counts in the schedule event metric.
    #[test]
    fn test_expired_file_daemon() {
        let original = tidb_vardef::CLOUD_STORAGE_URI.read().unwrap().clone();
        let param = || DaemonParam {
            store: None,
            task_manager: None,
            logger: tidb_logutil::bg_logger(),
        };
        assert_eq!(
            new_expired_file_daemon(param()).is_some(),
            tidb_config_kerneltype::is_next_gen()
        );
        let task_mgr = Arc::new(tidb_dxf_scheduler::mock::MockTaskManager::default());
        let expired = ExpiredFileDaemon {
            param: DaemonParam {
                task_manager: Some(task_mgr as Arc<dyn tidb_dxf_scheduler::TaskManager>),
                ..param()
            },
        };
        *tidb_vardef::CLOUD_STORAGE_URI.write().unwrap() = String::new();
        assert!(expired.run_once(&Context::background()).is_ok());
        *tidb_vardef::CLOUD_STORAGE_URI.write().unwrap() = "unsupported://sort".to_owned();
        let counter = tidb_dxf_dxfmetric::SCHEDULE_EVENT_COUNTER
            .with_label_values(&["-", tidb_dxf_dxfmetric::EVENT_EXPIRED_FILE_CLEANUP_FAILED]);
        let before = counter.get();
        assert!(expired.run_once(&Context::background()).is_err());
        assert_eq!(counter.get(), before + 1.0);
        *tidb_vardef::CLOUD_STORAGE_URI.write().unwrap() = original;
    }
}
