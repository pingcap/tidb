// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go `pkg/ddl/ingest/disk_root.go`.
use crate::{Error, Result, check_env_error};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, atomic::{AtomicBool, Ordering}};
use tidb_goruntime::sync::RwLock;
use tidb_lightning_common::{get_storage_size, min_free_disk_bytes, StorageSize, DISK_CAPACITY_THRESHOLD};

/// Go `localSortHeadroomBytesPerSlot`.
pub const LOCAL_SORT_HEADROOM_BYTES_PER_SLOT: u64 = 2 * 1024 * 1024 * 1024;
/// Go `ResourceTracker`.
pub trait ResourceTracker: Send + Sync {
    /// Go `ResourceTracker.GetDiskUsage`: backend disk usage, and the
    /// estimated disk space its buffered writes need (not allocated memory),
    /// in bytes.
    fn get_disk_usage(&self) -> (u64, u64);
}
#[derive(Default)]
struct State {
    capacity: u64,
    used: u64,
    bc_used: u64,
    /// The estimated disk space needed to flush buffered writes.
    bc_pending: u64,
    items: HashMap<i64, Arc<dyn ResourceTracker>>,
}
impl State {
    /// Go `diskRootImpl.usageInfo`.
    fn usage_info(&self) -> String {
        format!(
            "disk usage: {}/{}, backend usage: {}, estimated buffered output: {}",
            self.used, self.capacity, self.bc_used, self.bc_pending
        )
    }
}
type GetStorageSize = Box<dyn Fn(&std::path::Path) -> std::io::Result<StorageSize> + Send + Sync>;
/// Go `diskRootImpl`.
pub struct DiskRootImpl {
    get_storage_size: GetStorageSize,
    path: PathBuf,
    state: RwLock<State>,
    updating: AtomicBool,
}
impl DiskRootImpl {
    /// Go `NewDiskRootImpl`.
    pub fn new(path: PathBuf) -> Self {
        Self {
            get_storage_size: Box::new(|path| get_storage_size(path)),
            path,
            state: RwLock::new(State::default()),
            updating: AtomicBool::new(false),
        }
    }
    /// Go `diskRootImpl.Add`.
    pub fn add(&self, id: i64, tracker: Arc<dyn ResourceTracker>) {
        self.state.write().unwrap().items.insert(id, tracker);
    }
    /// Go `diskRootImpl.Remove`.
    pub fn remove(&self, id: i64) {
        self.state.write().unwrap().items.remove(&id);
    }
    /// Go `diskRootImpl.Count`.
    pub fn count(&self) -> usize {
        self.state.read().unwrap().items.len()
    }
    /// Go `diskRootImpl.UpdateUsage`.
    pub fn update_usage(&self) {
        if self
            .updating
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return;
        }
        // Sample buffers before the filesystem so an SST flushed between the
        // two reads is counted at least once. The trackers are read outside
        // the lock: dropping the last handle of one removes it from `items`.
        let trackers: Vec<_> = self.state.read().unwrap().items.values().cloned().collect();
        let (mut total_usage, mut total_pending) = (0_u64, 0_u64);
        for tracker in trackers {
            let (disk_size, mem_size) = tracker.get_disk_usage();
            total_usage += disk_size;
            total_pending += mem_size;
        }
        let size = (self.get_storage_size)(&self.path).unwrap_or_else(|error| {
            tidb_ddl_logutil::ddl_ingest_logger().error(
                "get storage quota error",
                &[tidb_log::Field::new("error", tidb_log::Value::Str(error.to_string()))],
            );
            StorageSize::default()
        });
        let mut s = self.state.write().unwrap();
        s.bc_used = total_usage;
        s.bc_pending = total_pending;
        s.capacity = size.capacity;
        s.used = size.capacity - size.available;
        drop(s);
        self.updating.store(false, Ordering::SeqCst);
    }
    /// Go `diskRootImpl.ShouldImport`.
    pub fn should_import(&self) -> bool {
        let quota = tidb_vardef::DDL_DISK_QUOTA.load(Ordering::SeqCst);
        let (over_quota, disk_full, usage) = {
            let s = self.state.read().unwrap();
            // `used` already includes backend files. Writing an SST and
            // clearing the writer's estimate after close are not atomic, so
            // `used` and `bc_pending` can count the same bytes during a flush.
            // An early partial import is accepted to reduce the risk of
            // filling the disk.
            let over_quota = s.bc_used + s.bc_pending > quota;
            let disk_full = !(s.used == 0 && s.capacity == 0)
                && (s.used + s.bc_pending) as f64 >= s.capacity as f64 * DISK_CAPACITY_THRESHOLD;
            if !over_quota && !disk_full {
                return false;
            }
            (over_quota, disk_full, s.usage_info())
        };
        let usage = tidb_log::Field::new("usage", tidb_log::Value::Str(usage));
        if over_quota {
            tidb_ddl_logutil::ddl_ingest_logger().info(
                "disk usage is over quota",
                &[tidb_log::Field::new("quota", tidb_log::Value::U64(quota)), usage],
            );
        } else if disk_full {
            tidb_ddl_logutil::ddl_ingest_logger().warn(
                "estimated disk usage after flushing buffered data reaches 90%, this may degrade the performance, please make sure the disk available space is larger than @@tidb_ddl_disk_quota before adding index",
                &[usage],
            );
        }
        true
    }
    /// Go `diskRootImpl.UsageInfo`.
    pub fn usage_info(&self) -> String {
        self.state.read().unwrap().usage_info()
    }
    /// Go `diskRootImpl.PreCheckUsage`.
    pub fn pre_check_usage(&self) -> Result<()> {
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/ingest/mockIngestCheckEnvFailed")
            .is_some()
        {
            return Err(check_env_error("mock error"));
        }
        tidb_goruntime::go_os::mkdir_all(&self.path, 0o700).map_err(|e| check_env_error(e.to_string()))?;
        let size = (self.get_storage_size)(&self.path).map_err(|e| check_env_error(e.to_string()))?;
        if risk_of_disk_full(size.available, size.capacity) {
            tidb_ddl_logutil::ddl_ingest_logger().warn(
                "available disk space is less than 10%, cannot use ingest mode",
                &[
                    tidb_log::Field::new("sort path", tidb_log::Value::Str(self.path.display().to_string())),
                    tidb_log::Field::new("usage", tidb_log::Value::Str(self.usage_info())),
                ],
            );
            if cfg!(target_os = "macos") {
                // Go: "darwin's disk is too expensive and we only use it in
                // the development environment. so we ignore the error."
                return Ok(());
            }
            return Err(check_env_error(format!(
                "no enough space in {}",
                self.path.display()
            )));
        }
        Ok(())
    }
    /// Go `diskRootImpl.StartupCheck`.
    pub fn startup_check(&self) -> Result<()> {
        let size = (self.get_storage_size)(&self.path)?;
        let quota = tidb_vardef::DDL_DISK_QUOTA.load(Ordering::SeqCst);
        if size.available < quota {
            return Err(Error::Other(format!(
                "the available disk space({}) in {} should be greater than @@tidb_ddl_disk_quota({quota})",
                size.available,
                self.path.display()
            )));
        }
        Ok(())
    }
}
/// Go `riskOfDiskFull`.
pub fn risk_of_disk_full(available: u64, capacity: u64) -> bool {
    available < min_free_disk_bytes(capacity)
}
/// Go `localSortDiskSpaceCheck`.
pub struct LocalSortDiskSpaceCheck<'a> {
    /// Go `execID`.
    pub exec_id: &'a str,
    /// Go `sortPath`.
    pub sort_path: &'a str,
    /// Go `availableBytes`.
    pub available_bytes: u64,
    /// Go `totalCapacityBytes`.
    pub total_capacity_bytes: u64,
    /// Go `currentTaskRuntimeSlots`.
    pub current_task_runtime_slots: i64,
}
/// Go `checkLocalSortDiskSpace`.
pub fn check_local_sort_disk_space_measured(p: LocalSortDiskSpaceCheck<'_>) -> Result<()> {
    let headroom = (p.current_task_runtime_slots as u64)
        .wrapping_mul(LOCAL_SORT_HEADROOM_BYTES_PER_SLOT)
        .min(tidb_vardef::DDL_DISK_QUOTA.load(Ordering::SeqCst));
    let threshold = min_free_disk_bytes(p.total_capacity_bytes).wrapping_add(headroom);
    if p.available_bytes > threshold {
        return Ok(());
    }
    Err(check_env_error(format!(
        "insufficient free disk space on TiDB node {} at {}: {} bytes available; available free disk space must be greater than {} bytes; the add-index job cannot start because low disk space would degrade SST ingestion. Free disk space on this TiDB node by removing unnecessary logs or files",
        p.exec_id, p.sort_path, p.available_bytes, threshold
    )))
}
/// Go `CheckLocalSortDiskSpace`.
pub fn check_local_sort_disk_space(exec_id: &str, current_task_runtime_slots: i64) -> Result<()> {
    if tidb_failpoint::eval(
        "github.com/pingcap/tidb/pkg/ddl/ingest/mockLocalSortDiskSpaceProbeFailed",
    )
    .is_some()
    {
        return Err(Error::Other("mock local sort disk probe failed".into()));
    }
    if tidb_failpoint::eval(
        "github.com/pingcap/tidb/pkg/ddl/ingest/mockLocalSortDiskSpaceInsufficient",
    )
    .is_some()
    {
        return Err(check_env_error("mock insufficient local sort disk space"));
    }
    let path = crate::env::gen_ingest_temp_data_dir()?;
    let size = get_storage_size(&path)?;
    match check_local_sort_disk_space_measured(LocalSortDiskSpaceCheck {
        exec_id,
        sort_path: &path.to_string_lossy(),
        available_bytes: size.available,
        total_capacity_bytes: size.capacity,
        current_task_runtime_slots,
    }) {
        Err(Error::Database(_)) if cfg!(target_os = "macos") => Ok(()),
        result => result,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    struct RestoreQuota(u64);
    impl Drop for RestoreQuota {
        fn drop(&mut self) {
            tidb_vardef::DDL_DISK_QUOTA.store(self.0, Ordering::SeqCst);
        }
    }
    fn set_quota(quota: u64) {
        tidb_vardef::DDL_DISK_QUOTA.store(quota, Ordering::SeqCst);
    }
    fn set_size(d: &DiskRootImpl, capacity: u64, used: u64) {
        let mut s = d.state.write().unwrap();
        (s.capacity, s.used) = (capacity, used);
    }
    struct EngineTracker(tidb_ingestor_ingestctrl::engine::Engine);
    impl ResourceTracker for EngineTracker {
        fn get_disk_usage(&self) -> (u64, u64) {
            let size = self.0.file_size([0; 16]);
            (size.disk_size as u64, size.mem_size as u64)
        }
    }
    /// Go `disk_root_test.go:TestDiskRootBufferedUsage`, over the engine this
    /// port sorts with.
    #[test]
    fn test_disk_root_buffered_usage() {
        let _quota = RestoreQuota(tidb_vardef::DDL_DISK_QUOTA.load(Ordering::SeqCst));
        let dir = tempfile::tempdir().unwrap();
        let tracker = Arc::new(EngineTracker(
            tidb_ingestor_ingestctrl::engine::Engine::open(dir.path().join("sorted-kv"), 1, false, 1 << 20).unwrap(),
        ));
        for key in ["k2", "k1"] {
            tracker.0.append_rows(1, &[(key.into(), "value".into(), Vec::new())]).unwrap();
        }
        let (disk_size, mem_size) = tracker.get_disk_usage();
        assert!(mem_size > 0 && mem_size < 899, "{mem_size}");
        set_quota(u64::MAX);
        let mut d = DiskRootImpl::new(dir.path().to_owned());
        d.add(1, tracker.clone());
        d.update_usage();

        // filesystem reserves buffered output
        set_size(&d, 1000, 899 - mem_size);
        assert!(!d.should_import());
        set_size(&d, 1000, 900 - mem_size);
        assert!(d.should_import());

        // quota includes buffered output without filesystem stats
        set_size(&d, 0, 0);
        set_quota(disk_size + mem_size);
        assert!(!d.should_import());
        set_quota(disk_size + mem_size - 1);
        assert!(d.should_import());
        set_quota(u64::MAX);
        assert!(!d.should_import());

        // The filesystem snapshot predates the flush, but the writer has
        // cleared its estimate by the time the probe returns.
        let flushed = tracker.clone();
        d.get_storage_size = Box::new(move |_| {
            flushed.0.flush().unwrap();
            Ok(StorageSize { capacity: 1000, available: 101 })
        });
        d.update_usage();
        assert!(d.should_import());
        d.get_storage_size = Box::new(|path| get_storage_size(path));

        let (disk_size, mem_size) = tracker.get_disk_usage();
        assert!(disk_size > 1);
        assert_eq!(mem_size, 0);
        for _ in 0..2 {
            d.update_usage();
            set_size(&d, 1000, 899);
            // Flushed output is already included in filesystem usage.
            assert!(!d.should_import());
        }
    }
    struct DiskUsageTracker(u64, u64);
    impl ResourceTracker for DiskUsageTracker {
        fn get_disk_usage(&self) -> (u64, u64) {
            (self.0, self.1)
        }
    }
    /// Go `disk_root_test.go:TestDiskRootAggregatesBufferedUsage`.
    #[test]
    fn test_disk_root_aggregates_buffered_usage() {
        let _quota = RestoreQuota(tidb_vardef::DDL_DISK_QUOTA.load(Ordering::SeqCst));
        let dir = tempfile::tempdir().unwrap();
        let d = DiskRootImpl::new(dir.path().to_owned());
        d.add(1, Arc::new(DiskUsageTracker(100, 10)));
        d.add(2, Arc::new(DiskUsageTracker(200, 30)));
        d.update_usage();
        set_size(&d, 1000, 859);
        set_quota(340);
        assert!(!d.should_import());
        assert_eq!(d.usage_info(), "disk usage: 859/1000, backend usage: 300, estimated buffered output: 40");
        set_size(&d, 1000, 860);
        assert!(d.should_import());
        set_size(&d, 1000, 859);
        set_quota(339);
        assert!(d.should_import());
        d.remove(2);

        d.update_usage();
        set_size(&d, 1000, 860);
        set_quota(110);
        assert!(!d.should_import());
        set_quota(109);
        assert!(d.should_import());
    }
    /// Go `disk_root_test.go:TestRiskOfDiskFull`.
    #[test]
    fn test_risk_of_disk_full() {
        for (a, c, expected) in [
            (11, 100, false),
            (10, 100, false),
            (9, 100, true),
            (11, 101, false),
            (10, 101, true),
        ] {
            assert_eq!(risk_of_disk_full(a, c), expected);
        }
    }
    /// Go `disk_root_test.go:TestCheckLocalSortDiskSpace`, all six cases.
    #[test]
    fn test_check_local_sort_disk_space() {
        const GB: u64 = 1024 * 1024 * 1024;
        for (available, capacity, slots, error) in [
            (7, 20, 2, false),
            (6, 20, 2, true),
            (2, 10, 1, true),
            (121, 200, 60, false),
            (120, 200, 60, true),
            (1, 1, 1, true),
        ] {
            let result = check_local_sort_disk_space_measured(LocalSortDiskSpaceCheck {
                exec_id: "10.0.1.8:4000",
                sort_path: "/tmp/local-sort",
                available_bytes: available * GB,
                total_capacity_bytes: capacity * GB,
                current_task_runtime_slots: slots,
            });
            assert_eq!(result.is_err(), error);
            if let Err(e) = result {
                let e = e.to_string();
                assert!(e.contains("the add-index job cannot start because low disk space would degrade SST ingestion"));
                assert!(!e.contains("runtime slots"));
                assert!(!e.contains("bytes per slot"));
                if available == 6 {
                    assert!(e.contains("6442450944 bytes available; available free disk space must be greater than 6442450944 bytes"));
                }
                if capacity == 1 {
                    assert!(e.contains("1073741824 bytes available; available free disk space must be greater than 2254857831 bytes"));
                }
            }
        }
        assert_eq!(LOCAL_SORT_HEADROOM_BYTES_PER_SLOT, 2 * GB);
    }
    /// Go `disk_root_test.go:TestCheckLocalSortDiskSpaceErrorClassification`.
    #[test]
    fn test_check_local_sort_disk_space_error_classification() {
        {
            let _fp = tidb_failpoint::enable_for_test(
                "github.com/pingcap/tidb/pkg/ddl/ingest/mockLocalSortDiskSpaceProbeFailed",
                "return",
            );
            let err = check_local_sort_disk_space("10.0.1.8:4000", 1).unwrap_err();
            assert!(matches!(err, Error::Other(_)));
            assert!(
                err.to_string()
                    .contains("mock local sort disk probe failed")
            );
        }
        {
            let _fp = tidb_failpoint::enable_for_test(
                "github.com/pingcap/tidb/pkg/ddl/ingest/mockLocalSortDiskSpaceInsufficient",
                "return",
            );
            let err = check_local_sort_disk_space("10.0.1.8:4000", 1).unwrap_err();
            assert!(matches!(err, Error::Database(_)));
            assert!(
                err.to_string()
                    .contains("mock insufficient local sort disk space")
            );
        }
    }
}
