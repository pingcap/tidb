use std::io;
#[cfg(not(target_os = "macos"))]
use std::io::ErrorKind;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering, Ordering::SeqCst};
use std::sync::{Arc, OnceLock, Weak};
use tidb_goruntime::sync::Mutex;
use std::time::{Duration, Instant};

#[cfg(target_os = "linux")]
use std::fs;
use super::{parse_soft_limit_text, parse_work_mode_text, MemArbitrator, MemStats};

/// Process-wide `tidb_server_memory_limit` value.
pub static SERVER_MEMORY_LIMIT: AtomicU64 = AtomicU64::new(0);

/// Go `memory.QueryForceDisk`: how many times a statement went to disk because
/// it exceeded its memory quota.
pub static QUERY_FORCE_DISK: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);

/// Go `memory.ServerMemoryLimitOriginText`: the normalized text the last
/// `tidb_server_memory_limit` `SetGlobal` stored, which its `GetGlobal` reads.
static SERVER_MEMORY_LIMIT_ORIGIN_TEXT: tidb_goruntime::sync::RwLock<String> = tidb_goruntime::sync::RwLock::new(String::new());
/// Go `globalArbitrator.workMode.originText` (init `ArbitratorModeDisable`).
static MEM_ARBITRATOR_WORK_MODE_TEXT: tidb_goruntime::sync::RwLock<String> = tidb_goruntime::sync::RwLock::new(String::new());
/// Go `globalArbitrator.softLimit.originText` (init `ArbitratorSoftLimitModDisableName`).
static MEM_ARBITRATOR_SOFT_LIMIT_TEXT: tidb_goruntime::sync::RwLock<String> = tidb_goruntime::sync::RwLock::new(String::new());

fn read_text(text: &tidb_goruntime::sync::RwLock<String>, initial: &str) -> String {
    let text = text.read().unwrap_or_else(std::sync::PoisonError::into_inner);
    if text.is_empty() { initial.to_owned() } else { text.clone() }
}

fn store_text(text: &tidb_goruntime::sync::RwLock<String>, value: &str) {
    *text.write().unwrap_or_else(std::sync::PoisonError::into_inner) = value.to_owned();
}

/// Go `memory.ServerMemoryLimitOriginText.Load()` (initially `"0"`).
#[must_use]
pub fn server_memory_limit_origin_text() -> String {
    read_text(&SERVER_MEMORY_LIMIT_ORIGIN_TEXT, "0")
}

/// Go `memory.GetGlobalMemArbitratorWorkModeText`.
#[must_use]
pub fn get_global_mem_arbitrator_work_mode_text() -> String {
    read_text(&MEM_ARBITRATOR_WORK_MODE_TEXT, "disable")
}

/// Go `memory.GetGlobalMemArbitratorSoftLimitText`.
#[must_use]
pub fn get_global_mem_arbitrator_soft_limit_text() -> String {
    read_text(&MEM_ARBITRATOR_SOFT_LIMIT_TEXT, "0")
}

/// Minimum session memory consumption eligible for server-limit killing.
pub static SERVER_MEMORY_LIMIT_SESS_MIN_SIZE: AtomicU64 = AtomicU64::new(128 << 20);

static USING_GLOBAL_MEM_ARBITRATION: AtomicBool = AtomicBool::new(false);

static PROCESS_ARBITRATOR: OnceLock<Mutex<Weak<MemArbitrator>>> = OnceLock::new();

#[derive(Default)]
struct MemInfoCache {
    value: u64,
    updated_at: Option<Instant>,
}

static MEM_TOTAL_CACHE: OnceLock<Mutex<MemInfoCache>> = OnceLock::new();
static MEM_USED_CACHE: OnceLock<Mutex<MemInfoCache>> = OnceLock::new();

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum MemorySource {
    Host = 1,
    Cgroup = 2,
}

static MEMORY_SOURCE: AtomicU8 = AtomicU8::new(0);

#[cfg(target_os = "linux")]
fn current_process_memory_usage() -> io::Result<u64> {
    fs::read_to_string("/proc/self/status")?
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))
        .and_then(|value| value.split_whitespace().next())
        .and_then(|value| value.parse::<u64>().ok())
        .and_then(|kib| kib.checked_mul(1024))
        .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "missing VmRSS"))
}

/// Go `MemTotalNormal`: the host's total physical memory in bytes, gopsutil
/// `mem.VirtualMemory().Total`.
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub fn host_memory_total() -> io::Result<u64> {
    tidb_sysutil::virtual_memory()
        .map(|memory| memory.total)
        .map_err(io::Error::other)
}

/// Go `MemUsedNormal`: gopsutil `mem.VirtualMemory().Used`.
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn host_memory_used() -> io::Result<u64> {
    tidb_sysutil::virtual_memory()
        .map(|memory| memory.used)
        .map_err(io::Error::other)
}

#[cfg(target_os = "macos")]
fn current_process_memory_usage() -> io::Result<u64> {
    let pid = i32::try_from(std::process::id()).map_err(io::Error::other)?;
    // Current resident bytes, matching gopsutil's Darwin MemoryInfo without
    // launching a subprocess on every runtime sample.
    libproc::proc_pid::pidinfo::<libproc::task_info::TaskInfo>(pid, 0)
        .map(|info| info.pti_resident_size)
        .map_err(io::Error::other)
}

/// Go `MemTotal`: the host's total physical memory in bytes.
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub fn host_memory_total() -> io::Result<u64> {
    Err(io::Error::new(
        ErrorKind::Unsupported,
        "host memory discovery is not available on this platform",
    ))
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn host_memory_used() -> io::Result<u64> {
    Err(io::Error::new(
        ErrorKind::Unsupported,
        "host memory usage discovery is not available on this platform",
    ))
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn current_process_memory_usage() -> io::Result<u64> {
    Err(io::Error::new(
        ErrorKind::Unsupported,
        "process memory discovery is not available on this platform",
    ))
}

/// Go `meminfo.go`'s `init`: a process in a container starts on the cgroup's
/// values, until [`init_memory_hook`] has looked at the limit.
fn memory_source() -> MemorySource {
    match MEMORY_SOURCE.load(Ordering::Acquire) {
        1 => MemorySource::Host,
        2 => MemorySource::Cgroup,
        _ if tidb_cgroup::in_container() => use_cgroup_memory(),
        _ => MemorySource::Host,
    }
}

fn use_cgroup_memory() -> MemorySource {
    MEMORY_SOURCE.store(MemorySource::Cgroup as u8, Ordering::Release);
    tidb_sysutil::register_get_memory_capacity(sysutil_memory_capacity);
    MemorySource::Cgroup
}

/// Go `InitMemoryHook`: TiDB cannot tell a cgroup under systemd from the host,
/// so outside a container a cgroup limit below the physical memory selects the
/// cgroup's values.
///
/// # Errors
///
/// The cgroup or the host's memory cannot be read.
pub fn init_memory_hook() -> io::Result<()> {
    init_memory_hook_with(tidb_cgroup::in_container(), tidb_cgroup::get_memory_limit, host_memory_total)?;
    mem_total()?;
    mem_used()?;
    Ok(())
}

fn init_memory_hook_with(
    in_container: bool,
    cgroup_limit: impl FnOnce() -> io::Result<u64>,
    physical_total: impl FnOnce() -> io::Result<u64>,
) -> io::Result<MemorySource> {
    let logger = tidb_logutil::bg_logger();
    if in_container {
        logger.info("use cgroup memory hook because TiDB is in the container", &[]);
        return Ok(use_cgroup_memory());
    }
    let (cgroup, physical) = (cgroup_limit()?, physical_total()?);
    let fields = [
        tidb_log::Field::int("cgroupMemorySize", cgroup as i64),
        tidb_log::Field::int("physicalMemorySize", physical as i64),
    ];
    if physical > cgroup && cgroup != 0 {
        logger.info("use cgroup memory hook", &fields);
        return Ok(use_cgroup_memory());
    }
    logger.info("use physical memory hook", &fields);
    MEMORY_SOURCE.store(MemorySource::Host as u8, Ordering::Release);
    Ok(MemorySource::Host)
}

/// Go `MemTotalCGroup` as sysutil's capacity reader.
fn sysutil_memory_capacity() -> Result<u64, String> {
    mem_total().map_err(|error| error.to_string())
}

fn effective_memory_limit() -> io::Result<u64> {
    match memory_source() {
        MemorySource::Host => host_memory_total(),
        MemorySource::Cgroup => Ok(host_memory_total()?.min(tidb_cgroup::get_memory_limit()?)),
    }
}

fn effective_memory_usage() -> io::Result<u64> {
    match memory_source() {
        MemorySource::Host => host_memory_used(),
        MemorySource::Cgroup => Ok(host_memory_used()?.min(tidb_cgroup::get_memory_usage()?)),
    }
}

fn cached_memory_read(
    cache: &'static OnceLock<Mutex<MemInfoCache>>,
    max_age: Duration,
    read: impl FnOnce() -> std::io::Result<u64>,
) -> std::io::Result<u64> {
    let cache = cache.get_or_init(|| Mutex::new(MemInfoCache::default()));
    let mut cached = cache.lock().expect("memory information cache poisoned");
    if cached
        .updated_at
        .is_some_and(|updated_at| updated_at.elapsed() < max_age)
    {
        return Ok(cached.value);
    }
    let value = read()?;
    cached.value = value;
    cached.updated_at = Some(Instant::now());
    Ok(value)
}

fn process_arbitrator() -> &'static Mutex<Weak<MemArbitrator>> {
    PROCESS_ARBITRATOR.get_or_init(|| Mutex::new(Weak::new()))
}

/// Keeps this process's running memory arbitrator eligible for SQL runtime
/// setting updates.
pub struct ProcessArbitratorRegistration {
    installed: Weak<MemArbitrator>,
}

/// Go `globalArbitrator.runtimeHandler`: held by the one runtime tick that
/// runs.
struct RuntimeHandler {
    heap_profiler: Option<super::heap_profile::HeapProfileCollector>,
}

static RUNTIME_HANDLER: Mutex<RuntimeHandler> = Mutex::new(RuntimeHandler { heap_profiler: None });
/// Go `globalArbitrator.runtimeHandler.reset`: the arbitrator was disabled.
static RUNTIME_HANDLER_RESET: AtomicBool = AtomicBool::new(false);

/// Registers the one arbitrator a TiDB server process owns, which writes its
/// heap profiles under `base_dir`.
pub fn install_process_arbitrator(
    arbitrator: &Arc<MemArbitrator>,
    base_dir: &std::path::Path,
) -> ProcessArbitratorRegistration {
    RUNTIME_HANDLER.lock().expect("memory runtime handler lock poisoned").heap_profiler =
        Some(super::heap_profile::HeapProfileCollector::new(base_dir));
    SERVER_MEMORY_LIMIT.store(arbitrator.limit_u64(), SeqCst);
    USING_GLOBAL_MEM_ARBITRATION.store(
        arbitrator.work_mode() != super::ArbitratorWorkMode::Disable,
        SeqCst,
    );
    let installed = Arc::downgrade(arbitrator);
    *process_arbitrator()
        .lock()
        .expect("process memory arbitrator lock poisoned") = installed.clone();
    ProcessArbitratorRegistration { installed }
}

impl Drop for ProcessArbitratorRegistration {
    fn drop(&mut self) {
        let mut current = process_arbitrator()
            .lock()
            .expect("process memory arbitrator lock poisoned");
        if current.ptr_eq(&self.installed) {
            *current = Weak::new();
            USING_GLOBAL_MEM_ARBITRATION.store(false, SeqCst);
            RUNTIME_HANDLER.lock().expect("memory runtime handler lock poisoned").heap_profiler = None;
        }
    }
}

/// Applies one SQL-visible memory setting to the running process authority.
///
/// An absent authority is normal for library-only sessions and is a no-op.
pub fn apply_process_memory_setting(name: &str, value: &str) -> Result<(), String> {
    validate_process_memory_setting(name, value)?;
    if name.eq_ignore_ascii_case("tidb_server_memory_limit_sess_min_size") {
        SERVER_MEMORY_LIMIT_SESS_MIN_SIZE.store(parse_sess_min_size(value)?, SeqCst);
        return Ok(());
    }
    let server_memory_limit = name
        .eq_ignore_ascii_case("tidb_server_memory_limit")
        .then(|| parse_server_memory_limit(value))
        .transpose()?;
    if let Some(limit) = server_memory_limit {
        // Go `SetGlobal`: `ServerMemoryLimitOriginText.Store(str)` then
        // `ServerMemoryLimit.Store(bt)`; the validated value is the
        // normalized text.
        store_text(&SERVER_MEMORY_LIMIT_ORIGIN_TEXT, value);
        SERVER_MEMORY_LIMIT.store(limit, SeqCst);
    }
    // Go `SetGlobalMemArbitratorWorkMode` / `SetGlobalMemArbitratorSoftLimit`
    // store the text before looking for the arbitrator.
    if name.eq_ignore_ascii_case("tidb_mem_arbitrator_mode") {
        store_text(&MEM_ARBITRATOR_WORK_MODE_TEXT, value);
    }
    if name.eq_ignore_ascii_case("tidb_mem_arbitrator_soft_limit") {
        store_text(&MEM_ARBITRATOR_SOFT_LIMIT_TEXT, value);
    }
    let arbitrator = process_arbitrator()
        .lock()
        .expect("process memory arbitrator lock poisoned")
        .upgrade();
    let Some(arbitrator) = arbitrator else {
        return Ok(());
    };
    match name.to_ascii_lowercase().as_str() {
        "tidb_mem_arbitrator_mode" => {
            let mode = parse_work_mode_text(value);
            let disabled = mode == super::ArbitratorWorkMode::Disable;
            if disabled && arbitrator.work_mode() != mode {
                RUNTIME_HANDLER_RESET.store(true, SeqCst);
            }
            arbitrator.set_work_mode(mode);
            USING_GLOBAL_MEM_ARBITRATION.store(!disabled, SeqCst);
        }
        "tidb_mem_arbitrator_soft_limit" => {
            let (bytes, ratio, mode) = parse_soft_limit_text(value);
            arbitrator.set_soft_limit(bytes, ratio, mode);
        }
        "tidb_server_memory_limit" => {
            arbitrator.set_limit(server_memory_limit.expect("parsed above"));
        }
        _ => return Ok(()),
    }
    Ok(())
}

/// Validates a SQL-visible process-memory setting before the sysvar table
/// publishes it. This keeps an invalid value from becoming visible when a
/// server authority is not currently installed (for example in a library
/// session test).
pub fn validate_process_memory_setting(name: &str, value: &str) -> Result<(), String> {
    if name.eq_ignore_ascii_case("tidb_server_memory_limit") {
        parse_server_memory_limit(value)?;
    }
    if name.eq_ignore_ascii_case("tidb_server_memory_limit_sess_min_size") {
        parse_sess_min_size(value)?;
    }
    Ok(())
}

fn parse_sess_min_size(value: &str) -> Result<u64, String> {
    value.parse().map_err(|_| format!("invalid tidb_server_memory_limit_sess_min_size {value:?}"))
}

/// Parses the SQL/config text form of `tidb_server_memory_limit`.
pub fn parse_server_memory_limit(text: &str) -> Result<u64, String> {
    let text = text.trim();
    let total = text
        .ends_with('%')
        .then(mem_total)
        .transpose()
        .map_err(|error| error.to_string())?;
    let parsed = if let Some(percent) = text.strip_suffix('%') {
        let percent = percent
            .parse::<u64>()
            .map_err(|_| format!("invalid tidb_server_memory_limit {text:?}"))?;
        if !(1..100).contains(&percent) {
            return Err(format!("invalid tidb_server_memory_limit {text:?}"));
        }
        total
            .ok_or_else(|| "host memory is required for a percentage limit".to_owned())?
            .saturating_mul(percent)
            / 100
    } else {
        let suffixes = [
            ("KiB", 1_u64 << 10),
            ("MiB", 1_u64 << 20),
            ("GiB", 1_u64 << 30),
            ("TiB", 1_u64 << 40),
            ("KB", 1_u64 << 10),
            ("MB", 1_u64 << 20),
            ("GB", 1_u64 << 30),
            ("TB", 1_u64 << 40),
        ];
        let (digits, scale) = suffixes
            .iter()
            .find_map(|(suffix, scale)| text.strip_suffix(suffix).map(|digits| (digits, *scale)))
            .unwrap_or((text, 1));
        // Go `parseByteSize` shifts the uint64 count, which wraps.
        digits
            .parse::<u64>()
            .ok()
            .map(|value| value.wrapping_mul(scale))
            .ok_or_else(|| format!("invalid tidb_server_memory_limit {text:?}"))?
    };
    // Go `parseMemoryLimit`'s deferred floor: a positive limit below
    // 512MB is raised to it; zero stays zero, Go's unlimited server.
    Ok(if parsed == 0 { 0 } else { parsed.max(512 << 20) })
}

/// One live-heap sample from the running allocator:
/// `(allocated, active, resident)` in bytes.
///
/// Go feeds `HandleRuntimeStats` from `runtime.ReadMemStats`, whose
/// `HeapAlloc` is the live application allocation; the equivalent counters
/// here are jemalloc's. `None` when they cannot be read, where callers use the
/// process RSS.
#[must_use]
pub fn allocator_live_heap_sample() -> Option<(i64, i64, i64)> {
    tidb_allocator_stats::sample()
}

/// The process RSS behind [`read_mem_stats`], refreshed at most every
/// 300 ms: Go's `memory.ReadMemStats` answers its 100 ms callers
/// (`servermemorylimit`, the usage alarm) from a picture it re-reads only
/// every `ReadMemInterval` (300 ms, `pkg/util/memory/memstats.go:28`) instead
/// of the runtime each tick, and `/proc/self/status` is not free for a
/// process with a hundred threads.
fn cached_process_memory_usage(force: bool) -> Option<u64> {
    static CACHE: OnceLock<Mutex<MemInfoCache>> = OnceLock::new();
    let cache = CACHE.get_or_init(|| Mutex::new(MemInfoCache::default()));
    let mut cache = cache
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if !force
        && cache
            .updated_at
            .is_some_and(|updated_at| updated_at.elapsed() < Duration::from_millis(300))
    {
        return Some(cache.value);
    }
    let value = current_process_memory_usage().ok()?;
    cache.value = value;
    cache.updated_at = Some(Instant::now());
    Some(value)
}

/// Go `ReadMemStats`: the process-wide memory picture the memory-limit
/// handle, the usage alarm and the arbitrator runtime tick on.
pub fn read_mem_stats() -> MemStats {
    let mut stats = sample_mem_stats(false);
    // Go: `&runtime.MemStats{HeapInuse: memStats.HeapInuse + injectedSize}`.
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/util/memory/ReadMemStats", |value| {
        stats = MemStats { heap_inuse: stats.heap_inuse + value.int(), ..MemStats::default() };
    });
    stats
}

/// Go `ForceReadMemStats`: refresh the shared process sample at the Domain's
/// memory tick even when another reader sampled within the cache interval.
pub fn force_read_mem_stats() -> MemStats {
    sample_mem_stats(true)
}

fn sample_mem_stats(force: bool) -> MemStats {
    struct MemStatsCache {
        updated_at: Option<Instant>,
        stats: MemStats,
    }
    static STATS_CACHE: OnceLock<Mutex<MemStatsCache>> = OnceLock::new();
    let cache = STATS_CACHE.get_or_init(|| {
        Mutex::new(MemStatsCache {
            updated_at: None,
            stats: MemStats::default(),
        })
    });
    if !force {
        let guard = cache
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if guard
            .updated_at
            .is_some_and(|updated_at| updated_at.elapsed() < Duration::from_millis(300))
        {
            return guard.stats;
        }
    }
    let rss = cached_process_memory_usage(force)
        .and_then(|value| i64::try_from(value).ok())
        .unwrap_or(0);
    let stats = if let Some((allocated, active, resident)) = allocator_live_heap_sample() {
        MemStats {
            heap_alloc: allocated,
            heap_inuse: active,
            total_free: (resident - active).max(0),
            mem_off_heap: (rss - resident).max(0),
            last_gc: 0,
        }
    } else {
        MemStats {
            heap_alloc: rss,
            heap_inuse: rss,
            ..MemStats::default()
        }
    };
    let mut guard = cache
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    guard.stats = stats;
    guard.updated_at = Some(Instant::now());
    stats
}

/// A non-zero value answers [`mem_total`] in place of the host reading.
static MEM_TOTAL_OVERRIDE: AtomicU64 = AtomicU64::new(0);

/// Replaces `memory.MemTotal`'s answer, as Go's tests reassign that package
/// variable; `None` restores the host reading.
pub fn override_mem_total(bytes: Option<u64>) {
    MEM_TOTAL_OVERRIDE.store(bytes.unwrap_or(0), Ordering::Release);
}

/// Go `GetMemTotalIgnoreErr`: the total amount of RAM on this
/// system/container, or `0` when it cannot be read.
#[must_use]
pub fn get_mem_total_ignore_err() -> u64 {
    match mem_total() {
        Ok(mut mem_total) => {
            if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/util/memory/GetMemTotalError")
                .is_some_and(|val| val.as_bool() == Some(true))
            {
                mem_total = 0;
            }
            mem_total
        }
        Err(_) => 0,
    }
}

/// Go `memory.MemTotal` after the startup cgroup/host hook decision.
pub fn mem_total() -> std::io::Result<u64> {
    let overridden = MEM_TOTAL_OVERRIDE.load(Ordering::Acquire);
    if overridden != 0 {
        return Ok(overridden);
    }
    cached_memory_read(
        &MEM_TOTAL_CACHE,
        Duration::from_secs(60),
        effective_memory_limit,
    )
}

/// Go `memory.MemUsed` after the startup cgroup/host hook decision.
pub fn mem_used() -> std::io::Result<u64> {
    cached_memory_read(
        &MEM_USED_CACHE,
        Duration::from_millis(500),
        effective_memory_usage,
    )
}

/// Reports whether the process is using the global memory arbitrator.
pub fn using_global_mem_arbitration() -> bool {
    USING_GLOBAL_MEM_ARBITRATION.load(SeqCst)
}

/// Go `HandleGlobalMemArbitratorRuntime`: refreshes the installed global
/// arbitrator from current process memory, and profiles the heap when the
/// limit is near.
pub fn handle_global_mem_arbitrator_runtime() {
    let Ok(mut handler) = RUNTIME_HANDLER.try_lock() else {
        return;
    };
    if RUNTIME_HANDLER_RESET.swap(false, SeqCst) {
        if let Some(profiler) = &mut handler.heap_profiler {
            profiler.reset_trigger_state();
        }
    }
    let arbitrator = process_arbitrator()
        .lock()
        .expect("process memory arbitrator lock poisoned")
        .upgrade();
    let Some(arbitrator) = arbitrator else {
        return;
    };
    arbitrator.handle_runtime_stats(read_mem_stats());
    if let Some(profiler) = handler.heap_profiler.as_mut().filter(|_| using_global_mem_arbitration()) {
        if profiler.should_check() {
            profiler.try_capture(&arbitrator);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go `InitMemoryHook`: a container uses its cgroup's values whatever the
    /// limit; elsewhere only a limit below the physical memory selects them.
    #[test]
    fn a_container_reads_its_cgroups_memory_whatever_the_limit() {
        let before = super::MEMORY_SOURCE.load(super::Ordering::Acquire);
        let choose = |in_container, cgroup: u64| {
            super::init_memory_hook_with(in_container, || Ok(cgroup), || Ok(100)).unwrap()
        };
        use super::MemorySource::{Cgroup, Host};
        assert_eq!([choose(true, 50), choose(true, 100), choose(true, 0)], [Cgroup, Cgroup, Cgroup]);
        assert_eq!([choose(false, 50), choose(false, 100), choose(false, 0)], [Cgroup, Host, Host]);
        super::MEMORY_SOURCE.store(before, super::Ordering::Release);
    }

    /// Go `TestHandleGlobalMemArbitratorRuntime` through the server's own
    /// tick: memory above 70% of the limit leaves a heap profile, and turning
    /// the arbitrator off and on starts its thresholds again.
    #[test]
    fn a_runtime_tick_near_the_limit_writes_a_heap_profile() {
        use crate::NoRecorder;
        let base = std::env::temp_dir().join(format!("mem-arbitrator-tick-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        // The sample alone: every byte in use is the failpoint's.
        let stats = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/util/memory/ReadMemStats", "return(536870912)");
        let used = read_mem_stats().heap_inuse;
        let arbitrator = crate::MemArbitrator::new(used * 1000 / 750, 1, 3, 0, Box::new(NoRecorder));
        arbitrator.set_work_mode(crate::ArbitratorWorkMode::Standard);
        let registration = install_process_arbitrator(&arbitrator, &base);
        let profiles = || {
            std::fs::read_dir(base.join("heap_profiles")).map_or(0, |entries| {
                entries.filter(|entry| entry.as_ref().unwrap().path().extension().is_some_and(|kind| kind == "pprof")).count()
            })
        };
        handle_global_mem_arbitrator_runtime();
        assert_eq!(profiles(), 1);
        drop(stats);
        for mode in ["disable", "standard"] {
            apply_process_memory_setting("tidb_mem_arbitrator_mode", mode).unwrap();
        }
        assert!(RUNTIME_HANDLER_RESET.load(SeqCst));
        handle_global_mem_arbitrator_runtime();
        assert!(!RUNTIME_HANDLER_RESET.load(SeqCst));
        drop(registration);
        let _ = std::fs::remove_dir_all(&base);
    }
    #[cfg(target_os = "macos")]
    use std::process::Command;

    /// Go `ReadMemStats`'s failpoint: the heap in use plus the injected size,
    /// every other field zero.
    #[test]
    fn read_mem_stats_failpoint_adds_to_the_heap_in_use() {
        let _guard = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/util/memory/ReadMemStats", "return(536870912)");
        let stats = read_mem_stats();
        assert!(stats.heap_inuse >= 536_870_912, "{stats:?}");
        assert_eq!((stats.heap_alloc, stats.total_free, stats.mem_off_heap), (0, 0, 0));
    }

    /// The 100-ms runtime sampler must not spawn a command to read its RSS,
    /// nor the host's memory (gopsutil's cgo Darwin reads are in-process:
    /// `sysctl hw.memsize`, `host_statistics`). Isolate PATH in a child rather
    /// than mutating the test process environment.
    #[cfg(target_os = "macos")]
    #[test]
    fn process_rss_sampling_needs_no_external_command() {
        const CHILD: &str = "TIDB_RSS_NATIVE_TEST_CHILD";
        if std::env::var_os(CHILD).is_some() {
            let total = host_memory_total().expect("native hw.memsize without PATH");
            let used = host_memory_used().expect("native host_statistics without PATH");
            assert!(used > 0 && used <= total, "{used} of {total}");
            let before = current_process_memory_usage().expect("native RSS without PATH");
            assert!(before > 0);
            let resident = vec![0xa5_u8; 16 * 1024 * 1024];
            std::hint::black_box(&resident);
            let after = current_process_memory_usage().expect("RSS after touching pages");
            assert!(
                after >= before + 8 * 1024 * 1024,
                "RSS must measure current resident bytes: {before} -> {after}"
            );
            return;
        }
        let name = std::thread::current().name().expect("named test thread").to_owned();
        let output = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &name, "--nocapture"])
            .env(CHILD, "1")
            .env("PATH", "/nonexistent-tidb-rss-test-path")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success(),
            "child failed: {stdout}{}",
            String::from_utf8_lossy(&output.stderr)
        );
        // A name that selects nothing also exits successfully.
        assert!(stdout.contains("1 passed; 0 failed"), "the child ran no test: {stdout}");
    }

    #[test]
    fn explicit_server_memory_limit_observes_the_source_minimum() {
        assert_eq!(parse_server_memory_limit("1GiB").unwrap(), 1 << 30);
        assert_eq!(parse_server_memory_limit("1").unwrap(), 512 << 20);
        // Go `ServerMemoryLimit` 0: no server memory limit.
        assert_eq!(parse_server_memory_limit("0").unwrap(), 0);
        assert!(parse_server_memory_limit("100%").is_err());
    }
}
