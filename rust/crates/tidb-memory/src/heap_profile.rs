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

//! Go `heap_profile.go`: heap profiles written while the memory in use nears
//! the limit the global memory arbitrator keeps.

use std::collections::HashMap;
use std::io::Write as _;
use std::path::{Path, PathBuf};

use chrono::{DateTime, FixedOffset, SecondsFormat, TimeDelta};

use crate::arbitrator_utils::{calc_ratio, multi_ratio};
use crate::{ArbitratorWorkMode, MemArbitrator};

const HEAP_PROFILE_EMERGENCY_THRESHOLD: i32 = 95;
const HEAP_PROFILE_RESET_MILLI: i64 = 650;
const HEAP_PROFILE_CUTOFF_MILLI: i64 = 900;
const HEAP_PROFILE_MIN_INTERVAL: TimeDelta = TimeDelta::minutes(1);
const HEAP_PROFILE_EMERGENCY_INTERVAL: TimeDelta = TimeDelta::seconds(30);
const HEAP_PROFILE_CHECK_INTERVAL: TimeDelta = TimeDelta::seconds(1);
const HEAP_PROFILE_MAX_GROUPS: usize = 10;
const HEAP_PROFILE_DIR_NAME: &str = "heap_profiles";
/// Go `heapProfileTimestampLayout`, `2006-01-02T15-04-05Z0700`, without its
/// zone ([`format_timestamp`]).
const HEAP_PROFILE_TIMESTAMP_LAYOUT: &str = "%Y-%m-%dT%H-%M-%S";
const HEAP_PROFILE_METADATA_SUFFIX: &str = ".meta.json";

/// Go `heapProfileLevels`: the used share of the limit, in per-mille and in
/// percent.
const HEAP_PROFILE_LEVELS: [(i64, i32); 3] = [(700, 70), (800, 80), (850, 85)];

/// Go `heapProfileTriggerState`.
#[derive(Debug, Default, PartialEq)]
struct TriggerState {
    last_capture_at: Option<DateTime<FixedOffset>>,
    emergency_last_capture_at: Option<DateTime<FixedOffset>>,
    last_limit: i64,
    last_capture_threshold: i32,
    /// One bit for each of [`HEAP_PROFILE_LEVELS`].
    attempted: u32,
    closed: bool,
}

/// Go `heapProfileMetadataState`.
#[derive(serde::Serialize)]
struct MetadataState {
    heap_alloc_bytes: i64,
    heap_inuse_bytes: i64,
    mem_inuse_bytes: i64,
    quota_alloc_bytes: i64,
    out_of_control_bytes: i64,
    limit_bytes: i64,
}

/// Go `heapProfileMetadata`.
#[derive(serde::Serialize)]
struct Metadata {
    start_time: String,
    version: i32,
    threshold_pct: i32,
    duration_ms: i64,
    state: MetadataState,
}

/// Go `MemArbitrator.heapProfileSnapshot`.
fn heap_profile_snapshot(m: &MemArbitrator) -> MetadataState {
    use std::sync::atomic::Ordering::SeqCst;
    MetadataState {
        heap_alloc_bytes: m.hc_heap_alloc.load(SeqCst),
        heap_inuse_bytes: m.hc_heap_inuse.load(SeqCst),
        mem_inuse_bytes: m.hc_mem_inuse.load(SeqCst),
        quota_alloc_bytes: m.allocated(),
        out_of_control_bytes: m.out_of_control(),
        limit_bytes: m.limit(),
    }
}

/// Go `heapProfileCollector`.
pub(crate) struct HeapProfileCollector {
    last_check_at: Option<DateTime<FixedOffset>>,
    now: Box<dyn Fn() -> DateTime<FixedOffset> + Send>,
    write_profile: Box<dyn FnMut(&Path) -> std::io::Result<()> + Send>,
    dir: PathBuf,
    trigger: TriggerState,
}

impl HeapProfileCollector {
    /// Go `newHeapProfileCollector` for the arbitrator's `base_dir`.
    pub(crate) fn new(base_dir: &Path) -> Self {
        let collector = Self {
            last_check_at: None,
            now: Box::new(|| chrono::Local::now().fixed_offset()),
            write_profile: Box::new(tidb_allocator_stats::dump),
            dir: base_dir.join(HEAP_PROFILE_DIR_NAME),
            trigger: TriggerState::default(),
        };
        collector.enforce_retention();
        collector
    }

    /// Go `resetTriggerState`.
    pub(crate) fn reset_trigger_state(&mut self) {
        self.trigger = TriggerState::default();
        self.last_check_at = None;
    }

    /// Go `shouldCheck`.
    pub(crate) fn should_check(&mut self) -> bool {
        let now = (self.now)();
        if self.last_check_at.is_some_and(|last| now - last < HEAP_PROFILE_CHECK_INTERVAL) {
            return false;
        }
        self.last_check_at = Some(now);
        true
    }

    /// Go `tryCapture`.
    pub(crate) fn try_capture(&mut self, m: &MemArbitrator) {
        let snapshot = heap_profile_snapshot(m);
        if snapshot.limit_bytes <= 0 {
            return;
        }
        let current_ratio = calc_ratio(snapshot.mem_inuse_bytes, snapshot.limit_bytes);
        let limit_changed = self.trigger.last_limit != snapshot.limit_bytes;
        self.trigger.last_limit = snapshot.limit_bytes;
        if limit_changed || current_ratio < HEAP_PROFILE_RESET_MILLI {
            self.trigger.attempted = 0;
            self.trigger.emergency_last_capture_at = None;
            self.trigger.closed = false;
        }
        if current_ratio < HEAP_PROFILE_RESET_MILLI {
            return;
        }

        // A zero quota allocation with non-zero out-of-control memory is the
        // diagnostic blind spot of the memory arbitrator. Capture an
        // emergency heap profile periodically in this state even though the
        // threshold-based collector has already entered its safety cutoff.
        let now = (self.now)();
        if m.at_oom_risk()
            && m.allocated() == 0
            && m.out_of_control() > 0
            && self.trigger.emergency_last_capture_at.is_none_or(|last| now - last >= HEAP_PROFILE_EMERGENCY_INTERVAL)
        {
            self.trigger.emergency_last_capture_at = Some(now);
            self.capture(m, HEAP_PROFILE_EMERGENCY_THRESHOLD);
        }

        self.trigger.closed |= current_ratio >= HEAP_PROFILE_CUTOFF_MILLI;
        if self.trigger.closed {
            return;
        }
        let (mut highest, mut reached) = (None, 0);
        for (i, (ratio_milli, threshold)) in HEAP_PROFILE_LEVELS.into_iter().enumerate() {
            if current_ratio >= ratio_milli {
                reached |= 1 << i;
                if self.trigger.attempted & (1 << i) == 0 {
                    highest = Some(threshold);
                }
            }
        }
        let Some(threshold) = highest else {
            return;
        };
        if threshold <= self.trigger.last_capture_threshold
            && self.trigger.last_capture_at.is_some_and(|last| now - last < HEAP_PROFILE_MIN_INTERVAL)
        {
            return;
        }
        if self.capture(m, threshold) {
            self.trigger.attempted |= reached;
        }
    }

    /// Go `capture`: true once the profile's write ran, even if the profile
    /// cannot be kept afterward.
    fn capture(&mut self, m: &MemArbitrator, threshold: i32) -> bool {
        let state = heap_profile_snapshot(m);
        if m.work_mode() == ArbitratorWorkMode::Disable || state.limit_bytes <= 0 {
            return false;
        }
        if threshold != HEAP_PROFILE_EMERGENCY_THRESHOLD
            && (m.at_mem_risk() || state.mem_inuse_bytes >= multi_ratio(state.limit_bytes, HEAP_PROFILE_CUTOFF_MILLI))
        {
            return false;
        }

        // The attempt counts before the file is made, so that a failure does
        // not run again on every runtime tick.
        let start_time = (self.now)();
        self.trigger.last_capture_at = Some(start_time);
        self.trigger.last_capture_threshold = threshold;
        let Ok(temporary) = create_private_dir(&self.dir).and_then(|()| TemporaryFile::create(&self.dir, "heap-profile"))
        else {
            return false;
        };
        let base = format!("{}.{threshold}pct", format_timestamp(&start_time));
        if (self.write_profile)(&temporary.path).is_err() || temporary.keep_as(&format!("{base}.pprof")).is_err() {
            return true;
        }
        let metadata = Metadata {
            start_time: start_time.to_rfc3339_opts(SecondsFormat::Secs, true),
            version: 1,
            threshold_pct: threshold,
            duration_ms: ((self.now)() - start_time).num_milliseconds(),
            state,
        };
        let _ = self.write_metadata_atomically(&format!("{base}{HEAP_PROFILE_METADATA_SUFFIX}"), &metadata);
        self.enforce_retention();
        true
    }

    /// Go `writeMetadataAtomically`.
    fn write_metadata_atomically(&self, name: &str, metadata: &Metadata) -> std::io::Result<()> {
        let mut temporary = TemporaryFile::create(&self.dir, "heap-metadata")?;
        let mut text = serde_json::to_vec_pretty(metadata)?;
        text.push(b'\n');
        temporary.file.write_all(&text)?;
        temporary.keep_as(name)
    }

    /// Go `enforceRetention`: the newest [`HEAP_PROFILE_MAX_GROUPS`] profiles
    /// stay, each with its metadata; every file this collector did not write
    /// stays too.
    fn enforce_retention(&self) {
        let Ok(entries) = std::fs::read_dir(&self.dir) else {
            return;
        };
        // By base name: the capture time, whether the profile is there, and
        // the group's files.
        let mut groups: HashMap<String, (DateTime<FixedOffset>, bool, Vec<PathBuf>)> = HashMap::new();
        for entry in entries.flatten() {
            if entry.file_type().is_ok_and(|kind| kind.is_dir()) {
                continue;
            }
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            if is_heap_profile_temp(name) {
                let _ = std::fs::remove_file(entry.path());
            } else if let Some((base, capture_time, is_profile)) = parse_heap_profile_file_name(name) {
                let group = groups.entry(base.to_owned()).or_insert_with(|| (capture_time, false, Vec::new()));
                group.1 |= is_profile;
                group.2.push(entry.path());
            }
        }
        let (mut profiles, orphans): (Vec<_>, Vec<_>) = groups.into_iter().partition(|(_, group)| group.1);
        profiles.sort_by(|a, b| (a.1 .0, &a.0).cmp(&(b.1 .0, &b.0)));
        let excess = profiles.len().saturating_sub(HEAP_PROFILE_MAX_GROUPS);
        for (_, (_, _, paths)) in orphans.into_iter().chain(profiles.drain(..excess)) {
            for path in paths {
                let _ = std::fs::remove_file(path);
            }
        }
    }
}

/// Go `os.MkdirAll(dir, 0750)`.
fn create_private_dir(dir: &Path) -> std::io::Result<()> {
    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o750);
    builder.create(dir)
}

/// Go `os.CreateTemp` with mode 0600, removed unless it is kept.
struct TemporaryFile {
    file: std::fs::File,
    path: PathBuf,
}

impl TemporaryFile {
    fn create(dir: &Path, kind: &str) -> std::io::Result<Self> {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let id = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let path = dir.join(format!(".{kind}.{}-{id}.tmp", std::process::id()));
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        Ok(Self { file: options.open(&path)?, path })
    }

    fn keep_as(self, name: &str) -> std::io::Result<()> {
        std::fs::rename(&self.path, self.path.with_file_name(name))
    }
}

impl Drop for TemporaryFile {
    fn drop(&mut self) {
        // Nothing is left at the path once the file is renamed.
        let _ = std::fs::remove_file(&self.path);
    }
}

/// `time` in Go's `heapProfileTimestampLayout`.
fn format_timestamp(time: &DateTime<FixedOffset>) -> String {
    let zone = if time.offset().local_minus_utc() == 0 { "Z".to_owned() } else { time.format("%z").to_string() };
    format!("{}{zone}", time.format(HEAP_PROFILE_TIMESTAMP_LAYOUT))
}

/// Go `isHeapProfileTemp`.
fn is_heap_profile_temp(name: &str) -> bool {
    (name.starts_with(".heap-profile.") || name.starts_with(".heap-metadata.")) && name.ends_with(".tmp")
}

/// Go `parseHeapProfileFileName`: the group's base name, its capture time and
/// whether the file is the profile.
fn parse_heap_profile_file_name(name: &str) -> Option<(&str, DateTime<FixedOffset>, bool)> {
    let (base, is_profile) = match name.strip_suffix(".pprof") {
        Some(base) => (base, true),
        None => (name.strip_suffix(HEAP_PROFILE_METADATA_SUFFIX)?, false),
    };
    let (timestamp, threshold) = base.rsplit_once('.')?;
    let threshold = threshold.strip_suffix("pct")?;
    std::iter::once(HEAP_PROFILE_EMERGENCY_THRESHOLD)
        .chain(HEAP_PROFILE_LEVELS.map(|(_, level)| level))
        .find(|level| level.to_string() == threshold)?;
    let with_zone = match timestamp.strip_suffix('Z') {
        Some(utc) => format!("{utc}+0000"),
        None => timestamp.to_owned(),
    };
    let time = DateTime::parse_from_str(&with_zone, &format!("{HEAP_PROFILE_TIMESTAMP_LAYOUT}%z")).ok()?;
    Some((base, time, is_profile))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{MemStats, RecordMemState, RuntimeMemStateV1};
    use std::sync::atomic::Ordering::SeqCst;
    use std::sync::{Arc, Mutex};

    struct NoRecorder;

    impl RecordMemState for NoRecorder {
        fn load(&self) -> Result<Option<RuntimeMemStateV1>, String> {
            Ok(None)
        }

        fn store(&self, _: &RuntimeMemStateV1) -> Result<(), String> {
            Ok(())
        }
    }

    /// Go `heapProfileTestEnv`, whose profiles go to `heap_profiles` under a
    /// new directory.
    struct Env {
        now: Arc<Mutex<DateTime<FixedOffset>>>,
        /// How often a profile was written, and whether that fails.
        writes: Arc<Mutex<(usize, bool)>>,
        m: Arc<MemArbitrator>,
        p: HeapProfileCollector,
        base: PathBuf,
    }

    fn start() -> DateTime<FixedOffset> {
        DateTime::parse_from_rfc3339("2026-08-14T10:00:00+08:00").unwrap()
    }

    fn arbitrator() -> Arc<MemArbitrator> {
        let m = MemArbitrator::new(1000, 1, 3, 0, Box::new(NoRecorder));
        m.set_work_mode(ArbitratorWorkMode::Standard);
        m
    }

    impl Env {
        fn new(name: &str) -> Self {
            let base = std::env::temp_dir().join(format!("heap-profile-{name}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&base);
            std::fs::create_dir_all(&base).unwrap();
            let (now, writes) = (Arc::new(Mutex::new(start())), Arc::new(Mutex::new((0, false))));
            let mut p = HeapProfileCollector::new(&base);
            let clock = Arc::clone(&now);
            p.now = Box::new(move || *clock.lock().unwrap());
            let written = Arc::clone(&writes);
            p.write_profile = Box::new(move |path| {
                let mut written = written.lock().unwrap();
                written.0 += 1;
                if written.1 {
                    return Err(std::io::ErrorKind::BrokenPipe.into());
                }
                std::fs::write(path, "profile")
            });
            Self { now, writes, m: arbitrator(), p, base }
        }

        fn use_memory(&self, value: i64) {
            self.m.set_runtime_mem_stats(MemStats { heap_alloc: value, heap_inuse: value, ..MemStats::default() });
        }

        /// Captures at `value` in use, `seconds` after the start.
        fn capture_at(&mut self, seconds: i64, value: i64) -> usize {
            *self.now.lock().unwrap() = start() + TimeDelta::seconds(seconds);
            self.use_memory(value);
            self.p.try_capture(&self.m);
            self.writes.lock().unwrap().0
        }

        fn names(&self) -> Vec<String> {
            let mut names: Vec<_> = std::fs::read_dir(&self.p.dir)
                .map(|entries| entries.map(|entry| entry.unwrap().file_name().into_string().unwrap()).collect())
                .unwrap_or_default();
            names.sort();
            names
        }

        fn has(&self, name: &str) -> bool {
            self.names().iter().any(|found| found == name)
        }
    }

    impl Drop for Env {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.base);
        }
    }

    /// Go `TestHeapProfileTriggerState`, "capture reached thresholds and
    /// reset", "capture highest reached threshold" and "enforce cooldown".
    #[test]
    fn heap_profile_trigger_state() {
        let mut e = Env::new("reached");
        assert_eq!(e.capture_at(0, 600), 0);
        assert_eq!(e.capture_at(60, 720), 1);
        assert_eq!(e.capture_at(70, 820), 2);
        assert_eq!(e.capture_at(80, 870), 3);
        for name in ["10-01-00+0800.70pct", "10-01-10+0800.80pct", "10-01-20+0800.85pct"] {
            assert!(e.has(&format!("2026-08-14T{name}.pprof")), "{:?}", e.names());
        }
        assert_eq!(e.capture_at(240, 760), 3);
        assert_eq!(e.capture_at(300, 640), 3);
        assert_eq!(e.capture_at(360, 740), 4);

        let mut e = Env::new("highest");
        assert_eq!(e.capture_at(0, 870), 1);
        assert_eq!(e.names(), ["2026-08-14T10-00-00+0800.85pct.meta.json", "2026-08-14T10-00-00+0800.85pct.pprof"]);

        let mut e = Env::new("cooldown");
        for (seconds, value, writes) in
            [(0, 720, 1), (10, 640, 1), (20, 720, 1), (30, 870, 2), (40, 640, 2), (50, 870, 2), (80, 720, 2), (91, 720, 3)]
        {
            assert_eq!(e.capture_at(seconds, value), writes, "{seconds} s");
        }
    }

    /// Go `TestHeapProfileTriggerState`, "retry after memory risk", "retry
    /// setup failure after cooldown", "consume threshold after write starts"
    /// and "higher threshold bypasses cooldown".
    #[test]
    fn heap_profile_retries() {
        let mut e = Env::new("risk");
        e.m.hc_mem_risk_start_unix_milli.store(1, SeqCst);
        assert_eq!((e.capture_at(0, 700), e.p.trigger.attempted), (0, 0));
        e.m.hc_mem_risk_start_unix_milli.store(0, SeqCst);
        assert_eq!((e.capture_at(0, 700), e.p.trigger.attempted), (1, 0b001));

        for (retry_at, value, attempted) in [(60, 700, 0b001), (1, 800, 0b011)] {
            let mut e = Env::new(&format!("setup-{retry_at}"));
            std::fs::write(&e.p.dir, "not a directory").unwrap();
            assert_eq!((e.capture_at(0, 700), e.p.trigger.attempted), (0, 0));
            assert_eq!((e.p.trigger.last_capture_at, e.p.trigger.last_capture_threshold), (Some(start()), 70));
            std::fs::remove_file(&e.p.dir).unwrap();
            assert_eq!(e.capture_at(0, 700), 0);
            assert_eq!((e.capture_at(retry_at, value), e.p.trigger.attempted), (1, attempted));
        }

        let mut e = Env::new("write");
        e.writes.lock().unwrap().1 = true;
        e.capture_at(0, 700);
        assert_eq!((e.capture_at(0, 700), e.p.trigger.attempted), (1, 0b001));
        assert!(e.names().is_empty());
    }

    /// Go `TestHeapProfileTriggerState`, "emergency capture periodically",
    /// and `TestHeapProfileCaptureFailureAndSkip`.
    #[test]
    fn heap_profile_emergency_and_skips() {
        let mut e = Env::new("emergency");
        let risk = |e: &Env| {
            e.use_memory(950);
            e.m.avoid_size.store(1, SeqCst);
            e.m.hc_mem_risk.lock().unwrap().oom_risk = true;
        };
        risk(&e);
        for (seconds, writes) in [(0, 1), (29, 1), (30, 2)] {
            *e.now.lock().unwrap() = start() + TimeDelta::seconds(seconds);
            e.p.try_capture(&e.m);
            assert_eq!(e.writes.lock().unwrap().0, writes, "{seconds} s");
        }
        assert!(e.has("2026-08-14T10-00-30+0800.95pct.pprof"));

        let mut e = Env::new("disabled");
        e.m.set_work_mode(ArbitratorWorkMode::Disable);
        e.use_memory(700);
        assert!(!e.p.capture(&e.m, 70));
        risk(&e);
        e.p.try_capture(&e.m);
        assert_eq!(e.writes.lock().unwrap().0, 0);

        let mut e = Env::new("cutoff");
        e.use_memory(900);
        assert!(!e.p.capture(&e.m, 70));
    }

    /// Go `TestHeapProfileTriggerCutoffAndLimitChange`.
    #[test]
    fn heap_profile_cutoff_and_limit_change() {
        let mut e = Env::new("limit");
        assert_eq!(e.capture_at(0, 910), 0);
        assert_eq!(e.capture_at(0, 820), 0);
        assert_eq!(e.capture_at(0, 640), 0);
        assert_eq!(e.capture_at(0, 700), 1);
        e.m.set_limit(2000);
        assert_eq!(e.capture_at(60, 1400), 2);
    }

    /// Go `TestHeapProfileCaptureMetadata`.
    #[test]
    fn heap_profile_metadata() {
        let mut e = Env::new("metadata");
        e.use_memory(700);
        e.m.avoid_size.store(123, SeqCst);
        assert!(e.p.capture(&e.m, 70));
        let profile = e.p.dir.join("2026-08-14T10-00-00+0800.70pct.pprof");
        assert_eq!(std::fs::read(&profile).unwrap(), b"profile");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            assert_eq!(std::fs::metadata(&profile).unwrap().permissions().mode() & 0o777, 0o600);
        }
        assert_eq!(
            std::fs::read_to_string(e.p.dir.join("2026-08-14T10-00-00+0800.70pct.meta.json")).unwrap(),
            r#"{
  "start_time": "2026-08-14T10:00:00+08:00",
  "version": 1,
  "threshold_pct": 70,
  "duration_ms": 0,
  "state": {
    "heap_alloc_bytes": 700,
    "heap_inuse_bytes": 700,
    "mem_inuse_bytes": 700,
    "quota_alloc_bytes": 0,
    "out_of_control_bytes": 123,
    "limit_bytes": 1000
  }
}
"#
        );
    }

    /// Go `TestHeapProfileRetention`.
    #[test]
    fn heap_profile_retention() {
        let e = Env::new("retention");
        std::fs::create_dir_all(&e.p.dir).unwrap();
        let put = |name: &str| std::fs::write(e.p.dir.join(name), "x").unwrap();
        let base = |i: usize| format!("{}.70pct", format_timestamp(&(start() + TimeDelta::minutes(i as i64))));
        let count = HEAP_PROFILE_MAX_GROUPS + 2;
        for i in 0..count {
            put(&format!("{}.pprof", base(i)));
            put(&format!("{}.meta.json", base(i)));
        }
        let orphan = format!("{}.meta.json", base(count));
        put(&orphan);
        let others = [
            "heap-manual.pprof",
            "2026-08-14T10-00-00+0800.70pct.json",
            "2026-08-14T10-00-00+0800.90pct.pprof",
            "2026-08-14T10-00-00+0800-70pct.pprof",
        ];
        others.iter().for_each(|name| put(name));
        put(".heap-profile.stale.tmp");
        e.p.enforce_retention();
        for i in 0..count {
            assert_eq!(e.has(&format!("{}.pprof", base(i))), i >= 2, "{i}");
            assert_eq!(e.has(&format!("{}.meta.json", base(i))), i >= 2, "{i}");
        }
        assert!(!e.has(&orphan) && others.iter().all(|name| e.has(name)), "{:?}", e.names());
        assert!(e.names().iter().all(|name| !name.ends_with(".tmp")));

        let (base, time, is_profile) = parse_heap_profile_file_name("2026-08-14T10-00-00-0700.85pct.meta.json").unwrap();
        assert_eq!((base, is_profile), ("2026-08-14T10-00-00-0700.85pct", false));
        assert_eq!(time.offset().local_minus_utc(), -7 * 60 * 60);
        assert!(parse_heap_profile_file_name("2026-08-14T10-00-00Z.95pct.pprof").is_some_and(|(_, _, profile)| profile));
    }

    /// Go `shouldCheck`, `resetTriggerState` and the real profile writer.
    #[test]
    fn heap_profile_checks_once_a_second() {
        let mut e = Env::new("check");
        assert!(e.p.should_check() && !e.p.should_check());
        *e.now.lock().unwrap() += TimeDelta::seconds(1);
        assert!(e.p.should_check());
        e.capture_at(1, 870);
        e.p.reset_trigger_state();
        assert_eq!(e.p.trigger, TriggerState::default());
        assert!(e.p.should_check());
    }
}
