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

//! The coprocessor's log fields and slow-task line (Go `keyField`,
//! `formatRanges`, `formatKeyLocation`, `buildExceedsBoundDiagFields` and
//! `logTimeCopTask`). User keys go out only as `tidb-redact` allows.

use std::fmt::Write;
use std::time::Duration;

use tidb_kv::KvRequestMetadata;
use tidb_log::{Field, Value};
use tidb_proto::errorpb;
use tidb_proto::CoprocessorResponse;
use tikv_client::RegionWithLeader;

use crate::cop_store::{CopBackoffer, NativeCopStore};
use crate::key_ranges::KeyRanges;
use crate::range_diagnostics::{
    first_out_of_bound_key_range_in_location, min_start_and_max_end_key_of_key_ranges,
    range_issues_for_key_ranges, RangeIssueStats,
};
use crate::region_task::RegionTaskEnvelope;

/// Go `maxExceedsBoundRetries`: rebuilds without buckets after a bucket-less
/// task still met "Request range exceeds bound".
pub(super) const MAX_EXCEEDS_BOUND_RETRIES: u32 = 3;

/// Go `keyField`.
pub(crate) fn key_field(name: &'static str, key: &[u8]) -> Field {
    Field::new(name, Value::Str(tidb_redact::key(key).into_owned()))
}

pub(crate) fn uint(name: &'static str, value: u64) -> Field {
    Field::new(name, Value::U64(value))
}

pub(crate) fn int(name: &'static str, value: usize) -> Field {
    Field::new(name, Value::I64(i64::try_from(value).unwrap_or(i64::MAX)))
}

pub(crate) fn text(name: &'static str, value: impl Into<String>) -> Field {
    Field::new(name, Value::Str(value.into()))
}

pub(crate) fn boolean(name: &'static str, value: bool) -> Field {
    Field::new(name, Value::Bool(value))
}

/// Go `zap.Stack("stack")`.
pub(crate) fn stack() -> Field {
    text("stack", std::backtrace::Backtrace::force_capture().to_string())
}

/// Go `formatRanges`: every range of the task, for complete debugging.
pub(crate) fn format_ranges(ranges: &KeyRanges) -> Field {
    let mut object = vec![int("count", ranges.len())];
    if !ranges.is_empty() {
        let need_redact = tidb_redact::need_redact();
        let bound = |name, key: &[u8]| {
            if need_redact {
                text(name, "?")
            } else {
                Field::new(name, Value::Binary(key.to_vec()))
            }
        };
        let ranges = ranges
            .iter()
            .map(|range| {
                Value::Object(vec![
                    bound("start", range.start_key.as_slice()),
                    bound("end", range.end_key.as_slice()),
                ])
            })
            .collect();
        object.push(Field::new("ranges", Value::Array(ranges)));
    }
    Field::new("ranges", Value::Object(object))
}

/// Go `zap.Any(name, rangeIssues)`: a `rangeIssueStats` by its JSON tags,
/// whose zero counts are left out.
pub(crate) fn range_issues_field(name: &'static str, issues: RangeIssueStats) -> Field {
    let counts = [
        ("duplicate", issues.duplicate),
        ("overlap", issues.overlap),
        ("contain", issues.contain),
        ("outOfOrder", issues.out_of_order),
        ("invalidBounds", issues.invalid_bound),
        ("infiniteTail", issues.infinite_tail),
    ];
    let fields: Vec<_> = counts
        .iter()
        .filter(|(_, count)| *count != 0)
        .map(|(name, count)| format!("\"{name}\":{count}"))
        .collect();
    Field::new(name, Value::Reflect(format!("{{{}}}", fields.join(","))))
}

/// Go `formatKeyLocation`.
pub(crate) fn format_key_location(name: &'static str, location: &RegionWithLeader) -> Field {
    let mut object = vec![
        uint("regionID", location.region.id),
        key_field("startKey", &location.region.start_key),
        key_field("endKey", &location.region.end_key),
    ];
    if let Some(buckets) = &location.buckets {
        object.push(int("bucketCount", buckets.keys.len()));
        object.push(Field::new(
            "bucketKeys",
            Value::Array(
                buckets
                    .keys
                    .iter()
                    .map(|key| Value::Str(tidb_redact::key(key).into_owned()))
                    .collect(),
            ),
        ));
    }
    Field::new(name, Value::Object(object))
}

/// Go `redact.RegionError`: the error's proto text, its user keys masked
/// where the log is redacted.
pub(crate) fn region_error_text(error: &errorpb::Error) -> String {
    if !tidb_redact::need_redact() {
        return tikv_client::error::protobuf_text(error);
    }
    fn mask(key: &mut Vec<u8>) {
        if !key.is_empty() {
            *key = b"?".to_vec();
        }
    }
    let mut error = error.clone();
    if !error.message.is_empty() {
        error.message = "?".to_owned();
    }
    if let Some(mismatch) = &mut error.key_not_in_region {
        mask(&mut mismatch.key);
        mask(&mut mismatch.start_key);
        mask(&mut mismatch.end_key);
    }
    if let Some(mismatch) = &mut error.epoch_not_match {
        for region in &mut mismatch.current_regions {
            mask(&mut region.start_key);
            mask(&mut region.end_key);
            if let Some(meta) = &mut region.encryption_meta {
                mask(&mut meta.iv);
            }
        }
    }
    if let Some(mismatch) = &mut error.bucket_version_not_match {
        mismatch.keys.iter_mut().for_each(mask);
    }
    let text = tikv_client::error::protobuf_text(&error);
    if text.is_empty() {
        "?".to_owned()
    } else {
        text
    }
}

/// Go `redact.LockInfo`.
pub(super) fn lock_info_text(lock: &tidb_proto::KvrpcLockInfo) -> String {
    fn mask(lock: &mut tidb_proto::KvrpcLockInfo) {
        lock.primary_lock = b"?".to_vec();
        lock.key = b"?".to_vec();
        for key in &mut lock.secondaries {
            *key = b"?".to_vec();
        }
        lock.shared_lock_infos.iter_mut().for_each(mask);
    }
    if !tidb_redact::need_redact() {
        return tikv_client::error::protobuf_text(lock);
    }
    let mut lock = lock.clone();
    mask(&mut lock);
    tikv_client::error::protobuf_text(&lock)
}

/// The task's region as `(id, conf_ver, version)`.
pub(super) fn region_of(task: &RegionTaskEnvelope) -> (u64, u64, u64) {
    let epoch = task.region_epoch.unwrap_or_default();
    (task.region_id, epoch.conf_ver, epoch.version)
}

/// Go's `region_id:%v, region_ver:%v, store_type:%s, peer_addr:%s` of the
/// backoff reasons and errors a task reports.
pub(super) fn task_text(metadata: &KvRequestMetadata, task: &RegionTaskEnvelope) -> String {
    format!(
        "region_id:{}, region_ver:{}, store_type:{}, peer_addr:{}",
        task.region_id,
        region_of(task).2,
        metadata.store_type.name(),
        task.store_addr
    )
}

fn epoch_of(region: &RegionWithLeader) -> (u64, u64) {
    let epoch = region.region.region_epoch.clone().unwrap_or_default();
    (epoch.version, epoch.conf_ver)
}

/// What PD answers for a region beside what the client had: Go's `pdRegion*`
/// fields, or the error.
fn pd_region_fields(
    fields: &mut Vec<Field>,
    pd: &Result<RegionWithLeader, tikv_client::Error>,
    region: (u64, u64, u64),
    cached: Option<(&[u8], &[u8])>,
) {
    let pd = match pd {
        Ok(pd) => pd,
        Err(error) => {
            fields.push(text("error", error.to_string()));
            return;
        }
    };
    let (version, conf_ver) = epoch_of(pd);
    fields.extend([
        uint("pdRegionVer", version),
        uint("pdRegionConfVer", conf_ver),
        key_field("pdRegionStartKey", &pd.region.start_key),
        key_field("pdRegionEndKey", &pd.region.end_key),
    ]);
    if let Some((start, end)) = cached {
        fields.extend([
            boolean("pdEpochChanged", version != region.2 || conf_ver != region.1),
            boolean("pdBoundaryChanged", pd.region.start_key != start || pd.region.end_key != end),
        ]);
    }
}

/// Go `buildExceedsBoundDiagFields`: what tells why TiKV refused the task's
/// ranges as out of its region's bounds.
pub(super) fn build_exceeds_bound_diag_fields<S: NativeCopStore + ?Sized>(
    store: &S,
    metadata: &KvRequestMetadata,
    kv_context: &tidb_kv::StatementKvContext,
    task: &RegionTaskEnvelope,
    reached_store: bool,
    other_error: &str,
    latest_buckets_version: u64,
) -> Vec<Field> {
    let region = region_of(task);
    let mut fields = vec![
        uint("connID", metadata.connection_id),
        text("connAlias", metadata.connection_alias.clone()),
        uint("txnStartTS", metadata.start_ts),
        uint("regionID", region.0),
        uint("regionVer", region.2),
        uint("regionConfVer", region.1),
        uint("bucketsVer", task.buckets_version),
        uint("latestBucketsVer", latest_buckets_version),
        text("storeType", metadata.store_type.name()),
        text("peerAddr", task.store_addr.as_str()),
        boolean("skipBuckets", task.skip_buckets),
        int("exceedsBoundRetry", task.exceeds_bound_retry as usize),
        int("maxExceedsBoundRetries", MAX_EXCEEDS_BOUND_RETRIES as usize),
        int("rangeCount", task.ranges.len()),
        range_issues_field("rangeIssues", range_issues_for_key_ranges(&task.ranges)),
        text("error", other_error),
    ];
    if let Some((min_start, max_end)) = min_start_and_max_end_key_of_key_ranges(&task.ranges) {
        let first = task.ranges.ref_at(0);
        let last = task.ranges.ref_at(task.ranges.len() - 1);
        fields.extend([
            key_field("minRangeStartKey", min_start.as_bytes()),
            key_field("maxRangeEndKey", max_end.as_bytes()),
            key_field("firstRangeStartKey", first.start_key.as_bytes()),
            key_field("firstRangeEndKey", first.end_key.as_bytes()),
            key_field("lastRangeStartKey", last.start_key.as_bytes()),
            key_field("lastRangeEndKey", last.end_key.as_bytes()),
        ]);
    }
    let built = task
        .build_location
        .as_deref()
        .filter(|(start, end)| !start.is_empty() || !end.is_empty());
    if let Some((start, end)) = built {
        fields.extend([
            key_field("buildLocationStartKey", start),
            key_field("buildLocationEndKey", end),
        ]);
    }
    let changed = |start: &[u8], end: &[u8]| built.map(|(s, e)| s.as_slice() != start || e.as_slice() != end);

    let cached = reached_store.then(|| store.cached_region(region)).flatten();
    let mut diag_start = Vec::new();
    if let Some(cached) = &cached {
        let (start, end) = (&cached.region.start_key, &cached.region.end_key);
        fields.extend([
            key_field("cachedRegionStartKey", start),
            key_field("cachedRegionEndKey", end),
        ]);
        if let Some((index, range, reason)) = first_out_of_bound_key_range_in_location(
            &task.ranges,
            &start.as_slice().into(),
            &end.as_slice().into(),
        ) {
            diag_start = range.start_key.as_bytes().to_vec();
            fields.extend([
                int("outOfBoundRangeIndex", index),
                text("outOfBoundReason", reason.name()),
                key_field("outOfBoundRangeStartKey", range.start_key.as_bytes()),
                key_field("outOfBoundRangeEndKey", range.end_key.as_bytes()),
            ]);
        }
        if let Some(changed) = changed(start, end) {
            fields.push(boolean("buildBoundaryChangedVsCached", changed));
        }
    } else {
        fields.push(boolean("cachedRegionMetaMissing", true));
    }
    if diag_start.is_empty() {
        if let Some(first) = task.ranges.get(0) {
            diag_start = first.start_key.as_bytes().to_vec();
        }
    }
    if !diag_start.is_empty() {
        fields.push(key_field("diagStartKey", &diag_start));
        fields.push(match store.try_locate_key(&diag_start) {
            Some(location) => format_key_location("cacheLocateByDiagStart", &location),
            None => boolean("cacheLocateByDiagStartMissing", true),
        });
    }

    // Best-effort: query PD directly to compare region boundaries with cached
    // info.
    let pd = store.locate_region_by_id_from_pd(region.0, kv_context);
    let bounds = cached
        .as_ref()
        .map(|cached| (cached.region.start_key.as_slice(), cached.region.end_key.as_slice()));
    pd_region_fields(&mut fields, &pd, region, bounds);
    if let Ok(pd) = &pd {
        if let Some(changed) = changed(&pd.region.start_key, &pd.region.end_key) {
            fields.push(boolean("buildBoundaryChangedVsPD", changed));
        }
    }
    fields.extend([format_ranges(&task.ranges), stack()]);
    fields
}

/// Go `validateSkipBucketsLocations`' report of a task built without buckets
/// whose ranges leave its region: a task is one location's ranges.
pub(super) fn log_out_of_bound_location<S: NativeCopStore + ?Sized>(
    store: &S,
    kv_context: &tidb_kv::StatementKvContext,
    (index, count): (usize, usize),
    location: &RegionWithLeader,
    ranges: &KeyRanges,
) {
    let (start, end) = (&location.region.start_key, &location.region.end_key);
    let Some((bad_index, bad, reason)) = first_out_of_bound_key_range_in_location(
        ranges,
        &start.as_slice().into(),
        &end.as_slice().into(),
    ) else {
        return;
    };
    let (version, conf_ver) = epoch_of(location);
    let region = (location.region.id, conf_ver, version);
    let mut fields = vec![
        int("locationIndex", index),
        int("locationCount", count),
        int("locationRangeCount", ranges.len()),
        range_issues_field("locationRangeIssues", range_issues_for_key_ranges(ranges)),
        int("outOfBoundRangeIndex", bad_index),
        text("outOfBoundReason", reason.name()),
        key_field("outOfBoundRangeStartKey", bad.start_key.as_bytes()),
        key_field("outOfBoundRangeEndKey", bad.end_key.as_bytes()),
        uint("regionID", region.0),
        uint("regionVer", version),
        uint("regionConfVer", conf_ver),
        key_field("locationStart", start),
        key_field("locationEnd", end),
        match store.try_locate_key(bad.start_key.as_bytes()) {
            Some(cached) => format_key_location("cacheLocateByBadRangeStart", &cached),
            None => boolean("cacheLocateByBadRangeStartMissing", true),
        },
    ];
    let pd = store.locate_region_by_id_from_pd(region.0, kv_context);
    pd_region_fields(&mut fields, &pd, region, Some((start, end)));
    fields.extend([
        format_key_location("location", location),
        format_ranges(ranges),
        stack(),
    ]);
    tidb_logutil::bg_logger().error(
        "skip-buckets SplitKeyRangesByLocations produced out-of-bound ranges before sending",
        &fields,
    );
}

/// Go `minLogBackoffTime` and `minLogKVProcessTime`.
const MIN_LOG_BACKOFF_TIME_MS: u64 = 100;
const MIN_LOG_KV_PROCESS_TIME_MS: u64 = 100;

/// Go `logTimeCopTask`: the line of a send that took longer than
/// `minLogCopTaskTime`.
pub(super) fn time_cop_task_text(
    cost: Duration,
    start_ts: u64,
    task: &RegionTaskEnvelope,
    stats: Option<&tikv_client::RegionRequestRuntimeStats>,
    backoffer: &CopBackoffer,
    response: &CoprocessorResponse,
) -> String {
    let details_v2 = response.exec_details_v2.as_deref();
    let details = response.exec_details.as_ref();
    let time = details_v2
        .and_then(|details| details.time_detail.as_ref())
        .or_else(|| details.and_then(|details| details.time_detail.as_ref()));
    let kind = if time.is_some_and(|time| time.process_wall_time_ms <= MIN_LOG_KV_PROCESS_TIME_MS) {
        "TIME_COP_WAIT"
    } else {
        "TIME_COP_PROCESS"
    };
    let mut line = format!(
        "[{kind}] resp_time:{} txnStartTS:{start_ts} region_id:{} store_addr:{}",
        tikv_client::logutil::go_duration(cost),
        task.region_id,
        task.store_addr
    );
    if let Some(stats) = stats {
        let _ = write!(line, " stats:{stats}");
    }
    {
        let backoffer = backoffer.try_lock().expect("the task's backoffer is free between sends");
        if backoffer.total_sleep_ms() > MIN_LOG_BACKOFF_TIME_MS {
            let _ = write!(
                line,
                " backoff_ms:{} backoff_types:[{}]",
                backoffer.total_sleep_ms(),
                backoffer.types().join(",")
            );
        }
    }
    if let Some(error) = &response.region_error {
        let _ = write!(line, " region_err:{}", region_error_text(error));
    }
    if let Some(time) = time {
        let _ = write!(
            line,
            " kv_process_ms:{} kv_wait_ms:{} kv_read_ms:{}",
            time.process_wall_time_ms, time.wait_wall_time_ms, time.kv_read_wall_time_ms
        );
    }
    if let Some(scan) = details_v2.and_then(|details| details.scan_detail_v2.as_ref()) {
        let _ = write!(
            line,
            " processed_versions:{} total_versions:{} rocksdb_delete_skipped_count:{} \
             rocksdb_key_skipped_count:{} rocksdb_cache_hit_count:{} rocksdb_read_count:{} \
             rocksdb_read_byte:{}",
            scan.processed_versions,
            scan.total_versions,
            scan.rocksdb_delete_skipped_count,
            scan.rocksdb_key_skipped_count,
            scan.rocksdb_block_cache_hit_count,
            scan.rocksdb_block_read_count,
            scan.rocksdb_block_read_byte
        );
    } else if let Some(scan) = details.and_then(|details| details.scan_detail.as_ref()) {
        for (family, info) in [("write", &scan.write), ("data", &scan.data), ("lock", &scan.lock)] {
            if let Some(info) = info {
                let _ = write!(
                    line,
                    " scan_total_{family}:{} scan_processed_{family}:{}",
                    info.total, info.processed
                );
            }
        }
    }
    line
}
