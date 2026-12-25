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

//! Go `adapter.go`: the live bridge from the TiKV client's trace hooks to
//! TiDB's trace-event recorder.

use std::sync::Arc;
use std::time::Duration;
use tidb_log::{Field, Value};
use tikv_client::trace::{self as client_trace, Category, TraceControlFlags, TraceField};

use super::{
    check_flight_recorder_dump_trigger, flight_recorder_started, get_flight_recorder, is_enabled, trace_event,
    DumpTriggerConfig, Trace, TraceCategory,
};
use tidb_tracing::{self as tracing, Sink, TraceContext};

/// Go `RegisterWithClientGo`: install TiDB's three handlers in the real TiKV
/// client trace package.
pub fn register_with_client_go() {
    client_trace::set_trace_event_handler(Some(Arc::new(handle_client_go_trace_event)));
    client_trace::set_category_enabled_handler(Some(Arc::new(
        handle_client_go_is_category_enabled,
    )));
    client_trace::set_trace_control_extractor(Some(Arc::new(trace_control_of_send)));
}

/// Go `tracing.WithFlightRecorder` on a client context: Go has one ctx, on
/// which the statement and its requests find the same [`Trace`].
#[must_use]
pub fn with_flight_recorder(context: &client_trace::TraceContext, trace: Arc<Trace>) -> client_trace::TraceContext {
    context.with_value::<Trace, _>(trace)
}

/// Go's `trace := traceevent.NewTrace()` with
/// `tracing.WithFlightRecorder(ctx, trace)`, for work no session's statement
/// started.
#[must_use]
pub fn recorded_context(context: &client_trace::TraceContext) -> client_trace::TraceContext {
    with_flight_recorder(context, Arc::new(Trace::new()))
}

/// One round of `work` under `context`, then Go's `trace.DiscardOrFlush(ctx)`.
pub fn run_recorded<R>(context: &client_trace::TraceContext, work: impl FnOnce() -> R) -> R {
    // Go defers the flush, so it also follows a panic.
    struct Flush<'a>(&'a client_trace::TraceContext);
    impl Drop for Flush<'_> {
        fn drop(&mut self) {
            discard_or_flush_client(self.0);
        }
    }
    let _flush = Flush(context);
    client_trace::with_trace_context_blocking(context.clone(), work)
}

/// The [`Trace`] `context` carries.
#[must_use]
pub fn client_trace(context: &client_trace::TraceContext) -> Option<&Arc<Trace>> {
    context.value::<Trace, Arc<Trace>>()
}

/// [`trace_event`] under a client context.
pub fn trace_client_event(context: &client_trace::TraceContext, category: TraceCategory, name: &str, fields: Vec<Field>) {
    if is_enabled(category) {
        trace_event(&local_context(context), category, name, fields);
    }
}

/// [`check_flight_recorder_dump_trigger`] under a client context.
pub fn check_client_dump_trigger(
    context: &client_trace::TraceContext,
    trigger_name: &str,
    check: impl Fn(Option<&DumpTriggerConfig>) -> bool,
) {
    if flight_recorder_started() {
        check_flight_recorder_dump_trigger(&local_context(context), trigger_name, check);
    }
}

/// [`super::generate_trace_id`] under a client context, in one allocation the
/// statement's requests share.
#[must_use]
pub fn generate_client_trace_id(context: &client_trace::TraceContext, start_ts: u64, stmt_count: u64) -> bytes::Bytes {
    let trace = client_trace(context).map(Arc::as_ref);
    bytes::Bytes::from_owner(super::trace_id_of(trace, start_ts, stmt_count))
}

/// [`Trace::discard_or_flush`] of the trace `context` carries.
pub fn discard_or_flush_client(context: &client_trace::TraceContext) {
    if let Some(trace) = client_trace(context) {
        let local = flight_recorder_started().then(|| local_context(context));
        trace.discard_or_flush(local.as_ref());
    }
}

fn local_context(context: &client_trace::TraceContext) -> TraceContext {
    let mut local = TraceContext::background();
    if let Some(trace_id) = context.trace_id() {
        local = local.with_trace_id(trace_id);
    }
    if let Some(trace) = context.value::<Trace, Arc<Trace>>() {
        local = local.with_flight_recorder(Arc::clone(trace) as Arc<dyn Sink>);
    }
    if let Some(source) = context.source_stmt() {
        local = local.context_with_trace_info(Some(Arc::new(tidb_tracing::TraceInfo {
            session_alias: source.session_alias.clone(),
            trace_id: Vec::new(),
            connection_id: source.connection_id,
        })));
    }
    local
}

/// The client's `TraceField` carries its value as a type-erased
/// `Arc<dyn Any + Send + Sync>` (no more `IntoTraceValue`/`TraceValue`
/// encoding), so the only way to recover it is a downcast against a type
/// this handler already knows. This covers every scalar the client's own
/// call sites pass through `TraceField::new` (its old `IntoTraceValue`
/// impls, plus the `&'static str` literals it still uses directly, e.g. its
/// own doctest).
///
/// `region_cache.rs`'s batch fields (`ranges`, `cachedRegions`,
/// `uncachedRanges`, `regions`, `locations`) pass one of exactly two
/// concrete collection types; downcasting against those recovers the same
/// `{count, ranges/regions/locations: [...]}` shape and key redaction Go's
/// own `encodeRangeArray`/`formatRegionSliceField`/`formatKeyLocationsField`
/// (`internal/locate/region_cache.go`) produce for them, keyed off the same
/// process-wide `redact.NeedRedact()` gate.
///
/// A field whose concrete type is none of these has no structured
/// representation left to recover, so this keeps the field's NAME for
/// correlation and marks its value unavailable rather than guessing at an
/// internal type this crate has no business depending on.
pub(crate) fn field_value(field: &TraceField) -> Value {
    if let Some(ranges) = field.value::<Vec<tikv_client::proto::pdpb::KeyRange>>() {
        let redact = tikv_client::redact::need_redact();
        return Value::Object(vec![
            Field::new("count", Value::U64(ranges.len() as u64)),
            Field::new(
                "ranges",
                Value::Array(
                    ranges
                        .iter()
                        .map(|range| {
                            Value::Object(vec![
                                Field::new("start", redacted_key(&range.start_key, redact)),
                                Field::new("end", redacted_key(&range.end_key, redact)),
                            ])
                        })
                        .collect(),
                ),
            ),
        ]);
    }
    if let Some(regions) = field.value::<Vec<tikv_client::RegionWithLeader>>() {
        let redact = tikv_client::redact::need_redact();
        // Go's `formatKeyLocationsField` nests its array under "locations";
        // every other caller (`formatRegionSliceField`) nests it under
        // "regions" regardless of the field's own outer name (e.g.
        // `cachedRegions`).
        let inner_key = if field.name == "locations" {
            "locations"
        } else {
            "regions"
        };
        return Value::Object(vec![
            Field::new("count", Value::U64(regions.len() as u64)),
            Field::new(
                inner_key,
                Value::Array(
                    regions
                        .iter()
                        .map(|region| {
                            let epoch = region.region.region_epoch.as_ref();
                            Value::Object(vec![
                                Field::new("regionID", Value::U64(region.region.id)),
                                Field::new(
                                    "confVer",
                                    Value::U64(
                                        epoch.map(|epoch| epoch.conf_ver).unwrap_or_default(),
                                    ),
                                ),
                                Field::new(
                                    "version",
                                    Value::U64(
                                        epoch.map(|epoch| epoch.version).unwrap_or_default(),
                                    ),
                                ),
                                Field::new(
                                    "startKey",
                                    redacted_key(&region.region.start_key, redact),
                                ),
                                Field::new("endKey", redacted_key(&region.region.end_key, redact)),
                            ])
                        })
                        .collect(),
                ),
            ),
        ]);
    }
    if let Some(value) = field.value::<String>() {
        return Value::Str(value.clone());
    }
    if let Some(value) = field.value::<&'static str>() {
        return Value::Str((*value).to_owned());
    }
    if let Some(value) = field.value::<bool>() {
        return Value::Bool(*value);
    }
    if let Some(value) = field.value::<Duration>() {
        return Value::Duration(value.as_nanos() as i64);
    }
    if let Some(value) = field.value::<i64>() {
        return Value::I64(*value);
    }
    if let Some(value) = field.value::<u64>() {
        return Value::U64(*value);
    }
    if let Some(value) = field.value::<i32>() {
        return Value::I64(i64::from(*value));
    }
    if let Some(value) = field.value::<u32>() {
        return Value::U64(u64::from(*value));
    }
    if let Some(value) = field.value::<isize>() {
        return Value::I64(*value as i64);
    }
    if let Some(value) = field.value::<usize>() {
        return Value::U64(*value as u64);
    }
    Value::Str(format!("<{} field, unrepresentable type>", field.name))
}

/// Go's `encodeRangeArray`/`formatRegionSliceField`/`formatKeyLocationsField`
/// redact a key by rendering it as the literal string `"?"` instead of its
/// bytes; otherwise the raw bytes are kept (Go `AddBinary`, base64 here).
fn redacted_key(key: &[u8], redact: bool) -> Value {
    if redact {
        Value::Str("?".to_owned())
    } else {
        Value::Binary(key.to_vec())
    }
}

fn handle_client_go_trace_event(
    context: &client_trace::TraceContext,
    category: Category,
    name: &str,
    fields: &[TraceField],
) {
    let mapped = map_category(category);
    if !is_enabled(mapped) {
        return;
    }
    let mut fields = fields
        .iter()
        .map(|field| Field::new(&field.name, field_value(field)))
        .collect::<Vec<_>>();
    if mapped == TraceCategory::UNKNOWN_CLIENT {
        fields.push(Field::new(
            "client_go_category",
            Value::U64(u64::from(category.as_raw())),
        ));
    }
    trace_event(&local_context(context), mapped, name, fields);
}

/// The extractor runs once for each request sent, where TiDB's
/// `injectTraceClient.SendRequest` checks this trigger.
fn trace_control_of_send(context: &client_trace::TraceContext) -> TraceControlFlags {
    let flags = handle_trace_control_extractor(context);
    check_client_dump_trigger(context, "dump_trigger.suspicious_event.dev_debug", |config| {
        config
            .and_then(|config| config.event.as_ref())
            .and_then(|event| event.dev_debug.as_ref())
            .is_some_and(|debug| debug.kind == super::DEV_DEBUG_TYPE_SEND_REQUEST_TRACE_ID_MISSING)
    });
    flags
}

fn handle_client_go_is_category_enabled(category: Category) -> bool {
    is_enabled(map_category(category))
}

pub(crate) fn handle_trace_control_extractor(
    context: &client_trace::TraceContext,
) -> TraceControlFlags {
    let mut flags = TraceControlFlags::default();
    let enabled = tracing::enabled_categories();
    if enabled.0 & TraceCategory::TIKV_REQUEST.0 != 0 {
        flags = flags.with(TraceControlFlags::TIKV_CATEGORY_REQUEST);
    }
    if enabled.0 & TraceCategory::TIKV_WRITE_DETAILS.0 != 0 {
        flags = flags.with(TraceControlFlags::TIKV_CATEGORY_WRITE_DETAILS);
    }
    if enabled.0 & TraceCategory::TIKV_READ_DETAILS.0 != 0 {
        flags = flags.with(TraceControlFlags::TIKV_CATEGORY_READ_DETAILS);
    }

    let Some(trace) = context.value::<Trace, Arc<Trace>>() else {
        return flags;
    };
    let Some(recorder) = get_flight_recorder() else {
        return flags;
    };
    if recorder.should_keep(trace.bits()) {
        flags = flags.with(TraceControlFlags::IMMEDIATE_LOG);
    }
    flags
}

pub(crate) fn map_category(category: Category) -> TraceCategory {
    match category {
        Category::TransactionTwoPhaseCommit => TraceCategory::TXN_2PC,
        Category::TransactionLockResolve => TraceCategory::TXN_LOCK_RESOLVE,
        Category::KvRequest => TraceCategory::KV_REQUEST,
        Category::RegionCache => TraceCategory::REGION_CACHE,
        _ => TraceCategory::UNKNOWN_CLIENT,
    }
}

#[cfg(test)]
pub(crate) mod test_support {
    pub(crate) use super::field_value;
    pub(crate) use super::handle_trace_control_extractor;
}
