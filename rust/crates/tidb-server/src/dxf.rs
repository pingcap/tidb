// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go `pkg/server/handler/tikvhandler/dxf.go`.

use crate::http_status::{form_value, respond, write_answer, Request};
use tidb_dxf::schstatus::{TtlFlag, TtlInfo, TtlTuneFactors, TuneFactors, MAX_AMPLIFY_FACTOR, MIN_AMPLIFY_FACTOR};
use tidb_gocontext::Context;
use tidb_log::{Field, Value};
use tidb_logutil::{bg_logger, zap_error};

/// Go `strconv.Atoi`.
fn atoi(value: &str) -> Result<isize, String> {
    tidb_go_strconv::atoi(value).map(|value| value as isize).map_err(|(_, error)| error.to_string())
}

/// Go `dxfOperationDefaultTTL`.
const DEFAULT_TTL: i64 = 3_600_000_000_000;

/// Go `parseTTLInfo`.
fn parse_ttl_info(form: &tidb_go_url::Values) -> Result<TtlInfo, String> {
    let value = &*form_value(form, "ttl");
    let ttl = if value.is_empty() {
        DEFAULT_TTL
    } else {
        tidb_config_configtypes::parse_duration(value)
            .map_err(|error| format!("invalid ttl {value}, error {error}"))?
    };
    Ok(TtlInfo {
        ttl_nanoseconds: ttl,
        expire_time: (chrono::Local::now() + chrono::Duration::nanoseconds(ttl)).fixed_offset(),
    })
}

/// Go `parsePauseScaleInFlag`.
fn parse_pause_scale_in_flag(form: &tidb_go_url::Values) -> Result<TtlFlag, String> {
    match &*form_value(form, "action") {
        "pause_scale_in" => Ok(TtlFlag {
            enabled: true,
            ttl_info: parse_ttl_info(form)?,
        }),
        "resume_scale_in" => Ok(TtlFlag::default()),
        action => Err(format!("invalid action {action}")),
    }
}

/// Go `parseTaskHistoryQuery`.
fn parse_task_history_query(query: &str) -> Result<(isize, i64, String), String> {
    let form = tidb_go_url::parse_query(query).0;
    let page_size_str = &*form_value(&form, "page_size");
    let page_size = if page_size_str.is_empty() {
        tidb_dxf_storage::DEFAULT_HISTORY_TASK_PAGE_SIZE
    } else {
        page_size_str
            .parse::<isize>()
            .map_err(|_| format!("invalid page_size {page_size_str}"))?
    };
    tidb_dxf_storage::validate_history_task_page_size(page_size)
        .map_err(|_| format!("invalid page_size {page_size}"))?;
    let page_token_str = &*form_value(&form, "page_token");
    let page_token = if page_token_str.is_empty() {
        0
    } else {
        page_token_str
            .parse::<i64>()
            .ok()
            .filter(|token| *token > 0)
            .ok_or_else(|| format!("invalid page_token {page_token_str}"))?
    };
    let keyspace = form_value(&form, "keyspace");
    if !keyspace.is_empty() && tidb_naming::check_keyspace_name(&keyspace).is_err() {
        return Err(format!("invalid keyspace {keyspace}"));
    }
    Ok((page_size, page_token, keyspace))
}

/// The JSON a handler gives Go's `handler.WriteData`, or the status and text
/// it gives `handler.WriteErrorWithCode`.
type Answer = Result<String, (u16, String)>;

/// Go `handler.WriteError`'s status.
fn bad_request(message: impl std::fmt::Display) -> (u16, String) {
    (400, message.to_string())
}

/// Go `http.StatusInternalServerError`.
fn internal(error: impl std::fmt::Display) -> (u16, String) {
    (500, error.to_string())
}

fn json(value: &impl serde::Serialize) -> Answer {
    serde_json::to_string(value).map_err(bad_request)
}

/// Writes what a handler answers.
pub(crate) fn write(answer: Answer) -> axum::response::Response {
    match answer {
        Err((code, message)) => respond((code, "text/plain; charset=utf-8", message)),
        Ok(body) => write_answer(Ok(body)),
    }
}

/// Go `context.WithTimeout(parent, requestDefaultTimeout)` around `f`.
fn with_request_timeout<T>(parent: &Context, f: impl FnOnce(&Context) -> T) -> T {
    let (ctx, cancel) = Context::with_timeout(parent, std::time::Duration::from_secs(10));
    let result = f(&ctx);
    cancel.cancel();
    result
}

/// The refusal of a method other than `method`.
fn only(r: &Request<'_>, method: &str) -> Result<(), (u16, String)> {
    if r.method == method {
        return Ok(());
    }
    Err(bad_request(format!("This api only support {method} method")))
}

/// A failed call's 500, logged as `message`.
fn failed<E: std::error::Error>(message: &'static str) -> impl FnOnce(E) -> (u16, String) {
    move |error| {
        bg_logger().warn(message, &[zap_error(&error)]);
        internal(error)
    }
}

/// The request's parsed form.
fn form(r: &Request<'_>) -> tidb_go_url::Values {
    crate::http_status::request_form(r.query, r.text).0
}

/// Go `DXFScheduleStatusHandler.ServeHTTP`.
pub(crate) fn dxf_schedule_status(r: &Request<'_>) -> Answer {
    only(r, "GET")?;
    let syncer = r.server.keyspace_domain.as_ref().and_then(|domain| domain.server_info());
    let syncer = syncer.ok_or_else(|| internal("infoSyncer is not initialized"))?;
    let mut status = with_request_timeout(&Context::background(), |ctx| tidb_dxf_handle::get_schedule_status(ctx, &syncer))
        .map_err(failed("failed to get DXF schedule status"))?;
    bg_logger().info("current DXF schedule status", &[Field::string("status", status.string())]);
    json(&status)
}

/// Go `DXFActiveTaskHandler.ServeHTTP`.
pub(crate) fn dxf_active_task(r: &Request<'_>) -> Answer {
    only(r, "GET")?;
    let summary = with_request_timeout(&Context::background(), tidb_dxf_handle::get_active_task_summary)
        .map_err(failed("failed to get DXF active task summary"))?;
    json(&summary)
}

/// Go `dxfNode`.
#[derive(serde::Serialize)]
struct DxfNode {
    host: String,
    role: String,
    cpu_count: isize,
}

/// Go `DXFNodesHandler.ServeHTTP`.
pub(crate) fn dxf_nodes(r: &Request<'_>) -> Answer {
    only(r, "GET")?;
    let nodes = with_request_timeout(r.context, tidb_dxf_handle::list_managed_nodes)
        .map_err(failed("failed to get DXF nodes"))?;
    let nodes: Vec<DxfNode> =
        nodes.into_iter().map(|node| DxfNode { host: node.id, role: node.role, cpu_count: node.cpu_count }).collect();
    json(&nodes)
}

/// Go `DXFTaskHistoryHandler.ServeHTTP`.
pub(crate) fn dxf_task_history(r: &Request<'_>) -> Answer {
    only(r, "GET")?;
    let (page_size, page_token, keyspace) = parse_task_history_query(r.query).map_err(bad_request)?;
    let page = with_request_timeout(r.context, |ctx| {
        tidb_dxf_handle::list_history_tasks(ctx, page_size, page_token, &keyspace)
    })
    .map_err(failed("failed to list DXF history tasks"))?;
    json(&page)
}

/// The refusal of a keyspace name Go's `naming.CheckKeyspaceName` rejects.
fn check_target_keyspace(keyspace: &str) -> Result<(), (u16, String)> {
    if keyspace.is_empty() || tidb_naming::check_keyspace_name(keyspace).is_err() {
        return Err(bad_request(format!("invalid or empty target keyspace {keyspace}")));
    }
    Ok(())
}

/// Go `DXFImportIntoHistoryJobInfoHandler.ServeHTTP`.
pub(crate) fn dxf_import_into_history_job_info(r: &Request<'_>) -> Answer {
    only(r, "GET")?;
    let (target_keyspace, job_id) = (r.vars[0], r.vars[1]);
    check_target_keyspace(target_keyspace)?;
    let id = job_id.parse::<i64>().ok().filter(|id| *id > 0);
    let id = id.ok_or_else(|| bad_request(format!("invalid job id {job_id}")))?;
    let task_mgr = tidb_dxf_storage::get_dxf_svc_task_mgr().map_err(internal)?;
    let info = with_request_timeout(&Context::background(), |ctx| {
        let ctx = tidb_dxf_storage::with_internal_source_type(ctx, tidb_kv::INTERNAL_DIST_TASK);
        tidb_dxf_importinto_jobhistory::get_from_history(&ctx, &task_mgr, target_keyspace, id)
    })
    .map_err(|error| {
        let code = if error.is(&tidb_dxf_storage::StorageError::TaskNotFound) { 404 } else { 400 };
        (code, error.to_string())
    })?;
    json(&info)
}

/// Go `DXFScheduleHandler.ServeHTTP`.
pub(crate) fn dxf_schedule(r: &Request<'_>) -> Answer {
    only(r, "POST")?;
    let param = parse_pause_scale_in_flag(&form(r)).map_err(bad_request)?;
    let name = tidb_dxf::schstatus::PAUSE_SCALE_IN_FLAG;
    bg_logger()
        .info("DXF schedule flag", &[Field::string("name", name.to_string()), Field::string("param", param.string())]);
    with_request_timeout(&Context::background(), |ctx| tidb_dxf_handle::update_pause_scale_in_flag(ctx, &param))
        .map_err(|error| internal(format!("failed to update pause scale-in flag, error {error}")))?;
    json(&param)
}

/// Go `DXFScheduleTuneHandler.ServeHTTP`.
pub(crate) fn dxf_schedule_tune(r: &Request<'_>) -> Answer {
    let form = form(r);
    let target_keyspace = &*form_value(&form, "keyspace");
    check_target_keyspace(target_keyspace)?;
    let domain = crate::http_status::served(&r.server.keyspace_domain).map_err(bad_request)?;
    let loaded = with_request_timeout(&Context::background(), |ctx| {
        crate::keyspace_jobs::load_keyspace(&domain, ctx, target_keyspace)
    });
    if let Err(error) = loaded {
        bg_logger().warn(
            "failed to load keyspace from PD",
            &[Field::string("keyspace", target_keyspace), Field::string("error", error.clone())],
        );
        return Err(bad_request(format!("failed to load keyspace {target_keyspace} from PD: {error}")));
    }
    match r.method {
        "GET" => {
            let factors = with_request_timeout(&Context::background(), |ctx| {
                tidb_dxf_handle::get_schedule_tune_factors(ctx, target_keyspace)
            })
            .map_err(failed("failed to get DXF schedule tune factors"))?;
            json(&factors)
        }
        "POST" => {
            let factors = parse_tune_factors(&form).map_err(bad_request)?;
            let store = domain.store.get().ok_or_else(|| internal("store is not initialized"))?;
            with_request_timeout(&Context::background(), |ctx| {
                tidb_kv::run_in_new_txn(&tidb_kv::with_internal_source_type(ctx, tidb_kv::INTERNAL_DIST_TASK), &**store, true, |_, txn| {
                    Ok(tidb_meta::transaction::Mutator::new(tidb_meta::transaction::KvTransaction::new(txn))
                        .set_dxf_schedule_tune_factors(target_keyspace, &factors)?)
                })
                .map_err(|error| error.to_string())
            })
            .map_err(|error| {
                bg_logger()
                    .warn("failed to set DXF schedule tune factors", &[Field::string("error", error.clone())]);
                internal(error)
            })?;
            bg_logger().info(
                "set DXF schedule tune factors",
                &[Field::string("keyspace", target_keyspace), Field::string("factors", factors.string())],
            );
            json(&factors)
        }
        _ => Err(bad_request("This api only support GET and POST method")),
    }
}

/// The tuning factors a POST of Go's `DXFScheduleTuneHandler` sets.
fn parse_tune_factors(form: &tidb_go_url::Values) -> Result<TtlTuneFactors, String> {
    let ttl_info = parse_ttl_info(form)?;
    let factor = &*form_value(form, "amplify_factor");
    let amplify_factor = tidb_variable::varsutil::parse_float(factor)
        .map_err(|error| format!("invalid amplify_factor {factor}, error {error}"))?;
    if !(MIN_AMPLIFY_FACTOR..=MAX_AMPLIFY_FACTOR).contains(&amplify_factor) && !amplify_factor.is_nan() {
        return Err(format!(
            "amplify_factor {amplify_factor:.6} is out of range [{MIN_AMPLIFY_FACTOR:.6}, {MAX_AMPLIFY_FACTOR:.6}]"
        ));
    }
    Ok(TtlTuneFactors { ttl_info, tune_factors: TuneFactors { amplify_factor } })
}

/// The number of the form's `value`.
fn parse_value(form: &tidb_go_url::Values) -> Result<isize, String> {
    let value = &*form_value(form, "value");
    atoi(value).map_err(|error| format!("invalid value {value}, error {error}"))
}

/// Go `DXFTaskMaxConcurrentHandler.ServeHTTP`: the limit of this process,
/// kept in memory.
pub(crate) fn dxf_task_max_concurrent(r: &Request<'_>) -> Answer {
    memory_only_setting(
        r,
        tidb_dxf::set_max_concurrent_task,
        ("set in-memory DXF max concurrent task", "maxConcurrentTask"),
        || serde_json::json!({"max_concurrent_task": tidb_dxf::get_max_concurrent_task(), "persistence": "memory_only"}),
    )
}

/// Go `DXFTaskCleanupBatchSizeHandler.ServeHTTP`: the batch size of this
/// process, kept in memory.
pub(crate) fn dxf_task_cleanup_batch_size(r: &Request<'_>) -> Answer {
    memory_only_setting(
        r,
        tidb_dxf::set_task_cleanup_batch_size,
        ("set in-memory DXF task cleanup batch size", "taskCleanupBatchSize"),
        || {
            serde_json::json!({
                "persistence": "memory_only", "task_cleanup_batch_size": tidb_dxf::get_task_cleanup_batch_size(),
            })
        },
    )
}

/// What the two handlers above share: GET answers `current`, POST sets the
/// form's `value` first and logs it as `(message, field)`.
fn memory_only_setting<E: std::fmt::Display>(
    r: &Request<'_>,
    set: fn(isize) -> Result<(), E>,
    (message, field): (&'static str, &'static str),
    current: fn() -> serde_json::Value,
) -> Answer {
    match r.method {
        "GET" => {}
        "POST" => {
            let value = parse_value(&form(r)).map_err(bad_request)?;
            set(value).map_err(bad_request)?;
            bg_logger().info(message, &[Field::new(field, Value::I64(value as i64))]);
        }
        _ => return Err(bad_request("This api only support GET and POST method")),
    }
    json(&current())
}

/// The task ID, slots and steps of Go's `DXFTaskMaxRuntimeSlotsHandler`.
fn parse_max_runtime_slots(r: &Request<'_>) -> Result<(i64, isize, Vec<tidb_dxf::Step>), String> {
    let task_id = r.vars[0];
    let id = atoi(task_id).map_err(|error| format!("invalid task ID {task_id}, error {error}"))? as i64;
    if id <= 0 {
        return Err("invalid task ID".to_owned());
    }
    let (form, error) = crate::http_status::request_form(r.query, r.text);
    if let Some(error) = error {
        return Err(error.to_string());
    }
    let max_runtime_slots = parse_value(&form)?;
    if max_runtime_slots <= 0 {
        return Err(format!("invalid value {max_runtime_slots}"));
    }
    let steps = form.0.get(&b"target_step"[..]).into_iter().flatten().map(|step| {
        let step = &*String::from_utf8_lossy(step);
        let number = atoi(step).map_err(|error| format!("invalid target step {step}, error {error}"))?;
        Ok(tidb_dxf::Step(number as i64))
    });
    Ok((id, max_runtime_slots, steps.collect::<Result<_, String>>()?))
}

/// Go `DXFTaskMaxRuntimeSlotsHandler.ServeHTTP`.
pub(crate) fn dxf_task_max_runtime_slots(r: &Request<'_>) -> Answer {
    only(r, "POST")?;
    let (task_id, max_runtime_slots, steps) = parse_max_runtime_slots(r).map_err(bad_request)?;
    let task_mgr = tidb_dxf_storage::get_task_manager().map_err(internal)?;
    with_request_timeout(&Context::background(), |ctx| {
        let ctx = tidb_dxf_storage::with_internal_source_type(ctx, tidb_kv::INTERNAL_DIST_TASK);
        let task = task_mgr.get_task_by_id(&ctx, task_id).map_err(bad_request)?.base;
        if max_runtime_slots >= task.required_slots {
            return Err(bad_request(format!(
                "max runtime slots should be less than required slots({})",
                task.required_slots
            )));
        }
        if let Some(step) = steps.iter().find(|step| !tidb_dxf::is_valid_business_step(&task.tp, **step)) {
            return Err(bad_request(format!("invalid target step {} for task type {}", step.0, task.tp)));
        }
        let step_strs: Vec<_> = steps.iter().map(|step| tidb_dxf::step_2_str(&task.tp, *step)).collect();
        let step_ids: Vec<i64> = steps.iter().map(|step| step.0).collect();
        let mut extra_params = task.extra_params.clone();
        extra_params.max_runtime_slots = max_runtime_slots;
        extra_params.target_steps = steps;
        task_mgr.update_task_extra_params(&ctx, task_id, &extra_params).map_err(internal)?;
        bg_logger().info(
            "set DXF task max runtime slots",
            &[
                Field::new("taskID", Value::I64(task_id)),
                Field::string("taskKey", task.key.clone()),
                Field::new("maxRuntimeSlots", Value::I64(max_runtime_slots as i64)),
                Field::new("targetSteps", Value::Reflect(serde_json::to_string(&step_ids).unwrap_or_default())),
            ],
        );
        json(&serde_json::json!({
            "task_id": task_id,
            "task_key": task.key,
            "required_slots": task.required_slots,
            "max_runtime_slots": max_runtime_slots,
            "target_steps": step_strs,
        }))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    /// Go `TestParsePauseScaleInFlag`.
    #[test]
    fn test_parse_pause_scale_in_flag() {
        assert!(parse_pause_scale_in_flag(&tidb_go_url::Values::default())
            .unwrap_err()
            .contains("invalid action"));
        let (mut form, _) = tidb_go_url::parse_query("action=pause_scale_in&ttl=invalid");
        assert!(parse_pause_scale_in_flag(&form)
            .unwrap_err()
            .contains("invalid ttl"));
        form.del("ttl");
        for ttl in [DEFAULT_TTL, 5 * DEFAULT_TTL] {
            let before = chrono::Local::now().fixed_offset();
            let flag = parse_pause_scale_in_flag(&form).unwrap();
            assert!(flag.enabled);
            assert_eq!(flag.ttl_info.ttl_nanoseconds, ttl);
            assert!(flag.ttl_info.expire_time >= before + chrono::Duration::nanoseconds(ttl));
            assert!(
                flag.ttl_info.expire_time
                    <= chrono::Local::now().fixed_offset() + chrono::Duration::nanoseconds(ttl)
            );
            form.set("ttl", "5h");
        }
    }
}
