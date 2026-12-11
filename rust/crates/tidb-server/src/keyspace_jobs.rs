// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go `pkg/server/handler/tikvhandler/keyspace_jobs.go` (Go master
//! 30455d447d6): `POST /keyspaces/jobs/active`, the DDL jobs in the queue and
//! the active IMPORT INTO jobs of user keyspaces, registered for the SYSTEM
//! keyspace of the next-gen kernel only.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::Serialize;
use tidb_domain_core::domain::Domain;
use tidb_domain_sqlsvrapi::KsRuntimeHandle;
use tidb_dxf_storage::SessionContext;
use tidb_gocontext::Context;

/// Go `maxActiveJobsKeyspacesPerRequest`.
const MAX_ACTIVE_JOBS_KEYSPACES_PER_REQUEST: usize = 1000;
/// Go `maxActiveJobsRequestBytes`: 256 KiB.
const MAX_ACTIVE_JOBS_REQUEST_BYTES: usize = 256 * 1024;
/// Go `activeJobsBatchTimeout`.
const ACTIVE_JOBS_BATCH_TIMEOUT: Duration = Duration::from_secs(2 * 60);

/// Go `activeJobsRequestRunning`: "Admission is shared by all handlers so
/// overlapping polls cannot multiply the per-request cold runtime work and its
/// contention with DXF store opens."
static ACTIVE_JOBS_REQUEST_RUNNING: AtomicBool = AtomicBool::new(false);

/// Go `keyspaceJobCounts`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub(crate) struct KeyspaceJobCounts {
    ddl_jobs: i64,
    import_jobs: i64,
}

/// Go `keyspaceJobResult`: the embedded `*keyspaceJobCounts` contributes its
/// fields only when set; `error` is `omitempty`.
#[derive(Debug, Serialize)]
struct KeyspaceJobResult {
    keyspace: String,
    #[serde(flatten, skip_serializing_if = "Option::is_none")]
    counts: Option<KeyspaceJobCounts>,
    #[serde(skip_serializing_if = "String::is_empty")]
    error: String,
}

/// The runtime a keyspace check acquires (Go `sqlsvrapi.KSRuntimeHandle`).
pub(crate) type KsRuntime = Arc<dyn KsRuntimeHandle<dyn SessionContext>>;

/// Go `KeyspaceActiveJobsHandler.acquireRuntime`: a test's replacement for
/// the domain's runtime acquisition.
pub(crate) type AcquireRuntime<'a> =
    dyn Fn(&Context, &str, &str) -> Result<KsRuntime, String> + Send + Sync + 'a;

/// Go `KeyspaceActiveJobsHandler`: counts DDL jobs in the queue and active
/// IMPORT INTO jobs in user keyspaces.
pub(crate) struct KeyspaceActiveJobsHandler<'a> {
    domain: Option<&'a Domain>,
    acquire_runtime: Option<&'a AcquireRuntime<'a>>,
}

/// An HTTP answer: status, the body's content type (JSON on success) and body.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Answer {
    pub(crate) code: u16,
    pub(crate) json: bool,
    pub(crate) body: String,
}

impl Answer {
    /// Go `handler.WriteErrorWithCode`: the error's text as the body.
    fn error(code: u16, message: impl Into<String>) -> Self {
        Self {
            code,
            json: false,
            body: message.into(),
        }
    }
}

/// Go `Server.startHTTPServer`: the route exists only for the SYSTEM keyspace
/// (`kv.IsSystemKS`), and `Methods(http.MethodPost)` answers any other method
/// with gorilla/mux's bare 405.
pub(crate) fn serve(
    path: &str,
    request: &str,
    domain: Option<&Domain>,
    request_context: &Context,
) -> Option<axum::response::Response> {
    let domain = domain?;
    if !tidb_config_kerneltype::is_next_gen() || domain.store_keyspace() != tidb_keyspace::SYSTEM {
        return None;
    }
    let (route, _) = path.split_once('?').unwrap_or((path, ""));
    if route != "/keyspaces/jobs/active" {
        return None;
    }
    if request.split_whitespace().next() != Some("POST") {
        return Some(
            axum::http::Response::builder()
                .status(405)
                .body(axum::body::Body::empty())
                .expect("method not allowed response"),
        );
    }
    let handler = KeyspaceActiveJobsHandler {
        domain: Some(domain),
        acquire_runtime: None,
    };
    Some(into_response(handler.serve_http(
        "POST",
        request_body(request),
        request_context,
    )))
}

fn request_body(request: &str) -> &str {
    request.split_once("\r\n\r\n").map_or("", |(_, body)| body)
}

fn into_response(answer: Answer) -> axum::response::Response {
    let builder = axum::http::Response::builder()
        .status(answer.code)
        .header("Cache-Control", "no-store");
    let builder = if answer.json {
        builder.header("Content-Type", "application/json")
    } else {
        builder
    };
    builder
        .body(axum::body::Body::from(answer.body))
        .expect("active jobs response")
}

/// The request Go decodes, `struct { Keyspaces []string; Concurrency int }`,
/// read as `encoding/json` reads it: `null` is the zero value, unknown keys
/// are ignored, keys match case-insensitively, a `null` element is "".
#[derive(Default)]
struct ActiveJobsInput {
    keyspaces: Vec<String>,
    concurrency: i64,
}

fn decode_input(body: &str) -> Result<ActiveJobsInput, String> {
    let value: serde_json::Value = serde_json::from_str(body).map_err(|error| error.to_string())?;
    let mut input = ActiveJobsInput::default();
    let object = match value {
        serde_json::Value::Null => return Ok(input),
        serde_json::Value::Object(object) => object,
        other => {
            return Err(format!(
                "json: cannot unmarshal {} into Go value of type struct",
                json_kind(&other)
            ))
        }
    };
    for (key, value) in object {
        if key.eq_ignore_ascii_case("keyspaces") {
            input.keyspaces = match value {
                serde_json::Value::Null => Vec::new(),
                serde_json::Value::Array(items) => items
                    .into_iter()
                    .map(|item| match item {
                        serde_json::Value::String(name) => Ok(name),
                        serde_json::Value::Null => Ok(String::new()),
                        other => Err(format!(
                            "json: cannot unmarshal {} into Go struct field .keyspaces of type string",
                            json_kind(&other)
                        )),
                    })
                    .collect::<Result<_, _>>()?,
                other => {
                    return Err(format!(
                        "json: cannot unmarshal {} into Go struct field .keyspaces of type []string",
                        json_kind(&other)
                    ))
                }
            };
        } else if key.eq_ignore_ascii_case("concurrency") {
            input.concurrency = match &value {
                serde_json::Value::Null => input.concurrency,
                serde_json::Value::Number(number) => number.as_i64().ok_or_else(|| {
                    format!("json: cannot unmarshal number {number} into Go struct field .concurrency of type int")
                })?,
                other => {
                    return Err(format!(
                        "json: cannot unmarshal {} into Go struct field .concurrency of type int",
                        json_kind(other)
                    ))
                }
            };
        }
    }
    Ok(input)
}

fn json_kind(value: &serde_json::Value) -> &'static str {
    match value {
        serde_json::Value::Null => "null",
        serde_json::Value::Bool(_) => "bool",
        serde_json::Value::Number(_) => "number",
        serde_json::Value::String(_) => "string",
        serde_json::Value::Array(_) => "array",
        serde_json::Value::Object(_) => "object",
    }
}

/// Clears admission when dropped unless already cleared: "Keep admission
/// until workers actually exit".
struct Admission;

impl Drop for Admission {
    fn drop(&mut self) {
        ACTIVE_JOBS_REQUEST_RUNNING.store(false, Ordering::Release);
    }
}

/// Go `defer runtime.Release(true)`: "Complete last-holder teardown before the
/// worker exits so the response and admission both include cleanup."
struct ReleaseOnDrop(KsRuntime);

impl Drop for ReleaseOnDrop {
    fn drop(&mut self) {
        self.0.release(true);
    }
}

impl KeyspaceActiveJobsHandler<'_> {
    /// Go `KeyspaceActiveJobsHandler.ServeHTTP`.
    pub(crate) fn serve_http(&self, method: &str, body: &str, request_context: &Context) -> Answer {
        if method != "POST" {
            return Answer::error(405, "this API only supports POST");
        }
        // Go `io.ReadAll(http.MaxBytesReader(w, req.Body, maxActiveJobsRequestBytes))`.
        if body.len() > MAX_ACTIVE_JOBS_REQUEST_BYTES {
            return Answer::error(400, "http: request body too large");
        }
        let input = match decode_input(body) {
            Ok(input) => input,
            Err(error) => return Answer::error(400, format!("invalid JSON request: {error}")),
        };
        if input.keyspaces.is_empty() {
            return Answer::error(400, "keyspaces must not be empty");
        }
        if input.keyspaces.len() > MAX_ACTIVE_JOBS_KEYSPACES_PER_REQUEST {
            return Answer::error(
                400,
                format!("keyspaces must contain at most {MAX_ACTIVE_JOBS_KEYSPACES_PER_REQUEST} entries"),
            );
        }
        let mut names: Vec<String> = Vec::with_capacity(input.keyspaces.len());
        for (i, ks) in input.keyspaces.into_iter().enumerate() {
            if ks.is_empty()
                || ks == tidb_keyspace::SYSTEM
                || tidb_naming::check_keyspace_name(&ks).is_err()
            {
                return Answer::error(400, format!("invalid user keyspace at index {i}"));
            }
            if !names.contains(&ks) {
                names.push(ks);
            }
        }
        if ACTIVE_JOBS_REQUEST_RUNNING
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Answer::error(429, "another active-jobs request is in progress");
        }
        let admission = Admission;
        let cpus = i64::try_from(tidb_cpu::get_cpu_count())
            .unwrap_or(i64::MAX)
            .max(1);
        let concurrency = input
            .concurrency
            .max(1)
            .min(cpus.saturating_mul(4))
            .min(i64::try_from(names.len()).unwrap_or(i64::MAX));
        let concurrency = usize::try_from(concurrency).unwrap_or(1);
        let (ctx, cancel) = Context::with_timeout(request_context, ACTIVE_JOBS_BATCH_TIMEOUT);
        let next = AtomicUsize::new(0);
        let outcomes: Vec<Mutex<Option<Result<KeyspaceJobCounts, String>>>> =
            names.iter().map(|_| Mutex::new(None)).collect();
        std::thread::scope(|scope| {
            for _ in 0..concurrency {
                scope.spawn(|| loop {
                    let i = next.fetch_add(1, Ordering::AcqRel);
                    if i >= names.len() {
                        return;
                    }
                    let outcome = self.count_keyspace(&ctx, &names[i]);
                    *outcomes[i]
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(outcome);
                });
            }
        });
        cancel.cancel();
        drop(admission);
        let results: Vec<KeyspaceJobResult> = names
            .into_iter()
            .zip(outcomes)
            .map(|(keyspace, outcome)| {
                let outcome = outcome
                    .into_inner()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                match outcome.expect("every keyspace is checked") {
                    Ok(counts) => KeyspaceJobResult {
                        keyspace,
                        counts: Some(counts),
                        error: String::new(),
                    },
                    Err(error) => KeyspaceJobResult {
                        keyspace,
                        counts: None,
                        error,
                    },
                }
            })
            .collect();
        #[derive(Serialize)]
        struct Out {
            keyspaces: Vec<KeyspaceJobResult>,
        }
        let compact = tidb_stringutil::go_json_marshal(&Out { keyspaces: results });
        Answer {
            code: 200,
            json: true,
            body: crate::http_status::write_data(&compact),
        }
    }

    /// Go `KeyspaceActiveJobsHandler.countKeyspace`.
    fn count_keyspace(&self, ctx: &Context, target_ks: &str) -> Result<KeyspaceJobCounts, String> {
        if let Some(error) = ctx.err() {
            return Err(error.to_string());
        }
        let holder = format!("http/active-jobs/{}", uuid::Uuid::new_v4());
        let runtime = if let Some(acquire) = self.acquire_runtime {
            acquire(ctx, target_ks, &holder)?
        } else {
            let domain = self.domain.ok_or_else(|| "no domain".to_owned())?;
            // "Opening a new store retries missing keyspaces during
            // provisioning. An active-job check can report the missing
            // keyspace immediately."
            domain
                .transactions
                .load_keyspace(target_ks)
                .map_err(|error| format!("failed to load keyspace {target_ks} from PD: {error}"))?;
            domain.acquire_ks_runtime_with_context(ctx, target_ks, &holder)?
        };
        let _release = ReleaseOnDrop(Arc::clone(&runtime));
        if let Some(error) = ctx.err() {
            return Err(error.to_string());
        }
        let pool = runtime.sys_session_pool();
        let mut counts = KeyspaceJobCounts::default();
        // Go `pool.Get`, then `Destroy` on error and `Put` on success.
        pool.with_session(&mut |session| {
            counts = session.with_session_context(|se| {
                count_active_keyspace_jobs(ctx, se)
                    .map_err(|error| tidb_syssession::SysSessionError::new(error.to_string()))
            })?;
            Ok(())
        })
        .map_err(|error| error.to_string())?;
        Ok(counts)
    }
}

/// Go `countActiveKeyspaceJobs`.
pub(crate) fn count_active_keyspace_jobs(
    ctx: &Context,
    se: &dyn SessionContext,
) -> Result<KeyspaceJobCounts, tidb_dxf_storage::StorageError> {
    let ctx = tidb_kv::with_internal_source_type(ctx, tidb_kv::INTERNAL_TXN_OTHERS);
    let ddl_jobs = query_job_count(&ctx, se, "select count(1) from mysql.tidb_ddl_job")?;
    let import_jobs = query_job_count(
        &ctx,
        se,
        "select count(1) from mysql.tidb_import_jobs where status in ('pending', 'running')",
    )?;
    Ok(KeyspaceJobCounts {
        ddl_jobs,
        import_jobs,
    })
}

/// Go `queryJobCount`: the first column of the first row.
fn query_job_count(
    ctx: &Context,
    se: &dyn SessionContext,
    query: &str,
) -> Result<i64, tidb_dxf_storage::StorageError> {
    let rows = tidb_dxf_storage::exec_sql(ctx, se, query, &[])?;
    Ok(rows
        .first()
        .and_then(|row| row.first())
        .map_or(0, tidb_datatype::Datum::get_int64))
}

#[cfg(test)]
#[path = "keyspace_jobs_tests.rs"]
mod tests;
