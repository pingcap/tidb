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

//! Go `pkg/executor/traffic.go`: `TRAFFIC CAPTURE`, `TRAFFIC REPLAY`,
//! `CANCEL TRAFFIC JOBS` and `SHOW TRAFFIC JOBS`, which TiDB forwards to the
//! HTTP API of every TiProxy.

use std::collections::{BTreeMap, BTreeSet};

use tidb_ast::{TrafficCaptureOption, TrafficReplayOption};
use tidb_datatype::{Datum, Time, TimeType};
use tidb_domain::cluster_topology::ClusterServer;
use tidb_gocontext::Context;
use tidb_log::{Field, Logger, Value};
use tidb_objstore::storeapi::{Storage, WalkOption};

use crate::{DriverError, MysqlError};

const START_TIME_KEY: &str = "start-time";
const OUTPUT_KEY: &str = "output";
const INPUT_KEY: &str = "input";

/// Go `capturePath`.
pub const CAPTURE_PATH: &str = "/api/traffic/capture";
/// Go `replayPath`.
pub const REPLAY_PATH: &str = "/api/traffic/replay";
/// Go `cancelPath`.
pub const CANCEL_PATH: &str = "/api/traffic/cancel";
/// Go `showPath`.
pub const SHOW_PATH: &str = "/api/traffic/show";

const SHARED_STORAGE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
const FILE_PREFIX: &str = "tiproxy-";

/// The arguments of one request (Go `map[string]string`).
pub type Args = BTreeMap<&'static str, String>;

fn unknown(message: impl Into<String>) -> DriverError {
    DriverError::Mysql(MysqlError::unknown(message.into()))
}

/// Go `trafficJob`.
#[derive(Default, serde::Deserialize)]
#[serde(default)]
struct TrafficJob {
    #[serde(skip)]
    instance: String,
    #[serde(rename = "type")]
    tp: String,
    status: String,
    start_time: String,
    end_time: String,
    progress: String,
    error: String,
    output: String,
    duration: String,
    compress: bool,
    #[serde(rename = "encryption-method")]
    encryption_method: String,
    input: String,
    username: String,
    speed: f64,
    #[serde(rename = "readonly")]
    read_only: bool,
}

/// Go `buildTraffic` (`builder.go`) of a capture: its request arguments.
#[must_use]
pub fn capture_args(dir: &str, options: &[TrafficCaptureOption]) -> Args {
    let mut args = Args::from([(OUTPUT_KEY, dir.to_owned())]);
    for option in options {
        match option {
            TrafficCaptureOption::Duration(value) => args.insert("duration", value.clone()),
            TrafficCaptureOption::EncryptionMethod(value) => args.insert("encrypt-method", value.clone()),
            TrafficCaptureOption::Compress(value) => args.insert("compress", value.to_string()),
        };
    }
    args
}

/// Go `buildTraffic` (`builder.go`) of a replay. Go forwards the speed only
/// when its literal is a decimal: an integer or a float is ignored.
#[must_use]
pub fn replay_args(dir: &str, options: &[TrafficReplayOption]) -> Args {
    let mut args = Args::from([(INPUT_KEY, dir.to_owned())]);
    for option in options {
        match option {
            TrafficReplayOption::User(value) => {
                args.insert("username", value.clone());
            }
            TrafficReplayOption::Password(value) => {
                args.insert("password", value.clone());
            }
            TrafficReplayOption::Speed(value) => {
                let is_decimal = value.contains('.') && !value.contains(['e', 'E']);
                if is_decimal {
                    let speed = tidb_datatype::MyDecimal::from_string(value.as_bytes()).0.to_string_bytes();
                    args.insert("speed", String::from_utf8_lossy(&speed).into_owned());
                }
            }
            TrafficReplayOption::ReadOnly(value) => {
                args.insert("readonly", value.to_string());
            }
        }
    }
    args
}

/// Go `getTiProxyAddrs`: the status address of every TiProxy.
///
/// # Errors
/// There is none.
pub fn get_tiproxy_addrs(servers: &[ClusterServer]) -> Result<Vec<String>, DriverError> {
    let addrs: Vec<String> = servers
        .iter()
        .filter(|server| server.server_type == "tiproxy")
        .map(|server| server.status_address.clone())
        .collect();
    if addrs.is_empty() {
        return Err(unknown("no tiproxy server found"));
    }
    Ok(addrs)
}

use tidb_go_time_layout::now_rfc3339;

/// Go `TrafficCaptureExec.Next`.
///
/// # Errors
/// An output path that is missing or no URL, or a TiProxy's.
pub fn traffic_capture(logger: &Logger, addrs: &[String], mut args: Args) -> Result<(), DriverError> {
    args.insert(START_TIME_KEY, now_rfc3339());
    // For shared storage, append a suffix to the output path for each TiProxy
    // so that they won't write to the same path.
    let forms = form_reader_4_capture(&args, addrs.len())?;
    request(logger, addrs, Some(&forms), CAPTURE_PATH).map(|_| ())
}

/// Go `TrafficReplayExec.Next`: the warning to report, if any. `store`
/// stands for the input storage (Go `trafficStoreKey`, for tests).
///
/// # Errors
/// An input path that is missing, unreadable or without replay files, more
/// input paths than TiProxy instances, or a TiProxy's.
pub fn traffic_replay(
    ctx: &Context,
    logger: &Logger,
    addrs: &[String],
    mut args: Args,
    store: Option<&dyn Storage>,
) -> Result<Option<String>, DriverError> {
    args.insert(START_TIME_KEY, now_rfc3339());
    // For shared storage, read the sub-directories from the input path and
    // assign each sub-directory to a TiProxy instance.
    let (form_ctx, cancel) = Context::with_timeout(ctx, SHARED_STORAGE_TIMEOUT);
    let forms = form_reader_4_replay(&form_ctx, &args, addrs.len(), store);
    cancel.cancel();
    let forms = forms?;
    let (reader_num, tiproxy_num) = (forms.len(), addrs.len());
    let numbers = || {
        [
            Field::new("tiproxy number", Value::U64(tiproxy_num as u64)),
            Field::new("path number", Value::U64(reader_num as u64)),
        ]
    };
    if reader_num > tiproxy_num {
        logger.error("tiproxy instances number is less than input paths number", &numbers());
        return Err(unknown(format!(
            "tiproxy instances number ({tiproxy_num}) is less than input paths number ({reader_num})"
        )));
    }
    let warning = (reader_num < tiproxy_num).then(|| {
        logger.warn(
            "tiproxy instances number is greater than input paths number, some instances won't replay",
            &numbers(),
        );
        format!(
            "tiproxy instances number ({tiproxy_num}) is greater than input paths number ({reader_num}), some instances won't replay"
        )
    });
    request(logger, &addrs[..reader_num], Some(&forms), REPLAY_PATH)?;
    Ok(warning)
}

/// Go `TrafficCancelExec.Next`: all jobs are cancelled unless the user may
/// manage only one kind.
///
/// # Errors
/// A TiProxy's.
pub fn traffic_cancel(
    logger: &Logger,
    addrs: &[String],
    capture_priv: bool,
    replay_priv: bool,
) -> Result<(), DriverError> {
    let mut args = Args::new();
    if capture_priv && !replay_priv {
        args.insert("type", "capture".to_owned());
    } else if replay_priv && !capture_priv {
        args.insert("type", "replay".to_owned());
    }
    request(logger, addrs, Some(&vec![get_form(&args); addrs.len()]), CANCEL_PATH).map(|_| ())
}

/// Go `TrafficShowExec`: the jobs the user may see, the latest first.
/// `append_error` receives a job time that does not parse.
///
/// # Errors
/// A TiProxy's, or an answer that is no job list.
pub fn traffic_show(
    logger: &Logger,
    addrs: &[String],
    capture_priv: bool,
    replay_priv: bool,
    append_error: &mut dyn FnMut(String),
) -> Result<Vec<Vec<Datum>>, DriverError> {
    let mut all_jobs = Vec::new();
    for (addr, resp) in addrs.iter().zip(request(logger, addrs, None, SHOW_PATH)?) {
        // Go unmarshals a `null` list as an empty one.
        let jobs: Option<Vec<TrafficJob>> = serde_json::from_str(&resp).map_err(|error| {
            logger.error(
                "unmarshal traffic job failed",
                &[
                    Field::string("addr", addr.as_str()),
                    Field::string("jobs", resp.as_str()),
                    tidb_logutil::zap_error(&error),
                ],
            );
            unknown(error.to_string())
        })?;
        for mut job in jobs.unwrap_or_default() {
            if (job.tp == "capture" && !capture_priv) || (job.tp == "replay" && !replay_priv) {
                continue;
            }
            job.instance.clone_from(addr);
            all_jobs.push(job);
        }
    }
    let mut parse_time = |text: &str| parse_time(logger, text, append_error);
    all_jobs.sort_by(|a, b| b.start_time.cmp(&a.start_time).then_with(|| a.instance.cmp(&b.instance)));
    let text = |value: String| Datum::Bytes(value.into_bytes());
    Ok(all_jobs
        .into_iter()
        .map(|job| {
            let params = if job.tp == "capture" {
                format!(
                    "OUTPUT=\"{}\", DURATION=\"{}\", COMPRESS={}, ENCRYPTION_METHOD=\"{}\"",
                    job.output, job.duration, job.compress, job.encryption_method
                )
            } else {
                format!(
                    "INPUT=\"{}\", USER=\"{}\", SPEED={:.6}, READ_ONLY={}",
                    job.input, job.username, job.speed, job.read_only
                )
            };
            vec![
                Datum::Time(parse_time(&job.start_time)),
                // Running jobs don't have an end time.
                if job.end_time.is_empty() {
                    Datum::Null
                } else {
                    Datum::Time(parse_time(&job.end_time))
                },
                text(job.instance),
                text(job.tp),
                text(job.progress),
                text(job.status),
                text(job.error),
                text(params),
            ]
        })
        .collect())
}

/// Go `request`: sends `forms[i]` to `addrs[i]` (a GET without forms) and
/// answers each TiProxy's response, stopping at the first failure.
fn request(
    logger: &Logger,
    addrs: &[String],
    forms: Option<&[String]>,
    path: &str,
) -> Result<Vec<String>, DriverError> {
    let mut resps = Vec::with_capacity(addrs.len());
    for (i, addr) in addrs.iter().enumerate() {
        let resp = request_one(addr, path, forms.map(|forms| forms[i].as_str())).map_err(|(resp, error)| {
            logger.error(
                "traffic request to tiproxy failed",
                &[
                    Field::string("path", path),
                    Field::string("addr", addr.as_str()),
                    Field::string("resp", resp),
                    tidb_logutil::zap_error(&error),
                ],
            );
            unknown(format!("request to tiproxy '{addr}' failed: {error}"))
        })?;
        resps.push(resp);
    }
    logger.info(
        "traffic request to tiproxy succeeds",
        &[
            Field::new("addrs", Value::Array(addrs.iter().cloned().map(Value::Str).collect())),
            Field::string("path", path),
        ],
    );
    Ok(resps)
}

/// Go `requestOne`: a POST of `form`, or a GET without one. An answer other
/// than 200 is an error of its body. An error comes with the response.
fn request_one(addr: &str, path: &str, form: Option<&str>) -> Result<String, (String, String)> {
    let no_response = |error: String| (String::new(), error);
    let security = tidb_store_driver_txn::cluster_http::global_cluster_security();
    let url = format!("{}://{addr}{path}", tidb_store_driver_txn::cluster_http::internal_http_schema(&security));
    let client = tidb_store_driver_txn::cluster_http::internal_http_client(&security).map_err(no_response)?;
    let request = match form {
        Some(form) => client
            .post(&url)
            .header("Content-Type", "application/x-www-form-urlencoded")
            .body(form.to_owned()),
        None => client.get(&url),
    };
    let response = request.send().map_err(|error| no_response(error.to_string()))?;
    let status = response.status();
    let body = response.text().map_err(|error| no_response(error.to_string()))?;
    if status == tidb_go_http::StatusCode::OK {
        Ok(body)
    } else {
        Err((body.clone(), body))
    }
}

/// Go `getForm`.
fn get_form(args: &Args) -> String {
    let mut form = tidb_go_url::Values::default();
    for (key, value) in args {
        form.add(*key, value.as_str());
    }
    String::from_utf8_lossy(&form.encode()).into_owned()
}

/// Go `parseTime`: a job's time as written, or the zero time and an error.
fn parse_time(logger: &Logger, text: &str, append_error: &mut dyn FnMut(String)) -> Time {
    let core = match tidb_go_time_layout::parse_rfc3339(text) {
        Ok(time) => tidb_datatype::core_time_from_datetime(time),
        Err(error) => {
            logger.error(
                "parse time failed",
                &[Field::string("time", text), tidb_logutil::zap_error(&error)],
            );
            append_error(error);
            tidb_datatype::core_time_from_datetime(
                chrono::NaiveDate::from_ymd_opt(1, 1, 1)
                    .and_then(|date| date.and_hms_opt(0, 0, 0))
                    .expect("Go's zero time is a date")
                    .and_utc(),
            )
        }
    };
    Time::new(core, TimeType::DateTime, 6).expect("a year of four digits is a valid DATETIME")
}

/// Go `URL.JoinPath` of one path element.
fn join_path(url: &tidb_go_url::URL, name: &str) -> String {
    let mut url = url.clone();
    let path = String::from_utf8_lossy(&url.path).into_owned();
    url.path = tidb_objstore::gopath::clean(&format!("/{path}/{name}")).into_bytes();
    url.raw_path.clear();
    url.string()
}

/// Go `formReader4Capture`: the form for each TiProxy, each with its own
/// output directory on shared storage.
fn form_reader_4_capture(args: &Args, tiproxy_num: usize) -> Result<Vec<String>, DriverError> {
    let Some(output) = args.get(OUTPUT_KEY).filter(|output| !output.is_empty()) else {
        return Err(unknown("the output path for capture must be specified"));
    };
    let url = tidb_go_url::parse(output)
        .map_err(|error| unknown(format!("parse output path failed: {}", error.redact_url(tidb_ast::redact_url))))?;
    if tidb_objstore::is_local(&url) {
        return Ok(vec![get_form(args); tiproxy_num]);
    }
    Ok((0..tiproxy_num)
        .map(|i| {
            let mut args = args.clone();
            args.insert(OUTPUT_KEY, join_path(&url, &format!("{FILE_PREFIX}{i}")));
            get_form(&args)
        })
        .collect())
}

/// Go `formReader4Replay`: the same form for each TiProxy on local storage,
/// or one form for each `tiproxy-` directory of the shared storage.
fn form_reader_4_replay(
    ctx: &Context,
    args: &Args,
    tiproxy_num: usize,
    store: Option<&dyn Storage>,
) -> Result<Vec<String>, DriverError> {
    let Some(input) = args.get(INPUT_KEY).filter(|input| !input.is_empty()) else {
        return Err(unknown("the input path for replay must be specified"));
    };
    let backend = tidb_objstore::parse_backend(input, None)
        .map_err(|error| unknown(format!("parse input path failed: {error}")))?;
    // Go tests `ParseBackend(input).GetLocal()`, whose schemes are these.
    let url = tidb_objstore::parse_raw_url(input).map_err(|error| unknown(format!("parse input path failed: {error}")))?;
    if tidb_objstore::is_local(&url) {
        return Ok(vec![get_form(args); tiproxy_num]);
    }
    let opened;
    let store = match store {
        Some(store) => store,
        None => {
            opened = tidb_objstore::new_with_default_opt(ctx, &backend)
                .map_err(|error| unknown(format!("create storage for input failed: {error}")))?;
            &*opened
        }
    };
    let mut names = BTreeSet::new();
    let walked = store.walk_dir(
        ctx,
        Some(&WalkOption {
            obj_prefix: FILE_PREFIX.to_owned(),
            ..WalkOption::default()
        }),
        &mut |name, _| {
            if let Some((directory, _)) = name.split_once('/') {
                names.insert(directory.to_owned());
            }
            Ok(())
        },
    );
    store.close();
    walked.map_err(|error| unknown(format!("walk input path failed: {error}")))?;
    if names.is_empty() {
        return Err(unknown("no replay files found in the input path"));
    }
    Ok(names
        .iter()
        .map(|name| {
            let mut args = args.clone();
            args.insert(INPUT_KEY, join_path(&url, name));
            get_form(&args)
        })
        .collect())
}

#[cfg(test)]
#[path = "traffic_test.rs"]
mod tests;
