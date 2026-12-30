// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go `pkg/server/handler/tikvhandler/tikv_handler.go:IngestConcurrencyHandler`.
use tidb_ingestor_ingestctrl::rate_limiter_param::IngestParam;

/// Go `IngestParam`'s string value.
fn param_name(param: IngestParam) -> &'static str {
    match param {
        IngestParam::MaxBatchSplitRanges => "max_batch_split_ranges",
        IngestParam::MaxSplitRangesPerSec => "max_split_ranges_per_sec",
        IngestParam::MaxInflight => "max_inflight",
        IngestParam::MaxPerSecond => "max_per_second",
    }
}
/// Go `IngestConcurrencyHandler.ServeHTTP` over the node's metadata owner.
pub(crate) fn ingest_response(
    r: &crate::http_status::Request<'_>,
    param: IngestParam,
) -> (u16, &'static str, String) {
    serve_http(param, r.method, r.body, |param, value| {
        let store = r.server.store.as_deref().ok_or_else(|| "the node has no store".to_owned())?;
        let mut current = None;
        tidb_kv::run_in_new_txn(&tidb_gocontext::Context::background(), store, value.is_some(), |_, txn| {
            let m = tidb_meta::transaction::Mutator::new(tidb_meta::transaction::KvTransaction::new(txn));
            match value {
                Some(value) => param.set(&m, value)?,
                None => current = param.get(&m)?,
            }
            Ok(())
        })
        .map_err(|error| error.to_string())?;
        Ok(current)
    })
}
/// Go `IngestConcurrencyHandler.ServeHTTP`: commit first, then publish local
/// parameters. GET always reads storage, including the `is_null` bit.
fn serve_http(
    param: IngestParam,
    method: &str,
    body: &str,
    mut access: impl FnMut(IngestParam, Option<f64>) -> Result<Option<f64>, String>,
) -> (u16, &'static str, String) {
    let result = match method {
        // Go `WriteData` of `{"value", "is_null"}`: keys sorted, a null
        // value read as 0.
        "GET" => access(param, None).map(|value| {
            crate::http_status::write_data(&format!(
                "{{\"is_null\":{},\"value\":{}}}",
                value.is_none(),
                tidb_stringutil::go_json_float(value.unwrap_or(0.0)),
            ))
        }),
        "POST" => {
            #[derive(serde::Deserialize, Default)]
            struct Payload {
                #[serde(default)]
                value: Option<f64>,
            }
            match crate::http_status::decode_body::<Payload>(body) {
                Err(error) => Err(error.text()),
                Ok(payload) => {
                    let value = payload.value.unwrap_or_default();
                    if value < 0.0 {
                        Err("value must be >= 0".to_owned())
                    } else {
                        access(param, Some(value)).map(|_| {
                            let old_value = param.update_global(value);
                            tidb_logutil::bg_logger().info(
                                "set ingest concurrency",
                                &[
                                    tidb_log::Field::new(
                                        "param",
                                        tidb_log::Value::Str(param_name(param).to_owned()),
                                    ),
                                    tidb_log::Field::new(
                                        "oldValue",
                                        tidb_log::Value::F64(old_value),
                                    ),
                                    tidb_log::Field::new("newValue", tidb_log::Value::F64(value)),
                                ],
                            );
                            crate::http_status::write_data("{\"message\":\"success\"}")
                        })
                    }
                }
            }
        }
        _ => {
            return (
                405,
                "text/plain; charset=utf-8",
                "method not allowed".into(),
            );
        }
    };
    match result {
        Ok(body) => (200, "application/json", body),
        Err(error) => (400, "text/plain; charset=utf-8", error),
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use tidb_meta::transaction::{MemoryTransaction, Mutator};
    /// Go `pkg/server/handler/tests/http_handler_serial_test.go:TestIngestParam`.
    /// Uses the real metadata encoding on both sides of each HTTP operation.
    #[test]
    fn test_ingest_param() {
        let m = Mutator::new(MemoryTransaction::default());
        tidb_ingestor_ingestctrl::rate_limiter_param::initialize_rate_limiter_param(&m).unwrap();
        for (param, default, modified) in [
            (IngestParam::MaxBatchSplitRanges, 2048.0, 1000.0),
            (IngestParam::MaxSplitRangesPerSec, 0.0, 2000.0),
            (IngestParam::MaxInflight, 0.0, 1000.0),
            (IngestParam::MaxPerSecond, 0.0, 2000.0),
        ] {
            let access = |p: IngestParam, v: Option<f64>| {
                if let Some(v) = v {
                    p.set(&m, v).map_err(|e| e.to_string())?;
                    Ok(None)
                } else {
                    p.get(&m).map_err(|e| e.to_string())
                }
            };
            let (status, _, body) = serve_http(param, "GET", "", access);
            assert_eq!(status, 200);
            // Go `WriteData`: `json.MarshalIndent(data, "", " ")`.
            assert_eq!(
                body,
                format!("{{\n \"is_null\": false,\n \"value\": {default}\n}}")
            );
            assert_eq!(
                serve_http(param, "POST", &format!("{{\"value\":{modified}}}"), access),
                (
                    200,
                    "application/json",
                    "{\n \"message\": \"success\"\n}".to_owned()
                )
            );
            let (status, _, body) = serve_http(param, "GET", "", access);
            assert_eq!(status, 200);
            let json: serde_json::Value = serde_json::from_str(&body).unwrap();
            assert_eq!(json["value"], modified);
        }
    }
}
