// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go `DDLCheckHandler` and `collectRecordSetRows` in `tikv_handler.go`.

use axum::http::StatusCode;
use axum::response::IntoResponse;
use tidb_session::domain::cluster_session_node::DomainSessions;
use tidb_session::domain::resultset_source::ResultSetSource;

/// Go `collectRecordSetRows` / `session.ResultSetToStringSlice`.
fn collect_record_set_rows(
    result: &mut tidb_session::domain::session_api::QueryResult<'_>,
) -> Result<Vec<Vec<String>>, String> {
    let source = result.source();
    let collected = (|| {
        let mut rows = Vec::new();
        loop {
            let batch = source.next_batch(1024).map_err(|error| error.to_string())?;
            if batch.is_empty() {
                break;
            }
            for row in batch {
                rows.push(
                    row.iter()
                        .map(|datum| {
                            if matches!(datum, tidb_datatype::Datum::Null) {
                                Ok("<nil>".to_owned())
                            } else {
                                datum.sql_string().map_err(|error| error.to_string())
                            }
                        })
                        .collect::<Result<Vec<_>, String>>()?,
                );
            }
        }
        source.finish().map_err(|error| error.to_string())?;
        Ok(rows)
    })();
    let closed = source.close().map_err(|error| error.to_string());
    match collected {
        Ok(rows) => closed.map(|()| rows),
        Err(error) => Err(error),
    }
}

/// Go `DDLCheckHandler.ServeHTTP`: execution errors are diagnostic results;
/// session construction and record-set collection errors are HTTP errors.
pub(crate) fn ddl_check_response(r: &crate::http_status::Request<'_>) -> axum::response::Response {
    let (db, table, index) = (r.vars[0], r.vars[1], r.vars[2]);
    let result = (|| {
        if r.method != "POST" {
            return Err("This api only support POST method".to_owned());
        }
        let domain = crate::http_status::served(&r.server.keyspace_domain)?;
        let mut session = domain
            .open_system_session()
            .map_err(|error| error.to_string())?;
        session
            .set_internal_system_var("tidb_enable_fast_table_check", "ON")
            .map_err(|error| error.to_string())?;
        let sql = format!(
            "admin check index {}.{} {}",
            tidb_ast::back_quote(db),
            tidb_ast::back_quote(table),
            tidb_ast::back_quote(index)
        );
        let executed = session
            .parse_at_statement_boundary(&sql)
            .map_err(|error| {
                tidb_terror::MysqlError::unknown(error.to_string())
            })
            .and_then(|stmt| session.node_conn().execute_stmt(&sql, &stmt));
        let mut result =
            serde_json::json!({"db": db, "table": table, "index": index, "check_sql": sql});
        match executed {
            Err(error) => {
                result["result"] = "failed".into();
                result["error"] = error.to_string().into();
            }
            Ok(record_set) => {
                if let Some(mut record_set) = record_set {
                    let rows = collect_record_set_rows(&mut record_set)?;
                    if !rows.is_empty() {
                        result["rows"] = serde_json::to_value(rows).unwrap();
                    }
                }
                result["result"] = "success".into();
            }
        }
        Ok(result)
    })();
    match result {
        Ok(value) => (
            StatusCode::OK,
            [(axum::http::header::CONTENT_TYPE, "application/json")],
            tidb_stringutil::go_json_marshal(&value),
        )
            .into_response(),
        Err(error) => (StatusCode::BAD_REQUEST, error).into_response(),
    }
}
