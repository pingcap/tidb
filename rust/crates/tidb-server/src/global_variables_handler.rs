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

//! Go `pkg/server/handler/tikvhandler/global_variables.go` (dc52119f4a5):
//! the NextGen `GET /variables/global` API, every global variable with its
//! sensitive values masked.

use std::collections::BTreeMap;

use axum::http::StatusCode;
use axum::response::IntoResponse;
use tidb_domain_core::domain::Domain;
use tidb_session::domain::cluster_session_node::DomainSessions;

const ROUTE: &str = "/variables/global";

/// Go `Server.startHTTPServer`'s NextGen `router.Handle("/variables/global",
/// ...).Methods(http.MethodGet)` over `GlobalVariablesHandler.ServeHTTP`.
pub(crate) fn serve(
    path: &str,
    request: &str,
    domain: Option<&std::sync::Arc<Domain>>,
) -> Option<axum::response::Response> {
    if !tidb_config_kerneltype::is_next_gen()
        || path.split_once('?').map_or(path, |(route, _)| route) != ROUTE
    {
        return None;
    }
    // Gorilla's route matches the path but not another method: 405 with no
    // body.
    if request.split_whitespace().next() != Some("GET") {
        return Some(StatusCode::METHOD_NOT_ALLOWED.into_response());
    }
    let domain = domain?;
    let failed = || {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            [(axum::http::header::CACHE_CONTROL, "no-store")],
            "unable to read global variables",
        )
            .into_response()
    };
    let session = match domain.open_system_session() {
        Ok(session) => session,
        Err(error) => {
            tidb_logutil::bg_logger().error(
                "unable to create session for global variables",
                &[tidb_log::Field::new(
                    "error",
                    tidb_log::Value::Str(error.to_string()),
                )],
            );
            return Some(failed());
        }
    };
    let globals = session.vars().global_sysvars();
    let noop_enabled =
        tidb_vardef::ENABLE_NOOP_VARIABLES.load(std::sync::atomic::Ordering::Acquire);
    let mut values = BTreeMap::new();
    for sys_var in tidb_variable::sysvar::sys_vars() {
        if sys_var.scope == tidb_variable::sysvar::SCOPE_SESSION
            || (sys_var.is_noop() && !noop_enabled)
        {
            continue;
        }
        let value = match globals.get(sys_var.name) {
            Ok(value) => value,
            Err(error) => {
                tidb_logutil::bg_logger().error(
                    "unable to read global variable",
                    &[
                        tidb_log::Field::new("name", tidb_log::Value::Str(sys_var.name.to_owned())),
                        tidb_log::Field::new("error", tidb_log::Value::Str(format!("{error:?}"))),
                    ],
                );
                return Some(failed());
            }
        };
        // Getters do not uniformly hide secrets: fully mask a non-empty
        // sensitive value, keeping an empty one as unset.
        let value = if sys_var.is_sensitive() && !value.is_empty() {
            tidb_vardef::MASK_PWD.to_owned()
        } else {
            value
        };
        values.insert(sys_var.name, value);
    }
    let body = crate::http_status::write_data(&serde_json::to_string(&values).unwrap_or_default());
    Some(
        (
            StatusCode::OK,
            [
                (axum::http::header::CACHE_CONTROL, "no-store"),
                (axum::http::header::CONTENT_TYPE, "application/json"),
            ],
            body,
        )
            .into_response(),
    )
}
