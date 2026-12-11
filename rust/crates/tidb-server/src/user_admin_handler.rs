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

//! Go `pkg/server/handler/user_admin_handler.go` (2e822bc2d6f): the
//! internal user admin APIs of the status server (mTLS only):
//! `POST /internal/v1/users`, `POST /internal/v1/users/{username}/reset-password`,
//! `POST /internal/v1/users/{username}/roles` and
//! `DELETE /internal/v1/users/{username}`, each audited through the
//! extensions' statement events with its password redacted.

use axum::http::StatusCode;
use axum::response::IntoResponse;
use tidb_domain_core::domain::Domain;
use tidb_session::domain::cluster_session_node::DomainSessions;
use tidb_session::domain::resultset_source::ResultSetSource;
use tidb_sqlescape::SqlArg;
use tidb_terror::MysqlError;

const INTERNAL_USER_PARAM_ROUTE: &str = "/internal/v1/users";
const DEFAULT_USER_HOST: &str = "%";
const AUDIT_REDACTED_PASSWORD: &str = "******";
const USER_ADMIN_SESSION_ALIAS: &str = "status-api";
const USER_ADMIN_DELETE_LOCK: &str = "tidb_status_api_user_admin_delete";

const AUDIT_CREATE_USER_ACTION: &str = "STATUS API CREATE USER";
const AUDIT_RESET_PASSWORD_ACTION: &str = "STATUS API RESET PASSWORD";
const AUDIT_DROP_USER_ACTION: &str = "STATUS API DROP USER";
const AUDIT_GRANT_ROLE_ACTION: &str = "STATUS API GRANT ROLE";
const USER_ADMIN_LOCK_TIMEOUT_IN_SECONDS: i64 = 1;

/// Go `ErrNotValidPassword` and `exeerrors.ErrCannotUser`.
const ERR_NOT_VALID_PASSWORD: u16 = 1819;
const ERR_CANNOT_USER: u16 = 1396;

/// Go `StatusConnContext` / `requestTLSState` / `req.RemoteAddr`: what the
/// status listener knows of the request's connection.
#[derive(Clone, Debug, Default)]
pub(crate) struct StatusPeer {
    /// Go `req.RemoteAddr`.
    pub remote_addr: String,
    /// Whether the connection completed a TLS handshake.
    pub tls: bool,
    /// Go `clientCertCommonName`: the verified client certificate's CN.
    pub client_common_name: String,
}

/// The routes this module serves, Go's `router.Handle(...)` for them.
pub(crate) fn serve(
    path: &str,
    request: &str,
    domain: Option<&std::sync::Arc<Domain>>,
    peer: &StatusPeer,
) -> Option<axum::response::Response> {
    let route = path.split_once('?').map_or(path, |(route, _)| route);
    let rest = route.strip_prefix(INTERNAL_USER_PARAM_ROUTE)?;
    let handler = if rest.is_empty() {
        Handler::Create
    } else {
        let rest = rest.strip_prefix('/')?;
        let (username, tail) = rest
            .split_once('/')
            .map_or((rest, ""), |(user, tail)| (user, tail));
        // Gorilla's `{username}` matches one non-empty path segment.
        if username.is_empty() {
            return None;
        }
        let username = percent_decode(username);
        match tail {
            "" => Handler::Delete(username),
            "reset-password" => Handler::ResetPassword(username),
            "roles" => Handler::Roles(username),
            _ => return None,
        }
    };
    let method = request.split_whitespace().next().unwrap_or_default();
    let body = request.split_once("\r\n\r\n").map_or("", |(_, body)| body);
    let request = UserAdminRequest { method, body, peer };
    let config = tidb_config::config_tree::config::get_global_config();
    Some(match handler {
        Handler::Create => create_user(&request, domain, &config),
        Handler::Delete(username) => delete_user(&request, domain, &config, username.trim()),
        Handler::ResetPassword(username) => {
            reset_password(&request, domain, &config, username.trim())
        }
        Handler::Roles(username) => grant_roles(&request, domain, &config, username.trim()),
    })
}

enum Handler {
    Create,
    Delete(String),
    ResetPassword(String),
    Roles(String),
}

struct UserAdminRequest<'a> {
    method: &'a str,
    body: &'a str,
    peer: &'a StatusPeer,
}

/// Go `WriteErrorWithCode`: the status and `err.Error()`.
fn write_error_with_code(code: StatusCode, error: &str) -> axum::response::Response {
    (code, error.to_owned()).into_response()
}

/// Go `WriteData` of a value marshalled to `compact`.
fn write_data(compact: &str) -> axum::response::Response {
    (
        StatusCode::OK,
        [(axum::http::header::CONTENT_TYPE, "application/json")],
        crate::http_status::write_data(compact),
    )
        .into_response()
}

/// A JSON string literal, as Go's `json.Marshal` of a string field.
fn json_string(value: &str) -> String {
    serde_json::Value::String(value.to_owned()).to_string()
}

/// Go `statusResponse{Status, Message}`, marshalled in field order.
fn status_response(message: &str) -> String {
    format!(
        r#"{{"status":{},"message":{}}}"#,
        json_string("success"),
        json_string(message)
    )
}

/// Go `json.NewDecoder(req.Body).Decode(&payload)`, `io.EOF` accepted: the
/// first JSON value of the body, an empty body leaving the payload zero.
fn decode_body<T: serde::de::DeserializeOwned + Default>(body: &str) -> Result<T, String> {
    if body.trim().is_empty() {
        return Ok(T::default());
    }
    match serde_json::Deserializer::from_str(body)
        .into_iter::<T>()
        .next()
    {
        Some(Ok(value)) => Ok(value),
        Some(Err(error)) => Err(format!("invalid request body: {error}")),
        None => Ok(T::default()),
    }
}

/// Go `requireMTLS`: the status listener verifies client certificate CNs
/// only with a cluster CA and `cluster-verify-cn`.
fn require_mtls(config: &tidb_config::config_tree::config::Config) -> Result<(), String> {
    if !config.security.cluster_ssl_ca.is_empty() && !config.security.cluster_verify_cn.is_empty() {
        return Ok(());
    }
    Err("client certificate invalid or missing (mTLS failure)".to_owned())
}

/// Go `session.CreateSession(h.store)` and its `ExecuteInternal`.
struct AdminSession(tidb_session::Session);

impl AdminSession {
    fn open(domain: Option<&std::sync::Arc<Domain>>) -> Result<Self, String> {
        let domain = domain.ok_or_else(|| "the status server has no domain".to_owned())?;
        domain
            .open_system_session()
            .map(Self)
            .map_err(|error| MysqlError::from(error).error_string())
    }

    /// Go `ExecuteInternal(ctx, sql, args...)`: the statement's rows.
    fn execute(
        &mut self,
        sql: &str,
        args: &[SqlArg<'_>],
    ) -> Result<Vec<Vec<tidb_datatype::Datum>>, MysqlError> {
        let sql = tidb_sqlescape::escape_sql_text(sql, args)
            .map_err(|error| MysqlError::unknown(error.to_string()))?;
        let stmt = self
            .0
            .parse_at_statement_boundary(&sql)
            .map_err(|error| MysqlError::unknown(error.to_string()))?;
        let result = self
            .0
            .node_conn()
            .execute_stmt(&sql, &stmt)
            .map_err(MysqlError::from)?;
        let mut rows = Vec::new();
        if let Some(mut result) = result {
            let source = result.source();
            loop {
                let batch = source.next_batch(1024).map_err(MysqlError::from)?;
                if batch.is_empty() {
                    break;
                }
                rows.extend(batch);
            }
            source.finish().map_err(MysqlError::from)?;
            source.close().map_err(MysqlError::from)?;
        }
        Ok(rows)
    }

    /// Go `userHostExists`.
    fn user_host_exists(&mut self, username: &str, host: &str) -> Result<bool, MysqlError> {
        Ok(!self
            .execute(
                "SELECT 1 FROM mysql.user WHERE User = %? AND Host = %? LIMIT 1",
                &[
                    SqlArg::String(username.as_bytes()),
                    SqlArg::String(host.as_bytes()),
                ],
            )?
            .is_empty())
    }

    /// Go `countLoginCapableUsers`.
    fn count_login_capable_users(&mut self) -> Result<i64, MysqlError> {
        let rows = self.execute(
            "SELECT COUNT(*) FROM mysql.user WHERE Account_locked = 'N'",
            &[],
        )?;
        Ok(rows
            .first()
            .and_then(|row| row.first())
            .map_or(0, tidb_datatype::Datum::get_int64))
    }

    /// Go `se.GetAdvisoryLock(name, timeout)`: `GET_LOCK` over the same
    /// session-owned lock; a timeout is Go's `ErrLockWaitTimeout`.
    fn get_advisory_lock(&mut self, name: &str, timeout: i64) -> Result<(), MysqlError> {
        let rows = self.execute(
            "SELECT GET_LOCK(%?, %?)",
            &[SqlArg::String(name.as_bytes()), SqlArg::Signed(timeout)],
        )?;
        if rows
            .first()
            .and_then(|row| row.first())
            .map_or(0, tidb_datatype::Datum::get_int64)
            == 1
        {
            return Ok(());
        }
        Err(MysqlError::from_terror(
            &tidb_kv::tikv_errors::ERR_LOCK_WAIT_TIMEOUT,
        ))
    }

    /// Go `se.ReleaseAdvisoryLock(name)`.
    fn release_advisory_lock(&mut self, name: &str) {
        let _ = self.execute(
            "SELECT RELEASE_LOCK(%?)",
            &[SqlArg::String(name.as_bytes())],
        );
    }
}

fn reset_password(
    request: &UserAdminRequest<'_>,
    domain: Option<&std::sync::Arc<Domain>>,
    config: &tidb_config::config_tree::config::Config,
    username: &str,
) -> axum::response::Response {
    #[derive(serde::Deserialize, Default)]
    #[serde(default)]
    struct ResetPasswordRequest {
        new_password: String,
    }
    let audit_stmt = build_alter_user_password_audit_sql(username, DEFAULT_USER_HOST);
    let fail = |code: StatusCode, error: String| {
        audit_user_admin_stmt(request, &audit_stmt, Some(&error));
        write_error_with_code(code, &error)
    };
    if request.method != "POST" {
        return fail(
            StatusCode::METHOD_NOT_ALLOWED,
            "only POST is supported".to_owned(),
        );
    }
    if let Err(error) = require_mtls(config) {
        return fail(StatusCode::FORBIDDEN, error);
    }
    if username.is_empty() {
        return fail(StatusCode::BAD_REQUEST, "missing username".to_owned());
    }
    let payload: ResetPasswordRequest = match decode_body(request.body) {
        Ok(payload) => payload,
        Err(error) => return fail(StatusCode::BAD_REQUEST, error),
    };
    if payload.new_password.trim().is_empty() {
        return fail(StatusCode::BAD_REQUEST, "missing new_password".to_owned());
    }
    let mut se = match AdminSession::open(domain) {
        Ok(se) => se,
        Err(error) => return fail(StatusCode::INTERNAL_SERVER_ERROR, error),
    };
    match se.user_host_exists(username, DEFAULT_USER_HOST) {
        Err(error) => return fail(StatusCode::INTERNAL_SERVER_ERROR, error.error_string()),
        Ok(false) => return fail(StatusCode::NOT_FOUND, "user not found".to_owned()),
        Ok(true) => {}
    }
    if let Err(error) = se.execute(
        "ALTER USER %?@%? IDENTIFIED BY %?",
        &[
            SqlArg::String(username.as_bytes()),
            SqlArg::String(DEFAULT_USER_HOST.as_bytes()),
            SqlArg::String(payload.new_password.as_bytes()),
        ],
    ) {
        return fail(StatusCode::INTERNAL_SERVER_ERROR, error.error_string());
    }
    audit_user_admin_stmt(request, &audit_stmt, None);
    tidb_logutil::bg_logger().info(
        "internal user password reset",
        &[tidb_log::Field::new(
            "user",
            tidb_log::Value::Str(username.to_owned()),
        )],
    );
    write_data(&status_response("Password reset done."))
}

fn delete_user(
    request: &UserAdminRequest<'_>,
    domain: Option<&std::sync::Arc<Domain>>,
    config: &tidb_config::config_tree::config::Config,
    username: &str,
) -> axum::response::Response {
    let audit_stmt = build_drop_user_audit_sql(username);
    let fail = |code: StatusCode, error: String| {
        audit_user_admin_stmt(request, &audit_stmt, Some(&error));
        write_error_with_code(code, &error)
    };
    if request.method != "DELETE" {
        return fail(
            StatusCode::METHOD_NOT_ALLOWED,
            "only DELETE is supported".to_owned(),
        );
    }
    if let Err(error) = require_mtls(config) {
        return fail(StatusCode::FORBIDDEN, error);
    }
    if username.is_empty() {
        return fail(StatusCode::BAD_REQUEST, "missing username".to_owned());
    }
    let mut se = match AdminSession::open(domain) {
        Ok(se) => se,
        Err(error) => return fail(StatusCode::INTERNAL_SERVER_ERROR, error),
    };
    if let Err(error) =
        se.get_advisory_lock(USER_ADMIN_DELETE_LOCK, USER_ADMIN_LOCK_TIMEOUT_IN_SECONDS)
    {
        // Go `errors.Annotate(err, "failed to acquire user admin delete lock")`.
        return fail(
            StatusCode::CONFLICT,
            format!(
                "failed to acquire user admin delete lock: {}",
                error.error_string()
            ),
        );
    }
    let response = (|| {
        match se.user_host_exists(username, DEFAULT_USER_HOST) {
            Err(error) => return fail(StatusCode::INTERNAL_SERVER_ERROR, error.error_string()),
            Ok(false) => {
                audit_user_admin_stmt(request, &audit_stmt, None);
                return StatusCode::NO_CONTENT.into_response();
            }
            Ok(true) => {}
        }
        match se.count_login_capable_users() {
            Err(error) => return fail(StatusCode::INTERNAL_SERVER_ERROR, error.error_string()),
            Ok(users) if users <= 1 => {
                return fail(
                    StatusCode::CONFLICT,
                    "user cannot be deleted: last user".to_owned(),
                );
            }
            Ok(_) => {}
        }
        if let Err(error) = se.execute(
            "DROP USER %?@%?",
            &[
                SqlArg::String(username.as_bytes()),
                SqlArg::String(DEFAULT_USER_HOST.as_bytes()),
            ],
        ) {
            return fail(StatusCode::CONFLICT, error.error_string());
        }
        audit_user_admin_stmt(request, &audit_stmt, None);
        tidb_logutil::bg_logger().info(
            "internal user deleted",
            &[tidb_log::Field::new(
                "user",
                tidb_log::Value::Str(username.to_owned()),
            )],
        );
        StatusCode::NO_CONTENT.into_response()
    })();
    se.release_advisory_lock(USER_ADMIN_DELETE_LOCK);
    response
}

fn create_user(
    request: &UserAdminRequest<'_>,
    domain: Option<&std::sync::Arc<Domain>>,
    config: &tidb_config::config_tree::config::Config,
) -> axum::response::Response {
    #[derive(serde::Deserialize, Default)]
    #[serde(default)]
    struct CreateUserRequest {
        username: String,
        password: String,
    }
    let mut audit_stmt = AUDIT_CREATE_USER_ACTION.to_owned();
    let fail = |audit_stmt: &str, code: StatusCode, error: String| {
        audit_user_admin_stmt(request, audit_stmt, Some(&error));
        write_error_with_code(code, &error)
    };
    if request.method != "POST" {
        return fail(
            &audit_stmt,
            StatusCode::METHOD_NOT_ALLOWED,
            "only POST is supported".to_owned(),
        );
    }
    if let Err(error) = require_mtls(config) {
        return fail(&audit_stmt, StatusCode::FORBIDDEN, error);
    }
    let payload: CreateUserRequest = match decode_body(request.body) {
        Ok(payload) => payload,
        Err(error) => return fail(&audit_stmt, StatusCode::BAD_REQUEST, error),
    };
    let username = payload.username.trim();
    let password = payload.password.as_str();
    audit_stmt = build_create_user_audit_sql(username, DEFAULT_USER_HOST);
    if username.is_empty() || password.trim().is_empty() {
        return fail(
            &audit_stmt,
            StatusCode::BAD_REQUEST,
            "missing username or password".to_owned(),
        );
    }
    let mut se = match AdminSession::open(domain) {
        Ok(se) => se,
        Err(error) => return fail(&audit_stmt, StatusCode::INTERNAL_SERVER_ERROR, error),
    };
    match se.user_host_exists(username, DEFAULT_USER_HOST) {
        Err(error) => {
            return fail(
                &audit_stmt,
                StatusCode::INTERNAL_SERVER_ERROR,
                error.error_string(),
            )
        }
        Ok(true) => {
            return fail(
                &audit_stmt,
                StatusCode::CONFLICT,
                "user already exists".to_owned(),
            )
        }
        Ok(false) => {}
    }
    if let Err(error) = se.execute(
        "CREATE USER %?@%? IDENTIFIED BY %?",
        &[
            SqlArg::String(username.as_bytes()),
            SqlArg::String(DEFAULT_USER_HOST.as_bytes()),
            SqlArg::String(password.as_bytes()),
        ],
    ) {
        let code = match error.code {
            ERR_NOT_VALID_PASSWORD => StatusCode::BAD_REQUEST,
            ERR_CANNOT_USER => StatusCode::CONFLICT,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        return fail(&audit_stmt, code, error.error_string());
    }
    audit_user_admin_stmt(request, &audit_stmt, None);
    tidb_logutil::bg_logger().info(
        "internal user created",
        &[tidb_log::Field::new(
            "user",
            tidb_log::Value::Str(username.to_owned()),
        )],
    );
    // Go `createUserResponse`, `time.Now().UTC().Format(time.RFC3339)`.
    let created_at = chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
    // Go `createUserResponse{Status, Username, CreatedAt}`, in field order.
    let response = format!(
        r#"{{"status":{},"username":{},"created_at":{}}}"#,
        json_string("success"),
        json_string(username),
        json_string(&created_at)
    );
    (
        StatusCode::CREATED,
        [(axum::http::header::CONTENT_TYPE, "application/json")],
        crate::http_status::write_data(&response),
    )
        .into_response()
}

fn grant_roles(
    request: &UserAdminRequest<'_>,
    domain: Option<&std::sync::Arc<Domain>>,
    config: &tidb_config::config_tree::config::Config,
    username: &str,
) -> axum::response::Response {
    #[derive(serde::Deserialize, Default)]
    #[serde(default)]
    struct BindRolesRequest {
        roles: Vec<String>,
        role: String,
    }
    let mut audit_stmt = AUDIT_GRANT_ROLE_ACTION.to_owned();
    let fail = |audit_stmt: &str, code: StatusCode, error: String| {
        audit_user_admin_stmt(request, audit_stmt, Some(&error));
        write_error_with_code(code, &error)
    };
    if request.method != "POST" {
        return fail(
            &audit_stmt,
            StatusCode::METHOD_NOT_ALLOWED,
            "only POST is supported".to_owned(),
        );
    }
    if let Err(error) = require_mtls(config) {
        return fail(&audit_stmt, StatusCode::FORBIDDEN, error);
    }
    if username.is_empty() {
        return fail(
            &audit_stmt,
            StatusCode::BAD_REQUEST,
            "missing username".to_owned(),
        );
    }
    let mut payload: BindRolesRequest = match decode_body(request.body) {
        Ok(payload) => payload,
        Err(error) => return fail(&audit_stmt, StatusCode::BAD_REQUEST, error),
    };
    if !payload.role.is_empty() {
        payload.roles.push(std::mem::take(&mut payload.role));
    }
    let roles = normalize_role_list(&payload.roles);
    if roles.is_empty() {
        return fail(
            &audit_stmt,
            StatusCode::BAD_REQUEST,
            "roles must not be empty".to_owned(),
        );
    }
    let role_idents = match parse_role_list(&roles) {
        Ok(idents) => idents,
        Err(error) => return fail(&audit_stmt, StatusCode::BAD_REQUEST, error),
    };
    audit_stmt = build_grant_role_sql(
        &role_idents[0].0,
        &role_idents[0].1,
        username,
        DEFAULT_USER_HOST,
    );
    let mut se = match AdminSession::open(domain) {
        Ok(se) => se,
        Err(error) => return fail(&audit_stmt, StatusCode::INTERNAL_SERVER_ERROR, error),
    };
    match se.user_host_exists(username, DEFAULT_USER_HOST) {
        Err(error) => {
            return fail(
                &audit_stmt,
                StatusCode::INTERNAL_SERVER_ERROR,
                error.error_string(),
            )
        }
        Ok(false) => {
            return fail(
                &audit_stmt,
                StatusCode::NOT_FOUND,
                "user not found".to_owned(),
            )
        }
        Ok(true) => {}
    }
    for (name, host) in &role_idents {
        let stmt_text = build_grant_role_sql(name, host, username, DEFAULT_USER_HOST);
        if let Err(error) = se.execute(
            "GRANT %?@%? TO %?@%?",
            &[
                SqlArg::String(name.as_bytes()),
                SqlArg::String(host.as_bytes()),
                SqlArg::String(username.as_bytes()),
                SqlArg::String(DEFAULT_USER_HOST.as_bytes()),
            ],
        ) {
            return fail(
                &stmt_text,
                StatusCode::INTERNAL_SERVER_ERROR,
                error.error_string(),
            );
        }
        audit_user_admin_stmt(request, &stmt_text, None);
    }
    tidb_logutil::bg_logger().info(
        "internal roles granted",
        &[
            tidb_log::Field::new("user", tidb_log::Value::Str(username.to_owned())),
            tidb_log::Field::new(
                "roles",
                tidb_log::Value::Str(format!("[{}]", roles.join(" "))),
            ),
        ],
    );
    write_data(&status_response("Roles granted to user."))
}

/// Go `normalizeRoleList`.
fn normalize_role_list(roles: &[String]) -> Vec<String> {
    let mut out: Vec<String> = Vec::with_capacity(roles.len());
    for role in roles {
        let role = role.trim();
        if role.is_empty() || out.iter().any(|seen| seen == role) {
            continue;
        }
        out.push(role.to_owned());
    }
    out
}

/// Go `parseRoleList`.
fn parse_role_list(roles: &[String]) -> Result<Vec<(String, String)>, String> {
    roles.iter().map(|role| split_role(role)).collect()
}

/// Go `splitRole`.
fn split_role(role: &str) -> Result<(String, String), String> {
    if role.matches('@').count() > 1 {
        return Err(format!("invalid role format {role:?}"));
    }
    let Some(at) = role.find('@') else {
        return Ok((role.to_owned(), DEFAULT_USER_HOST.to_owned()));
    };
    if at == 0 || at == role.len() - 1 {
        return Err(format!("invalid role format {role:?}"));
    }
    Ok((role[..at].to_owned(), role[at + 1..].to_owned()))
}

/// Go `buildAlterUserPasswordAuditSQL`.
fn build_alter_user_password_audit_sql(username: &str, host: &str) -> String {
    if username.trim().is_empty() {
        return AUDIT_RESET_PASSWORD_ACTION.to_owned();
    }
    tidb_sqlescape::must_escape_sql_text(
        "ALTER USER %?@%? IDENTIFIED BY %?",
        &[
            SqlArg::String(username.as_bytes()),
            SqlArg::String(host.as_bytes()),
            SqlArg::String(AUDIT_REDACTED_PASSWORD.as_bytes()),
        ],
    )
}

/// Go `buildCreateUserAuditSQL`.
fn build_create_user_audit_sql(username: &str, host: &str) -> String {
    if username.trim().is_empty() {
        return AUDIT_CREATE_USER_ACTION.to_owned();
    }
    tidb_sqlescape::must_escape_sql_text(
        "CREATE USER %?@%? IDENTIFIED BY %?",
        &[
            SqlArg::String(username.as_bytes()),
            SqlArg::String(host.as_bytes()),
            SqlArg::String(AUDIT_REDACTED_PASSWORD.as_bytes()),
        ],
    )
}

/// Go `buildDropUserAuditSQL`.
fn build_drop_user_audit_sql(username: &str) -> String {
    if username.trim().is_empty() {
        return AUDIT_DROP_USER_ACTION.to_owned();
    }
    tidb_sqlescape::must_escape_sql_text(
        "DROP USER %?@%?",
        &[
            SqlArg::String(username.as_bytes()),
            SqlArg::String(DEFAULT_USER_HOST.as_bytes()),
        ],
    )
}

/// Go `buildGrantRoleSQL`.
fn build_grant_role_sql(
    role_name: &str,
    role_host: &str,
    username: &str,
    user_host: &str,
) -> String {
    tidb_sqlescape::must_escape_sql_text(
        "GRANT %?@%? TO %?@%?",
        &[
            SqlArg::String(role_name.as_bytes()),
            SqlArg::String(role_host.as_bytes()),
            SqlArg::String(username.as_bytes()),
            SqlArg::String(user_host.as_bytes()),
        ],
    )
}

/// Go `auditUserAdminStmt`: the statement event of an admin action. The
/// statement text is already redacted; a real password never reaches it.
fn audit_user_admin_stmt(request: &UserAdminRequest<'_>, stmt_text: &str, error: Option<&str>) {
    let extensions = match tidb_extension::get_extensions() {
        Ok(Some(extensions)) => extensions,
        Ok(None) => return,
        Err(error) => {
            tidb_logutil::bg_logger().warn(
                "failed to get extensions for audit log",
                &[tidb_log::Field::new(
                    "error",
                    tidb_log::Value::Str(format!("{error:?}")),
                )],
            );
            return;
        }
    };
    let session_extensions = extensions.new_session_extensions();
    if !session_extensions.has_stmt_event_listeners() {
        return;
    }
    let (normalized, digest) = tidb_parser::normalize_digest(stmt_text);
    let (user, connection_info) = audit_user_from_request(request.peer);
    let info = UserAdminStmtEventInfo {
        user,
        connection_info,
        stmt_node: parse_stmt_node(stmt_text),
        original_text: stmt_text.to_owned(),
        normalized,
        digest,
        error: error.map(str::to_owned),
    };
    let tp = if error.is_some() {
        tidb_extension::StmtEventTp::Error
    } else {
        tidb_extension::StmtEventTp::Success
    };
    session_extensions.on_stmt_event(tp, &info);
}

/// Go `parseStmtNode`: the statement, its authentication cleared so audit
/// extensions log the already-redacted text instead of only a digest.
fn parse_stmt_node(sql: &str) -> Option<tidb_ast::Stmt> {
    if sql.trim().is_empty() {
        return None;
    }
    let mut stmt = tidb_parser::parse(sql).ok()?;
    match &mut stmt {
        tidb_ast::Stmt::Admin(admin) => match admin.as_mut() {
            tidb_ast::AdminStmt::CreateUser { users, .. } => {
                for spec in users {
                    spec.auth = None;
                }
            }
            tidb_ast::AdminStmt::AlterUser(alter) => {
                for spec in &mut alter.users {
                    spec.auth = None;
                }
            }
            _ => {}
        },
        _ => {}
    }
    Some(stmt)
}

/// Go `auditUserFromRequest`.
fn audit_user_from_request(
    peer: &StatusPeer,
) -> (
    Option<tidb_parser::auth::UserIdentity>,
    Option<tidb_variable::connection_info::ConnectionInfo>,
) {
    let (host, port) = split_host_port(&peer.remote_addr);
    let user = peer.client_common_name.clone();
    let connection_type = if peer.tls {
        tidb_variable::connection_info::CONN_TYPE_TLS
    } else {
        tidb_variable::connection_info::CONN_TYPE_SOCKET
    };
    let connection_info = tidb_variable::connection_info::ConnectionInfo {
        user: user.clone(),
        host: host.clone(),
        client_ip: host.clone(),
        client_port: port,
        connection_type: connection_type.to_owned(),
        ..Default::default()
    };
    let identity = tidb_parser::auth::UserIdentity {
        username: user.clone(),
        hostname: host.clone(),
        auth_username: user,
        auth_hostname: host,
        ..Default::default()
    };
    (Some(identity), Some(connection_info))
}

/// Go `splitHostPort`.
fn split_host_port(addr: &str) -> (String, String) {
    if addr.is_empty() {
        return (String::new(), String::new());
    }
    match addr.parse::<std::net::SocketAddr>() {
        Ok(addr) => (addr.ip().to_string(), addr.port().to_string()),
        Err(_) => (addr.to_owned(), String::new()),
    }
}

/// Gorilla's path variable, percent-decoded as `r.URL.Path` is.
fn percent_decode(segment: &str) -> String {
    let bytes = segment.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 3 <= bytes.len() {
            if let Ok(byte) = u8::from_str_radix(&segment[i + 1..i + 3], 16) {
                out.push(byte);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Go `userAdminStmtEventInfo`.
struct UserAdminStmtEventInfo {
    user: Option<tidb_parser::auth::UserIdentity>,
    connection_info: Option<tidb_variable::connection_info::ConnectionInfo>,
    stmt_node: Option<tidb_ast::Stmt>,
    original_text: String,
    normalized: String,
    digest: tidb_parser::Digest,
    error: Option<String>,
}

impl tidb_extension::StmtEventInfo for UserAdminStmtEventInfo {
    fn user(&self) -> Option<&tidb_parser::auth::UserIdentity> {
        self.user.as_ref()
    }
    fn active_roles(&self) -> &[tidb_parser::auth::RoleIdentity] {
        &[]
    }
    fn current_db(&self) -> &str {
        ""
    }
    fn connection_info(&self) -> Option<&tidb_variable::connection_info::ConnectionInfo> {
        self.connection_info.as_ref()
    }
    fn session_alias(&self) -> &str {
        USER_ADMIN_SESSION_ALIAS
    }
    fn stmt_node(&self) -> Option<&tidb_ast::Stmt> {
        self.stmt_node.as_ref()
    }
    fn execute_stmt_node(&self) -> Option<&tidb_ast::Stmt> {
        None
    }
    fn execute_prepared_stmt(&self) -> Option<&tidb_ast::Stmt> {
        None
    }
    fn prepared_params(&self) -> &[tidb_datatype::Datum] {
        &[]
    }
    fn original_text(&self) -> &str {
        &self.original_text
    }
    fn sql_digest(&self) -> (&str, Option<&tidb_parser::Digest>) {
        (&self.normalized, Some(&self.digest))
    }
    fn affected_rows(&self) -> u64 {
        0
    }
    fn related_tables(&self) -> &[tidb_stmtsummary::statement_summary::TableEntry] {
        &[]
    }
    fn get_error(&self) -> Option<&str> {
        self.error.as_deref()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go's audit text carries `******`, never the password.
    #[test]
    fn audit_statements_are_redacted() {
        assert_eq!(
            build_create_user_audit_sql("testuser", "%"),
            "CREATE USER 'testuser'@'%' IDENTIFIED BY '******'"
        );
        assert_eq!(
            build_alter_user_password_audit_sql("testuser", "%"),
            "ALTER USER 'testuser'@'%' IDENTIFIED BY '******'"
        );
        assert_eq!(
            build_create_user_audit_sql(" ", "%"),
            AUDIT_CREATE_USER_ACTION
        );
        assert_eq!(
            build_alter_user_password_audit_sql("", "%"),
            AUDIT_RESET_PASSWORD_ACTION
        );
        assert_eq!(build_drop_user_audit_sql("u"), "DROP USER 'u'@'%'");
        assert_eq!(build_drop_user_audit_sql(""), AUDIT_DROP_USER_ACTION);
        assert_eq!(
            build_grant_role_sql("r", "%", "u", "%"),
            "GRANT 'r'@'%' TO 'u'@'%'"
        );
        // The parsed node keeps no authentication string for audit extensions.
        let Some(tidb_ast::Stmt::Admin(admin)) =
            parse_stmt_node(&build_create_user_audit_sql("u", "%"))
        else {
            panic!("a CREATE USER statement");
        };
        let tidb_ast::AdminStmt::CreateUser { users, .. } = admin.as_ref() else {
            panic!("CREATE USER")
        };
        assert!(users.iter().all(|spec| spec.auth.is_none()));
    }

    /// Go `normalizeRoleList` and `splitRole`.
    #[test]
    fn roles_are_normalized_and_split() {
        let roles: Vec<String> = [" r1 ", "r1", "", "r2@h"]
            .iter()
            .map(|role| (*role).to_owned())
            .collect();
        assert_eq!(normalize_role_list(&roles), ["r1", "r2@h"]);
        assert_eq!(split_role("r"), Ok(("r".to_owned(), "%".to_owned())));
        assert_eq!(split_role("r@h"), Ok(("r".to_owned(), "h".to_owned())));
        for bad in ["@h", "r@", "a@b@c"] {
            assert_eq!(split_role(bad), Err(format!("invalid role format {bad:?}")));
        }
        assert_eq!(percent_decode("a%40b"), "a@b");
    }
}
