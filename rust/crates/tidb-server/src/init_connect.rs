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

//! Go `clientConn.initConnect` (`pkg/server/conn.go`): the `init_connect`
//! statements a new connection runs before it is told that it is ready.

use tidb_session::domain::resultset_source::ResultSetSource as _;
use tidb_store_driver_error::sql_query_error::SqlQueryError;

use crate::driver::QuerySession;

/// Rows read at a time from a result nobody looks at.
const DRAIN_ROWS: usize = 1024;

/// Go `handshake`'s use of `initConnect`: a statement that fails refuses the
/// connection with `ErrNewAbortingConnection`.
pub(crate) fn init_connect<S: QuerySession>(
    engine: &mut S,
    connection_id: u64,
    user: &str,
    peer_host: &str,
) -> Result<(), SqlQueryError> {
    let logger = tidb_logutil::with_conn_id(&tidb_logutil::bg_logger(), connection_id);
    run_init_connect(engine, &logger).map_err(|error| {
        logger.warn(
            "init_connect failed",
            &[tidb_log::Field::new(
                "error",
                tidb_log::Value::Str(error.error_string()),
            )],
        );
        tidb_terror::MysqlError::from_terror(
            &tidb_server_err::ERR_NEW_ABORTING_CONNECTION.fast_gen_by_args(&[
                connection_id.into(),
                "unconnected".into(),
                user.into(),
                peer_host.into(),
                "init_connect command failed".into(),
            ]),
        )
        .into()
    })
}

fn run_init_connect<S: QuerySession>(engine: &mut S, logger: &tidb_log::Logger) -> Result<(), SqlQueryError> {
    let Some(session) = engine.migration_session() else {
        return Ok(());
    };
    let statements = session
        .vars()
        .get_global("init_connect")
        .map_err(tidb_terror::MysqlError::from)?;
    // Go `skipInitConnect`.
    if statements.is_empty() || session.has_dynamic_privilege("CONNECTION_ADMIN", false) {
        return Ok(());
    }
    logger.debug("init_connect starting", &[]);
    for sql in engine.split_statements(&statements, true)? {
        let stmt = engine.parse_statement(&sql)?;
        // The results are of no interest, but lazy ones run as they are read.
        if let Some(mut result) = engine.execute_stmt(&sql, &stmt)? {
            let source = result.source();
            while !source.next_batch(DRAIN_ROWS)?.is_empty() {}
            source.close()?;
        }
    }
    logger.debug("init_connect complete", &[]);
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tidb_session::domain::cluster_session_node::DomainSessions as _;

    use crate::domain_test_support::{
        session_context, session_context_with_identity, ABC_HASH, SALT,
    };

    /// Go `clientConn.initConnect`: every statement of the variable runs for a
    /// new connection, except a `CONNECTION_ADMIN`'s, and one that fails
    /// refuses the connection.
    #[test]
    fn init_connect_runs_for_accounts_without_connection_admin() {
        let config = crate::parse_node_config([
            "tidb-server",
            "--store",
            "unistore",
            "-P",
            "0",
            "--socket",
            "",
        ])
        .unwrap();
        let users = Arc::new(
            tidb_session::domain::configured_user_store::ConfiguredUserStore::parse(&format!(
                "root\t%\tmysql_native_password\t{ABC_HASH}\n"
            ))
            .unwrap(),
        );
        let stack = tidb_session::domain::mock_store::unistore_cluster_session_stack_for_test(&config, &users, 0)
        .unwrap();
        let mut root = stack.factory.open_session(session_context(1351)).unwrap();
        root.run("create user ic1").unwrap();
        let mut connect = |value: &str, user: &str| {
            root.run(&format!("set global init_connect = '{value}'"))
                .unwrap();
            let context = if user == "root" {
                session_context(1352)
            } else {
                let identity = users
                    .authenticate_native(user, "127.0.0.1", &SALT, b"")
                    .expect("authenticated identity");
                session_context_with_identity(1352, identity)
            };
            let mut session = stack.factory.open_session(context).unwrap();
            super::init_connect(&mut session, 1352, user, "127.0.0.1").map(|()| {
                let tidb_session::StmtResult::Rows(rows) =
                    session.run("select @a + @b is null, @@autocommit").unwrap()
                else {
                    panic!("expected rows")
                };
                format!("{rows:?}")
            })
        };
        let unset = connect("", "ic1").unwrap();
        assert_ne!(connect("set @a = 1; set @b = 2", "ic1").unwrap(), unset);
        assert_eq!(connect("set @a = 1; set @b = 2", "root").unwrap(), unset);
        assert_ne!(connect("set autocommit = 0", "ic1").unwrap(), unset);
        // The failing statement needs its rows read.
        for value in ["select nosuch", "select 1; select cot(0)"] {
            let error = connect(value, "ic1").unwrap_err();
            assert_eq!(
                (error.code, error.message.as_str()),
                (1184, "Aborted connection 1352 to db: 'unconnected' user: 'ic1' host: '127.0.0.1' (init_connect command failed)")
            );
            assert!(connect(value, "root").is_ok());
        }
    }
}
