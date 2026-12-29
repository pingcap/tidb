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

//! Go `conn_stmt_retry.go`: one statement of a client, run again when its
//! transaction or TiFlash asks for it.

use tidb_terror::MysqlError;

use crate::conn::{ClientConn, MysqlConnectionError};
use crate::driver::{QuerySession, QuerySessionFactory};

/// Go `stmtRetrySafety`: whether a failed attempt may be repeated.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum StmtRetrySafety {
    /// Nothing of the attempt reached the client.
    Safe,
    /// The client has a part of the answer, or was asked for a file.
    Unsafe,
}

impl<F: QuerySessionFactory> ClientConn<'_, F> {
    /// Go `clientConn.runStmtWithRetry`: runs `attempt`, and once more when it
    /// failed before the client saw any of it and the transaction is ready to
    /// retry, or TiFlash timed out and may be left out. That attempt is told
    /// the timeout.
    ///
    /// Text statements start each attempt fresh. Binary prepared execution
    /// supplies statement-wide execution details (`same_ctx`).
    pub(crate) fn run_stmt_with_retry(
        &mut self,
        same_ctx: bool,
        mut attempt: impl FnMut(
            &mut Self,
            Option<&MysqlError>,
        ) -> (StmtRetrySafety, Result<(), MysqlConnectionError>),
    ) -> Result<(), MysqlConnectionError> {
        let (safety, result) = attempt(self, None);
        let Err(error) = result else { return Ok(()) };
        // The transaction classifies the error of an unsafe attempt too, and
        // its own error replaces the statement's.
        let cause = error.to_client_error();
        let retry_ready = self.ctx().retry_after_query_error(&cause)?;
        if safety == StmtRetrySafety::Unsafe {
            return Err(error);
        }
        let mut retry = |cc: &mut Self, tiflash_error: Option<&MysqlError>| {
            cc.ctx().with_write_retry_usage(same_ctx);
            let (_, result) = attempt(cc, tiflash_error);
            cc.ctx().clear_write_retry_usage();
            result
        };
        if retry_ready {
            let was_retrying = self.ctx().retrying();
            self.ctx().set_retrying(true);
            let result = retry(self, None);
            self.ctx().set_retrying(was_retrying);
            return result;
        }
        if !self.ctx().tiflash_fallback_allowed(cause.code) {
            return Err(error);
        }
        self.ctx().set_tiflash_fallback(true);
        let result = retry(self, Some(&cause));
        self.ctx().set_tiflash_fallback(false);
        result
    }
}
