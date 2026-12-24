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

//! The typed form of Go `SQLKiller.HandleSignal`'s error that
//! `Tracker::consume` and the statement's checks return.

/// Why a statement stops at a consumption or a check: the two outcomes of
/// Go `SQLKiller.HandleSignal` the executor tells apart.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KillStop {
    /// `QueryMemoryExceeded`: `exeerrors.ErrMemoryExceedForQuery` (8175)
    /// for the connection Go's message names (`...try again.[conn=%d]`).
    MemoryExceedForQuery {
        /// The killer's connection id.
        conn_id: u64,
    },
    /// Any other pending kill signal, as the error the killer yields.
    Killed(tidb_mysql::errors::SqlError),
}

impl KillStop {
    /// Go `SQLKiller.HandleSignal` as the typed stop: `None` while no
    /// signal is pending. `HandleSignal` runs first: it is what notices that
    /// the client has gone.
    #[must_use]
    pub fn from_killer(killer: &tidb_sqlkiller::SqlKiller) -> Option<Self> {
        let error = killer.handle_signal()?;
        Some(match killer.get_kill_signal() {
            tidb_sqlkiller::KillSignal::QueryMemoryExceeded => KillStop::MemoryExceedForQuery {
                conn_id: killer.conn_id.load(std::sync::atomic::Ordering::SeqCst),
            },
            _ => KillStop::Killed(error.to_sql_error()),
        })
    }

    /// The statement error this stop reports: Go `SQLKiller.HandleSignal`'s
    /// error, `exeerrors.ErrMemoryExceedForQuery` rendered from the ported
    /// catalog for a memory kill.
    #[must_use]
    pub fn to_mysql_error(self) -> tidb_terror::MysqlError {
        match self {
            // Go `sqlkiller`: `exeerrors.ErrMemoryExceedForQuery.GenWithStackByArgs(connID)`.
            KillStop::MemoryExceedForQuery { conn_id } => tidb_terror::MysqlError::from_terror(
                &tidb_exeerrors::ERR_MEMORY_EXCEED_FOR_QUERY
                    .gen_with_stack_by_args(&[conn_id.into()]),
            ),
            KillStop::Killed(error) => tidb_terror::MysqlError::from_sql_error(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go `SQLKiller.HandleSignal` probes the connection itself: a statement
    /// whose only kill checks come through here stops when its client leaves.
    #[test]
    fn from_killer_notices_that_the_client_is_gone() {
        let killer = tidb_sqlkiller::SqlKiller::default();
        let _probe = killer.set_is_connection_alive(std::sync::Arc::new(|| false));
        let mut stop = None;
        for _ in 0..300 {
            stop = KillStop::from_killer(&killer);
            if stop.is_some() {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        let stop = stop.expect("the statement is interrupted");
        assert_eq!(stop.to_mysql_error().code, 1317);
    }
}
