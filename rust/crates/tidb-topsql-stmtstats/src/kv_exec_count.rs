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

//! Go `kv_exec_count.go`: counting SQL executions in the kv dimension.
//!
//! The statement-owned handle is captured before executor admission and bound
//! to ordinary, coprocessor and MPP request dispatch. It preserves Go's admission
//! and per-RPC enable checks without introducing another transport wrapper.

use std::collections::HashSet;
use std::sync::Arc;
use tidb_goruntime::sync::Mutex;

use super::stmtstats::{new_sql_plan_digest, SqlPlanDigest, StatementStats};
use tidb_topsql_state::top_sql_enabled;

/// Statement-owned reference captured during construction and initialized at
/// executor admission. Copies share the original counter; a new statement gets
/// a new reference even when the transaction and transport are reused.
#[derive(Clone, Debug, Default)]
pub struct KvExecCounterHandle(Arc<StatementKvExecCounter>);

/// The statement's counter, set at executor admission. It is itself the
/// interceptor its requests run in, so binding it makes nothing.
#[derive(Debug, Default)]
struct StatementKvExecCounter(std::sync::OnceLock<Arc<KvExecCounter>>);

impl PartialEq for KvExecCounterHandle {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}
impl Eq for KvExecCounterHandle {}

impl KvExecCounterHandle {
    /// Publishes Go's single execution counter at executor admission.
    pub fn initialize(&self, stats: &Arc<StatementStats>, sql: &[u8], plan: &[u8]) {
        self.0 .0
            .get_or_init(|| stats.create_kv_exec_counter(sql, plan));
    }

    /// The next statement's counter: this one emptied in place, or a new one
    /// while a request of the last statement still holds it.
    #[must_use]
    pub fn for_next_statement(mut self) -> Self {
        match Arc::get_mut(&mut self.0) {
            Some(counter) => counter.0 = std::sync::OnceLock::new(),
            None => self = Self::default(),
        }
        self
    }

    /// Go `KvExecCounter.RPCInterceptor`: the client-go interceptor, bound to
    /// a transaction, snapshot or request ctx, that marks each RPC's target
    /// before the RPC is sent.
    #[must_use]
    pub fn rpc_interceptor(&self) -> tikv_client::RpcInterceptorHandle {
        Arc::clone(&self.0) as tikv_client::RpcInterceptorHandle
    }

    /// Runs the source interceptor's current-enable check before marking a target.
    pub fn mark(&self, target: &str) {
        self.0.mark(target);
    }
}

impl StatementKvExecCounter {
    fn mark(&self, target: &str) {
        if top_sql_enabled() {
            if let Some(counter) = self.0.get() {
                counter.mark(target);
            }
        }
    }
}

impl tikv_client::RpcInterceptor for StatementKvExecCounter {
    fn name(&self) -> &str {
        "kv-exec-counter"
    }

    fn is_passthrough(&self) -> bool {
        !top_sql_enabled()
    }

    fn wrap<'a>(
        &'a self,
        target: &'a str,
        _request: &'a dyn tikv_client::tikv::Request,
        next: tikv_client::RpcNext<'a>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = tikv_client::RpcDispatchResult> + Send + 'a>> {
        self.mark(target);
        next()
    }
}

/// Go `KvExecCounter`: counts the number of SQL executions of the kv layer.
///
/// It calls `StatementStats::add_kv_exec_count` at the right time so that the
/// "SQL execution count of TiKV" semantic holds.
#[derive(Debug)]
pub struct KvExecCounter {
    stats: Arc<StatementStats>,
    /// Go's `marked map[string]struct{}` — a `HashSet<Target>`.
    marked: Mutex<HashSet<String>>,
    digest: SqlPlanDigest,
}

impl StatementStats {
    /// Go `StatementStats.CreateKvExecCounter`: creates an associated
    /// [`KvExecCounter`].
    ///
    /// The created counter can only be used during a single statement
    /// execution and cannot be reused.
    pub fn create_kv_exec_counter(
        self: &Arc<Self>,
        sql_digest: &[u8],
        plan_digest: &[u8],
    ) -> Arc<KvExecCounter> {
        Arc::new(KvExecCounter {
            stats: Arc::clone(self),
            digest: new_sql_plan_digest(sql_digest, plan_digest),
            marked: Mutex::new(HashSet::new()),
        })
    }
}

impl KvExecCounter {
    /// Go's `mark`: marks this target during the current execution of the
    /// statement. If the target is marked for the first time, the number of
    /// executions is increased. Thread-safe.
    pub fn mark(&self, target: &str) {
        let first_mark = self
            .marked
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(target.to_owned());
        if first_mark {
            self.stats.add_kv_exec_count(
                self.digest.sql_digest.as_bytes(),
                self.digest.plan_digest.as_bytes(),
                target,
                1,
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::stmtstats::create_statement_stats;
    use super::super::test_support::{global_test_guard, reset_topsql_state, sql_plan_digest};
    use tidb_topsql_state::enable_top_sql;

    // Go `TestKvExecCounter`.
    #[test]
    fn kv_exec_counter() {
        let _guard = global_test_guard();
        reset_topsql_state();
        enable_top_sql();
        let stats = create_statement_stats();
        let counter = super::KvExecCounterHandle::default();
        counter.initialize(&stats, b"SQL-1", b"");
        for _ in 0..10 {
            counter.mark("TIKV-1");
            counter.clone().mark("TIKV-2");
        }
        tidb_topsql_state::disable_top_sql();
        counter.mark("TIKV-3");
        let inner = stats.lock();
        let data = &inner.data;
        assert!(data.contains_key(&sql_plan_digest("SQL-1", "")));
        let counts = &data[&sql_plan_digest("SQL-1", "")]
            .kv_stats_item
            .kv_exec_count;
        assert_eq!(counts.len(), 2);
        assert_eq!(counts["TIKV-1"], 1);
        assert_eq!(counts["TIKV-2"], 1);
        reset_topsql_state();
    }

    /// A statement reuses its predecessor's counter, unless a late request
    /// still holds that one: its marks must not count for the new statement.
    #[test]
    fn the_next_statement_reuses_a_counter_nothing_else_holds() {
        let _guard = global_test_guard();
        reset_topsql_state();
        enable_top_sql();
        let stats = create_statement_stats();
        let first = super::KvExecCounterHandle::default();
        let address = std::sync::Arc::as_ptr(&first.0);
        first.initialize(&stats, b"SQL-1", b"");
        let second = first.for_next_statement();
        assert_eq!(std::sync::Arc::as_ptr(&second.0), address);
        second.mark("TIKV-1");
        assert!(stats.lock().data.is_empty(), "the first statement's counter is gone");
        second.initialize(&stats, b"SQL-2", b"");
        let late_request = second.rpc_interceptor();
        let third = second.clone().for_next_statement();
        assert_ne!(third, second);
        drop(second);
        assert_eq!(std::sync::Arc::strong_count(&late_request), 1);
        third.initialize(&stats, b"SQL-3", b"");
        third.mark("TIKV-1");
        let inner = stats.lock();
        assert!(!inner.data.contains_key(&sql_plan_digest("SQL-2", "")));
        assert_eq!(inner.data[&sql_plan_digest("SQL-3", "")].kv_stats_item.kv_exec_count["TIKV-1"], 1);
        drop(inner);
        reset_topsql_state();
    }

    #[test]
    fn kv_exec_counter_interceptor_tracks_top_sql_passthrough() {
        let _guard = global_test_guard();
        reset_topsql_state();
        let counter = super::KvExecCounterHandle::default();
        let interceptor = counter.rpc_interceptor();
        assert!(interceptor.is_passthrough());
        enable_top_sql();
        assert!(!interceptor.is_passthrough());
        tidb_topsql_state::disable_top_sql();
        assert!(interceptor.is_passthrough());
        reset_topsql_state();
    }
}
