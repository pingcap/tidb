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

//! Go `StatementContext.PushDownFlags`: what a statement tells the store of
//! itself.

use super::sql_kit::{exec_all, q, session};
use super::*;
use prost::Message;
use tidb_model::flags::FLAG_IN_RESTRICTED_SQL;

/// Go `StatementContext.PushDownFlags`: a statement of internal SQL
/// (`InRestrictedSQL`) says so in its coprocessor requests, a user's does not.
#[test]
fn the_requests_of_internal_sql_are_marked_restricted() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 2281);
    exec_all(&mut tk, &["create table test.restricted_flag (a int)", "insert into test.restricted_flag values (1), (2)"]);
    let flags = Arc::new(tidb_goruntime::sync::Mutex::new(Vec::new()));
    let sent = Arc::clone(&flags);
    stack.rpc.set_send_hook(Some(Arc::new(move |request| {
        let Some(request) = request.as_any().downcast_ref::<tikv_client::proto::coprocessor::Request>() else { return };
        let Ok(dag) = tidb_proto::tipb::DagRequest::decode(request.data.as_ref()) else { return };
        let reads_test_table = dag.executors.iter().any(|executor| executor.aggregation.is_some());
        if reads_test_table {
            sent.lock().unwrap().push(dag.flags.unwrap_or_default() & FLAG_IN_RESTRICTED_SQL);
        }
    })));
    let sql = "select sum(a) from test.restricted_flag";
    assert_eq!(q(&mut tk, sql), [["3"]]);
    let user = std::mem::take(&mut *flags.lock().unwrap());
    let current: tidb_sqlexec::OptionFuncAlias = Arc::new(tidb_sqlexec::exec_option_use_cur_session);
    let pool = stack.factory.advanced_sys_session_pool();
    tidb_stats_handle_util::call_with_sctx(
        pool.as_ref(),
        |context| {
            tidb_stats_handle_util::exec_with_opts(context, &[current.clone()], sql, &[]).unwrap();
            Ok(())
        },
        &[],
    )
    .unwrap();
    stack.rpc.set_send_hook(None);
    let internal = std::mem::take(&mut *flags.lock().unwrap());
    assert!(!user.is_empty() && user.iter().all(|flag| *flag == 0), "{user:?}");
    assert!(!internal.is_empty() && internal.iter().all(|flag| *flag == FLAG_IN_RESTRICTED_SQL), "{internal:?}");
}
