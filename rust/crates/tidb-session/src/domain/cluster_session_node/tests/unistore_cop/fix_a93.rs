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

//! Go `kv.WithInternalSourceType`: the requests of an internal package's SQL
//! carry the source type that package names.

use super::*;
use tikv_client::proto::{coprocessor, kvrpcpb};

/// The request sources of the key-value requests that `run` makes for the
/// system table `table_id`, each once.
fn sources_of(stack: &UnistoreClusterStack, table_id: i64, run: impl FnOnce()) -> Vec<String> {
    let sent: Arc<tidb_goruntime::sync::Mutex<std::collections::BTreeSet<String>>> = Arc::default();
    let recorded = Arc::clone(&sent);
    let prefix = tidb_tablecodec::table_key::gen_table_prefix(table_id);
    stack.rpc.set_send_hook(Some(Arc::new(move |request| {
        let any = request.as_any();
        let (keys, context): (Vec<Vec<u8>>, _) = if let Some(request) = any.downcast_ref::<coprocessor::Request>() {
            (request.ranges.iter().map(|range| range.start.to_vec()).collect(), request.context.as_ref())
        } else if let Some(request) = any.downcast_ref::<kvrpcpb::GetRequest>() {
            (vec![request.key.clone()], request.context.as_ref())
        } else if let Some(request) = any.downcast_ref::<kvrpcpb::BatchGetRequest>() {
            (request.keys.clone(), request.context.as_ref())
        } else if let Some(request) = any.downcast_ref::<kvrpcpb::PessimisticLockRequest>() {
            (request.mutations.iter().map(|mutation| mutation.key.clone()).collect(), request.context.as_ref())
        } else if let Some(request) = any.downcast_ref::<kvrpcpb::PrewriteRequest>() {
            (request.mutations.iter().map(|mutation| mutation.key.clone()).collect(), request.context.as_ref())
        } else {
            return;
        };
        if keys.iter().any(|key| logical_rpc_key(key).starts_with(&prefix)) {
            let source = context.map(|context| context.request_source.clone()).unwrap_or_default();
            recorded.lock().unwrap().insert(source.trim_start_matches("leader_").to_owned());
        }
    })));
    run();
    stack.rpc.set_send_hook(None);
    let sent = sent.lock().unwrap().iter().cloned().collect();
    sent
}

/// Go `workloadlearning`'s `kv.InternalTxnWorkloadLearning`.
#[test]
fn workload_learning_names_its_request_source() {
    let (stack, _users) = cop_backed_stack();
    let mut session = stack.factory.open_session(session_context(2288)).unwrap();
    let table = system_table_id(&mut session, "tidb_workload_values");
    let pool = workload_learning_pool(&stack);
    let handle = tidb_workloadlearning::Handle::new(Arc::clone(&pool));
    let metrics = std::collections::HashMap::from([(1, workload_metric("test", 10, 10, 10, 10.0))]);
    let saved = sources_of(&stack, table, || handle.save_table_read_cost_metrics(&metrics, now_naive(), now_naive()));
    assert_eq!(saved, ["internal_WorkloadLearning"]);
    let worker = tidb_workloadlearning::WlCacheWorker::new(pool);
    let loaded = sources_of(&stack, table, || worker.update_table_read_cost_cache());
    assert_eq!(loaded, ["internal_WorkloadLearning"]);
}

/// Go `UpdatePauseScaleInFlag`'s `kv.InternalDistTask`.
#[test]
fn the_pause_scale_in_flag_names_its_request_source() {
    let (stack, _task_manager) = super::dxf_framework::init_table_test();
    let mut session = stack.factory.open_session(session_context(2289)).unwrap();
    let table = system_table_id(&mut session, "tidb");
    let written = sources_of(&stack, table, || {
        let flag = tidb_dxf::schstatus::TtlFlag::default();
        tidb_dxf_handle::update_pause_scale_in_flag(&tidb_gocontext::Context::background(), &flag).unwrap();
    });
    assert_eq!(written, ["internal_DistTask"]);
}

/// Go `RefreshMaterializedViewExec.Next`'s `kv.InternalTxnMViewMaintenance`.
#[test]
fn a_materialized_view_refresh_names_its_request_source() {
    let (stack, _users) = cop_backed_stack();
    let mut session = stack.factory.open_session(session_context(2290)).unwrap();
    for sql in [
        "use test",
        "set tidb_mview_enable = ON",
        "create table t (a int not null, b int not null)",
        "create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)",
        "create materialized view mv (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) \
         as select a, sum(b), count(1) from t group by a",
        "insert into t values (1, 10)",
    ] {
        rows(&mut session, sql);
    }
    let table = system_table_id(&mut session, "tidb_mview_refresh_info");
    let refreshed = sources_of(&stack, table, || {
        rows(&mut session, "refresh materialized view mv fast");
    });
    assert_eq!(refreshed, ["internal_mview_maintain"]);
}
