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

//! A reorganization's requests run in the resource group of the session that
//! asked for the DDL: Go's `BackfillData` and `iterateSnapshotKeys` set
//! `kv.ResourceGroupName` from `jobContext.resourceGroupName`.

use super::sql_kit::*;
use super::*;
use tikv_client::proto::kvrpcpb;

#[test]
fn a_reorganization_runs_in_the_jobs_resource_group() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 2256);
    q(&mut tk, "CREATE TABLE grouped (a INT PRIMARY KEY, b INT)");
    q(&mut tk, "INSERT INTO grouped VALUES (1, 1), (2, 2)");
    q(&mut tk, "CREATE RESOURCE GROUP rg_reorg RU_PER_SEC = 100000 BURSTABLE");
    q(&mut tk, "SET RESOURCE GROUP rg_reorg");

    let sent: Arc<std::sync::Mutex<Vec<(&'static str, String, String)>>> = Arc::default();
    let recorded = Arc::clone(&sent);
    stack.rpc.set_send_hook(Some(Arc::new(move |request| {
        let any = request.as_any();
        let (kind, context) = if let Some(request) = any.downcast_ref::<kvrpcpb::PrewriteRequest>() {
            ("prewrite", request.context.as_ref())
        } else if let Some(request) = any.downcast_ref::<kvrpcpb::ScanRequest>() {
            ("scan", request.context.as_ref())
        } else {
            return;
        };
        let context = context.expect("a request has its context");
        // `ExplicitTypeDDL` marks the reorganization's own requests.
        if context.request_source.contains("_ddl_") && context.request_source.ends_with("_ddl") {
            let group = context.resource_control_context.as_ref();
            let group = group.map(|group| group.resource_group_name.clone()).unwrap_or_default();
            recorded.lock().unwrap().push((kind, context.request_source.clone(), group));
        }
    })));
    q(&mut tk, "ALTER TABLE grouped ADD INDEX b (b)");
    q(&mut tk, "ALTER TABLE grouped MODIFY COLUMN b VARCHAR(20)");
    stack.rpc.set_send_hook(None);

    let sent = std::mem::take(&mut *sent.lock().unwrap());
    for kind in ["prewrite", "scan"] {
        assert!(sent.iter().any(|(sent, ..)| *sent == kind), "{kind}: {sent:?}");
    }
    let others: Vec<_> = sent.iter().filter(|(_, _, group)| group != "rg_reorg").collect();
    assert!(others.is_empty(), "{others:?}");
}
