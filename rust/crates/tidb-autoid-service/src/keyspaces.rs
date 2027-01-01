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

//! The AutoID services of a multi-keyspace node
//! (`rust/docs/design/2026-11-24-multi-keyspace-server.md`, §6.9).
//!
//! Go serves one keyspace per process. Here every keyspace runtime
//! campaigns through its own etcd namespace and serves its own store, with
//! the one status port as the address of them all. A request names its
//! keyspace, and only that keyspace's service sees it.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, PoisonError, Weak};

use tidb_goruntime::sync::RwLock;
use tikv_client::proto::autoid;
use tonic::{Request, Response, Status};

use crate::{GrpcService, Service};

static LIVE: LazyLock<RwLock<HashMap<u32, Weak<Service>>>> = LazyLock::new(|| RwLock::new(HashMap::new()));

/// A runtime's entry among the services the status port reaches.
#[must_use = "the service leaves the status port when the handle drops"]
pub struct Bound(Arc<Service>);

/// Serves `service` on the status port, for the keyspace of its store.
///
/// # Errors
/// The keyspace is served already.
pub fn bind(service: Arc<Service>) -> Result<Bound, String> {
    let mut live = LIVE.write().unwrap_or_else(PoisonError::into_inner);
    let entry = live.entry(service.keyspace_id).or_default();
    if entry.strong_count() > 0 {
        return Err(format!("keyspace {} has an AutoID service already", service.keyspace_id));
    }
    *entry = Arc::downgrade(&service);
    Ok(Bound(service))
}

impl Drop for Bound {
    fn drop(&mut self) {
        LIVE.write().unwrap_or_else(PoisonError::into_inner).remove(&self.0.keyspace_id);
    }
}

/// The service of `keyspace_id`. A client that finds none looks the leader
/// up again, as it does when a leader has moved.
fn service_of(keyspace_id: Option<u32>) -> Result<GrpcService, Status> {
    let Some(keyspace_id) = keyspace_id else {
        // Go's client leaves the keyspace out of a rebase, which only a node
        // of one keyspace can serve.
        return Err(Status::unknown("a multi-keyspace node needs the keyspace of an AutoID request"));
    };
    let live = LIVE.read().unwrap_or_else(PoisonError::into_inner);
    live.get(&keyspace_id).and_then(Weak::upgrade).map(GrpcService).ok_or_else(|| Status::unknown("not leader"))
}

/// The status port's `AutoIDAlloc` server for every keyspace of the node.
#[derive(Clone, Copy)]
pub struct KeyspacesGrpcService;

#[tonic::async_trait]
impl autoid::auto_id_alloc_server::AutoIdAlloc for KeyspacesGrpcService {
    async fn alloc_auto_id(
        &self,
        request: Request<autoid::AutoIdRequest>,
    ) -> Result<Response<autoid::AutoIdResponse>, Status> {
        let keyspace_id = match request.get_ref().keyspace {
            Some(autoid::auto_id_request::Keyspace::KeyspaceId(id)) => Some(id),
            _ => None,
        };
        service_of(keyspace_id)?.alloc_auto_id(request).await
    }

    async fn rebase(
        &self,
        request: Request<autoid::RebaseRequest>,
    ) -> Result<Response<autoid::RebaseResponse>, Status> {
        let keyspace_id = match request.get_ref().keyspace {
            Some(autoid::rebase_request::Keyspace::KeyspaceId(id)) => Some(id),
            _ => None,
        };
        service_of(keyspace_id)?.rebase(request).await
    }
}

#[cfg(test)]
mod tests {
    use autoid::auto_id_alloc_server::AutoIdAlloc as _;

    use super::*;

    fn alloc(keyspace_id: Option<u32>, n: u64) -> Request<autoid::AutoIdRequest> {
        Request::new(autoid::AutoIdRequest {
            db_id: 2,
            tbl_id: 104,
            is_unsigned: false,
            n,
            increment: 1,
            offset: 1,
            keyspace: keyspace_id.map(autoid::auto_id_request::Keyspace::KeyspaceId),
        })
    }

    fn rebase(keyspace_id: Option<u32>, base: i64) -> Request<autoid::RebaseRequest> {
        Request::new(autoid::RebaseRequest {
            db_id: 2,
            tbl_id: 104,
            base,
            is_unsigned: false,
            force: false,
            keyspace: keyspace_id.map(autoid::rebase_request::Keyspace::KeyspaceId),
        })
    }

    /// Two keyspaces with a table of the same IDs count for themselves, one
    /// that retires leaves the other its counter, and a request that names
    /// no keyspace or an absent one reaches no counter.
    #[test]
    fn each_keyspace_allocates_from_its_own_service() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let open = |id| {
            let (_pd, store) = tidb_ddl::embedded_store::in_process_write_stack().unwrap();
            let service = Service::mock_for_test(Arc::new(store), id);
            (_pd, bind(service).unwrap())
        };
        let (_pd_a, a) = open(71);
        let (_pd_b, _b) = open(72);
        assert!(bind(Arc::clone(&a.0)).is_err());

        let alloc = |id, n| {
            runtime
                .block_on(KeyspacesGrpcService.alloc_auto_id(alloc(id, n)))
                .map(|answer| (answer.get_ref().min, answer.get_ref().max))
                .map_err(|status| status.message().to_owned())
        };
        let rebase = |id, base| runtime.block_on(KeyspacesGrpcService.rebase(rebase(id, base))).map(|_| ());
        assert_eq!(alloc(Some(71), 5), Ok((0, 5)));
        assert_eq!(alloc(Some(72), 1), Ok((0, 1)));
        rebase(Some(71), 100).unwrap();
        assert_eq!(alloc(Some(72), 1), Ok((1, 2)));
        assert_eq!(alloc(Some(71), 1), Ok((100, 101)));

        assert!(rebase(None, 9000).is_err());
        assert!(alloc(None, 1).is_err());
        drop(a);
        assert_eq!(alloc(Some(71), 1), Err("not leader".to_owned()));
        assert_eq!(alloc(Some(72), 1), Ok((2, 3)));
    }
}
