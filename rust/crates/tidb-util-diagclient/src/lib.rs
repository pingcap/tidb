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

//! Go `pkg/util/diagclient`: diagnostic-mode guards for PD and TiKV RPCs.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use std::sync::Arc;

use tikv_client::pd_options::{with_grpc_interceptors, ClientOption};
use tikv_client::tikv::{AdmitRequest, CommandType};
use tonic::Status;

/// Go `PDClientOption` installs the PD RPC allowlist; callers must enable it
/// only in diagnostic mode.
pub fn pd_client_option() -> ClientOption {
    with_grpc_interceptors(vec![Arc::new(check_pd_method)])
}

/// Go `pdUnary` and `pdStream`, whose lists share no method: the client asks
/// by the method's path alone.
fn check_pd_method(method: &str) -> Result<(), Status> {
    match method {
        // Unary calls.
        "/pdpb.PD/GetMembers"
        | "/pdpb.PD/GetClusterInfo"
        | "/pdpb.PD/GetStore"
        | "/routerpb.Router/GetStore"
        | "/pdpb.PD/GetAllStores"
        | "/routerpb.Router/GetAllStores"
        | "/pdpb.PD/GetRegion"
        | "/routerpb.Router/GetRegion"
        | "/pdpb.PD/GetPrevRegion"
        | "/routerpb.Router/GetPrevRegion"
        | "/pdpb.PD/GetRegionByID"
        | "/routerpb.Router/GetRegionByID"
        | "/pdpb.PD/ScanRegions"
        | "/pdpb.PD/BatchScanRegions"
        | "/routerpb.Router/BatchScanRegions"
        | "/pdpb.PD/GetOperator"
        | "/pdpb.PD/LoadGlobalConfig"
        | "/pdpb.PD/GetExternalTimestamp"
        | "/keyspacepb.Keyspace/LoadKeyspace"
        | "/keyspacepb.Keyspace/LoadKeyspaceByID"
        | "/keyspacepb.Keyspace/GetAllKeyspaces"
        | "/meta_storagepb.MetaStorage/Get"
        | "/resource_manager.ResourceManager/GetResourceGroup"
        | "/pdpb.PD/GetGCState"
        | "/pdpb.PD/GetAllKeyspacesGCStates"
        | "/tsopb.TSO/FindGroupByKeyspaceID"
        | "/grpc.health.v1.Health/Check"
        // Streams. TSO is required for store initialization and MVCC reads.
        | "/pdpb.PD/Tso"
        | "/tsopb.TSO/Tso"
        | "/pdpb.PD/WatchGlobalConfig"
        | "/pdpb.PD/QueryRegion"
        | "/routerpb.Router/QueryRegion"
        | "/meta_storagepb.MetaStorage/Watch" => Ok(()),
        _ => Err(Status::permission_denied(format!("diagnostic mode: blocked PD RPC {method}"))),
    }
}

/// Go `WrapKV` adds the KV guard in diagnostic mode; `None` leaves the client
/// as it is.
#[must_use]
pub fn wrap_kv() -> Option<AdmitRequest> {
    tidb_config_diagnosticmode::enabled().then(|| {
        let admit: AdmitRequest = Arc::new(|request| {
            if allowed(request.command()) {
                Ok(())
            } else {
                Err(Status::permission_denied("diagnostic mode: blocked KV RPC").into())
            }
        });
        admit
    })
}

/// Go `KVClient.allowed`: the TiKV read commands.
fn allowed(command: Option<CommandType>) -> bool {
    use CommandType as C;
    matches!(
        command,
        Some(
            C::Get
                | C::BatchGet
                | C::Scan
                | C::RawGet
                | C::RawBatchGet
                | C::RawScan
                | C::RawGetKeyTtl
                | C::RawChecksum
                | C::Coprocessor
                | C::CoprocessorStream
                | C::BatchCoprocessor
                | C::MvccGetByKey
                | C::MvccGetByStartTs
                | C::StoreSafeTs
                | C::LockWaitInfo
                | C::DebugGetRegionProperties
                | C::GetHealthFeedback
                | C::GetTiFlashSystemTable
                | C::IsMppAlive
                | C::ScanLock
                | C::PhysicalScanLock
                | C::BufferBatchGet
        )
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use tikv_client::proto::kvrpcpb;
    use tikv_client::tikv::Request;

    /// Go `TestPDRPCGuards`.
    #[test]
    fn test_pd_rpc_guards() {
        let mut options = tikv_client::pd_options::Options::new();
        pd_client_option()(&mut options);
        let [guard] = &options.grpc_interceptors[..] else { panic!("one interceptor") };
        for (method, allowed) in [
            ("/pdpb.PD/GetStore", true),
            ("/keyspacepb.Keyspace/LoadKeyspace", true),
            ("/pdpb.PD/UpdateGCSafePoint", false),
            ("/pdpb.PD/UnknownMethod", false),
            ("/pdpb.PD/Tso", true),
            ("/tsopb.TSO/Tso", true),
            ("/meta_storagepb.MetaStorage/Watch", true),
            ("/resource_manager.ResourceManager/AcquireTokenBuckets", false),
            ("/pdpb.PD/UnknownStream", false),
        ] {
            let refused = guard(method).err().map(|status| status.code());
            assert_eq!(refused, (!allowed).then_some(tonic::Code::PermissionDenied), "{method}");
        }
    }

    /// Go `TestKVRequestGuards`.
    #[test]
    fn test_kv_request_guards() {
        {
            let _mode = tidb_config_diagnosticmode::set_for_test(false);
            assert!(wrap_kv().is_none());
        }
        let _mode = tidb_config_diagnosticmode::set_for_test(true);
        let admit = wrap_kv().expect("diagnostic mode guards the client");
        let requests: [(&dyn Request, bool); 4] = [
            (&kvrpcpb::GetRequest::default(), true),
            (&kvrpcpb::ScanRequest::default(), true),
            (&kvrpcpb::PrewriteRequest::default(), false),
            (&kvrpcpb::ResolveLockRequest::default(), false),
        ];
        for (request, allowed) in requests {
            let refused = admit(request).err().map(|error| match error {
                tikv_client::Error::GrpcAPI(status) => status.code(),
                error => panic!("{error}"),
            });
            assert_eq!(refused, (!allowed).then_some(tonic::Code::PermissionDenied), "{}", request.label());
        }
        assert!(!allowed(None), "an unknown command");
    }
}
