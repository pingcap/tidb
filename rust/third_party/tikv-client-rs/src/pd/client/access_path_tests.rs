//! client-go `replica_selector_test.go`'s access-path cases: which replica
//! each attempt of a request goes to, how it is sent, what the request backs
//! off for and how it ends.
//!
//! `testdata/replica_selector_access_path_go.jsonl` holds what client-go
//! answered: every case its own tests run, then random replies on stores in
//! random states. A line has the stores' state before the request, the replies
//! the stores gave, and the outcome.

use std::any::Any;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Mutex as StdMutex;
use std::time::{Duration, Instant};

use serde_json::Value;

use super::PdRpcClient;
use crate::kv::{ReplicaReadConfig, ReplicaReadType};
use crate::proto::{coprocessor, errorpb, kvrpcpb, metapb};
use crate::region::RegionWithLeader;
use crate::region_cache::test::MockRetryClient;
use crate::region_cache::StoreLiveness;
use crate::request::plan::SenderBackoffer;
use crate::request::{Keyspace, KvRequest, PlanBuilder};
use crate::retry::RetryBackoffer;
use crate::store::{HasRegionError, KvClient, KvConnect, Request};
use crate::{Error, Result};

const GROUP: &str = "g";

#[derive(Default)]
struct Script {
    /// The reply to each attempt, by client-go's name; none is a success.
    replies: Vec<String>,
    leader_of_store: Vec<(String, metapb::Peer)>,
    path: Vec<String>,
    /// Runs while a request is on its way.
    in_flight: Option<Box<dyn Fn() + Send>>,
}

#[derive(Clone)]
struct ScriptedConnect(Arc<StdMutex<Script>>);

#[derive(Clone)]
struct ScriptedClient {
    address: String,
    script: Arc<StdMutex<Script>>,
}

#[async_trait::async_trait]
impl KvConnect for ScriptedConnect {
    type KvClient = ScriptedClient;

    async fn connect(&self, address: &str) -> Result<ScriptedClient> {
        Ok(ScriptedClient { address: address.to_owned(), script: self.0.clone() })
    }
}

#[async_trait::async_trait]
impl KvClient for ScriptedClient {
    async fn dispatch(&self, request: &dyn Request) -> Result<Box<dyn Any>> {
        self.send_request(request, None, None, "").await
    }

    async fn send_request(
        &self,
        request: &dyn Request,
        _patch: Option<&crate::store::ResourceControlPatch>,
        _timeout: Option<Duration>,
        forwarded_host: &str,
    ) -> Result<Box<dyn Any>> {
        let context = request.tikv_context().cloned().unwrap_or_default();
        let mut script = self.script.lock().unwrap();
        let forward = match forwarded_host {
            "" => String::new(),
            host => format!(", forward_addr: {host}"),
        };
        script.path.push(format!(
            "{{addr: {}, replica-read: {}, stale-read: {}{forward}}}",
            self.address, context.replica_read, context.stale_read
        ));
        if let Some(in_flight) = &script.in_flight {
            in_flight();
        }
        let attempt = script.path.len() - 1;
        let region_error = match script.replies.get(attempt).map(String::as_str) {
            None => None,
            Some("DeadLineExceededErr") => {
                return Err(Error::GrpcAPI(tonic::Status::deadline_exceeded("context deadline exceeded")));
            }
            Some(name) => Some(Box::new(region_error(name, &script.leader_of_store))),
        };
        if request.as_any().is::<kvrpcpb::GetRequest>() {
            return Ok(Box::new(kvrpcpb::GetResponse { region_error, ..Default::default() }));
        }
        if request.as_any().is::<coprocessor::Request>() {
            return Ok(Box::new(coprocessor::Response { region_error, ..Default::default() }));
        }
        Ok(Box::new(kvrpcpb::PrewriteResponse { region_error, ..Default::default() }))
    }
}

/// client-go `RegionErrorType.GenRegionError` and `genNotLeaderErr`.
fn region_error(name: &str, peers: &[(String, metapb::Peer)]) -> errorpb::Error {
    let mut error = errorpb::Error::default();
    let hinted = |address: &str| {
        Some(errorpb::NotLeader {
            region_id: 1,
            leader: peers.iter().find(|(store, _)| store == address).map(|(_, peer)| peer.clone()),
        })
    };
    match name {
        "NotLeaderErr" => error.not_leader = Some(Default::default()),
        "NotLeaderWithNewLeader1Err" => error.not_leader = hinted("store1"),
        "NotLeaderWithNewLeader2Err" => error.not_leader = hinted("store2"),
        "NotLeaderWithNewLeader3Err" => error.not_leader = hinted("store3"),
        "RegionNotFoundErr" => error.region_not_found = Some(Default::default()),
        "KeyNotInRegionErr" => error.key_not_in_region = Some(Default::default()),
        "EpochNotMatchErr" => error.epoch_not_match = Some(Default::default()),
        "ServerIsBusyErr" => error.server_is_busy = Some(Default::default()),
        "ServerIsBusyWithEstimatedWaitMsErr" => {
            error.server_is_busy = Some(errorpb::ServerIsBusy { estimated_wait_ms: 10, ..Default::default() });
        }
        "StaleCommandErr" => error.stale_command = Some(Default::default()),
        "StoreNotMatchErr" => error.store_not_match = Some(Default::default()),
        "RaftEntryTooLargeErr" => error.raft_entry_too_large = Some(Default::default()),
        "MaxTimestampNotSyncedErr" => error.max_timestamp_not_synced = Some(Default::default()),
        "ReadIndexNotReadyErr" => error.read_index_not_ready = Some(Default::default()),
        "ProposalInMergingModeErr" => error.proposal_in_merging_mode = Some(Default::default()),
        "DataIsNotReadyErr" => error.data_is_not_ready = Some(Default::default()),
        "RegionNotInitializedErr" => error.region_not_initialized = Some(Default::default()),
        "DiskFullErr" => error.disk_full = Some(Default::default()),
        "RecoveryInProgressErr" => error.recovery_in_progress = Some(Default::default()),
        "FlashbackInProgressErr" => error.flashback_in_progress = Some(Default::default()),
        "FlashbackNotPreparedErr" => error.flashback_not_prepared = Some(Default::default()),
        "IsWitnessErr" => error.is_witness = Some(Default::default()),
        "MismatchPeerIdErr" => error.mismatch_peer_id = Some(Default::default()),
        "BucketVersionNotMatchErr" => error.bucket_version_not_match = Some(Default::default()),
        name => panic!("unknown reply {name}"),
    }
    error
}

fn text<'a>(case: &'a Value, field: &str) -> &'a str {
    case[field].as_str().unwrap_or_default()
}

fn number(case: &Value, field: &str) -> u64 {
    case[field].as_u64().unwrap_or_default()
}

fn flag(case: &Value, field: &str) -> bool {
    case[field].as_bool().unwrap_or_default()
}

fn list<T: Ord>(case: &Value, field: &str, item: impl Fn(&Value) -> T) -> Vec<T> {
    case[field].as_array().into_iter().flatten().map(item).collect()
}

/// Everything client-go's `recordResult` compares, and which stores the
/// request left slow or with an estimated wait.
#[derive(Debug, PartialEq)]
struct Outcome {
    path: Vec<String>,
    error: String,
    region_error: String,
    backoff: BTreeSet<String>,
    region_is_valid: bool,
    leader: u64,
    slow: Vec<u64>,
    waiting: Vec<u64>,
}

impl Outcome {
    fn of_go(case: &Value) -> Self {
        Self {
            path: case["Path"].as_array().into_iter().flatten().map(|hop| hop.as_str().unwrap().to_owned()).collect(),
            error: text(case, "RespErr").to_owned(),
            region_error: text(case, "RespRegion").to_owned(),
            backoff: list(case, "Backoff", |item| item.as_str().unwrap().to_owned()).into_iter().collect(),
            region_is_valid: flag(case, "Valid"),
            leader: number(case, "LeaderAfter"),
            slow: list(case, "SlowAfter", |store| store.as_u64().unwrap()),
            waiting: list(case, "WaitAfter", |store| store.as_u64().unwrap()),
        }
    }
}

type Client = Arc<PdRpcClient<ScriptedConnect, MockRetryClient>>;

const KEY: &[u8] = b"key";

/// A client whose cached region and stores are in the case's state.
async fn prepare(case: &Value) -> (Client, Arc<StdMutex<Script>>, RegionWithLeader) {
    let stores = case["Stores"].as_array().expect("stores");
    let peer_of = |store: &Value| metapb::Peer {
        id: number(store, "Peer"),
        store_id: number(store, "ID"),
        role: if flag(store, "Learner") { metapb::PeerRole::Learner } else { metapb::PeerRole::Voter } as i32,
        ..Default::default()
    };
    let peers: Vec<metapb::Peer> = stores.iter().map(peer_of).collect();
    let leader_id = number(case, "Leader");
    let region = RegionWithLeader::new(
        metapb::Region {
            id: 1,
            region_epoch: Some(metapb::RegionEpoch { conf_ver: 1, version: 1 }),
            peers: peers.clone(),
            ..Default::default()
        },
        peers.iter().find(|peer| peer.store_id == leader_id).cloned(),
    );
    let script = Arc::new(StdMutex::new(Script {
        replies: case["Errs"].as_array().into_iter().flatten().map(|reply| reply.as_str().unwrap().to_owned()).collect(),
        leader_of_store: peers.iter().map(|peer| (format!("store{}", peer.store_id), peer.clone())).collect(),
        ..Default::default()
    }));
    let pd = Arc::new(MockRetryClient::default());
    pd.regions.lock().await.insert(1, region);
    pd.stores.lock().await.extend(peers.iter().map(|peer| metapb::Store {
        id: peer.store_id,
        address: format!("store{}", peer.store_id),
        labels: match flag(&stores[peers.iter().position(|other| other.id == peer.id).unwrap()], "TiFlash") {
            true => vec![metapb::StoreLabel { key: "engine".to_owned(), value: "tiflash".to_owned() }],
            false => vec![metapb::StoreLabel { key: "id".to_owned(), value: peer.store_id.to_string() }],
        },
        ..Default::default()
    }));
    let config = crate::Config { enable_forwarding: flag(case, "Forward"), ..Default::default() };
    let client = Arc::new(
        PdRpcClient::new_with_pd_client(config, ScriptedConnect(script.clone()), pd, false).await.unwrap(),
    );
    let cache = &client.region_cache;
    let region = cache.get_region_by_key(&KEY.to_vec().into()).await.unwrap();
    for store in stores {
        let id = number(store, "ID");
        cache.shared_store_by_id(id).await.unwrap();
        cache.set_store_liveness(
            id,
            match text(store, "Live") {
                "reachable" => StoreLiveness::Reachable,
                "unreachable" => StoreLiveness::Unreachable,
                "unknown" => StoreLiveness::Unknown,
                live => panic!("{live}"),
            },
        );
        if flag(store, "StaleEpoch") {
            cache.fail_store_epoch(id);
        }
        if flag(store, "Slow") {
            cache.store_health_status(id).unwrap().mark_already_slow();
        }
        if flag(store, "Noisy") {
            cache.record_health_feedback(&kvrpcpb::HealthFeedback {
                store_id: id,
                slow_score: 1,
                noisy_groups: Some(kvrpcpb::NoisyGroups { names: vec![GROUP.to_owned()] }),
                ..Default::default()
            });
        }
        if number(store, "WaitMs") > 0 {
            cache.record_server_load(id, u32::try_from(number(store, "WaitMs")).unwrap());
        }
    }
    let proxy = number(case, "Proxy");
    if proxy > 0 {
        cache.set_region_proxy_store(&region.ver_id(), Some(proxy)).await;
    }
    (client, script, region)
}

/// client-go `RegionCache.GetAllStores` lists the cache's resolved stores and
/// asks PD nothing.
#[tokio::test]
async fn cached_data_stores_are_listed_without_pd() {
    let case = serde_json::json!({
        "Stores": [
            {"ID": 1, "Peer": 11, "Live": "reachable"},
            {"ID": 2, "Peer": 12, "Live": "reachable", "TiFlash": true},
        ],
        "Leader": 1,
    });
    let (client, _, _) = prepare(&case).await;
    let asked = client.region_cache.pd_client().inner().get_all_stores_count.load(std::sync::atomic::Ordering::SeqCst);
    let mut stores: Vec<u64> = crate::pd::PdClient::cached_data_stores(client.as_ref()).await.unwrap().iter().map(|store| store.id).collect();
    stores.sort_unstable();
    assert_eq!(stores, [1, 2]);
    assert_eq!(
        client.region_cache.pd_client().inner().get_all_stores_count.load(std::sync::atomic::Ordering::SeqCst),
        asked
    );
}

async fn run(case: &Value) -> Outcome {
    let (client, script, region) = prepare(case).await;
    let now = Instant::now();

    let stale_read = flag(case, "Stale");
    let read = ReplicaReadConfig {
        read_type: match text(case, "Read") {
            _ if stale_read => ReplicaReadType::Mixed,
            "leader" => ReplicaReadType::Leader,
            "follower" => ReplicaReadType::Follower,
            "mixed" => ReplicaReadType::Mixed,
            "prefer-leader" => ReplicaReadType::PreferLeader,
            "learner" => ReplicaReadType::Learner,
            read => panic!("{read}"),
        },
        stale_read,
        leader_only: flag(case, "LeaderOnly"),
        prefer_leader: flag(case, "PreferLeader"),
        stores: list(case, "MatchStores", |store| store.as_u64().unwrap()),
        busy_threshold_ms: u32::try_from(number(case, "Busy")).unwrap(),
        labels: text(case, "Label")
            .split_once('=')
            .map(|(key, value)| metapb::StoreLabel { key: key.to_owned(), value: value.to_owned() })
            .into_iter()
            .collect(),
        ..Default::default()
    };
    let timeout = match number(case, "TimeoutMs") {
        0 => Duration::from_secs(30),
        timeout => Duration::from_millis(timeout),
    };
    let context = Some(kvrpcpb::Context {
        resource_control_context: Some(kvrpcpb::ResourceControlContext {
            resource_group_name: if text(case, "Group").is_empty() { String::new() } else { GROUP.to_owned() },
            ..Default::default()
        }),
        max_execution_duration_ms: timeout.as_millis() as u64,
        ..Default::default()
    });
    let backoffer = Arc::new(tokio::sync::Mutex::new(RetryBackoffer::new(crate::async_util::Cancellation::default(), 40_000)));
    let result = if text(case, "Req") == "Get" {
        let request = kvrpcpb::GetRequest { context, key: KEY.to_vec(), ..Default::default() };
        send(&client, request, read, timeout, &backoffer).await
    } else {
        let request = kvrpcpb::PrewriteRequest {
            context,
            mutations: vec![kvrpcpb::Mutation { key: KEY.to_vec(), ..Default::default() }],
            primary_lock: KEY.to_vec(),
            ..Default::default()
        };
        send(&client, request, read, timeout, &backoffer).await
    };
    let (error, region_error) = match result {
        Ok(()) => (String::new(), String::new()),
        Err(Error::RegionError(mut error)) => {
            error.message.clear();
            (String::new(), crate::error::protobuf_text(&*error))
        }
        Err(error) => (error.to_string(), String::new()),
    };
    let cache = &client.region_cache;
    let leader = cache.cached_leader_store(&region.ver_id());
    let ids = |wanted: &dyn Fn(u64) -> bool| region.region.peers.iter().map(|peer| peer.store_id).filter(|id| wanted(*id)).collect();
    let outcome = Outcome {
        path: script.lock().unwrap().path.clone(),
        error,
        region_error,
        backoff: backoffer
            .lock()
            .await
            .times_by_type()
            .iter()
            .map(|(name, times)| format!("{name}+{times}"))
            .collect(),
        region_is_valid: cache.try_locate_key(&KEY.to_vec().into()).is_some(),
        leader: leader.unwrap_or_default(),
        slow: ids(&|id| cache.store_health_status(id).unwrap().is_slow()),
        waiting: ids(&|id| cache.estimated_store_wait_at(id, now).is_some_and(|wait| !wait.is_zero())),
    };
    outcome
}

async fn send<Req>(
    client: &Client,
    request: Req,
    read: ReplicaReadConfig,
    timeout: Duration,
    backoffer: &Arc<tokio::sync::Mutex<RetryBackoffer>>,
) -> Result<()>
where
    Req: KvRequest + crate::request::Shardable,
    Req::Response: HasRegionError,
{
    let cancellation = crate::async_util::Cancellation::default();
    let plan = PlanBuilder::new(client.clone(), Keyspace::Disable, request)
        .request_timeout(timeout)
        .replica_read(read)
        .retry_region_request(SenderBackoffer::new(backoffer.clone(), cancellation))
        .plan();
    let (responses, _) = plan.execute_once_with_target().await;
    responses?
        .into_iter()
        .try_for_each(|response| crate::region_request::without_region_error(response?).map(|_| ()))
}

#[test]
#[allow(non_snake_case)]
fn source_go_replica_selector_TestReplicaReadAccessPath() {
    let _scenario = fail::FailScenario::setup();
    fail::cfg("fastBackoffBySkipSleep", "return").unwrap();
    super::set_store_liveness_timeout(Duration::ZERO);
    crate::locate::PICK_FIRST_TIED_REPLICA.store(true, std::sync::atomic::Ordering::Relaxed);
    let cases = match std::env::var("ACCESS_PATH_CASES") {
        Ok(path) => std::fs::read_to_string(path).unwrap(),
        Err(_) => include_str!("testdata/replica_selector_access_path_go.jsonl").to_owned(),
    };
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let mut different = 0;
    let mut total = 0;
    for line in cases.lines() {
        let case: Value = serde_json::from_str(line).unwrap();
        total += 1;
        let (want, got) = (Outcome::of_go(&case), runtime.block_on(run(&case)));
        if want != got {
            different += 1;
            eprintln!("DIFF {line}\n  go   {want:?}\n  rust {got:?}");
        }
    }
    assert_eq!(different, 0, "{different} of {total} cases go another way than in client-go");
}

/// Whether a prefer-leader read of `group` adds its latency to the leader
/// store's client-side slow score.
async fn is_measured(client: &Client, group: &str, request_source: &str) -> bool {
    let health = client.region_cache.store_health_status(1).unwrap();
    let before = health.client_side_samples();
    let request = kvrpcpb::GetRequest {
        context: Some(kvrpcpb::Context {
            resource_control_context: Some(kvrpcpb::ResourceControlContext {
                resource_group_name: group.to_owned(),
                ..Default::default()
            }),
            request_source: request_source.to_owned(),
            ..Default::default()
        }),
        key: KEY.to_vec(),
        ..Default::default()
    };
    let read = ReplicaReadConfig { read_type: ReplicaReadType::PreferLeader, ..Default::default() };
    let backoffer = RetryBackoffer::new(crate::async_util::Cancellation::default(), 40_000);
    let backoffer = Arc::new(tokio::sync::Mutex::new(backoffer));
    send(client, request, read, Duration::from_secs(1), &backoffer).await.unwrap();
    health.client_side_samples() > before
}

#[tokio::test]
#[allow(non_snake_case)]
async fn source_go_region_request3_TestPinnedLeaderIsKeptOutOfSlowScore() {
    let healthy = serde_json::json!({
        "Leader": 1,
        "Stores": [
            {"ID": 1, "Peer": 4, "Live": "reachable"},
            {"ID": 2, "Peer": 5, "Live": "reachable"},
        ],
    });
    let (client, script, _) = prepare(&healthy).await;
    let feedback = |groups: Vec<String>| kvrpcpb::HealthFeedback {
        store_id: 1,
        slow_score: 1,
        noisy_groups: Some(kvrpcpb::NoisyGroups { names: groups }),
        ..Default::default()
    };
    let blame = |client: &Client| client.region_cache.record_health_feedback(&feedback(vec![GROUP.to_owned()]));

    assert!(is_measured(&client, GROUP, "external_Select").await, "normal routing is ordinary traffic");
    assert!(!is_measured(&client, GROUP, "internal_stats").await, "an internal request is not measured");

    blame(&client);
    assert!(!is_measured(&client, GROUP, "external_Select").await, "a blamed group is not measured");
    assert!(is_measured(&client, "other", "external_Select").await, "a bystander still is");

    // The blame was in force when the attempt was sent, so its latency is the
    // group's throttling even if the blame is gone by the reply.
    let (cache, nobody) = (client.region_cache.clone(), feedback(Vec::new()));
    script.lock().unwrap().in_flight = Some(Box::new(move || cache.record_health_feedback(&nobody)));
    assert!(!is_measured(&client, GROUP, "external_Select").await, "the blame was withdrawn in flight");
    assert!(is_measured(&client, "other", "external_Select").await, "a bystander is not affected");

    // And one that comes in with the reply explains its latency too.
    let (cache, blamed) = (client.region_cache.clone(), feedback(vec![GROUP.to_owned()]));
    script.lock().unwrap().in_flight = Some(Box::new(move || cache.record_health_feedback(&blamed)));
    assert!(!is_measured(&client, GROUP, "external_Select").await, "the blame came in flight");
}

/// client-go `getRPCContext` for `tikvrpc.TiFlash`: the request goes to the
/// region's TiFlash peers in turn, a busy one's retry included, and a region
/// without any answers as if its epoch had changed.
#[tokio::test]
async fn a_tiflash_request_goes_to_the_regions_tiflash_stores() {
    let store = |id: u64, tiflash: bool| {
        serde_json::json!({"ID": id, "Peer": 10 + id, "Live": "reachable", "Learner": tiflash, "TiFlash": tiflash})
    };
    let send = |client: Client, region: RegionWithLeader| async move {
        let request = coprocessor::Request {
            context: Some(kvrpcpb::Context {
                region_id: region.id(),
                region_epoch: region.region.region_epoch.clone(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let backoffer = RetryBackoffer::new(crate::async_util::Cancellation::default(), 10_000);
        crate::region_request::send_req_ctx(
            client,
            Keyspace::Disable,
            request,
            Arc::new(tokio::sync::Mutex::new(backoffer)),
            Duration::from_secs(1),
            crate::region_request::SendReqOptions {
                endpoint_type: crate::store::EndpointType::TiFlash,
                ..Default::default()
            },
        )
        .await
        .result
    };
    let case = serde_json::json!({
        "Leader": 1,
        "Stores": [store(1, false), store(2, true), store(3, true)],
        "Errs": ["ServerIsBusyErr"],
    });
    let (client, script, region) = prepare(&case).await;
    send(client.clone(), region.clone()).await.unwrap();
    send(client, region).await.unwrap();
    let mut path = script.lock().unwrap().path.clone();
    assert_eq!(path.len(), 3, "{path:?}");
    assert_eq!(path[0], path[2], "{path:?}");
    path.truncate(2);
    path.sort();
    let hop = |id| format!("{{addr: store{id}, replica-read: false, stale-read: false}}");
    assert_eq!(path, [hop(2), hop(3)]);

    let case = serde_json::json!({"Leader": 1, "Stores": [store(1, false), store(2, false)]});
    let (client, script, region) = prepare(&case).await;
    let answer = send(client, region).await;
    let missed = match &answer {
        Ok(response) => response.region_error.as_ref().is_some_and(|error| error.epoch_not_match.is_some()),
        Err(Error::RegionError(error)) => error.epoch_not_match.is_some(),
        Err(_) => false,
    };
    assert!(missed, "{answer:?}");
    assert!(script.lock().unwrap().path.is_empty());
}
