// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! client-go `tikv/split_region.go`'s region splits: `SplitRegions` of the
//! store, and `SplitTxnFileRegions` of a file-based transaction.

use std::collections::BTreeMap;
use std::sync::Arc;

use futures::future::BoxFuture;
use futures::stream::FuturesUnordered;
use futures::StreamExt as _;
use tokio::sync::Mutex;

use super::{Backoffer, READ_TIMEOUT_SHORT, SPLIT_BATCH_REGION_LIMIT};
use crate::async_util::Cancellation;
use crate::pd::PdClient;
use crate::proto::{kvrpcpb, metapb, pdpb};
use crate::region::RegionWithLeader;
use crate::request::{Keyspace, PlanBuilder};
use crate::retry::{BO_PD_RPC, BO_REGION_MISS, BO_TXN_LOCK};
use crate::transaction::{LockResolver, ResolveLocksContext};
use crate::txnkv::txnlock::ResolveLocksOptions;
use crate::{Error, Key, Result};

const SPLIT_REGION_BACKOFF: u64 = 20_000;
const MAX_SPLIT_REGIONS_BACKOFF: u64 = 120_000;
const WAIT_SCATTER_REGION_FINISH_BACKOFF: u64 = 120_000;
/// client-go `rangetask.NewLocateRegionBackoffer`'s budget.
const LOCATE_REGION_MAX_BACKOFF: u64 = 20_000;

/// client-go `splitRegionMode`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SplitRegionMode {
    Legacy,
    ResolveLocks,
}

/// What one `SplitRegions` call asks of every batch.
#[derive(Clone, Copy)]
struct SplitOptions {
    scatter: bool,
    table_id: Option<i64>,
    mode: SplitRegionMode,
}

/// The new regions a split left behind and the error that stopped it part
/// way: client-go keeps the regions when the scatter fails.
type SplitResult = (Vec<metapb::Region>, Result<()>);

/// The parts of client-go's `KVStore` its splits use. Keys are physical: the
/// caller adds the keyspace prefix client-go's codec does.
pub(crate) struct RegionSplitter<PdC: PdClient> {
    pub(crate) pd_client: Arc<PdC>,
    pub(crate) keyspace: Keyspace,
    pub(crate) keyspace_name: Option<String>,
    pub(crate) lock_resolver_context: ResolveLocksContext,
}

/// The Backoffer of one `SplitRegions` over `key_count` keys, ending with
/// the caller's context.
fn new_backoffer(key_count: usize) -> Arc<Mutex<Backoffer>> {
    let budget = (key_count as u64)
        .saturating_mul(SPLIT_REGION_BACKOFF)
        .min(MAX_SPLIT_REGIONS_BACKOFF);
    Arc::new(Mutex::new(Backoffer::with_variables(caller_cancellation(), budget, crate::kv::default_variables())))
}

/// The caller's `ctx`.
fn caller_cancellation() -> Cancellation {
    crate::async_util::rpc_cancellation().unwrap_or_else(Cancellation::background)
}

impl<PdC: PdClient> RegionSplitter<PdC> {
    /// client-go `SplitRegions`.
    pub(crate) async fn split_regions(
        &self,
        split_keys: Vec<Vec<u8>>,
        scatter: bool,
        table_id: Option<i64>,
    ) -> (Vec<u64>, Result<()>) {
        let bo = new_backoffer(split_keys.len());
        let options = SplitOptions { scatter, table_id, mode: SplitRegionMode::Legacy };
        let (regions, result) = self.split_batch_regions_req(&bo, split_keys, options).await;
        let region_ids = regions.iter().map(|region| region.id).collect::<Vec<_>>();
        log::info!(
            "region count" = region_ids.len(),
            "region IDs":? = region_ids;
            "split regions complete"
        );
        (region_ids, result)
    }

    /// client-go `SplitTxnFileRegions`: no scattering, and a lock TiKV meets
    /// is resolved.
    pub(crate) async fn split_txn_file_regions(&self, split_keys: Vec<Vec<u8>>) -> Result<()> {
        let bo = new_backoffer(split_keys.len());
        let options = SplitOptions { scatter: false, table_id: None, mode: SplitRegionMode::ResolveLocks };
        self.split_batch_regions_req(&bo, split_keys, options).await.1
    }

    /// client-go `splitBatchRegionsReq`.
    fn split_batch_regions_req<'a>(
        &'a self,
        bo: &'a Arc<Mutex<Backoffer>>,
        keys: Vec<Vec<u8>>,
        options: SplitOptions,
    ) -> BoxFuture<'a, SplitResult> {
        Box::pin(async move {
            let key_count = keys.len();
            let mut batches = match self.group_to_batches(keys).await {
                Ok(batches) => batches,
                Err(error) => return (Vec::new(), Err(error)),
            };
            let Some((first_region, first_keys)) = batches.first() else {
                return (Vec::new(), Ok(()));
            };
            // The first time it enters this function.
            if bo.lock().await.total_sleep_ms() == 0 {
                log::info!(
                    "split key count" = key_count,
                    "batch count" = batches.len(),
                    "first batch, region ID" = first_region.id(),
                    "first split key":% = crate::redact::key(&first_keys[0]);
                    "split batch regions request"
                );
            }
            if batches.len() == 1 {
                let (region, keys) = batches.pop().expect("one split batch");
                return self.batch_send_single_region(bo, region, keys, options).await;
            }

            let mut sends = FuturesUnordered::new();
            for (region, keys) in batches {
                let (backoffer, _cancel) = bo.lock().await.fork();
                sends.push(async move {
                    let backoffer = Arc::new(Mutex::new(backoffer));
                    let result = self.batch_send_single_region(&backoffer, region, keys, options).await;
                    (result, backoffer)
                });
            }
            let mut regions = Vec::with_capacity(key_count * 2);
            let mut first_error = Ok(());
            let mut last_forked = None;
            while let Some(((split, result), backoffer)) = sends.next().await {
                if let Err(error) = result {
                    log::info!(error:% = error; "batch split regions failed");
                    if first_error.is_ok() {
                        first_error = Err(error);
                    }
                }
                // If the split succeeds and the scatter fails, the region IDs still count.
                regions.extend(split);
                last_forked = Some(backoffer);
            }
            if let Some(forked) = last_forked {
                bo.lock().await.update_using_forked(&*forked.lock().await);
            }
            (regions, first_error)
        })
    }

    /// `GroupKeysByRegion` with `equalRegionStartKey` and `AppendKeyBatches`:
    /// a key that starts its region was split already.
    async fn group_to_batches(&self, keys: Vec<Vec<u8>>) -> Result<Vec<(RegionWithLeader, Vec<Vec<u8>>)>> {
        let mut groups = BTreeMap::<_, (RegionWithLeader, Vec<Vec<u8>>)>::new();
        let mut located: Option<RegionWithLeader> = None;
        for key in keys {
            let key = Key::from(key);
            let region = match located.take().filter(|region| region.contains(&key)) {
                Some(region) => region,
                None => self.pd_client.region_for_key(&key).await?,
            };
            let key = Vec::from(key);
            if region.region.start_key != key {
                let id = region.ver_id();
                groups
                    .entry((id.id, id.conf_ver, id.ver))
                    .or_insert_with(|| (region.clone(), Vec::new()))
                    .1
                    .push(key);
            }
            located = Some(region);
        }
        Ok(groups
            .into_values()
            .flat_map(|(region, keys)| {
                crate::request::key_batches(keys, SPLIT_BATCH_REGION_LIMIT as isize)
                    .into_iter()
                    .map(move |batch| (region.clone(), batch))
            })
            .collect())
    }

    /// client-go `batchSendSingleRegion`.
    async fn batch_send_single_region(
        &self,
        bo: &Arc<Mutex<Backoffer>>,
        region: RegionWithLeader,
        keys: Vec<Vec<u8>>,
        options: SplitOptions,
    ) -> SplitResult {
        if failpoint_is_true("mockSplitRegionTimeout").await {
            let cancellation = bo.lock().await.cancellation().clone();
            if cancellation.deadline().is_some() {
                cancellation.cancelled().await;
            }
        }
        let region_id = region.id();
        let request = crate::transaction::requests::new_split_region_request(keys.clone(), false);
        let sent = PlanBuilder::new(self.pd_client.clone(), self.keyspace, request)
            .keyspace_name_option(self.keyspace_name.as_deref())
            .request_source(crate::util::request_source::request_source_from_context(&crate::trace::current_trace_context()))
            .send_req(region, bo, READ_TIMEOUT_SHORT)
            .await;
        let response = match sent {
            Ok(response) => response,
            Err(Error::RegionError(region_error)) => {
                let reason = crate::error::protobuf_text(&*region_error).to_string();
                if let Err(error) = bo.lock().await.backoff(BO_REGION_MISS, reason).await {
                    return (Vec::new(), Err(error.into()));
                }
                return self.split_batch_regions_req(bo, keys, options).await;
            }
            Err(error) => return (Vec::new(), Err(error)),
        };
        if options.mode == SplitRegionMode::ResolveLocks && !response.errors.is_empty() {
            if let Err(error) = self.handle_split_region_key_errors(bo, &response.errors).await {
                return (Vec::new(), Err(error));
            }
            return self.split_batch_regions_req(bo, keys, options).await;
        }

        // Divide a region into n, one of them may not need to be scattered,
        // so n-1 needs to be scattered to other stores.
        let mut regions = response.regions;
        regions.pop();
        log::info!(
            "batch region ID" = region_id,
            "first at":% = crate::redact::key(&keys[0]),
            "first new region left":% = regions.first().map_or_else(String::new, |left| crate::logutil::hex(left).to_string()),
            "new region count" = regions.len();
            "batch split regions complete"
        );
        if !options.scatter {
            return (regions, Ok(()));
        }
        let mut result = Ok(());
        for (left, at) in regions.iter().zip(&keys) {
            let Err(error) = self.scatter_region(bo, left.id, options.table_id).await else {
                log::info!(
                    "batch region ID" = region_id,
                    "at":% = crate::redact::key(at),
                    "new region left":% = crate::logutil::hex(left);
                    "batch split regions, scatter region complete"
                );
                continue;
            };
            log::info!(
                "batch region ID" = region_id,
                "at":% = crate::redact::key(at),
                "new region left":% = crate::logutil::hex(left),
                error:% = error;
                "batch split regions, scatter region failed"
            );
            let timed_out = matches!(error, Error::PdServerTimeout(_));
            if result.is_ok() {
                result = Err(error);
            }
            if timed_out {
                break;
            }
        }
        (regions, result)
    }

    /// client-go `handleSplitRegionKeyErrors`.
    async fn handle_split_region_key_errors(
        &self,
        bo: &Arc<Mutex<Backoffer>>,
        key_errors: &[kvrpcpb::KeyError],
    ) -> Result<()> {
        // MaxUint64: checking the transaction status does not push the min commit TS.
        const START_TS: u64 = u64::MAX;
        let mut locks = Vec::new();
        for key_error in key_errors {
            // Split region should return key error of locked only.
            for lock in crate::transaction::extract_locks_from_key_error(key_error)? {
                log::info!(lock:% = crate::transaction::Lock::from_lock_info(&lock); "split region encounters lock");
                locks.push(lock);
            }
        }
        let lock_count = locks.len();
        let resolver = LockResolver::new(self.lock_resolver_context.clone());
        let token = resolver.record_resolving_locks(&locks, START_TS).await;
        let resolved = resolver
            .resolve_locks_with_opts(
                self.pd_client.clone(),
                self.keyspace,
                self.keyspace_name.as_deref(),
                Arc::clone(bo),
                ResolveLocksOptions {
                    caller_start_ts: START_TS,
                    locks,
                    pessimistic_region_resolve: true,
                    ..Default::default()
                },
            )
            .await;
        resolver.resolving_locks_done(START_TS, token).await;
        let ms_before_expired = resolved?.ttl;
        if ms_before_expired > 0 {
            bo.lock()
                .await
                .backoff_with_config_and_max_sleep(
                    BO_TXN_LOCK,
                    Some(ms_before_expired as u64),
                    format!("split region lockedKeys: {lock_count}"),
                )
                .await?;
        }
        Ok(())
    }

    /// client-go `scatterRegion`.
    async fn scatter_region(
        &self,
        bo: &Arc<Mutex<Backoffer>>,
        region_id: u64,
        table_id: Option<i64>,
    ) -> Result<()> {
        log::info!(regionID = region_id; "start scatter region");
        loop {
            let group = table_id.map(|id| id.to_string());
            let mut scattered = self
                .pd_client
                .clone()
                .scatter_regions(vec![region_id], group)
                .await
                .map(|_| ());
            if failpoint_is_true("mockScatterRegionTimeout").await {
                scattered = Err(crate::error::new_pd_server_timeout(String::new()).into());
            }
            let Err(error) = scattered else { break };
            bo.lock().await.backoff(BO_PD_RPC, error.to_string()).await?;
        }
        log::debug!(regionID = region_id; "scatter region complete");
        Ok(())
    }
}

/// Whether PD still runs `operator` to scatter its region.
fn is_scattering(operator: &pdpb::GetOperatorResponse) -> bool {
    operator.desc.as_slice() == b"scatter-region"
        && operator.status == pdpb::OperatorStatus::Running as i32
}

/// client-go `WaitScatterRegionFinish`; a `back_off` of zero or less takes
/// the default budget.
pub(crate) async fn wait_scatter_region_finish(
    pd_client: Arc<impl PdClient>,
    region_id: u64,
    back_off: i64,
) -> Result<()> {
    let back_off = u64::try_from(back_off).ok().filter(|ms| *ms > 0).unwrap_or(WAIT_SCATTER_REGION_FINISH_BACKOFF);
    log::info!(regionID = region_id, "backoff(ms)" = back_off; "wait scatter region");
    let mut bo = Backoffer::with_variables(caller_cancellation(), back_off, crate::kv::default_variables());
    let mut log_freq = 0;
    loop {
        let reason = match pd_client.clone().get_operator(region_id).await {
            Ok(operator) if !is_scattering(&operator) => {
                log::info!(regionID = region_id; "wait scatter region finished");
                return Ok(());
            }
            Ok(operator) => {
                if let Some(error) = operator.header.as_ref().and_then(|header| header.error.clone()) {
                    let error = Error::StringError(crate::error::PdError { error }.to_string());
                    log::warn!(regionID = region_id, error:% = error; "wait scatter region error");
                    return Err(error);
                }
                if log_freq % 10 == 0 {
                    log::info!(
                        regionID = region_id,
                        reverse:% = String::from_utf8_lossy(&operator.desc),
                        status = operator.status().as_str_name();
                        "wait scatter region"
                    );
                }
                log_freq += 1;
                "wait scatter region timeout".to_owned()
            }
            Err(error) => error.to_string(),
        };
        bo.backoff(BO_REGION_MISS, reason).await?;
    }
}

/// client-go `CheckRegionInScattering`.
pub(super) async fn check_region_in_scattering(pd_client: Arc<impl PdClient>, region_id: u64) -> Result<bool> {
    let mut bo = Backoffer::with_variables(Cancellation::background(), LOCATE_REGION_MAX_BACKOFF, crate::kv::default_variables());
    loop {
        match pd_client.clone().get_operator(region_id).await {
            Ok(operator) => return Ok(is_scattering(&operator)),
            Err(error) => bo.backoff(BO_REGION_MISS, error.to_string()).await?,
        }
    }
}

/// client-go's `EvalFailpoint(name)` of a `return(true)`.
async fn failpoint_is_true(name: &str) -> bool {
    let value = crate::util::eval_failpoint_async(name, |value| value).await;
    value.ok().flatten().flatten().as_deref() == Some("true")
}

#[cfg(test)]
mod tests {
    #![allow(non_snake_case)]

    use std::any::Any;
    use std::sync::Mutex as StdMutex;
    use std::time::{Duration, Instant};

    use fail::FailScenario;
    use serial_test::serial;

    use super::*;
    use crate::async_util::with_rpc_cancellation;
    use crate::mock::{MockKvClient, MockPdClient};
    use crate::proto::errorpb;

    type Answer = Result<kvrpcpb::SplitRegionResponse>;

    fn region(id: u64, start: &[u8], end: &[u8]) -> RegionWithLeader {
        let mut region = MockPdClient::region1();
        region.region.id = id;
        region.region.start_key = start.to_vec();
        region.region.end_key = end.to_vec();
        region
    }

    /// TiKV's answer to a split: the new regions, the rest of the old one last.
    fn split_into(ids: &[u64]) -> kvrpcpb::SplitRegionResponse {
        kvrpcpb::SplitRegionResponse {
            regions: ids
                .iter()
                .map(|id| metapb::Region { id: *id, ..Default::default() })
                .collect(),
            ..Default::default()
        }
    }

    fn locked(lock: kvrpcpb::LockInfo) -> kvrpcpb::SplitRegionResponse {
        kvrpcpb::SplitRegionResponse {
            errors: vec![kvrpcpb::KeyError { locked: Some(lock), ..Default::default() }],
            ..Default::default()
        }
    }

    /// A splitter over one region `["", "")` whose splits answer `answer(nth,
    /// request)`, and the names of the requests it sent.
    fn splitter(
        answer: impl Fn(usize, &kvrpcpb::SplitRegionRequest) -> Answer + Send + Sync + 'static,
    ) -> (RegionSplitter<MockPdClient>, Arc<StdMutex<Vec<&'static str>>>) {
        let sent = Arc::new(StdMutex::new(Vec::new()));
        let seen = Arc::clone(&sent);
        let kv = MockKvClient::with_dispatch_hook(move |request: &dyn Any| {
            let push = |name| seen.lock().unwrap().push(name);
            if let Some(request) = request.downcast_ref::<kvrpcpb::SplitRegionRequest>() {
                push("split");
                let nth = seen.lock().unwrap().iter().filter(|name| **name == "split").count();
                return answer(nth, request).map(|response| Box::new(response) as Box<dyn Any>);
            }
            if request.is::<kvrpcpb::CheckTxnStatusRequest>() {
                push("check");
                return Ok(Box::<kvrpcpb::CheckTxnStatusResponse>::default() as Box<dyn Any>);
            }
            if request.is::<kvrpcpb::PessimisticRollbackRequest>() {
                push("pessimistic rollback");
                return Ok(Box::<kvrpcpb::PessimisticRollbackResponse>::default() as Box<dyn Any>);
            }
            assert!(request.is::<kvrpcpb::ResolveLockRequest>());
            push("resolve");
            Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>)
        });
        let pd_client = MockPdClient::with_client_and_regions(kv, vec![region(1, b"", b"")]);
        let splitter = RegionSplitter {
            pd_client: Arc::new(pd_client),
            keyspace: Keyspace::Disable,
            keyspace_name: None,
            lock_resolver_context: ResolveLocksContext::default(),
        };
        (splitter, sent)
    }

    #[tokio::test]
    async fn source_go_tikv_kv_test_TestSplitRegionsPreservesLegacyKeyErrorBehavior() {
        let (splitter, sent) = splitter(|_, _| {
            Ok(locked(kvrpcpb::LockInfo {
                key: b"k".to_vec(),
                lock_version: 1,
                lock_ttl: 1,
                ..Default::default()
            }))
        });
        let (region_ids, result) = splitter.split_regions(vec![b"k".to_vec()], false, None).await;
        result.unwrap();
        assert!(region_ids.is_empty());
        assert_eq!(*sent.lock().unwrap(), ["split"], "a generic split resolves no lock");
    }

    #[tokio::test]
    async fn source_go_tikv_kv_test_TestSplitTxnFileRegionsResolvesLockAndRetries() {
        let (splitter, sent) = splitter(|nth, _| {
            Ok(if nth == 1 {
                locked(kvrpcpb::LockInfo {
                    key: b"k".to_vec(),
                    primary_lock: b"primary".to_vec(),
                    lock_version: 1,
                    ..Default::default()
                })
            } else {
                split_into(&[2, 1])
            })
        });
        splitter.split_txn_file_regions(vec![b"k".to_vec()]).await.unwrap();
        // The lock's transaction size is unknown (0), so only its key is resolved.
        assert_eq!(*sent.lock().unwrap(), ["split", "check", "resolve", "split"]);
    }

    #[tokio::test]
    #[serial]
    async fn source_go_tikv_kv_test_TestSplitTxnFileRegionsSplitsWithoutScattering() {
        crate::util::enable_failpoints();
        let _scenario = FailScenario::setup();
        fail::cfg("tikvclient/mockScatterRegionTimeout", "return(true)").unwrap();
        let (splitter, _) = splitter(|_, _| Ok(split_into(&[2, 1])));
        splitter.split_txn_file_regions(vec![b"txn-file-split".to_vec()]).await.unwrap();
        assert!(splitter.pd_client.scattered_region_ids().is_empty());
    }

    #[tokio::test]
    async fn source_go_tikv_kv_test_TestHandleSplitRegionKeyErrorsExpandsSharedLockHolders() {
        let holder = |version, op: kvrpcpb::Op| kvrpcpb::LockInfo {
            key: b"k".to_vec(),
            primary_lock: b"primary".to_vec(),
            lock_version: version,
            lock_type: op as i32,
            ..Default::default()
        };
        let shared = kvrpcpb::LockInfo {
            key: b"k".to_vec(),
            lock_type: kvrpcpb::Op::SharedLock as i32,
            shared_lock_infos: vec![
                holder(1, kvrpcpb::Op::PessimisticLock),
                holder(2, kvrpcpb::Op::Lock),
            ],
            ..Default::default()
        };
        let (splitter, sent) = splitter(|_, _| unreachable!());
        splitter
            .handle_split_region_key_errors(&new_backoffer(1), &locked(shared).errors)
            .await
            .unwrap();
        let sent = sent.lock().unwrap();
        assert!(sent.contains(&"pessimistic rollback") && sent.contains(&"resolve"), "{sent:?}");
    }

    /// client-go's `SendReq` sends again after a store failed it.
    #[tokio::test]
    async fn a_split_whose_store_failed_is_sent_again() {
        let (splitter, sent) = splitter(|nth, _| {
            if nth == 1 {
                return Err(Error::GrpcAPI(tonic::Status::unavailable("store is restarting")));
            }
            Ok(split_into(&[2, 3, 1]))
        });
        let (region_ids, result) =
            splitter.split_regions(vec![b"b".to_vec(), b"c".to_vec()], true, Some(7)).await;
        result.unwrap();
        assert_eq!(region_ids, [2, 3], "the last region keeps the old id");
        assert_eq!(*sent.lock().unwrap(), ["split", "split"]);
        assert_eq!(splitter.pd_client.scattered_region_ids(), [vec![2], vec![3]]);
    }

    /// A batch whose region changed is grouped again over the new regions,
    /// and a key that starts one of them is split already.
    #[tokio::test]
    async fn a_split_of_a_changed_region_is_grouped_again() {
        let pd = Arc::new(StdMutex::new(None::<Arc<MockPdClient>>));
        let changed = Arc::clone(&pd);
        let batches = Arc::new(StdMutex::new(Vec::new()));
        let seen = Arc::clone(&batches);
        let (splitter, _) = splitter(move |nth, request| {
            let mut keys = request.split_keys.clone();
            if nth == 1 {
                let pd = changed.lock().unwrap().clone().unwrap();
                pd.replace_regions(vec![region(5, b"", b"m"), region(6, b"m", b"")]);
                return Ok(kvrpcpb::SplitRegionResponse {
                    region_error: Some(Box::new(errorpb::Error {
                        region_not_found: Some(Default::default()),
                        ..Default::default()
                    })),
                    ..Default::default()
                });
            }
            let first = u64::from(keys[0][0]);
            seen.lock().unwrap().append(&mut keys);
            Ok(split_into(&[first, 1]))
        });
        *pd.lock().unwrap() = Some(Arc::clone(&splitter.pd_client));
        let keys = vec![b"a".to_vec(), b"m".to_vec(), b"x".to_vec()];
        let (mut region_ids, result) = splitter.split_regions(keys, false, None).await;
        result.unwrap();
        region_ids.sort_unstable();
        assert_eq!(region_ids, [u64::from(b'a'), u64::from(b'x')]);
        batches.lock().unwrap().sort();
        assert_eq!(*batches.lock().unwrap(), [b"a".to_vec(), b"x".to_vec()]);
    }

    /// Go `TestSplitRegionTimeout`: a split that times out made no region;
    /// a scatter that times out leaves the regions the split made.
    #[tokio::test]
    #[serial]
    async fn a_split_ends_with_its_callers_deadline() {
        crate::util::enable_failpoints();
        for (failpoint, want) in [
            ("tikvclient/mockSplitRegionTimeout", vec![]),
            ("tikvclient/mockScatterRegionTimeout", vec![2_u64, 3]),
        ] {
            let _scenario = FailScenario::setup();
            fail::cfg(failpoint, "return(true)").unwrap();
            let (splitter, _) = splitter(|_, _| Ok(split_into(&[2, 3, 1])));
            let started = Instant::now();
            let scope = Cancellation::background().with_deadline(started + Duration::from_millis(100));
            let keys = vec![b"b".to_vec(), b"c".to_vec()];
            let (region_ids, result) =
                with_rpc_cancellation(scope, splitter.split_regions(keys, true, None)).await;
            assert!(result.is_err(), "{failpoint}");
            assert_eq!(region_ids, want, "{failpoint}");
            assert!(started.elapsed() < Duration::from_secs(5), "{failpoint}");
        }
    }

    #[test]
    fn source_uncovered_internal_kvrpc_split_region_consumer_keeps_2049_boundary() {
        let keys = (0_u32..2_050).map(|index| index.to_be_bytes().to_vec()).collect();
        let batches = crate::request::key_batches(keys, SPLIT_BATCH_REGION_LIMIT as isize);
        assert_eq!(batches.iter().map(Vec::len).collect::<Vec<_>>(), [2_049, 1]);
    }

    fn scattering(header_error: Option<pdpb::Error>) -> pdpb::GetOperatorResponse {
        pdpb::GetOperatorResponse {
            header: Some(pdpb::ResponseHeader { error: header_error, ..Default::default() }),
            desc: b"scatter-region".to_vec(),
            status: pdpb::OperatorStatus::Running as i32,
            ..Default::default()
        }
    }

    /// client-go `WaitScatterRegionFinish`: it asks again while PD still
    /// scatters the region, until its backoff budget is gone, and a PD error
    /// ends it.
    #[tokio::test]
    async fn a_scatter_is_awaited_until_pd_finished_it() {
        let failed = pdpb::Error {
            r#type: pdpb::ErrorType::Unknown as i32,
            message: "operator failed".to_owned(),
        };
        for (answers, want) in [
            (vec![scattering(None), scattering(None)], Ok(3)),
            (vec![scattering(None), scattering(Some(failed))], Err("operator failed")),
            (vec![scattering(None); 100], Err("")),
        ] {
            let pd = Arc::new(MockPdClient::default());
            pd.set_operators(answers);
            let result = wait_scatter_region_finish(Arc::clone(&pd), 7, 20).await;
            match (result, want) {
                (Ok(()), Ok(calls)) => assert_eq!(pd.operator_region_ids().len(), calls),
                (Err(error), Err(text)) => assert!(error.to_string().contains(text), "{error}"),
                (result, want) => panic!("{result:?}, want {want:?}"),
            }
        }
    }
}
