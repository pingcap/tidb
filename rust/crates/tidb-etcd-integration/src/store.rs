//! etcd's `mvcc` store and `lease` lessor of one member, in memory: the live
//! keys, and every event since the first revision.

use std::collections::BTreeMap;
use std::ops::{Bound, RangeBounds};

use tidb_proto::etcdserverpb::compare::{CompareResult, CompareTarget, TargetUnion};
use tidb_proto::etcdserverpb::range_request::{SortOrder, SortTarget};
use tidb_proto::etcdserverpb::request_op::Request as Op;
use tidb_proto::etcdserverpb::response_op::Response as OpResponse;
use tidb_proto::etcdserverpb::watch_create_request::FilterType;
use tidb_proto::etcdserverpb::{
    Compare, DeleteRangeRequest, DeleteRangeResponse, PutRequest, PutResponse, RangeRequest, RangeResponse,
    RequestOp, ResponseHeader, ResponseOp, TxnRequest, TxnResponse, WatchCreateRequest, WatchResponse,
};
use tidb_proto::mvccpb::event::EventType;
use tidb_proto::mvccpb::{Event, KeyValue};
use tokio::sync::mpsc::UnboundedSender;
use tokio::time::{Duration, Instant};
use tonic::Status;

/// What a watch stream's client receives.
pub(crate) type WatchSender = UnboundedSender<Result<WatchResponse, Status>>;

/// etcd's `[key, range_end)`, with its two special ends: none is the one key,
/// and `\0` is every key from `key` on.
struct Range<'a> {
    key: &'a [u8],
    end: &'a [u8],
}

impl Range<'_> {
    fn bounds(&self) -> (Bound<&[u8]>, Bound<&[u8]>) {
        let end = match self.end {
            [] => Bound::Included(self.key),
            [0] => Bound::Unbounded,
            end => Bound::Excluded(end),
        };
        (Bound::Included(self.key), end)
    }

    /// An end at or before the key makes an empty range, which `BTreeMap`
    /// does not accept.
    fn is_empty(&self) -> bool {
        !matches!(self.end, [] | [0]) && self.end <= self.key
    }

    fn contains(&self, key: &[u8]) -> bool {
        !self.is_empty() && RangeBounds::<[u8]>::contains(&self.bounds(), key)
    }
}

/// One `WatchCreateRequest` in place.
struct Watcher {
    stream: u64,
    id: i64,
    request: WatchCreateRequest,
    sender: WatchSender,
}

/// A lease and when it ends.
struct Lease {
    granted_ttl: i64,
    expiry: Instant,
}

/// One member's state.
pub(crate) struct Store {
    revision: i64,
    compacted: i64,
    kvs: BTreeMap<Vec<u8>, KeyValue>,
    history: Vec<Event>,
    watchers: Vec<Watcher>,
    leases: BTreeMap<i64, Lease>,
    last_lease: i64,
}

impl Default for Store {
    /// A new etcd is at revision 1.
    fn default() -> Self {
        Self {
            revision: 1,
            compacted: 0,
            kvs: BTreeMap::new(),
            history: Vec::new(),
            watchers: Vec::new(),
            leases: BTreeMap::new(),
            last_lease: 0,
        }
    }
}

fn lease_not_found() -> Status {
    Status::not_found("etcdserver: requested lease not found")
}

impl Store {
    pub(crate) fn header(&self) -> Option<ResponseHeader> {
        Some(ResponseHeader {
            cluster_id: 1,
            member_id: 1,
            revision: self.revision,
            raft_term: 2,
        })
    }

    pub(crate) fn watchers(&self) -> usize {
        self.watchers.len()
    }

    /// The live keys at `revision`, zero for now.
    fn at(&self, revision: i64) -> Result<std::borrow::Cow<'_, BTreeMap<Vec<u8>, KeyValue>>, Status> {
        if revision > self.revision {
            return Err(Status::out_of_range("etcdserver: mvcc: required revision is a future revision"));
        }
        if revision <= 0 || revision == self.revision {
            return Ok(std::borrow::Cow::Borrowed(&self.kvs));
        }
        if revision < self.compacted {
            return Err(Status::out_of_range("etcdserver: mvcc: required revision has been compacted"));
        }
        let mut kvs = BTreeMap::new();
        for event in &self.history {
            let kv = event.kv.as_ref().expect("an event names its key");
            if kv.mod_revision > revision {
                break;
            }
            match event.r#type() {
                EventType::Put => kvs.insert(kv.key.clone(), kv.clone()),
                EventType::Delete => kvs.remove(&kv.key),
            };
        }
        Ok(std::borrow::Cow::Owned(kvs))
    }

    pub(crate) fn range(&self, request: &RangeRequest) -> Result<RangeResponse, Status> {
        if request.key.is_empty() {
            return Err(Status::invalid_argument("etcdserver: key is not provided"));
        }
        let kvs = self.at(request.revision)?;
        let range = Range {
            key: &request.key,
            end: &request.range_end,
        };
        let mut found: Vec<&KeyValue> = if range.is_empty() {
            Vec::new()
        } else {
            kvs.range::<[u8], _>(range.bounds()).map(|(_, kv)| kv).collect()
        };
        let count = i64::try_from(found.len()).expect("a count fits i64");
        if request.count_only {
            return Ok(RangeResponse {
                header: self.header(),
                count,
                ..Default::default()
            });
        }
        let within = |value: i64, min: i64, max: i64| (min == 0 || value >= min) && (max == 0 || value <= max);
        found.retain(|kv| {
            within(kv.mod_revision, request.min_mod_revision, request.max_mod_revision)
                && within(kv.create_revision, request.min_create_revision, request.max_create_revision)
        });
        // etcd sorts ascending when only the target is given.
        let order = match request.sort_order() {
            SortOrder::None if request.sort_target() != SortTarget::Key => SortOrder::Ascend,
            order => order,
        };
        if order != SortOrder::None {
            match request.sort_target() {
                SortTarget::Key => {}
                SortTarget::Version => found.sort_by_key(|kv| kv.version),
                SortTarget::Create => found.sort_by_key(|kv| kv.create_revision),
                SortTarget::Mod => found.sort_by_key(|kv| kv.mod_revision),
                SortTarget::Value => found.sort_by(|a, b| a.value.cmp(&b.value)),
            }
            if order == SortOrder::Descend {
                found.reverse();
            }
        }
        let limit = usize::try_from(request.limit).ok().filter(|limit| *limit > 0).unwrap_or(usize::MAX);
        let more = found.len() > limit;
        Ok(RangeResponse {
            header: self.header(),
            kvs: found
                .into_iter()
                .take(limit)
                .map(|kv| {
                    let mut kv = kv.clone();
                    if request.keys_only {
                        kv.value.clear();
                    }
                    kv
                })
                .collect(),
            more,
            count,
        })
    }

    pub(crate) fn put(&mut self, request: PutRequest) -> Result<PutResponse, Status> {
        let mut events = Vec::new();
        let mut response = self.apply_put(request, &mut events)?;
        self.commit(events);
        response.header = self.header();
        Ok(response)
    }

    pub(crate) fn delete_range(&mut self, request: &DeleteRangeRequest) -> Result<DeleteRangeResponse, Status> {
        let mut events = Vec::new();
        let mut response = self.apply_delete_range(request, &mut events)?;
        self.commit(events);
        response.header = self.header();
        Ok(response)
    }

    pub(crate) fn txn(&mut self, request: TxnRequest) -> Result<TxnResponse, Status> {
        let mut puts = std::collections::BTreeSet::new();
        for op in request.success.iter().filter_map(|op| op.request.as_ref()) {
            if let Op::RequestPut(put) = op {
                if !puts.insert(put.key.clone()) {
                    return Err(Status::invalid_argument("etcdserver: duplicate key given in txn request"));
                }
            }
        }
        let before = self.kvs.clone();
        let mut events = Vec::new();
        match self.apply_txn(request, &mut events) {
            Ok(mut response) => {
                self.commit(events);
                response.header = self.header();
                Ok(response)
            }
            Err(error) => {
                self.kvs = before;
                Err(error)
            }
        }
    }

    pub(crate) fn compact(&mut self, revision: i64) -> Result<(), Status> {
        if revision <= self.compacted {
            return Err(Status::out_of_range("etcdserver: mvcc: required revision has been compacted"));
        }
        if revision > self.revision {
            return Err(Status::out_of_range("etcdserver: mvcc: required revision is a future revision"));
        }
        self.compacted = revision;
        Ok(())
    }

    fn apply_put(&mut self, request: PutRequest, events: &mut Vec<Event>) -> Result<PutResponse, Status> {
        if request.key.is_empty() {
            return Err(Status::invalid_argument("etcdserver: key is not provided"));
        }
        let previous = self.kvs.get(&request.key).cloned();
        if previous.is_none() && (request.ignore_value || request.ignore_lease) {
            return Err(Status::invalid_argument("etcdserver: key not found"));
        }
        let lease = match &previous {
            Some(kv) if request.ignore_lease => kv.lease,
            _ => request.lease,
        };
        if lease != 0 && !self.leases.contains_key(&lease) {
            return Err(lease_not_found());
        }
        let revision = self.revision + 1;
        let kv = KeyValue {
            create_revision: previous.as_ref().map_or(revision, |kv| kv.create_revision),
            mod_revision: revision,
            version: previous.as_ref().map_or(1, |kv| kv.version + 1),
            value: match &previous {
                Some(kv) if request.ignore_value => kv.value.clone(),
                _ => request.value,
            },
            lease,
            key: request.key,
        };
        self.kvs.insert(kv.key.clone(), kv.clone());
        events.push(Event {
            r#type: EventType::Put as i32,
            kv: Some(kv),
            prev_kv: previous.clone(),
        });
        Ok(PutResponse {
            header: None,
            prev_kv: previous.filter(|_| request.prev_kv),
        })
    }

    fn apply_delete_range(
        &mut self,
        request: &DeleteRangeRequest,
        events: &mut Vec<Event>,
    ) -> Result<DeleteRangeResponse, Status> {
        if request.key.is_empty() {
            return Err(Status::invalid_argument("etcdserver: key is not provided"));
        }
        let range = Range {
            key: &request.key,
            end: &request.range_end,
        };
        let revision = self.revision + 1;
        let mut deleted = Vec::new();
        self.kvs.retain(|key, kv| {
            let gone = range.contains(key);
            if gone {
                deleted.push(kv.clone());
            }
            !gone
        });
        events.extend(deleted.iter().map(|kv| Event {
            r#type: EventType::Delete as i32,
            kv: Some(KeyValue {
                key: kv.key.clone(),
                mod_revision: revision,
                ..Default::default()
            }),
            prev_kv: Some(kv.clone()),
        }));
        Ok(DeleteRangeResponse {
            header: None,
            deleted: i64::try_from(deleted.len()).expect("a count fits i64"),
            prev_kvs: if request.prev_kv { deleted } else { Vec::new() },
        })
    }

    fn apply_txn(&mut self, request: TxnRequest, events: &mut Vec<Event>) -> Result<TxnResponse, Status> {
        let succeeded = request.compare.iter().all(|compare| self.compare(compare));
        let ops = if succeeded { request.success } else { request.failure };
        let responses = ops
            .into_iter()
            .map(|RequestOp { request }| {
                let response = match request.ok_or_else(|| Status::invalid_argument("etcdserver: key not found"))? {
                    Op::RequestRange(request) => OpResponse::ResponseRange(self.range(&request)?),
                    Op::RequestPut(request) => OpResponse::ResponsePut(self.apply_put(request, events)?),
                    Op::RequestDeleteRange(request) => {
                        OpResponse::ResponseDeleteRange(self.apply_delete_range(&request, events)?)
                    }
                    Op::RequestTxn(request) => OpResponse::ResponseTxn(self.apply_txn(request, events)?),
                };
                Ok(ResponseOp {
                    response: Some(response),
                })
            })
            .collect::<Result<_, Status>>()?;
        Ok(TxnResponse {
            header: None,
            succeeded,
            responses,
        })
    }

    /// etcd `applyCompare`: every key of the range must hold, and an absent
    /// one compares as zeroes, but never by value.
    fn compare(&self, compare: &Compare) -> bool {
        let range = Range {
            key: &compare.key,
            end: &compare.range_end,
        };
        let absent = KeyValue::default();
        let mut found: Vec<&KeyValue> =
            self.kvs.iter().filter(|(key, _)| range.contains(key)).map(|(_, kv)| kv).collect();
        if found.is_empty() {
            if compare.target() == CompareTarget::Value {
                return false;
            }
            found.push(&absent);
        }
        found.into_iter().all(|kv| {
            let ordering = match &compare.target_union {
                Some(TargetUnion::Version(version)) => kv.version.cmp(version),
                Some(TargetUnion::CreateRevision(revision)) => kv.create_revision.cmp(revision),
                Some(TargetUnion::ModRevision(revision)) => kv.mod_revision.cmp(revision),
                Some(TargetUnion::Value(value)) => kv.value.cmp(value),
                Some(TargetUnion::Lease(lease)) => kv.lease.cmp(lease),
                // A zero is not sent.
                None => match compare.target() {
                    CompareTarget::Version => kv.version.cmp(&0),
                    CompareTarget::Create => kv.create_revision.cmp(&0),
                    CompareTarget::Mod => kv.mod_revision.cmp(&0),
                    CompareTarget::Value => kv.value.as_slice().cmp(&[]),
                    CompareTarget::Lease => kv.lease.cmp(&0),
                },
            };
            match compare.result() {
                CompareResult::Equal => ordering.is_eq(),
                CompareResult::Greater => ordering.is_gt(),
                CompareResult::Less => ordering.is_lt(),
                CompareResult::NotEqual => ordering.is_ne(),
            }
        })
    }

    /// Ends one write: a revision when it changed a key, and its events to
    /// the watchers.
    fn commit(&mut self, events: Vec<Event>) {
        if events.is_empty() {
            return;
        }
        self.revision += 1;
        let header = self.header();
        self.watchers
            .retain(|watcher| watcher.send(header.clone(), events.iter()).is_ok());
        self.history.extend(events);
    }

    /// Opens a watch on `stream`, from the revision it names.
    pub(crate) fn watch(&mut self, stream: u64, mut request: WatchCreateRequest, sender: WatchSender) {
        let ids = |id: i64| self.watchers.iter().any(|watcher| watcher.stream == stream && watcher.id == id);
        if request.watch_id == 0 {
            request.watch_id = (0..).find(|id| !ids(*id)).expect("a stream has a free watch ID");
        }
        let created = WatchResponse {
            header: self.header(),
            watch_id: request.watch_id,
            created: true,
            ..Default::default()
        };
        if sender.send(Ok(created)).is_err() {
            return;
        }
        if request.start_revision > 0 && request.start_revision < self.compacted {
            let _ = sender.send(Ok(WatchResponse {
                header: self.header(),
                watch_id: request.watch_id,
                canceled: true,
                compact_revision: self.compacted,
                ..Default::default()
            }));
            return;
        }
        let watcher = Watcher {
            stream,
            id: request.watch_id,
            request,
            sender,
        };
        if watcher.request.start_revision > 0 {
            let since = self.history.iter().filter(|event| {
                event.kv.as_ref().is_some_and(|kv| kv.mod_revision >= watcher.request.start_revision)
            });
            if watcher.send(self.header(), since).is_err() {
                return;
            }
        }
        self.watchers.push(watcher);
    }

    pub(crate) fn cancel_watch(&mut self, stream: u64, id: i64, sender: &WatchSender) {
        let before = self.watchers.len();
        self.watchers.retain(|watcher| watcher.stream != stream || watcher.id != id);
        if self.watchers.len() != before {
            let _ = sender.send(Ok(WatchResponse {
                header: self.header(),
                watch_id: id,
                canceled: true,
                ..Default::default()
            }));
        }
    }

    pub(crate) fn close_watch_stream(&mut self, stream: u64) {
        self.watchers.retain(|watcher| watcher.stream != stream);
    }

    pub(crate) fn lease_grant(&mut self, id: i64, ttl: i64) -> Result<i64, Status> {
        if ttl <= 0 {
            return Err(Status::invalid_argument("etcdserver: lease TTL is not positive"));
        }
        if id != 0 && self.leases.contains_key(&id) {
            return Err(Status::failed_precondition("etcdserver: lease already exists"));
        }
        let id = if id == 0 {
            self.last_lease += 1;
            self.last_lease
        } else {
            id
        };
        let lease = Lease {
            granted_ttl: ttl,
            expiry: Instant::now() + Duration::from_secs(ttl.unsigned_abs()),
        };
        self.leases.insert(id, lease);
        Ok(id)
    }

    /// The renewed TTL, zero for a lease that is gone.
    pub(crate) fn lease_renew(&mut self, id: i64) -> i64 {
        self.leases.get_mut(&id).map_or(0, |lease| {
            lease.expiry = Instant::now() + Duration::from_secs(lease.granted_ttl.unsigned_abs());
            lease.granted_ttl
        })
    }

    /// The lease goes, and its keys with it.
    pub(crate) fn lease_revoke(&mut self, id: i64) -> Result<(), Status> {
        self.leases.remove(&id).ok_or_else(lease_not_found)?;
        let mut events = Vec::new();
        for key in self.lease_keys(id) {
            let request = DeleteRangeRequest {
                key,
                ..Default::default()
            };
            self.apply_delete_range(&request, &mut events)?;
        }
        self.commit(events);
        Ok(())
    }

    pub(crate) fn lease_keys(&self, id: i64) -> Vec<Vec<u8>> {
        self.kvs.values().filter(|kv| kv.lease == id).map(|kv| kv.key.clone()).collect()
    }

    /// The granted TTL and what is left of it.
    pub(crate) fn lease_ttl(&self, id: i64) -> Option<(i64, i64)> {
        self.leases.get(&id).map(|lease| {
            let left = lease.expiry.saturating_duration_since(Instant::now()).as_secs();
            (lease.granted_ttl, i64::try_from(left).expect("a TTL fits i64"))
        })
    }

    pub(crate) fn lease_ids(&self) -> Vec<i64> {
        self.leases.keys().copied().collect()
    }

    /// Revokes what has expired; answers when the next lease does.
    pub(crate) fn revoke_expired(&mut self) -> Option<Instant> {
        let now = Instant::now();
        let expired: Vec<i64> =
            self.leases.iter().filter(|(_, lease)| lease.expiry <= now).map(|(id, _)| *id).collect();
        for id in expired {
            self.lease_revoke(id).expect("the lease was just found");
        }
        self.leases.values().map(|lease| lease.expiry).min()
    }
}

impl Watcher {
    /// The events this watch asked for, in one response, as etcd sends one
    /// revision's or a late watch's backlog.
    fn send<'a>(&self, header: Option<ResponseHeader>, events: impl Iterator<Item = &'a Event>) -> Result<(), ()> {
        let range = Range {
            key: &self.request.key,
            end: &self.request.range_end,
        };
        let events: Vec<Event> = events
            .filter(|event| event.kv.as_ref().is_some_and(|kv| range.contains(&kv.key)))
            .filter(|event| {
                let dropped = match event.r#type() {
                    EventType::Put => FilterType::Noput,
                    EventType::Delete => FilterType::Nodelete,
                };
                !self.request.filters.contains(&(dropped as i32))
            })
            .map(|event| {
                let mut event = event.clone();
                if !self.request.prev_kv {
                    event.prev_kv = None;
                }
                event
            })
            .collect();
        if events.is_empty() {
            return if self.sender.is_closed() { Err(()) } else { Ok(()) };
        }
        self.sender
            .send(Ok(WatchResponse {
                header,
                watch_id: self.id,
                events,
                ..Default::default()
            }))
            .map_err(drop)
    }
}
