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

//! Go `pkg/timer/tablestore/notifier.go`: the etcd-backed timer event
//! notifier. The wire document and key namespace intentionally stay compatible
//! with Go so a Rust and Go timer store can watch one another's mutations.

use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tidb_gocontext::GoContext as _;
use tidb_gocontext::{CancelFunc, Context as GoContext};
use tidb_goruntime::chan::{after, bounded, never, Receiver, Sender};
use tidb_goruntime::proc::JoinHandle;
use tidb_goruntime::sync::Mutex;
use tidb_log::{Field, Logger, Value};
use tidb_logutil::{bg_logger, zap_error};
use tidb_pd_client::{EtcdClient, WatchOptions};
use tidb_timer::store::{
    Context, TimerWatchEventNotifier, WatchTimerChan, WatchTimerEvent, WatchTimerEventType, WatchTimerResponse,
};
use tidb_timer::uuid::new_uuid_hex;
use tidb_util::etcd::Session;

const NOTIFY_TIMEOUT: Duration = Duration::from_secs(20);
const MIN_NOTIFY_INTERVAL: Duration = Duration::from_secs(1);
const ETCD_NOTIFY_KEY_TTL_SECONDS: i64 = 60;
const WATCH_TIMER_EVENT_CREATE: &str = "create";
const WATCH_TIMER_EVENT_UPDATE: &str = "update";
const WATCH_TIMER_EVENT_DELETE: &str = "delete";

#[derive(Default, serde::Deserialize)]
#[serde(default)]
struct NotifyEvent {
    #[serde(deserialize_with = "tidb_goruntime::go_json::null_as_default")]
    tp: std::borrow::Cow<'static, str>,
    #[serde(deserialize_with = "tidb_goruntime::go_json::null_as_default")]
    timer_id: String,
    #[serde(deserialize_with = "tidb_goruntime::go_json::null_as_default")]
    timestamp: i64,
}

#[derive(Default, serde::Deserialize)]
#[serde(default)]
struct NotifyMessage {
    #[serde(deserialize_with = "tidb_goruntime::go_json::null_as_default")]
    events: Vec<NotifyEvent>,
}

/// What Go's `etcdNotifier` guards by `mu`.
struct NotifierState {
    /// Go `cancel`: `None` once closed.
    cancel: Option<CancelFunc>,
    events: Vec<NotifyEvent>,
    /// Go `wg`.
    goroutines: Vec<JoinHandle<()>>,
}

/// The part of Go's `etcdNotifier` its `notifyLoop` shares.
struct Notifier {
    ctx: GoContext,
    state: Mutex<NotifierState>,
    key: String,
    notify_bg_chan: Sender<()>,
    logger: Logger,
}

/// Go `etcdNotifier`.
pub struct EtcdNotifier {
    etcd: Arc<EtcdClient>,
    key_prefix: String,
    inner: Arc<Notifier>,
}

/// Go `NewEtcdNotifier`: creates a notifier based on etcd.
pub fn new_etcd_notifier(cluster_id: u64, etcd: Arc<EtcdClient>) -> Arc<EtcdNotifier> {
    let key_prefix = format!("/tidb/timer/cluster/{cluster_id}/notify/");
    let key = format!("{key_prefix}{}", new_uuid_hex());
    let inner = Notifier::start(key, Arc::clone(&etcd));
    Arc::new(EtcdNotifier { etcd, key_prefix, inner })
}

impl TimerWatchEventNotifier for EtcdNotifier {
    fn watch(&self, ctx: &Context) -> WatchTimerChan {
        let mut state = self.inner.state.lock().unwrap();
        let (ch, receiver) = bounded(0);
        if state.cancel.is_none() {
            // it means closed
            return receiver;
        }

        let logger = self.inner.logger.with_fields(&[Field::new("watcherID", Value::Str(new_uuid_hex()))]);
        let (etcd, key_prefix) = (Arc::clone(&self.etcd), self.key_prefix.clone());
        let (ctx, notifier_ctx) = (ctx.clone(), self.inner.ctx.clone());
        let watcher = tidb_goruntime::go::Builder::new()
            .name("timer-etcd-watch".to_owned())
            .spawn(move || {
                logger.info("new etcd watcher created to watch timer events", &[]);
                watch_events(&etcd, &key_prefix, &ctx, &notifier_ctx, &ch, &logger);
                logger.info("etcd watcher exited to watch timer events", &[]);
            })
            .expect("timer etcd watcher goroutine can be created");
        state.goroutines.push(watcher);
        receiver
    }

    fn notify(&self, tp: WatchTimerEventType, timer_id: &str) {
        self.inner.notify(tp, timer_id);
    }

    fn close(&self) {
        self.inner.close();
    }
}

impl Drop for EtcdNotifier {
    fn drop(&mut self) {
        self.inner.close();
    }
}

/// The loop of Go `Watch`'s goroutine.
fn watch_events(
    etcd: &EtcdClient,
    key_prefix: &str,
    ctx: &Context,
    notifier_ctx: &GoContext,
    ch: &Sender<WatchTimerResponse>,
    logger: &Logger,
) {
    let options = WatchOptions { with_prefix: true, ..WatchOptions::default() };
    let etcd_ch = etcd.watch(notifier_ctx, key_prefix, options);
    let (ctx_done, notifier_done) = (ctx.done(), notifier_ctx.done());
    loop {
        let etcd_resp = tidb_goruntime::select! {
            recv(ctx_done) -> _ => return,
            recv(notifier_done) -> _ => return,
            recv(etcd_ch) -> response => match response {
                Ok(response) => response,
                Err(_) => return,
            },
        };

        for event in etcd_resp.events.iter().filter(|event| !event.deleted) {
            let response = match decode_notify_message(&event.value, logger) {
                Ok(response) => response,
                Err(error) => {
                    logger.error("failed to decode message", &[zap_error(error)]);
                    continue;
                }
            };
            tidb_goruntime::select! {
                recv(ctx_done) -> _ => return,
                recv(notifier_done) -> _ => return,
                send(ch, response) -> sent => if sent.is_err() {
                    return;
                },
            }
        }
    }
}

impl Notifier {
    fn start(key: String, etcd: Arc<EtcdClient>) -> Arc<Self> {
        let (ctx, cancel) = GoContext::with_cancel(&GoContext::background());
        let (notify_bg_chan, notified) = bounded(1);
        let notifier = Arc::new(Self {
            ctx,
            state: Mutex::new(NotifierState {
                cancel: Some(cancel),
                events: Vec::with_capacity(8),
                goroutines: Vec::new(),
            }),
            logger: bg_logger().with_fields(&[Field::new("EtcdKey", Value::Str(key.clone()))]),
            key,
            notify_bg_chan,
        });
        let worker = Arc::clone(&notifier);
        let notify_loop = tidb_goruntime::go::Builder::new()
            .name("timer-etcd-notify".to_owned())
            .spawn(move || {
                worker.logger.info("etcd notify loop to watch timer events started", &[]);
                worker.notify_loop(&etcd, &notified);
                worker.logger.info("etcd notify loop to watch timer events stopped", &[]);
            })
            .expect("timer etcd notifier goroutine can be created");
        notifier.state.lock().unwrap().goroutines.push(notify_loop);
        notifier
    }

    /// Go `Notify`.
    fn notify(&self, tp: WatchTimerEventType, timer_id: &str) {
        let event =
            NotifyEvent { tp: event_type_to_wire(tp).into(), timer_id: timer_id.to_owned(), timestamp: unix_timestamp() };
        let mut state = self.state.lock().unwrap();
        if state.cancel.is_none() {
            // it means closed
            return;
        }
        state.events.push(event);
        let _ = self.notify_bg_chan.try_send(());
    }

    /// Go `notifyLoop`, whose lease and its keepalive are one [`Session`].
    fn notify_loop(&self, etcd: &Arc<EtcdClient>, notified: &Receiver<()>) {
        let done = self.ctx.done();
        let mut session: Option<Session> = None;
        let mut last_notify: Option<Instant> = None;
        loop {
            let keep_alive = session.as_ref().map_or_else(never, Session::done);
            tidb_goruntime::select! {
                recv(done) -> _ => return,
                recv(keep_alive) -> _ => {
                    // The session ends with the notifier too.
                    if self.ctx.err().is_some() {
                        return;
                    }
                    session = None;
                    // Go logs the lease after it reset it.
                    self.logger.warn("keep alive failed with etcd", &[Field::new("lease", Value::I64(0))]);
                },
                recv(notified) -> _ => {
                    let interval = last_notify.map_or(MIN_NOTIFY_INTERVAL, |last| last.elapsed());
                    if interval < MIN_NOTIFY_INTERVAL {
                        let timer = after(MIN_NOTIFY_INTERVAL - interval);
                        tidb_goruntime::select! {
                            recv(timer) -> _ => {},
                            recv(done) -> _ => return,
                        }
                    }

                    last_notify = Some(Instant::now());
                    let lease = match &session {
                        Some(session) => session.lease(),
                        // Go `newLease`.
                        None => match Session::new(&self.ctx, Arc::clone(etcd), ETCD_NOTIFY_KEY_TTL_SECONDS) {
                            Ok(new_session) => session.insert(new_session).lease(),
                            Err(error) => {
                                self.logger.error("create lease failed", &[zap_error(error)]);
                                continue;
                            }
                        },
                    };
                    self.send_events(etcd, lease);
                },
            }
        }
    }

    /// Go `sendEvents`.
    fn send_events(&self, etcd: &EtcdClient, lease: i64) {
        // Go `takeEvents`.
        let events = std::mem::take(&mut self.state.lock().unwrap().events);
        if events.is_empty() {
            return;
        }
        let message = encode_notify_message(&events);
        let put = etcd.put_with_lease_with_timeout(self.key.as_bytes(), message.as_bytes(), lease, NOTIFY_TIMEOUT);
        if let Err(error) = put {
            self.logger.error("failed to put key", &[zap_error(error)]);
        }
    }

    /// Go `Close`.
    fn close(&self) {
        let goroutines = {
            let mut state = self.state.lock().unwrap();
            if let Some(cancel) = state.cancel.take() {
                cancel.cancel();
            }
            std::mem::take(&mut state.goroutines)
        };
        for goroutine in goroutines {
            let _ = goroutine.join();
        }
    }
}

fn event_type_to_wire(tp: WatchTimerEventType) -> &'static str {
    match tp {
        WatchTimerEventType::Create => WATCH_TIMER_EVENT_CREATE,
        WatchTimerEventType::Update => WATCH_TIMER_EVENT_UPDATE,
        WatchTimerEventType::Delete => WATCH_TIMER_EVENT_DELETE,
    }
}

/// Go `(*notifyEvent).toWatchEvent`.
fn to_watch_event(tp: &str, timer_id: &str) -> Result<WatchTimerEvent, String> {
    if timer_id.is_empty() {
        return Err("timerID is empty".to_owned());
    }
    let tp = match tp {
        WATCH_TIMER_EVENT_CREATE => WatchTimerEventType::Create,
        WATCH_TIMER_EVENT_UPDATE => WatchTimerEventType::Update,
        WATCH_TIMER_EVENT_DELETE => WatchTimerEventType::Delete,
        _ => return Err(format!("invalid WatchTimerEventType: {tp}")),
    };
    Ok(WatchTimerEvent { tp, timer_id: timer_id.to_owned() })
}

fn unix_timestamp() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

fn encode_notify_message(events: &[NotifyEvent]) -> String {
    let mut output = String::from(r#"{"events":["#);
    for (index, event) in events.iter().enumerate() {
        if index != 0 {
            output.push(',');
        }
        output.push('{');
        output.push_str(r#""tp":"#);
        tidb_goruntime::append_go_json_string(&mut output, event.tp.as_bytes());
        output.push_str(r#","timer_id":"#);
        tidb_goruntime::append_go_json_string(&mut output, event.timer_id.as_bytes());
        output.push_str(r#","timestamp":"#);
        output.push_str(&event.timestamp.to_string());
        output.push('}');
    }
    output.push_str("]}");
    output
}

/// Go `json.Unmarshal` of a `notifyMessage`, and its events as watch events;
/// one that cannot be is logged and skipped.
fn decode_notify_message(payload: &[u8], logger: &Logger) -> Result<WatchTimerResponse, String> {
    let message: NotifyMessage = serde_json::from_slice(payload).map_err(|error| error.to_string())?;
    let mut response = WatchTimerResponse { events: Vec::with_capacity(message.events.len()) };
    for event in &message.events {
        match to_watch_event(&event.tp, &event.timer_id) {
            Ok(event) => response.events.push(event),
            Err(error) => logger.error(
                "failed to make a watch event",
                &[zap_error(error), Field::new("json", Value::ByteString(payload.to_vec()))],
            ),
        }
    }
    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
    use tidb_etcd_integration::{Call, ClusterV3, Status};

    /// What the member was asked, and how much of it fails.
    #[derive(Default)]
    struct Seen {
        grant_failures: AtomicI64,
        grants: AtomicI64,
        renewals: AtomicUsize,
        puts: Mutex<Vec<i64>>,
    }

    /// An etcd member whose first `grant_failures` grants fail; `renewal`
    /// runs before it answers a keepalive.
    fn etcd(
        grant_failures: i64,
        renewal: impl Fn(&EtcdClient, i64) -> Result<(), Status> + Send + Sync + 'static,
    ) -> (ClusterV3, Arc<Seen>) {
        let (cluster, seen) = (ClusterV3::new(), Arc::new(Seen::default()));
        seen.grant_failures.store(grant_failures, Ordering::SeqCst);
        let (member, own) = (Arc::clone(&seen), cluster.client());
        cluster.intercept(move |call, _| {
            match call {
                Call::LeaseGrant(request) => {
                    assert_eq!(request.ttl, 60);
                    if member.grant_failures.fetch_sub(1, Ordering::SeqCst) > 0 {
                        return Err(Status::unavailable("etcd is down"));
                    }
                    member.grants.fetch_add(1, Ordering::SeqCst);
                }
                Call::LeaseKeepAlive(request) => {
                    member.renewals.fetch_add(1, Ordering::SeqCst);
                    return renewal(&own, request.id);
                }
                Call::LeaseRevoke(request) => member.puts.lock().unwrap().push(-request.id),
                Call::Put(request) => member.puts.lock().unwrap().push(request.lease),
                _ => {}
            }
            Ok(())
        });
        (cluster, seen)
    }

    fn eventually(condition: impl FnMut() -> bool) {
        tidb_goruntime::testify::eventually(condition, Duration::from_secs(60), Duration::from_millis(5));
    }

    /// Go `notifyLoop`: `KeepAlive` renews the lease however often events
    /// come, so steady activity does not let the key's lease expire. The
    /// member refuses each renewal, so the next one follows soon.
    #[test]
    fn steady_events_do_not_stop_the_lease_renewals() {
        let (cluster, seen) = etcd(0, |_, _| Err(Status::unavailable("etcd is busy")));
        let notifier = Notifier::start("key".to_owned(), cluster.client());
        eventually(|| {
            notifier.notify(WatchTimerEventType::Update, "1");
            seen.renewals.load(Ordering::SeqCst) >= 3
        });
        notifier.close();
        assert_eq!(seen.grants.load(Ordering::SeqCst), 1);
        // Go leaves the lease to end by itself.
        let lease = cluster.client().get_key_value(b"key").unwrap().unwrap().lease;
        assert!(seen.puts.lock().unwrap().iter().all(|put| *put == lease));
        // A closed notifier takes no more events.
        let left = notifier.state.lock().unwrap().events.len();
        notifier.notify(WatchTimerEventType::Update, "2");
        assert_eq!(notifier.state.lock().unwrap().events.len(), left);
    }

    /// Go `notifyLoop`: after a failed `newLease` the events wait for the
    /// next notification, and a lease that ended is replaced with it.
    #[test]
    fn the_next_notification_makes_a_new_lease() {
        // The first lease ends at its first renewal, once a key is under it.
        let first = AtomicI64::new(0);
        let (cluster, seen) = etcd(1, move |client, lease| {
            if first.compare_exchange(0, lease, Ordering::SeqCst, Ordering::SeqCst).is_ok() {
                eventually(|| client.get(b"key").unwrap().is_some());
                client.lease_revoke(lease).unwrap();
            }
            Ok(())
        });
        let notifier = Notifier::start("key".to_owned(), cluster.client());
        notifier.notify(WatchTimerEventType::Create, "1");
        eventually(|| seen.grant_failures.load(Ordering::SeqCst) == 0);
        assert!(seen.puts.lock().unwrap().is_empty());
        notifier.notify(WatchTimerEventType::Update, "1");
        // The first lease's put and its end.
        eventually(|| seen.puts.lock().unwrap().len() == 2);
        let first = seen.puts.lock().unwrap()[0];
        assert_eq!(seen.puts.lock().unwrap()[1], -first);
        // The loop learns of the ended lease a moment after the keepalive.
        eventually(|| {
            notifier.notify(WatchTimerEventType::Update, "1");
            seen.puts.lock().unwrap().iter().any(|put| *put > 0 && *put != first)
        });
        notifier.close();
        assert_eq!(seen.grants.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn notify_message_matches_go_json_and_round_trips() {
        let events = vec![
            NotifyEvent {
                tp: WATCH_TIMER_EVENT_CREATE.into(),
                timer_id: "timer<1>\"".to_owned(),
                timestamp: 123,
            },
            NotifyEvent {
                tp: WATCH_TIMER_EVENT_DELETE.into(),
                timer_id: "timer-2".to_owned(),
                timestamp: 456,
            },
        ];
        let encoded = encode_notify_message(&events);
        assert_eq!(
            encoded,
            r#"{"events":[{"tp":"create","timer_id":"timer\u003c1\u003e\"","timestamp":123},{"tp":"delete","timer_id":"timer-2","timestamp":456}]}"#
        );

        let response = decode_notify_message(encoded.as_bytes(), &bg_logger()).expect("valid Go message");
        assert_eq!(
            response.events,
            vec![
                WatchTimerEvent {
                    tp: WatchTimerEventType::Create,
                    timer_id: "timer<1>\"".to_owned(),
                },
                WatchTimerEvent {
                    tp: WatchTimerEventType::Delete,
                    timer_id: "timer-2".to_owned(),
                },
            ]
        );
    }

    #[test]
    fn decode_skips_invalid_events_like_go() {
        let payload = br#"{"events":[{"tp":"unknown","timer_id":"1"},{"tp":"update","timer_id":""},{"tp":"update","timer_id":"2"}]}"#;
        let response = decode_notify_message(payload, &bg_logger()).expect("valid JSON document");
        assert_eq!(
            response.events,
            vec![WatchTimerEvent {
                tp: WatchTimerEventType::Update,
                timer_id: "2".to_owned(),
            }]
        );
    }
}
