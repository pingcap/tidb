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

use crate::json::{parse, JsonValue};
use tidb_gocontext::{CancelFunc, Context as GoContext};
use tidb_goruntime::chan::{after, bounded, never, unbounded, Receiver, Sender};
use tidb_goruntime::proc::JoinHandle;
use tidb_goruntime::sync::Mutex;
use tidb_log::{Field, Logger, Value};
use tidb_logutil::{bg_logger, zap_error};
use tidb_pd_client::{EtcdClient, WatchResponse};
use tidb_timer::store::{
    Context, TimerWatchEventNotifier, WatchTimerChan, WatchTimerEvent, WatchTimerEventType, WatchTimerResponse,
};
use tidb_timer::uuid::new_uuid_hex;
use tidb_util::etcd::{LeaseClient, Session};

const NOTIFY_TIMEOUT: Duration = Duration::from_secs(20);
const MIN_NOTIFY_INTERVAL: Duration = Duration::from_secs(1);
const ETCD_NOTIFY_KEY_TTL_SECONDS: i64 = 60;
const WATCH_TIMER_EVENT_CREATE: &str = "create";
const WATCH_TIMER_EVENT_UPDATE: &str = "update";
const WATCH_TIMER_EVENT_DELETE: &str = "delete";

struct NotifyEvent {
    tp: &'static str,
    timer_id: String,
    timestamp: i64,
}

/// The etcd write of [`Notifier::send_events`].
trait NotifyEtcd: LeaseClient {
    fn put_with_lease(&self, key: &str, value: &str, lease: i64) -> Result<(), String>;
}

impl NotifyEtcd for EtcdClient {
    fn put_with_lease(&self, key: &str, value: &str, lease: i64) -> Result<(), String> {
        self.put_with_lease_with_timeout(key.as_bytes(), value.as_bytes(), lease, NOTIFY_TIMEOUT)
            .map_err(|error| error.to_string())
    }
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
pub fn new_etcd_timer_watch_event_notifier(cluster_id: u64, etcd: Arc<EtcdClient>) -> Arc<EtcdNotifier> {
    let key_prefix = format!("/tidb/timer/cluster/{cluster_id}/notify/");
    let key = format!("{key_prefix}{}", new_uuid_hex());
    let inner = Notifier::start(key, Arc::clone(&etcd) as Arc<dyn NotifyEtcd>);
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
    let (etcd_sender, etcd_ch) = unbounded::<WatchResponse>();
    let watcher = etcd.watch_prefix_responses(
        key_prefix.as_bytes().to_vec(),
        0,
        || false,
        move |response| drop(etcd_sender.send(response.clone())),
    );
    let Ok(_watcher) = watcher else {
        return;
    };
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
    fn start(key: String, etcd: Arc<dyn NotifyEtcd>) -> Arc<Self> {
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
            NotifyEvent { tp: event_type_to_wire(tp), timer_id: timer_id.to_owned(), timestamp: unix_timestamp() };
        let mut state = self.state.lock().unwrap();
        if state.cancel.is_none() {
            // it means closed
            return;
        }
        state.events.push(event);
        let _ = self.notify_bg_chan.try_send(());
    }

    /// Go `notifyLoop`, whose lease and its keepalive are one [`Session`].
    fn notify_loop(&self, etcd: &Arc<dyn NotifyEtcd>, notified: &Receiver<()>) {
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
                        None => {
                            let client = Arc::clone(etcd) as Arc<dyn LeaseClient>;
                            match Session::new(&self.ctx, client, ETCD_NOTIFY_KEY_TTL_SECONDS) {
                                Ok(new_session) => session.insert(new_session).lease(),
                                Err(error) => {
                                    self.logger.error("create lease failed", &[zap_error(error)]);
                                    continue;
                                }
                            }
                        }
                    };
                    self.send_events(etcd.as_ref(), lease);
                },
            }
        }
    }

    /// Go `sendEvents`.
    fn send_events(&self, etcd: &dyn NotifyEtcd, lease: i64) {
        // Go `takeEvents`.
        let events = std::mem::take(&mut self.state.lock().unwrap().events);
        if events.is_empty() {
            return;
        }
        if let Err(error) = etcd.put_with_lease(&self.key, &encode_notify_message(&events), lease) {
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
    let text = std::str::from_utf8(payload).map_err(|error| error.to_string())?;
    let document = parse(text)?;
    if !matches!(document, JsonValue::Object(_)) {
        return Err("json: cannot unmarshal value into Go value of type tablestore.notifyMessage".to_owned());
    }
    let events = match document.get("events") {
        None | Some(JsonValue::Null) => &[],
        Some(events) => events.as_array().ok_or("json: cannot unmarshal value into Go struct field notifyMessage.events")?,
    };
    let mut response = WatchTimerResponse { events: Vec::with_capacity(events.len()) };
    for event in events {
        let text_of = |key: &str| match event.get(key) {
            None | Some(JsonValue::Null) => Ok(""),
            Some(value) => value
                .as_str()
                .ok_or_else(|| format!("json: cannot unmarshal value into Go struct field notifyEvent.events.{key}")),
        };
        match to_watch_event(text_of("tp")?, text_of("timer_id")?) {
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

    /// Counts the notifier's calls and fails as many as its fields say.
    #[derive(Default)]
    struct CountingEtcd {
        grant_failures: AtomicI64,
        ended_leases: AtomicI64,
        grants: AtomicUsize,
        renewals: AtomicUsize,
        puts: Mutex<Vec<i64>>,
    }

    impl LeaseClient for CountingEtcd {
        fn lease_grant(&self, ttl: i64) -> Result<i64, String> {
            assert_eq!(ttl, 60);
            if self.grant_failures.fetch_sub(1, Ordering::SeqCst) > 0 {
                return Err("etcd is down".to_owned());
            }
            Ok(self.grants.fetch_add(1, Ordering::SeqCst) as i64 + 1)
        }
        fn lease_keep_alive_ttl(&self, _lease: i64) -> Result<i64, String> {
            self.renewals.fetch_add(1, Ordering::SeqCst);
            Ok(if self.ended_leases.fetch_sub(1, Ordering::SeqCst) > 0 { 0 } else { 1 })
        }
        fn lease_revoke(&self, _lease: i64) -> Result<(), String> {
            unreachable!("Go leaves the lease to end by itself")
        }
    }

    impl NotifyEtcd for CountingEtcd {
        fn put_with_lease(&self, _key: &str, _value: &str, lease: i64) -> Result<(), String> {
            self.puts.lock().unwrap().push(lease);
            Ok(())
        }
    }

    fn wait_until(condition: impl Fn() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(60);
        while !condition() {
            assert!(Instant::now() < deadline);
            tidb_goruntime::proc::sleep(Duration::from_millis(5));
        }
    }

    /// Go `notifyLoop`: `KeepAlive` renews the lease however often events
    /// come, so steady activity does not let the key's lease expire.
    #[test]
    fn steady_events_do_not_stop_the_lease_renewals() {
        let etcd = Arc::new(CountingEtcd::default());
        let notifier = Notifier::start("key".to_owned(), etcd.clone());
        wait_until(|| {
            notifier.notify(WatchTimerEventType::Update, "1");
            etcd.renewals.load(Ordering::SeqCst) >= 3
        });
        notifier.close();
        assert_eq!(etcd.grants.load(Ordering::SeqCst), 1);
        assert!(etcd.puts.lock().unwrap().iter().all(|lease| *lease == 1));
        assert!(!etcd.puts.lock().unwrap().is_empty());
        // A closed notifier takes no more events.
        let left = notifier.state.lock().unwrap().events.len();
        notifier.notify(WatchTimerEventType::Update, "2");
        assert_eq!(notifier.state.lock().unwrap().events.len(), left);
    }

    /// Go `notifyLoop`: after a failed `newLease` the events wait for the
    /// next notification, and a lease that ended is replaced with it.
    #[test]
    fn the_next_notification_makes_a_new_lease() {
        let etcd = Arc::new(CountingEtcd::default());
        etcd.grant_failures.store(1, Ordering::SeqCst);
        etcd.ended_leases.store(1, Ordering::SeqCst);
        let notifier = Notifier::start("key".to_owned(), etcd.clone());
        notifier.notify(WatchTimerEventType::Create, "1");
        wait_until(|| etcd.grant_failures.load(Ordering::SeqCst) == 0);
        assert!(etcd.puts.lock().unwrap().is_empty());
        notifier.notify(WatchTimerEventType::Update, "1");
        wait_until(|| etcd.puts.lock().unwrap().len() == 1);
        wait_until(|| etcd.ended_leases.load(Ordering::SeqCst) == 0);
        assert_eq!(etcd.puts.lock().unwrap()[0], 1);
        // The loop learns of the ended lease a moment after the keepalive.
        wait_until(|| {
            notifier.notify(WatchTimerEventType::Update, "1");
            etcd.puts.lock().unwrap().contains(&2)
        });
        notifier.close();
        assert_eq!(etcd.grants.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn notify_message_matches_go_json_and_round_trips() {
        let events = vec![
            NotifyEvent {
                tp: WATCH_TIMER_EVENT_CREATE,
                timer_id: "timer<1>\"".to_owned(),
                timestamp: 123,
            },
            NotifyEvent {
                tp: WATCH_TIMER_EVENT_DELETE,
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
