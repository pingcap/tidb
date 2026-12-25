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

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tidb_goruntime::sync::{Condvar, Mutex};
use tidb_goruntime::proc::JoinHandle;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tidb_goruntime::chan::{Sender, TrySendError, bounded};
use tidb_pd_client::{EtcdClient, EtcdWatcher};
use tidb_logutil::bg_logger;

use tidb_timer::store::{
    Context, TimerWatchEventNotifier, WatchTimerChan, WatchTimerEvent, WatchTimerEventType,
    WatchTimerResponse,
};
use crate::json::{parse, JsonValue};
use tidb_timer::uuid::new_uuid_hex;

const NOTIFY_TIMEOUT: Duration = Duration::from_secs(20);
const MIN_NOTIFY_INTERVAL: Duration = Duration::from_secs(1);
const ETCD_NOTIFY_KEY_TTL_SECONDS: i64 = 60;
/// `clientv3`'s `KeepAlive` renews a lease every third of its TTL.
const KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(20);
const WATCH_TIMER_EVENT_CREATE: &str = "create";
const WATCH_TIMER_EVENT_UPDATE: &str = "update";
const WATCH_TIMER_EVENT_DELETE: &str = "delete";

struct NotifyEvent {
    tp: String,
    timer_id: String,
    timestamp: i64,
}

/// Go `etcdNotifier`'s `events` and its one-slot `notifyBgChan`.
struct NotifyQueue {
    events: Vec<NotifyEvent>,
    notified: bool,
}

struct NotifyState {
    queue: Mutex<NotifyQueue>,
    changed: Condvar,
}

struct WatchHandle {
    watcher: EtcdWatcher,
    cancel: Arc<AtomicBool>,
    monitor: JoinHandle<()>,
}

/// The etcd-backed implementation of Go's `etcdNotifier`.
pub struct EtcdNotifier {
    etcd: Arc<EtcdClient>,
    key_prefix: String,
    closed: Arc<AtomicBool>,
    notify_state: Arc<NotifyState>,
    worker: Mutex<Option<JoinHandle<()>>>,
    watchers: Mutex<Vec<WatchHandle>>,
}

/// Constructs a notifier using Go's `/tidb/timer/cluster/<id>/notify/` key
/// namespace. The etcd client is lazy, so construction itself does not dial.
pub fn new_etcd_timer_watch_event_notifier(
    cluster_id: u64,
    etcd: Arc<EtcdClient>,
) -> Arc<EtcdNotifier> {
    let key_prefix = format!("/tidb/timer/cluster/{cluster_id}/notify/");
    let key = format!("{}{}", key_prefix, new_uuid_hex());
    let closed = Arc::new(AtomicBool::new(false));
    let notify_state = Arc::new(NotifyState {
        queue: Mutex::new(NotifyQueue { events: Vec::with_capacity(8), notified: false }),
        changed: Condvar::new(),
    });

    let worker_closed = Arc::clone(&closed);
    let worker_state = Arc::clone(&notify_state);
    let worker_etcd = Arc::clone(&etcd);
    let worker_key = key.clone();
    let worker = tidb_goruntime::go::Builder::new()
        .name("timer-etcd-notify".to_owned())
        .spawn(move || {
            notify_loop(
                &worker_etcd,
                &worker_key,
                &worker_closed,
                &worker_state,
                MIN_NOTIFY_INTERVAL,
                KEEP_ALIVE_INTERVAL,
            );
        })
        .expect("timer etcd notifier worker thread can be created");

    Arc::new(EtcdNotifier {
        etcd,
        key_prefix,
        closed,
        notify_state,
        worker: Mutex::new(Some(worker)),
        watchers: Mutex::new(Vec::new()),
    })
}

impl TimerWatchEventNotifier for EtcdNotifier {
    fn watch(&self, ctx: &Context) -> WatchTimerChan {
        let (sender, receiver) = bounded(0);
        if self.closed.load(Ordering::Acquire) || ctx.is_done() {
            return receiver;
        }

        let cancel = Arc::new(AtomicBool::new(false));
        let callback_cancel = Arc::clone(&cancel);
        let callback_closed = Arc::clone(&self.closed);
        let callback_ctx = ctx.clone();
        let callback_sender = sender.clone();
        let watch_result = self.etcd.watch_prefix_responses(
            self.key_prefix.as_bytes().to_vec(),
            0,
            {
                let cancel = Arc::clone(&cancel);
                let closed = Arc::clone(&self.closed);
                let ctx = ctx.clone();
                move || {
                    cancel.load(Ordering::Acquire)
                        || closed.load(Ordering::Acquire)
                        || ctx.is_done()
                }
            },
            move |watch_response| {
                for event in &watch_response.events {
                    if event.deleted {
                        continue;
                    }
                    let Some(response) = decode_notify_message(&event.value) else {
                        continue;
                    };
                    if !deliver_response(
                        &callback_sender,
                        response,
                        &callback_cancel,
                        &callback_closed,
                        &callback_ctx,
                    ) {
                        return;
                    }
                }
            },
        );

        let Ok(watcher) = watch_result else {
            return receiver;
        };

        let monitor_cancel = Arc::clone(&cancel);
        let monitor_closed = Arc::clone(&self.closed);
        let monitor_ctx = ctx.clone();
        let monitor = tidb_goruntime::go::Builder::new()
            .name("timer-etcd-watch-monitor".to_owned())
            .spawn(move || {
                while !monitor_closed.load(Ordering::Acquire) && !monitor_ctx.is_done() {
                    if monitor_ctx.wait_done(Duration::from_millis(100)) {
                        break;
                    }
                }
                monitor_cancel.store(true, Ordering::Release);
            })
            .expect("timer etcd watch monitor thread can be created");

        let mut watchers = self.watchers.lock().unwrap();
        if self.closed.load(Ordering::Acquire) {
            cancel.store(true, Ordering::Release);
            drop(watchers);
            let mut watcher = watcher;
            watcher.shutdown();
            let _ = monitor.join();
        } else {
            watchers.push(WatchHandle {
                watcher,
                cancel,
                monitor,
            });
        }
        receiver
    }

    fn notify(&self, tp: WatchTimerEventType, timer_id: &str) {
        let Some(tp) = event_type_to_wire(tp) else {
            return;
        };
        if self.closed.load(Ordering::Acquire) {
            return;
        }
        let mut queue = self.notify_state.queue.lock().unwrap();
        if self.closed.load(Ordering::Acquire) {
            return;
        }
        queue.events.push(NotifyEvent {
            tp: tp.to_owned(),
            timer_id: timer_id.to_owned(),
            timestamp: unix_timestamp(),
        });
        queue.notified = true;
        self.notify_state.changed.notify_one();
    }

    fn close(&self) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        // Under the lock, so that the worker cannot miss it.
        drop(self.notify_state.queue.lock().unwrap());
        self.notify_state.changed.notify_all();

        if let Some(worker) = self.worker.lock().unwrap().take() {
            let _ = worker.join();
        }

        let watchers = std::mem::take(&mut *self.watchers.lock().unwrap());
        for mut handle in watchers {
            handle.cancel.store(true, Ordering::Release);
            handle.watcher.shutdown();
            let _ = handle.monitor.join();
        }
    }
}

impl Drop for EtcdNotifier {
    fn drop(&mut self) {
        self.close();
    }
}

/// The etcd calls [`notify_loop`] makes.
trait NotifyEtcd {
    /// `clientv3.Client.Grant`, answering the lease.
    fn grant(&self) -> Result<i64, String>;
    /// One round of `clientv3.Client.KeepAlive`: whether the lease lives.
    fn keep_alive_once(&self, lease_id: i64) -> bool;
    /// `clientv3.Client.Put` with the lease.
    fn put(&self, key: &str, value: &str, lease_id: i64) -> Result<(), String>;
}

impl NotifyEtcd for Arc<EtcdClient> {
    fn grant(&self) -> Result<i64, String> {
        self.lease_grant(ETCD_NOTIFY_KEY_TTL_SECONDS)
            .map(|(id, _)| id)
            .map_err(|error| error.to_string())
    }

    fn keep_alive_once(&self, lease_id: i64) -> bool {
        self.lease_keep_alive_once(lease_id).is_ok_and(|ttl| ttl > 0)
    }

    fn put(&self, key: &str, value: &str, lease_id: i64) -> Result<(), String> {
        self.put_with_lease_with_timeout(key.as_bytes(), value.as_bytes(), lease_id, NOTIFY_TIMEOUT)
            .map_err(|error| error.to_string())
    }
}

/// Go `notifyLoop`. `clientv3`'s `KeepAlive` renews the lease beside Go's
/// loop; here the loop renews it itself, every `keep_alive_interval` whether
/// or not events arrive. A lease that is gone is granted again with the next
/// notification.
fn notify_loop(
    etcd: &impl NotifyEtcd,
    key: &str,
    closed: &AtomicBool,
    state: &NotifyState,
    min_notify_interval: Duration,
    keep_alive_interval: Duration,
) {
    // The lease and when it is renewed next.
    let mut lease: Option<(i64, Instant)> = None;
    let mut last_notify: Option<Instant> = None;
    loop {
        let wait_timeout = lease.map_or(Duration::from_secs(3600), |(_, renew_at)| {
            renew_at.saturating_duration_since(Instant::now())
        });
        let (mut queue, _) = state
            .changed
            .wait_timeout_while(state.queue.lock().unwrap(), wait_timeout, |queue| {
                !queue.notified && !closed.load(Ordering::Acquire)
            })
            .unwrap();
        if closed.load(Ordering::Acquire) {
            return;
        }
        let notified = std::mem::take(&mut queue.notified);
        drop(queue);
        if let Some((lease_id, renew_at)) = lease {
            if Instant::now() >= renew_at {
                lease = etcd
                    .keep_alive_once(lease_id)
                    .then(|| (lease_id, Instant::now() + keep_alive_interval));
            }
        }
        if !notified {
            continue;
        }

        let elapsed = last_notify.map_or(min_notify_interval, |last| last.elapsed());
        if elapsed < min_notify_interval {
            let _ = state
                .changed
                .wait_timeout_while(state.queue.lock().unwrap(), min_notify_interval - elapsed, |_| {
                    !closed.load(Ordering::Acquire)
                })
                .unwrap();
            if closed.load(Ordering::Acquire) {
                return;
            }
        }
        last_notify = Some(Instant::now());
        let lease_id = match lease {
            Some((lease_id, _)) => lease_id,
            None => match etcd.grant() {
                Ok(lease_id) => {
                    lease = Some((lease_id, Instant::now() + keep_alive_interval));
                    lease_id
                }
                Err(error) => {
                    // The events stay queued for the next notification.
                    bg_logger().warn(
                        "create timer notifier lease failed",
                        &[tidb_log::Field::new("error", tidb_log::Value::Str(error))],
                    );
                    continue;
                }
            },
        };
        let pending = std::mem::take(&mut state.queue.lock().unwrap().events);
        if pending.is_empty() {
            continue;
        }
        if let Err(error) = etcd.put(key, &encode_notify_message(&pending), lease_id) {
            bg_logger().warn(
                "put timer notifier event failed",
                &[tidb_log::Field::new("error", tidb_log::Value::Str(error))],
            );
        }
    }
}

fn deliver_response(
    sender: &Sender<WatchTimerResponse>,
    mut response: WatchTimerResponse,
    cancel: &Arc<AtomicBool>,
    closed: &Arc<AtomicBool>,
    ctx: &Context,
) -> bool {
    loop {
        match sender.try_send(response) {
            Ok(()) => return true,
            Err(TrySendError::Disconnected(_)) => {
                cancel.store(true, Ordering::Release);
                return false;
            }
            Err(TrySendError::Full(returned)) => {
                response = returned;
                if cancel.load(Ordering::Acquire) || closed.load(Ordering::Acquire) || ctx.is_done()
                {
                    return false;
                }
                tidb_goruntime::proc::sleep(Duration::from_millis(1));
            }
        }
    }
}

fn event_type_to_wire(tp: WatchTimerEventType) -> Option<&'static str> {
    match tp {
        WatchTimerEventType::Create => Some(WATCH_TIMER_EVENT_CREATE),
        WatchTimerEventType::Update => Some(WATCH_TIMER_EVENT_UPDATE),
        WatchTimerEventType::Delete => Some(WATCH_TIMER_EVENT_DELETE),
    }
}

fn wire_to_event_type(tp: &str) -> Option<WatchTimerEventType> {
    match tp {
        WATCH_TIMER_EVENT_CREATE => Some(WatchTimerEventType::Create),
        WATCH_TIMER_EVENT_UPDATE => Some(WatchTimerEventType::Update),
        WATCH_TIMER_EVENT_DELETE => Some(WatchTimerEventType::Delete),
        _ => None,
    }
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

fn decode_notify_message(payload: &[u8]) -> Option<WatchTimerResponse> {
    let text = std::str::from_utf8(payload).ok()?;
    let document = parse(text).ok()?;
    let JsonValue::Object(members) = document else {
        return None;
    };
    let events_value = members
        .iter()
        .find(|(key, _)| key == "events")
        .map(|(_, value)| value);
    let Some(events_value) = events_value else {
        return Some(WatchTimerResponse { events: Vec::new() });
    };
    if matches!(events_value, JsonValue::Null) {
        return Some(WatchTimerResponse { events: Vec::new() });
    }
    let JsonValue::Array(events) = events_value else {
        return None;
    };
    let mut response = WatchTimerResponse {
        events: Vec::with_capacity(events.len()),
    };
    for event in events {
        let JsonValue::Object(members) = event else {
            continue;
        };
        let tp = members
            .iter()
            .find(|(key, _)| key == "tp")
            .and_then(|(_, value)| value.as_str())
            .and_then(wire_to_event_type);
        let timer_id = members
            .iter()
            .find(|(key, _)| key == "timer_id")
            .and_then(|(_, value)| value.as_str());
        let (Some(tp), Some(timer_id)) = (tp, timer_id) else {
            continue;
        };
        if timer_id.is_empty() {
            continue;
        }
        response.events.push(WatchTimerEvent {
            tp,
            timer_id: timer_id.to_owned(),
        });
    }
    Some(response)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    /// Counts the notifier's calls; `grants_fail` is an etcd that is down.
    #[derive(Default)]
    struct CountingEtcd {
        grants_fail: bool,
        grants: AtomicUsize,
        renewals: AtomicUsize,
        puts: AtomicUsize,
    }

    impl NotifyEtcd for CountingEtcd {
        fn grant(&self) -> Result<i64, String> {
            self.grants.fetch_add(1, Ordering::SeqCst);
            if self.grants_fail { Err("etcd is down".to_owned()) } else { Ok(1) }
        }
        fn keep_alive_once(&self, _lease_id: i64) -> bool {
            self.renewals.fetch_add(1, Ordering::SeqCst);
            true
        }
        fn put(&self, _key: &str, _value: &str, _lease_id: i64) -> Result<(), String> {
            self.puts.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    /// Runs the loop while `during` notifies it.
    fn run_notify_loop(etcd: &CountingEtcd, keep_alive: Duration, during: impl FnOnce(&dyn Fn())) {
        let closed = AtomicBool::new(false);
        let state = NotifyState {
            queue: Mutex::new(NotifyQueue { events: Vec::new(), notified: false }),
            changed: Condvar::new(),
        };
        tidb_goruntime::thread::scope(|scope| {
            scope.spawn(|| notify_loop(etcd, "key", &closed, &state, Duration::from_millis(1), keep_alive));
            during(&|| {
                let mut queue = state.queue.lock().unwrap();
                queue.events.push(NotifyEvent {
                    tp: WATCH_TIMER_EVENT_UPDATE.to_owned(),
                    timer_id: "1".to_owned(),
                    timestamp: 1,
                });
                queue.notified = true;
                state.changed.notify_one();
            });
            // Under the lock, so that the loop cannot miss it.
            let _queue = state.queue.lock().unwrap();
            closed.store(true, Ordering::Release);
            state.changed.notify_all();
        });
    }

    /// Go `notifyLoop`: `KeepAlive` renews the lease however often events
    /// come, so steady activity does not let the key's lease expire.
    #[test]
    fn steady_events_do_not_stop_the_lease_renewals() {
        let etcd = CountingEtcd::default();
        run_notify_loop(&etcd, Duration::from_millis(200), |notify| {
            let start = Instant::now();
            while etcd.renewals.load(Ordering::SeqCst) < 3 && start.elapsed() < Duration::from_secs(60) {
                notify();
                tidb_goruntime::proc::sleep(Duration::from_millis(5));
            }
        });
        assert!(etcd.renewals.load(Ordering::SeqCst) >= 3, "the lease is not renewed");
        assert_eq!(etcd.grants.load(Ordering::SeqCst), 1);
        assert!(etcd.puts.load(Ordering::SeqCst) > 0);
    }

    /// Go `notifyLoop`: a failed `newLease` waits for the next notification.
    #[test]
    fn a_failed_grant_waits_for_the_next_notification() {
        let etcd = CountingEtcd { grants_fail: true, ..CountingEtcd::default() };
        run_notify_loop(&etcd, KEEP_ALIVE_INTERVAL, |notify| {
            notify();
            tidb_goruntime::proc::sleep(Duration::from_millis(300));
        });
        assert_eq!(etcd.grants.load(Ordering::SeqCst), 1);
        assert_eq!(etcd.puts.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn notify_message_matches_go_json_and_round_trips() {
        let events = vec![
            NotifyEvent {
                tp: WATCH_TIMER_EVENT_CREATE.to_owned(),
                timer_id: "timer<1>\"".to_owned(),
                timestamp: 123,
            },
            NotifyEvent {
                tp: WATCH_TIMER_EVENT_DELETE.to_owned(),
                timer_id: "timer-2".to_owned(),
                timestamp: 456,
            },
        ];
        let encoded = encode_notify_message(&events);
        assert_eq!(
            encoded,
            r#"{"events":[{"tp":"create","timer_id":"timer\u003c1\u003e\"","timestamp":123},{"tp":"delete","timer_id":"timer-2","timestamp":456}]}"#
        );

        let response = decode_notify_message(encoded.as_bytes()).expect("valid Go message");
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
        let response = decode_notify_message(payload).expect("valid JSON document");
        assert_eq!(
            response.events,
            vec![WatchTimerEvent {
                tp: WatchTimerEventType::Update,
                timer_id: "2".to_owned(),
            }]
        );
    }
}
