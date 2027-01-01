// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go `br/pkg/utils/register.go`: a task registered in PD's etcd under a
//! lease, so BR and changefeeds can see a running import or restore.
//! `RegisterTaskOnce` leaves the refresh to the caller; `RegisterTask`
//! keeps the lease alive on a thread.

use std::sync::Arc;
use std::time::Duration;

use tidb_pd_client::{EtcdClient, EtcdError};

/// Go `RegisterImportTaskPrefix`.
pub const REGISTER_IMPORT_TASK_PREFIX: &str = "/tidb/brie/import";

/// Go `clientv3.NoLease`.
const NO_LEASE: i64 = 0;
/// Go `defaultTaskRegisterTTL`.
pub const DEFAULT_TASK_REGISTER_TTL: Duration = Duration::from_secs(3 * 60);
/// Go `minTimeLeftThreshold` of `keepaliveLoop`.
const MIN_TIME_LEFT_THRESHOLD: Duration = Duration::from_secs(20);

/// Go `RegisterTaskType`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RegisterTaskType {
    /// Go `RegisterRestore`.
    Restore,
    /// Go `RegisterLightning`.
    Lightning,
    /// Go `RegisterImportInto`.
    ImportInto,
}

impl std::fmt::Display for RegisterTaskType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Restore => "restore",
            Self::Lightning => "lightning",
            Self::ImportInto => "import-into",
        })
    }
}

/// Go `taskRegister`.
pub struct TaskRegister {
    client: Arc<EtcdClient>,
    second_ttl: i64,
    key: String,
    cur_lease_id: i64,
    keepalive: Option<(tidb_goruntime::chan::Sender<()>, tidb_goruntime::proc::JoinHandle<i64>)>,
}

impl TaskRegister {
    /// Go `NewTaskRegisterWithTTL`: the key is
    /// `{RegisterImportTaskPrefix}/{type}/{task_name}`.
    #[must_use]
    pub fn new_with_ttl(client: Arc<EtcdClient>, ttl: Duration, tp: RegisterTaskType, task_name: &str) -> Self {
        Self {
            client,
            second_ttl: i64::try_from(ttl.as_secs()).unwrap_or(i64::MAX),
            key: format!("{REGISTER_IMPORT_TASK_PREFIX}/{tp}/{task_name}"),
            cur_lease_id: NO_LEASE,
            keepalive: None,
        }
    }

    /// Go `NewTaskRegister`: the default 3-minute TTL.
    #[must_use]
    pub fn new(client: Arc<EtcdClient>, tp: RegisterTaskType, task_name: &str) -> Self {
        Self::new_with_ttl(client, DEFAULT_TASK_REGISTER_TTL, tp, task_name)
    }

    /// Go `RegisterTask`: the key under a new lease, kept alive every third
    /// of the TTL until [`Self::close`]. A lease that cannot be kept is
    /// granted again (and the key put again) before it would expire.
    ///
    /// # Errors
    /// The first grant or put failed.
    pub fn register_task(&mut self) -> Result<(), String> {
        let lease = self.register()?;
        let (stop_tx, stop_rx) = tidb_goruntime::chan::bounded::<()>(0);
        let (client, key, second_ttl) =
            (Arc::clone(&self.client), self.key.clone(), self.second_ttl);
        let ttl = Duration::from_secs(u64::try_from(second_ttl).unwrap_or(0));
        let interval = (ttl / 3).max(Duration::from_secs(1));
        let handle = tidb_goruntime::proc::spawn_thread(std::thread::Builder::new()
            .name("br-task-register".into()), move || {
                keepalive_loop(
                    client.as_ref(),
                    &key,
                    second_ttl,
                    lease,
                    ttl,
                    interval,
                    &stop_rx,
                )
            })
            .map_err(|e| e.to_string())?;
        self.keepalive = Some((stop_tx, handle));
        Ok(())
    }

    /// The registered key.
    #[must_use]
    pub fn key(&self) -> &str {
        &self.key
    }

    /// Go `RegisterTaskOnce`: puts the key under a new lease when it is
    /// absent; otherwise adopts the key's lease (a distributed task's owner
    /// may have changed) and refreshes it once.
    ///
    /// # Errors
    /// An etcd call failed.
    pub fn register_task_once(&mut self) -> Result<(), String> {
        match self.client.get_key_value(self.key.as_bytes())? {
            None => self.register().map(drop),
            Some(entry) => {
                self.cur_lease_id = entry.lease;
                match self.client.lease_keep_alive_once(entry.lease) {
                    Err(EtcdError::LeaseExpired) => Err("etcdserver: requested lease not found".to_owned()),
                    refreshed => Ok(refreshed.map(drop)?),
                }
            }
        }
    }

    /// The key under a new lease.
    fn register(&mut self) -> Result<i64, String> {
        let (lease, _) = self.client.lease_grant(self.second_ttl).map_err(|e| format!("failed grant a lease: {e}"))?;
        self.cur_lease_id = lease;
        self.client.put_with_lease(self.key.as_bytes(), b"", lease)?;
        Ok(lease)
    }

    /// Go `Close`: revokes the lease; a lease etcd no longer has is fine.
    ///
    /// # Errors
    /// The revoke failed.
    pub fn close(&mut self) -> Result<(), String> {
        if let Some((stop, handle)) = self.keepalive.take() {
            drop(stop);
            if let Ok(lease) = handle.join() {
                self.cur_lease_id = lease;
            }
        }
        if self.cur_lease_id == NO_LEASE {
            return Ok(());
        }
        match self.client.lease_revoke(self.cur_lease_id) {
            Err(e) if e.to_string().contains("requested lease not found") => Ok(()),
            other => Ok(other?),
        }
    }
}

/// Go `RegisterRetryInternal`.
pub const REGISTER_RETRY_INTERNAL: Duration = Duration::from_secs(10);

/// Whether `stop` has fired (Go `ctx.Done()` in a `select` with `default`).
fn stopped(stop: &tidb_goruntime::chan::Receiver<()>) -> bool {
    !matches!(stop.try_recv(), Err(tidb_goruntime::chan::TryRecvError::Empty))
}

/// Go `keepaliveLoop`: consumes the lease's keepalive responses (one every
/// `interval`, as etcd's KeepAlive stream sends them); once the lease is
/// gone, grants a new one when the old is near its end, puts the key again,
/// and recreates the keepalive, retrying every `RegisterRetryInternal`.
/// Returns the lease in use when stopped.
fn keepalive_loop(
    client: &EtcdClient,
    key: &str,
    second_ttl: i64,
    mut lease: i64,
    ttl: Duration,
    interval: Duration,
    stop: &tidb_goruntime::chan::Receiver<()>,
) -> i64 {
    let mut time_left_threshold = (ttl / 4).max(MIN_TIME_LEFT_THRESHOLD);
    let mut last_update = std::time::Instant::now();
    tidb_failpoint::inject("github.com/pingcap/tidb/br/pkg/utils/brie-task-register-always-grant", |_| {
        time_left_threshold = ttl;
    });
    loop {
        // CONSUMERESP
        loop {
            tidb_failpoint::inject("github.com/pingcap/tidb/br/pkg/utils/brie-task-register-keepalive-stop", |_| {
                if let Err(e) = client.lease_revoke(lease) {
                    tidb_log::warn(
                        "brie-task-register-keepalive-stop",
                        &[tidb_log::Field::new("error", tidb_log::Value::Str(e.to_string()))],
                    );
                }
            });
            match stop.recv_timeout(interval) {
                Err(tidb_goruntime::chan::RecvTimeoutError::Timeout) => {}
                _ => return lease,
            }
            match client.lease_keep_alive_once(lease) {
                Err(EtcdError::LeaseExpired) => break,
                Ok(_) => last_update = std::time::Instant::now(),
                // The client retries until the lease must have ended.
                Err(_) if last_update.elapsed() < ttl => {}
                Err(_) => break,
            }
        }
        tidb_log::warn("the keepalive channel is closed, try to recreate it", &[]);
        let mut need_reput_kv = false;
        // RECREATE
        loop {
            let time_gap = last_update.elapsed();
            if ttl.saturating_sub(time_gap) <= time_left_threshold {
                let mut grant_err = None;
                tidb_failpoint::inject("github.com/pingcap/tidb/br/pkg/utils/brie-task-register-failed-to-grant", |_| {
                    grant_err = Some("failpoint-error".to_owned());
                });
                let granted = match grant_err {
                    Some(e) => Err(e),
                    None => client.lease_grant(second_ttl).map_err(String::from),
                };
                match granted {
                    Ok((l, _)) => {
                        lease = l;
                        last_update = std::time::Instant::now();
                        need_reput_kv = true;
                    }
                    Err(e) => {
                        if stopped(stop) {
                            return lease;
                        }
                        tidb_log::warn("failed to grant lease", &[tidb_log::Field::new("error", tidb_log::Value::Str(e))]);
                        sleep_retry_interval();
                        continue;
                    }
                }
            }
            if need_reput_kv {
                let mut reput_err = None;
                tidb_failpoint::inject("github.com/pingcap/tidb/br/pkg/utils/brie-task-register-failed-to-reput", |_| {
                    reput_err = Some("failpoint-error".to_owned());
                });
                let reput = match reput_err {
                    Some(e) => Err(e),
                    // If the lease has expired, need to put the key again.
                    None => client.put_with_lease(key.as_bytes(), b"", lease).map_err(String::from),
                };
                if let Err(e) = reput {
                    if stopped(stop) {
                        return lease;
                    }
                    tidb_log::warn("failed to put new kv", &[tidb_log::Field::new("error", tidb_log::Value::Str(e))]);
                    sleep_retry_interval();
                    continue;
                }
            }
            // recreate keepalive: the next CONSUMERESP round keeps `lease`.
            break;
        }
    }
}

/// Go `taskRegister.sleepRetryInterval`.
fn sleep_retry_interval() {
    let mut interval = REGISTER_RETRY_INTERNAL;
    tidb_failpoint::inject("github.com/pingcap/tidb/br/pkg/utils/brie-task-register-retry-interval", |val| {
        if let Some(v) = val.as_int().filter(|v| *v > 0) {
            interval = Duration::from_millis(v as u64);
        }
    });
    tidb_goruntime::proc::sleep(interval);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tidb_etcd_integration::{Call, ClusterV3, Status};
    use tidb_goruntime::sync::Mutex;

    /// An etcd member, and the lease and key calls it answered, their leases
    /// numbered in order of use.
    struct Etcd {
        client: Arc<EtcdClient>,
        calls: Arc<Mutex<Vec<String>>>,
        cluster: Arc<ClusterV3>,
    }

    impl Etcd {
        /// `keepalive` runs before the member answers one, with how many came
        /// before it.
        fn new(keepalive: impl Fn(&EtcdClient, i64, usize) -> Result<(), Status> + Send + Sync + 'static) -> Self {
            let cluster = Arc::new(ClusterV3::new());
            let (calls, leases) = (Arc::new(Mutex::new(Vec::new())), Mutex::new(Vec::new()));
            let (log, own, keepalives) = (Arc::clone(&calls), cluster.client(), AtomicUsize::new(0));
            cluster.intercept(move |call, _| {
                let nth = |lease: i64| {
                    let mut leases = leases.lock().unwrap();
                    let known = leases.iter().position(|known| *known == lease);
                    known.unwrap_or_else(|| {
                        leases.push(lease);
                        leases.len() - 1
                    }) + 1
                };
                let line = match call {
                    Call::LeaseGrant(request) => format!("grant {}", request.ttl),
                    Call::Put(request) => format!("put {} {}", String::from_utf8_lossy(&request.key), nth(request.lease)),
                    Call::LeaseKeepAlive(request) => format!("keepalive {}", nth(request.id)),
                    Call::LeaseRevoke(request) => format!("revoke {}", nth(request.id)),
                    _ => return Ok(()),
                };
                log.lock().unwrap().push(line);
                match call {
                    Call::LeaseKeepAlive(request) => {
                        keepalive(&own, request.id, keepalives.fetch_add(1, Ordering::SeqCst))
                    }
                    _ => Ok(()),
                }
            });
            Self { client: cluster.client(), calls, cluster }
        }
    }

    fn eventually(condition: impl FnMut() -> bool) {
        tidb_goruntime::testify::eventually(condition, Duration::from_secs(60), Duration::from_millis(50));
    }

    /// Go `TestTaskRegisterOnce`'s flow: the first call puts the key under a
    /// new lease, a later one (or another owner's register) refreshes the
    /// key's lease, and close revokes it, which another may have done before.
    #[test]
    fn test_task_register_once() {
        let etcd = Etcd::new(|_, _, _| Ok(()));
        let register = |tp, name| TaskRegister::new_with_ttl(etcd.client.clone(), Duration::from_secs(600), tp, name);
        let mut r = register(RegisterTaskType::ImportInto, "7");
        assert_eq!(r.key(), "/tidb/brie/import/import-into/7");
        r.register_task_once().unwrap();
        r.register_task_once().unwrap();
        let mut other = register(RegisterTaskType::ImportInto, "7");
        other.register_task_once().unwrap();
        r.close().unwrap();
        assert_eq!(etcd.client.get(r.key().as_bytes()).unwrap(), None);
        other.close().unwrap();
        assert_eq!(
            *etcd.calls.lock().unwrap(),
            [
                "grant 600",
                "put /tidb/brie/import/import-into/7 1",
                "keepalive 1",
                "keepalive 1",
                "revoke 1",
                "revoke 1"
            ]
        );
        register(RegisterTaskType::Restore, "x").close().unwrap();
    }

    /// Go `RegisterTask`: grant and put, refresh on a thread, then close
    /// stops the thread and revokes the lease. A failed refresh is tried
    /// again; a lease that ended is replaced and the key put again.
    #[test]
    fn register_task_keeps_the_lease_alive() {
        let etcd = Etcd::new(|client, lease, before| match before {
            0 => Err(Status::unavailable("transport is closing")),
            1 => {
                // It may have ended by itself.
                let _ = client.lease_revoke(lease);
                Ok(())
            }
            _ => Ok(()),
        });
        // With a 3s TTL the 20s threshold always applies: an ended lease is
        // replaced at once.
        let ttl = Duration::from_secs(3);
        let mut r = TaskRegister::new_with_ttl(etcd.client.clone(), ttl, RegisterTaskType::Restore, "restore-u");
        r.register_task().unwrap();
        eventually(|| etcd.calls.lock().unwrap().len() >= 7);
        r.close().unwrap();
        let calls = etcd.calls.lock().unwrap().clone();
        assert_eq!(
            calls[..7],
            [
                "grant 3",
                "put /tidb/brie/import/restore/restore-u 1",
                "keepalive 1",
                "keepalive 1",
                "revoke 1",
                "grant 3",
                "put /tidb/brie/import/restore/restore-u 2"
            ]
        );
        assert!(calls.last().unwrap().starts_with("revoke "), "{calls:?}");
        assert_eq!(etcd.client.get(r.key().as_bytes()).unwrap(), None);
        etcd.cluster.terminate();
    }

    /// Go `TestTaskRegisterFailedGrant` and `TestTaskRegisterFailedReput`:
    /// with the keepalive stopped (`brie-task-register-keepalive-stop`) the
    /// key disappears with its lease; while granting (or putting) fails the
    /// loop retries every `brie-task-register-retry-interval`; once both
    /// failpoints are off the key is registered again.
    fn register_recovers_after(failpoint: &str) {
        let etcd = ClusterV3::new();
        let client = etcd.client();
        let mut register = TaskRegister::new_with_ttl(client.clone(), Duration::from_secs(3), RegisterTaskType::Restore, "test");
        let registered = || client.get(b"/tidb/brie/import/restore/test").unwrap().is_some();
        let failed = tidb_failpoint::enable_for_test(failpoint, "return(true)");
        let _always = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/br/pkg/utils/brie-task-register-always-grant", "return(true)");
        let stop = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/br/pkg/utils/brie-task-register-keepalive-stop", "return(true)");
        let _retry = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/br/pkg/utils/brie-task-register-retry-interval", "return(200)");
        register.register_task().unwrap();

        eventually(|| !registered());
        // Past one keepalive interval (1s), so the failing grant or put is
        // retrying every 200ms when the failpoints go: the key must be back
        // well before a 10s `RegisterRetryInternal` would allow.
        tidb_goruntime::proc::sleep(Duration::from_millis(1500));

        drop(stop);
        drop(failed);
        eventually(registered);
        register.close().unwrap();
    }

    #[test]
    fn test_task_register_failed_grant() {
        register_recovers_after("github.com/pingcap/tidb/br/pkg/utils/brie-task-register-failed-to-grant");
    }

    #[test]
    fn test_task_register_failed_reput() {
        register_recovers_after("github.com/pingcap/tidb/br/pkg/utils/brie-task-register-failed-to-reput");
    }
}
