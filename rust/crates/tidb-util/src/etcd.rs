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

//! Go `pkg/util/etcd.go`: etcd sessions, on the part of
//! `clientv3/concurrency.Session` they need.

use std::sync::Arc;
use std::time::{Duration, Instant};

use tidb_gocontext::GoContext as _;
use tidb_gocontext::{CancelFunc, Context, CtxError};
use tidb_goruntime::chan::Receiver;
use tidb_log::{Field, Value};
use tidb_pd_client::{EtcdClient, EtcdError};

const NEW_SESSION_RETRY_INTERVAL: Duration = Duration::from_millis(200);
/// Go `logIntervalCnt`: one failure is logged every 3 seconds.
const LOG_INTERVAL_CNT: u64 = 3000 / 200;

/// Go `NewSessionDefaultRetryCnt`.
pub const NEW_SESSION_DEFAULT_RETRY_CNT: u64 = 3;
/// Go `NewSessionRetryUnlimited`.
pub const NEW_SESSION_RETRY_UNLIMITED: u64 = i64::MAX as u64;

/// clientv3 `retryConnWait`.
const RETRY_CONN_WAIT: Duration = Duration::from_millis(500);
/// clientv3 `firstKeepAliveTimeout`: `Config.DialTimeout`, 5s for TiDB's
/// client (`pkg/store/etcd.go`), and one second.
const FIRST_KEEP_ALIVE_TIMEOUT: Duration = Duration::from_secs(6);

/// The lease calls a [`Session`] makes of `clientv3.Client`.
pub trait LeaseClient: Send + Sync + 'static {
    /// `Lease.Grant`, answering the lease.
    fn lease_grant(&self, ttl: i64) -> Result<i64, String>;
    /// One request of `Lease.KeepAlive`, answering the TTL in seconds: zero
    /// once the server no longer has the lease.
    fn lease_keep_alive_ttl(&self, lease: i64) -> Result<i64, String>;
    /// `Lease.Revoke`.
    fn lease_revoke(&self, lease: i64) -> Result<(), String>;
    /// `Lease.KeepAliveOnce`.
    fn lease_keep_alive_once(&self, lease: i64) -> Result<(), String> {
        match self.lease_keep_alive_ttl(lease)? {
            0 => Err("etcdserver: requested lease not found".to_owned()),
            _ => Ok(()),
        }
    }
}

impl LeaseClient for EtcdClient {
    fn lease_grant(&self, ttl: i64) -> Result<i64, String> {
        EtcdClient::lease_grant(self, ttl).map(|(lease, _)| lease).map_err(|error| error.to_string())
    }

    fn lease_keep_alive_ttl(&self, lease: i64) -> Result<i64, String> {
        match self.lease_keep_alive_once(lease) {
            Err(EtcdError::LeaseExpired) => Ok(0),
            other => other.map_err(|error| error.to_string()),
        }
    }

    fn lease_revoke(&self, lease: i64) -> Result<(), String> {
        EtcdClient::lease_revoke(self, lease).map_err(|error| error.to_string())
    }
}

/// `concurrency.Session`: a lease kept alive until the context ends, the
/// session is orphaned or closed, or the server no longer has the lease.
pub struct Session {
    client: Arc<dyn LeaseClient>,
    lease: i64,
    /// Ends with the keepalive.
    context: Context,
    cancel: CancelFunc,
}

impl Session {
    /// `concurrency.NewSession(client, WithTTL(ttl), WithContext(ctx))`.
    pub fn new(ctx: &Context, client: Arc<dyn LeaseClient>, ttl: i64) -> Result<Self, String> {
        if let Some(error) = ctx.err() {
            return Err(error.to_string());
        }
        let lease = client.lease_grant(ttl)?;
        let (context, cancel) = Context::with_cancel(ctx);
        let (keeper_client, keeper_context, keeper_cancel) = (Arc::clone(&client), context.clone(), cancel.clone());
        tidb_goruntime::go::Builder::new()
            .name("etcd-session".to_owned())
            .spawn(move || {
                keep_alive(keeper_client.as_ref(), lease, &keeper_context);
                keeper_cancel.cancel();
            })
            .map_err(|error| error.to_string())?;
        Ok(Self { client, lease, context, cancel })
    }

    /// `Session.Lease`.
    #[must_use]
    pub fn lease(&self) -> i64 {
        self.lease
    }

    /// `Session.Done`: a channel that disconnects once the lease is no
    /// longer kept alive.
    #[must_use]
    pub fn done(&self) -> Receiver<()> {
        self.context.done()
    }

    /// Whether [`Self::done`] has disconnected.
    #[must_use]
    pub fn is_done(&self) -> bool {
        self.context.err().is_some()
    }

    /// `Session.Orphan`: ends the keepalive and leaves the lease.
    pub fn orphan(&self) {
        self.cancel.cancel();
    }

    /// `Session.Close`: orphans the session and revokes its lease.
    pub fn close(&self) -> Result<(), String> {
        self.orphan();
        self.client.lease_revoke(self.lease)
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.orphan();
    }
}

/// clientv3 `lessor.KeepAlive` for one lease (`sendKeepAliveLoop`,
/// `recvKeepAlive` and `deadlineLoop`): a request every third of the TTL and
/// another every `retryConnWait` while one is unanswered, until the server
/// answers that the lease is gone or a whole TTL passes without an answer.
fn keep_alive(client: &dyn LeaseClient, lease: i64, ctx: &Context) {
    let mut deadline = Instant::now() + FIRST_KEEP_ALIVE_TIMEOUT;
    while ctx.err().is_none() {
        let wait = match client.lease_keep_alive_ttl(lease) {
            Ok(ttl) => {
                let Some(ttl) = u64::try_from(ttl).ok().filter(|ttl| *ttl > 0) else {
                    return;
                };
                let ttl = Duration::from_secs(ttl);
                deadline = Instant::now() + ttl;
                ttl / 3
            }
            Err(_) if deadline < Instant::now() => return,
            Err(_) => RETRY_CONN_WAIT,
        };
        ctx.sleep(wait);
    }
}

/// Go `NewSession`: creates a new etcd session.
pub fn new_session(
    ctx: &Context,
    log_prefix: &str,
    etcd_cli: &Arc<dyn LeaseClient>,
    retry_cnt: u64,
    ttl: i64,
) -> Result<Session, String> {
    new_session_with_metric_label(ctx, log_prefix, log_prefix, etcd_cli, retry_cnt, ttl)
}

/// Go `NewSessionWithMetricLabel`: creates an etcd session and records its
/// duration with a stable component label when `log_prefix` contains
/// instance-specific information.
pub fn new_session_with_metric_label(
    ctx: &Context,
    log_prefix: &str,
    metric_label: &str,
    etcd_cli: &Arc<dyn LeaseClient>,
    retry_cnt: u64,
    ttl: i64,
) -> Result<Session, String> {
    let mut last_error = String::new();
    for failed_cnt in 0..retry_cnt {
        context_done(ctx, &last_error)?;

        let start_time = Instant::now();
        let etcd_session = Session::new(ctx, Arc::clone(etcd_cli), ttl);
        tidb_metrics::owner::NEW_SESSION_DURATION
            .with_label_values(&[metric_label, tidb_metrics::ret_label(&etcd_session)])
            .observe(start_time.elapsed().as_secs_f64());
        match etcd_session {
            Ok(session) => return Ok(session),
            Err(error) => last_error = error,
        }
        if failed_cnt % LOG_INTERVAL_CNT == 0 {
            tidb_logutil::bg_logger().warn(
                "failed to establish new session to etcd",
                &[
                    Field::new("ownerInfo", Value::Str(log_prefix.to_owned())),
                    tidb_logutil::zap_error(&last_error),
                ],
            );
        }

        tidb_goruntime::proc::sleep(NEW_SESSION_RETRY_INTERVAL);
    }
    Err(last_error)
}

/// Go `FormatLeaseID`: the lease as etcdctl prints it.
#[must_use]
pub fn format_lease_id(lease: i64) -> String {
    format!("{lease:016x}")
}

/// Go `contextDone`. The etcd client may be closed while the context is not,
/// which counts as the end of the context.
fn context_done(ctx: &Context, err: &str) -> Result<(), String> {
    if let Some(error) = ctx.err() {
        return Err(error.to_string());
    }
    if [CtxError::Canceled.to_string(), CtxError::DeadlineExceeded.to_string(), EtcdError::Closed.to_string()]
        .iter()
        .any(|done| done == err)
    {
        return Err(err.to_owned());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
    use tidb_goruntime::sync::Mutex;

    #[derive(Default)]
    struct Leases {
        grant_failures: AtomicI64,
        keep_alive_failures: AtomicI64,
        keep_alives: AtomicI64,
        expired: AtomicBool,
        revoked: Mutex<Vec<i64>>,
    }

    impl LeaseClient for Leases {
        fn lease_grant(&self, _ttl: i64) -> Result<i64, String> {
            if self.grant_failures.fetch_sub(1, Ordering::SeqCst) > 0 {
                return Err("etcd is not ready".to_owned());
            }
            Ok(7)
        }

        fn lease_keep_alive_ttl(&self, _lease: i64) -> Result<i64, String> {
            self.keep_alives.fetch_add(1, Ordering::SeqCst);
            if self.keep_alive_failures.fetch_sub(1, Ordering::SeqCst) > 0 {
                return Err("transport is closing".to_owned());
            }
            Ok(i64::from(!self.expired.load(Ordering::SeqCst)))
        }

        fn lease_revoke(&self, lease: i64) -> Result<(), String> {
            self.revoked.lock().unwrap().push(lease);
            Ok(())
        }
    }

    fn session(leases: &Arc<Leases>, label: &str, retry_cnt: u64) -> Result<Session, String> {
        let client = Arc::clone(leases) as Arc<dyn LeaseClient>;
        new_session_with_metric_label(&Context::background(), "[etcd-test] one", label, &client, retry_cnt, 1)
    }

    /// Two failed grants are retried, and each attempt is observed under the
    /// metric label, not the log prefix.
    #[test]
    fn a_new_session_is_retried_and_measured() {
        let leases = Arc::new(Leases { grant_failures: 2.into(), ..Leases::default() });
        let created = session(&leases, "etcd-test-retry", NEW_SESSION_DEFAULT_RETRY_CNT).unwrap();
        assert_eq!(created.lease(), 7);
        let count = |result| {
            tidb_metrics::owner::NEW_SESSION_DURATION
                .with_label_values(&["etcd-test-retry", result])
                .get_sample_count()
        };
        assert_eq!((count("err"), count("ok")), (2, 1));

        let leases = Arc::new(Leases { grant_failures: 9.into(), ..Leases::default() });
        let error = session(&leases, "etcd-test-fail", NEW_SESSION_DEFAULT_RETRY_CNT).err();
        assert_eq!(error.as_deref(), Some("etcd is not ready"));
        assert_eq!(leases.grant_failures.load(Ordering::SeqCst), 6);
    }

    /// One unanswered keepalive does not end a session; the server's answer
    /// that the lease is gone does.
    #[test]
    fn only_a_lost_lease_ends_a_session() {
        let leases = Arc::new(Leases { keep_alive_failures: 1.into(), ..Leases::default() });
        let created = session(&leases, "etcd-test-keep", 1).unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        while leases.keep_alives.load(Ordering::SeqCst) < 3 {
            assert!(!created.is_done(), "a failed keepalive ended the session");
            assert!(Instant::now() < deadline);
            tidb_goruntime::proc::sleep(Duration::from_millis(5));
        }
        leases.expired.store(true, Ordering::SeqCst);
        assert!(created.done().recv_timeout(Duration::from_secs(10)).is_err());
        assert!(created.is_done());
    }

    #[test]
    fn close_revokes_and_orphan_does_not() {
        let leases = Arc::new(Leases::default());
        session(&leases, "etcd-test-close", 1).unwrap().orphan();
        assert!(leases.revoked.lock().unwrap().is_empty());
        let created = session(&leases, "etcd-test-close", 1).unwrap();
        created.close().unwrap();
        assert!(created.is_done());
        assert_eq!(*leases.revoked.lock().unwrap(), [7]);
    }
}
