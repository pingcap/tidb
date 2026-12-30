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

//! Go `pkg/ttl/client/notification.go`.

use tidb_gocontext::GoContext as _;
use std::sync::Arc;
#[cfg(test)]
use std::time::Duration;

use tidb_pd_client::{
    EtcdClient, WatchChan, WatchOptions, WatchResponse,
};

use crate::command::{EtcdCommandClient, MockClient};
use crate::context::Context;

/// Go `ttlNotificationPrefix`.
pub const TTL_NOTIFICATION_PREFIX: &str = "/tidb/ttl/notification/";

/// Go `NotificationClient`: notifies other TTL workers.
pub trait NotificationClient: Send + Sync {
    /// Go `Notify`.
    fn notify(&self, ctx: &Context, typ: &str, data: &str) -> Result<(), String>;
    /// Go `WatchNotification`: opens a channel, in which we could receive
    /// all notifications.
    fn watch_notification(&self, ctx: &Context, typ: &str) -> WatchChan;
}

/// Go `NewNotificationClient`.
pub fn new_notification_client(etcd_cli: Arc<EtcdClient>) -> Arc<dyn NotificationClient> {
    Arc::new(EtcdCommandClient { etcd_cli })
}

impl NotificationClient for EtcdCommandClient {
    /// Go `util.PutKVToEtcd(ctx, c.etcdCli, 1, ttlNotificationPrefix+typ, data)`.
    fn notify(&self, ctx: &Context, typ: &str, data: &str) -> Result<(), String> {
        let key = format!("{TTL_NOTIFICATION_PREFIX}{typ}");
        tidb_ddl_util::put_kv_to_etcd(ctx, self.etcd_cli.as_ref(), 1, &key, data.as_bytes(), None)
    }

    fn watch_notification(&self, ctx: &Context, typ: &str) -> WatchChan {
        self.etcd_cli.watch(ctx, &format!("{TTL_NOTIFICATION_PREFIX}{typ}"), WatchOptions::default())
    }
}

/// Go `NewMockNotificationClient`.
pub fn new_mock_notification_client() -> Arc<dyn NotificationClient> {
    Arc::new(MockClient::default())
}

impl NotificationClient for MockClient {
    fn notify(&self, ctx: &Context, typ: &str, _data: &str) -> Result<(), String> {
        let state = self.lock();
        let Some(watchers) = state.notification_watchers.get(typ) else {
            return Ok(());
        };
        let mut unsent = Vec::new();
        for (index, ch) in watchers.iter().enumerate() {
            if let Some(error) = ctx.err() {
                return Err(error.to_string());
            }
            if let Err(tidb_goruntime::chan::TrySendError::Full(_)) = ch.try_send(WatchResponse::default()) {
                unsent = watchers[index..].to_vec();
                break;
            }
        }
        if !unsent.is_empty() {
            let ctx = ctx.clone();
            tidb_goruntime::go::Builder::new()
                .name("ttl-mock-notify".to_owned())
                .spawn(move || {
                    for ch in unsent {
                        tidb_goruntime::select! {
                            recv(ctx.done()) -> _ => return,
                            send(ch, WatchResponse::default()) -> _ => {}
                        }
                    }
                })
                .expect("ttl mock notify thread spawns");
        }
        Ok(())
    }

    fn watch_notification(&self, _ctx: &Context, typ: &str) -> WatchChan {
        let mut state = self.lock();
        let (ch_tx, ch_rx) = tidb_goruntime::chan::bounded(8);
        state
            .notification_watchers
            .entry(typ.to_owned())
            .or_default()
            .push(ch_tx);
        ch_rx.into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mock_notifications_reach_every_watcher_of_the_type() {
        let cli = new_mock_notification_client();
        let ctx = Context::background();
        let scan = cli.watch_notification(&ctx, "scan");
        let scan2 = cli.watch_notification(&ctx, "scan");
        let other = cli.watch_notification(&ctx, "other");
        cli.notify(&ctx, "scan", "job1").unwrap();
        assert!(scan.recv_timeout(Duration::from_secs(5)).is_ok());
        assert!(scan2.recv_timeout(Duration::from_secs(5)).is_ok());
        assert!(other.try_recv().is_err());
        // With nobody watching, a notification is dropped.
        cli.notify(&ctx, "none", "job1").unwrap();
    }
}
