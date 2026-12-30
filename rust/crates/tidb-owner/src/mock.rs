// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use tidb_gocontext::GoContext as _;
use tidb_gocontext::CancelFunc;
use tidb_goruntime::chan::Receiver;
use tidb_goruntime::proc::JoinHandle;
use tidb_goruntime::sync::Mutex;
use tidb_log::{Field, Level};
use tidb_logutil::bg_logger;

use crate::{lock, Context, Listener, Manager, OpType};

/// Go `MockGlobalStateEntry`.
pub static MOCK_GLOBAL_STATE_ENTRY: OnceLock<Arc<MockGlobalState>> = OnceLock::new();
static MOCK_OWNER_OP_VALUE: AtomicU8 = AtomicU8::new(OpType::NONE.as_byte());

/// Process-wide mock owner state, keyed by `(store ID, owner key)`.
#[derive(Debug, Default)]
pub struct MockGlobalState {
    current_owner: Mutex<HashMap<(String, String), String>>,
}

impl MockGlobalState {
    /// Returns a selector for one store and owner category.
    pub fn owner_key(self: &Arc<Self>, store_id: &str, owner_key: &str) -> MockGlobalStateSelector {
        MockGlobalStateSelector {
            state: Arc::clone(self),
            store_id: store_id.to_owned(),
            owner_key: owner_key.to_owned(),
        }
    }
}

/// One `(store ID, owner key)` view of mock global state.
#[derive(Clone, Debug)]
pub struct MockGlobalStateSelector {
    state: Arc<MockGlobalState>,
    store_id: String,
    owner_key: String,
}

impl MockGlobalStateSelector {
    fn map_key(&self) -> (String, String) {
        (self.store_id.clone(), self.owner_key.clone())
    }

    /// Returns the current owner.
    pub fn get_owner(&self) -> String {
        lock(&self.state.current_owner)
            .get(&self.map_key())
            .cloned()
            .unwrap_or_default()
    }

    /// Sets the owner iff no owner exists.
    pub fn set_owner(&self, owner: &str) -> bool {
        let mut owners = lock(&self.state.current_owner);
        let current = owners.entry(self.map_key()).or_default();
        if current.is_empty() {
            owner.clone_into(current);
            true
        } else {
            false
        }
    }

    /// Clears the owner iff it equals `owner`.
    pub fn unset_owner(&self, owner: &str) -> bool {
        let mut owners = lock(&self.state.current_owner);
        let current = owners.entry(self.map_key()).or_default();
        if current == owner {
            current.clear();
            true
        } else {
            false
        }
    }

    /// Whether `owner` is current.
    pub fn is_owner(&self, owner: &str) -> bool {
        self.get_owner() == owner
    }
}

struct MockCampaign {
    /// Go `campaignDone`.
    done: CancelFunc,
    /// Go `resignDone`, unbuffered: a resign waits for the loop's next tick.
    resign: tidb_goruntime::chan::Sender<()>,
    worker: JoinHandle<()>,
}

struct MockInner {
    id: String,
    selector: MockGlobalStateSelector,
    ctx: Context,
    cancel: CancelFunc,
    listener: Mutex<Option<Arc<dyn Listener>>>,
    campaign: Mutex<Option<MockCampaign>>,
}

impl MockInner {
    /// The fields each of the manager's log lines carries.
    fn log_fields(&self) -> [Field; 2] {
        [tidb_log::Field::string("ownerKey", &self.selector.owner_key), tidb_log::Field::string("ID", &self.id)]
    }

    /// Logs a debug line; its fields are built only when it is written.
    fn debug(&self, message: &str, fields: impl FnOnce(&Self) -> Vec<Field>) {
        let logger = bg_logger();
        if logger.level() <= Level::Debug {
            logger.debug(message, &fields(self));
        }
    }

    fn is_owner(&self) -> bool {
        self.debug("owner manager checks owner", |m| m.log_fields().to_vec());
        self.selector.is_owner(&self.id)
    }

    /// Go `toBeOwner`.
    fn to_be_owner(&self) {
        if self.selector.set_owner(&self.id) {
            bg_logger().info("owner manager gets owner", &self.log_fields());
            let listener = lock(&self.listener).clone();
            if let Some(listener) = listener {
                listener.on_become_owner();
            }
        }
    }

    /// Go `RetireOwner`.
    fn retire_owner(&self) {
        if self.selector.unset_owner(&self.id) {
            bg_logger().info("owner manager retire owner", &self.log_fields());
            let listener = lock(&self.listener).clone();
            if let Some(listener) = listener {
                listener.on_retire_owner();
            }
        }
    }

    /// The loop of Go `CampaignOwner`, which `campaign_ctx` ends for both
    /// `campaignDone` and the manager's own context.
    fn campaign_loop(&self, campaign_ctx: &Context, resign_done: &Receiver<()>) {
        self.debug("owner manager campaign owner", |m| m.log_fields().to_vec());
        while campaign_ctx.err().is_none() {
            if resign_done.try_recv().is_ok() {
                self.retire_owner();
                campaign_ctx.sleep(Duration::from_secs(1)); // Give a chance to the other owner managers to get owner.
                continue;
            }
            self.to_be_owner();
            campaign_ctx.sleep(Duration::from_secs(1)); // Speed up domain.Close()
            self.debug("owner manager tick", |m| {
                vec![
                    tidb_log::Field::string("ID", &m.id),
                    tidb_log::Field::string("ownerKey", &m.selector.owner_key),
                    tidb_log::Field::string("currentOwner", &m.selector.get_owner()),
                ]
            });
        }
        self.retire_owner();
        let message =
            if self.ctx.err().is_some() { "owner manager is cancelled" } else { "owner manager campaign done" };
        self.debug(message, |m| vec![tidb_log::Field::string("ID", &m.id)]);
    }
}

/// Local-store manager used by Go for unistore and tests.
#[derive(Clone)]
pub struct MockManager {
    inner: Arc<MockInner>,
}

impl MockManager {
    /// Creates a mock manager. A missing store ID uses Go's
    /// `"mock_store_id"` identity.
    pub fn new(
        ctx: Context,
        id: impl Into<String>,
        store_id: Option<&str>,
        owner_key: &str,
    ) -> Self {
        let (ctx, cancel) = Context::with_cancel(&ctx);
        // Make sure the mock op value is initialized before GetOwnerOpValue in bootstrap.
        MOCK_OWNER_OP_VALUE.store(OpType::NONE.as_byte(), Ordering::Release);
        let state = Arc::clone(
            MOCK_GLOBAL_STATE_ENTRY.get_or_init(|| Arc::new(MockGlobalState::default())),
        );
        Self {
            inner: Arc::new(MockInner {
                id: id.into(),
                selector: state.owner_key(store_id.unwrap_or("mock_store_id"), owner_key),
                ctx,
                cancel,
                listener: Mutex::new(None),
                campaign: Mutex::new(None),
            }),
        }
    }

    /// Returns the process-wide mock state.
    #[must_use]
    pub fn global_state() -> Arc<MockGlobalState> {
        Arc::clone(MOCK_GLOBAL_STATE_ENTRY.get_or_init(|| Arc::new(MockGlobalState::default())))
    }
}

impl Manager for MockManager {
    fn id(&self) -> &str {
        &self.inner.id
    }

    fn is_owner(&self) -> bool {
        self.inner.is_owner()
    }

    fn retire_owner(&self) {
        self.inner.retire_owner();
    }

    fn get_owner_id(&self, _context: &Context) -> Result<String, String> {
        self.is_owner()
            .then(|| self.inner.id.clone())
            .ok_or_else(|| "no owner".to_owned())
    }

    fn set_owner_op_value(&self, _context: &Context, op: OpType) -> Result<(), String> {
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/owner/MockNotSetOwnerOp").is_some_and(|val| val.bool()) {
            return Ok(());
        }
        MOCK_OWNER_OP_VALUE.store(op.as_byte(), Ordering::Release);
        Ok(())
    }

    fn campaign_owner(&self, _with_ttl: &[i64]) -> Result<(), String> {
        if lock(&self.inner.campaign).is_some() {
            return Ok(());
        }
        let (campaign_ctx, done) = Context::with_cancel(&self.inner.ctx);
        let (resign, resign_done) = tidb_goruntime::chan::bounded(0);
        let manager = Arc::clone(&self.inner);
        let worker = tidb_goruntime::go::Builder::new()
            .name("mock-owner".to_owned())
            .spawn(move || manager.campaign_loop(&campaign_ctx, &resign_done))
            .map_err(|error| error.to_string())?;
        *lock(&self.inner.campaign) = Some(MockCampaign { done, resign, worker });
        Ok(())
    }

    fn campaign_cancel(&self) {
        let campaign = lock(&self.inner.campaign).take();
        if let Some(campaign) = campaign {
            campaign.done.cancel();
            let _ = campaign.worker.join();
        }
    }

    fn break_campaign_loop(&self) {
        self.close();
    }

    /// Go `m.resignDone <- struct{}{}`: returns once the campaign loop has
    /// taken the resign, at its next tick. A loop that stops first ends the
    /// wait (Go's send would block forever).
    fn resign_owner(&self, _context: &Context) -> Result<(), String> {
        let resign = lock(&self.inner.campaign).as_ref().map(|campaign| campaign.resign.clone());
        if let Some(resign) = resign {
            let _ = resign.send(());
        }
        Ok(())
    }

    fn close(&self) {
        self.inner.cancel.cancel();
        self.campaign_cancel();
        bg_logger().info("owner manager is canceled", &self.inner.log_fields());
    }

    fn set_listener(&self, listener: Arc<dyn Listener>) {
        *lock(&self.inner.listener) = Some(listener);
    }

    fn force_to_be_owner(&self, _context: &Context) -> Result<(), String> {
        Ok(())
    }
}

impl Drop for MockManager {
    fn drop(&mut self) {
        if Arc::strong_count(&self.inner) == 1 {
            self.close();
        }
    }
}

/// Reads Go's global mock owner operation value.
#[must_use]
pub(crate) fn mock_owner_op_value() -> OpType {
    match MOCK_OWNER_OP_VALUE.load(Ordering::Acquire) {
        1 => OpType::SYNC_UPGRADING_STATE,
        value => OpType::from_byte(value),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go `ResignOwner` sends on the unbuffered `resignDone`, so it returns
    /// only once the campaign loop has taken it and retires: right after the
    /// call the manager is no longer the owner.
    #[test]
    fn a_resign_returns_once_the_campaign_loop_takes_it() {
        let manager = MockManager::new(Context::background(), "resigner", Some("resign_store"), "resign_key");
        manager.campaign_owner(&[]).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !manager.is_owner() && std::time::Instant::now() < deadline {
            tidb_goruntime::proc::sleep(Duration::from_millis(5));
        }
        assert!(manager.is_owner());
        manager.resign_owner(&Context::background()).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_millis(100);
        while manager.is_owner() && std::time::Instant::now() < deadline {
            tidb_goruntime::proc::sleep(Duration::from_millis(5));
        }
        assert!(!manager.is_owner(), "still the owner after the resign returned");
        manager.close();
    }
}
