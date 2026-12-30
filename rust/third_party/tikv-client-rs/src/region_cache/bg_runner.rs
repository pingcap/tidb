// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::future::{BoxFuture, Shared};
use futures::FutureExt;
use tokio::sync::Notify;

use crate::async_util::Cancellation;
use crate::go::{MissedTick, Task};

/// client-go `bgRunner`: the background goroutines of a region cache.
#[derive(Default)]
pub(super) struct BgRunner {
    pub(super) ctx: Cancellation,
    pub(super) tasks: Mutex<Vec<Task<()>>>,
    closing: Mutex<Option<Shared<BoxFuture<'static, ()>>>>,
}

impl BgRunner {
    /// client-go `shutdown(true)`: ends the goroutines and waits for them.
    pub(super) async fn shutdown(&self) {
        let closing = self
            .closing
            .lock()
            .unwrap()
            .get_or_insert_with(|| {
                self.ctx.cancel();
                let tasks = std::mem::take(&mut *self.tasks.lock().unwrap());
                async move {
                    for task in tasks {
                        let _ = task.await;
                    }
                }
                .boxed()
                .shared()
            })
            .clone();
        // The wait is kept in the runner if an async caller is cancelled:
        // concurrent closers cannot return before this same completion.
        closing.await;
    }

    /// Starts a goroutine, unless the runner is closed.
    fn go(&self, start: impl FnOnce(Cancellation) -> Task<()>) -> bool {
        let ctx = self.ctx.child();
        let mut tasks = self.tasks.lock().unwrap();
        if ctx.is_cancelled() {
            return false;
        }
        tasks.retain(|task| !task.is_finished());
        tasks.push(start(ctx));
        true
    }

    /// client-go `run`: runs `f` once in the background; false when the
    /// runner is closed.
    pub(super) fn run<F, Fut>(&self, f: F) -> bool
    where
        F: FnOnce(Cancellation) -> Fut,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.go(|ctx| crate::go::spawn(f(ctx)))
    }

    /// client-go `schedule`: runs `f` on `owner` every `interval`, while
    /// `owner` lives.
    pub(super) fn schedule<T, F, Fut>(&self, owner: &Arc<T>, interval: Duration, f: F)
    where
        T: Send + Sync + 'static,
        F: Fn(Arc<T>) -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send,
    {
        self.schedule_with_trigger(owner, interval, None, move |owner, _| f(owner));
    }

    /// client-go `scheduleWithTrigger`: as [`Self::schedule`], and runs `f`
    /// when `trigger` is notified, telling it so.
    pub(super) fn schedule_with_trigger<T, F, Fut>(
        &self,
        owner: &Arc<T>,
        interval: Duration,
        trigger: Option<Arc<Notify>>,
        f: F,
    ) where
        T: Send + Sync + 'static,
        F: Fn(Arc<T>, bool) -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send,
    {
        if interval.is_zero() {
            return;
        }
        let owner = Arc::downgrade(owner);
        self.go(|ctx| {
            crate::go::spawn_background(async move {
                let mut ticker = crate::go::interval_at(tokio::time::Instant::now() + interval, interval);
                ticker.set_missed_tick_behavior(MissedTick::Skip);
                loop {
                    let triggered = async {
                        match &trigger {
                            Some(trigger) => trigger.notified().await,
                            None => std::future::pending().await,
                        }
                    };
                    let triggered = tokio::select! {
                        _ = ctx.cancelled() => return,
                        _ = triggered => true,
                        _ = ticker.tick() => false,
                    };
                    let Some(owner) = owner.upgrade() else {
                        return;
                    };
                    tokio::select! {
                        _ = ctx.cancelled() => return,
                        _ = f(owner, triggered) => {}
                    }
                }
            })
        });
    }
}
