// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use super::*;
use std::future::Future as _;

/// Runs `future` on this thread.
fn block_on(future: impl std::future::Future<Output = ()>) {
    struct Unpark(std::thread::Thread);
    impl std::task::Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }
    let waker = std::task::Waker::from(Arc::new(Unpark(std::thread::current())));
    let mut cx = std::task::Context::from_waker(&waker);
    let mut future = std::pin::pin!(future);
    while future.as_mut().poll(&mut cx).is_pending() {
        std::thread::park();
    }
}

/// `without_deadline`: no deadline, the cancel-only ancestor's
/// cancellation, the values kept.
#[test]
fn without_deadline_keeps_cancellation_and_values_only() {
    struct Key;
    let (scope, cancel) = Context::with_cancel(&Context::background());
    let scope = Context::with_value::<Key, u8>(&scope, 7);
    let (call, _call_cancel) = Context::with_timeout(&scope, Duration::from_millis(1));
    std::thread::sleep(Duration::from_millis(5));
    assert_eq!(call.err(), Some(CtxError::DeadlineExceeded));
    let scan = call.without_deadline();
    assert_eq!(scan.deadline(), None);
    assert_eq!(scan.err(), None);
    assert_eq!(scan.value::<Key, u8>(), Some(&7));
    cancel.cancel();
    assert_eq!(scan.err(), Some(CtxError::Canceled));
}

/// A call under a context answers its output, or the context's error once
/// that ends, and leaves no waiter on a context that lives on.
#[test]
fn a_call_ends_with_its_context() {
    use std::future::{pending, Future};
    use std::task::{Context as Task, Poll, Waker};
    let mut task = Task::from_waker(Waker::noop());
    let (ctx, cancel) = Context::with_cancel(&Context::background());
    let waiters = || lock(&ctx.node.as_ref().unwrap().waiters.first).len();
    {
        let mut call = std::pin::pin!(ctx.under(pending::<()>()));
        assert!(call.as_mut().poll(&mut task).is_pending());
        assert!(call.as_mut().poll(&mut task).is_pending());
        assert_eq!(waiters(), 1);
    }
    assert_eq!(waiters(), 0);
    assert_eq!(
        std::pin::pin!(ctx.under(async { 7 })).poll(&mut task),
        Poll::Ready(Ok(7))
    );
    let mut call = std::pin::pin!(ctx.under(pending::<()>()));
    assert!(call.as_mut().poll(&mut task).is_pending());
    cancel.cancel();
    assert_eq!(
        call.as_mut().poll(&mut task),
        Poll::Ready(Err(CtxError::Canceled))
    );
    assert_eq!(
        std::pin::pin!(ctx.under(async { 7 })).poll(&mut task),
        Poll::Ready(Err(CtxError::Canceled))
    );
}

/// Async `<-ctx.Done()`: pending while the context lives, ready once
/// it is cancelled or its deadline passes.
#[test]
fn done_async_resolves_on_cancel_and_deadline() {
    let (ctx, cancel) = Context::with_cancel(&Context::background());
    let waiter = std::thread::spawn({
        let ctx = ctx.clone();
        move || block_on(ctx.done_async())
    });
    std::thread::sleep(Duration::from_millis(20));
    assert!(!waiter.is_finished());
    cancel.cancel();
    waiter.join().unwrap();

    let (ctx, _cancel) = Context::with_timeout(&Context::background(), Duration::from_millis(20));
    block_on(ctx.done_async());
    assert_eq!(ctx.err(), Some(CtxError::DeadlineExceeded));
}

/// Go `context.WithValue`: a value reaches every context derived from
/// it, the nearest one wins, and cancellation is the parent's.
#[test]
fn values_reach_derived_contexts_and_the_nearest_wins() {
    struct Key;
    struct Other;
    let (parent, cancel) = Context::with_cancel(&Context::background());
    let with = Context::with_value::<Key, &str>(&parent, "a");
    let (child, _cancel) = Context::with_cancel(&with);
    assert_eq!(child.value::<Key, &str>(), Some(&"a"));
    assert_eq!(child.value::<Other, &str>(), None);
    let nearer = Context::with_value::<Key, &str>(&child, "b");
    assert_eq!(nearer.value::<Key, &str>(), Some(&"b"));
    assert_eq!(with.value::<Key, &str>(), Some(&"a"));
    cancel.cancel();
    assert_eq!(with.err(), Some(CtxError::Canceled));
    assert_eq!(nearer.err(), Some(CtxError::Canceled));
}

#[test]
fn cancel_reaches_descendants_and_not_ancestors() {
    let (parent, cancel_parent) = Context::with_cancel(&Context::background());
    let (child, cancel_child) = Context::with_cancel(&parent);
    let (grandchild, _cancel) = Context::with_cancel(&child);

    cancel_child.cancel();
    assert_eq!(child.err(), Some(CtxError::Canceled));
    assert_eq!(grandchild.err(), Some(CtxError::Canceled));
    block_on(grandchild.done_async());
    assert_eq!(parent.err(), None);

    cancel_parent.cancel();
    let (late, _cancel) = Context::with_cancel(&parent);
    assert_eq!(late.err(), Some(CtxError::Canceled));
    assert!(Context::background().err().is_none());
}

#[test]
fn deadline_registration_can_race_parent_cancellation() {
    for _ in 0..32 {
        let (parent, cancel_parent) = Context::with_cancel(&Context::background());
        std::thread::scope(|scope| {
            let canceling = scope.spawn(|| cancel_parent.cancel());
            let (child, _) = Context::with_timeout(&parent, Duration::from_secs(60));
            canceling.join().unwrap();
            assert_eq!(child.err(), Some(CtxError::Canceled));
            let node = child.node.as_ref().unwrap();
            assert!(!timer::contains(node.deadline.unwrap(), node.id()));
        });
    }
}

/// Go `TestCause`, the rows of the constructors this port has.
#[test]
fn test_cause() {
    #[derive(Debug)]
    struct Named(&'static str);
    impl std::fmt::Display for Named {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str(self.0)
        }
    }
    impl std::error::Error for Named {}

    let forever = Duration::from_secs(1_000_000);
    let parent_cause: Cause = Arc::new(Named("parentCause"));
    let child_cause: Cause = Arc::new(Named("childCause"));
    let canceled = || -> Option<Cause> { Some(Arc::new(CtxError::Canceled)) };
    let cases: Vec<(
        &str,
        Box<dyn Fn() -> Context>,
        Option<CtxError>,
        Option<Cause>,
    )> = vec![
        ("Background", Box::new(Context::background), None, None),
        (
            "WithCancel",
            Box::new(|| {
                let (ctx, cancel) = Context::with_cancel(&Context::background());
                cancel.cancel();
                ctx
            }),
            Some(CtxError::Canceled),
            canceled(),
        ),
        (
            "WithCancelCause",
            Box::new({
                let parent_cause = Arc::clone(&parent_cause);
                move || {
                    let (ctx, cancel) = Context::with_cancel_cause(&Context::background());
                    cancel.cancel(Some(Arc::clone(&parent_cause)));
                    ctx
                }
            }),
            Some(CtxError::Canceled),
            Some(Arc::clone(&parent_cause)),
        ),
        (
            "WithCancelCause nil",
            Box::new(|| {
                let (ctx, cancel) = Context::with_cancel_cause(&Context::background());
                cancel.cancel(None);
                ctx
            }),
            Some(CtxError::Canceled),
            canceled(),
        ),
        (
            "WithCancelCause: parent cause before child",
            Box::new({
                let (parent_cause, child_cause) =
                    (Arc::clone(&parent_cause), Arc::clone(&child_cause));
                move || {
                    let (ctx, cancel_parent) = Context::with_cancel_cause(&Context::background());
                    let (ctx, cancel_child) = Context::with_cancel_cause(&ctx);
                    cancel_parent.cancel(Some(Arc::clone(&parent_cause)));
                    cancel_child.cancel(Some(Arc::clone(&child_cause)));
                    ctx
                }
            }),
            Some(CtxError::Canceled),
            Some(Arc::clone(&parent_cause)),
        ),
        (
            "WithCancelCause: parent cause after child",
            Box::new({
                let (parent_cause, child_cause) =
                    (Arc::clone(&parent_cause), Arc::clone(&child_cause));
                move || {
                    let (ctx, cancel_parent) = Context::with_cancel_cause(&Context::background());
                    let (ctx, cancel_child) = Context::with_cancel_cause(&ctx);
                    cancel_child.cancel(Some(Arc::clone(&child_cause)));
                    cancel_parent.cancel(Some(Arc::clone(&parent_cause)));
                    ctx
                }
            }),
            Some(CtxError::Canceled),
            Some(Arc::clone(&child_cause)),
        ),
        (
            "WithCancelCause: parent cause before nil",
            Box::new({
                let parent_cause = Arc::clone(&parent_cause);
                move || {
                    let (ctx, cancel_parent) = Context::with_cancel_cause(&Context::background());
                    let (ctx, cancel_child) = Context::with_cancel(&ctx);
                    cancel_parent.cancel(Some(Arc::clone(&parent_cause)));
                    cancel_child.cancel();
                    ctx
                }
            }),
            Some(CtxError::Canceled),
            Some(Arc::clone(&parent_cause)),
        ),
        (
            "WithCancelCause: parent cause after nil",
            Box::new({
                let parent_cause = Arc::clone(&parent_cause);
                move || {
                    let (ctx, cancel_parent) = Context::with_cancel_cause(&Context::background());
                    let (ctx, cancel_child) = Context::with_cancel(&ctx);
                    cancel_child.cancel();
                    cancel_parent.cancel(Some(Arc::clone(&parent_cause)));
                    ctx
                }
            }),
            Some(CtxError::Canceled),
            canceled(),
        ),
        (
            "WithCancelCause: child cause after nil",
            Box::new({
                let child_cause = Arc::clone(&child_cause);
                move || {
                    let (ctx, cancel_parent) = Context::with_cancel(&Context::background());
                    let (ctx, cancel_child) = Context::with_cancel_cause(&ctx);
                    cancel_parent.cancel();
                    cancel_child.cancel(Some(Arc::clone(&child_cause)));
                    ctx
                }
            }),
            Some(CtxError::Canceled),
            canceled(),
        ),
        (
            "WithCancelCause: child cause before nil",
            Box::new({
                let child_cause = Arc::clone(&child_cause);
                move || {
                    let (ctx, cancel_parent) = Context::with_cancel(&Context::background());
                    let (ctx, cancel_child) = Context::with_cancel_cause(&ctx);
                    cancel_child.cancel(Some(Arc::clone(&child_cause)));
                    cancel_parent.cancel();
                    ctx
                }
            }),
            Some(CtxError::Canceled),
            Some(Arc::clone(&child_cause)),
        ),
        (
            "WithTimeout",
            Box::new(|| {
                let (ctx, cancel) = Context::with_timeout(&Context::background(), Duration::ZERO);
                cancel.cancel();
                ctx
            }),
            Some(CtxError::DeadlineExceeded),
            Some(Arc::new(CtxError::DeadlineExceeded)),
        ),
        (
            "WithTimeout canceled",
            Box::new(move || {
                let (ctx, cancel) = Context::with_timeout(&Context::background(), forever);
                cancel.cancel();
                ctx
            }),
            Some(CtxError::Canceled),
            canceled(),
        ),
    ];
    // Go compares the causes by identity; the reasons are values here.
    let same = |got: &Option<Cause>, want: &Option<Cause>| match (got, want) {
        (None, None) => true,
        (Some(got), Some(want)) => match (
            got.downcast_ref::<CtxError>(),
            want.downcast_ref::<CtxError>(),
        ) {
            (Some(got), Some(want)) => got == want,
            (None, None) => Arc::ptr_eq(got, want),
            _ => false,
        },
        _ => false,
    };
    for (name, ctx, err, cause) in cases {
        let ctx = ctx();
        assert_eq!(ctx.err(), err, "{name}");
        assert!(
            same(&ctx.cause(), &cause),
            "{name}: Cause(ctx) = {:?}",
            ctx.cause().map(|cause| cause.to_string())
        );
    }
}

/// A context with a deadline is watched once something waits on it, and
/// leaves the watch and its parent when it ends or is dropped.
#[test]
fn canceled_and_dropped_timeouts_remove_their_registrations() {
    let (parent, _) = Context::with_cancel(&Context::background());
    let children = || lock(&parent.node.as_ref().unwrap().children.first).len();
    for cancel_now in [true, false] {
        let (child, cancel) = Context::with_timeout(&parent, Duration::from_secs(60));
        let node = child.node.as_ref().unwrap();
        let (deadline, id) = (node.deadline.unwrap(), node.id());
        assert!(!timer::contains(deadline, id));
        assert!(std::pin::pin!(child.done_async())
            .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
            .is_pending());
        assert!(timer::contains(deadline, id));
        assert_eq!(children(), 1);
        if cancel_now {
            cancel.cancel();
            assert!(!timer::contains(deadline, id));
        }
        drop((child, cancel));
        assert!(!timer::contains(deadline, id));
        assert_eq!(children(), 0);
    }
}

/// A wait that leaves the deadline to its caller is ended by a cancel alone,
/// and has no timer.
#[test]
fn canceled_leaves_the_deadline_to_its_caller() {
    let mut task = std::task::Context::from_waker(std::task::Waker::noop());
    let (ctx, cancel) = Context::with_timeout(&Context::background(), Duration::from_secs(60));
    let node = ctx.node.as_ref().unwrap();
    let mut canceled = std::pin::pin!(ctx.canceled());
    assert!(canceled.as_mut().poll(&mut task).is_pending());
    assert!(!timer::contains(node.deadline.unwrap(), node.id()));
    cancel.cancel();
    assert!(canceled.as_mut().poll(&mut task).is_ready());
}

/// Go `propagateCancel` between a parent that is being cancelled and the
/// children other threads make of it: every one ends.
#[test]
fn children_made_during_a_cancel_end() {
    for shared in [true, false] {
        for _ in 0..50 {
            let (parent, cancel) = if shared {
                Context::with_cancel_shared()
            } else {
                Context::with_cancel(&Context::background())
            };
            let children = Mutex::new(Vec::new());
            std::thread::scope(|scope| {
                for _ in 0..8 {
                    scope.spawn(|| {
                        for _ in 0..50 {
                            let child = Context::with_cancel(&parent);
                            lock(&children).push(child);
                        }
                    });
                }
                scope.spawn(|| cancel.cancel());
            });
            assert!(children
                .into_inner()
                .unwrap()
                .iter()
                .all(|(child, _)| child.is_canceled()));
        }
    }
}

/// A long-lived context does not grow with the contexts made of it.
#[test]
fn dropped_children_leave_their_parent() {
    let (parent, cancel) = Context::with_cancel_shared();
    for _ in 0..10_000 {
        let (child, _) = Context::with_cancel(&parent);
        drop(Context::with_cancel(&child));
    }
    let held: usize = parent
        .node
        .as_ref()
        .unwrap()
        .children
        .lists()
        .map(|list| {
            let list = lock(list);
            list.len() + list.more.len()
        })
        .sum();
    assert_eq!(held, 0);
    let (kept, _) = Context::with_cancel(&parent);
    cancel.cancel();
    assert!(kept.is_canceled());
}

/// Waiters on many threads, of the context and of a child, all end with one
/// cancel; so does one whose waiter lists the cancel has emptied already.
#[test]
fn a_cancel_wakes_waiters_on_every_thread() {
    let (root, cancel) = Context::with_cancel_shared();
    let (child, _cancel) = Context::with_cancel(&root);
    let ready = std::sync::Barrier::new(25);
    std::thread::scope(|scope| {
        for index in 0..24 {
            let (ctx, ready) = (if index % 2 == 0 { &root } else { &child }, &ready);
            scope.spawn(move || {
                ready.wait();
                block_on(ctx.done_async());
            });
        }
        ready.wait();
        cancel.cancel();
    });
    block_on(root.done_async());
    assert!(child.is_canceled());
}

/// Go's `cancelCtx` has one children map and one `done` channel; only a
/// shared root has more, whichever threads use a context.
#[test]
fn only_a_shared_root_has_lists_per_thread() {
    let (root, _cancel_root) = Context::with_cancel_shared();
    let (child, _cancel_child) = Context::with_cancel(&root);
    let used = |ctx: &Context| {
        let held: Vec<_> = (0..4)
            .map(|_| {
                std::thread::scope(|scope| {
                    scope.spawn(|| Context::with_cancel(ctx)).join().unwrap()
                })
            })
            .collect();
        let node = ctx.node.as_ref().unwrap();
        (node.children.shards.get().is_some(), held)
    };
    assert!(!used(&child).0);
    assert!(used(&root).0);
}

/// Among concurrent cancels one ended the context.
#[test]
fn one_cancel_is_the_first() {
    let (_ctx, cancel) = Context::with_cancel(&Context::background());
    let first = std::thread::scope(|scope| {
        (0..8)
            .map(|_| scope.spawn(|| cancel.cancel_first()))
            .collect::<Vec<_>>()
            .into_iter()
            .map(|thread| thread.join().unwrap())
            .filter(|first| *first)
            .count()
    });
    assert_eq!(first, 1);
}
