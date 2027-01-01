// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::trace::{inherit_client_spans, inherit_trace_context, BoSpanSlot};
use std::cell::Cell;
use std::sync::Mutex;

// Model two stacks on one thread. The default owner uses the fallback,
// including in unrelated tests running concurrently.
thread_local! {
    static OWNER: Cell<u8> = const { Cell::new(0) };
    static A: RequestScopes = RequestScopes::default();
    static B: RequestScopes = RequestScopes::default();
}

fn select(owner: u8) {
    set_provider(|visit| match OWNER.get() {
        1 => A.with(visit),
        2 => B.with(visit),
        _ => (),
    });
    OWNER.set(owner);
}

#[test]
fn every_slot_follows_its_owner_across_a_stack_switch() {
    macro_rules! check {
        ($key:ident, $value:expr) => {{
            select(1);
            $key.sync_scope($value, || {
                assert!($key.try_with(|_| ()).is_ok());
                select(2);
                assert!($key.try_with(|_| ()).is_err());
                $key.sync_scope($value, || {
                    select(1);
                    assert!($key.try_with(|_| ()).is_ok());
                    select(2);
                });
                assert!($key.try_with(|_| ()).is_err());
                select(0);
                assert!($key.try_with(|_| ()).is_err());
                select(1);
                assert!($key.try_with(|_| ()).is_ok());
            });
            assert!($key.try_with(|_| ()).is_err());
            select(0);
        }};
    }
    check!(ACTIVE_TRACE_CONTEXT, TraceContext::new());
    check!(EXECUTION_DETAILS_TRACE_HANDLER, Arc::new(|_, _| {}));
    check!(
        CLIENT_SPAN_SCOPE,
        ClientSpanScope::Bo(BoSpanSlot::default())
    );
    check!(
        SEND_REQ_SPAN,
        SendReqSpan(Arc::new(Mutex::new((BoSpanSlot::default(), None))))
    );
    check!(ASYNC_FIRST_SEND, Arc::new(AtomicBool::new(true)));
    check!(RPC_SEND_ASYNC, true);
    check!(GRPC_OPEN_TRACING_ENABLED, true);
    check!(RPC_CANCELLATION, Cancellation::default());
    check!(BACKGROUND_RPC_CANCELLATION, Cancellation::default());
}

#[test]
fn inner_scope_restores_outer_value_on_unwind() {
    for owner in [0, 1] {
        select(owner);
        RPC_SEND_ASYNC.sync_scope(false, || {
            let result = std::panic::catch_unwind(|| {
                RPC_SEND_ASYNC.sync_scope(true, || {
                    assert_eq!(RPC_SEND_ASYNC.try_with(|b| *b), Ok(true));
                    panic!("unwind scope");
                });
            });
            assert!(result.is_err());
            assert_eq!(RPC_SEND_ASYNC.try_with(|b| *b), Ok(false));
        });
        assert!(RPC_SEND_ASYNC.try_with(|_| ()).is_err());
    }
    select(0);
}

#[test]
fn drop_runs_inside_scope_on_ready_and_on_cancellation() {
    struct Watch<'a>(&'a Cell<Option<bool>>, bool);
    impl Future for Watch<'_> {
        type Output = ();
        fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
            assert_eq!(RPC_SEND_ASYNC.try_with(|b| *b), Ok(true));
            if self.1 {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        }
    }
    impl Drop for Watch<'_> {
        fn drop(&mut self) {
            self.0.set(RPC_SEND_ASYNC.try_with(|b| *b).ok());
        }
    }

    for ready in [false, true] {
        select(1);
        let seen = Cell::new(None);
        let mut future = Box::pin(RPC_SEND_ASYNC.scope(true, Watch(&seen, ready)));
        let mut cx = Context::from_waker(std::task::Waker::noop());
        assert_eq!(future.as_mut().poll(&mut cx).is_ready(), ready);
        assert_eq!(seen.get(), ready.then_some(true));
        assert!(RPC_SEND_ASYNC.try_with(|_| ()).is_err());
        select(2);
        RPC_SEND_ASYNC.sync_scope(false, || {
            drop(future);
            assert_eq!(seen.get(), Some(true));
            assert_eq!(RPC_SEND_ASYNC.try_with(|b| *b), Ok(false));
        });
        select(0);
    }
}

#[tokio::test]
async fn shard_inherits_only_explicitly_propagated_slots() {
    select(1);
    let shard =
        ACTIVE_TRACE_CONTEXT.sync_scope(TraceContext::new().with_value::<(), _>(42u32), || {
            RPC_SEND_ASYNC.sync_scope(true, || {
                BACKGROUND_RPC_CANCELLATION.sync_scope(Cancellation::default(), || {
                    let shard = async {
                        assert_eq!(
                            crate::trace::current_trace_context().value::<(), u32>(),
                            Some(&42)
                        );
                        assert!(BACKGROUND_RPC_CANCELLATION.try_with(|_| ()).is_ok());
                        assert!(RPC_SEND_ASYNC.try_with(|_| ()).is_err());
                    };
                    inherit_trace_context(crate::async_util::inherit_background_rpc_context(
                        inherit_client_spans(Box::pin(shard)),
                    ))
                })
            })
        });
    select(2);
    assert!(ACTIVE_TRACE_CONTEXT.try_with(|_| ()).is_err());
    shard.await;
    assert!(ACTIVE_TRACE_CONTEXT.try_with(|_| ()).is_err());
    assert!(BACKGROUND_RPC_CANCELLATION.try_with(|_| ()).is_err());
    select(0);
}
