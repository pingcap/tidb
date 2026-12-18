// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! A per-thread TSO stream for embedders that multiplex callers over
//! threads with a reactor each (`connection_thread::set_local_reactor`).
//!
//! pd-client's dispatcher is one goroutine, and Go's scheduler runs it and a
//! requesting goroutine on the same P, so asking for a timestamp costs no
//! thread hand-off. A caller here waits on its own thread, and handing its
//! request to the shared dispatcher's thread and the answer back costs two
//! cross-thread wakes per timestamp. A thread with its own reactor instead
//! keeps a TSO stream to the leader there: the request is sent, answered and
//! delivered on the caller's thread. PD allocates every stream's timestamps
//! from one allocator, so a timestamp from any stream is larger than every
//! one issued before the request reached PD.
//!
//! The stream serves only the plain case -- PD's own TSO, the current
//! leader, a healthy stream. Anything else (a stream or batch error, a
//! timeout, a leader change, a non-monotonic answer) drops it and the request
//! goes to the shared dispatcher, which owns retries and recovery.

use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use tokio::sync::oneshot;

use super::client::Cli;
use super::stream::{StreamBuilderFactory, TsoRequestResult, TsoStream};
use crate::async_util::Cancellation;
use crate::proto::pdpb::Timestamp;

struct LocalStream {
    leader_url: String,
    stream: Arc<TsoStream>,
    ctx: Cancellation,
    /// The last timestamp this stream answered, `(physical, logical)`,
    /// updated by the stream's answer callback, which runs in the order PD
    /// answers. Callers sharing the stream resume in any order (a goroutine
    /// readied later may run first), so comparing at resumption would call
    /// an earlier answer non-monotonic and drop a healthy stream.
    last: Arc<std::sync::Mutex<(i64, i64)>>,
}

impl Drop for LocalStream {
    fn drop(&mut self) {
        self.ctx.cancel();
    }
}

thread_local! {
    static LOCAL: RefCell<Option<LocalStream>> = const { RefCell::new(None) };
}

#[cfg(test)]
pub(crate) fn has_stream_for_test() -> bool {
    LOCAL.with(|local| local.borrow().is_some())
}

#[cfg(test)]
pub(crate) fn drop_stream_for_test() {
    LOCAL.with(|local| local.borrow_mut().take());
}

/// One timestamp from this thread's TSO stream, `None` when the caller
/// should ask the shared dispatcher.
pub(crate) async fn get_timestamp(client: &Arc<Cli>) -> Option<Timestamp> {
    let reactor = crate::store::connection_thread::local_reactor()?;
    let (leader_url, discovery, timeout) = client.local_stream_source()?;
    // A keyspace group other than the default is answered with group
    // details the shared dispatcher tracks.
    if discovery.get_keyspace_group_id() != super::DEFAULT_KEYSPACE_GROUP_ID {
        return None;
    }
    let current = LOCAL.with(|local| {
        let mut local = local.borrow_mut();
        match local.as_ref() {
            Some(stream) if stream.leader_url == leader_url && stream.stream.get_recv_error().is_none() => {
                Some((Arc::clone(&stream.stream), Arc::clone(&stream.last)))
            }
            _ => {
                local.take();
                None
            }
        }
    });
    let (stream, last) = match current {
        Some(current) => current,
        None => {
            // The channel's connection and the stream's receive loop are
            // PD client goroutines homed on this thread's reactor.
            let channel = LocalHome { handle: &reactor, future: Box::pin(discovery.new_grpc_conn(&leader_url)) }.await?.ok()?;
            let ctx = Cancellation::default();
            let stream = crate::pd::home::with_local_home(&reactor, || {
                StreamBuilderFactory::Pd.make_builder(channel, &leader_url).build_without_check(&ctx)
            });
            let last = Arc::new(std::sync::Mutex::new((0, 0)));
            LOCAL.with(|local| {
                *local.borrow_mut() = Some(LocalStream {
                    leader_url: leader_url.clone(),
                    stream: Arc::clone(&stream),
                    ctx,
                    last: Arc::clone(&last),
                });
            });
            (stream, last)
        }
    };
    let (answered, answer) = oneshot::channel::<(TsoRequestResult, Option<crate::Error>, bool)>();
    let sent = stream.process_requests(
        discovery.get_cluster_id(),
        discovery.get_keyspace_id(),
        discovery.get_keyspace_group_id(),
        1,
        None,
        Box::new(move |result, _, error| {
            // In PD's answer order: each answer must exceed the one before.
            let monotonic = error.is_some() || {
                let mut last = last.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                let ok = (result.physical, result.logical) > *last;
                *last = (result.physical, result.logical);
                ok
            };
            let _ = answered.send((result, error, monotonic));
        }),
    );
    let fail = || {
        LOCAL.with(|local| local.borrow_mut().take());
        None
    };
    if sent.is_err() {
        return fail();
    }
    let Ok(Ok((result, None, monotonic))) = crate::go::transport::timeout(timeout, answer).await else {
        return fail();
    };
    if super::dispatcher::check_batch(&result).is_err() || !monotonic {
        return fail();
    }
    Some(Timestamp { physical: result.physical, logical: result.logical, suffix_bits: result.suffix_bits })
}

/// Polls `future` with this thread's PD goroutines homed on `handle`, so a
/// channel it makes keeps that home.
struct LocalHome<'a, F> {
    handle: &'a tokio::runtime::Handle,
    future: Pin<Box<F>>,
}

impl<F: Future> Future for LocalHome<'_, F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let this = &mut *self;
        crate::pd::home::with_local_home(this.handle, || this.future.as_mut().poll(cx))
    }
}
