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

//! Go runtime/netpoll.go. One edge-triggered selector, one blocking poll at
//! a time, no dedicated I/O thread. A registration belongs to a socket, never
//! to the worker that first used it.

use std::collections::HashMap;
use std::future::{poll_fn, Future};
use std::io::{self, IoSlice, Read, Write};
use std::net::{Shutdown, SocketAddr};
use std::os::fd::{AsRawFd, RawFd};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use event_listener::{Event, EventListener};
use mio::{unix::SourceFd, Events, Registry, Token};
use parking_lot::Mutex;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use super::{block_on, is_goroutine, Interest, WorkerSleep};

const BREAK: Token = Token(0);
#[cfg(target_os = "linux")]
const TIMER: Token = Token(1);

struct Driver {
    poll: mio::Poll,
    events: Events,
    // epoll_wait rounds up to milliseconds. Keep one high-resolution
    // alarm for the elected worker's short waits. kqueue takes a timespec.
    #[cfg(target_os = "linux")]
    timer: std::os::fd::OwnedFd,
}

pub(super) struct Netpoll {
    driver: Mutex<Driver>,
    registry: Registry,
    interrupt: mio::Waker,
    entries: Mutex<HashMap<Token, Arc<Entry>>>,
    next: AtomicUsize,
}

pub(super) fn netpoll() -> &'static Netpoll {
    static NET: OnceLock<Netpoll> = OnceLock::new();
    NET.get_or_init(|| Netpoll::new().expect("initialize the shared netpoller"))
}

impl Netpoll {
    fn new() -> io::Result<Self> {
        let poll = mio::Poll::new()?;
        let registry = poll.registry().try_clone()?;
        let interrupt = mio::Waker::new(&registry, BREAK)?;
        #[cfg(target_os = "linux")]
        let timer = {
            use rustix::time::{timerfd_create, TimerfdClockId, TimerfdFlags};
            let fd = timerfd_create(
                TimerfdClockId::Monotonic,
                TimerfdFlags::CLOEXEC | TimerfdFlags::NONBLOCK,
            )?;
            registry.register(
                &mut SourceFd(&fd.as_raw_fd()),
                TIMER,
                mio::Interest::READABLE,
            )?;
            fd
        };
        Ok(Self {
            registry,
            interrupt,
            entries: Mutex::default(),
            next: AtomicUsize::new(2),
            driver: Mutex::new(Driver {
                poll,
                events: Events::with_capacity(256),
                #[cfg(target_os = "linux")]
                timer,
            }),
        })
    }

    pub(super) fn is_polling(&self) -> bool {
        self.driver.is_locked()
    }

    pub(super) fn interrupt(&self) {
        // A full eventfd already guarantees the poll will return.
        if let Err(err) = self.interrupt.wake() {
            assert_eq!(
                err.kind(),
                io::ErrorKind::WouldBlock,
                "netpoll break: {err}"
            );
        }
    }

    /// Try to become the one poller. Publish the wait and recheck pending
    /// work *after* acquiring the driver so a wake cannot go to the wrong
    /// parking primitive. A busy worker only ever takes a zero-time turn.
    pub(super) fn poll(&self, wait: Option<Duration>, parking: &super::Parking) -> bool {
        let Some(mut driver) = self.driver.try_lock() else {
            return false;
        };
        let blocking = wait != Some(Duration::ZERO);
        if blocking {
            parking.state.store(super::POLLING, Ordering::SeqCst);
        }
        if !blocking || !parking.pending.load(Ordering::SeqCst) {
            let Driver {
                poll,
                events,
                #[cfg(target_os = "linux")]
                timer,
            } = &mut *driver;
            #[cfg(target_os = "linux")]
            if let Some(duration) = wait.filter(|d| {
                !d.is_zero() && d.subsec_nanos() % 1_000_000 != 0 && *d < Duration::from_millis(10)
            }) {
                use rustix::time::{timerfd_settime, Itimerspec, TimerfdTimerFlags};
                let spec = Itimerspec {
                    it_interval: Default::default(),
                    it_value: duration.try_into().unwrap(),
                };
                timerfd_settime(&*timer, TimerfdTimerFlags::empty(), &spec)
                    .expect("arm netpoll timer");
            }
            match poll.poll(events, wait) {
                Ok(()) => {
                    for event in events.iter() {
                        match event.token() {
                            BREAK => continue,
                            #[cfg(target_os = "linux")]
                            TIMER => {
                                let _ = rustix::io::read(&*timer, &mut [0u8; 8]);
                                continue;
                            }
                            token => {
                                // A pending event may outlive deregistration
                                // and even reuse of the same descriptor number.
                                let entry = self.entries.lock().get(&token).cloned();
                                if let Some(entry) = entry {
                                    if event.is_readable()
                                        || event.is_read_closed()
                                        || event.is_error()
                                    {
                                        entry
                                            .read
                                            .signal(event.is_read_closed() || event.is_error());
                                    }
                                    if event.is_writable()
                                        || event.is_write_closed()
                                        || event.is_error()
                                    {
                                        entry.write.signal(false);
                                    }
                                }
                            }
                        }
                    }
                }
                Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
                Err(err) => panic!("netpoll: {err}"),
            }
        }
        if blocking {
            parking.state.store(super::RUNNING_WORKER, Ordering::SeqCst);
        }
        true
    }
}

#[derive(Default)]
struct Entry {
    read: Direction,
    write: Direction,
}

// Go's netpollWaiters. Count directions waiting for an edge, not open
// sockets. Only the first listener arms a direction. Dispatch disarms it
// before waking its listeners, even when the edge races registration.
static WAITING: AtomicUsize = AtomicUsize::new(0);

pub(super) fn waiting() -> bool {
    WAITING.load(Ordering::SeqCst) != 0
}

const EMPTY: u8 = 0;
const ARMED: u8 = 1;
const READY: u8 = 2;

#[derive(Default)]
struct Direction {
    state: AtomicU8,
    closed: AtomicBool,
    changed: Event,
}

impl Drop for Direction {
    fn drop(&mut self) {
        if *self.state.get_mut() == ARMED {
            WAITING.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

impl Direction {
    fn arm(&self) {
        if self.state.load(Ordering::Acquire) != EMPTY {
            return;
        }
        // Publish the count first so a simultaneous dispatch can consume it.
        WAITING.fetch_add(1, Ordering::SeqCst);
        if self
            .state
            .compare_exchange(EMPTY, ARMED, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            WAITING.fetch_sub(1, Ordering::SeqCst);
            return;
        }
        super::SCHED.with(|sched| {
            if let Some(sched) = sched.get() {
                sched.armed_io.set(true);
            } else if !netpoll().is_polling() {
                // A dial from outside the scheduler has no local worker
                // to enter the selector on its next turn.
                super::workers().wake_idle();
            }
        });
    }

    fn signal(&self, closed: bool) {
        if closed {
            self.closed.store(true, Ordering::Release);
        }
        if self.state.swap(READY, Ordering::AcqRel) == ARMED {
            WAITING.fetch_sub(1, Ordering::SeqCst);
            self.changed.notify(usize::MAX);
        }
    }

    fn poll_io<R>(
        &self,
        cx: &mut Context<'_>,
        listener: &mut Option<EventListener>,
        mut op: impl FnMut() -> io::Result<R>,
        drained: impl Fn(&R) -> bool,
    ) -> Poll<io::Result<R>> {
        loop {
            // Consume the edge BEFORE the syscall. A concurrent edge is
            // then remembered even if the syscall reports WouldBlock.
            if self
                .state
                .compare_exchange(READY, EMPTY, Ordering::Acquire, Ordering::Relaxed)
                .is_ok()
            {
                *listener = None;
                match op() {
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                    result => {
                        // A short read can coexist with FIN in the same
                        // event. In that case the next read must see EOF.
                        if !result.as_ref().is_ok_and(&drained)
                            || self.closed.load(Ordering::Acquire)
                        {
                            self.signal(false);
                        }
                        return Poll::Ready(result);
                    }
                }
            }
            let waiting = listener.get_or_insert_with(|| self.changed.listen());
            self.arm();
            if self.state.load(Ordering::Acquire) == ARMED
                && Pin::new(waiting).poll(cx).is_pending()
            {
                return Poll::Pending;
            }
            *listener = None;
        }
    }
}

struct Registration {
    raw: RawFd,
    token: Token,
    entry: Arc<Entry>,
}

impl Registration {
    fn new(raw: RawFd) -> io::Result<Self> {
        let net = netpoll();
        let token = Token(net.next.fetch_add(1, Ordering::Relaxed));
        let entry = Arc::new(Entry::default());
        net.entries.lock().insert(token, Arc::clone(&entry));
        let both = mio::Interest::READABLE | mio::Interest::WRITABLE;
        if let Err(error) = net.registry.register(&mut SourceFd(&raw), token, both) {
            net.entries.lock().remove(&token);
            return Err(error);
        }
        Ok(Self { raw, token, entry })
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        let net = netpoll();
        net.entries.lock().remove(&self.token);
        let _ = net.registry.deregister(&mut SourceFd(&self.raw));
    }
}

/// A borrowed descriptor's poll entry. Drop it before closing the descriptor.
pub struct Fd {
    raw: RawFd,
    registration: OnceLock<Registration>,
    // Serialize racing first waits without taking a lock on later waits.
    init: Mutex<()>,
}

impl Fd {
    /// Register lazily, on the first blocking operation.
    pub fn new(raw: RawFd) -> Self {
        Self {
            raw,
            registration: OnceLock::new(),
            init: Mutex::new(()),
        }
    }

    fn entry(&self) -> io::Result<&Entry> {
        if let Some(reg) = self.registration.get() {
            return Ok(&reg.entry);
        }
        let _guard = self.init.lock();
        if self.registration.get().is_none() {
            let _ = self.registration.set(Registration::new(self.raw)?);
        }
        Ok(&self.registration.get().unwrap().entry)
    }

    /// Retry nonblocking I/O on readiness. A deadline returns TimedOut,
    /// a notification Interrupted. Called on a goroutine.
    pub fn wait_io<R>(
        &self,
        interest: Interest,
        deadline: Option<Instant>,
        interrupt: Option<&tokio::sync::Notify>,
        io: impl FnMut() -> io::Result<R>,
    ) -> io::Result<R> {
        self.wait(interest, deadline, interrupt, io, |_| false)
    }

    /// Like [Self::wait_io], clearing cached readiness after a short read.
    pub fn wait_read(
        &self,
        deadline: Option<Instant>,
        interrupt: Option<&tokio::sync::Notify>,
        len: usize,
        io: impl FnMut() -> io::Result<usize>,
    ) -> io::Result<usize> {
        self.wait(Interest::Read, deadline, interrupt, io, |n| {
            (1..len).contains(n)
        })
    }

    fn wait<R>(
        &self,
        interest: Interest,
        deadline: Option<Instant>,
        interrupt: Option<&tokio::sync::Notify>,
        mut io: impl FnMut() -> io::Result<R>,
        drained: impl Fn(&R) -> bool,
    ) -> io::Result<R> {
        assert!(is_goroutine(), "Fd::wait_io outside a goroutine");
        let entry = self.entry()?;
        let dir = match interest {
            Interest::Read => &entry.read,
            Interest::Write => &entry.write,
        };
        let mut listener = None;
        block_on(async {
            tokio::select! {
                biased;
                result = poll_fn(|cx| dir.poll_io(cx, &mut listener, &mut io, &drained)) => result,
                () = async { if let Some(n) = interrupt { n.notified().await } }, if interrupt.is_some() =>
                    Err(io::ErrorKind::Interrupted.into()),
                () = async { if let Some(at) = deadline { WorkerSleep::until(at).await } }, if deadline.is_some() =>
                    Err(io::ErrorKind::TimedOut.into()),
            }
        })
    }
}

/// A nonblocking TCP connection for protocol drivers. Tokio's I/O traits
/// here are only interfaces, with no Tokio socket or reactor.
pub struct TcpStream {
    registration: Registration,
    socket: std::net::TcpStream,
    reader: Option<EventListener>,
    writer: Option<EventListener>,
}

impl TcpStream {
    /// Start a nonblocking connection and wait for completion on the shared selector.
    pub async fn connect(addr: SocketAddr) -> io::Result<Self> {
        // The first dial can come from outside the goroutine scheduler.
        super::workers();
        let socket: std::net::TcpStream = mio::net::TcpStream::connect(addr)?.into();
        let registration = Registration::new(socket.as_raw_fd())?;
        let mut writer = None;
        poll_fn(|cx| {
            registration.entry.write.poll_io(
                cx,
                &mut writer,
                || {
                    if let Some(err) = socket.take_error()? {
                        return Err(err);
                    }
                    match socket.peer_addr() {
                        Err(e) if e.kind() == io::ErrorKind::NotConnected => {
                            Err(io::ErrorKind::WouldBlock.into())
                        }
                        result => result,
                    }
                },
                |_| false,
            )
        })
        .await?;
        socket.set_nodelay(true)?;
        Ok(Self {
            registration,
            socket,
            reader: None,
            writer: None,
        })
    }
}

impl AsyncRead for TcpStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        let this = self.get_mut();
        let len = buf.remaining();
        let n = std::task::ready!(this.registration.entry.read.poll_io(
            cx,
            &mut this.reader,
            || (&this.socket).read(buf.initialize_unfilled()),
            |n| (1..len).contains(n)
        ))?;
        buf.advance(n);
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for TcpStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        this.registration.entry.write.poll_io(
            cx,
            &mut this.writer,
            || (&this.socket).write(buf),
            |_| false,
        )
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        this.registration.entry.write.poll_io(
            cx,
            &mut this.writer,
            || (&this.socket).write_vectored(bufs),
            |_| false,
        )
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(self.socket.shutdown(Shutdown::Write))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proc::{gomaxprocs, spawn, spawn_io, spawn_on};
    use std::net::TcpListener;
    use std::os::unix::net::UnixStream;
    use std::sync::mpsc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[test]
    fn short_tcp_read_consumes_the_edge_and_preserves_eof() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        crate::proc::block_on_until(
            async {
                let mut stream = TcpStream::connect(addr).await.unwrap();
                let (mut peer, _) = listener.accept().unwrap();
                let mut buf = [0; 32];
                peer.write_all(b"first").unwrap();
                assert_eq!(stream.read(&mut buf).await.unwrap(), 5);
                let read = &stream.registration.entry.read;
                assert_eq!(read.state.load(Ordering::Acquire), EMPTY);
                peer.write_all(b"end").unwrap();
                peer.shutdown(Shutdown::Write).unwrap();
                assert_eq!(stream.read(&mut buf).await.unwrap(), 3);
                assert_eq!(stream.read(&mut buf).await.unwrap(), 0);
            },
            Instant::now() + Duration::from_secs(2),
        )
        .expect("stalled after a short TCP read");
    }

    #[test]
    fn short_read_with_fin_does_not_lose_eof() {
        let (mut writer, mut reader) = UnixStream::pair().unwrap();
        reader.set_nonblocking(true).unwrap();
        writer.write_all(b"end").unwrap();
        writer.shutdown(Shutdown::Write).unwrap();
        spawn(1 << 20, move || {
            let fd = Fd::new(reader.as_raw_fd());
            let mut buf = [0; 32];
            for expected in [3, 0] {
                let deadline = Instant::now() + Duration::from_secs(2);
                let n = fd
                    .wait_read(Some(deadline), None, buf.len(), || reader.read(&mut buf))
                    .unwrap();
                assert_eq!(n, expected);
            }
        })
        .unwrap()
        .join()
        .unwrap();
    }

    #[test]
    fn a_dropped_registration_cannot_wake_a_reused_descriptor() {
        let (reader, _writer) = UnixStream::pair().unwrap();
        let old = Registration::new(reader.as_raw_fd()).unwrap();
        let stale = old.token;
        drop(old);
        let new = Registration::new(reader.as_raw_fd()).unwrap();
        let entries = netpoll().entries.lock();
        assert!(!entries.contains_key(&stale));
        assert!(Arc::ptr_eq(entries.get(&new.token).unwrap(), &new.entry));
    }

    #[test]
    fn another_worker_can_run_an_established_transport() {
        if gomaxprocs() < 2 {
            return;
        }
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (connected, ready) = mpsc::channel();
        let (done, received) = mpsc::channel();
        let (release, blocked) = mpsc::channel();
        // Establish a connection and poll its first read on one worker.
        // Hold that worker in a native wait after the poll returns pending.
        spawn_io(async move {
            let mut stream = TcpStream::connect(addr).await.unwrap();
            let first = std::thread::current().id();
            let owner = super::super::WORKER.with(|w| Arc::clone(&w.get().unwrap().shared));
            let mut byte = [0u8; 1];
            let mut read = std::pin::pin!(stream.read_exact(&mut byte));
            poll_fn(|cx| {
                assert!(read.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            spawn_on(owner, 1 << 20, move || {
                connected.send(()).unwrap();
                let _ = blocked.recv_timeout(Duration::from_secs(4));
            })
            .unwrap();
            read.await.unwrap();
            stream.write_all(&byte).await.unwrap();
            done.send((first, std::thread::current().id())).unwrap();
        });
        let (mut peer, _) = listener.accept().unwrap();
        ready.recv_timeout(Duration::from_secs(3)).unwrap();
        peer.write_all(b"x").unwrap();
        let (before, after) = received.recv_timeout(Duration::from_secs(3)).unwrap();
        release.send(()).unwrap();
        assert_ne!(before, after);
        let mut byte = [0; 1];
        peer.read_exact(&mut byte).unwrap();
        assert_eq!(&byte, b"x");
    }

    #[test]
    fn a_transport_timer_survives_a_busy_worker() {
        if gomaxprocs() < 2 {
            return;
        }
        let (started, ready) = mpsc::channel();
        let (done, received) = mpsc::channel();
        let (release, blocked) = mpsc::channel();
        spawn_io(async move {
            let owner = super::super::WORKER.with(|w| Arc::clone(&w.get().unwrap().shared));
            spawn_on(owner, 1 << 20, move || {
                started.send(()).unwrap();
                let _ = blocked.recv_timeout(Duration::from_secs(4));
            })
            .unwrap();
            WorkerSleep::new(Duration::from_millis(50)).await;
            done.send(()).unwrap();
        });
        ready.recv_timeout(Duration::from_secs(2)).unwrap();
        received.recv_timeout(Duration::from_secs(2)).unwrap();
        release.send(()).unwrap();
    }

    #[test]
    fn io_tasks_run_outside_tokio() {
        let (done, received) = mpsc::channel();
        spawn_io(async move {
            WorkerSleep::new(Duration::from_millis(1)).await;
            done.send(tokio::runtime::Handle::try_current().is_err())
                .unwrap();
        });
        assert!(received.recv_timeout(Duration::from_secs(2)).unwrap());
    }
}
