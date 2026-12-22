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

//! Go's `net.Conn` as the MySQL server accepts it: a TCP connection from the
//! `host:port` listener or a Unix-domain one from the `socket` listener
//! (`server.go`'s two `startNetworkListener` calls).

use std::io::{self, IoSlice, Read, Write};
use std::net::{Shutdown, TcpStream};
#[cfg(unix)]
use std::os::unix::net::UnixStream;
use std::time::Duration;

/// One accepted client connection: Go's `net.Conn`, a reference every part
/// of the server that touches the connection shares (the reader, the
/// writer, KILL, the server's shutdown), on one descriptor.
///
/// On a goroutine (`tidb_goruntime::proc`) its blocking reads and writes wait
/// through the shared netpoller, as Go's `net.Conn` does, instead of
/// blocking the worker thread; the socket's read and write timeouts still
/// apply. On a plain thread they block, as std's do. As with Go's
/// `pollDesc`, one goroutine waits to read and one to write at a time (the
/// connection's own); the other holders only shut it down or ask about it.
pub struct ClientSocket {
    shared: std::sync::Arc<Shared>,
}

struct Shared {
    /// The netpoller entry; dropped before the socket closes.
    poll: tidb_goruntime::proc::Fd,
    kind: SocketKind,
    /// `O_NONBLOCK` is set, by a goroutine's first wait (macOS ignores
    /// `MSG_DONTWAIT` on sends): a plain thread then waits in `poll` itself.
    nonblocking: std::sync::atomic::AtomicBool,
}

/// The listener a [`ClientSocket`] came from.
#[derive(Debug)]
pub enum SocketKind {
    /// From the TCP listener.
    Tcp(TcpStream),
    /// From the Unix-domain socket listener.
    #[cfg(unix)]
    Unix(UnixStream),
}

impl std::fmt::Debug for ClientSocket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.shared.kind.fmt(f)
    }
}

impl From<SocketKind> for ClientSocket {
    fn from(kind: SocketKind) -> Self {
        let raw = match &kind {
            SocketKind::Tcp(stream) => std::os::fd::AsRawFd::as_raw_fd(stream),
            #[cfg(unix)]
            SocketKind::Unix(stream) => std::os::fd::AsRawFd::as_raw_fd(stream),
        };
        Self {
            shared: std::sync::Arc::new(Shared {
                poll: tidb_goruntime::proc::Fd::new(raw),
                kind,
                nonblocking: std::sync::atomic::AtomicBool::new(false),
            }),
        }
    }
}

impl From<TcpStream> for ClientSocket {
    fn from(stream: TcpStream) -> Self {
        SocketKind::Tcp(stream).into()
    }
}

#[cfg(unix)]
impl From<UnixStream> for ClientSocket {
    fn from(stream: UnixStream) -> Self {
        SocketKind::Unix(stream).into()
    }
}

impl ClientSocket {
    /// The listener this connection came from, and its stream.
    #[must_use]
    pub fn kind(&self) -> &SocketKind {
        &self.shared.kind
    }

    /// Another handle on the same connection: the same socket, with no new
    /// descriptor (Go hands its `net.Conn` around; a `dup` for each holder
    /// cost a client connection five descriptors beside its own).
    pub fn try_clone(&self) -> io::Result<Self> {
        Ok(Self { shared: std::sync::Arc::clone(&self.shared) })
    }

    /// Shuts down the read, write, or both halves.
    pub fn shutdown(&self, how: Shutdown) -> io::Result<()> {
        match &self.shared.kind {
            SocketKind::Tcp(stream) => stream.shutdown(how),
            #[cfg(unix)]
            SocketKind::Unix(stream) => stream.shutdown(how),
        }
    }

    /// Sets the read timeout.
    pub fn set_read_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        match &self.shared.kind {
            SocketKind::Tcp(stream) => stream.set_read_timeout(timeout),
            #[cfg(unix)]
            SocketKind::Unix(stream) => stream.set_read_timeout(timeout),
        }
    }

    /// Sets the write timeout.
    pub fn set_write_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        match &self.shared.kind {
            SocketKind::Tcp(stream) => stream.set_write_timeout(timeout),
            #[cfg(unix)]
            SocketKind::Unix(stream) => stream.set_write_timeout(timeout),
        }
    }

    /// Sets `TCP_NODELAY`; a Unix-domain socket has no Nagle delay.
    pub fn set_nodelay(&self, nodelay: bool) -> io::Result<()> {
        match &self.shared.kind {
            SocketKind::Tcp(stream) => stream.set_nodelay(nodelay),
            #[cfg(unix)]
            SocketKind::Unix(_) => Ok(()),
        }
    }

    /// Moves the socket in or out of nonblocking mode.
    pub fn set_nonblocking(&self, nonblocking: bool) -> io::Result<()> {
        match &self.shared.kind {
            SocketKind::Tcp(stream) => stream.set_nonblocking(nonblocking),
            #[cfg(unix)]
            SocketKind::Unix(stream) => stream.set_nonblocking(nonblocking),
        }?;
        self.shared.nonblocking.store(nonblocking, std::sync::atomic::Ordering::Release);
        Ok(())
    }

    fn ensure_nonblocking(&self) -> io::Result<()> {
        if self.shared.nonblocking.load(std::sync::atomic::Ordering::Acquire) {
            return Ok(());
        }
        self.set_nonblocking(true)
    }

    /// A blocking call on a plain thread: `io` as is, and, when a goroutine
    /// made the socket non-blocking, `poll` for readiness (for at most the
    /// socket's timeout, `WouldBlock` after it, as a blocking call ends).
    fn thread_io<R>(
        &self,
        interest: tidb_goruntime::proc::Interest,
        timeout: rustix::net::sockopt::Timeout,
        mut io: impl FnMut() -> io::Result<R>,
    ) -> io::Result<R> {
        use rustix::event::{poll, PollFd, PollFlags, Timespec};
        let mut deadline = None;
        loop {
            match io() {
                Err(error)
                    if error.kind() == io::ErrorKind::WouldBlock
                        && self.shared.nonblocking.load(std::sync::atomic::Ordering::Acquire) => {}
                result => return result,
            }
            let deadline = *deadline.get_or_insert(
                rustix::net::sockopt::socket_timeout(&*self, timeout)?
                    .and_then(|timeout| std::time::Instant::now().checked_add(timeout)),
            );
            let left = match deadline {
                None => None,
                Some(deadline) => match deadline.checked_duration_since(std::time::Instant::now()) {
                    Some(left) if !left.is_zero() => {
                        Some(Timespec { tv_sec: left.as_secs() as _, tv_nsec: left.subsec_nanos() as _ })
                    }
                    _ => return Err(io::ErrorKind::WouldBlock.into()),
                },
            };
            let flags = match interest {
                tidb_goruntime::proc::Interest::Read => PollFlags::IN,
                tidb_goruntime::proc::Interest::Write => PollFlags::OUT,
            };
            match poll(&mut [PollFd::new(self, flags)], left.as_ref()) {
                Ok(_) | Err(rustix::io::Errno::INTR) => {}
                Err(error) => return Err(error.into()),
            }
        }
    }

    /// Go's `pollDesc.waitRead` for a goroutine reader that wants to be
    /// interrupted: runs the non-blocking `io` whenever the socket is
    /// readable, until `deadline` (`TimedOut`) or `interrupt` (`Interrupted`).
    pub(crate) fn wait_readable(
        &self,
        deadline: Option<std::time::Instant>,
        interrupt: &tidb_goruntime::notify::Notify,
        len: usize,
        io: impl FnMut() -> io::Result<usize>,
    ) -> io::Result<usize> {
        self.shared.poll.wait_read(deadline, Some(interrupt), len, io)
    }

    /// A blocking socket call made on a goroutine: the non-blocking `io`
    /// first, then waits through the netpoller for at most the socket's
    /// `timeout` (what `SO_RCVTIMEO`/`SO_SNDTIMEO` give a blocking call,
    /// ending in `WouldBlock` as theirs do).
    fn goroutine_io<R>(
        &self,
        interest: tidb_goruntime::proc::Interest,
        timeout: rustix::net::sockopt::Timeout,
        mut io: impl FnMut() -> io::Result<R>,
    ) -> io::Result<R> {
        self.ensure_nonblocking()?;
        match io() {
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
            result => return result,
        }
        let deadline = rustix::net::sockopt::socket_timeout(&*self, timeout)?
            .and_then(|timeout| std::time::Instant::now().checked_add(timeout));
        match self.shared.poll.wait_io(interest, deadline, None, io) {
            Err(error) if error.kind() == io::ErrorKind::TimedOut => Err(io::ErrorKind::WouldBlock.into()),
            result => result,
        }
    }

    /// Go `linux.GetSockUID` + `user.LookupId(uid)`: the OS user of the
    /// process on the other end of a Unix-domain socket (`SO_PEERCRED` on
    /// Linux, `LOCAL_PEERCRED` elsewhere, as Go's `sys_linux.go` and
    /// `sys_other.go`).
    pub fn peer_os_user(&self) -> io::Result<String> {
        #[cfg(unix)]
        if let SocketKind::Unix(stream) = &self.shared.kind {
            #[cfg(any(target_os = "linux", target_os = "android"))]
            let uid =
                nix::sys::socket::getsockopt(stream, nix::sys::socket::sockopt::PeerCredentials)
                    .map_err(io::Error::from)?
                    .uid();
            #[cfg(not(any(target_os = "linux", target_os = "android")))]
            let uid =
                nix::sys::socket::getsockopt(stream, nix::sys::socket::sockopt::LocalPeerCred)
                    .map_err(io::Error::from)?
                    .uid();
            return nix::unistd::User::from_uid(nix::unistd::Uid::from_raw(uid))
                .map_err(io::Error::from)?
                .map(|user| user.name)
                .ok_or_else(|| io::Error::other(format!("user: unknown userid {uid}")));
        }
        Err(io::Error::other(
            "Expected UNIX socket, but got something else",
        ))
    }

    /// One read that never waits (`MSG_DONTWAIT`), whatever the socket's
    /// blocking mode: `WouldBlock` when the client sent nothing yet.
    #[cfg(unix)]
    pub fn recv_nonblocking(&self, buffer: &mut [u8]) -> io::Result<usize> {
        use std::os::fd::AsFd;
        rustix::net::recv(self.as_fd(), buffer, rustix::net::RecvFlags::DONTWAIT)
            .map(|(read, _)| read)
            .map_err(io::Error::from)
    }

    /// Reads without consuming (`MSG_PEEK`), as `TcpStream::peek`.
    pub fn peek(&self, buffer: &mut [u8]) -> io::Result<usize> {
        use rustix::net::RecvFlags;
        if tidb_goruntime::proc::is_goroutine() {
            return self.goroutine_io(tidb_goruntime::proc::Interest::Read, rustix::net::sockopt::Timeout::Recv, || {
                rustix::net::recv(self, &mut *buffer, RecvFlags::PEEK | RecvFlags::DONTWAIT)
                    .map(|(read, _)| read)
                    .map_err(io::Error::from)
            });
        }
        self.thread_io(tidb_goruntime::proc::Interest::Read, rustix::net::sockopt::Timeout::Recv, || {
            rustix::net::recv(self, &mut *buffer, RecvFlags::PEEK).map(|(read, _)| read).map_err(io::Error::from)
        })
    }
}

#[cfg(unix)]
impl std::os::fd::AsFd for ClientSocket {
    fn as_fd(&self) -> std::os::fd::BorrowedFd<'_> {
        match &self.shared.kind {
            SocketKind::Tcp(stream) => stream.as_fd(),
            SocketKind::Unix(stream) => stream.as_fd(),
        }
    }
}

impl Read for ClientSocket {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        (&*self).read(buffer)
    }
}

impl Read for &ClientSocket {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if tidb_goruntime::proc::is_goroutine() {
            let socket: &ClientSocket = self;
            return socket.goroutine_io(tidb_goruntime::proc::Interest::Read, rustix::net::sockopt::Timeout::Recv, || {
                socket.recv_nonblocking(buffer)
            });
        }
        let socket: &ClientSocket = self;
        socket.thread_io(tidb_goruntime::proc::Interest::Read, rustix::net::sockopt::Timeout::Recv, || {
            match &socket.shared.kind {
                SocketKind::Tcp(stream) => (&*stream).read(buffer),
                #[cfg(unix)]
                SocketKind::Unix(stream) => (&*stream).read(buffer),
            }
        })
    }
}

impl Write for ClientSocket {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        (&*self).write(buffer)
    }

    fn write_vectored(&mut self, buffers: &[IoSlice<'_>]) -> io::Result<usize> {
        (&*self).write_vectored(buffers)
    }

    fn flush(&mut self) -> io::Result<()> {
        (&*self).flush()
    }
}

impl Write for &ClientSocket {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        if tidb_goruntime::proc::is_goroutine() {
            let socket: &ClientSocket = self;
            return socket.goroutine_io(tidb_goruntime::proc::Interest::Write, rustix::net::sockopt::Timeout::Send, || {
                rustix::net::send(socket, buffer, rustix::net::SendFlags::DONTWAIT).map_err(io::Error::from)
            });
        }
        let socket: &ClientSocket = self;
        socket.thread_io(tidb_goruntime::proc::Interest::Write, rustix::net::sockopt::Timeout::Send, || {
            match &socket.shared.kind {
                SocketKind::Tcp(stream) => (&*stream).write(buffer),
                #[cfg(unix)]
                SocketKind::Unix(stream) => (&*stream).write(buffer),
            }
        })
    }

    fn write_vectored(&mut self, buffers: &[IoSlice<'_>]) -> io::Result<usize> {
        if tidb_goruntime::proc::is_goroutine() {
            let socket: &ClientSocket = self;
            return socket.goroutine_io(tidb_goruntime::proc::Interest::Write, rustix::net::sockopt::Timeout::Send, || {
                rustix::net::sendmsg(
                    socket,
                    buffers,
                    &mut rustix::net::SendAncillaryBuffer::default(),
                    rustix::net::SendFlags::DONTWAIT,
                )
                .map_err(io::Error::from)
            });
        }
        let socket: &ClientSocket = self;
        socket.thread_io(tidb_goruntime::proc::Interest::Write, rustix::net::sockopt::Timeout::Send, || {
            match &socket.shared.kind {
                SocketKind::Tcp(stream) => (&*stream).write_vectored(buffers),
                #[cfg(unix)]
                SocketKind::Unix(stream) => (&*stream).write_vectored(buffers),
            }
        })
    }

    fn flush(&mut self) -> io::Result<()> {
        match &self.shared.kind {
            SocketKind::Tcp(stream) => (&*stream).flush(),
            #[cfg(unix)]
            SocketKind::Unix(stream) => (&*stream).flush(),
        }
    }
}

#[cfg(all(test, unix))]
mod goroutine_io_tests {
    use std::io::{Read, Write};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use super::ClientSocket;

    /// A write that fills the send buffer suspends its goroutine: another
    /// goroutine on the same worker runs, and the client then drains it.
    #[test]
    fn a_full_send_buffer_suspends_the_writing_goroutine() {
        const BYTES: usize = 8 << 20;
        let (mut client, server) = std::os::unix::net::UnixStream::pair().unwrap();
        let sibling_ran = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&sibling_ran);
        let writer = tidb_goruntime::proc::spawn(1 << 20, move || {
            let socket = ClientSocket::from(server);
            let sibling =
                tidb_goruntime::proc::spawn_local(1 << 20, move || flag.store(true, Ordering::SeqCst)).unwrap();
            (&socket).write_all(&vec![7_u8; BYTES]).unwrap();
            sibling.join().unwrap();
        })
        .unwrap();
        let start = Instant::now();
        while !sibling_ran.load(Ordering::SeqCst) {
            assert!(start.elapsed() < Duration::from_secs(10), "the writer blocked its worker");
            tidb_goruntime::proc::sleep(Duration::from_millis(1));
        }
        let mut received = 0;
        let mut buffer = vec![0_u8; 1 << 16];
        while received < BYTES {
            received += client.read(&mut buffer).unwrap();
        }
        writer.join().unwrap();
    }

    /// Another handle is the same socket on the same descriptor (Go's shared
    /// `net.Conn`), and the connection closes when its last handle goes.
    #[test]
    fn handles_share_one_descriptor() {
        use std::os::fd::{AsFd, AsRawFd};
        let (mut client, server) = std::os::unix::net::UnixStream::pair().unwrap();
        client.set_nonblocking(true).unwrap();
        let socket = ClientSocket::from(server);
        let handle = socket.try_clone().unwrap();
        assert_eq!(handle.as_fd().as_raw_fd(), socket.as_fd().as_raw_fd());
        drop(socket);
        let mut byte = [0_u8; 1];
        assert_eq!(client.read(&mut byte).unwrap_err().kind(), std::io::ErrorKind::WouldBlock);
        (&handle).write_all(b"x").unwrap();
        assert_eq!(client.read(&mut byte).unwrap(), 1);
        drop(handle);
        assert_eq!(client.read(&mut byte).unwrap(), 0, "closed with its last handle");
    }

    /// After a goroutine made the socket non-blocking, a plain thread's
    /// write on another handle still waits for the client to drain it.
    #[test]
    fn a_thread_write_waits_on_a_socket_a_goroutine_made_nonblocking() {
        const BYTES: usize = 8 << 20;
        let (mut client, server) = std::os::unix::net::UnixStream::pair().unwrap();
        let socket = ClientSocket::from(server);
        let handle = socket.try_clone().unwrap();
        tidb_goruntime::proc::spawn(1 << 20, move || {
            (&handle).write_all(b"x").unwrap();
        })
        .unwrap()
        .join()
        .unwrap();
        let drainer = tidb_goruntime::go::spawn_os_thread(move || {
            tidb_goruntime::proc::sleep(Duration::from_millis(50));
            let mut received = 0;
            let mut buffer = vec![0_u8; 1 << 16];
            while received < BYTES + 1 {
                received += client.read(&mut buffer).unwrap();
            }
        });
        (&socket).write_all(&vec![7_u8; BYTES]).unwrap();
        drainer.join().unwrap();
    }

    /// The socket's read timeout bounds a goroutine's read, ending it as a
    /// blocking read does (`WouldBlock`).
    #[test]
    fn a_goroutine_read_honours_the_socket_read_timeout() {
        let (_client, server) = std::os::unix::net::UnixStream::pair().unwrap();
        let (kind, elapsed) = tidb_goruntime::proc::spawn(1 << 20, move || {
            let socket = ClientSocket::from(server);
            socket.set_read_timeout(Some(Duration::from_millis(30))).unwrap();
            let start = Instant::now();
            let error = (&socket).read(&mut [0_u8; 4]).unwrap_err();
            (error.kind(), start.elapsed())
        })
        .unwrap()
        .join()
        .unwrap();
        assert_eq!(kind, std::io::ErrorKind::WouldBlock);
        assert!(elapsed >= Duration::from_millis(30));
    }
}
