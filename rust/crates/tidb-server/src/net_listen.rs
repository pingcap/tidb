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

//! Go's `net.Listen("tcp", address)` and the options it puts on every
//! accepted connection.

use std::io;
use std::net::{IpAddr, Ipv6Addr, SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::time::Duration;

/// Go `net.Listen("tcp", net.JoinHostPort(host, port))`, or `"tcp4"`. A host
/// name listens on its first IPv4 address; a wildcard host accepts IPv4 and
/// IPv6 clients on one socket.
pub(crate) fn listen_tcp(host: &str, port: u16, tcp4_only: bool) -> io::Result<TcpListener> {
    let address = resolve(host, port, tcp4_only)?;
    if address.ip().is_unspecified() && !tcp4_only {
        match listen_dual_stack(port) {
            // Go `supportsIPv4map` is false: the system has no IPv6.
            Err(error)
                if matches!(error.kind(), io::ErrorKind::AddrNotAvailable | io::ErrorKind::Unsupported)
                    || is_unsupported_family(&error) => {}
            bound => return bound,
        }
    }
    let listener = TcpListener::bind(address)?;
    #[cfg(unix)]
    rustix::net::listen(&listener, LISTENER_BACKLOG)?;
    Ok(listener)
}

/// Go `listenerBacklog`: the system's `somaxconn`, to which the kernel cuts
/// this down (std asks for 128).
#[cfg(unix)]
const LISTENER_BACKLOG: i32 = u16::MAX as i32;

/// Go `internetAddrList` and `ListenConfig.Listen`'s `addrs.first(isIPv4)`.
fn resolve(host: &str, port: u16, tcp4_only: bool) -> io::Result<SocketAddr> {
    if host.is_empty() {
        return Ok((std::net::Ipv4Addr::UNSPECIFIED, port).into());
    }
    let addresses: Vec<SocketAddr> = (host, port).to_socket_addrs()?.collect();
    addresses
        .iter()
        .find(|address| address.is_ipv4())
        .or_else(|| addresses.first().filter(|_| !tcp4_only))
        .copied()
        .ok_or_else(|| io::Error::new(io::ErrorKind::AddrNotAvailable, format!("address {host}: no suitable address found")))
}

/// Go `favoriteAddrFamily`: a wildcard address listens on an IPv6 socket that
/// takes IPv4 clients too, where the system has one.
#[cfg(unix)]
fn listen_dual_stack(port: u16) -> io::Result<TcpListener> {
    use rustix::net::{sockopt, AddressFamily, SocketType};
    let socket = rustix::net::socket(AddressFamily::INET6, SocketType::STREAM, None)?;
    rustix::io::fcntl_setfd(&socket, rustix::io::FdFlags::CLOEXEC)?;
    sockopt::set_ipv6_v6only(&socket, false)?;
    sockopt::set_socket_reuseaddr(&socket, true)?;
    rustix::net::bind(&socket, &SocketAddr::from((Ipv6Addr::UNSPECIFIED, port)))?;
    rustix::net::listen(&socket, LISTENER_BACKLOG)?;
    Ok(TcpListener::from(socket))
}

#[cfg(unix)]
fn is_unsupported_family(error: &io::Error) -> bool {
    error.raw_os_error() == Some(rustix::io::Errno::AFNOSUPPORT.raw_os_error())
}

#[cfg(not(unix))]
fn is_unsupported_family(_error: &io::Error) -> bool {
    false
}

#[cfg(not(unix))]
fn listen_dual_stack(_port: u16) -> io::Result<TcpListener> {
    Err(io::ErrorKind::Unsupported.into())
}

/// Go prints an IPv4 client of a dual-stack listener as IPv4 (`IP.To4`).
pub(crate) fn canonical_peer(address: SocketAddr) -> SocketAddr {
    match address.ip().to_canonical() {
        IpAddr::V4(ip) => (ip, address.port()).into(),
        IpAddr::V6(_) => address,
    }
}

/// Go `defaultTCPKeepAliveIdle`, `defaultTCPKeepAliveInterval`.
const KEEP_ALIVE_PERIOD: Duration = Duration::from_secs(15);
/// Go `defaultTCPKeepAliveCount`.
const KEEP_ALIVE_COUNT: u32 = 9;

/// Go `newTCPConn` (every accepted connection probes a silent client after 15
/// seconds, nine times), then `Server.newConn`'s `SetKeepAlive` and
/// `SetNoDelay` with the configured values, whose failures it logs.
pub(crate) fn configure_accepted(stream: &TcpStream, tcp_keep_alive: bool, tcp_no_delay: bool) {
    #[cfg(unix)]
    if let Err(error) = set_keep_alive(stream, tcp_keep_alive) {
        tidb_logutil::bg_logger().error("failed to set tcp keep alive option", &[tidb_logutil::zap_error(&error)]);
    }
    if let Err(error) = stream.set_nodelay(tcp_no_delay) {
        tidb_logutil::bg_logger().error("failed to set tcp no delay option", &[tidb_logutil::zap_error(&error)]);
    }
}

#[cfg(unix)]
fn set_keep_alive(stream: &TcpStream, enabled: bool) -> io::Result<()> {
    use rustix::net::sockopt;
    if enabled {
        sockopt::set_tcp_keepidle(stream, KEEP_ALIVE_PERIOD)?;
        sockopt::set_tcp_keepintvl(stream, KEEP_ALIVE_PERIOD)?;
        sockopt::set_tcp_keepcnt(stream, KEEP_ALIVE_COUNT)?;
    }
    sockopt::set_socket_keepalive(stream, enabled)?;
    Ok(())
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use rustix::net::sockopt;

    /// The peer that `listener` sees of a client at `address`, unless the
    /// client reached another listener.
    fn peer_of_client(listener: &TcpListener, address: &str) -> Option<String> {
        use rustix::event::{poll, PollFd, PollFlags, Timespec};
        let _client = TcpStream::connect((address, listener.local_addr().unwrap().port())).unwrap();
        let arrived = poll(&mut [PollFd::new(listener, PollFlags::IN)], Some(&Timespec { tv_sec: 1, tv_nsec: 0 })).unwrap();
        (arrived > 0).then(|| canonical_peer(listener.accept().unwrap().1).ip().to_string())
    }

    /// Go's `net.Listen("tcp", "0.0.0.0:p")` answers `127.0.0.1` and `::1`;
    /// `enable-tcp4-only` leaves IPv6 out.
    #[test]
    fn a_wildcard_host_accepts_ipv4_and_ipv6_clients() {
        for host in ["0.0.0.0", "::", ""] {
            // macOS gives a wildcard listener a port that another process may
            // hold on one address, whose clients then go to that process:
            // such a port is no answer.
            let peers = (0..10).find_map(|_| {
                let listener = listen_tcp(host, 0, false).unwrap();
                Some(["127.0.0.1", "::1"].map(|client| peer_of_client(&listener, client))).filter(|[v4, v6]| v4.is_some() && v6.is_some())
            });
            assert_eq!(peers, Some(["127.0.0.1", "::1"].map(|client| Some(client.to_owned()))), "{host}");
        }
        let listener = listen_tcp("0.0.0.0", 0, true).unwrap();
        assert!(listener.local_addr().unwrap().is_ipv4());
        assert!(listen_tcp("localhost", 0, false).unwrap().local_addr().unwrap().is_ipv4());
    }

    #[test]
    fn an_accepted_connection_has_gos_options() {
        let listener = listen_tcp("127.0.0.1", 0, false).unwrap();
        let _client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (server, _) = listener.accept().unwrap();
        configure_accepted(&server, true, true);
        assert!(sockopt::socket_keepalive(&server).unwrap());
        assert_eq!(sockopt::tcp_keepidle(&server).unwrap(), KEEP_ALIVE_PERIOD);
        assert_eq!(sockopt::tcp_keepintvl(&server).unwrap(), KEEP_ALIVE_PERIOD);
        assert_eq!(sockopt::tcp_keepcnt(&server).unwrap(), KEEP_ALIVE_COUNT);
        assert!(server.nodelay().unwrap());
        configure_accepted(&server, false, false);
        assert!(!sockopt::socket_keepalive(&server).unwrap());
        assert!(!server.nodelay().unwrap());
    }
}
