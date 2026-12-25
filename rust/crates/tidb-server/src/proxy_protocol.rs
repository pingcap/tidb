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

//! The PROXY protocol on client connections, as Go's
//! `github.com/blacktear23/go-proxyprotocol` `NewLazyListener` reads it: a
//! proxy in an allowed network may send a header that names the client, and
//! the server takes that client's address as the connection's.
//!
//! The header is read when the connection's first bytes are, after the
//! server's greeting. Go reads up to 108 bytes and hands what follows the
//! header to the later reads; here the bytes are peeked and only the header
//! is taken off the socket.

use std::io::{self, Read};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

use tidb_session::domain::peer_address::PeerAddress;

use crate::client_socket::ClientSocket;

/// Go `proxyProtocolV1MaxHeaderLen`.
const PROXY_PROTOCOL_V1_MAX_HEADER_LEN: usize = 108;
/// Go `proxyProtocolV2Sig`.
const PROXY_PROTOCOL_V2_SIG: &[u8; 12] = b"\r\n\r\n\0\r\nQUIT\n";
/// Go `proxyProtocolV1Sig`.
const PROXY_PROTOCOL_V1_SIG: &[u8; 5] = b"PROXY";
/// Go `ErrProxyProtocolV1HeaderInvalid`.
const ERR_PROXY_PROTOCOL_V1_HEADER_INVALID: &str = "PROXY Protocol v1 header is invalid";
/// Go `ErrProxyProtocolV2HeaderInvalid`.
const ERR_PROXY_PROTOCOL_V2_HEADER_INVALID: &str = "PROXY Protocol v2 header is invalid";
/// Go `ErrProxyProtocolInvalid`.
const ERR_PROXY_PROTOCOL_INVALID: &str = "Invalid PROXY Protocol Header";
/// Go `ErrHeaderReadTimeout`.
const ERR_HEADER_READ_TIMEOUT: &str = "Header read timeout";

fn invalid_header(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

/// Go `proxyProtocolListener`: which peers may name another client.
#[derive(Clone, Debug)]
pub(crate) struct ProxyProtocolListener {
    /// Go `allowedNets`; `None` is `allowAll`.
    allowed_nets: Option<Vec<(IpAddr, u8)>>,
    fallbackable: bool,
}

impl ProxyProtocolListener {
    /// Go `newListener`: `networks` is `*`, or IP addresses and CIDRs
    /// separated by commas.
    pub(crate) fn new(networks: &str, fallbackable: bool) -> Result<Self, String> {
        let allowed_nets = if networks == "*" {
            None
        } else {
            let parse = |text: &str| {
                let text = text.trim();
                parse_cidr(text).or_else(|| parse_cidr(&format!("{text}/32"))).ok_or_else(|| {
                    format!("invalid CIDR address: {text}/32")
                })
            };
            Some(networks.split(',').map(parse).collect::<Result<Vec<_>, _>>()?)
        };
        Ok(Self { allowed_nets, fallbackable })
    }

    /// Go `checkAllowed`.
    fn check_allowed(&self, peer: &PeerAddress) -> bool {
        let Some(allowed_nets) = &self.allowed_nets else {
            return true;
        };
        let PeerAddress::Tcp(address) = peer else {
            return false;
        };
        let ip = address.ip().to_canonical();
        allowed_nets.iter().any(|(net, bits)| contains(*net, *bits, ip))
    }

    /// Go `proxyProtocolConn.parseHeader` of the first `Read`: takes the
    /// header off `socket` and answers the connection's client address,
    /// which is `peer` when the header names none. Without a header an
    /// allowed peer is refused, unless `proxy-protocol.fallbackable`.
    pub(crate) fn read_client_addr_behind_proxy(
        &self,
        mut socket: &ClientSocket,
        peer: PeerAddress,
    ) -> io::Result<PeerAddress> {
        if !self.check_allowed(&peer) {
            return Ok(peer);
        }
        let mut peeked = [0; PROXY_PROTOCOL_V1_MAX_HEADER_LEN];
        let read = socket.peek(&mut peeked)?;
        let peeked = &peeked[..read];
        if read >= 16 && peeked.starts_with(PROXY_PROTOCOL_V2_SIG) && peeked[12] & 0xf0 == 0x20 {
            let length = 16 + usize::from(u16::from_be_bytes([peeked[14], peeked[15]]));
            let mut header = vec![0; length];
            socket
                .read_exact(&mut header)
                .map_err(|_| invalid_header(ERR_HEADER_READ_TIMEOUT))?;
            return extract_client_ip_v2(&header, peer);
        }
        if peeked.starts_with(PROXY_PROTOCOL_V1_SIG) {
            let end = peeked
                .iter()
                .position(|byte| *byte == b'\n')
                .filter(|end| peeked[end - 1] == b'\r')
                .ok_or_else(|| invalid_header(ERR_PROXY_PROTOCOL_V1_HEADER_INVALID))?;
            let mut header = vec![0; end + 1];
            socket.read_exact(&mut header)?;
            return extract_client_ip_v1(&header, peer);
        }
        if self.fallbackable {
            return Ok(peer);
        }
        Err(invalid_header(ERR_PROXY_PROTOCOL_INVALID))
    }
}

/// The client a header names; a Unix-domain peer stays one (Go
/// `clientConn.isUnixSocket` is the listener's).
fn client_address(peer: PeerAddress, ip: IpAddr, port: u16) -> PeerAddress {
    match peer {
        PeerAddress::Tcp(_) => PeerAddress::Tcp(SocketAddr::new(ip.to_canonical(), port)),
        PeerAddress::Unix => peer,
    }
}

/// Go `extractClientIPV1`.
fn extract_client_ip_v1(header: &[u8], peer: PeerAddress) -> io::Result<PeerAddress> {
    let invalid = || invalid_header(ERR_PROXY_PROTOCOL_V1_HEADER_INVALID);
    let header = std::str::from_utf8(header).map_err(|_| invalid())?;
    let parts: Vec<&str> = header.split(' ').collect();
    let [_, kind, client_ip, _, client_port, _] = parts[..] else {
        return if parts.get(1) == Some(&"UNKNOWN\r\n") { Ok(peer) } else { Err(invalid()) };
    };
    let ip: IpAddr = client_ip.parse().map_err(|_| invalid())?;
    let port: u16 = client_port.parse().ok().filter(|port| *port > 0).ok_or_else(invalid)?;
    match kind {
        "TCP4" | "TCP6" => Ok(client_address(peer, ip, port)),
        "UNKNOWN" => Ok(peer),
        _ => Err(invalid()),
    }
}

/// Go `extraceClientIPV2`. A header too short for the addresses its family
/// needs is invalid (Go reads past it into its buffer).
fn extract_client_ip_v2(header: &[u8], peer: PeerAddress) -> io::Result<PeerAddress> {
    let invalid = || invalid_header(ERR_PROXY_PROTOCOL_V2_HEADER_INVALID);
    let addresses = &header[16..];
    let port = |at: usize| Some(u16::from_be_bytes([*addresses.get(at)?, *addresses.get(at + 1)?]));
    match (header[12] & 0x0f, header[13]) {
        // The PROXY command over TCPv4 and TCPv6.
        (1, 0x11) => {
            let port = port(8).ok_or_else(invalid)?;
            let ip: [u8; 4] = addresses[..4].try_into().map_err(|_| invalid())?;
            Ok(client_address(peer, Ipv4Addr::from(ip).into(), port))
        }
        (1, 0x21) => {
            let port = port(32).ok_or_else(invalid)?;
            let ip: [u8; 16] = addresses[..16].try_into().map_err(|_| invalid())?;
            Ok(client_address(peer, Ipv6Addr::from(ip).into(), port))
        }
        // Another family, or the LOCAL command.
        (0 | 1, _) => Ok(peer),
        _ => Err(invalid()),
    }
}

/// Go `net.ParseCIDR`'s network.
fn parse_cidr(text: &str) -> Option<(IpAddr, u8)> {
    let (ip, bits) = text.split_once('/')?;
    let ip: IpAddr = ip.parse().ok()?;
    let digits = !bits.is_empty() && bits.bytes().all(|byte| byte.is_ascii_digit());
    let bits: u8 = bits.parse().ok().filter(|_| digits)?;
    (bits <= if ip.is_ipv4() { 32 } else { 128 }).then_some((ip, bits))
}

/// Go `IPNet.Contains`.
fn contains(net: IpAddr, bits: u8, ip: IpAddr) -> bool {
    match (net, ip) {
        (IpAddr::V4(net), IpAddr::V4(ip)) => {
            let mask = u32::MAX.checked_shl(32 - u32::from(bits)).unwrap_or(0);
            u32::from(net) & mask == u32::from(ip) & mask
        }
        (IpAddr::V6(net), IpAddr::V6(ip)) => {
            let mask = u128::MAX.checked_shl(128 - u32::from(bits)).unwrap_or(0);
            u128::from(net) & mask == u128::from(ip) & mask
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::net::{TcpListener, TcpStream};

    /// What `networks` answers for a client on 127.0.0.1 that sends `bytes`,
    /// and the bytes left for the MySQL protocol.
    fn serve(networks: &str, fallbackable: bool, bytes: &[u8]) -> Result<(String, Vec<u8>), String> {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        client.write_all(bytes).unwrap();
        client.shutdown(std::net::Shutdown::Write).unwrap();
        let (server, address) = listener.accept().unwrap();
        // The peek must see the whole of what the client sent.
        while server.peek(&mut [0; 256]).unwrap() < bytes.len() {
            std::thread::yield_now();
        }
        let socket = ClientSocket::from(server);
        let answer = ProxyProtocolListener::new(networks, fallbackable)
            .unwrap()
            .read_client_addr_behind_proxy(&socket, address.into())
            .map_err(|error| error.to_string())?;
        let mut rest = Vec::new();
        (&socket).read_to_end(&mut rest).unwrap();
        let host = if answer == PeerAddress::from(address) { "peer".to_owned() } else { answer.remote_addr() };
        Ok((host, rest))
    }

    fn served(host: &str, rest: &[u8]) -> Result<(String, Vec<u8>), String> {
        Ok((host.to_owned(), rest.to_vec()))
    }

    fn v2(command: u8, family: u8, addresses: &[u8]) -> Vec<u8> {
        let mut header = PROXY_PROTOCOL_V2_SIG.to_vec();
        header.extend([0x20 | command, family]);
        header.extend(u16::try_from(addresses.len()).unwrap().to_be_bytes());
        header.extend(addresses);
        header
    }

    /// Go's `TestExtractClientIPV1` and `TestExtractClientIPV2` cases, with
    /// the bytes that follow the header left for the connection.
    #[test]
    fn a_header_names_the_client() {
        let v1 = b"PROXY TCP4 192.168.1.100 192.168.1.50 5678 3306\r\nrest";
        assert_eq!(serve("*", false, v1), served("192.168.1.100:5678", b"rest"));
        assert_eq!(serve("127.0.0.0/8", false, v1), served("192.168.1.100:5678", b"rest"));
        assert_eq!(serve(" 10.0.0.1 ,127.0.0.1", false, v1), served("192.168.1.100:5678", b"rest"));
        let v6 = b"PROXY TCP6 2001:db8::1 2001:db8::2 5678 3306\r\n";
        assert_eq!(serve("*", false, v6), served("[2001:db8::1]:5678", b""));
        assert_eq!(serve("*", false, b"PROXY UNKNOWN\r\nrest"), served("peer", b"rest"));

        let mut v4_addresses = vec![192, 168, 1, 100, 192, 168, 1, 50, 0x16, 0x2e, 0x0c, 0xea];
        let header = v2(1, 0x11, &v4_addresses);
        assert_eq!(serve("*", false, &[&header, &b"rest"[..]].concat()), served("192.168.1.100:5678", b"rest"));
        // TLVs behind the addresses are skipped, past the first read too.
        v4_addresses.extend([7; 150]);
        let header = v2(1, 0x11, &v4_addresses);
        assert_eq!(serve("*", false, &[&header, &b"rest"[..]].concat()), served("192.168.1.100:5678", b"rest"));
        // The LOCAL command keeps the peer.
        assert_eq!(serve("*", false, &v2(0, 0, &[])), served("peer", b""));
    }

    #[test]
    fn a_wrong_header_is_refused() {
        let refused = |message: &str| Err(message.to_owned());
        for header in [
            &b"PROXY TCP4 192.168.1.100 192.168.1.50 5678 3306 \r\n"[..],
            b"PROXY TCP4 nothost 192.168.1.50 5678 3306\r\n",
            b"PROXY TCP4 192.168.1.100 192.168.1.50 0 3306\r\n",
            b"PROXY TCP5 192.168.1.100 192.168.1.50 5678 3306\r\n",
            b"PROXY TCP4 192.168.1.100 192.168.1.50 5678 3306\n",
            b"PROXY without an end",
        ] {
            assert_eq!(serve("*", true, header), refused(ERR_PROXY_PROTOCOL_V1_HEADER_INVALID));
        }
        assert_eq!(serve("*", true, &v2(2, 0x11, &[0; 12])), refused(ERR_PROXY_PROTOCOL_V2_HEADER_INVALID));
        assert_eq!(serve("*", false, b"not a header at all"), refused(ERR_PROXY_PROTOCOL_INVALID));
    }

    #[test]
    fn no_header_falls_back_and_other_networks_are_not_read() {
        assert_eq!(serve("*", true, b"not a header at all"), served("peer", b"not a header at all"));
        let v1 = b"PROXY TCP4 192.168.1.100 192.168.1.50 5678 3306\r\n";
        assert_eq!(serve("10.0.0.0/8", false, v1), served("peer", v1));
        assert!(!ProxyProtocolListener::new("0.0.0.0/0", false).unwrap().check_allowed(&PeerAddress::Unix));
    }

    #[test]
    fn networks_are_addresses_and_cidrs() {
        for networks in ["", "nothost", "10.0.0.0/33", "10.0.0.1,", "10.0.0.0/+8"] {
            assert!(ProxyProtocolListener::new(networks, true).is_err(), "{networks}");
        }
    }
}
