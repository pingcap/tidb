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

//! Go `pkg/infoschema/tables.go`'s `ServerInfo` address rule.

use std::net::{SocketAddr, ToSocketAddrs};

/// Go `net.ResolveTCPAddr("", address)`, which prefers an IPv4 address.
fn resolve_tcp_addr(address: &str) -> Option<SocketAddr> {
    let addrs: Vec<_> = address.to_socket_addrs().ok()?.collect();
    addrs.iter().find(|addr| addr.is_ipv4()).or(addrs.first()).copied()
}

/// Go `ServerInfo.ResolveLoopBackAddr`: when one of a server's two addresses
/// is a loopback or unspecified one, the other's host replaces its host.
pub fn resolve_loop_back_addr(address: &mut String, status_addr: &mut String) {
    let (Some(mut addr), Some(mut status)) = (resolve_tcp_addr(address), resolve_tcp_addr(status_addr)) else {
        return;
    };
    let local = |addr: SocketAddr| addr.ip().is_loopback() || addr.ip().is_unspecified();
    match (local(addr), local(status)) {
        (true, false) => {
            addr.set_ip(status.ip());
            *address = addr.to_string();
        }
        (false, true) => {
            status.set_ip(addr.ip());
            *status_addr = status.to_string();
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    /// Go `TestServerInfoResolveLoopBackAddr`.
    #[test]
    fn test_server_info_resolve_loop_back_addr() {
        for (address, status_addr) in [
            ("127.0.0.1:4000", "192.168.130.22:10080"),
            ("0.0.0.0:4000", "192.168.130.22:10080"),
            ("localhost:4000", "192.168.130.22:10080"),
            ("192.168.130.22:4000", "0.0.0.0:10080"),
            ("192.168.130.22:4000", "127.0.0.1:10080"),
            ("192.168.130.22:4000", "localhost:10080"),
        ] {
            let (mut address, mut status_addr) = (address.to_owned(), status_addr.to_owned());
            super::resolve_loop_back_addr(&mut address, &mut status_addr);
            assert_eq!((&*address, &*status_addr), ("192.168.130.22:4000", "192.168.130.22:10080"));
        }
    }
}
