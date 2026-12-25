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

//! Go `tls.Server(conn, config)` over a client's socket, on OpenSSL.
//!
//! OpenSSL never touches the socket: it takes received records from
//! [`Records::received`] and leaves its own in [`Records::outgoing`], and
//! [`TlsConn`] moves both between calls. A goroutine therefore never parks
//! inside an OpenSSL call, whose error queue belongs to the worker thread.

use std::io::{self, IoSlice, Read, Write};

use openssl::ssl::{ErrorCode, Ssl, SslRef, SslStream, SslVersion};

use crate::client_socket::ClientSocket;

/// What one read of the socket takes: a full TLS record and its header.
const RECORD_SIZE: usize = 16 * 1024 + 512;

/// The records on their way between OpenSSL and the socket.
#[derive(Default)]
struct Records {
    received: Vec<u8>,
    taken: usize,
    /// The client closed its side of the socket.
    ended: bool,
    outgoing: Vec<u8>,
}

impl Read for Records {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let pending = &self.received[self.taken..];
        if pending.is_empty() {
            return if self.ended { Ok(0) } else { Err(io::ErrorKind::WouldBlock.into()) };
        }
        let len = pending.len().min(buffer.len());
        buffer[..len].copy_from_slice(&pending[..len]);
        self.taken += len;
        Ok(len)
    }
}

impl Write for Records {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.outgoing.extend_from_slice(buffer);
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// One established server-side TLS connection.
pub(crate) struct TlsConn {
    stream: SslStream<Records>,
    socket: ClientSocket,
}

impl TlsConn {
    /// Runs the handshake to its end, so that its failure is a connection
    /// error and not a malformed MySQL packet later.
    pub(crate) fn accept(ssl: Ssl, socket: ClientSocket) -> io::Result<Self> {
        let stream = SslStream::new(ssl, Records::default())?;
        let mut conn = Self { stream, socket };
        loop {
            let outcome = conn.stream.accept();
            // The last flight, or the alert that says why there is none.
            let sent = conn.send_records();
            match outcome {
                Ok(()) => return sent.map(|()| conn),
                Err(error) if error.code() == ErrorCode::WANT_READ => {
                    sent?;
                    conn.receive(|mut socket, buffer| socket.read(buffer))?;
                }
                Err(error) => return Err(into_io_error(error)),
            }
        }
    }

    pub(crate) fn ssl(&self) -> &SslRef {
        self.stream.ssl()
    }

    pub(crate) fn socket(&self) -> &ClientSocket {
        &self.socket
    }

    /// Go `ConnectionState.Version`.
    pub(crate) fn version(&self) -> Option<u16> {
        match self.ssl().version2()? {
            SslVersion::TLS1_2 => Some(tidb_tls::VERSION_TLS12),
            SslVersion::TLS1_3 => Some(tidb_tls::VERSION_TLS13),
            _ => None,
        }
    }

    /// Go `ConnectionState.CipherSuite`.
    pub(crate) fn cipher_suite(&self) -> Option<u16> {
        self.ssl().current_cipher().map(|cipher| u16::from_be_bytes(cipher.protocol_id()))
    }

    /// Go `ConnectionState.PeerCertificates`, in DER: the leaf first.
    pub(crate) fn peer_certificates(&self) -> Vec<Vec<u8>> {
        let leaf = self.ssl().peer_certificate();
        let chain = self.ssl().peer_cert_chain();
        leaf.as_deref()
            .into_iter()
            .chain(chain.into_iter().flatten())
            .filter_map(|certificate| certificate.to_der().ok())
            .collect()
    }

    /// One read that never waits on the client: `WouldBlock` when the records
    /// it sent so far hold no more plaintext.
    pub(crate) fn read_nonblocking(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.read_with(buffer, |socket, buffer| socket.recv_nonblocking(buffer))
    }

    fn read_with(
        &mut self,
        buffer: &mut [u8],
        mut receive: impl FnMut(&ClientSocket, &mut [u8]) -> io::Result<usize>,
    ) -> io::Result<usize> {
        loop {
            let outcome = self.stream.ssl_read(buffer);
            // A key update asks for an answer.
            self.send_records()?;
            match outcome {
                Ok(read) => return Ok(read),
                Err(error) if error.code() == ErrorCode::ZERO_RETURN => return Ok(0),
                Err(error) if error.code() == ErrorCode::WANT_READ => self.receive(&mut receive)?,
                Err(error) => return Err(into_io_error(error)),
            }
        }
    }

    fn receive(
        &mut self,
        mut read: impl FnMut(&ClientSocket, &mut [u8]) -> io::Result<usize>,
    ) -> io::Result<()> {
        let records = self.stream.get_mut();
        records.received.resize(RECORD_SIZE, 0);
        records.taken = 0;
        let read = read(&self.socket, &mut records.received);
        records.received.truncate(*read.as_ref().unwrap_or(&0));
        records.ended = read? == 0;
        Ok(())
    }

    fn send_records(&mut self) -> io::Result<()> {
        let outgoing = &mut self.stream.get_mut().outgoing;
        if outgoing.is_empty() {
            return Ok(());
        }
        let sent = self.socket.write_all(outgoing);
        outgoing.clear();
        // A large answer does not keep its size for the connection's life.
        outgoing.shrink_to(4 * RECORD_SIZE);
        sent
    }

    fn encrypt(&mut self, mut plaintext: &[u8]) -> io::Result<()> {
        while !plaintext.is_empty() {
            let written = self.stream.ssl_write(plaintext).map_err(into_io_error)?;
            plaintext = &plaintext[written..];
        }
        Ok(())
    }
}

fn into_io_error(error: openssl::ssl::Error) -> io::Error {
    // OpenSSL reports a socket closed without `close_notify` as a protocol
    // error; Go's `Conn.Read` answers `io.ErrUnexpectedEOF`.
    let cut = error.ssl_error().is_none_or(|stack| {
        stack.errors().iter().any(|error| error.reason() == Some("unexpected eof while reading"))
    });
    match error.into_io_error() {
        Ok(error) => error,
        Err(_) if cut => io::ErrorKind::UnexpectedEof.into(),
        Err(error) => io::Error::new(io::ErrorKind::InvalidData, error),
    }
}

impl Read for TlsConn {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.read_with(buffer, |mut socket, buffer| socket.read(buffer))
    }
}

impl Write for TlsConn {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.write_vectored(&[IoSlice::new(buffer)])
    }

    /// All the parts leave in one socket write.
    fn write_vectored(&mut self, buffers: &[IoSlice<'_>]) -> io::Result<usize> {
        for buffer in buffers {
            self.encrypt(buffer)?;
        }
        self.send_records()?;
        Ok(buffers.iter().map(|buffer| buffer.len()).sum())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.socket.flush()
    }
}
