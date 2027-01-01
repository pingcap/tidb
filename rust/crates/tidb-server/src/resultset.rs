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

use tidb_mysql::consts::EOFHeader;
use tidb_server_internal_dump::{append_length_encoded_bytes, append_length_encoded_int};



/// Controls the metadata and terminal packets around a text result set.
#[derive(Clone, Debug, PartialEq)]
pub struct ResultSetOptions {
    /// Number of rows affected by the statement that produced this result.
    pub affected_rows: u64,
    /// Statement-generated auto-increment identifier.
    pub last_insert_id: u64,
    /// Statement informational text carried by a deprecated-EOF OK packet.
    pub info: Vec<u8>,
    /// MySQL server status flags for metadata and terminal EOF packets.
    pub status_flags: u16,
    /// Number of warnings emitted with metadata and terminal EOF packets.
    pub warnings: u16,
    /// Whether the peer negotiated `CLIENT_DEPRECATE_EOF`.
    pub deprecate_eof: bool,
    /// Whether the peer negotiated `CLIENT_PROTOCOL_41`.
    pub protocol_41: bool,
    /// Go `clientConn.rsEncoder`: the `@@character_set_results` policy every
    /// column definition and every string cell of this result set is written
    /// through (`initResultEncoder`, refreshed per command).
    ///
    /// The default is Go's `isNull` state -- the variable unset -- which
    /// leaves metadata and data in their column charset.
    pub result_encoder: tidb_format_textrow::result_encoder::ResultEncoder,
}

impl Default for ResultSetOptions {
    fn default() -> Self {
        Self {
            affected_rows: 0,
            last_insert_id: 0,
            info: Vec::new(),
            status_flags: 0,
            warnings: 0,
            deprecate_eof: false,
            protocol_41: true,
            result_encoder: tidb_format_textrow::result_encoder::ResultEncoder::null(),
        }
    }
}

/// Go `writeEOF`: appends the payload of an EOF packet, which is an OK packet
/// under the EOF header for a peer that negotiated `CLIENT_DEPRECATE_EOF`.
pub fn append_eof_packet(payload: &mut Vec<u8>, options: &ResultSetOptions) {
    if options.deprecate_eof {
        append_ok_like(
            payload,
            EOFHeader,
            [options.affected_rows, options.last_insert_id],
            options.protocol_41.then_some([options.status_flags, options.warnings]),
            &options.info,
        );
        return;
    }
    append_eof(payload, options.protocol_41.then_some([options.warnings, options.status_flags]));
}

/// Go `writeEOF`'s payload for a peer without `CLIENT_DEPRECATE_EOF`.
pub(crate) fn append_eof(payload: &mut Vec<u8>, warnings_and_status: Option<[u16; 2]>) {
    payload.push(EOFHeader);
    for word in warnings_and_status.into_iter().flatten() {
        payload.extend_from_slice(&word.to_le_bytes());
    }
}

/// Go `writeOkWith`'s payload.
pub fn append_ok_like(
    payload: &mut Vec<u8>,
    header: u8,
    counts: [u64; 2],
    status_and_warnings: Option<[u16; 2]>,
    info: &[u8],
) {
    payload.push(header);
    for count in counts {
        append_length_encoded_int(payload, count);
    }
    for word in status_and_warnings.into_iter().flatten() {
        payload.extend_from_slice(&word.to_le_bytes());
    }
    if !info.is_empty() {
        append_length_encoded_bytes(payload, Some(info));
    }
}
