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

#![allow(missing_docs)]

use tidb_server::resultset::{
    append_eof_packet, encode_ok_packet, OkPacket, ResultSetOptions,
};

fn eof(options: ResultSetOptions) -> Vec<u8> {
    let mut packet = Vec::new();
    append_eof_packet(&mut packet, &options);
    packet
}

#[test]
fn test_ok_eof() {
    let ok = encode_ok_packet(&OkPacket {
        status_flags: 2,
        protocol_41: true,
        ..OkPacket::default()
    });
    assert_eq!(ok, vec![0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00]);

    let eof_as_ok = eof(ResultSetOptions {
        status_flags: 2,
        deprecate_eof: true,
        protocol_41: true,
        ..ResultSetOptions::default()
    });
    assert_eq!(eof_as_ok, vec![0xfe, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00]);

    let legacy_eof = eof(ResultSetOptions {
        status_flags: 2,
        deprecate_eof: false,
        protocol_41: true,
        ..ResultSetOptions::default()
    });
    assert_eq!(legacy_eof, vec![0xfe, 0x00, 0x00, 0x02, 0x00]);
}

#[test]
fn test_ok_info_is_length_encoded() {
    let packet = encode_ok_packet(&OkPacket {
        info: b"done".to_vec(),
        protocol_41: true,
        ..OkPacket::default()
    });
    assert_eq!(
        packet,
        vec![0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x04, b'd', b'o', b'n', b'e']
    );
}

#[test]
fn deprecate_eof_preserves_statement_output_like_go_write_eof() {
    let packet = eof(ResultSetOptions {
        affected_rows: 7,
        last_insert_id: 9,
        status_flags: 2,
        deprecate_eof: true,
        info: b"done".to_vec(),
        ..ResultSetOptions::default()
    });
    assert_eq!(
        packet,
        vec![0xfe, 7, 9, 2, 0, 0, 0, 4, b'd', b'o', b'n', b'e']
    );

    let legacy = eof(ResultSetOptions {
        affected_rows: 7,
        last_insert_id: 9,
        status_flags: 2,
        deprecate_eof: false,
        info: b"done".to_vec(),
        ..ResultSetOptions::default()
    });
    assert_eq!(legacy, vec![0xfe, 0, 0, 2, 0]);
}
