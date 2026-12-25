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

//! What Go reads from a generated protobuf struct by reflection and prost's
//! structs do not keep: the known field numbers of a message
//! (`metautil.detectUnknownProtobufFields`) and its text
//! (`proto.CompactTextString`).

use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::LazyLock;

use prost::encoding::{decode_key, decode_varint, WireType};
use prost::Message;

#[derive(Clone, PartialEq, Message)]
struct FileDescriptorSet {
    #[prost(message, repeated, tag = "1")]
    file: Vec<FileDescriptor>,
}

#[derive(Clone, PartialEq, Message)]
struct FileDescriptor {
    #[prost(string, optional, tag = "2")]
    package: Option<String>,
    #[prost(message, repeated, tag = "4")]
    message_type: Vec<MessageDescriptor>,
    #[prost(message, repeated, tag = "5")]
    enum_type: Vec<EnumDescriptor>,
}

#[derive(Clone, PartialEq, Message)]
struct MessageDescriptor {
    #[prost(string, optional, tag = "1")]
    name: Option<String>,
    #[prost(message, repeated, tag = "2")]
    field: Vec<Field>,
    #[prost(message, repeated, tag = "3")]
    nested_type: Vec<MessageDescriptor>,
    #[prost(message, repeated, tag = "4")]
    enum_type: Vec<EnumDescriptor>,
}

#[derive(Clone, PartialEq, Message)]
struct Field {
    #[prost(string, optional, tag = "1")]
    name: Option<String>,
    #[prost(int32, optional, tag = "3")]
    number: Option<i32>,
    #[prost(int32, optional, tag = "5")]
    r#type: Option<i32>,
    #[prost(string, optional, tag = "6")]
    type_name: Option<String>,
}

#[derive(Clone, PartialEq, Message)]
struct EnumDescriptor {
    #[prost(string, optional, tag = "1")]
    name: Option<String>,
    #[prost(message, repeated, tag = "2")]
    value: Vec<EnumValue>,
}

#[derive(Clone, PartialEq, Message)]
struct EnumValue {
    #[prost(string, optional, tag = "1")]
    name: Option<String>,
    #[prost(int32, optional, tag = "2")]
    number: Option<i32>,
}

/// `FieldDescriptorProto.Type`'s members that are read apart.
const TYPE_BOOL: i32 = 8;
const TYPE_STRING: i32 = 9;
const TYPE_MESSAGE: i32 = 11;
const TYPE_BYTES: i32 = 12;
const TYPE_ENUM: i32 = 14;

/// The kvproto messages and enums by full name (`.backup.BackupMeta`).
#[derive(Default)]
struct Types {
    messages: HashMap<String, Vec<Field>>,
    enums: HashMap<String, Vec<EnumValue>>,
}

impl Types {
    fn add_enums(&mut self, scope: &str, enums: Vec<EnumDescriptor>) {
        for e in enums {
            self.enums.insert(format!("{scope}.{}", e.name()), e.value);
        }
    }

    fn add_message(&mut self, scope: &str, message: MessageDescriptor) {
        let name = format!("{scope}.{}", message.name());
        self.add_enums(&name, message.enum_type);
        for nested in message.nested_type {
            self.add_message(&name, nested);
        }
        self.messages.insert(name, message.field);
    }
}

static TYPES: LazyLock<Types> = LazyLock::new(|| {
    let set = FileDescriptorSet::decode(tikv_client::proto::FILE_DESCRIPTOR_SET).expect("the kvproto descriptors");
    let mut types = Types::default();
    for file in set.file {
        let scope = match file.package() {
            "" => String::new(),
            package => format!(".{package}"),
        };
        types.add_enums(&scope, file.enum_type);
        for message in file.message_type {
            types.add_message(&scope, message);
        }
    }
    types
});

/// One field's value on the wire.
enum Payload<'a> {
    Number(u64),
    Bytes(&'a [u8]),
}

fn take<'a>(data: &mut &'a [u8], n: usize) -> Result<&'a [u8], String> {
    if n > data.len() {
        return Err("unexpected EOF".to_owned());
    }
    let (head, rest) = data.split_at(n);
    *data = rest;
    Ok(head)
}

/// Go `consumeProtobufFieldValue`.
fn consume_protobuf_field_value<'a>(data: &mut &'a [u8], number: u32, wire: WireType) -> Result<Payload<'a>, String> {
    Ok(match wire {
        WireType::Varint => Payload::Number(decode_varint(data).map_err(|e| e.to_string())?),
        WireType::ThirtyTwoBit => {
            Payload::Number(u64::from(u32::from_le_bytes(take(data, 4)?.try_into().expect("four bytes"))))
        }
        WireType::SixtyFourBit => Payload::Number(u64::from_le_bytes(take(data, 8)?.try_into().expect("eight bytes"))),
        WireType::LengthDelimited => {
            let len = decode_varint(data).map_err(|e| e.to_string())?;
            Payload::Bytes(take(data, usize::try_from(len).map_err(|_| "unexpected EOF")?)?)
        }
        WireType::StartGroup => loop {
            let (inner, wire) = decode_key(data).map_err(|e| e.to_string())?;
            if wire == WireType::EndGroup {
                if inner != number {
                    return Err("mismatching end group marker".to_owned());
                }
                return Ok(Payload::Bytes(&[]));
            }
            consume_protobuf_field_value(data, inner, wire)?;
        },
        WireType::EndGroup => return Err("unexpected end-group wire type in backupmeta".to_owned()),
    })
}

/// Go `detectUnknownProtobufFields`: whether `data`, an encoded `message`
/// (`.package.Name`), holds a field that the message does not declare.
///
/// # Errors
/// `data` is not a protobuf message.
pub fn detect_unknown_protobuf_fields(mut data: &[u8], message: &str) -> Result<bool, String> {
    let fields = &TYPES.messages[message];
    while !data.is_empty() {
        let (number, wire) = decode_key(&mut data).map_err(|e| e.to_string())?;
        let payload = consume_protobuf_field_value(&mut data, number, wire)?;
        let Some(field) = fields.iter().find(|f| f.number() as u32 == number) else {
            return Ok(true);
        };
        if let (TYPE_MESSAGE, WireType::LengthDelimited, Payload::Bytes(payload)) = (field.r#type(), wire, payload) {
            if detect_unknown_protobuf_fields(payload, field.type_name())? {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// Go `proto.CompactTextString` of `value`, a `message` (`.package.Name`):
/// its set fields in the order of their declaration.
#[must_use]
pub fn compact_text_string(value: &impl Message, message: &str) -> String {
    let mut out = String::new();
    write_message(&mut out, &value.encode_to_vec(), message);
    out
}

fn write_message(out: &mut String, data: &[u8], message: &str) {
    let mut values: Vec<(u32, Payload<'_>)> = Vec::new();
    let mut rest = data;
    while !rest.is_empty() {
        let Ok((number, wire)) = decode_key(&mut rest) else { break };
        let Ok(payload) = consume_protobuf_field_value(&mut rest, number, wire) else { break };
        values.push((number, payload));
    }
    for field in &TYPES.messages[message] {
        for (_, payload) in values.iter().filter(|(number, _)| *number == field.number() as u32) {
            match payload {
                Payload::Bytes(data) if field.r#type() == TYPE_MESSAGE => {
                    let _ = write!(out, "{}:<", field.name());
                    write_message(out, data, field.type_name());
                    out.push_str("> ");
                }
                Payload::Bytes(data) if matches!(field.r#type(), TYPE_STRING | TYPE_BYTES) => {
                    let _ = write!(out, "{}:", field.name());
                    write_string(out, data);
                    out.push(' ');
                }
                // A packed list of numbers.
                Payload::Bytes(mut data) => {
                    while let Ok(n) = decode_varint(&mut data) {
                        write_number(out, field, n);
                    }
                }
                Payload::Number(n) => write_number(out, field, *n),
            }
        }
    }
}

fn write_number(out: &mut String, field: &Field, n: u64) {
    let _ = match field.r#type() {
        TYPE_BOOL => write!(out, "{}:{} ", field.name(), n != 0),
        TYPE_ENUM => match TYPES.enums[field.type_name()].iter().find(|v| i64::from(v.number()) == n as i64) {
            Some(value) => write!(out, "{}:{} ", field.name(), value.name()),
            None => write!(out, "{}:{} ", field.name(), n as i64),
        },
        // int64 and int32.
        3 | 5 => write!(out, "{}:{} ", field.name(), n as i64),
        _ => write!(out, "{}:{n} ", field.name()),
    };
}

/// Go `writeString`: C-style escapes, octal for the bytes that do not print.
fn write_string(out: &mut String, s: &[u8]) {
    out.push('"');
    for &c in s {
        match c {
            b'\n' => out.push_str("\\n"),
            b'\r' => out.push_str("\\r"),
            b'\t' => out.push_str("\\t"),
            b'"' => out.push_str("\\\""),
            b'\\' => out.push_str("\\\\"),
            0x20..=0x7e => out.push(char::from(c)),
            _ => {
                let _ = write!(out, "\\{c:03o}");
            }
        }
    }
    out.push('"');
}

#[cfg(test)]
mod tests {
    use tidb_proto::{backup, errorpb, metapb};

    use super::*;

    /// The texts Go's `(*errorpb.Error).String()` prints for these errors.
    #[test]
    fn compact_text_is_gos() {
        let text = |e: &errorpb::Error| compact_text_string(e, ".errorpb.Error");
        let not_leader = errorpb::Error {
            message: "peer \"1\"\n".into(),
            not_leader: Some(errorpb::NotLeader {
                region_id: 4,
                leader: Some(metapb::Peer {
                    id: 5,
                    store_id: 6,
                    role: metapb::PeerRole::Learner as i32,
                    ..Default::default()
                }),
            }),
            ..Default::default()
        };
        assert_eq!(
            text(&not_leader),
            "message:\"peer \\\"1\\\"\\n\" not_leader:<region_id:4 leader:<id:5 store_id:6 role:Learner > > "
        );
        let key_not_in_region = errorpb::Error {
            key_not_in_region: Some(errorpb::KeyNotInRegion {
                key: b"t\x80\x00'\xc3\xa9".to_vec(),
                region_id: 4,
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(text(&key_not_in_region), "key_not_in_region:<key:\"t\\200\\000'\\303\\251\" region_id:4 > ");
        let epoch = errorpb::Error {
            stale_command: Some(errorpb::StaleCommand::default()),
            epoch_not_match: Some(errorpb::EpochNotMatch {
                current_regions: vec![metapb::Region {
                    id: 1,
                    region_epoch: Some(metapb::RegionEpoch { conf_ver: 1, version: 0 }),
                    peers: vec![metapb::Peer { id: 2, is_witness: true, ..Default::default() }],
                    ..Default::default()
                }],
            }),
            ..Default::default()
        };
        assert_eq!(
            text(&epoch),
            "epoch_not_match:<current_regions:<id:1 region_epoch:<conf_ver:1 > peers:<id:2 is_witness:true > > > stale_command:<> "
        );
    }

    /// Go `TestCheckBackupMetaCompatibility`'s scan: a field nobody declared,
    /// at the top or inside a file entry, is found.
    #[test]
    fn unknown_fields_are_found_at_any_depth() {
        const META: &str = ".backup.BackupMeta";
        let file = backup::File { name: "a.sst".into(), total_kvs: 3, ..Default::default() };
        let mut known = backup::BackupMeta { cluster_id: 7, files: vec![file.clone()], ..Default::default() }.encode_to_vec();
        assert_eq!(detect_unknown_protobuf_fields(&known, META), Ok(false));
        // Field 4000, a varint.
        let unknown = [0x80, 0xfa, 0x01, 0x01];
        let mut nested = file.encode_to_vec();
        nested.extend(unknown);
        // `files` is field 4 of BackupMeta.
        let mut in_file = known.clone();
        in_file.extend([4 << 3 | 2, nested.len() as u8]);
        in_file.extend(&nested);
        assert_eq!(detect_unknown_protobuf_fields(&in_file, META), Ok(true));
        known.extend(unknown);
        assert_eq!(detect_unknown_protobuf_fields(&known, META), Ok(true));
        assert!(detect_unknown_protobuf_fields(&known[..known.len() - 1], META).is_err());
    }
}
