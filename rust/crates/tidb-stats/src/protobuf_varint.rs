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

//! What the generated protobuf decoders in tipb read alike: varints, tags,
//! byte fields and unknown fields.

/// Why a decoder stopped.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum WireError {
    /// Go `io.ErrUnexpectedEOF`.
    UnexpectedEof,
    /// Go `ErrIntOverflow…`.
    Overflow,
    /// A wire type the field, or protobuf, does not have.
    InvalidWireType(u8),
}

pub(crate) fn encode_varint(mut value: u64, output: &mut Vec<u8>) {
    while value >= 0x80 {
        output.push((value as u8) | 0x80);
        value >>= 7;
    }
    output.push(value as u8);
}

pub(crate) fn read_varint(input: &[u8], cursor: &mut usize) -> Result<u64, WireError> {
    let mut value = 0_u64;
    // Generated gogoprotobuf checks for shift >= 64 only before each byte.
    // It therefore accepts any terminal tenth byte and lets the u64 shift
    // discard high bits; a continued tenth byte overflows on the next loop.
    for shift in (0..70).step_by(7) {
        let byte = *input.get(*cursor).ok_or(WireError::UnexpectedEof)?;
        *cursor += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok(value);
        }
    }
    Err(WireError::Overflow)
}

/// A length-delimited field's bytes.
pub(crate) fn read_bytes<'a>(input: &'a [u8], cursor: &mut usize) -> Result<&'a [u8], WireError> {
    let length = usize::try_from(read_varint(input, cursor)?).map_err(|_| WireError::Overflow)?;
    let end = cursor.checked_add(length).ok_or(WireError::UnexpectedEof)?;
    let bytes = input.get(*cursor..end).ok_or(WireError::UnexpectedEof)?;
    *cursor = end;
    Ok(bytes)
}

/// A field's number and wire type. The generated decoder converts the number
/// to int32 before it rejects those below one.
pub(crate) fn read_tag(input: &[u8], cursor: &mut usize) -> Result<(i32, u8), WireError> {
    let tag = read_varint(input, cursor)?;
    let field = (tag >> 3) as i32;
    let wire = (tag & 7) as u8;
    if field <= 0 {
        return Err(WireError::InvalidWireType(wire));
    }
    Ok((field, wire))
}

/// A repeated varint field, packed or not.
pub(crate) fn read_repeated_varint(
    wire: u8,
    input: &[u8],
    cursor: &mut usize,
    mut push: impl FnMut(u64),
) -> Result<(), WireError> {
    match wire {
        0 => push(read_varint(input, cursor)?),
        2 => {
            let packed = read_bytes(input, cursor)?;
            let mut at = 0;
            while at < packed.len() {
                push(read_varint(packed, &mut at)?);
            }
        }
        _ => return Err(WireError::InvalidWireType(wire)),
    }
    Ok(())
}

/// Go `skipAnalyze`: passes one unknown field. Groups are balanced by depth
/// only: neither the closing field's number nor those of the nested fields
/// are looked at.
pub(crate) fn skip_field(input: &[u8], cursor: &mut usize, mut wire: u8) -> Result<(), WireError> {
    let mut depth = 0_u32;
    loop {
        let fixed = match wire {
            0 => {
                read_varint(input, cursor)?;
                0
            }
            1 => 8,
            2 => {
                read_bytes(input, cursor)?;
                0
            }
            3 => {
                depth += 1;
                0
            }
            4 => {
                depth = depth.checked_sub(1).ok_or(WireError::InvalidWireType(wire))?;
                0
            }
            5 => 4,
            wire => return Err(WireError::InvalidWireType(wire)),
        };
        *cursor += fixed;
        if *cursor > input.len() {
            return Err(WireError::UnexpectedEof);
        }
        if depth == 0 {
            return Ok(());
        }
        wire = (read_varint(input, cursor)? & 7) as u8;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_tenth_byte_keeps_its_low_bit() {
        for (last, answer) in [(1, Ok(u64::MAX)), (0x7f, Ok(u64::MAX)), (0x80, Err(WireError::Overflow))] {
            let mut input = vec![0xff; 9];
            input.push(last);
            assert_eq!(read_varint(&input, &mut 0), answer);
        }
        assert_eq!(read_varint(&[0x80], &mut 0), Err(WireError::UnexpectedEof));
    }
}
