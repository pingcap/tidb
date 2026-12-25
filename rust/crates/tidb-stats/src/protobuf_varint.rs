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

//! The varint of the generated protobuf code in tipb.

/// Why [`read_varint`] stopped.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum VarintError {
    /// Go `io.ErrUnexpectedEOF`.
    UnexpectedEof,
    /// Go `ErrIntOverflow…`.
    Overflow,
}

pub(crate) fn encode_varint(mut value: u64, output: &mut Vec<u8>) {
    while value >= 0x80 {
        output.push((value as u8) | 0x80);
        value >>= 7;
    }
    output.push(value as u8);
}

pub(crate) fn read_varint(input: &[u8], cursor: &mut usize) -> Result<u64, VarintError> {
    let mut value = 0_u64;
    // Generated gogoprotobuf checks for shift >= 64 only before each byte.
    // It therefore accepts any terminal tenth byte and lets the u64 shift
    // discard high bits; a continued tenth byte overflows on the next loop.
    for shift in (0..70).step_by(7) {
        let byte = *input.get(*cursor).ok_or(VarintError::UnexpectedEof)?;
        *cursor += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok(value);
        }
    }
    Err(VarintError::Overflow)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_tenth_byte_keeps_its_low_bit() {
        for (last, answer) in [(1, Ok(u64::MAX)), (0x7f, Ok(u64::MAX)), (0x80, Err(VarintError::Overflow))] {
            let mut input = vec![0xff; 9];
            input.push(last);
            assert_eq!(read_varint(&input, &mut 0), answer);
        }
        assert_eq!(read_varint(&[0x80], &mut 0), Err(VarintError::UnexpectedEof));
    }
}
