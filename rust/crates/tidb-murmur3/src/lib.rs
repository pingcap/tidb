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

//! Native owner of `github.com/twmb/murmur3`: `Sum32`, which TiDB partitions
//! rows with, and the x64 128-bit hash statistics and index checks use.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

/// `github.com/twmb/murmur3.Sum32`: MurmurHash3 x86 32-bit with seed 0.
///
/// The executor's shuffle and the MPP exchange partition rows with it, and the
/// assignment must agree with Go bit for bit -- a different hash silently
/// reshuffles which worker a row lands on.
#[must_use]
pub fn sum32(data: &[u8]) -> u32 {
    const C1: u32 = 0xcc9e_2d51;
    const C2: u32 = 0x1b87_3593;

    let mut h1: u32 = 0;
    let mut blocks = data.chunks_exact(4);
    for block in &mut blocks {
        let mut k1 = u32::from_le_bytes([block[0], block[1], block[2], block[3]]);
        k1 = k1.wrapping_mul(C1).rotate_left(15).wrapping_mul(C2);
        h1 ^= k1;
        h1 = h1.rotate_left(13).wrapping_mul(5).wrapping_add(0xe654_6b64);
    }

    let tail = blocks.remainder();
    let mut k1: u32 = 0;
    if tail.len() >= 3 {
        k1 ^= u32::from(tail[2]) << 16;
    }
    if tail.len() >= 2 {
        k1 ^= u32::from(tail[1]) << 8;
    }
    if !tail.is_empty() {
        k1 ^= u32::from(tail[0]);
        k1 = k1.wrapping_mul(C1).rotate_left(15).wrapping_mul(C2);
        h1 ^= k1;
    }

    h1 ^= data.len() as u32;
    // fmix32
    h1 ^= h1 >> 16;
    h1 = h1.wrapping_mul(0x85eb_ca6b);
    h1 ^= h1 >> 13;
    h1 = h1.wrapping_mul(0xc2b2_ae35);
    h1 ^= h1 >> 16;
    h1
}

const MURMUR_C1: u64 = 0x87c3_7b91_1142_53d5;
const MURMUR_C2: u64 = 0x4cf5_ad43_2745_937f;

/// `murmur3.Sum128`: MurmurHash3 x64 128-bit with seed 0.
#[must_use]
pub fn sum128(data: &[u8]) -> Hash128 {
    let (blocks, tail) = data.as_chunks::<16>();
    Hash128::default().mix_blocks(blocks).finish(tail, data.len() as u64)
}

/// `murmur3.Sum64`: the first half of [`sum128`].
#[must_use]
pub fn sum64(data: &[u8]) -> u64 {
    sum128(data).h1
}

/// The 128-bit hash pair returned by Go's `murmur3.Sum128`.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Hash128 {
    /// First hash lane used by the source bucket formula.
    pub h1: u64,
    /// Second hash lane used as the row stride.
    pub h2: u64,
}

impl Hash128 {
    fn mix_blocks(self, blocks: &[[u8; 16]]) -> Self {
        const FIRST_LANE_ADD: u64 = 0x52dc_e729;
        const SECOND_LANE_ADD: u64 = 0x3849_5ab5;
        let Self { mut h1, mut h2 } = self;

        for block in blocks {
            let k1 = u64::from_le_bytes(block[..8].try_into().expect("eight-byte block"));
            let k2 = u64::from_le_bytes(block[8..].try_into().expect("eight-byte block"));
            let k1 = mix_k1(k1);
            h1 ^= k1;
            h1 = h1.rotate_left(27).wrapping_add(h2);
            h1 = h1.wrapping_mul(5);

            let k2 = mix_k2(k2);
            h2 ^= k2;
            h2 = h2.rotate_left(31).wrapping_add(h1);
            // Fold the first lane's addition into the second lane's bias.
            // Both lanes have the same values at the end of each block.
            h2 = h2.wrapping_mul(5).wrapping_add(SECOND_LANE_ADD + 5 * FIRST_LANE_ADD);
            h1 = h1.wrapping_add(FIRST_LANE_ADD);
        }
        Self { h1, h2 }
    }

    fn finish(self, tail: &[u8], byte_count: u64) -> Self {
        let Self { mut h1, mut h2 } = self;
        if !tail.is_empty() {
            let mut padded = [0; 16];
            padded[..tail.len()].copy_from_slice(tail);
            h1 ^= mix_k1(u64::from_le_bytes(padded[..8].try_into().unwrap()));
            if tail.len() > 8 {
                h2 ^= mix_k2(u64::from_le_bytes(padded[8..].try_into().unwrap()));
            }
        }

        h1 ^= byte_count;
        h2 ^= byte_count;
        h1 = h1.wrapping_add(h2);
        h2 = h2.wrapping_add(h1);
        h1 = fmix64(h1);
        h2 = fmix64(h2);
        h1 = h1.wrapping_add(h2);
        h2 = h2.wrapping_add(h1);
        Self { h1, h2 }
    }
}

/// Incremental zero-seed Murmur3 x64-128, as in Go's `murmur3.New128`.
#[derive(Default)]
pub struct Hasher128 {
    lanes: Hash128,
    pending: [u8; 16],
    byte_count: u64,
}

impl Hasher128 {
    /// Adds bytes to the same stream without padding this fragment.
    #[inline]
    pub fn write(&mut self, mut bytes: &[u8]) {
        let filled = (self.byte_count & 15) as usize;
        self.byte_count = self.byte_count.wrapping_add(bytes.len() as u64);
        if filled != 0 {
            let copied = bytes.len().min(16 - filled);
            self.pending[filled..filled + copied].copy_from_slice(&bytes[..copied]);
            if filled + copied < 16 {
                return;
            }
            self.lanes = self.lanes.mix_blocks(std::slice::from_ref(&self.pending));
            bytes = &bytes[copied..];
        }
        let (blocks, tail) = bytes.as_chunks::<16>();
        self.lanes = self.lanes.mix_blocks(blocks);
        self.pending[..tail.len()].copy_from_slice(tail);
    }

    /// Produces the same two lanes as hashing the concatenation.
    #[must_use]
    #[inline]
    pub fn finish(self) -> Hash128 {
        self.lanes.finish(&self.pending[..(self.byte_count & 15) as usize], self.byte_count)
    }
}

fn mix_k1(mut value: u64) -> u64 {
    value = value.wrapping_mul(MURMUR_C1);
    value = value.rotate_left(31);
    value.wrapping_mul(MURMUR_C2)
}

fn mix_k2(mut value: u64) -> u64 {
    value = value.wrapping_mul(MURMUR_C2);
    value = value.rotate_left(33);
    value.wrapping_mul(MURMUR_C1)
}

fn fmix64(mut value: u64) -> u64 {
    value ^= value >> 33;
    value = value.wrapping_mul(0xff51_afd7_ed55_8ccd);
    value ^= value >> 33;
    value = value.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    value ^ (value >> 33)
}

#[cfg(test)]
mod tests {
    use super::{sum128, sum32, Hash128, Hasher128};

    /// Published MurmurHash3 x86_32 (seed 0) reference vectors, which is what
    /// `github.com/twmb/murmur3.Sum32` computes.
    #[test]
    fn murmur3_matches_reference_vectors() {
        assert_eq!(sum32(b""), 0x0000_0000);
        assert_eq!(sum32(b"a"), 0x3c25_69b2);
        assert_eq!(sum32(b"abc"), 0xb3dd_93fa);
        assert_eq!(sum32(b"abcd"), 0x43ed_676a);
        assert_eq!(sum32(b"hello"), 0x248b_fa47);
        assert_eq!(sum32(b"hello, world"), 0x149b_bb7f);
        assert_eq!(
            sum32(b"The quick brown fox jumps over the lazy dog"),
            0x2e4f_f723
        );
    }

    /// The tail switch has a case per remaining byte; a length sweep proves
    /// none of them was dropped or duplicated.
    #[test]
    fn murmur3_tail_lengths_are_all_distinct() {
        let data = b"0123456789abcdef";
        let hashes: Vec<u32> = (0..=data.len())
            .map(|n| sum32(&data[..n]))
            .collect();
        let mut sorted = hashes.clone();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(sorted.len(), hashes.len());
    }

    #[test]
    fn murmur3_hash_vectors_match_go_sum128() {
        assert_eq!(sum128(b""), Hash128 { h1: 0, h2: 0 });
        assert_eq!(
            sum128(b"foo"),
            Hash128 {
                h1: 0xe271_8657_01f5_4561,
                h2: 0x7eaf_87e4_2bba_7d87,
            }
        );
        assert_eq!(
            sum128(b"hello"),
            Hash128 {
                h1: 0xcbd8_a7b3_41bd_9b02,
                h2: 0x5b1e_906a_48ae_1d19,
            }
        );
        assert_eq!(
            sum128(&[0x08, 0x00]),
            Hash128 {
                h1: 0x14ba_c8a2_2eeb_28fe,
                h2: 0x04a9_c79e_11a3_63d1,
            }
        );
        assert_eq!(
            sum128(&[0x08, 0x5e]),
            Hash128 {
                h1: 0xd71c_3eda_ab65_eefd,
                h2: 0x8081_7e8a_ab48_56b6,
            }
        );
    }

    #[test]
    fn murmur3_streaming_matches_each_split_and_tail_length() {
        let bytes: Vec<_> = (0..97).map(|n| (n * 41 + 9) as u8).collect();
        for end in 0..=bytes.len() {
            let expected = sum128(&bytes[..end]);
            for first in 0..=end {
                for second in first..=end {
                    let mut hash = Hasher128::default();
                    hash.write(&bytes[..first]);
                    hash.write(&bytes[first..second]);
                    hash.write(&bytes[second..end]);
                    assert_eq!(hash.finish(), expected, "split {first}/{second}/{end}");
                }
            }
        }
    }
}
