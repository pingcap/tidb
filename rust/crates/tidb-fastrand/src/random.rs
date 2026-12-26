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

use super::uint32;

/// Returns a pseudo-random `u32` in `[0, n)`.
pub fn uint32_n(n: u32) -> u32 {
    ((u64::from(uint32()) * u64::from(n)) >> 32) as u32
}

/// Returns a pseudo-random `u64` in `[0, n)`.
///
/// Go's unsigned arithmetic makes `n == 0` take the power-of-two mask branch
/// and return the full generated value. `wrapping_sub` preserves that edge.
pub fn uint64_n(n: u64) -> u64 {
    let value = (u64::from(uint32()) << 32) + u64::from(uint32());
    let mask = n.wrapping_sub(1);
    if n & mask == 0 {
        value & mask
    } else {
        value % n
    }
}

#[cfg(test)]
mod tests {
    use super::{uint32_n, uint64_n};

    #[test]
    fn test_rand() {
        assert!(uint32_n(1024) < 1024);
        assert!(uint64_n(1_u64 << 63) < 1_u64 << 63);

        let mut observed = [false; 256];
        for _ in 0..1024 {
            observed[uint32_n(256) as usize] = true;
        }
        assert!(observed.iter().filter(|seen| !**seen).count() < 24);
    }
}
