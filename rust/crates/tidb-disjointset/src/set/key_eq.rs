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

//! Exact key comparison with a fast path for borrowed strings.

pub(super) fn keys_equal<T: Eq>(left: &T, right: &T) -> bool {
    left.key_eq(right)
}

trait KeyEq: Eq {
    fn key_eq(&self, other: &Self) -> bool;
}

impl<T: Eq> KeyEq for T {
    #[inline]
    default fn key_eq(&self, other: &Self) -> bool {
        self == other
    }
}

impl KeyEq for &str {
    #[inline]
    fn key_eq(&self, other: &Self) -> bool {
        if self.len() != other.len() {
            return false;
        }
        if self.as_ptr() == other.as_ptr() {
            return true;
        }
        if self.len() < 1024 {
            return self == other;
        }
        equal_long_bytes(self.as_bytes(), other.as_bytes())
    }
}

#[inline(never)] // the long case of a short inlined check
fn equal_long_bytes(left: &[u8], right: &[u8]) -> bool {
    // Compare a block at a time so the compiler can vectorize the reduction.
    let (left_blocks, left_tail) = left.as_chunks::<256>();
    let (right_blocks, right_tail) = right.as_chunks::<256>();
    for (a, b) in left_blocks.iter().zip(right_blocks) {
        let mut diff = 0u128;
        for (x, y) in a.as_chunks::<16>().0.iter().zip(b.as_chunks::<16>().0) {
            diff |= u128::from_ne_bytes(*x) ^ u128::from_ne_bytes(*y);
        }
        if diff != 0 {
            return false;
        }
    }
    left_tail == right_tail
}
