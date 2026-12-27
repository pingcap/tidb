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
        tidb_goruntime::go_bytes::equal(self.as_bytes(), other.as_bytes())
    }
}
