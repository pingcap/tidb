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

//! `github.com/google/uuid` as `mem_store.go` and `client.go` use it.

/// Go `hex.EncodeToString(uuid.New()[:])`: a random version-4 UUID as 32
/// lowercase hex digits.
pub fn new_uuid_hex() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shape_and_uniqueness() {
        let first = new_uuid_hex();
        assert_eq!(first.len(), 32);
        assert!(first
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()));
        // Version 4 and the RFC 4122 variant land in the hex text at these
        // offsets, exactly as `uuid.New()` would render them.
        assert_eq!(&first[12..13], "4");
        assert!(matches!(&first[16..17], "8" | "9" | "a" | "b"));
        assert_ne!(first, new_uuid_hex());
    }
}
