// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! A store's network address as a request's route carries it.

use std::borrow::Borrow;
use std::hash::{Hash, Hasher};
use std::ops::Deref;

use smallvec::SmallVec;

/// Addresses up to this many bytes are held inline: an IPv4 address and
/// port takes at most 21. The type is then 32 bytes, 8 more than a
/// `String`; it is part of every route, dispatch and plan a request copies,
/// so a larger buffer (Kubernetes service names take 45 to 60) would cost
/// every request more than the allocation it saves for those.
const INLINE: usize = 24;

/// A store's network address (`host:port`), copied into each route and
/// dispatch of a request. Go copies a string header for it; here the bytes
/// are copied inline, so routing a request neither allocates nor writes a
/// reference count shared with other threads. A longer address is held on
/// the heap, as a `String` would.
#[derive(Clone, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct StoreAddr(SmallVec<[u8; INLINE]>);

impl StoreAddr {
    #[must_use]
    pub fn new(address: &str) -> Self {
        Self(SmallVec::from_slice(address.as_bytes()))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        // SAFETY: the bytes are only ever copied whole from a `&str`.
        unsafe { std::str::from_utf8_unchecked(&self.0) }
    }

    pub fn clear(&mut self) {
        self.0.clear();
    }
}

impl Deref for StoreAddr {
    type Target = str;

    fn deref(&self) -> &str {
        self.as_str()
    }
}

impl AsRef<str> for StoreAddr {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl Borrow<str> for StoreAddr {
    fn borrow(&self) -> &str {
        self.as_str()
    }
}

// Hashes as the `str` it borrows as, so a map keyed by addresses can be
// searched with a `&str`.
impl Hash for StoreAddr {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.as_str().hash(state);
    }
}

impl std::fmt::Display for StoreAddr {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl std::fmt::Debug for StoreAddr {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(self.as_str(), formatter)
    }
}

impl From<&str> for StoreAddr {
    fn from(address: &str) -> Self {
        Self::new(address)
    }
}

impl From<&String> for StoreAddr {
    fn from(address: &String) -> Self {
        Self::new(address)
    }
}

impl From<String> for StoreAddr {
    fn from(address: String) -> Self {
        Self::new(&address)
    }
}

impl From<StoreAddr> for String {
    fn from(address: StoreAddr) -> Self {
        address.as_str().to_owned()
    }
}

impl PartialEq<str> for StoreAddr {
    fn eq(&self, other: &str) -> bool {
        self.as_str() == other
    }
}

impl PartialEq<&str> for StoreAddr {
    fn eq(&self, other: &&str) -> bool {
        self.as_str() == *other
    }
}

impl PartialEq<String> for StoreAddr {
    fn eq(&self, other: &String) -> bool {
        self.as_str() == other.as_str()
    }
}

impl PartialEq<StoreAddr> for str {
    fn eq(&self, other: &StoreAddr) -> bool {
        self == other.as_str()
    }
}

impl PartialEq<StoreAddr> for &str {
    fn eq(&self, other: &StoreAddr) -> bool {
        *self == other.as_str()
    }
}

impl PartialEq<StoreAddr> for String {
    fn eq(&self, other: &StoreAddr) -> bool {
        self.as_str() == other.as_str()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn short_addresses_stay_inline_and_long_ones_round_trip() {
        let short = StoreAddr::new("10.0.1.5:20160");
        assert!(!short.0.spilled());
        assert_eq!(short, "10.0.1.5:20160");
        assert!(!StoreAddr::new("255.255.255.255:65535").0.spilled());
        assert_eq!(std::mem::size_of::<StoreAddr>(), 32);
        let long = "x".repeat(INLINE + 1);
        let spilled = StoreAddr::new(&long);
        assert!(spilled.0.spilled());
        assert_eq!(spilled.as_str(), long);
        assert!(StoreAddr::default().is_empty());
    }

    #[test]
    fn a_map_keyed_by_addresses_finds_a_str() {
        let mut map = std::collections::HashMap::new();
        map.insert(StoreAddr::new("store-1:20160"), 1);
        assert_eq!(map.get("store-1:20160"), Some(&1));
    }
}
