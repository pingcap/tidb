// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! A store's network address as a request's route carries it.

use std::borrow::Borrow;
use std::collections::HashSet;
use std::hash::{Hash, Hasher};
use std::ops::Deref;
use std::sync::{LazyLock, Mutex};

/// A store's network address (`host:port`), copied into each route and
/// dispatch of a request. Go copies a string header for it, and so does
/// this: each distinct address is kept once for the life of the process, so
/// routing a request neither allocates (Kubernetes service names take 45 to
/// 60 bytes) nor writes a reference count shared with other threads. A
/// process sees one address per store, and another when a store moves.
///
/// [`Self::new`] looks the address up under a lock: a request copies the one
/// its store's cache entry holds.
#[derive(Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct StoreAddr(&'static str);

static ADDRESSES: LazyLock<Mutex<HashSet<&'static str>>> = LazyLock::new(Mutex::default);

impl StoreAddr {
    #[must_use]
    pub fn new(address: &str) -> Self {
        if address.is_empty() {
            return Self::default();
        }
        let mut known = ADDRESSES.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(known) = known.get(address) {
            return Self(known);
        }
        let address: &'static str = Box::leak(address.into());
        known.insert(address);
        Self(address)
    }

    #[must_use]
    pub fn as_str(&self) -> &'static str {
        self.0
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
    fn an_address_is_kept_once_and_copied_as_a_header() {
        let name = "tikv-0.tikv-peer.a-long-namespace.svc.cluster.local:20160";
        let first = StoreAddr::new(name);
        let second = StoreAddr::from(name.to_owned());
        assert_eq!(first, name);
        assert!(std::ptr::eq(first.as_str(), second.as_str()));
        assert_ne!(first, StoreAddr::new("tikv-1:20160"));
        assert_eq!(std::mem::size_of::<StoreAddr>(), std::mem::size_of::<&str>());
        assert!(StoreAddr::default().is_empty());
        assert_eq!(StoreAddr::new(""), StoreAddr::default());
    }

    #[test]
    fn a_map_keyed_by_addresses_finds_a_str() {
        let mut map = std::collections::HashMap::new();
        map.insert(StoreAddr::new("store-1:20160"), 1);
        assert_eq!(map.get("store-1:20160"), Some(&1));
    }
}
