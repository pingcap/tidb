//! Reusable, in-process UniStore substrate.
//!
//! This crate is intentionally independent of `tikv-client`: client modules,
//! integration tests, and future mock-server adapters can all depend on the
//! same MVCC model without introducing a dependency cycle. Its behavioral
//! source is client-go's `internal/mockstore/mocktikv` storage layer. TiDB's
//! separately maintained `pkg/store/mockstore/unistore` server is not claimed
//! by this native crate boundary.

// Tests run on jemalloc, as TiDB's binaries do.
#[cfg(test)]
#[global_allocator]
static GLOBAL_ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

mod deadlock;
mod mock;

pub use deadlock::{DeadlockDetector, DeadlockError};
pub use mock::{
    delete_mutation, put_mutation, LockRecord, MockEngine, MockError, MvccInfo, Pair, WriteRecord,
    WriteType,
};
