//! Feature unification for test builds; see `scripts/dev-unify.py`.

#[cfg(test)]
use tidb_jemalloc as _;
