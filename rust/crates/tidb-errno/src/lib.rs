// Copyright 2026 PingCAP, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");

//! TiDB-extended error authority.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

pub mod errcode;
pub mod errname;
pub mod infoschema;

pub use errname::{entry_by_code, message_by_code, CATALOG};
