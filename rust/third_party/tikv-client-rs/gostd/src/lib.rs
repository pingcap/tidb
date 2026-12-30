// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! The parts of Go's standard library whose exact answers client-go and TiDB
//! rely on, one implementation for both: a module is a Go package.

#![deny(unsafe_code)]

// The tests run on the allocator of the programs.
#[cfg(test)]
#[global_allocator]
static ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

pub mod base64;
pub mod context;
pub mod filepath;
pub mod json;
pub mod json_fields;
pub mod strconv;
// Reads the CPU's clock counters.
#[allow(unsafe_code)]
pub mod time;
pub mod toml_form;
pub mod url;
pub mod utf8;
