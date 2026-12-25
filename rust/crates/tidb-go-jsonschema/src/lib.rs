//! Go `github.com/qri-io/jsonschema` v0.2.1, the JSON Schema draft 2019-09
//! validator behind `JSON_SCHEMA_VALID`.
//!
//! The library departs from the standard in many small ways (it checks no
//! meta schema, knows neither `definitions` nor `minContains: 0`, reads every
//! number as a double), so its keywords are ported one by one. Only the
//! verdict is computed: the text of a validation error is never shown.
//!
//! Three things differ from Go on purpose:
//! - Go keeps schemas with an `$id` in a process-wide registry and marks a
//!   schema registered for good, so an answer can depend on earlier
//!   statements and rows. Here only fetched documents outlive a validation,
//!   and only within their [`JsonSchema`].
//! - A `$ref` that leads back to itself on the same value ends the Go process
//!   with a stack overflow. Here it is an error.
//! - Go visits object members in random order, which decides only which of
//!   several errors is reported.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

mod format;
mod mail;
mod reference;
mod schema;
#[cfg(test)]
mod tests;
mod validate;

use std::sync::Arc;

use serde_json::Value as Json;

use reference::{FetchedSchemas, References};
use schema::Schema;

/// Why Go's `json.Unmarshal` into a `jsonschema.Schema` failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ParseError {
    /// Go `*json.UnmarshalTypeError`: the document is no schema at all.
    Type(String),
    /// A keyword with a value it cannot hold.
    Keyword(String),
}

impl std::fmt::Display for ParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (Self::Type(text) | Self::Keyword(text)) = self;
        f.write_str(text)
    }
}

/// The text of the Go runtime panic a schema causes while it validates.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RuntimeError(pub String);

/// A parsed schema document.
#[derive(Debug)]
pub struct JsonSchema {
    root: Arc<Schema>,
    /// Whether validation has to know the document's schemas by name: it has
    /// references, or a member whose registration panics in Go.
    has_references: bool,
    fetched: FetchedSchemas,
}

impl JsonSchema {
    /// Go `Schema.UnmarshalJSON`.
    pub fn parse(document: &Json) -> Result<Self, ParseError> {
        let root = Arc::new(Schema::parse(document)?);
        Ok(Self {
            has_references: root.has_references(),
            root,
            fetched: FetchedSchemas::default(),
        })
    }

    /// Go `Schema.ValidateBytes`: whether the document satisfies the schema.
    /// External references are fetched here, when validation reaches them.
    pub fn is_valid(&self, document: &Json) -> Result<bool, RuntimeError> {
        let references = self.has_references.then(|| References::new(&self.fetched));
        validate::is_valid(&self.root, references.as_ref(), document)
    }
}
