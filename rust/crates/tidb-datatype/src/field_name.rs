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

//! Source-shaped field-name authority from `pkg/types/field_name.go`.
use smol_str::SmolStr;

/// The string returned by Go's `(*FieldName).String` for a hidden field.
pub const EMPTY_NAME: &str = "EMPTY_NAME";

/// A source-shaped case-insensitive identifier (`ast.CIStr`).
///
/// Go preserves both the spelling supplied by the caller (`O`) and the
/// normalized lookup spelling (`L`). Metadata adapters must not reconstruct
/// one spelling from the other because aliases truncate them independently.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct IdentifierMetadata {
    /// Original/display spelling (`CIStr.O`).
    pub original: SmolStr,
    /// Normalized lookup spelling (`CIStr.L`).
    pub lower: SmolStr,
}

impl IdentifierMetadata {
    /// Go `CIStr.MemoryUsage` (`ast/model.go:326`): two string headers plus
    /// both spellings.
    #[must_use]
    pub fn memory_usage(&self) -> i64 {
        const SIZE_OF_STRING: i64 = 16;
        SIZE_OF_STRING * 2 + (self.original.len() + self.lower.len()) as i64
    }

    /// Creates the ordinary `ast.NewCIStr` shape for ASCII SQL identifiers.
    ///
    /// Call [`Self::from_parts`] at an AST boundary that already has Go's
    /// one-rune-at-a-time Unicode `strings.ToLower` result. As Go's string
    /// headers do, an already-lowercase spelling shares one buffer for both.
    #[must_use]
    pub fn new(original: &str) -> Self {
        Self::from_original(SmolStr::new(original))
    }

    /// [`Self::new`] over a spelling already held as a [`SmolStr`].
    #[must_use]
    pub fn from_original(original: SmolStr) -> Self {
        let lower = match tidb_hack::go_to_lower_cow(&original) {
            std::borrow::Cow::Borrowed(_) => original.clone(),
            std::borrow::Cow::Owned(lower) => SmolStr::from(lower),
        };
        Self { original, lower }
    }

    /// Preserves an already-supplied `O`/`L` pair exactly.
    #[must_use]
    pub fn from_parts(original: &str, lower: &str) -> Self {
        let original = SmolStr::new(original);
        let lower = if lower == original { original.clone() } else { SmolStr::new(lower) };
        Self { original, lower }
    }

    /// Preserves an already-held `O`/`L` pair without copying either.
    #[must_use]
    pub const fn from_names(original: SmolStr, lower: SmolStr) -> Self {
        Self { original, lower }
    }
}

/// The five name fields shared by TiDB's executor/protocol adapters.
///
/// Keeping this source-owned core in `tidb-datatype` removes the former
/// executor-local duplicate without making the datatype leaf depend on AST or
/// expression crates.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct FieldNameMetadata {
    /// Original table name (`OrigTblName`).
    pub original_table: IdentifierMetadata,
    /// Original column name (`OrigColName`).
    pub original_column: IdentifierMetadata,
    /// Database/schema name (`DBName`).
    pub database: IdentifierMetadata,
    /// Visible table name or alias (`TblName`).
    pub table: IdentifierMetadata,
    /// Visible column name or alias (`ColName`).
    pub column: IdentifierMetadata,
}

/// Complete resolution-relevant `types.FieldName` value.
///
/// Go stores these booleans beside the five names. The metadata core remains
/// separately reusable because executor result fields do not assign
/// resolution flags at that adapter boundary.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct FieldName {
    /// Source name spellings.
    pub names: FieldNameMetadata,
    /// Hidden fields stringify as [`EMPTY_NAME`].
    pub hidden: bool,
    /// A non-public column that must not be referenced explicitly.
    pub not_explicit_usable: bool,
    /// A duplicate field retained only for qualified resolution.
    pub redundant: bool,
}

/// Go `ExecStmt.OutputNames` as a result set and the session keep them: the
/// plan's own names, shared rather than copied per execution (Go's
/// `types.FieldName` slices are shared the same way).
#[derive(Clone, Debug, Default)]
pub struct OutputNames(Option<std::sync::Arc<Vec<FieldName>>>);

impl OutputNames {
    /// The names a plan holds.
    #[must_use]
    pub fn shared(names: std::sync::Arc<Vec<FieldName>>) -> Self {
        Self(Some(names))
    }

    /// Names built for one result set, not borrowed from a plan.
    #[must_use]
    pub fn from_metadata(names: Vec<FieldNameMetadata>) -> Self {
        if names.is_empty() {
            return Self(None);
        }
        Self(Some(std::sync::Arc::new(
            names
                .into_iter()
                .map(|names| FieldName {
                    names,
                    ..FieldName::default()
                })
                .collect(),
        )))
    }

    /// The number of names.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.as_ref().map_or(0, |names| names.len())
    }

    /// Whether there are no names.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Each name's spellings, in column order.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = &FieldNameMetadata> + Clone {
        self.0.as_deref().map_or(&[][..], Vec::as_slice).iter().map(|name| &name.names)
    }

    /// The names, copied.
    #[must_use]
    pub fn to_vec(&self) -> Vec<FieldNameMetadata> {
        self.iter().cloned().collect()
    }
}

impl std::ops::Index<usize> for OutputNames {
    type Output = FieldNameMetadata;

    fn index(&self, index: usize) -> &FieldNameMetadata {
        &self.0.as_ref().expect("output name index out of range")[index].names
    }
}

impl FieldName {
    /// Go `FieldName.MemoryUsage` (`types/field_name.go:62`): the five name
    /// spellings plus the three flag bytes.
    #[must_use]
    pub fn memory_usage(&self) -> i64 {
        const SIZE_OF_BOOL: i64 = 1;
        self.names.original_table.memory_usage()
            + self.names.original_column.memory_usage()
            + self.names.database.memory_usage()
            + self.names.table.memory_usage()
            + self.names.column.memory_usage()
            + SIZE_OF_BOOL * 3
    }

    /// Constructs a visible, explicitly usable, non-redundant field.
    pub fn new(names: FieldNameMetadata) -> Self {
        Self {
            names,
            ..Self::default()
        }
    }

    /// Go's `(*FieldName).String`, using normalized (`L`) spellings.
    pub fn display_name(&self) -> SmolStr {
        if self.hidden {
            return SmolStr::new_static(EMPTY_NAME);
        }
        join_dotted(&self.names.database.lower, &self.names.table.lower, &self.names.column.lower)
    }

    /// [`Self::display_name`] with the ORIGINAL table name in the table
    /// slot: Go's `Column.OrigName` for a base-table column, whose output
    /// name may carry an alias.
    #[must_use]
    pub fn original_display_name(&self) -> SmolStr {
        if self.hidden {
            return SmolStr::new_static(EMPTY_NAME);
        }
        join_dotted(
            &self.names.database.lower,
            &self.names.original_table.lower,
            &self.names.column.lower,
        )
    }

    /// Go's `NameSlice.FindAstColName` predicate for one field.
    pub fn matches_column(&self, column: &QualifiedColumnName) -> bool {
        (column.database.lower.is_empty() || column.database.lower == self.names.database.lower)
            && (column.table.lower.is_empty() || column.table.lower == self.names.table.lower)
            && column.column.lower == self.names.column.lower
    }
}

/// AST-column-name spellings accepted by the dependency-free datatype leaf.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct QualifiedColumnName {
    /// Optional schema qualifier.
    pub database: IdentifierMetadata,
    /// Optional table qualifier.
    pub table: IdentifierMetadata,
    /// Required column name.
    pub column: IdentifierMetadata,
}

impl QualifiedColumnName {
    /// Builds the ordinary source shape from original spellings.
    pub fn new(database: &str, table: &str, column: &str) -> Self {
        Self {
            database: IdentifierMetadata::new(database),
            table: IdentifierMetadata::new(table),
            column: IdentifierMetadata::new(column),
        }
    }

    /// Go's `ast.ColumnName.String` shape used by `FindFieldName` errors.
    pub fn display_name(&self) -> SmolStr {
        join_dotted(&self.database.lower, &self.table.lower, &self.column.lower)
    }
}

/// Go `FieldName.String`'s `db.table.column`, skipping empty qualifiers:
/// inline for a short name, one exact-size buffer otherwise.
#[must_use]
pub fn join_dotted(database: &str, table: &str, column: &str) -> SmolStr {
    let qualifiers = [database, table];
    let total = qualifiers
        .iter()
        .filter(|part| !part.is_empty())
        .map(|part| part.len() + 1)
        .sum::<usize>()
        + column.len();
    let mut buffer = [0_u8; 256];
    if total > buffer.len() {
        let mut joined = String::with_capacity(total);
        for part in qualifiers.into_iter().filter(|part| !part.is_empty()) {
            joined.push_str(part);
            joined.push('.');
        }
        joined.push_str(column);
        return SmolStr::from(joined);
    }
    let mut len = 0;
    for part in qualifiers.into_iter().filter(|part| !part.is_empty()) {
        buffer[len..len + part.len()].copy_from_slice(part.as_bytes());
        buffer[len + part.len()] = b'.';
        len += part.len() + 1;
    }
    buffer[len..total].copy_from_slice(column.as_bytes());
    // Whole UTF-8 strings joined by ASCII dots are UTF-8.
    std::str::from_utf8(&buffer[..total]).map_or_else(|_| SmolStr::default(), SmolStr::new)
}

/// Go's `NameSlice.FindAstColName` over the shared field-name authority.
pub fn contains_column(names: &[FieldName], column: &QualifiedColumnName) -> bool {
    names.iter().any(|name| name.matches_column(column))
}
