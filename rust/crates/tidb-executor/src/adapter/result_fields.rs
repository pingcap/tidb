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

//! Source-shaped result fields (Go `resolve.ResultField`) and the executor's
//! `colNames2ResultFields`. Their wire form, Go `ConvertColumnInfo`, is the
//! server's (`tidb-server::column_convert`).

use tidb_datatype::FieldTypeCode;
use tidb_charset::Collation;
use tidb_datatype::FieldNameMetadata;


/// Source metadata required by `ConvertColumnInfo`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResultFieldTypeMetadata {
    /// MySQL/TiDB field type code.
    pub code: FieldTypeCode,
    /// Raw MySQL field flags (for example [`UNSIGNED_FLAG`]).
    pub flags: u16,
    /// Declared display width; `None` is Go's `types.UnspecifiedLength`.
    pub flen: Option<u32>,
    /// Declared decimal scale; `None` is Go's `types.UnspecifiedLength`.
    pub decimal: Option<u8>,
    /// Registered collation used to derive the protocol charset ID and the
    /// byte-width multiplier for character fields.
    pub collation: Collation,
}

/// Source-shaped resolved result field.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResultFieldMetadata {
    /// Database/schema display name.
    pub schema: tidb_ast::Name,
    /// Table alias display name.
    pub table: tidb_ast::Name,
    /// Original table name. An unresolved table is represented by an empty
    /// string, matching Go's `ResultField.Table == nil` branch.
    pub org_table: tidb_ast::Name,
    /// Display name, including a SELECT-list alias when present.
    pub name: tidb_ast::Name,
    /// Original column name from the underlying `ColumnInfo`.
    pub org_name: tidb_ast::Name,
    /// Go's expression-only `EmptyOrgName` bit.
    pub empty_org_name: bool,
    /// Resolved field type metadata.
    pub field_type: ResultFieldTypeMetadata,
}

/// Go `colNames2ResultFields`. The column's display name comes from
/// `display_names`: the executor resolved it, already cut to Go's
/// `MaxAliasIdentifierLen` bytes.
pub fn col_names_2_result_fields<'a, 'n>(
    schema: &[ResultFieldTypeMetadata],
    names: impl IntoIterator<Item = &'n FieldNameMetadata, IntoIter: ExactSizeIterator>,
    default_db: &str,
    display_names: impl IntoIterator<Item = &'a str>,
) -> Vec<ResultFieldMetadata> {
    let names = names.into_iter();
    assert_eq!(schema.len(), names.len());
    schema
        .iter()
        .zip(names)
        .zip(display_names)
        .map(|((field_type, name), display)| {
            let schema = if name.database.lower.is_empty() && !name.table.lower.is_empty() {
                tidb_ast::Name::from(default_db)
            } else {
                name.database.original.clone()
            };
            let (org_name, empty_org_name) = if name.original_column.lower.is_empty() {
                (name.column.original.clone(), true)
            } else {
                (name.original_column.original.clone(), false)
            };
            ResultFieldMetadata {
                schema,
                table: name.table.original.clone(),
                org_table: name.original_table.original.clone(),
                name: tidb_ast::Name::from(display),
                org_name,
                empty_org_name,
                field_type: field_type.clone(),
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_datatype::IdentifierMetadata;

    /// The default database fills in for a table's column only, and a
    /// computed column is its own original name.
    #[test]
    fn a_result_field_names_its_column_as_go() {
        let id = IdentifierMetadata::new;
        let names = [
            FieldNameMetadata { database: id(""), table: id("T"), original_table: id("t"), column: id("C"), original_column: id("c") },
            FieldNameMetadata { database: id("Db"), table: id("t"), original_table: id("t"), column: id("x"), original_column: id("") },
            FieldNameMetadata { database: id(""), table: id(""), original_table: id(""), column: id("1+1"), original_column: id("") },
        ];
        let field_type = ResultFieldTypeMetadata {
            code: FieldTypeCode::VarString,
            flags: 0,
            flen: Some(4),
            decimal: None,
            collation: Collation::Utf8Mb4Bin,
        };
        let fields = col_names_2_result_fields(&vec![field_type; 3], &names, "Test", ["d1", "d2", "d3"]);
        let text = |field: &ResultFieldMetadata| {
            [&field.schema, &field.table, &field.org_table, &field.name, &field.org_name].map(|name| name.to_string())
        };
        assert_eq!(fields.iter().map(text).collect::<Vec<_>>(), [
            ["Test", "T", "t", "d1", "c"],
            ["Db", "t", "t", "d2", "x"],
            ["", "", "", "d3", "1+1"],
        ]);
        assert_eq!(fields.iter().map(|field| field.empty_org_name).collect::<Vec<_>>(), [false, true, true]);
    }
}
