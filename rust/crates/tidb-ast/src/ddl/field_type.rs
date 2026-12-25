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

//! Go `pkg/parser/ddl_fieldtype_parser.go` AST payload and restore boundary.

use crate::util::double_quotes;
use tidb_parser_types::{
    enum_set_display_length_from_lengths, field_type_has_charset, FieldTypeCode, FieldTypeFlags,
};

/// One parenthesized field-type argument.
///
/// Numeric precision/scale/length arguments are text. ENUM/SET binary literal
/// members remain raw bytes because Go's parser/restore contract can preserve
/// octets that are not valid UTF-8 (for example GBK `0x91`). Keeping that
/// distinction in the AST avoids forcing invalid data through `String`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColumnTypeArg {
    /// A UTF-8 argument or string-literal member.
    Text(String),
    /// A binary ENUM/SET member decoded from a hex or bit literal.
    Bytes(Vec<u8>),
}

impl ColumnTypeArg {
    /// Creates a text argument without exposing the enum constructor at call sites.
    pub fn text(value: impl Into<String>) -> Self {
        Self::Text(value.into())
    }

    /// Returns text for numeric arguments, or a lossy view for a binary member.
    pub fn as_text_lossy(&self) -> String {
        match self {
            Self::Text(value) => value.clone(),
            Self::Bytes(value) => String::from_utf8_lossy(value).into_owned(),
        }
    }

    /// Returns the Go-string byte length retained by this argument.
    pub fn byte_len(&self) -> usize {
        match self {
            Self::Text(value) => value.len(),
            Self::Bytes(value) => value.len(),
        }
    }

    /// Appends the source bytes of this argument to a lossless restore sink.
    pub(crate) fn restore_bytes(&self, out: &mut Vec<u8>) {
        match self {
            Self::Text(value) => push_escaped_bytes(value.as_bytes(), out),
            Self::Bytes(value) => push_escaped_bytes(value, out),
        }
    }
}

/// Escapes only the quote/backslash bytes that would terminate an ENUM/SET
/// string member. All other bytes, including invalid UTF-8, are preserved.
fn push_escaped_bytes(value: &[u8], out: &mut Vec<u8>) {
    for byte in value {
        match byte {
            b'\\' => out.extend_from_slice(b"\\\\"),
            b'\'' => out.extend_from_slice(b"''"),
            byte => out.push(*byte),
        }
    }
}

/// A column's declared type: its name (restored uppercase, e.g. `INT`,
/// `VARCHAR`, `DECIMAL`) and parenthesized arguments (precision/scale or
/// length, as original digit text).
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnType {
    /// The canonical (uppercase) type name.
    pub name: String,
    /// The parenthesized arguments, if any.
    pub args: Vec<ColumnTypeArg>,
    /// Final `UNSIGNED` state after ordered `UNSIGNED`/`SIGNED`/`ZEROFILL`
    /// modifiers. A later `SIGNED` clears this without clearing `ZEROFILL`.
    pub unsigned: bool,
    /// Whether `ZEROFILL` was specified.
    pub zerofill: bool,
    /// Go's `mysql.BinaryFlag` when it is a string-type modifier rather than
    /// the intrinsic representation of `BINARY`/`VARBINARY`/the BLOB family.
    /// It restores before a declared character set.
    pub binary: bool,
    /// `CHARACTER SET name` / `CHARSET name`, if present.
    pub charset: Option<String>,
}

/// The `FieldTypeCode` Go's parser gives one canonical declared type name
/// (`FieldType.GetType()` after `ddl_fieldtype_parser.go`), or `None` for a
/// name it does not build into a stored type.
///
/// The names are the canonical spellings the parser stores, which have
/// already folded the SQL aliases (`INTEGER` -> `INT`, `BOOL` -> `TINYINT`,
/// `NUMERIC`/`DEC`/`FIXED` -> `DECIMAL`).
#[must_use]
pub fn type_code_of_name(name: &str) -> Option<FieldTypeCode> {
    Some(match name {
        "BOOL" | "BOOLEAN" | "TINYINT" => FieldTypeCode::Tiny,
        "SMALLINT" => FieldTypeCode::Short,
        "MEDIUMINT" => FieldTypeCode::Int24,
        "INT" | "INTEGER" => FieldTypeCode::Long,
        "BIGINT" => FieldTypeCode::LongLong,
        "FLOAT" => FieldTypeCode::Float,
        "DOUBLE" | "REAL" => FieldTypeCode::Double,
        "DECIMAL" | "NUMERIC" => FieldTypeCode::NewDecimal,
        "BIT" => FieldTypeCode::Bit,
        "DATE" => FieldTypeCode::Date,
        "DATETIME" => FieldTypeCode::Datetime,
        "TIMESTAMP" => FieldTypeCode::Timestamp,
        "TIME" => FieldTypeCode::Duration,
        "YEAR" => FieldTypeCode::Year,
        "CHAR" | "BINARY" => FieldTypeCode::String,
        "VARCHAR" | "VARBINARY" => FieldTypeCode::Varchar,
        "TINYTEXT" | "TINYBLOB" => FieldTypeCode::TinyBlob,
        "TEXT" | "BLOB" => FieldTypeCode::Blob,
        "MEDIUMTEXT" | "MEDIUMBLOB" => FieldTypeCode::MediumBlob,
        "LONGTEXT" | "LONGBLOB" => FieldTypeCode::LongBlob,
        "JSON" => FieldTypeCode::Json,
        "ENUM" => FieldTypeCode::Enum,
        "SET" => FieldTypeCode::Set,
        "VECTOR" => FieldTypeCode::VectorFloat32,
        name if is_geometry_type_name(name) => FieldTypeCode::Geometry,
        _ => return None,
    })
}

/// Whether the declared type NAME is GEOMETRY or one of its subtypes, spelled
/// as Go's `GeometryType.String` spells it.
#[must_use]
pub fn is_geometry_type_name(name: &str) -> bool {
    tidb_parser_types::GeometryType::from_name(name).is_some()
}

/// Whether the declared type NAME is intrinsically binary (`BINARY`,
/// `VARBINARY`, the BLOB family and the geometry types) rather than character:
/// the names for which Go's parser sets `mysql.BinaryFlag` and the `binary` charset itself.
#[must_use]
pub fn is_intrinsically_binary(name: &str) -> bool {
    matches!(
        name,
        "BINARY" | "VARBINARY" | "TINYBLOB" | "BLOB" | "MEDIUMBLOB" | "LONGBLOB"
    ) || is_geometry_type_name(name)
}

impl ColumnType {
    /// [`type_code_of_name`] for this declared type.
    #[must_use]
    pub fn type_code(&self) -> Option<FieldTypeCode> {
        type_code_of_name(&self.name)
    }

    fn semantic_code_and_flags(&self) -> (FieldTypeCode, u32) {
        let code = self.type_code().unwrap_or(FieldTypeCode::Unspecified);
        let flags = if is_intrinsically_binary(&self.name) || self.binary {
            FieldTypeFlags::BINARY
        } else {
            0
        };
        (code, flags)
    }

    /// Applies `pkg/parser/types.HasCharset` to a parsed column type.
    pub fn has_charset(&self) -> bool {
        let (code, flags) = self.semantic_code_and_flags();
        field_type_has_charset(code, flags)
    }

    /// Whether TiDB's parser-time `mysql.BinaryFlag` is set for this type.
    pub fn is_binary(&self) -> bool {
        let (_, flags) = self.semantic_code_and_flags();
        flags & FieldTypeFlags::BINARY != 0
    }

    /// Returns parser-computed ENUM/SET display length, if applicable.
    pub fn enum_set_display_length(&self) -> Option<i64> {
        let code = match self.name.as_str() {
            "ENUM" => FieldTypeCode::Enum,
            "SET" => FieldTypeCode::Set,
            _ => return None,
        };
        Some(enum_set_display_length_from_lengths(
            code,
            self.args.iter().map(ColumnTypeArg::byte_len),
        ))
    }

    /// Applies TiDB's parser-time IEEE precision normalization for one
    /// `FLOAT(p)` argument before restore.
    pub fn normalize_float_precision(&mut self) {
        if self.name != "FLOAT" || self.args.len() != 1 {
            return;
        }
        // A length above Go's int is negative there.
        let Ok(precision) = self.args[0].as_text_lossy().parse::<i64>() else {
            return;
        };
        if precision <= 24 {
            self.args.clear();
        } else if precision <= 53 {
            self.name = "DOUBLE".to_string();
            self.args.clear();
        }
    }

    /// Restores the canonical Go `FieldType` spelling for a column owner.
    pub(crate) fn restore_into(&self, out: &mut String) {
        out.push_str(&self.name);
        if !self.args.is_empty() || matches!(self.name.as_str(), "ENUM" | "SET") {
            out.push('(');
            if self.name == "ENUM" || self.name == "SET" {
                for (index, value) in self.args.iter().enumerate() {
                    if index > 0 {
                        out.push(',');
                    }
                    out.push('\'');
                    out.push_str(&double_quotes(&value.as_text_lossy()));
                    out.push('\'');
                }
            } else {
                for (index, value) in self.args.iter().enumerate() {
                    if index > 0 {
                        out.push(',');
                    }
                    out.push_str(&value.as_text_lossy());
                }
            }
            out.push(')');
        }
        if self.unsigned {
            out.push_str(" UNSIGNED");
        }
        if self.zerofill {
            out.push_str(" ZEROFILL");
        }
        if self.binary {
            out.push_str(" BINARY");
        }
        if !matches!(self.name.as_str(), "ENUM" | "SET") {
            if let Some(charset) = &self.charset {
                out.push_str(" CHARACTER SET ");
                out.push_str(charset);
            }
        }
    }

    /// Restores Go `FieldType.CompactStr`, the form stored procedures use: the
    /// type's name and its length, no other attribute, all in upper case.
    pub(crate) fn restore_compact_into(&self, out: &mut String) {
        let arg = |index: usize| self.args.get(index).map(ColumnTypeArg::as_text_lossy);
        let binary = self.charset.as_deref() == Some("binary");
        out.push_str(match self.name.as_str() {
            "CHAR" if binary => "BINARY",
            "VARCHAR" if binary => "VARBINARY",
            "TINYTEXT" if binary => "TINYBLOB",
            "TEXT" if binary => "BLOB",
            "MEDIUMTEXT" if binary => "MEDIUMBLOB",
            "LONGTEXT" if binary => "LONGBLOB",
            name => name,
        });
        let length = match self.name.as_str() {
            "ENUM" | "SET" => {
                let elems: Vec<String> = self
                    .args
                    .iter()
                    .map(|elem| {
                        // Go `format.OutputFormat`.
                        double_quotes(&elem.as_text_lossy())
                            .replace('\0', "\\0")
                            .replace('\n', "\\n")
                            .replace('\r', "\\r")
                            .to_uppercase()
                    })
                    .collect();
                Some(format!("'{}'", elems.join("','")))
            }
            "DATETIME" | "TIMESTAMP" | "TIME" => arg(0).filter(|fsp| fsp != "0"),
            "FLOAT" | "DOUBLE" => arg(1)
                .filter(|decimal| decimal != "0")
                .map(|decimal| format!("{},{decimal}", arg(0).unwrap_or_default())),
            "DECIMAL" => Some(format!(
                "{},{}",
                arg(0).as_deref().unwrap_or("10"),
                arg(1).as_deref().unwrap_or("0")
            )),
            "BIT" | "CHAR" | "BINARY" => Some(arg(0).unwrap_or_else(|| "1".into())),
            "VARCHAR" | "VARBINARY" => Some(arg(0).unwrap_or_else(|| "5".into())),
            "TINYINT" => Some(arg(0).unwrap_or_else(|| "4".into())),
            "SMALLINT" => Some(arg(0).unwrap_or_else(|| "6".into())),
            "MEDIUMINT" => Some(arg(0).unwrap_or_else(|| "9".into())),
            "INT" => Some(arg(0).unwrap_or_else(|| "11".into())),
            "BIGINT" => Some(arg(0).unwrap_or_else(|| "20".into())),
            "YEAR" => Some(arg(0).unwrap_or_else(|| "-1".into())),
            "VECTOR" => arg(0),
            _ => None,
        };
        if let Some(length) = length {
            out.push('(');
            out.push_str(&length);
            out.push(')');
        }
    }

    /// Appends this field type to a byte-preserving restore sink.
    pub(crate) fn restore_into_bytes(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(self.name.as_bytes());
        if !self.args.is_empty() || matches!(self.name.as_str(), "ENUM" | "SET") {
            out.push(b'(');
            if self.name == "ENUM" || self.name == "SET" {
                for (index, value) in self.args.iter().enumerate() {
                    if index > 0 {
                        out.push(b',');
                    }
                    out.push(b'\'');
                    value.restore_bytes(out);
                    out.push(b'\'');
                }
            } else {
                for (index, value) in self.args.iter().enumerate() {
                    if index > 0 {
                        out.push(b',');
                    }
                    out.extend_from_slice(value.as_text_lossy().as_bytes());
                }
            }
            out.push(b')');
        }
        if self.unsigned {
            out.extend_from_slice(b" UNSIGNED");
        }
        if self.zerofill {
            out.extend_from_slice(b" ZEROFILL");
        }
        if self.binary {
            out.extend_from_slice(b" BINARY");
        }
        if !matches!(self.name.as_str(), "ENUM" | "SET") {
            if let Some(charset) = &self.charset {
                out.extend_from_slice(b" CHARACTER SET ");
                out.extend_from_slice(charset.as_bytes());
            }
        }
    }
}

// BEGIN GENERATED AST VISITOR IMPLEMENTATIONS

impl crate::Visitable for ColumnTypeArg {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        match self {
            Self::Text(field_0) => {
                let _ = field_0;
            }
            Self::Bytes(field_0) => {
                let _ = field_0;
            }
        }
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        match self {
            Self::Text(field_0) => {
                let _ = field_0;
            }
            Self::Bytes(field_0) => {
                let _ = field_0;
            }
        }
        visitor.leave(self)
    }
}

impl crate::Visitable for ColumnType {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self {
            name,
            args,
            unsigned,
            zerofill,
            binary,
            charset,
        } = self;
        for value in args.iter_mut() {
            if !crate::Visitable::accept(value, visitor) {
                return false;
            }
        }
        let _ = name;
        let _ = args;
        let _ = unsigned;
        let _ = zerofill;
        let _ = binary;
        let _ = charset;
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self {
            name,
            args,
            unsigned,
            zerofill,
            binary,
            charset,
        } = self;
        for value in args.iter() {
            if !crate::Visitable::accept_ref(value, visitor) {
                return false;
            }
        }
        let _ = name;
        let _ = args;
        let _ = unsigned;
        let _ = zerofill;
        let _ = binary;
        let _ = charset;
        visitor.leave(self)
    }
}
// END GENERATED AST VISITOR IMPLEMENTATIONS
