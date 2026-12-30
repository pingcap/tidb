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

//! Field-type parsing shared by CREATE and ALTER column definitions.

use tidb_ast::{ColumnType, ColumnTypeArg};
use tidb_lexer::kw;
use tidb_lexer::TokenKind;

use crate::{PResult, Parser};

impl<'sql> Parser<'sql> {
    /// Parses a column type: `INT`/`INTEGER`/`BIGINT`/`VARCHAR`/`CHAR`/
    /// `DECIMAL`/`NUMERIC`/`TEXT`/the direct BLOB/TEXT families/`JSON`/`BIT`/`VECTOR`, optionally followed by
    /// `(args...)`. Numeric options use the same ordered state transition as
    /// Go's `FieldOpts`: `UNSIGNED` sets the flag, `SIGNED` says nothing, and
    /// `ZEROFILL` sets both flags. `BIT` deliberately never accepts
    /// them (see below).
    pub(super) fn parse_field_type(&mut self) -> PResult<ColumnType> {
        let accepts_double_precision = self.is_kw(kw::DOUBLE) || self.is_kw(kw::FLOAT8);
        let nchar_type = self.is_kw(kw::NCHAR);
        let char_type = self.is_kw(kw::CHAR) || self.is_kw(kw::CHARACTER) || nchar_type;
        let national_type = self.is_kw(kw::NATIONAL);
        let long_type = self.is_kw(kw::LONG);
        // MariaDB's UUID pseudo-type is accepted only when the compatibility
        // mode is enabled. Go's branch materializes it as CHAR(36), rather
        // than carrying a distinct type through the AST.
        let uuid_type = self.is_kw(kw::UUID);
        let (mut name, boolean_alias, year_type, mut requires_type_arg) =
            if self.is_kw(kw::TINYINT) || self.is_kw(kw::INT1) {
                ("TINYINT", false, false, false)
            } else if self.is_kw(kw::SMALLINT) || self.is_kw(kw::INT2) {
                ("SMALLINT", false, false, false)
            } else if self.is_kw(kw::MEDIUMINT) || self.is_kw(kw::INT3) || self.is_kw(kw::MIDDLEINT) {
                ("MEDIUMINT", false, false, false)
            } else if self.is_kw(kw::INT) || self.is_kw(kw::INTEGER) || self.is_kw(kw::INT4) {
                ("INT", false, false, false)
            } else if self.is_kw(kw::BIGINT) || self.is_kw(kw::INT8) {
                ("BIGINT", false, false, false)
            } else if self.is_kw(kw::FLOAT) || self.is_kw(kw::FLOAT4) {
                ("FLOAT", false, false, false)
            } else if self.is_kw(kw::DOUBLE) || self.is_kw(kw::FLOAT8) {
                ("DOUBLE", false, false, false)
            } else if self.is_kw(kw::REAL) {
                (
                    if self.sql_mode.has_real_as_float_mode() {
                        "FLOAT"
                    } else {
                        "DOUBLE"
                    },
                    false,
                    false,
                    false,
                )
            } else if self.is_kw(kw::VARCHAR) || self.is_kw(kw::VARCHARACTER) {
                ("VARCHAR", false, false, true)
            } else if self.is_kw(kw::NVARCHAR) {
                // Go's NVARCHAR alias is a mandatory-length VARCHAR.
                ("VARCHAR", false, false, true)
            } else if char_type {
                ("CHAR", false, false, false)
            } else if national_type {
                // NATIONAL is a prefix, not a standalone field type. The
                // following CHAR/CHARACTER/VARCHAR/VARCHARACTER spelling is
                // resolved below after the prefix token is consumed.
                ("NATIONAL", false, false, false)
            } else if self.is_kw(kw::BINARY) {
                ("BINARY", false, false, false)
            } else if self.is_kw(kw::VARBINARY) {
                ("VARBINARY", false, false, false)
            } else if self.is_kw(kw::DEC)
                || self.is_kw(kw::DECIMAL)
                || self.is_kw(kw::NUMERIC)
                || self.is_kw(kw::FIXED)
            {
                ("DECIMAL", false, false, false)
            } else if self.is_kw(kw::TEXT) {
                ("TEXT", false, false, false)
            // Go's `parseFieldType` distinguishes the byte-oriented BLOB
            // family from the character-oriented TEXT family even though their
            // internal type codes overlap.  This AST keeps the restored spelling
            // directly, which is sufficient for the base forms here.  Charset
            // rewriting (`TEXT BYTE`, trailing `BINARY`, etc.) needs a distinct
            // field-type representation and deliberately stays outside this
            // translation slice.
            } else if self.is_kw(kw::TINYBLOB) {
                ("TINYBLOB", false, false, false)
            } else if self.is_kw(kw::BLOB) {
                ("BLOB", false, false, false)
            } else if self.is_kw(kw::MEDIUMBLOB) {
                ("MEDIUMBLOB", false, false, false)
            } else if self.is_kw(kw::LONGBLOB) {
                ("LONGBLOB", false, false, false)
            } else if self.is_kw(kw::TINYTEXT) {
                ("TINYTEXT", false, false, false)
            } else if self.is_kw(kw::MEDIUMTEXT) {
                ("MEDIUMTEXT", false, false, false)
            } else if self.is_kw(kw::LONGTEXT) {
                ("LONGTEXT", false, false, false)
            } else if long_type {
                // Go's LONG branch resolves the following compatibility spelling
                // after consuming LONG. The normal form differs only by storage
                // family: LONG VARBINARY/BYTE is binary MEDIUMBLOB; every other
                // accepted LONG spelling is character MEDIUMTEXT.
                ("MEDIUMTEXT", false, false, false)
            } else if self.is_kw(kw::JSON) {
                ("JSON", false, false, false)
            } else if self.is_kw(kw::VECTOR) {
                ("VECTOR", false, false, false)
            } else if let Some(geometry) = geometry_type_name(self.peek().keyword) {
                (geometry, false, false, false)
            } else if self.is_kw(kw::DATE) {
                ("DATE", false, false, false)
            } else if self.is_kw(kw::DATETIME) {
                ("DATETIME", false, false, false)
            } else if self.is_kw(kw::TIME) {
                ("TIME", false, false, false)
            } else if self.is_kw(kw::TIMESTAMP) {
                ("TIMESTAMP", false, false, false)
            } else if self.is_kw(kw::YEAR) || self.is_kw(kw::SQL_TSI_YEAR) {
                ("YEAR", false, true, false)
            } else if self.is_kw(kw::BIT) {
                ("BIT", false, false, false)
            } else if self.is_kw(kw::ENUM) {
                ("ENUM", false, false, false)
            } else if self.is_kw(kw::SET) {
                ("SET", false, false, false)
            } else if self.is_kw(kw::BOOL) || self.is_kw(kw::BOOLEAN) {
                ("TINYINT", true, false, false)
            } else if uuid_type {
                // UUID takes no length in either mode.
                if self.is_op_at(1, "(") {
                    return Err(self.err_at(1, "UUID type does not accept a length"));
                }
                if !self.enable_mariadb {
                    return Err(self.err_coded(
                        &crate::parser_errors::ERR_SYNTAX,
                        "You have an error in your SQL syntax; check the manual that corresponds \
                         to your MySQL server version for the right syntax to use",
                    ));
                }
                ("CHAR", false, false, false)
            } else {
                return Err(self.err_here("expected column type"));
            };
        self.advance();
        // Go's `resolveCharVarchar` promotes CHAR/CHARACTER when the next
        // token is one of its VARCHAR aliases. That grammar requires a field
        // length, unlike ordinary CHAR's optional length.
        if national_type {
            // Go's `parseFieldType` accepts NATIONAL CHAR/CHARACTER with an
            // optional length, and NATIONAL VARCHAR/VARCHARACTER with a
            // required length. NATIONAL CHAR VARYING promotes to VARCHAR.
            if self.is_kw(kw::CHAR) || self.is_kw(kw::CHARACTER) {
                self.advance();
                if self.is_kw(kw::VARYING) {
                    self.advance();
                    name = "VARCHAR";
                    requires_type_arg = true;
                } else {
                    name = "CHAR";
                }
            } else if self.is_kw(kw::VARCHAR) || self.is_kw(kw::VARCHARACTER) {
                self.advance();
                name = "VARCHAR";
                requires_type_arg = true;
            } else {
                return Err(self.err_here(
                    "NATIONAL must be followed by CHAR, CHARACTER, VARCHAR, or VARCHARACTER",
                ));
            }
        } else if char_type
            && (self.is_kw(kw::VARYING)
                || (nchar_type && (self.is_kw(kw::VARCHAR) || self.is_kw(kw::VARCHARACTER))))
        {
            self.advance();
            name = "VARCHAR";
            requires_type_arg = true;
        }
        // Direct port of Go's LONG compatibility branch. `LONG CHAR` alone
        // is intentionally not consumed; only its `... CHAR VARYING` form
        // is a LONG spelling, exactly like `parseFieldType`.
        if long_type {
            if self.is_kw(kw::VARBINARY) || self.is_kw(kw::BYTE) {
                self.advance();
                name = "MEDIUMBLOB";
            } else if self.is_kw(kw::VARCHAR) || self.is_kw(kw::VARCHARACTER) {
                self.advance();
            } else if (self.is_kw(kw::CHAR) || self.is_kw(kw::CHARACTER)) && self.is_kw_at(1, kw::VARYING)
            {
                self.advance();
                self.advance();
            }
        }
        // The yacc production accepts PRECISION only after DOUBLE/FLOAT8;
        // `REAL PRECISION` remains invalid, exactly as Go's separate REAL
        // branch leaves PRECISION unconsumed.
        if accepts_double_precision && self.is_kw(kw::PRECISION) {
            self.advance();
        }
        let mut args: Vec<ColumnTypeArg> = Vec::new();
        let vector_of_double = name == "VECTOR" && self.parse_vector_element_type()?;
        // `ENUM`/`SET` take a REQUIRED parenthesized list of string-literal
        // members (not the numeric precision/length every other type uses).
        // Go's `parseEnumSetOptions` decodes and right-trims ordinary string
        // members before storing them; keep that canonical payload so the
        // AST restore re-quotes the same values (`ENUM('B','C')`). Binary
        // literal members use Go's `parseEnumSetOptions` byte decoding before
        // they enter the FieldType element list. Keep that decoded payload in
        // the typed field-type argument AST; this covers the source's
        // ASCII/control byte values (for example `b'10101'` -> `\x15`) and
        // preserves invalid bytes for `Stmt::restore_bytes()` without giving
        // the generic numeric-literal parser a second enum/set path.
        if name == "ENUM" || name == "SET" {
            self.expect_op("(")?;
            {
                loop {
                    let token = self.peek().clone();
                    let value = match token.kind {
                        TokenKind::Str => {
                            self.advance();
                            ColumnTypeArg::text(
                                self.decode_string(&token.text).trim_end_matches(' '),
                            )
                        }
                        TokenKind::HexLit | TokenKind::BitLit => ColumnTypeArg::Bytes(self.bumped_binary_literal()),
                        _ => return Err(self.err_here("expected a string literal in ENUM/SET")),
                    };
                    args.push(value);
                    if !self.is_op(",") {
                        break;
                    }
                    self.advance();
                }
            }
            self.expect_op(")")?;
        } else if boolean_alias {
            // Go's BOOL/BOOLEAN branch materializes TINYINT(1), and unlike
            // the ordinary integer branch does not accept a display width.
            args.push(ColumnTypeArg::text("1"));
        } else {
            match name {
                // Only FLOAT/DOUBLE/DECIMAL own Go's `(M[,D])` production.
                "FLOAT" | "DOUBLE" | "DECIMAL" => {
                    self.parse_optional_precision_scale(&mut args)?;
                }
                // These families own exactly one optional length/FSP/dimension.
                "TINYINT" | "SMALLINT" | "MEDIUMINT" | "INT" | "BIGINT" | "CHAR" | "BINARY"
                | "BLOB" | "TEXT" | "DATETIME" | "TIMESTAMP" | "TIME" | "YEAR" | "BIT"
                | "VECTOR" => {
                    self.parse_optional_single_type_arg(&mut args)?;
                }
                // VARCHAR/VARBINARY and promoted CHAR VARYING spellings own
                // exactly one mandatory length.
                "VARCHAR" | "VARBINARY" => {
                    if !self.parse_optional_single_type_arg(&mut args)? {
                        return Err(self.err_here("column type requires a length"));
                    }
                }
                // Every remaining concrete Go branch is argument-free.
                name if matches!(
                    name,
                    "DATE" | "JSON" | "TINYBLOB" | "MEDIUMBLOB" | "LONGBLOB" | "TINYTEXT"
                        | "MEDIUMTEXT" | "LONGTEXT"
                ) || tidb_ast::is_geometry_type_name(name) =>
                {
                    if self.is_op("(") {
                        return Err(self.err_here("column type does not allow type arguments"));
                    }
                }
                _ => debug_assert!(uuid_type || requires_type_arg),
            }
            if vector_of_double {
                return Err(self.err_action("Only VECTOR is supported for now"));
            }
            if name == "BIT" && args.is_empty() {
                // A bare BIT defaults to BIT(1) in Go's parser AST.
                args.push(ColumnTypeArg::text("1"));
            }
        }
        if uuid_type {
            // Go's UUID branch sets the fixed CHAR(36) length itself and does
            // not run the ordinary CHAR length parser.
            args.push(ColumnTypeArg::text("36"));
        }
        // Go's default parser configuration enables strict double-type
        // checking: a single-argument DOUBLE precision is a syntax error
        // (`DOUBLE(10)`), while `SetStrictDoubleTypeCheck(false)` accepts it.
        if self.strict_double_type_check && name == "DOUBLE" && args.len() == 1 {
            // Go `p.syntaxError`: ErrSyntax (1149).
            return Err(self.err_coded(&crate::parser_errors::ERR_SYNTAX, "You have an error in your SQL syntax; check the manual that corresponds to your MySQL server version for the right syntax to use"));
        }
        if year_type
            && args.first().is_some_and(
                |argument| !matches!(argument, ColumnTypeArg::Text(value) if value == "4"),
            )
        {
            return Err(self.err_coded(
                &crate::parser_errors::ERR_INVALID_YEAR_COLUMN_LENGTH,
                "Supports only YEAR or YEAR(4) column",
            ));
        }
        let supports_numeric_options = matches!(
            name,
            "TINYINT"
                | "SMALLINT"
                | "MEDIUMINT"
                | "INT"
                | "BIGINT"
                | "FLOAT"
                | "DOUBLE"
                | "DECIMAL"
        );
        let (unsigned, zerofill) = if supports_numeric_options {
            self.parse_integer_options()
        } else if year_type {
            // `parseFieldType` consumes the same modifier stream after a
            // YEAR type on a scratch FieldType. The flags are intentionally
            // absent from YEAR's stored/restored payload.
            let _ = self.parse_integer_options();
            (false, false)
        } else {
            (false, false)
        };
        let mut ty = ColumnType {
            name: name.to_string(),
            args,
            unsigned,
            zerofill,
            binary: false,
            charset: None,
        };
        // `pkg/parser/ddl_fieldtype_parser.go:parseFieldType` resolves a
        // single-argument FLOAT precision before the AST is restored. Keep
        // this at the shared column-type boundary: CREATE/ALTER/generated
        // columns all consume the same normalized type instead of carrying
        // a generated-column special case.
        ty.normalize_float_precision();
        Ok(ty)
    }

    /// Go `OptVectorElementType`: whether the element type is DOUBLE, which
    /// is refused once the whole type is read.
    pub(crate) fn parse_vector_element_type(&mut self) -> PResult<bool> {
        if !self.is_op("<") {
            return Ok(false);
        }
        self.advance();
        let double = self.is_kw(kw::DOUBLE);
        if double {
            self.advance();
        } else {
            self.expect_kw(kw::FLOAT)?;
        }
        self.expect_op(">")?;
        Ok(double)
    }

    /// Go `FieldOpts`: UNSIGNED and ZEROFILL each set their flag, ZEROFILL
    /// sets both, and SIGNED says nothing.
    fn parse_integer_options(&mut self) -> (bool, bool) {
        let mut unsigned = false;
        let mut zerofill = false;
        loop {
            if self.is_kw(kw::UNSIGNED) {
                self.advance();
                unsigned = true;
            } else if self.is_kw(kw::SIGNED) {
                self.advance();
            } else if self.is_kw(kw::ZEROFILL) {
                self.advance();
                zerofill = true;
                unsigned = true;
            } else {
                return (unsigned, zerofill);
            }
        }
    }

    /// Parses one type argument (a precision/scale/length): a `LengthNum`
    /// that Go converts to `int`, whose -1 is "unspecified".
    pub(crate) fn parse_type_length(&mut self) -> PResult<Option<i64>> {
        let length = self.parse_length_num()? as i64;
        Ok((length != -1).then_some(length))
    }

    /// Parses Go's `OptFieldLen`/FSP/vector-dimension shape: zero or one
    /// parenthesized integer, never a generic comma list.
    fn parse_optional_single_type_arg(&mut self, args: &mut Vec<ColumnTypeArg>) -> PResult<bool> {
        if !self.is_op("(") {
            return Ok(false);
        }
        self.advance();
        args.extend(self.parse_type_length()?.map(|length| ColumnTypeArg::text(length.to_string())));
        self.expect_op(")")?;
        Ok(true)
    }

    /// Parses Go's `FloatOpt`/`DecimalOpt`: `(M)` or `(M,D)` only.
    fn parse_optional_precision_scale(&mut self, args: &mut Vec<ColumnTypeArg>) -> PResult<()> {
        if !self.is_op("(") {
            return Ok(());
        }
        self.advance();
        let precision = self.parse_type_length()?;
        let mut scale = None;
        if self.is_op(",") {
            self.advance();
            scale = self.parse_type_length()?;
        }
        if let Some(precision) = precision {
            args.extend([Some(precision), scale].into_iter().flatten().map(|value| ColumnTypeArg::text(value.to_string())));
        }
        self.expect_op(")")
    }
}

/// Go `GeometryTypeName`, spelled as `GeometryType.String` spells it.
pub(crate) fn geometry_type_name(word: tidb_lexer::KeywordId) -> Option<&'static str> {
    Some(match word {
        kw::GEOMETRY => "GEOMETRY",
        kw::POINT => "POINT",
        kw::LINESTRING => "LINESTRING",
        kw::POLYGON => "POLYGON",
        kw::MULTIPOINT => "MULTIPOINT",
        kw::MULTILINESTRING => "MULTILINESTRING",
        kw::MULTIPOLYGON => "MULTIPOLYGON",
        kw::GEOMETRYCOLLECTION | kw::GEOMCOLLECTION => "GEOMCOLLECTION",
        _ => return None,
    })
}

/// The exact `parseStringOptions` family in Go. Do not infer this from
/// `type_rejects_charset`: numeric types also reject a character-set clause,
/// but their grammar never owns string modifiers in the first place.
pub(super) fn type_supports_string_options(name: &str) -> bool {
    matches!(
        name,
        "CHAR" | "VARCHAR" | "TINYTEXT" | "TEXT" | "MEDIUMTEXT" | "LONGTEXT" | "ENUM" | "SET"
    )
}

/// Converts Go's `FieldType` binary-character-set normal form into this
/// spelling-preserving AST. `parseStringOptions` does not preserve a separate
/// `CHARACTER SET binary` payload: it turns character families into their
/// binary storage type, and enum/set silently retain their native spelling.
pub(super) fn normalize_binary_charset(ty: &mut ColumnType) {
    let replacement = match ty.name.as_str() {
        "CHAR" => Some("BINARY"),
        "VARCHAR" => Some("VARBINARY"),
        "TINYTEXT" => Some("TINYBLOB"),
        "TEXT" => Some("BLOB"),
        "MEDIUMTEXT" => Some("MEDIUMBLOB"),
        "LONGTEXT" => Some("LONGBLOB"),
        // Go keeps ENUM/SET as those logical types while retaining binary as
        // their semantic charset/collation. `ColumnType::restore_into`
        // deliberately omits a charset suffix for ENUM/SET, so preserving the
        // semantic input here does not change the canonical SQL spelling.
        "ENUM" | "SET" => {
            ty.binary = false;
            ty.charset = Some("binary".to_owned());
            return;
        }
        _ => return,
    };
    if let Some(name) = replacement {
        ty.name = name.to_owned();
    }
    ty.binary = false;
    ty.charset = None;
}
