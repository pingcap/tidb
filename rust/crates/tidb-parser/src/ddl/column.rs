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

//! Shared CREATE/ALTER column-definition envelope parsing.
//!
//! Column-option grammar is split into sibling leaves beneath `ddl/column/`:
//! dispatch in `options`, generated-column grammar in `generated`, and the
//! DDL-only DEFAULT/ON UPDATE time family in `time`. This envelope stays
//! shared by CREATE and ALTER column definitions.

use tidb_ast::{ColumnDef, ColumnOption, ColumnType, InlineKeyOption};
use tidb_lexer::kw;

use crate::{PResult, Parser};

use super::field_type::{normalize_binary_charset, type_supports_string_options};

impl<'sql> Parser<'sql> {
    /// Parses Go's shared `HandParser.parseColumnDef` envelope:
    /// `name type [options...]`. CREATE TABLE and every column-bearing ALTER
    /// action use this exact routine, so neither statement family owns a
    /// duplicate implementation.
    pub(super) fn parse_column_def(&mut self) -> PResult<ColumnDef> {
        let mut path = self.parse_column_name()?;
        let name = path.pop().expect("parse_name_path always has one segment");
        self.parse_column_def_after_name_with_qualifier(name.to_string(), path)
    }

    /// Parses the shared column type/options tail after the source name.
    fn parse_column_def_after_name_with_qualifier(
        &mut self,
        name: String,
        qualifier: tidb_ast::NamePath,
    ) -> PResult<ColumnDef> {
        // Go's `SERIAL` is a macro of a type and three options.
        let mut options = Vec::new();
        let ty = if self.is_kw(kw::SERIAL) {
            self.advance();
            options.extend([
                ColumnOption::NotNull,
                ColumnOption::AutoIncrement,
                ColumnOption::InlineKey(InlineKeyOption::unique(false)),
            ]);
            ColumnType {
                name: "BIGINT".to_owned(),
                args: Vec::new(),
                unsigned: true,
                zerofill: false,
                binary: false,
                charset: None,
            }
        } else {
            self.parse_column_type()?
        };
        options.extend(self.parse_column_options()?);
        self.validate_generated_column_options(&options)?;
        Ok(ColumnDef {
            qualifier,
            name,
            ty,
            options,
        })
    }

    /// Go `Type`.
    pub(crate) fn parse_column_type(&mut self) -> PResult<ColumnType> {
        let mut ty = self.parse_plain_column_type()?;
        if self.is_kw(kw::BINARY)
            || self.starts_charset_kw()
            || self.is_kw(kw::ASCII)
            || self.is_kw(kw::BYTE)
            || self.is_kw(kw::UNICODE)
        {
            self.parse_string_type_charset(&mut ty)?;
        }
        Ok(ty)
    }

    /// Go `OptBinary` after a character type, or `OptCharsetWithOptBinary`,
    /// which adds `ASCII`, `UNICODE` and `BYTE`, after TEXT, LONG, ENUM and
    /// SET.
    fn parse_string_type_charset(&mut self, ty: &mut ColumnType) -> PResult<()> {
        if !type_supports_string_options(&ty.name) {
            return Err(self.err_here("the column type takes no CHARACTER SET"));
        }
        let (binary, charset) = if self.is_kw(kw::BINARY) || self.starts_charset_kw() {
            self.parse_opt_binary()?
        } else if ty.name == "CHAR" || ty.name == "VARCHAR" {
            return Err(self.err_here("CHAR and VARCHAR take no ASCII, UNICODE or BYTE"));
        } else if self.is_kw(kw::UNICODE) {
            self.advance();
            return Err(self.err_coded(
                &crate::parser_errors::ERR_UNKNOWN_CHARACTER_SET,
                "Unknown character set: 'ucs2'",
            ));
        } else {
            let charset = if self.is_kw(kw::ASCII) { "latin1" } else { "binary" };
            self.advance();
            (false, Some(charset.to_owned()))
        };
        ty.binary = binary;
        ty.charset = charset.map(|name| name.to_ascii_uppercase());
        if ty.charset.as_deref() == Some("BINARY") {
            normalize_binary_charset(ty);
        }
        Ok(())
    }
}
