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
// See the License for the specific language governing permissions and
// limitations under the License.

//! Go `pkg/parser/ast/index_full_text.go` and the full-text parser
//! specifications of `pkg/parser/ast/ddl.go`.

use serde::{Deserialize, Serialize};

use crate::util::{back_quote, double_quotes};
use crate::CiString;

/// Full-text-parser-type values (Go `ast.FullTextParserType`, a string;
/// `FullTextAnalyzerType` is its alias).
pub mod full_text_parser_type {
    /// An invalid/unknown parser type.
    pub const INVALID: &str = "INVALID";
    /// The standard v1 parser, for English texts.
    pub const STANDARD_V1: &str = "STANDARD_V1";
    /// The multilingual v1 parser.
    pub const MULTILINGUAL_V1: &str = "MULTILINGUAL_V1";
    /// Go `FullTextParserTypeNgramV1` (dcce6845eaa).
    pub const NGRAM_V1: &str = "NGRAM_V1";
    /// Go `FullTextParserTypeExactV1`: the whole input as one exact token.
    pub const EXACT_VALUE_V1: &str = "EXACT_VALUE_V1";
    /// Go `FullTextParserTypePathHierarchyV1`: delimiter-separated path
    /// prefixes.
    pub const PATH_HIERARCHY_V1: &str = "PATH_HIERARCHY_V1";
}

/// Go `DefaultFullTextNgramMinGram`.
pub const DEFAULT_FULL_TEXT_NGRAM_MIN_GRAM: u64 = 3;
/// Go `DefaultFullTextNgramMaxGram`.
pub const DEFAULT_FULL_TEXT_NGRAM_MAX_GRAM: u64 = 3;
/// Go `DefaultFullTextNgramLowerCase`.
pub const DEFAULT_FULL_TEXT_NGRAM_LOWER_CASE: bool = true;
/// Go `DefaultFullTextPathHierarchyDelimiter`.
pub const DEFAULT_FULL_TEXT_PATH_HIERARCHY_DELIMITER: &str = "/";

/// Go `FullTextNgramGranularity` values.
pub mod full_text_ngram_granularity {
    /// Go `FullTextNgramGranularityWord`: tokenizes by word before
    /// generating ngrams.
    pub const WORD: &str = "WORD";
    /// Go `FullTextNgramGranularityChar`: ngrams on character windows.
    pub const CHAR: &str = "CHAR";
}

/// Go `DefaultFullTextNgramGranularity`.
pub const DEFAULT_FULL_TEXT_NGRAM_GRANULARITY: &str = full_text_ngram_granularity::WORD;

/// Go `GetFullTextNgramGranularityBySQLName`.
pub fn get_full_text_ngram_granularity_by_sql_name(name: &str) -> Option<&'static str> {
    match tidb_mysql::to_uppercase(name).as_str() {
        full_text_ngram_granularity::WORD => Some(full_text_ngram_granularity::WORD),
        full_text_ngram_granularity::CHAR => Some(full_text_ngram_granularity::CHAR),
        _ => None,
    }
}

/// Go `FullTextParserType.SQLName`: the SQL keyword for a parser type,
/// without any version or internal suffix.
pub fn full_text_parser_sql_name(parser_type: &str) -> &'static str {
    match parser_type {
        full_text_parser_type::STANDARD_V1 => "STANDARD",
        full_text_parser_type::MULTILINGUAL_V1 => "MULTILINGUAL",
        full_text_parser_type::NGRAM_V1 => "NGRAM",
        full_text_parser_type::EXACT_VALUE_V1 => "EXACT",
        full_text_parser_type::PATH_HIERARCHY_V1 => "PATH_HIERARCHY",
        _ => "INVALID",
    }
}

/// Go `GetFullTextParserTypeBySQLName`: the parser type for a SQL keyword
/// (case-insensitive; unknown -> `INVALID`).
pub fn get_full_text_parser_type_by_sql_name(name: &str) -> &'static str {
    match tidb_mysql::to_uppercase(name).as_str() {
        "STANDARD" => full_text_parser_type::STANDARD_V1,
        "MULTILINGUAL" => full_text_parser_type::MULTILINGUAL_V1,
        "NGRAM" => full_text_parser_type::NGRAM_V1,
        "EXACT" => full_text_parser_type::EXACT_VALUE_V1,
        "PATH_HIERARCHY" => full_text_parser_type::PATH_HIERARCHY_V1,
        _ => full_text_parser_type::INVALID,
    }
}

/// Go `GetFullTextParserTypeByName`: a SQL keyword, or a stored parser type
/// name (case-insensitive).
pub fn get_full_text_parser_type_by_name(name: &str) -> &'static str {
    let parser_type = get_full_text_parser_type_by_sql_name(name);
    if parser_type != full_text_parser_type::INVALID {
        return parser_type;
    }
    match tidb_mysql::to_uppercase(name).as_str() {
        full_text_parser_type::STANDARD_V1 => full_text_parser_type::STANDARD_V1,
        full_text_parser_type::MULTILINGUAL_V1 => full_text_parser_type::MULTILINGUAL_V1,
        full_text_parser_type::NGRAM_V1 => full_text_parser_type::NGRAM_V1,
        full_text_parser_type::EXACT_VALUE_V1 => full_text_parser_type::EXACT_VALUE_V1,
        full_text_parser_type::PATH_HIERARCHY_V1 => full_text_parser_type::PATH_HIERARCHY_V1,
        _ => full_text_parser_type::INVALID,
    }
}

/// Go `ast.FullTextNgramParserParams`: the parameters NGRAM takes; an absent
/// one was not written.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FullTextNgramParserParams {
    /// `MIN_GRAM`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_gram: Option<u64>,
    /// `MAX_GRAM`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_gram: Option<u64>,
    /// `GRANULARITY`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub granularity: Option<String>,
    /// `LOWER_CASE`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lower_case: Option<bool>,
}

impl FullTextNgramParserParams {
    fn is_empty(&self) -> bool {
        *self == Self::default()
    }
}

/// Go `ast.FullTextPathHierarchyParserParams`: the parameters
/// PATH_HIERARCHY takes.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FullTextPathHierarchyParserParams {
    /// `DELIMITER`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delimiter: Option<String>,
}

/// Go `ast.FullTextParserSpec`: a full-text parser and its own options.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FullTextParserSpec {
    /// An unsupported parser's name, kept until the preprocessor refuses it.
    #[serde(default)]
    pub parser_name: CiString,
    /// See [`full_text_parser_type`].
    #[serde(default)]
    pub parser_type: String,
    /// The NGRAM parameters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ngram: Option<FullTextNgramParserParams>,
    /// The PATH_HIERARCHY parameters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path_hierarchy: Option<FullTextPathHierarchyParserParams>,
    /// Whether NO_BACKSLASH_ESCAPES was on when this was parsed.
    #[serde(skip)]
    pub no_backslash_escapes: bool,
}

impl FullTextParserSpec {
    /// The parser `name` of SQL, without parameters.
    #[must_use]
    pub fn by_sql_name(name: &str) -> Self {
        let parser_type = get_full_text_parser_type_by_sql_name(name);
        Self {
            parser_name: if parser_type == full_text_parser_type::INVALID {
                CiString::from(name)
            } else {
                CiString::default()
            },
            ..Self::of_type(parser_type)
        }
    }

    /// The parser of a [`full_text_parser_type`], without parameters.
    #[must_use]
    pub fn of_type(parser_type: &str) -> Self {
        Self {
            parser_name: CiString::default(),
            parser_type: parser_type.to_owned(),
            ngram: None,
            path_hierarchy: None,
            no_backslash_escapes: false,
        }
    }

    /// Go `FullTextParserSpec.ValidateParams`: the first conflict between the
    /// parser and its parameters.
    pub fn validate_params(&self) -> Result<(), String> {
        match self.parser_type.as_str() {
            full_text_parser_type::NGRAM_V1 if self.path_hierarchy.is_some() => {
                Err("fulltext parser NGRAM does not support PATH_HIERARCHY parameters".to_owned())
            }
            full_text_parser_type::PATH_HIERARCHY_V1 if self.ngram.is_some() => {
                Err("fulltext parser PATH_HIERARCHY does not support NGRAM parameters".to_owned())
            }
            full_text_parser_type::STANDARD_V1
            | full_text_parser_type::MULTILINGUAL_V1
            | full_text_parser_type::EXACT_VALUE_V1
                if self.ngram.is_some() || self.path_hierarchy.is_some() =>
            {
                Err(format!(
                    "fulltext parser {} does not support parameters",
                    full_text_parser_sql_name(&self.parser_type)
                ))
            }
            _ => Ok(()),
        }
    }

    /// Go `FullTextParserSpec.Restore`.
    pub(crate) fn restore_into(&self, out: &mut String) {
        if self.parser_type == full_text_parser_type::INVALID && !self.parser_name.original().is_empty() {
            out.push_str(&back_quote(self.parser_name.original()));
        } else {
            out.push_str(full_text_parser_sql_name(&self.parser_type));
        }
        match self.parser_type.as_str() {
            full_text_parser_type::NGRAM_V1 => {
                let Some(ngram) = self.ngram.as_ref().filter(|ngram| !ngram.is_empty()) else {
                    return;
                };
                let params = [
                    ngram.min_gram.map(|value| format!("MIN_GRAM = {value}")),
                    ngram.max_gram.map(|value| format!("MAX_GRAM = {value}")),
                    ngram
                        .granularity
                        .as_ref()
                        .map(|value| format!("GRANULARITY = '{}'", double_quotes(value))),
                    ngram
                        .lower_case
                        .map(|value| format!("LOWER_CASE = {}", if value { "TRUE" } else { "FALSE" })),
                ];
                out.push('(');
                out.push_str(&params.into_iter().flatten().collect::<Vec<_>>().join(", "));
                out.push(')');
            }
            full_text_parser_type::PATH_HIERARCHY_V1 => {
                let Some(delimiter) = self.path_hierarchy.as_ref().and_then(|params| params.delimiter.as_ref()) else {
                    return;
                };
                // The delimiter is written for the SQL mode it was read in.
                let mut delimiter = double_quotes(delimiter);
                if !self.no_backslash_escapes {
                    delimiter = delimiter.replace('\\', "\\\\");
                }
                out.push_str(&format!("(DELIMITER = '{delimiter}')"));
            }
            _ => {}
        }
    }
}

/// Go `ast.FullTextIndexPartSpecification`, as persisted in index job
/// arguments: one column of a full-text index and its parsers.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct FullTextIndexPartSpecification {
    /// The column.
    pub column: Option<Box<crate::ColumnName>>,
    /// The parsers of `WITH (...)`.
    #[serde(default, deserialize_with = "null_as_default")]
    pub parser_specs: Vec<FullTextParserSpec>,
}

fn null_as_default<'de, D: serde::Deserializer<'de>>(source: D) -> Result<Vec<FullTextParserSpec>, D::Error> {
    Ok(Option::deserialize(source)?.unwrap_or_default())
}
