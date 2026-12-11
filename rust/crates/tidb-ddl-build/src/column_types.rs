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

//! The charset/collation precedence a table and its columns are built under,
//! over Go's string-named charset registry:
//!
//! * [`resolve_charset_collation`] -- Go `ResolveCharsetCollation`
//!   (`pkg/ddl/executor.go:916`), the first non-empty pair of an ordered list
//!   wins, else the server default;
//! * [`get_charset_and_collate_in_table_option`] -- Go
//!   `GetCharsetAndCollateInTableOption` (`executor.go:1582`), the pair a
//!   statement's table options settle to;
//! * [`get_charset_and_collate_in_column_def`] and
//!   [`overwrite_collation_with_binary_flag`] -- Go `pkg/ddl/add_column.go`'s
//!   column-level halves;
//! * [`get_default_collation`] -- Go `GetDefaultCollation`, which is where
//!   `@@default_collation_for_utf8mb4` enters.
//!
//! The parser in Go refuses an unknown charset or collation name before DDL
//! sees it (1115 / 1273); this port's parser keeps the written name, so the
//! lookups here raise those same errors and return the CANONICAL name, which
//! is what Go's parser would have stored. The type half (`types.StrToType`
//! plus `setCharsetCollationFlenDecimal`) lives in
//! [`crate::column_field_type`].

use std::borrow::Cow;

use tidb_ast::{ColumnDef, ColumnOption, TableOption};
use tidb_charset::CollationInfo;
use tidb_datatype::FieldTypeCode;
use tidb_terror::MysqlError;

/// Go `charset.GetCharsetInfo` as a DDL statement reaches it: a name Go's
/// parser would have refused is `ErrUnknownCharacterSet` (1115).
fn unknown_charset(name: &str) -> MysqlError {
    MysqlError::from_terror(
        &tidb_dbterror::ERR_UNKNOWN_CHARACTER_SET.gen_with_stack_by_args(&[name.into()]),
    )
}

/// Canonical charset and collation names, borrowed when their storage permits.
pub type CharsetCollation<'a> = (Cow<'a, str>, Cow<'a, str>);

fn charset_names<'a>(
    name: &str,
    session_default: &'a str,
) -> Result<CharsetCollation<'a>, MysqlError> {
    let (charset, collation) =
        tidb_charset::charset::charset_names(name).map_err(|_| unknown_charset(name))?;
    let override_name = get_default_collation_for_utf8mb4(&charset, session_default);
    if !override_name.is_empty() {
        return Ok((charset, Cow::Borrowed(override_name)));
    }
    Ok((charset, collation))
}

fn collation_names(name: &str) -> Result<CharsetCollation<'static>, MysqlError> {
    if let Some(tag) = tidb_charset::charset::builtin_collation_by_name(name) {
        return Ok((
            Cow::Borrowed(tag.charset().name()),
            Cow::Borrowed(tag.name()),
        ));
    }
    let row = get_collation_by_name(name)?;
    Ok((Cow::Owned(row.charset_name), Cow::Owned(row.name)))
}

fn into_owned((charset, collation): CharsetCollation<'_>) -> (String, String) {
    (charset.into_owned(), collation.into_owned())
}

/// Go `collate.GetCollationByName`: an unknown name is `ErrUnknownCollation`
/// (1273), and with the new collation framework enabled a collation without
/// its own implementation is `ErrUnsupportedCollation` (1273).
pub fn get_collation_by_name(name: &str) -> Result<CollationInfo, MysqlError> {
    tidb_datatype::get_supported_collation_by_name(name).map_err(|error| match error {
        tidb_datatype::CollationError::UnsupportedCollation(name) => MysqlError::from_terror(
            &tidb_datatype::collate_errors::ERR_UNSUPPORTED_COLLATION
                .gen_with_stack_by_args(&[name.into()]),
        ),
        tidb_datatype::CollationError::Registry(_) => MysqlError::from_terror(
            &tidb_dbterror::ERR_UNKNOWN_COLLATION.gen_with_stack_by_args(&[name.into()]),
        ),
    })
}

/// Go `getDefaultCollationForUTF8MB4`: `@@default_collation_for_utf8mb4` for
/// utf8mb4, empty for every other charset.
#[must_use]
pub fn get_default_collation_for_utf8mb4<'a>(cs: &str, default_utf8mb4_coll: &'a str) -> &'a str {
    if cs == "utf8mb4" {
        default_utf8mb4_coll
    } else {
        ""
    }
}

/// Go `GetDefaultCollation`: the default collation of `cs`, which for utf8mb4
/// is `@@default_collation_for_utf8mb4`.
///
/// # Errors
///
/// 1115 for an unknown charset.
pub fn get_default_collation(
    cs: &str,
    default_utf8mb4_collation: &str,
) -> Result<String, MysqlError> {
    get_default_collation_ref(cs, default_utf8mb4_collation).map(Cow::into_owned)
}

/// Returns the default collation, borrowing the session or registry name when possible.
pub fn get_default_collation_ref<'a>(
    cs: &str,
    default_utf8mb4_collation: &'a str,
) -> Result<Cow<'a, str>, MysqlError> {
    if cs == "utf8mb4" && !default_utf8mb4_collation.is_empty() {
        return Ok(Cow::Borrowed(default_utf8mb4_collation));
    }
    tidb_charset::charset::default_collation_name(cs).map_err(|_| unknown_charset(cs))
}

/// Go `ResolveCharsetCollation`: the first `(charset, collate)` pair of
/// `charset_opts` with either side set decides -- a collation names its own
/// charset and must agree with a charset written beside it, a charset alone
/// takes its default collation -- and when every pair is empty the server
/// default (`utf8mb4`, `@@default_collation_for_utf8mb4` or `utf8mb4_bin`).
///
/// # Errors
///
/// 1273 for an unknown or unsupported collation, 1253 for a collation of
/// another charset, 1115 for an unknown charset.
pub fn resolve_charset_collation(
    charset_opts: &[(&str, &str)],
    utf8mb4_default_coll: &str,
) -> Result<(String, String), MysqlError> {
    resolve_charset_collation_ref(charset_opts, utf8mb4_default_coll).map(into_owned)
}

/// Resolves names for callers that only read the resulting pair.
pub fn resolve_charset_collation_ref<'a>(
    charset_opts: &[(&str, &str)],
    utf8mb4_default_coll: &'a str,
) -> Result<CharsetCollation<'a>, MysqlError> {
    for &(chs, col) in charset_opts {
        if !col.is_empty() {
            let pair = collation_names(col)?;
            if !chs.is_empty() && !(matches!(pair.0, Cow::Borrowed(_)) && pair.0 == chs) {
                // Rust's parser preserves the written charset. Resolve aliases
                // before comparing it to the registry's canonical spelling.
                let canonical = tidb_charset::charset::charset_names(chs)
                    .map_or(Cow::Borrowed(chs), |(name, _)| name);
                if pair.0 != canonical {
                    return Err(MysqlError::from_terror(
                        &tidb_dbterror::ERR_COLLATION_CHARSET_MISMATCH
                            .gen_with_stack_by_args(&[col.into(), chs.into()]),
                    ));
                }
            }
            return Ok(pair);
        }
        if !chs.is_empty() {
            return charset_names(chs, utf8mb4_default_coll);
        }
    }
    let (chs, coll) = tidb_charset::get_default_charset_and_collate();
    let coll = if utf8mb4_default_coll.is_empty() {
        coll
    } else {
        utf8mb4_default_coll
    };
    Ok((Cow::Borrowed(chs), Cow::Borrowed(coll)))
}

/// Go `GetCharsetAndCollateInTableOption`: the charset and collation the
/// table options from `start_idx` on settle to, each empty when no option
/// names it. A second charset naming another set is 1302, a charset alone
/// takes its default collation (`@@default_collation_for_utf8mb4` for
/// utf8mb4), and a collation must belong to the charset already named
/// (1253).
///
/// # Errors
///
/// 1115, 1273, 1302 or 1253.
#[inline]
pub fn get_charset_and_collate_in_table_option(
    start_idx: usize,
    options: &[TableOption],
    default_utf8mb4_coll: &str,
) -> Result<(String, String), MysqlError> {
    if start_idx >= options.len() {
        return Ok((String::new(), String::new()));
    }
    get_charset_and_collate_in_table_option_ref(start_idx, options, default_utf8mb4_coll)
        .map(into_owned)
}

/// Resolves table options without copying names needed only during metadata construction.
pub fn get_charset_and_collate_in_table_option_ref<'a>(
    start_idx: usize,
    options: &[TableOption],
    default_utf8mb4_coll: &'a str,
) -> Result<CharsetCollation<'a>, MysqlError> {
    let mut chs = Cow::Borrowed("");
    let mut coll = Cow::Borrowed("");
    for option in options.iter().skip(start_idx) {
        match option {
            TableOption::CharacterSet(name) => {
                let (charset, default) = charset_names(name, default_utf8mb4_coll)?;
                if chs.is_empty() {
                    chs = charset;
                } else if chs != charset {
                    return Err(MysqlError::from_terror(
                        &tidb_dbterror::ERR_CONFLICTING_DECLARATIONS.gen_with_stack_by_args(&[
                            chs.as_ref().into(),
                            charset.as_ref().into(),
                        ]),
                    ));
                }
                if coll.is_empty() {
                    coll = default;
                }
            }
            TableOption::Collate(name) => {
                let (charset, collation) = collation_names(name)?;
                if chs.is_empty() {
                    chs = charset;
                } else if chs != charset {
                    return Err(MysqlError::from_terror(
                        &tidb_dbterror::ERR_COLLATION_CHARSET_MISMATCH.gen_with_stack_by_args(&[
                            collation.as_ref().into(),
                            chs.as_ref().into(),
                        ]),
                    ));
                }
                coll = collation;
            }
            _ => {}
        }
    }
    Ok((chs, coll))
}

/// Go `getCharsetAndCollateInColumnDef` (`pkg/ddl/add_column.go:342`): the
/// column's declared charset, with its default collation, then the LAST
/// `COLLATE` option, which must belong to that charset.
///
/// # Errors
///
/// 1115, 1273 or 1253.
#[inline]
pub fn get_charset_and_collate_in_column_def(
    def: &ColumnDef,
    default_utf8mb4_coll: &str,
) -> Result<(String, String), MysqlError> {
    if def.ty.charset.is_none() && def.options.is_empty() {
        return Ok((String::new(), String::new()));
    }
    get_charset_and_collate_in_column_def_ref(def, default_utf8mb4_coll).map(into_owned)
}

/// Resolves column options for the subsequent table/column precedence check.
pub fn get_charset_and_collate_in_column_def_ref<'a>(
    def: &ColumnDef,
    default_utf8mb4_coll: &'a str,
) -> Result<CharsetCollation<'a>, MysqlError> {
    let (mut chs, mut coll) = match def.ty.charset.as_deref() {
        Some(name) => charset_names(name, default_utf8mb4_coll)?,
        None => (Cow::Borrowed(""), Cow::Borrowed("")),
    };
    for option in &def.options {
        if let ColumnOption::Collate(name) = option {
            let (charset, collation) = collation_names(name)?;
            if chs.is_empty() {
                chs = charset;
            } else if chs != charset {
                return Err(MysqlError::from_terror(
                    &tidb_dbterror::ERR_COLLATION_CHARSET_MISMATCH
                        .gen_with_stack_by_args(&[collation.as_ref().into(), chs.as_ref().into()]),
                ));
            }
            coll = collation;
        }
    }
    Ok((chs, coll))
}

/// Go `OverwriteCollationWithBinaryFlag` (`pkg/ddl/add_column.go:372`): a
/// string column written with the `BINARY` modifier takes its charset's
/// default collation (`*_bin` for the charsets whose default is not), unless
/// the column named both its charset and a collation.
#[must_use]
pub fn overwrite_collation_with_binary_flag(
    col_def: &ColumnDef,
    chs: String,
    coll: String,
    default_utf8mb4_coll: &str,
) -> (String, String) {
    let default = binary_flag_collation(col_def, &chs, default_utf8mb4_coll);
    (chs, default.map_or(coll, Cow::into_owned))
}

pub(crate) fn binary_flag_collation<'a>(
    col_def: &ColumnDef,
    chs: &str,
    default_utf8mb4_coll: &'a str,
) -> Option<Cow<'a, str>> {
    if !col_def.ty.binary || !col_def.ty.type_code().is_some_and(FieldTypeCode::is_string) {
        return None;
    }
    if col_def.ty.charset.is_some()
        && col_def
            .options
            .iter()
            .any(|o| matches!(o, ColumnOption::Collate(_)))
    {
        return None;
    }
    get_default_collation_ref(chs, default_utf8mb4_coll).ok()
}

/// Go `isIntCol`'s type switch. Narrower than
/// [`FieldTypeCode::is_type_integer`]: a `YEAR` primary key is never the INT
/// row handle -- it is clustered as a common handle or not at all.
#[must_use]
pub fn is_int_column_type(code: FieldTypeCode) -> bool {
    matches!(
        code,
        FieldTypeCode::Long
            | FieldTypeCode::LongLong
            | FieldTypeCode::Tiny
            | FieldTypeCode::Short
            | FieldTypeCode::Int24
    )
}
