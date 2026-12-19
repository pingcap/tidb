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

//! Source-shaped result charset policy.
//!
//! This leaf ports the decision boundary in
//! `pkg/format/textrow/result_encoder.go`.  It deliberately does not pretend
//! to be a general character-set conversion library: the currently registered
//! binary/UTF-8/Latin-1 paths are byte preserving (which is also what TiDB's
//! Go implementations do for those paths), while other supported encodings
//! use the complete `pkg/parser/charset` authority in `tidb-datatype`.

use std::{borrow::Cow, fmt};

use tidb_charset::{Charset, Encoding, TransformOp};

/// MySQL's default collation IDs used by TiDB's result metadata path.
///
/// These are collation IDs rather than character-set IDs because the Go
/// `ResultEncoder` receives `dumpCharset`/`UpdateDataEncoding` values from
/// column metadata and resolves them through `GetCharsetInfoByID`.
pub const UTF8MB4_DEFAULT_COLLATION_ID: u16 = 46;
/// The `utf8mb4_general_ci` collation ID.
pub const UTF8MB4_GENERAL_CI_COLLATION_ID: u16 = 45;
/// The `utf8mb4_unicode_ci` collation ID.
pub const UTF8MB4_UNICODE_CI_COLLATION_ID: u16 = 224;
/// The default collation ID for `latin1`.
pub const LATIN1_DEFAULT_COLLATION_ID: u16 = 47;
/// The default collation ID for `ascii`.
pub const ASCII_DEFAULT_COLLATION_ID: u16 = 65;
/// The default collation ID for `utf8`/`utf8mb3`.
pub const UTF8_DEFAULT_COLLATION_ID: u16 = 83;
/// The `utf8_general_ci` collation ID.
pub const UTF8_GENERAL_CI_COLLATION_ID: u16 = 33;
/// The `utf8_unicode_ci` collation ID.
pub const UTF8_UNICODE_CI_COLLATION_ID: u16 = 192;
/// The default collation ID for `binary`.
pub const BINARY_DEFAULT_COLLATION_ID: u16 = 63;
/// The default `gbk_bin` collation ID.
pub const GBK_DEFAULT_COLLATION_ID: u16 = 28;
/// MySQL's GB18030 default collation ID.
pub const GB18030_DEFAULT_COLLATION_ID: u16 = 248;

/// Errors for result charset state that is outside the currently ported
/// column/data registry boundary. Unknown session charset names follow Go's
/// binary fallback and therefore are not errors here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResultEncoderError {
    /// A column collation ID is not registered by the datatype leaf.
    UnsupportedCollationId(u16),
    /// Data encoding was requested before `update_data_encoding` supplied a
    /// column collation.
    DataEncodingUnset,
}

/// Character sets that can be emitted by the result protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResultCharset {
    /// An unregistered result-charset spelling. Go's charset lookup falls
    /// back to its binary encoder while retaining the spelling for the
    /// metadata lookup, which returns charset number zero.
    Unknown,
    /// Byte-oriented binary result data.
    Binary,
    /// Seven-bit ASCII result data.
    Ascii,
    /// Single-byte Latin-1 result data.
    Latin1,
    /// Legacy three-byte UTF-8 result data.
    Utf8,
    /// Four-byte UTF-8 result data.
    Utf8Mb4,
    /// GBK/CP936 result data.
    Gbk,
    /// GB18030-2022 result data.
    Gb18030,
}

impl ResultCharset {
    fn from_datatype(charset: Charset) -> Self {
        match charset {
            Charset::Binary => Self::Binary,
            Charset::Ascii => Self::Ascii,
            Charset::Latin1 => Self::Latin1,
            Charset::Utf8 => Self::Utf8,
            Charset::Utf8Mb4 => Self::Utf8Mb4,
            Charset::Gbk => Self::Gbk,
            Charset::Gb18030 => Self::Gb18030,
        }
    }

    fn encoding(self) -> Encoding {
        match self {
            Self::Ascii => Encoding::Ascii,
            Self::Gbk => Encoding::Gbk,
            Self::Gb18030 => Encoding::Gb18030,
            // TiDB treats UTF-8 as binary and its Latin-1 result encoder
            // passes bytes through. Unknown names also use binary.
            _ => Encoding::Binary,
        }
    }
}

impl fmt::Display for ResultEncoderError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedCollationId(id) => write!(f, "unsupported result collation id {id}"),
            Self::DataEncodingUnset => f.write_str("result data charset was not initialized"),
        }
    }
}

impl std::error::Error for ResultEncoderError {}

/// Go `IsStringColumnType`: whether a MySQL field type is a non-binary
/// string-like type for text-protocol metadata charset rewriting. A vector
/// column pretends to be a non-binary string to the client.
#[allow(non_upper_case_globals)] // Go's constant names
pub fn is_string_column_type(type_code: u8) -> bool {
    use tidb_mysql::{
        TypeBit, TypeBlob, TypeEnum, TypeJSON, TypeLongBlob, TypeMediumBlob, TypeSet, TypeString,
        TypeTiDBVectorFloat32, TypeTinyBlob, TypeVarString, TypeVarchar,
    };
    matches!(
        type_code,
        TypeString
            | TypeVarString
            | TypeVarchar
            | TypeBit
            | TypeTinyBlob
            | TypeMediumBlob
            | TypeLongBlob
            | TypeBlob
            | TypeEnum
            | TypeSet
            | TypeJSON
            | TypeTiDBVectorFloat32
    )
}

/// Encodes text-protocol metadata and row bytes using TiDB's result charset
/// policy.
///
/// `result_charset` is the session `@@character_set_results` value.  An empty
/// value models Go's `isNull` state and therefore leaves data in its column
/// charset.  Callers must call [`Self::update_data_encoding`] once per column
/// before encoding a non-null/non-binary result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResultEncoder {
    result_charset: Option<ResultCharset>,
    data_charset: Option<ResultCharset>,
    data_is_binary: bool,
}

impl ResultEncoder {
    /// Go's `NewResultEncoder("")`: the `@@character_set_results` unset
    /// state, which leaves metadata and data in their column charset.
    #[must_use]
    pub const fn null() -> Self {
        Self {
            result_charset: None,
            data_charset: None,
            data_is_binary: false,
        }
    }

    /// Creates an encoder from a session charset name.
    ///
    /// The empty string is the source null-result state. Charset aliases such
    /// as `utf8mb3` are resolved through the datatype registry. An unknown
    /// spelling follows Go's `FindEncodingTakeUTF8AsNoop` binary fallback and
    /// is retained as [`ResultCharset::Unknown`] for its metadata number.
    pub fn new(result_charset: &str) -> Result<Self, ResultEncoderError> {
        let result_charset = if result_charset.is_empty() {
            None
        } else {
            // Go's FindEncodingTakeUTF8AsNoop returns the binary encoder for
            // an unknown name instead of refusing construction. Keep that
            // fallback distinct from an explicit `binary` result charset:
            // ColumnCharsetID still asks CharsetNameToID and therefore emits
            // zero for an unknown spelling, while binary data uses the
            // column's own charset.
            Some(
                Charset::from_name(result_charset)
                    .map(ResultCharset::from_datatype)
                    .unwrap_or(ResultCharset::Unknown),
            )
        };
        Ok(Self {
            result_charset,
            data_charset: None,
            data_is_binary: false,
        })
    }

    /// Returns the registered session result charset, or `None` for Go's
    /// `@@character_set_results = NULL` state.
    pub const fn result_charset(&self) -> Option<ResultCharset> {
        self.result_charset
    }

    /// Whether a column's bytes can pass through without a charset lookup.
    #[inline]
    pub fn can_skip_data_encoding(&self, collation_id: u16) -> bool {
        match self.result_charset {
            Some(result) if result != ResultCharset::Binary => {
                result.encoding() == Encoding::Binary
            }
            _ => collation_id == UTF8MB4_DEFAULT_COLLATION_ID,
        }
    }

    /// Returns the charset ID advertised in a text-protocol column definition.
    ///
    /// This is the source `ColumnCharsetID` rule: null/empty results,
    /// non-string columns, and binary columns retain `dump_charset`; otherwise
    /// the session result charset's default collation is advertised. An
    /// unknown session spelling produces Go's zero charset number.
    pub fn column_charset_id(&self, dump_charset: u16, is_string_col: bool) -> u16 {
        let Some(result_charset) = self.result_charset else {
            return dump_charset;
        };
        if !is_string_col || dump_charset == BINARY_DEFAULT_COLLATION_ID {
            return dump_charset;
        }
        charset_default_collation_id(result_charset)
    }

    /// Updates the data charset from a source column collation ID.
    ///
    /// TiDB's current result registry supports the binary/ASCII/Latin-1,
    /// UTF-8, and GBK collation rows represented here. Other IDs return an
    /// explicit error until their registry rows and conversion
    /// implementations are ported.
    pub fn update_data_encoding(&mut self, collation_id: u16) -> Result<(), ResultEncoderError> {
        let charset = Charset::from_collation_id(i32::from(collation_id))
            .map(ResultCharset::from_datatype)
            .ok_or(ResultEncoderError::UnsupportedCollationId(collation_id))?;
        self.data_is_binary = charset == ResultCharset::Binary;
        self.data_charset = Some(charset);
        Ok(())
    }

    /// Encodes metadata bytes with `@@character_set_results`.
    ///
    /// Binary and UTF-8 are source no-op paths. ASCII uses Go's replacement
    /// mode (`OpEncodeReplace`) and therefore emits `?` for an invalid group;
    /// the Go implementation logs the conversion error and still returns the
    /// replacement bytes, so this API preserves that behavior.
    pub fn encode_meta(&self, src: &[u8]) -> Result<Vec<u8>, ResultEncoderError> {
        Ok(self.encode_meta_cow(src)?.into_owned())
    }

    /// Encodes metadata bytes, borrowing `src` when they pass through unchanged.
    pub fn encode_meta_cow<'a>(&self, src: &'a [u8]) -> Result<Cow<'a, [u8]>, ResultEncoderError> {
        let charset = self.result_charset.unwrap_or(ResultCharset::Binary);
        Ok(match charset.encoding() {
            Encoding::Binary => Cow::Borrowed(src),
            encoding => encoding.transform_cow(src, TransformOp::ENCODE_REPLACE).0,
        })
    }

    /// Encodes row data using the source column/session precedence rule.
    ///
    /// A null result, a binary session result, or a binary column uses the
    /// column charset. All other columns use the session result charset.
    pub fn encode_data(&self, src: &[u8]) -> Result<Vec<u8>, ResultEncoderError> {
        Ok(self.encode_data_cow(src)?.into_owned())
    }

    /// Encodes row data, borrowing the source bytes when they pass through unchanged.
    pub fn encode_data_cow<'a>(&self, src: &'a [u8]) -> Result<Cow<'a, [u8]>, ResultEncoderError> {
        Ok(match self.data_encoding()? {
            Encoding::Binary => Cow::Borrowed(src),
            encoding => encoding.transform_cow(src, TransformOp::ENCODE_REPLACE).0,
        })
    }

    /// Owned counterpart of [`Self::encode_data`].  The binary prepared-result
    /// writer already owns string cells, so the UTF-8/binary no-op encodings
    /// can retain that allocation instead of cloning every cell once more.
    pub fn encode_data_owned(&self, src: Vec<u8>) -> Result<Vec<u8>, ResultEncoderError> {
        Ok(match self.data_encoding()? {
            Encoding::Binary => src,
            encoding => encoding
                .transform_owned(src, TransformOp::ENCODE_REPLACE)
                .into_parts()
                .0,
        })
    }

    fn data_encoding(&self) -> Result<Encoding, ResultEncoderError> {
        let column = self
            .data_charset
            .ok_or(ResultEncoderError::DataEncodingUnset)?;
        let charset = match self.result_charset {
            Some(result) if result != ResultCharset::Binary && !self.data_is_binary => result,
            _ => column,
        };
        Ok(charset.encoding())
    }
}

fn charset_default_collation_id(charset: ResultCharset) -> u16 {
    match charset {
        ResultCharset::Unknown => 0,
        ResultCharset::Utf8Mb4 => UTF8MB4_DEFAULT_COLLATION_ID,
        ResultCharset::Latin1 => LATIN1_DEFAULT_COLLATION_ID,
        ResultCharset::Ascii => ASCII_DEFAULT_COLLATION_ID,
        ResultCharset::Utf8 => UTF8_DEFAULT_COLLATION_ID,
        ResultCharset::Binary => BINARY_DEFAULT_COLLATION_ID,
        ResultCharset::Gbk => GBK_DEFAULT_COLLATION_ID,
        ResultCharset::Gb18030 => GB18030_DEFAULT_COLLATION_ID,
    }
}

#[cfg(test)]
mod tests {
    use super::{
        is_string_column_type, ResultEncoder, ResultEncoderError, ASCII_DEFAULT_COLLATION_ID,
        BINARY_DEFAULT_COLLATION_ID, GBK_DEFAULT_COLLATION_ID, LATIN1_DEFAULT_COLLATION_ID,
        UTF8MB4_DEFAULT_COLLATION_ID,
    };

    #[test]
    fn source_column_charset_id_preserves_binary_and_non_string_columns() {
        let encoder = ResultEncoder::new("utf8mb4").expect("registered charset");
        assert_eq!(
            encoder.column_charset_id(47, true),
            UTF8MB4_DEFAULT_COLLATION_ID
        );
        assert_eq!(encoder.column_charset_id(47, false), 47);
        assert_eq!(
            encoder.column_charset_id(BINARY_DEFAULT_COLLATION_ID, true),
            BINARY_DEFAULT_COLLATION_ID
        );
        let null_encoder = ResultEncoder::new("").expect("null result charset");
        assert_eq!(null_encoder.column_charset_id(47, true), 47);
    }

    #[test]
    fn source_string_type_partition_matches_result_metadata() {
        for type_code in [
            0x0f, 0xfd, 0xfe, 0x10, 0xf9, 0xfa, 0xfb, 0xfc, 0xf7, 0xf8, 0xf5, 0xe1,
        ] {
            assert!(is_string_column_type(type_code), "type {type_code:#x}");
        }
        assert!(!is_string_column_type(0x03));
    }

    #[test]
    fn source_meta_and_utf8_data_are_byte_preserving() {
        let mut encoder = ResultEncoder::new("utf8mb4").expect("registered charset");
        encoder
            .update_data_encoding(47)
            .expect("latin1 registry row");
        let bytes = [0xff, 0x00, 0xc3, 0x28];
        assert_eq!(encoder.encode_meta(&bytes).unwrap(), bytes);
        assert_eq!(encoder.encode_data(&bytes).unwrap(), bytes);
    }

    #[test]
    fn source_latin1_result_is_byte_preserving() {
        // Go `encodingLatin1.Transform` returns its source: UTF-8 server text
        // (EXPLAIN's tree glyphs) and raw latin1 bytes both go out unchanged
        // under `character_set_results = latin1`.
        let mut encoder = ResultEncoder::new("latin1").expect("registered charset");
        encoder
            .update_data_encoding(UTF8MB4_DEFAULT_COLLATION_ID)
            .expect("utf8mb4 registry row");
        for bytes in ["└─é".as_bytes(), b"\xe9", b"\xff\x00\xc3\x28"] {
            assert_eq!(encoder.encode_meta(bytes).unwrap(), bytes);
            assert_eq!(encoder.encode_data(bytes).unwrap(), bytes);
            assert_eq!(encoder.encode_data_owned(bytes.to_vec()).unwrap(), bytes);
        }
    }

    #[test]
    fn source_binary_result_uses_column_charset_and_ascii_replaces_invalid() {
        let mut binary = ResultEncoder::new("binary").expect("registered charset");
        binary
            .update_data_encoding(ASCII_DEFAULT_COLLATION_ID)
            .expect("ascii registry row");
        // Go's UTF-8 lead-byte grouping treats the truncated `0xffa` suffix
        // as one invalid group, so replacement emits one `?` for the pair.
        assert_eq!(binary.encode_data(b"\xffa").unwrap(), b"?");

        let mut session_utf8 = ResultEncoder::new("utf8mb4").expect("registered charset");
        session_utf8
            .update_data_encoding(BINARY_DEFAULT_COLLATION_ID)
            .expect("binary registry row");
        assert_eq!(session_utf8.encode_data(b"\xffa").unwrap(), b"\xffa");
    }

    #[test]
    fn source_gbk_meta_and_column_precedence_match_go() {
        let encoder = ResultEncoder::new("gbk").expect("GBK is a supported result charset");
        assert_eq!(
            encoder.column_charset_id(47, true),
            GBK_DEFAULT_COLLATION_ID
        );
        assert_eq!(encoder.column_charset_id(47, false), 47);
        assert_eq!(
            encoder.column_charset_id(BINARY_DEFAULT_COLLATION_ID, true),
            63
        );
        assert_eq!(encoder.encode_meta("一".as_bytes()).unwrap(), [0xd2, 0xbb]);
    }

    #[test]
    fn source_gbk_replaces_unmappable_euro_and_malformed_utf8() {
        let encoder = ResultEncoder::new("gbk").expect("GBK is a supported result charset");
        assert_eq!(
            encoder.encode_meta("一二三123".as_bytes()).unwrap(),
            [0xd2, 0xbb, 0xb6, 0xfe, 0xc8, 0xfd, b'1', b'2', b'3']
        );
        assert_eq!(encoder.encode_meta("€aÀ".as_bytes()).unwrap(), b"?a?");
        // `encodingUTF8.Peek` groups the invalid 0x80 lead with the following
        // byte before GBK replacement, exactly like `encodingBase.Foreach`.
        assert_eq!(encoder.encode_meta(b"a\x80b").unwrap(), b"a?");
    }

    #[test]
    fn source_gbk_data_obeys_session_and_column_precedence() {
        let mut session_gbk = ResultEncoder::new("gbk").expect("GBK is a supported result charset");
        session_gbk
            .update_data_encoding(LATIN1_DEFAULT_COLLATION_ID)
            .expect("latin1 column");
        assert_eq!(
            session_gbk.encode_data("一".as_bytes()).unwrap(),
            [0xd2, 0xbb]
        );

        let mut binary_session = ResultEncoder::new("binary").expect("binary charset");
        binary_session
            .update_data_encoding(GBK_DEFAULT_COLLATION_ID)
            .expect("GBK column");
        assert_eq!(
            binary_session.encode_data("一".as_bytes()).unwrap(),
            [0xd2, 0xbb]
        );

        let mut null_session = ResultEncoder::new("").expect("NULL result charset");
        null_session
            .update_data_encoding(GBK_DEFAULT_COLLATION_ID)
            .expect("GBK column");
        assert_eq!(
            null_session.encode_data("一".as_bytes()).unwrap(),
            [0xd2, 0xbb]
        );
    }

    #[test]
    fn unsupported_state_is_explicit() {
        let mut encoder = ResultEncoder::new("utf8").expect("registered charset");
        encoder
            .update_data_encoding(33)
            .expect("registered utf8 general-ci row");
        assert_eq!(
            encoder.update_data_encoding(999),
            Err(ResultEncoderError::UnsupportedCollationId(999))
        );
        let unset = ResultEncoder::new("utf8").expect("registered charset");
        assert_eq!(
            unset.encode_data(b"x"),
            Err(ResultEncoderError::DataEncodingUnset)
        );
    }
}
