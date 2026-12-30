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

//! Go `pkg/format/textrow/result_encoder.go`: which character set a result's
//! metadata and row data are encoded in.

use std::borrow::Cow;

use tidb_charset::{find_encoding_take_utf8_as_noop, Charset, Encoding, TransformOp};
use tidb_mysql::charset::charset_name_to_id;

/// MySQL's default collation IDs used by TiDB's result metadata path.
///
/// These are collation IDs rather than character-set IDs because the Go
/// `ResultEncoder` receives `dumpCharset`/`UpdateDataEncoding` values from
/// column metadata and resolves them through `GetCharsetInfoByID`.
pub const UTF8MB4_DEFAULT_COLLATION_ID: u16 = tidb_mysql::charset::UTF8MB4DefaultCollationID as u16;
/// The default collation ID for `latin1`.
pub const LATIN1_DEFAULT_COLLATION_ID: u16 = tidb_mysql::charset::Latin1DefaultCollationID as u16;
/// The default collation ID for `ascii`.
pub const ASCII_DEFAULT_COLLATION_ID: u16 = tidb_mysql::charset::ASCIIDefaultCollationID as u16;
/// The default collation ID for `binary`.
pub const BINARY_DEFAULT_COLLATION_ID: u16 = tidb_mysql::charset::BinaryDefaultCollationID as u16;
/// The default `gbk_bin` collation ID.
pub const GBK_DEFAULT_COLLATION_ID: u16 = 28;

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

/// Go `ResultEncoder`: encodes column names and values in
/// `@@character_set_results`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResultEncoder {
    encoding: Encoding,
    /// The encoding of the column being encoded.
    data_encoding: Encoding,
    /// Go `CharsetNameToID(chsName)`: 0 for a name MySQL does not have.
    charset_id: u16,
    is_binary: bool,
    is_null: bool,
    data_is_binary: bool,
}

impl ResultEncoder {
    /// Go's `NewResultEncoder("")`: the `@@character_set_results` unset
    /// state, which leaves metadata and data in their column charset.
    #[must_use]
    pub const fn null() -> Self {
        Self {
            encoding: Encoding::Binary,
            data_encoding: Encoding::Binary,
            charset_id: 0,
            is_binary: false,
            is_null: true,
            data_is_binary: false,
        }
    }

    /// Go `NewResultEncoder`. An unknown name encodes as binary and is
    /// advertised as character set 0, as Go's lookups answer for it.
    #[must_use]
    pub fn new(result_charset: &str) -> Self {
        Self {
            encoding: find_encoding_take_utf8_as_noop(result_charset),
            charset_id: u16::from(charset_name_to_id(result_charset)),
            is_binary: result_charset == "binary",
            is_null: result_charset.is_empty(),
            ..Self::null()
        }
    }

    /// Whether a column's bytes can pass through without a charset lookup.
    #[inline]
    pub fn can_skip_data_encoding(&self, collation_id: u16) -> bool {
        if self.is_null || self.is_binary {
            collation_id == UTF8MB4_DEFAULT_COLLATION_ID
        } else {
            matches!(self.encoding, Encoding::Binary | Encoding::Latin1)
        }
    }

    /// Returns the charset ID advertised in a text-protocol column definition.
    ///
    /// This is the source `ColumnCharsetID` rule: null/empty results,
    /// non-string columns, and binary columns retain `dump_charset`; otherwise
    /// the session result charset's default collation is advertised. An
    /// unknown session spelling produces Go's zero charset number.
    pub fn column_charset_id(&self, dump_charset: u16, is_string_col: bool) -> u16 {
        if self.is_null || !is_string_col || dump_charset == BINARY_DEFAULT_COLLATION_ID {
            return dump_charset;
        }
        self.charset_id
    }

    /// Go `UpdateDataEncoding`: the collation ID of the column whose values
    /// [`Self::encode_data`] encodes next.
    pub fn update_data_encoding(&mut self, collation_id: u16) {
        let charset = Charset::from_collation_id(i32::from(collation_id)).unwrap_or_else(|| {
            tidb_logutil::bg_logger().warn(
                "unknown charset ID",
                &[tidb_logutil::zap_error(&format!("Unknown collation id {collation_id}"))],
            );
            Charset::Utf8Mb4
        });
        self.data_encoding = find_encoding_take_utf8_as_noop(charset.name());
        self.data_is_binary = collation_id == BINARY_DEFAULT_COLLATION_ID;
    }

    /// Go `EncodeMeta`: encodes metadata such as a column name.
    #[must_use]
    pub fn encode_meta<'a>(&self, src: &'a [u8]) -> Cow<'a, [u8]> {
        encode_with(src, self.encoding)
    }

    /// Go `EncodeData`: encodes a row value. The column's character set is
    /// used instead of `@@character_set_results` when that is unset or
    /// binary, or when the column is binary.
    #[must_use]
    pub fn encode_data<'a>(&self, src: &'a [u8]) -> Cow<'a, [u8]> {
        if self.is_null || self.is_binary || self.data_is_binary {
            encode_with(src, self.data_encoding)
        } else {
            encode_with(src, self.encoding)
        }
    }
}

/// Go `encodeWith`: bytes `encoding` cannot represent are replaced.
fn encode_with(src: &[u8], encoding: Encoding) -> Cow<'_, [u8]> {
    encoding.transform_cow(src, TransformOp::ENCODE_REPLACE).0
}

#[cfg(test)]
mod tests {
    use super::{
        is_string_column_type, ResultEncoder, ASCII_DEFAULT_COLLATION_ID,
        BINARY_DEFAULT_COLLATION_ID, GBK_DEFAULT_COLLATION_ID, LATIN1_DEFAULT_COLLATION_ID,
        UTF8MB4_DEFAULT_COLLATION_ID,
    };

    #[test]
    fn source_column_charset_id_preserves_binary_and_non_string_columns() {
        let encoder = ResultEncoder::new("utf8mb4");
        assert_eq!(
            encoder.column_charset_id(47, true),
            UTF8MB4_DEFAULT_COLLATION_ID
        );
        assert_eq!(encoder.column_charset_id(47, false), 47);
        assert_eq!(
            encoder.column_charset_id(BINARY_DEFAULT_COLLATION_ID, true),
            BINARY_DEFAULT_COLLATION_ID
        );
        let null_encoder = ResultEncoder::new("");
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
        let mut encoder = ResultEncoder::new("utf8mb4");
        encoder.update_data_encoding(47);
        let bytes = [0xff, 0x00, 0xc3, 0x28];
        assert_eq!(encoder.encode_meta(&bytes).as_ref(), bytes);
        assert_eq!(encoder.encode_data(&bytes).as_ref(), bytes);
    }

    #[test]
    fn source_latin1_result_is_byte_preserving() {
        // Go `encodingLatin1.Transform` returns its source: UTF-8 server text
        // (EXPLAIN's tree glyphs) and raw latin1 bytes both go out unchanged
        // under `character_set_results = latin1`.
        let mut encoder = ResultEncoder::new("latin1");
        encoder.update_data_encoding(UTF8MB4_DEFAULT_COLLATION_ID);
        for bytes in ["└─é".as_bytes(), b"\xe9", b"\xff\x00\xc3\x28"] {
            assert_eq!(encoder.encode_meta(bytes).as_ref(), bytes);
            assert_eq!(encoder.encode_data(bytes).as_ref(), bytes);
        }
    }

    #[test]
    fn source_binary_result_uses_column_charset_and_ascii_replaces_invalid() {
        let mut binary = ResultEncoder::new("binary");
        binary.update_data_encoding(ASCII_DEFAULT_COLLATION_ID);
        // Go's UTF-8 lead-byte grouping treats the truncated `0xffa` suffix
        // as one invalid group, so replacement emits one `?` for the pair.
        assert_eq!(binary.encode_data(b"\xffa").as_ref(), b"?");

        let mut session_utf8 = ResultEncoder::new("utf8mb4");
        session_utf8.update_data_encoding(BINARY_DEFAULT_COLLATION_ID);
        assert_eq!(session_utf8.encode_data(b"\xffa").as_ref(), b"\xffa");
    }

    #[test]
    fn source_gbk_meta_and_column_precedence_match_go() {
        let encoder = ResultEncoder::new("gbk");
        assert_eq!(
            encoder.column_charset_id(47, true),
            GBK_DEFAULT_COLLATION_ID
        );
        assert_eq!(encoder.column_charset_id(47, false), 47);
        assert_eq!(
            encoder.column_charset_id(BINARY_DEFAULT_COLLATION_ID, true),
            63
        );
        assert_eq!(encoder.encode_meta("一".as_bytes()).as_ref(), [0xd2, 0xbb]);
    }

    #[test]
    fn source_gbk_replaces_unmappable_euro_and_malformed_utf8() {
        let encoder = ResultEncoder::new("gbk");
        assert_eq!(
            encoder.encode_meta("一二三123".as_bytes()).as_ref(),
            [0xd2, 0xbb, 0xb6, 0xfe, 0xc8, 0xfd, b'1', b'2', b'3']
        );
        assert_eq!(encoder.encode_meta("€aÀ".as_bytes()).as_ref(), b"?a?");
        // `encodingUTF8.Peek` groups the invalid 0x80 lead with the following
        // byte before GBK replacement, exactly like `encodingBase.Foreach`.
        assert_eq!(encoder.encode_meta(b"a\x80b").as_ref(), b"a?");
    }

    #[test]
    fn source_gbk_data_obeys_session_and_column_precedence() {
        let mut session_gbk = ResultEncoder::new("gbk");
        session_gbk.update_data_encoding(LATIN1_DEFAULT_COLLATION_ID);
        assert_eq!(
            session_gbk.encode_data("一".as_bytes()).as_ref(),
            [0xd2, 0xbb]
        );

        let mut binary_session = ResultEncoder::new("binary");
        binary_session.update_data_encoding(GBK_DEFAULT_COLLATION_ID);
        assert_eq!(
            binary_session.encode_data("一".as_bytes()).as_ref(),
            [0xd2, 0xbb]
        );

        let mut null_session = ResultEncoder::new("");
        null_session.update_data_encoding(GBK_DEFAULT_COLLATION_ID);
        assert_eq!(
            null_session.encode_data("一".as_bytes()).as_ref(),
            [0xd2, 0xbb]
        );
    }

    /// Go's `GetCharsetInfoByID` answers utf8mb4 with its error, so the
    /// result character set still applies to such a column.
    #[test]
    fn a_column_of_an_unknown_collation_is_read_as_utf8mb4() {
        let mut encoder = ResultEncoder::new("gbk");
        encoder.update_data_encoding(999);
        assert_eq!(encoder.encode_data("一".as_bytes()).as_ref(), [0xd2, 0xbb]);
        let mut encoder = ResultEncoder::new("");
        encoder.update_data_encoding(999);
        assert_eq!(encoder.encode_data("一".as_bytes()).as_ref(), "一".as_bytes());
    }
}
