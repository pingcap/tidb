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

//! Go `TableOption` and `PartDefOption`.

use tidb_ast::{TableOption, Expr};
use tidb_lexer::kw;
use tidb_lexer::TokenKind;

use crate::{prec, PResult, Parser};

impl<'sql> Parser<'sql> {
    /// Whether Go's `TableOption` starts here.
    pub(crate) fn starts_table_option(&self) -> bool {
        match self.peek().keyword {
            kw::FORCE => {
                self.is_kw_at(1, kw::AUTO_INCREMENT) || self.is_kw_at(1, kw::AUTO_RANDOM_BASE)
            }
            word => TABLE_OPTION_WORDS.contains(&word),
        }
    }

    /// Go `CreateTableOption`: a `TableOption`, or `START TRANSACTION`, which
    /// is refused.
    pub(crate) fn parse_create_table_option(&mut self) -> PResult<Option<TableOption>> {
        if self.is_kw(kw::START) && self.is_kw_at(1, kw::TRANSACTION) {
            return Err(self.err_coded(
                &crate::parser_errors::ERR_SYNTAX,
                "You have an error in your SQL syntax; check the manual that corresponds to \
                 your MySQL server version for the right syntax to use",
            ));
        }
        let option = self.parse_table_option()?;
        if option.is_none() && self.is_kw(kw::START) {
            return Err(self.err_at(1, "expected the rest of a table option"));
        }
        Ok(option)
    }

    /// Go `PartDefOption`, the options a partition also takes. `None` leaves
    /// the token to the caller.
    pub(crate) fn parse_part_def_option(&mut self) -> PResult<Option<TableOption>> {
        Ok(Some(match self.peek().keyword {
            kw::COMMENT => TableOption::Comment(self.table_option_string()?),
            kw::ENGINE => TableOption::Engine(self.table_option_name()?),
            kw::STORAGE => {
                self.advance_to(kw::ENGINE)?;
                TableOption::Engine(self.table_option_name()?)
            }
            kw::ENGINE_ATTRIBUTE => TableOption::EngineAttribute(self.table_option_name()?),
            kw::SECONDARY_ENGINE_ATTRIBUTE => {
                TableOption::SecondaryEngineAttribute(self.table_option_string()?)
            }
            kw::INSERT_METHOD => TableOption::InsertMethod(self.table_option_name()?),
            kw::DATA => {
                self.advance_to(kw::DIRECTORY)?;
                TableOption::DataDirectory(self.table_option_string()?)
            }
            kw::INDEX => {
                self.advance_to(kw::DIRECTORY)?;
                TableOption::IndexDirectory(self.table_option_string()?)
            }
            kw::MAX_ROWS => TableOption::MaxRows(self.table_option_number()?),
            kw::MIN_ROWS => TableOption::MinRows(self.table_option_number()?),
            kw::TABLESPACE => {
                self.advance();
                self.accept_eq();
                TableOption::Tablespace(self.parse_identifier()?)
            }
            kw::NODEGROUP => TableOption::Nodegroup(self.table_option_number()?),
            kw::PLACEMENT => TableOption::PlacementPolicy(self.parse_placement_policy_option()?),
            _ => return Ok(None),
        }))
    }

    /// Go `TableOption`. `None` leaves the token to the caller.
    pub(crate) fn parse_table_option(&mut self) -> PResult<Option<TableOption>> {
        if !self.starts_table_option() {
            if self.is_kw(kw::FORCE) {
                return Err(self.err_at(1, "expected the rest of a table option"));
            }
            return Ok(None);
        }
        let media = self.is_kw(kw::STORAGE) && (self.is_kw_at(1, kw::DISK) || self.is_kw_at(1, kw::MEMORY));
        if !media {
            if let Some(option) = self.parse_part_def_option()? {
                return Ok(Some(option));
            }
        }
        if self.is_kw(kw::DEFAULT) {
            self.advance();
            if !self.starts_charset_kw() && !self.is_kw(kw::COLLATE) {
                return Err(self.err_here("expected CHARACTER SET or COLLATE after DEFAULT"));
            }
        }
        if self.starts_charset_kw() {
            self.parse_charset_kw()?;
            self.accept_eq();
            return Ok(Some(TableOption::CharacterSet(self.parse_charset_name()?)));
        }
        let force = self.is_kw(kw::FORCE);
        if force {
            self.advance();
        }
        let option = match self.peek().keyword {
            kw::COLLATE => {
                self.advance();
                self.accept_eq();
                TableOption::Collate(self.parse_collation_name()?.to_owned())
            }
            kw::AUTO_INCREMENT if force => {
                TableOption::ForceAutoIncrement(self.table_option_number()?)
            }
            kw::AUTO_INCREMENT => TableOption::AutoIncrement(self.table_option_number()?),
            kw::AUTO_RANDOM_BASE if force => {
                TableOption::ForceAutoRandomBase(self.table_option_number()?)
            }
            kw::AUTO_RANDOM_BASE => TableOption::AutoRandomBase(self.table_option_number()?),
            kw::STORAGE_CLASS => {
                TableOption::StorageClass(tidb_hack::go_to_upper(self.table_option_name()?))
            }
            kw::AUTO_ID_CACHE => TableOption::AutoIdCache(self.table_option_number()?),
            kw::AVG_ROW_LENGTH => TableOption::AvgRowLength(self.table_option_number()?),
            kw::CONNECTION => TableOption::Connection(self.table_option_string()?),
            kw::CHECKSUM => TableOption::Checksum(self.table_option_number()?),
            kw::TABLE_CHECKSUM => TableOption::TableChecksum(self.table_option_number()?),
            kw::PASSWORD => TableOption::Password(self.table_option_string()?),
            kw::COMPRESSION => TableOption::Compression(self.table_option_string()?),
            kw::KEY_BLOCK_SIZE => TableOption::KeyBlockSize(self.table_option_number()?),
            kw::DELAY_KEY_WRITE => TableOption::DelayKeyWrite(self.table_option_number()?),
            kw::ROW_FORMAT => {
                self.advance();
                self.accept_eq();
                if !ROW_FORMATS.contains(&self.peek().keyword) {
                    return Err(self.err_here("expected a row format"));
                }
                TableOption::RowFormat(self.bump().text.to_ascii_uppercase())
            }
            kw::STATS_PERSISTENT => {
                self.table_option_number_or_default()?;
                TableOption::StatsPersistent
            }
            kw::PACK_KEYS => {
                self.table_option_number_or_default()?;
                TableOption::PackKeys
            }
            kw::STATS_AUTO_RECALC => {
                let value = self.table_option_number_or_default()?;
                if !matches!(value.as_str(), "DEFAULT" | "0" | "1") {
                    return Err(self.err_action(
                        "The value of STATS_AUTO_RECALC must be one of [0|1|DEFAULT].",
                    ));
                }
                TableOption::StatsAutoRecalc(value)
            }
            kw::STATS_SAMPLE_PAGES => {
                TableOption::StatsSamplePages(self.table_option_number_or_default()?)
            }
            kw::STATS_BUCKETS => TableOption::StatsBuckets(self.table_option_number()?),
            kw::STATS_TOPN => TableOption::StatsTopN(self.table_option_number()?),
            kw::STATS_SAMPLE_RATE => {
                self.advance();
                self.accept_eq();
                TableOption::StatsSampleRate(self.parse_num_text()?)
            }
            kw::STATS_COL_CHOICE => TableOption::StatsColChoice(self.table_option_string()?),
            kw::STATS_COL_LIST => TableOption::StatsColList(self.table_option_string()?),
            kw::SHARD_ROW_ID_BITS => TableOption::ShardRowIdBits(self.table_option_number()?),
            kw::PRE_SPLIT_REGIONS => TableOption::PreSplitRegions(self.table_option_number()?),
            kw::STORAGE => {
                self.advance();
                TableOption::StorageMedia(self.bump().text.to_ascii_uppercase())
            }
            kw::SECONDARY_ENGINE => {
                self.advance();
                self.accept_eq();
                if self.is_kw(kw::NULL) {
                    self.advance();
                    TableOption::SecondaryEngineNull
                } else {
                    TableOption::SecondaryEngine(self.parse_string_name()?)
                }
            }
            kw::UNION => {
                self.advance();
                self.accept_eq();
                self.expect_op("(")?;
                let mut tables = Vec::new();
                while !self.is_op(")") {
                    if !tables.is_empty() {
                        self.expect_op(",")?;
                    }
                    tables.push(self.parse_table_name()?);
                }
                self.advance();
                TableOption::Union(tables)
            }
            kw::ENCRYPTION => {
                self.advance();
                self.accept_eq();
                TableOption::Encryption(self.parse_encryption_opt()?)
            }
            kw::TTL => {
                self.advance();
                self.accept_eq();
                let column = self.parse_identifier()?;
                self.expect_op("+")?;
                self.expect_kw(kw::INTERVAL)?;
                let value = Box::new(self.parse_literal()?);
                let unit = self.parse_time_unit()?;
                TableOption::Ttl {
                    column,
                    value,
                    unit,
                }
            }
            kw::TTL_ENABLE => {
                match self.table_option_string()?.to_ascii_lowercase().as_str() {
                    "on" => TableOption::TtlEnable(true),
                    "off" => TableOption::TtlEnable(false),
                    _ => {
                        return Err(self
                            .err_action("The TTL_ENABLE option has to be set 'ON' or 'OFF'"))
                    }
                }
            }
            kw::TTL_JOB_INTERVAL => {
                let value = self.table_option_string()?;
                crate::parse_config_duration(&value).map_err(|error| {
                    self.err_action(&format!(
                        "The TTL_JOB_INTERVAL option is not a valid duration: {error}"
                    ))
                })?;
                TableOption::TtlJobInterval(value)
            }
            kw::AUTOEXTEND_SIZE => TableOption::AutoextendSize(self.table_option_name()?),
            kw::AFFINITY if self.is_kw_at(1, kw::TABLE) => {
                self.expect_affinity_table_group()?;
                self.accept_eq();
                TableOption::AffinityTableGroup(self.parse_string_name()?)
            }
            kw::AFFINITY => TableOption::Affinity(self.table_option_name()?),
            kw::PAGE_CHECKSUM => TableOption::PageChecksum(self.table_option_number()?),
            kw::PAGE_COMPRESSED => TableOption::PageCompressed(self.table_option_number()?),
            kw::PAGE_COMPRESSION_LEVEL => {
                TableOption::PageCompressionLevel(self.table_option_number()?)
            }
            kw::TRANSACTIONAL => TableOption::Transactional(self.table_option_number()?),
            kw::SEQUENCE => TableOption::Sequence(self.table_option_number()?),
            kw::IETF_QUOTES => TableOption::IetfQuotes(self.table_option_name()?),
            _ => return Err(self.err_here("expected a table option")),
        };
        if let Some(message) = ignored_table_option_warning(&option) {
            self.warn_near_next(message);
        }
        Ok(Some(option))
    }

    /// `KEYWORD EqOpt LengthNum`.
    pub(crate) fn table_option_number(&mut self) -> PResult<String> {
        self.advance();
        self.accept_eq();
        Ok(self.parse_length_num()?.to_string())
    }

    /// `KEYWORD EqOpt {LengthNum | DEFAULT}`.
    fn table_option_number_or_default(&mut self) -> PResult<String> {
        if self.is_kw_at(1, kw::DEFAULT) || (self.is_op_at(1, "=") && self.is_kw_at(2, kw::DEFAULT))
        {
            self.advance();
            self.accept_eq();
            self.advance();
            return Ok("DEFAULT".to_owned());
        }
        self.table_option_number()
    }

    /// Takes the first of an option's two words, before `second`.
    fn advance_to(&mut self, second: tidb_lexer::KeywordId) -> PResult<()> {
        if !self.is_kw_at(1, second) {
            return Err(self.err_at(1, "expected the rest of a table option"));
        }
        self.advance();
        Ok(())
    }

    /// `KEYWORD EqOpt stringLit`.
    fn table_option_string(&mut self) -> PResult<String> {
        let keyword = self.bump().text.into_owned();
        self.accept_eq();
        self.parse_table_option_string(&keyword)
    }

    /// `KEYWORD EqOpt StringName`.
    fn table_option_name(&mut self) -> PResult<String> {
        self.advance();
        self.accept_eq();
        self.parse_string_name()
    }

    /// Go `EncryptionOpt`.
    pub(super) fn parse_encryption_opt(&mut self) -> PResult<String> {
        let value = self.parse_table_option_string("ENCRYPTION")?;
        match value.as_str() {
            "Y" | "y" => {
                self.warn_near_next(
                    "The ENCRYPTION clause is parsed but ignored by all storage engines.",
                );
                return Ok(value);
            }
            "N" | "n" => return Ok(value),
            _ => {}
        }
        Err(self.err_coded(
            &crate::parser_errors::ERR_WRONG_VALUE,
            &format!("Incorrect argument (should be Y or N) value: '{value}'"),
        ))
    }

    /// Go `Literal`, which has no sign.
    pub(crate) fn parse_literal(&mut self) -> PResult<Expr> {
        if self.is_op("+")
            || self.is_op("-")
            || !super::alter::starts_signed_literal(self, 0)
        {
            return Err(self.err_here("expected a literal"));
        }
        self.parse_prefix_expr(prec::NONE)
    }

    pub(super) fn parse_table_option_string(&mut self, keyword: &str) -> PResult<String> {
        let token = self.peek().clone();
        if token.kind != TokenKind::Str {
            return Err(self.err_here(&format!("expected a string literal after {keyword}")));
        }
        self.advance();
        Ok(self.decode_string(&token.text))
    }
}

/// The words that alone start a `TableOption`.
const TABLE_OPTION_WORDS: &[tidb_lexer::KeywordId] = &[
    kw::DATA,
    kw::INDEX,
    kw::AFFINITY,
    kw::AUTOEXTEND_SIZE,
    kw::AUTO_ID_CACHE,
    kw::AUTO_INCREMENT,
    kw::AUTO_RANDOM_BASE,
    kw::AVG_ROW_LENGTH,
    kw::CHAR,
    kw::CHARACTER,
    kw::CHARSET,
    kw::CHECKSUM,
    kw::COLLATE,
    kw::COMMENT,
    kw::COMPRESSION,
    kw::CONNECTION,
    kw::DEFAULT,
    kw::DELAY_KEY_WRITE,
    kw::ENCRYPTION,
    kw::ENGINE,
    kw::ENGINE_ATTRIBUTE,
    kw::IETF_QUOTES,
    kw::INSERT_METHOD,
    kw::KEY_BLOCK_SIZE,
    kw::MAX_ROWS,
    kw::MIN_ROWS,
    kw::NODEGROUP,
    kw::PACK_KEYS,
    kw::PAGE_CHECKSUM,
    kw::PAGE_COMPRESSED,
    kw::PAGE_COMPRESSION_LEVEL,
    kw::PASSWORD,
    kw::PLACEMENT,
    kw::PRE_SPLIT_REGIONS,
    kw::ROW_FORMAT,
    kw::SECONDARY_ENGINE,
    kw::SECONDARY_ENGINE_ATTRIBUTE,
    kw::SEQUENCE,
    kw::SHARD_ROW_ID_BITS,
    kw::STATS_AUTO_RECALC,
    kw::STATS_BUCKETS,
    kw::STATS_COL_CHOICE,
    kw::STATS_COL_LIST,
    kw::STATS_PERSISTENT,
    kw::STATS_SAMPLE_PAGES,
    kw::STATS_SAMPLE_RATE,
    kw::STATS_TOPN,
    kw::STORAGE,
    kw::STORAGE_CLASS,
    kw::TABLESPACE,
    kw::TABLE_CHECKSUM,
    kw::TRANSACTIONAL,
    kw::TTL,
    kw::TTL_ENABLE,
    kw::TTL_JOB_INTERVAL,
    kw::UNION,
];

/// Go `RowFormat`'s values.
const ROW_FORMATS: &[tidb_lexer::KeywordId] = &[
    kw::DEFAULT,
    kw::DYNAMIC,
    kw::FIXED,
    kw::COMPRESSED,
    kw::REDUNDANT,
    kw::COMPACT,
    kw::TOKUDB_DEFAULT,
    kw::TOKUDB_FAST,
    kw::TOKUDB_SMALL,
    kw::TOKUDB_ZLIB,
    kw::TOKUDB_ZSTD,
    kw::TOKUDB_QUICKLZ,
    kw::TOKUDB_LZMA,
    kw::TOKUDB_SNAPPY,
    kw::TOKUDB_UNCOMPRESSED,
];

/// The warning Go's `parseTableOption` raises for a table option it parses
/// but ignores.
fn ignored_table_option_warning(option: &TableOption) -> Option<&'static str> {
    Some(match option {
        TableOption::Password(_) => {
            "The PASSWORD option is parsed but ignored by all storage engines."
        }
        TableOption::Encryption(_) => {
            "The ENCRYPTION option is parsed but ignored by all storage engines."
        }
        TableOption::StatsAutoRecalc(_) => {
            "The STATS_AUTO_RECALC is parsed but ignored by all storage engines."
        }
        TableOption::StatsSamplePages(_) => {
            "The STATS_SAMPLE_PAGES is parsed but ignored by all storage engines."
        }
        TableOption::SecondaryEngine(_) | TableOption::SecondaryEngineNull => {
            "The SECONDARY_ENGINE clause is parsed but ignored by all storage engines."
        }
        TableOption::StorageMedia(_) => {
            "The STORAGE clause is parsed but ignored by all storage engines."
        }
        TableOption::PageChecksum(_) => {
            "The PAGE_CHECKSUM option is parsed but ignored by all storage engines."
        }
        TableOption::PageCompressed(_) => {
            "The PAGE_COMPRESSED option is parsed but ignored by all storage engines."
        }
        TableOption::PageCompressionLevel(_) => {
            "The PAGE_COMPRESSION_LEVEL option is parsed but ignored by all storage engines."
        }
        TableOption::Transactional(_) => {
            "The TRANSACTIONAL option is parsed but ignored by all storage engines."
        }
        TableOption::IetfQuotes(_) => {
            "The IETF_QUOTES option is parsed but ignored by all storage engines."
        }
        TableOption::Sequence(_) => {
            "The SEQUENCE option is parsed but ignored by all storage engines. Use CREATE SEQUENCE instead."
        }
        TableOption::AutoextendSize(_) => {
            "The AUTOEXTEND_SIZE option is parsed but ignored by all storage engines."
        }
        TableOption::Union(_) => "The UNION option is parsed but ignored by all storage engines.",
        _ => return None,
    })
}
