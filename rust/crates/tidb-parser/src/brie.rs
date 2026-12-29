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

//! Backup/restore grammar transcreated from `pkg/parser/import_brie_parser.go`.

use tidb_ast::{BrieKind, BrieOption, BrieOptionLevel, BrieOptionValue, BrieStmt};
use tidb_lexer::kw;
use tidb_lexer::TokenKind;

use crate::{PResult, Parser};

impl<'sql> Parser<'sql> {
    pub(crate) fn parse_brie_stmt(&mut self) -> PResult<BrieStmt> {
        let kind = if self.is_kw(kw::BACKUP) {
            self.advance();
            BrieKind::Backup
        } else {
            self.expect_kw(kw::RESTORE)?;
            BrieKind::Restore
        };
        if kind == BrieKind::Backup && self.is_kw(kw::LOGS) {
            self.advance();
            self.expect_kw(kw::TO)?;
            let storage = self.parse_string_lit()?;
            return Ok(BrieStmt {
                kind: BrieKind::StreamStart,
                schemas: Vec::new(),
                tables: Vec::new(),
                storage,
                job_id: 0,
                options: self.parse_brie_options()?,
            });
        }
        if kind == BrieKind::Restore && self.is_kw(kw::POINT) {
            self.advance();
            self.expect_kw(kw::FROM)?;
            let storage = self.parse_string_lit()?;
            return Ok(BrieStmt {
                kind: BrieKind::RestorePoint,
                schemas: Vec::new(),
                tables: Vec::new(),
                storage,
                job_id: 0,
                options: self.parse_brie_options()?,
            });
        }

        let mut schemas = Vec::new();
        let mut tables = Vec::new();
        if self.is_kw(kw::DATABASE) || self.is_kw(kw::SCHEMA) {
            self.advance();
            if self.is_op("*") {
                self.advance();
            } else {
                schemas.push(self.parse_identifier()?);
                while self.is_op(",") {
                    self.advance();
                    schemas.push(self.parse_identifier()?);
                }
            }
        } else if self.is_kw(kw::TABLE) {
            self.advance();
            tables.push(self.parse_table_name()?);
            while self.is_op(",") {
                self.advance();
                tables.push(self.parse_table_name()?);
            }
        } else {
            return Err(self.err_here("expected BACKUP/RESTORE DATABASE or TABLE"));
        }
        self.expect_kw(if kind == BrieKind::Backup {
            "TO"
        } else {
            "FROM"
        })?;
        let storage = self.parse_string_lit()?;
        Ok(BrieStmt {
            kind,
            schemas,
            tables,
            storage,
            job_id: 0,
            options: self.parse_brie_options()?,
        })
    }

    pub(crate) fn parse_brie_control(&mut self) -> PResult<BrieStmt> {
        let kind = if self.is_kw(kw::PAUSE) {
            BrieKind::StreamPause
        } else if self.is_kw(kw::RESUME) {
            BrieKind::StreamResume
        } else if self.is_kw(kw::STOP) {
            BrieKind::StreamStop
        } else {
            return Err(self.err_here("expected backup-log control"));
        };
        self.advance();
        self.expect_kw(kw::BACKUP)?;
        self.expect_kw(kw::LOGS)?;
        let options = if kind == BrieKind::StreamPause {
            self.parse_brie_options()?
        } else {
            Vec::new()
        };
        Ok(BrieStmt {
            kind,
            schemas: Vec::new(),
            tables: Vec::new(),
            storage: String::new(),
            job_id: 0,
            options,
        })
    }

    pub(crate) fn parse_purge_backup_logs_stmt(&mut self) -> PResult<BrieStmt> {
        self.expect_kw(kw::PURGE)?;
        self.expect_kw(kw::BACKUP)?;
        self.expect_kw(kw::LOGS)?;
        self.expect_kw(kw::FROM)?;
        let storage = self.parse_string_lit()?;
        Ok(BrieStmt {
            kind: BrieKind::StreamPurge,
            schemas: Vec::new(),
            tables: Vec::new(),
            storage,
            job_id: 0,
            options: self.parse_brie_options()?,
        })
    }

    pub(crate) fn parse_show_brie(&mut self) -> PResult<BrieStmt> {
        self.expect_kw(kw::SHOW)?;
        if self.is_kw(kw::BR) {
            self.advance();
            self.expect_kw(kw::JOB)?;
            let kind = if self.is_kw(kw::QUERY) {
                self.advance();
                BrieKind::ShowQuery
            } else {
                BrieKind::ShowJob
            };
            return Ok(BrieStmt {
                kind,
                schemas: Vec::new(),
                tables: Vec::new(),
                storage: String::new(),
                job_id: self.parse_int64_num()?,
                options: Vec::new(),
            });
        }
        self.expect_kw(kw::BACKUP)?;
        let kind = if self.is_kw(kw::LOGS) {
            self.advance();
            if self.is_kw(kw::STATUS) {
                self.advance();
                BrieKind::StreamStatus
            } else {
                self.expect_kw(kw::METADATA)?;
                BrieKind::StreamMetadata
            }
        } else {
            self.expect_kw(kw::METADATA)?;
            BrieKind::ShowBackupMetadata
        };
        let storage = if matches!(
            kind,
            BrieKind::StreamMetadata | BrieKind::ShowBackupMetadata
        ) {
            self.expect_kw(kw::FROM)?;
            self.parse_string_lit()?
        } else {
            String::new()
        };
        Ok(BrieStmt {
            kind,
            schemas: Vec::new(),
            tables: Vec::new(),
            storage,
            job_id: 0,
            options: Vec::new(),
        })
    }

    pub(crate) fn parse_cancel_brie(&mut self) -> PResult<BrieStmt> {
        self.expect_kw(kw::CANCEL)?;
        self.expect_kw(kw::BR)?;
        self.expect_kw(kw::JOB)?;
        Ok(BrieStmt {
            kind: BrieKind::CancelJob,
            schemas: Vec::new(),
            tables: Vec::new(),
            storage: String::new(),
            job_id: self.parse_int64_num()?,
            options: Vec::new(),
        })
    }

    /// Go `BRIEOptions`.
    fn parse_brie_options(&mut self) -> PResult<Vec<BrieOption>> {
        let mut options = Vec::new();
        while let Some(option) = self.parse_brie_option()? {
            options.push(option);
        }
        Ok(options)
    }

    /// Go `BRIEOption`.
    fn parse_brie_option(&mut self) -> PResult<Option<BrieOption>> {
        let word = self.peek().keyword;
        let name = match word {
            kw::ENCRYPTION_KEYFILE => "ENCRYPTION_KEY_FILE".to_owned(),
            kw::ON => "ON_DUPLICATE".to_owned(),
            _ => self.peek().text.to_ascii_uppercase(),
        };
        let value: fn(&mut Self) -> PResult<BrieOptionValue> = match word {
            kw::CONCURRENCY | kw::RESUME | kw::CHECKSUM_CONCURRENCY | kw::COMPRESSION_LEVEL => {
                |parser| parser.parse_length_num().map(BrieOptionValue::Unsigned)
            }
            kw::SEND_CREDENTIALS_TO_TIKV
            | kw::ONLINE
            | kw::CHECKPOINT
            | kw::SKIP_SCHEMA_FILES
            | kw::STRICT_FORMAT
            | kw::CSV_NOT_NULL
            | kw::CSV_BACKSLASH_ESCAPE
            | kw::CSV_TRIM_LAST_SEPARATORS
            | kw::WAIT_TIFLASH_READY
            | kw::WITH_SYS_TABLE
            | kw::IGNORE_STATS
            | kw::LOAD_STATS => |parser| parser.parse_boolean().map(|on| BrieOptionValue::Unsigned(u64::from(on))),
            kw::TIKV_IMPORTER
            | kw::CSV_SEPARATOR
            | kw::CSV_DELIMITER
            | kw::CSV_NULL
            | kw::COMPRESSION_TYPE
            | kw::ENCRYPTION_METHOD
            | kw::ENCRYPTION_KEYFILE
            | kw::FULL_BACKUP_STORAGE
            | kw::RESTORED_TS
            | kw::START_TS
            | kw::UNTIL_TS
            | kw::GC_TTL => |parser| parser.parse_string_lit().map(BrieOptionValue::String),
            kw::BACKEND | kw::ON_DUPLICATE | kw::ON => Self::parse_brie_keyword_value,
            kw::SNAPSHOT => Self::parse_brie_snapshot,
            kw::LAST_BACKUP => |parser| {
                if parser.peek().kind == TokenKind::Str {
                    return parser.parse_string_lit().map(BrieOptionValue::String);
                }
                parser.parse_length_num().map(BrieOptionValue::Unsigned)
            },
            kw::RATE_LIMIT => |parser| {
                let megabytes = parser.parse_length_num()?;
                parser.expect_kw(kw::MB)?;
                parser.expect_op("/")?;
                parser.expect_kw(kw::SECOND)?;
                Ok(BrieOptionValue::RateLimitBytes(megabytes.wrapping_mul(1 << 20)))
            },
            kw::CSV_HEADER => |parser| {
                if parser.is_kw(kw::FIELDS) || parser.is_kw(kw::COLUMNS) {
                    parser.advance();
                    return Ok(BrieOptionValue::CsvHeaderColumns);
                }
                Ok(match parser.parse_length_num()? {
                    // Go's `BRIECSVHeaderIsColumns`.
                    u64::MAX => BrieOptionValue::CsvHeaderColumns,
                    lines => BrieOptionValue::Unsigned(lines),
                })
            },
            kw::CHECKSUM | kw::ANALYZE => |parser| parser.parse_brie_level().map(BrieOptionValue::Level),
            _ => return Ok(None),
        };
        self.advance();
        if word == kw::ON {
            self.expect_kw(kw::DUPLICATE)?;
        }
        self.accept_eq();
        let value = value(self)?;
        Ok(Some(BrieOption { name, value }))
    }

    /// Go `StringNameOrBRIEOptionKeyword`, in lower case.
    fn parse_brie_keyword_value(&mut self) -> PResult<BrieOptionValue> {
        let value = if self.is_kw(kw::IGNORE) || self.is_kw(kw::REPLACE) {
            self.bump().text.into_owned()
        } else {
            self.parse_string_name()?
        };
        Ok(BrieOptionValue::String(tidb_hack::go_to_lower(value)))
    }

    /// `SNAPSHOT`: a time, a TSO or `n unit AGO`.
    fn parse_brie_snapshot(&mut self) -> PResult<BrieOptionValue> {
        if self.peek().kind == TokenKind::Str {
            return self.parse_string_lit().map(BrieOptionValue::String);
        }
        let number = self.parse_length_num()?;
        let Ok(unit) = self.parse_timestamp_unit() else {
            return Ok(BrieOptionValue::Unsigned(number));
        };
        self.expect_kw(kw::AGO)?;
        // Go `TimeUnitType.Duration`.
        let microseconds: u64 = match unit.as_str() {
            "MICROSECOND" => 1,
            "SECOND" => 1_000_000,
            "MINUTE" => 60_000_000,
            "HOUR" => 3_600_000_000,
            "DAY" => 86_400_000_000,
            "WEEK" => 604_800_000_000,
            _ => {
                return Err(self.err_plain(&format!(
                    "{unit} is not a constant time interval and cannot be used here"
                )))
            }
        };
        Ok(BrieOptionValue::MicrosecondsAgo(number.wrapping_mul(microseconds * 1_000)))
    }

    /// Go `Boolean` or `OptionLevel`.
    fn parse_brie_level(&mut self) -> PResult<BrieOptionLevel> {
        let level = match self.peek().keyword {
            kw::OFF => BrieOptionLevel::Off,
            kw::OPTIONAL => BrieOptionLevel::Optional,
            kw::REQUIRED => BrieOptionLevel::Required,
            _ => {
                return Ok(if self.parse_boolean()? {
                    BrieOptionLevel::Required
                } else {
                    BrieOptionLevel::Off
                })
            }
        };
        self.advance();
        Ok(level)
    }
}
