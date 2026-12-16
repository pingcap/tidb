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

//! Optimizer-hint parsing: the `/*+ ... */` comment scanner and the
//! per-hint-name productions it dispatches to.
//!
//! This mirrors Go's SEPARATE hint grammar in `pkg/parser/hintparser.y`,
//! which the main grammar invokes over a hint comment's inner text; here the
//! same split is a nested sub-`Parser` over that text rather than a second
//! generated parser.

use super::*;
use tidb_lexer::kw;

impl<'sql> Parser<'sql> {
    /// Parses one hint inside a `/*+ ... */` comment, dispatching on the
    /// hint's own name — see [`tidb_ast::Hint`]'s own doc for exactly
    /// which names/shapes are modelled. Called on the NESTED sub-`Parser`
    /// [`parse_hint_comment`] constructs over the comment's own inner
    /// text, reusing this same token-cursor infrastructure rather than a
    /// bespoke hint-only lexer/parser.
    fn parse_one_hint(&mut self) -> PResult<Hint> {
        if !matches!(self.peek().kind, TokenKind::Ident | TokenKind::Keyword) {
            return Err(self.err_here("expected an optimizer hint name"));
        }
        let written = self.bump().text.clone();
        // Go `hintTokenMap[strings.ToUpper(lit)]`: Unicode simple uppercase,
        // so `\u{17F}` and `\u{131}` reach the `S` and `I` hint keywords.
        let mut hint = self.parse_named_hint(tidb_mysql::to_uppercase(&written))?;
        if written != hint.name {
            hint.written_name = Some(written.into_owned());
        }
        Ok(hint)
    }

    /// Go `hp.next()` of an unexpected argument token, then
    /// `hp.skipToCloseParen(); return nil`: the hint is dropped with no
    /// warning. Consumes the token and everything through the `)` that closes
    /// the hint (a `)` taken as the unexpected token itself does not count),
    /// and answers the [`DROPPED_HINT`] marker.
    fn drop_hint_to_close_paren(&mut self) -> crate::ParseError {
        if !self.at_eof() {
            self.advance();
        }
        let mut depth = 1;
        while depth > 0 && !self.at_eof() {
            if self.is_op("(") {
                depth += 1;
            } else if self.is_op(")") {
                depth -= 1;
            }
            self.advance();
        }
        crate::ParseError {
            message: DROPPED_HINT.to_owned(),
            offset: self.peek().end_offset,
            near_offset: self.peek().offset,
            terror: None,
            message_follows_near: false,
        }
    }

    /// Go's hint lexer: an identifier is the hint keyword `kw` when
    /// `strings.ToUpper` of its text is (`hintTokenMap[strings.ToUpper(lit)]`).
    fn is_hint_kw(&self, kw: &str) -> bool {
        matches!(self.peek().kind, TokenKind::Ident | TokenKind::Keyword)
            && tidb_mysql::to_uppercase(&self.peek().text) == kw
    }

    /// The production for the hint named `name` (uppercase), whose name
    /// token is already consumed.
    fn parse_named_hint(&mut self, name: String) -> PResult<Hint> {
        match name.as_str() {
            "JOIN_FIXED_ORDER" if !self.is_op("(") => Ok(Hint {
                name,
                written_name: None,
                kind: HintKind::Nullary { qb_name: None },
            }),
            "INL_JOIN"
            | "INL_HASH_JOIN"
            | "INL_MERGE_JOIN"
            | "HASH_JOIN"
            | "HASH_JOIN_BUILD"
            | "HASH_JOIN_PROBE"
            | "BROADCAST_JOIN"
            | "SHUFFLE_JOIN"
            | "SWAP_JOIN_INPUTS"
            | "NO_SWAP_JOIN_INPUTS"
            | "NO_HASH_JOIN"
            | "MERGE_JOIN"
            | "NO_MERGE_JOIN"
            | "TIDB_SMJ"
            | "TIDB_INLJ"
            | "TIDB_HJ"
            | "INDEX_JOIN"
            | "INDEX_HASH_JOIN"
            | "INDEX_MERGE_JOIN"
            | "NO_INDEX_JOIN"
            | "NO_INDEX_HASH_JOIN"
            | "NO_INDEX_MERGE_JOIN" => {
                self.expect_op("(")?;
                // An OPTIONAL leading `@qb_name`, read directly from
                // `pkg/parser/hintparser.go`'s `parseTableLevelHint`
                // (calls the SAME shared `parseQBName()` the
                // `MAX_EXECUTION_TIME`/`NTH_PLAN`/`QB_NAME` arms already
                // use) — see `tidb_ast::HintKind::Tables`'s own doc.
                let qb_name = if self.peek().kind == TokenKind::UserVar {
                    Some(self.bumped_at_name())
                } else {
                    None
                };
                let mut tables = Vec::new();
                if !self.is_op(")") {
                    tables.push(self.parse_hint_table()?);
                    while self.is_op(",") {
                        self.advance();
                        tables.push(self.parse_hint_table()?);
                    }
                }
                self.expect_op(")")?;
                Ok(Hint {
                    name,
                    written_name: None,
                    kind: HintKind::Tables {
                        qb_name,
                        tables: tables.into(),
                    },
                })
            }
            "HYPO_INDEX" => {
                self.expect_op("(")?;
                let qb_name = if self.peek().kind == TokenKind::UserVar {
                    Some(self.bumped_at_name())
                } else {
                    None
                };
                if self.is_op(")") {
                    return Err(self.err_here("expected a table name"));
                }
                let mut tables = vec![self.parse_hint_table()?];
                while self.is_op(",") {
                    self.advance();
                    tables.push(HintTable {
                        db_name: None,
                        name: self.parse_charset_name()?,
                        qb_name: None,
                        partitions: Vec::new(),
                    });
                }
                self.expect_op(")")?;
                Ok(Hint {
                    name,
                    written_name: None,
                    kind: HintKind::Tables {
                        qb_name,
                        tables: tables.into(),
                    },
                })
            }
            // `MERGE` is a genuine PARSE/RESTORE asymmetry in real TiDB,
            // confirmed via `godump restore` after this project's own
            // coverage measurement caught it: it PARSES a table list
            // exactly like `MERGE_JOIN`/etc. above (`MERGE(t1, t2)` is
            // valid grammar), but ALWAYS restores as bare `MERGE()`. The AST
            // retains the parsed tables because `hint.ParsePlanHints` uses
            // their presence to diagnose incorrect MERGE usage; only restore
            // discards them. Real TiDB's own
            // restore code puts `"merge"` in its argument-less bucket
            // even though `parseOneHint` dispatches it through the
            // SAME table-list parser as `MERGE_JOIN`. `NO_MERGE`
            // (distinct from `NO_MERGE_JOIN`, which IS a normal
            // table-list hint) is a genuinely different, real MySQL
            // compatibility hint that real TiDB doesn't support AT ALL
            // — parsed only far enough to skip its own args, producing no
            // hint node.
            "MERGE" => {
                self.expect_op("(")?;
                let qb_name = if self.peek().kind == TokenKind::UserVar {
                    Some(self.bumped_at_name())
                } else {
                    None
                };
                let mut tables = Vec::new();
                if !self.is_op(")") {
                    tables.push(self.parse_hint_table()?);
                    while self.is_op(",") {
                        self.advance();
                        tables.push(self.parse_hint_table()?);
                    }
                }
                self.expect_op(")")?;
                Ok(Hint {
                    name,
                    written_name: None,
                    kind: HintKind::Tables {
                        qb_name,
                        tables: tables.into(),
                    },
                })
            }
            "USE_INDEX"
            | "FORCE_INDEX"
            | "USE_INDEX_MERGE"
            | "IGNORE_INDEX"
            | "INDEX_LOOKUP_PUSHDOWN"
            | "NO_INDEX_LOOKUP_PUSHDOWN"
            | "ORDER_INDEX"
            | "NO_ORDER_INDEX" => {
                self.expect_op("(")?;
                // Direct translation of Go's `parseIndexLevelHint`: every
                // index-level spelling has the SAME optional query-block
                // prefix, one required hint table, optional comma, and
                // optional index-name list.
                let qb_name = if self.peek().kind == TokenKind::UserVar {
                    Some(self.bumped_at_name())
                } else {
                    None
                };
                let table = self.parse_hint_table()?;
                // Optional comma between the table and the index list
                // (confirmed via `godump restore`: both `USE_INDEX(t idx)`
                // and `USE_INDEX(t, idx)` parse and restore identically).
                if self.is_op(",") {
                    self.advance();
                }
                let mut indexes = Vec::new();
                if !self.is_op(")") {
                    indexes.push(self.parse_charset_name()?);
                    while self.is_op(",") {
                        self.advance();
                        indexes.push(self.parse_charset_name()?);
                    }
                }
                self.expect_op(")")?;
                Ok(Hint {
                    name,
                    written_name: None,
                    kind: HintKind::Index {
                        qb_name,
                        table,
                        indexes,
                    },
                })
            }
            // `LEADING` gets its own recursive arm: real TiDB's own
            // `parseLeadingTableList` calls `parseLeadingElement()`
            // unconditionally once before ever checking for a comma, so
            // `LEADING()` (empty) is a parse failure there. The surrounding
            // hint parser converts that failure to the source warning and
            // omits the malformed occurrence.
            // The recursive tree and optional hint-level `@qb` prefix are
            // preserved in `HintKind::Leading` so restore matches Go.
            "LEADING" => {
                self.expect_op("(")?;
                let qb_name = if self.peek().kind == TokenKind::UserVar {
                    Some(self.bumped_at_name())
                } else {
                    None
                };
                let mut elements = vec![self.parse_leading_element()?];
                while self.is_op(",") {
                    self.advance();
                    elements.push(self.parse_leading_element()?);
                }
                self.expect_op(")")?;
                Ok(Hint {
                    name,
                    written_name: None,
                    // Go's `parseLeadingHint` accepts an optional hint-level
                    // QB prefix before the recursive table list. Preserve it
                    // in the same tree instead of flattening nested groups.
                    kind: HintKind::Leading { qb_name, elements },
                })
            }
            "SET_VAR" => {
                self.expect_op("(")?;
                let var_name = self.parse_charset_name()?;
                self.expect_op("=")?;
                let value = self.parse_hint_value()?;
                self.expect_op(")")?;
                Ok(Hint {
                    name,
                    written_name: None,
                    kind: HintKind::SetVar { var_name, value },
                })
            }
            "USE_TOJA" | "USE_CASCADES" => {
                self.expect_op("(")?;
                let qb_name = if self.peek().kind == TokenKind::UserVar {
                    Some(self.bumped_at_name())
                } else {
                    None
                };
                let value = if self.is_hint_kw("TRUE") {
                    self.advance();
                    true
                } else if self.is_hint_kw("FALSE") {
                    self.advance();
                    false
                } else {
                    return Err(self.drop_hint_to_close_paren());
                };
                self.expect_op(")")?;
                Ok(Hint {
                    name,
                    written_name: None,
                    kind: HintKind::Bool { qb_name, value },
                })
            }
            "WRITE_SLOW_LOG" => {
                if !self.is_op("(") {
                    return Ok(Hint {
                        name,
                        written_name: None,
                        kind: HintKind::Nullary { qb_name: None },
                    });
                }
                self.advance();
                // Go `parseBooleanHint`: an optional `@qb` before the value.
                let qb_name = if self.peek().kind == TokenKind::UserVar {
                    Some(self.bumped_at_name())
                } else {
                    None
                };
                let value = if self.is_hint_kw("TRUE") {
                    self.advance();
                    true
                } else if self.is_hint_kw("FALSE") {
                    self.advance();
                    false
                } else {
                    return Err(self.drop_hint_to_close_paren());
                };
                self.expect_op(")")?;
                Ok(Hint {
                    name,
                    written_name: None,
                    kind: HintKind::Bool { qb_name, value },
                })
            }
            // `RESOURCE_GROUP(name)` — a single BARE identifier argument
            // (confirmed via `godump restore`: `RESOURCE_GROUP(default)`
            // parses, so `parse_charset_name` — which accepts any
            // identifier-OR-keyword token, the SAME lenient acceptance
            // `SET_VAR`'s own `var_name` above already relies on — is the
            // right fit, not `parse_name`). No `@qb_name` suffix is accepted
            // here: Go calls `parseIdentifier`, never `parseHintTable`.
            "RESOURCE_GROUP" => {
                self.expect_op("(")?;
                let qb_name = if self.peek().kind == TokenKind::UserVar {
                    Some(self.bumped_at_name())
                } else {
                    None
                };
                let group_name = self.parse_charset_name()?;
                self.expect_op(")")?;
                Ok(Hint {
                    name,
                    written_name: None,
                    kind: HintKind::Name {
                        qb_name,
                        name: group_name,
                    },
                })
            }
            "QUERY_TYPE" => {
                self.expect_op("(")?;
                let qb_name = if self.peek().kind == TokenKind::UserVar {
                    Some(self.bumped_at_name())
                } else {
                    None
                };
                if !self.is_hint_kw("OLAP") && !self.is_hint_kw("OLTP") {
                    return Err(self.drop_hint_to_close_paren());
                }
                // Go keeps the type as written (`ast.NewCIStr(tok.ident)`).
                let value = self.bump().text;
                self.expect_op(")")?;
                Ok(Hint {
                    name,
                    written_name: None,
                    kind: HintKind::Keyword {
                        qb_name,
                        value: value.into_owned(),
                    },
                })
            }
            "MEMORY_QUOTA" => {
                self.expect_op("(")?;
                let qb_name = if self.peek().kind == TokenKind::UserVar {
                    Some(self.bumped_at_name())
                } else {
                    None
                };
                if self.peek().kind != TokenKind::IntLit {
                    return Err(self.drop_hint_to_close_paren());
                }
                let value = self
                    .bump()
                    .text
                    .parse::<u64>()
                    .map_err(|_| self.err_here("invalid memory quota"))?;
                let multiplier = if self.is_hint_kw("MB") {
                    self.advance();
                    1_048_576_u64
                } else if self.is_hint_kw("GB") {
                    self.advance();
                    1_073_741_824_u64
                } else {
                    return Err(self.drop_hint_to_close_paren());
                };
                let bytes = value
                    .checked_mul(multiplier)
                    .and_then(|bytes| i64::try_from(bytes).ok())
                    .ok_or_else(|| self.err_here("memory quota overflow"))?;
                self.expect_op(")")?;
                Ok(Hint {
                    name,
                    written_name: None,
                    kind: HintKind::MemoryQuota { qb_name, bytes },
                })
            }
            "TIME_RANGE" => {
                self.expect_op("(")?;
                if self.peek().kind != TokenKind::Str {
                    return Err(self.err_here("expected TIME_RANGE start string"));
                }
                let from = self.bumped_string();
                self.expect_op(",")?;
                if self.peek().kind != TokenKind::Str {
                    return Err(self.err_here("expected TIME_RANGE end string"));
                }
                let to = self.bumped_string();
                self.expect_op(")")?;
                Ok(Hint {
                    name,
                    written_name: None,
                    kind: HintKind::TimeRange { from, to },
                })
            }
            // `NAME([@qb_name] N)` — an OPTIONAL leading query-block name
            // before a mandatory integer, read directly from real TiDB's
            // own `pkg/parser/hintparser.go`: `parseMaxExecTimeHint`/
            // `parseNthPlanHint` both call the SAME shared `parseQBName()`
            // immediately after `(`, matching `parse_hint_table`'s own
            // `@qb_name` detection (`TokenKind::UserVar`), just in the
            // PREFIX position instead of the suffix — see
            // `tidb_ast::HintKind::Number`'s own doc.
            "MAX_EXECUTION_TIME" | "NTH_PLAN" => {
                self.expect_op("(")?;
                let qb_name = if self.peek().kind == TokenKind::UserVar {
                    Some(self.bumped_at_name())
                } else {
                    None
                };
                if self.peek().kind != TokenKind::IntLit {
                    return Err(self.err_here("expected an integer hint argument"));
                }
                let value: i64 = self
                    .bump()
                    .text
                    .parse()
                    .map_err(|_| self.err_here("invalid integer hint argument"))?;
                self.expect_op(")")?;
                Ok(Hint {
                    name,
                    written_name: None,
                    kind: HintKind::Number { qb_name, value },
                })
            }
            // `QB_NAME(name [, ViewNameList])` — the optional path is
            // dot-separated `name[@sel_N]` or bare `@sel_N` entries.
            // This must not reuse `parse_hint_table`: its `db.table`
            // handling would consume the ViewNameList separator. See
            // `pkg/parser/hintparser.go`'s `parseQBNameHint` and
            // `tidb_ast::HintKind::QbName` for the typed/restoration
            // contract.
            "QB_NAME" => {
                self.expect_op("(")?;
                let qb_name = match self.peek().kind {
                    TokenKind::Ident | TokenKind::Keyword => self.bump().text.into_owned(),
                    TokenKind::CharsetIntroducer => {
                        let token = self.bump();
                        self.source[token.offset..token.end_offset].to_owned()
                    }
                    TokenKind::BitLit
                        if self.peek().text.to_ascii_lowercase().starts_with("0b") =>
                    {
                        self.bump().text.into_owned()
                    }
                    TokenKind::BitLit => {
                        return Err(self.err_here("Cannot use bit-value literal"));
                    }
                    TokenKind::HexLit
                        if self.peek().text.to_ascii_lowercase().starts_with("0x") =>
                    {
                        self.bump().text.into_owned()
                    }
                    TokenKind::HexLit => {
                        return Err(self.err_here("Cannot use hexadecimal literal"));
                    }
                    TokenKind::DecLit | TokenKind::FloatLit => {
                        return Err(self.err_here("Cannot use decimal number"));
                    }
                    _ => return Err(self.err_here("expected a query-block name")),
                };
                let mut views = Vec::new();
                if self.is_op(",") {
                    self.advance();
                    loop {
                        views.push(self.parse_qb_name_view()?);
                        if !self.is_op(".") {
                            break;
                        }
                        self.advance();
                    }
                }
                self.expect_op(")")?;
                Ok(Hint {
                    name,
                    written_name: None,
                    kind: HintKind::QbName { qb_name, views },
                })
            }
            // `READ_FROM_STORAGE([@qb] STORE[t, ...], STORE2[t2, ...],
            // ...)`. Go retains groups parsed before an unknown store and
            // discards the rest of that occurrence.
            "READ_FROM_STORAGE" => {
                self.expect_op("(")?;
                let qb_name = if self.peek().kind == TokenKind::UserVar {
                    Some(self.bumped_at_name())
                } else {
                    None
                };
                let mut groups = Vec::new();
                loop {
                    if !matches!(self.peek().kind, TokenKind::Ident | TokenKind::Keyword) {
                        return Err(self.err_here("expected TIKV or TIFLASH"));
                    }
                    // Go finds the store's token by `strings.ToUpper` and
                    // keeps the name as written (`ast.NewCIStr(storeTok.ident)`);
                    // `ParsePlanHints` then switches on its `.L`.
                    let store = self.bump().text;
                    let token = tidb_mysql::to_uppercase(&store);
                    if token != "TIKV" && token != "TIFLASH" {
                        while !self.at_eof() && !self.is_op(")") {
                            self.advance();
                        }
                        if self.is_op(")") {
                            self.advance();
                        }
                        return Ok(Hint {
                            name,
                            written_name: None,
                            kind: HintKind::ReadFromStorage { qb_name, groups },
                        });
                    }
                    // The bracketed table list is OPTIONAL — real TiDB's
                    // own `parseStorageHint` only enters it via `if
                    // hp.match('[')`, so a bare `TIKV` with no list at
                    // all is also valid grammar (not exercised by the
                    // corpus, but cheap to mirror exactly since it falls
                    // straight out of the same `if`).
                    let mut tables = Vec::new();
                    if self.is_op("[") {
                        self.advance();
                        tables.push(self.parse_hint_table()?);
                        while self.is_op(",") {
                            self.advance();
                            tables.push(self.parse_hint_table()?);
                        }
                        self.expect_op("]")?;
                    }
                    groups.push((store.into_owned(), tables));
                    if !self.is_op(",") {
                        break;
                    }
                    self.advance();
                }
                self.expect_op(")")?;
                Ok(Hint {
                    name,
                    written_name: None,
                    kind: HintKind::ReadFromStorage { qb_name, groups },
                })
            }
            "STREAM_AGG"
            | "HASH_AGG"
            | "MPP_1PHASE_AGG"
            | "MPP_2PHASE_AGG"
            | "AGG_TO_COP"
            | "NO_INDEX_MERGE"
            | "IGNORE_PLAN_CACHE"
            | "LIMIT_TO_COP"
            | "STRAIGHT_JOIN"
            | "READ_CONSISTENT_REPLICA" => {
                // The parens are optional; when present they may contain
                // one query-block name. Restore always shows the parens;
                // see `tidb_ast::HintKind::Nullary`.
                let qb_name = if self.is_op("(") {
                    self.advance();
                    let qb_name = if self.peek().kind == TokenKind::UserVar {
                        Some(self.bumped_at_name())
                    } else {
                        None
                    };
                    self.expect_op(")")?;
                    qb_name
                } else {
                    None
                };
                Ok(Hint {
                    name,
                    written_name: None,
                    kind: HintKind::Nullary { qb_name },
                })
            }
            "SEMI_JOIN_REWRITE" | "NO_DECORRELATE" | "USE_PLAN_CACHE" => {
                self.expect_op("(")?;
                let qb_name = if self.peek().kind == TokenKind::UserVar {
                    Some(self.bumped_at_name())
                } else {
                    None
                };
                self.expect_op(")")?;
                Ok(Hint {
                    name,
                    written_name: None,
                    kind: HintKind::Nullary { qb_name },
                })
            }
            _ => Err(self.err_here("unsupported optimizer hint")),
        }
    }

    /// Parses one hint's table argument: `name [@qb_name]` (see
    /// [`tidb_ast::HintTable`]'s own doc — no partition list, no alias,
    /// unlike a `FROM`-clause [`TableRef`]). The query-block suffix lexes
    /// as a `UserVar` token (`@name`, indistinguishable at the token-kind
    /// level from `@@name`). Decode its payload with the shared `@`-name
    /// helper so bare, quoted, and escaped query-block names all reach the
    /// AST as logical names before restore, matching Go's hint lexer.
    fn parse_hint_table(&mut self) -> PResult<HintTable> {
        let mut name = self.parse_charset_name()?;
        // An optional `db.table` schema qualifier — read directly from
        // `pkg/parser/hintparser.go`'s own `parseHintTable`, which
        // checks for a `.` immediately after the first identifier
        // before ever considering the `@qb_name` suffix below. Every
        // OTHER hint table list in the real-TiDB integration-test
        // corpus this project measures coverage against only ever uses
        // unqualified names, so `db_name` stays `None` there — this is
        // exercised only via `HintKind::ReadFromStorage`'s own corpus
        // target (`` READ_FROM_STORAGE(TIKV[`s`.`t`]) ``).
        let db_name = if self.is_op(".") {
            self.advance();
            let table = self.parse_charset_name()?;
            Some(std::mem::replace(&mut name, table))
        } else {
            None
        };
        let qb_name = if self.peek().kind == TokenKind::UserVar {
            Some(self.bumped_at_name())
        } else {
            None
        };
        let mut partitions = Vec::new();
        if self.is_kw(kw::PARTITION) {
            self.advance();
            self.expect_op("(")?;
            partitions.push(self.parse_charset_name()?);
            while self.is_op(",") {
                self.advance();
                partitions.push(self.parse_charset_name()?);
            }
            self.expect_op(")")?;
        }
        Ok(HintTable {
            db_name,
            name,
            qb_name,
            partitions,
        })
    }

    /// Parses one recursive Go `LeadingList` element: either a plain hint
    /// table or a parenthesized nested list. The nested shape is required for
    /// `LEADING((t1, t2), sub)` and restores with its parentheses intact.
    fn parse_leading_element(&mut self) -> PResult<LeadingElement> {
        if self.is_op("(") {
            self.advance();
            let mut elements = vec![self.parse_leading_element()?];
            while self.is_op(",") {
                self.advance();
                elements.push(self.parse_leading_element()?);
            }
            self.expect_op(")")?;
            Ok(LeadingElement::Group(elements))
        } else {
            Ok(LeadingElement::Table(self.parse_hint_table()?))
        }
    }

    /// Parses one `QB_NAME` ViewNameList entry: `name [@sel_N]` or bare
    /// `@sel_N`. Unlike a general hint-table argument, a dot after this
    /// entry belongs to the ViewNameList itself rather than a schema
    /// qualifier.
    fn parse_qb_name_view(&mut self) -> PResult<HintTable> {
        if self.peek().kind == TokenKind::UserVar {
            return Ok(HintTable {
                db_name: None,
                name: String::new(),
                qb_name: Some(self.bumped_at_name()),
                partitions: Vec::new(),
            });
        }
        let name = self.parse_charset_name()?;
        let qb_name = if self.peek().kind == TokenKind::UserVar {
            Some(self.bumped_at_name())
        } else {
            None
        };
        Ok(HintTable {
            db_name: None,
            name,
            qb_name,
            partitions: Vec::new(),
        })
    }

    /// Skips an optional `(...)` argument group — used by
    /// `parse_hint_comment` when dropping a hint occurrence whose name
    /// real TiDB either doesn't recognize at all, or recognizes but
    /// always treats as unsupported (see that function's own doc).
    /// Depth-tracks nested parens so a paren-heavy argument list (were
    /// one ever present) is skipped past its own true matching close,
    /// not just the first `)` seen.
    fn skip_hint_args(&mut self) {
        if !self.is_op("(") {
            return;
        }
        self.advance(); // (
        let mut depth = 1i32;
        while depth > 0 && !self.at_eof() {
            if self.is_op("(") {
                depth += 1;
            } else if self.is_op(")") {
                depth -= 1;
            }
            self.advance();
        }
    }

    /// Parses a `SET_VAR` hint's own value: a string literal (decoded),
    /// an integer/decimal literal (raw text), an optionally-signed
    /// integer/decimal, or a bare identifier/keyword (`SET_VAR(x=on)`,
    /// `SET_VAR(x=legacy)`) — covering every shape found in real TiDB's
    /// own integration-test corpus. Restore always re-quotes the result
    /// as a string regardless of which of these it came from (see
    /// [`tidb_ast::HintKind::SetVar`]'s own doc), so the exact original
    /// shape doesn't need to be preserved past this point.
    fn parse_hint_value(&mut self) -> PResult<String> {
        match self.peek().kind {
            TokenKind::Str => Ok(self.bumped_string()),
            TokenKind::IntLit => {
                let value = self.bump().text;
                value
                    .parse::<u64>()
                    .map(|_| value.into_owned())
                    .map_err(|_| self.err_here("integer value is out of range"))
            }
            TokenKind::DecLit => {
                let value = self.bump().text;
                if !value.contains(['.', 'e', 'E']) && value.parse::<u64>().is_err() {
                    Err(self.err_here("integer value is out of range"))
                } else {
                    Ok(value.into_owned())
                }
            }
            TokenKind::FloatLit => Ok(self.bump().text.into_owned()),
            TokenKind::Ident | TokenKind::Keyword => Ok(self.bump().text.into_owned()),
            TokenKind::Op if self.is_op("-") || self.is_op("+") => {
                let sign = self.bump().text;
                match self.peek().kind {
                    TokenKind::IntLit | TokenKind::DecLit | TokenKind::FloatLit => {
                        let digits = self.bump().text;
                        Ok(if sign == "-" {
                            format!("-{digits}")
                        } else {
                            digits.into_owned()
                        })
                    }
                    _ => Err(self.err_here("expected a number after +/- in hint value")),
                }
            }
            _ => Err(self.err_here("expected a SET_VAR hint value")),
        }
    }
}

/// One warning or syntax error produced while parsing an optimizer-hint list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HintDiagnostic {
    /// Source-compatible diagnostic text: `[<class>:<code>]<message>` for a
    /// `*terror.Error` (Go's `Error()`), the bare message otherwise.
    pub message: String,
    /// The Go definition the diagnostic is raised as, `None` for a plain one.
    pub terror: Option<&'static tidb_terror::TerrorError>,
}

impl HintDiagnostic {
    /// A diagnostic raised as the Go error `proto` (`ErrX.FastGenByArgs`).
    #[must_use]
    pub fn classed(
        proto: &'static tidb_terror::TerrorError,
        body: impl Into<String>,
    ) -> Self {
        Self {
            message: proto.generate(body).to_string(),
            terror: Some(proto),
        }
    }

    /// A diagnostic that has no Go class.
    #[must_use]
    pub fn plain(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            terror: None,
        }
    }

    /// The message without its `[class:code]` prefix: the text a warning row
    /// carries.
    #[must_use]
    pub fn body(&self) -> &str {
        match self.terror {
            Some(proto) => self
                .message
                .strip_prefix(&format!("[{}]", proto.rfc_code()))
                .unwrap_or(&self.message),
            None => &self.message,
        }
    }
}

/// Complete result of the standalone optimizer-hint parser.
#[derive(Debug, Clone, PartialEq)]
pub struct HintParseResult {
    /// Successfully parsed hints, in source order.
    pub hints: Vec<Hint>,
    /// Recoverable hint diagnostics, in source order.
    pub diagnostics: Vec<HintDiagnostic>,
}

/// Parses one complete `/*+ ... */` optimizer-hint comment.
///
/// This is the Rust-native equivalent of `pkg/parser.ParseHint`: malformed or
/// unsupported hint occurrences produce diagnostics and are skipped while
/// later occurrences remain parseable. `ansi_quotes` mirrors the only SQL-mode
/// bit consulted by the source hint scanner, and `initial_line` is retained in
/// syntax diagnostics for callers embedding a comment in a larger statement.
pub fn parse_hint(
    input: &str,
    ansi_quotes: bool,
    initial_line: usize,
    column_base: usize,
) -> HintParseResult {
    let Some(inner) = input
        .strip_prefix("/*+")
        .and_then(|value| value.strip_suffix("*/"))
    else {
        return HintParseResult {
            hints: Vec::new(),
            diagnostics: vec![hint_syntax_diagnostic(initial_line)],
        };
    };

    let mut parser = Parser::new_hint_with_ansi_quotes(inner, ansi_quotes);
    if let Some(error) = &parser.paren_depth_error {
        return HintParseResult {
            hints: Vec::new(),
            diagnostics: vec![HintDiagnostic::plain(error.message.clone())],
        };
    }
    let mut hints = Vec::new();
    let mut diagnostics = Vec::new();
    while !parser.at_eof() {
        let name = matches!(parser.peek().kind, TokenKind::Ident | TokenKind::Keyword)
            .then(|| tidb_mysql::to_uppercase(&parser.peek().text));

        if let Some(name) = name.as_deref() {
            let source_name = parser.peek().text.clone();
            let unsupported = is_always_unsupported_hint_name(name)
                || (name == "JOIN_FIXED_ORDER" && parser.peek_n(1).text == "(");
            if unsupported {
                parser.bump();
                parser.skip_hint_args();
                diagnostics.push(HintDiagnostic::classed(
                    &crate::parser_errors::ERR_WARN_OPTIMIZER_HINT_UNSUPPORTED_HINT,
                    format!("Optimizer hint {source_name} is not supported by TiDB and is ignored"),
                ));
            } else if !is_recognized_hint_token_name(name) {
                parser.bump();
                if parser.is_op("(") && parser.peek_n(1).text == ")" {
                    parser.bump();
                    // go's hint yacc has no production for an unknown name
                    // over EMPTY parens: the failure anchors at the closing
                    // paren (oracle g-hint: MERGE_JOIN_INTRA_CITY() errors
                    // 1064 `column 34 near ") */"`; AG_TO_COP() `column 22`).
                    let rparen = parser.bump();
                    let column = rparen.end_offset + column_base + 3;
                    let near = format!("{}*/", &inner[rparen.offset..]);
                    diagnostics.push(hint_1064_diagnostic(initial_line, column, &near));
                } else {
                    parser.skip_hint_args();
                    diagnostics.push(HintDiagnostic::classed(
                        &crate::parser_errors::ERR_WARN_OPTIMIZER_HINT_UNSUPPORTED_HINT,
                        format!(
                            "Optimizer hint {source_name} is not supported by TiDB and is ignored"
                        ),
                    ));
                }
            } else {
                parse_standalone_hint_occurrence(
                    &mut parser,
                    &mut hints,
                    &mut diagnostics,
                    initial_line,
                    inner,
                    column_base,
                );
            }
        } else {
            parse_standalone_hint_occurrence(
                &mut parser,
                &mut hints,
                &mut diagnostics,
                initial_line,
                inner,
                column_base,
            );
        }

        if parser.is_op(",") {
            parser.bump();
        }
    }

    // Go `parseHintList`: no hint and no error is `hp.parseError()` at the
    // scanner's position -- EOF, past the closing comment, the same anchor
    // as any other hint error at EOF.
    if hints.is_empty() && diagnostics.is_empty() {
        let column = parser.peek().end_offset + column_base + 5;
        diagnostics.push(hint_1064_diagnostic(initial_line, column, ""));
    }
    HintParseResult { hints, diagnostics }
}

fn parse_standalone_hint_occurrence(
    parser: &mut Parser,
    hints: &mut Vec<Hint>,
    diagnostics: &mut Vec<HintDiagnostic>,
    initial_line: usize,
    inner: &str,
    column_base: usize,
) {
    let start = parser.pos;
    match parser.parse_one_hint() {
        Ok(Hint {
            name,
            written_name,
            kind: HintKind::ReadFromStorage { qb_name, groups },
        }) => {
            hints.extend(groups.into_iter().map(|group| Hint {
                name: name.clone(),
                written_name: written_name.clone(),
                kind: HintKind::ReadFromStorage {
                    qb_name: qb_name.clone(),
                    groups: vec![group],
                },
            }));
        }
        Ok(hint) => hints.push(hint),
        // Go dropped the hint silently and is already past its `)`.
        Err(error) if error.message == DROPPED_HINT => {}
        Err(error) => {
            if matches!(
                error.message.as_str(),
                "Cannot use decimal number"
                    | "Cannot use bit-value literal"
                    | "Cannot use hexadecimal literal"
                    | "integer value is out of range"
            ) {
                diagnostics.push(HintDiagnostic::plain(error.message));
            }
            // go's yacc anchors the hint syntax error at the token it cannot
            // reduce -- for a parenthesized hint, the first argument token or
            // the closing paren (oracle g-hint: MAX_EXECUTION_TIME(abc)
            // errors `column 33 near "abc) */"`, MERGE_JOIN_INTRA_CITY()
            // errors `column 34 near ") */"`). The near restores the `*/`
            // delimiter the inner text strips.
            parser.pos = start;
            parser.bump();
            if parser.is_op("(") {
                parser.bump();
                let anchor = parser.peek();
                let column = anchor.end_offset + column_base + 3;
                let near = format!("{}*/", &inner[anchor.offset..]);
                diagnostics.push(hint_1064_diagnostic(initial_line, column, &near));
            } else {
                let anchor = parser.peek();
                let (column, near) = if parser.at_eof() {
                    // Go's hint scanner consumes the closing comment before
                    // reporting EOF, so its column includes both delimiters.
                    (anchor.end_offset + column_base + 5, String::new())
                } else {
                    (
                        anchor.end_offset + column_base + 3,
                        format!("{}*/", &inner[anchor.offset..]),
                    )
                };
                diagnostics.push(hint_1064_diagnostic(initial_line, column, &near));
            }
            while !parser.at_eof() && !parser.is_op(")") {
                parser.bump();
            }
            if parser.is_op(")") {
                parser.bump();
            }
        }
    }
}

/// The marker [`Parser::drop_hint_to_close_paren`] answers: not an error, a
/// hint Go's parser drops without a warning.
const DROPPED_HINT: &str = "\u{0}dropped optimizer hint";

fn hint_syntax_diagnostic(initial_line: usize) -> HintDiagnostic {
    HintDiagnostic::plain(format!(
        "Optimizer hint syntax error at line {initial_line} "
    ))
}

/// go's 1064 rendering for a hint the yacc cannot reduce: anchored at the
/// failing token with the remaining hint input (the [parser:1064] prefix is
/// what the session's warning decoder splits the class code off).
fn hint_1064_diagnostic(initial_line: usize, column: usize, near: &str) -> HintDiagnostic {
    // go's own rendering carries a trailing space after the quoted near
    // (oracle g-hint: `... near ") */" ` with the space before the row end).
    HintDiagnostic::classed(
        &crate::parser_errors::ERR_PARSE,
        format!(
            "Optimizer hint syntax error at line {initial_line} column {column} near \"{near}\" "
        ),
    )
}

/// Parses a `/*+ ... */` hint comment token's own raw text (INCLUDING the
/// `/*+`/`*/` delimiters, exactly as `tidb_lexer` emits it for a
/// `TokenKind::HintComment` token) into its own hints. Re-lexes the inner
/// text with a fresh, fully self-contained nested [`Parser`] (see its own
/// `new`) rather than a bespoke hint-only lexer, reusing the SAME
/// token-cursor primitives (`peek`/`bump`/`is_kw`/`expect_op`/...) every
/// other parsing function in this crate already uses. The dispatch mirrors
/// the semantic and unsupported-hint cases in `pkg/parser/hintparser.go`.
pub(crate) fn parse_hint_comment(
    text: &str,
    initial_line: usize,
    column_base: usize,
) -> HintParseResult {
    parse_hint(text, false, initial_line, column_base)
}

/// Whether `name` (already uppercased) is one of the ~85 hint names real
/// TiDB's own lexer recognizes as a SPECIAL hint token (`hintTokenMap`,
/// `pkg/parser/misc.go`) — read directly from that map, not guessed.
/// Anything NOT in this list tokenizes as a generic `hintIdentifier`
/// there, which `parseOneHint`'s own `default:` case ALWAYS treats as
/// "warn and drop" — see `Parser::parse_hint_comment`'s own doc for how
/// this is used. Names recognized by the lexer are dispatched by
/// `parse_one_hint` or the source-compatible unsupported-hint bucket.
fn is_recognized_hint_token_name(name: &str) -> bool {
    matches!(
        name,
        "JOIN_FIXED_ORDER"
            | "JOIN_ORDER"
            | "JOIN_PREFIX"
            | "JOIN_SUFFIX"
            | "BKA"
            | "NO_BKA"
            | "BNL"
            | "NO_BNL"
            | "HASH_JOIN"
            | "HASH_JOIN_BUILD"
            | "HASH_JOIN_PROBE"
            | "NO_HASH_JOIN"
            | "MERGE"
            | "NO_MERGE"
            | "INDEX_MERGE"
            | "NO_INDEX_MERGE"
            | "MRR"
            | "NO_MRR"
            | "NO_ICP"
            | "NO_RANGE_OPTIMIZATION"
            | "SKIP_SCAN"
            | "NO_SKIP_SCAN"
            | "SEMIJOIN"
            | "NO_SEMIJOIN"
            | "MAX_EXECUTION_TIME"
            | "SET_VAR"
            | "RESOURCE_GROUP"
            | "QB_NAME"
            | "HYPO_INDEX"
            | "AGG_TO_COP"
            | "LIMIT_TO_COP"
            | "IGNORE_PLAN_CACHE"
            | "WRITE_SLOW_LOG"
            | "HASH_AGG"
            | "MPP_1PHASE_AGG"
            | "MPP_2PHASE_AGG"
            | "IGNORE_INDEX"
            | "INL_HASH_JOIN"
            | "INDEX_HASH_JOIN"
            | "NO_INDEX_HASH_JOIN"
            | "INL_JOIN"
            | "INDEX_JOIN"
            | "NO_INDEX_JOIN"
            | "INL_MERGE_JOIN"
            | "INDEX_MERGE_JOIN"
            | "NO_INDEX_MERGE_JOIN"
            | "MEMORY_QUOTA"
            | "NO_SWAP_JOIN_INPUTS"
            | "QUERY_TYPE"
            | "READ_CONSISTENT_REPLICA"
            | "READ_FROM_STORAGE"
            | "BROADCAST_JOIN"
            | "SHUFFLE_JOIN"
            | "MERGE_JOIN"
            | "NO_MERGE_JOIN"
            | "STREAM_AGG"
            | "SWAP_JOIN_INPUTS"
            | "USE_INDEX_MERGE"
            | "USE_INDEX"
            | "ORDER_INDEX"
            | "NO_ORDER_INDEX"
            | "INDEX_LOOKUP_PUSHDOWN"
            | "NO_INDEX_LOOKUP_PUSHDOWN"
            | "USE_PLAN_CACHE"
            | "USE_TOJA"
            | "TIME_RANGE"
            | "USE_CASCADES"
            | "NTH_PLAN"
            | "FORCE_INDEX"
            | "STRAIGHT_JOIN"
            | "LEADING"
            | "SEMI_JOIN_REWRITE"
            | "NO_DECORRELATE"
            | "TIDB_HJ"
            | "TIDB_INLJ"
            | "TIDB_SMJ"
            | "OLAP"
            | "OLTP"
            | "TIKV"
            | "TIFLASH"
            | "PARTITION"
            | "FALSE"
            | "TRUE"
            | "MB"
            | "GB"
            | "DUPSWEEDOUT"
            | "FIRSTMATCH"
            | "LOOSESCAN"
            | "MATERIALIZATION"
    )
}

/// Whether `name` (already uppercased) is one of the "unsupported MySQL
/// hint" names real TiDB's own `parseOneHint` recognizes by name but
/// ALWAYS routes to `parseUnsupportedHint` (`pkg/parser/hintparser.go`,
/// the `case hintBKA, hintNoBKA, ...:` bucket) — genuinely recognized
/// syntax, but real TiDB itself never attaches any semantic content to
/// it regardless of args, always warn-and-drop. `NO_MERGE` (distinct
/// from the real, content-bearing `NO_MERGE_JOIN`) is the one confirmed
/// via the real corpus (`godump restore`: `merge(q) no_merge(q1)` keeps
/// `MERGE()` but drops `no_merge(q1)` entirely) — the rest of this
/// bucket is included too since it's the SAME verified Go-source case,
/// even though none of those individually appear in the real-TiDB
/// integration-test corpus this project measures coverage against.
fn is_always_unsupported_hint_name(name: &str) -> bool {
    matches!(
        name,
        "BKA"
            | "NO_BKA"
            | "BNL"
            | "NO_BNL"
            | "NO_MERGE"
            | "INDEX_MERGE"
            | "MRR"
            | "NO_MRR"
            | "NO_ICP"
            | "NO_RANGE_OPTIMIZATION"
            | "SKIP_SCAN"
            | "NO_SKIP_SCAN"
            | "SEMIJOIN"
            | "NO_SEMIJOIN"
    )
}
