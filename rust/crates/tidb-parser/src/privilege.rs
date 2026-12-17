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

//! GRANT/REVOKE privilege grammar translated from
//! `pkg/parser/grant_revoke_parser.go`.

#[path = "privilege/role_grant.rs"]
mod role_grant;

use tidb_ast::{
    GrantLevel, ObjectTypeType, GrantPrivilege, GrantProxyStmt, GrantStmt, RevokeStmt,
};
use tidb_lexer::TokenKind;
use tidb_lexer::kw;

use crate::{PResult, Parser};

impl<'sql> Parser<'sql> {
    /// Direct translation of Go's special `GRANT PROXY` branch.
    pub(crate) fn parse_grant_proxy_stmt(&mut self) -> PResult<GrantProxyStmt> {
        self.expect_kw(kw::GRANT)?;
        self.expect_kw(kw::PROXY)?;
        self.expect_kw(kw::ON)?;
        let local_user = self.parse_user_spec()?;
        self.expect_kw(kw::TO)?;
        let mut external_users = vec![self.parse_user_spec()?];
        while self.is_op(",") {
            self.advance();
            external_users.push(self.parse_user_spec()?);
        }
        let with_grant = if self.is_kw(kw::WITH) {
            self.advance();
            self.expect_kw(kw::GRANT)?;
            self.expect_kw(kw::OPTION)?;
            true
        } else {
            false
        };
        Ok(GrantProxyStmt {
            local_user,
            external_users,
            with_grant,
        })
    }

    /// Direct translation of Go's `parseShowGrants`: the optional `FOR`
    /// account owns an optional `USING` role list.
    pub(crate) fn parse_show_grants(&mut self) -> PResult<tidb_ast::ShowStmt> {
        self.expect_kw(kw::SHOW)?;
        self.expect_token_literal("GRANTS")?;
        let user = if self.is_kw(kw::FOR) {
            self.advance();
            Some(self.parse_user_spec()?)
        } else {
            None
        };
        let mut roles = Vec::new();
        if self.is_kw(kw::USING) {
            if user.is_none() {
                return Err(self.err_here("SHOW GRANTS USING requires FOR user"));
            }
            self.advance();
            roles.push(self.parse_user_spec()?);
            while self.is_op(",") {
                self.advance();
                roles.push(self.parse_user_spec()?);
            }
        }
        let mut show = tidb_ast::ShowStmt::new(tidb_ast::ShowStmtType::Grants);
        show.user = user;
        show.roles = roles;
        Ok(show)
    }

    /// Direct translation of Go's `parseGrantStmt` privilege branch. It
    /// retains per-account `IDENTIFIED` authentication in the same typed
    /// account payload used by CREATE USER and carries the statement-level
    /// `REQUIRE` TLS payload before the optional grant flag.
    pub(crate) fn parse_grant_privilege_stmt(&mut self) -> PResult<GrantStmt> {
        self.expect_kw(kw::GRANT)?;
        let mut privileges = vec![self.parse_grant_privilege()?];
        while self.is_op(",") {
            self.advance();
            privileges.push(self.parse_grant_privilege()?);
        }
        self.expect_kw(kw::ON)?;
        let object_type = self.parse_grant_object_type();
        let level = self.parse_grant_level()?;
        self.expect_kw(kw::TO)?;
        let mut users = vec![self.parse_create_user_spec()?];
        while self.is_op(",") {
            self.advance();
            users.push(self.parse_create_user_spec()?);
        }
        let tls_options = if self.is_kw(kw::REQUIRE) {
            self.advance();
            self.parse_grant_tls_options()?
        } else {
            Vec::new()
        };
        let with_grant = if self.is_kw(kw::WITH) {
            self.advance();
            self.expect_kw(kw::GRANT)?;
            self.expect_kw(kw::OPTION)?;
            true
        } else {
            false
        };
        Ok(GrantStmt {
            privileges,
            object_type,
            level,
            users,
            tls_options,
            with_grant,
        })
    }

    fn parse_grant_tls_options(&mut self) -> PResult<Vec<tidb_ast::AlterUserTlsOption>> {
        let mut options = Vec::new();
        loop {
            let option = if self.is_kw(kw::NONE) {
                self.advance();
                tidb_ast::AlterUserTlsOption::None
            } else if self.is_kw(kw::SSL) {
                self.advance();
                tidb_ast::AlterUserTlsOption::Ssl
            } else if self.is_kw(kw::X509) {
                self.advance();
                tidb_ast::AlterUserTlsOption::X509
            } else if self.is_kw(kw::CIPHER) {
                self.advance();
                tidb_ast::AlterUserTlsOption::Cipher(self.parse_grant_tls_value()?)
            } else if self.is_kw(kw::ISSUER) {
                self.advance();
                tidb_ast::AlterUserTlsOption::Issuer(self.parse_grant_tls_value()?)
            } else if self.is_kw(kw::SUBJECT) {
                self.advance();
                tidb_ast::AlterUserTlsOption::Subject(self.parse_grant_tls_value()?)
            } else if self.is_kw(kw::SAN) {
                self.advance();
                tidb_ast::AlterUserTlsOption::San(self.parse_grant_tls_value()?)
            } else if self.is_kw(kw::TOKEN_ISSUER) {
                self.advance();
                tidb_ast::AlterUserTlsOption::TokenIssuer(self.parse_grant_tls_value()?)
            } else {
                break;
            };
            let duplicate_simple = matches!(
                option,
                tidb_ast::AlterUserTlsOption::None
                    | tidb_ast::AlterUserTlsOption::Ssl
                    | tidb_ast::AlterUserTlsOption::X509
            ) && options.iter().any(|existing| existing == &option);
            if duplicate_simple {
                return Err(self.err_here("duplicate GRANT TLS option"));
            }
            options.push(option);
            if self.is_kw(kw::AND) {
                self.advance();
            }
        }
        if options.is_empty() {
            return Err(self.err_here("expected GRANT REQUIRE option"));
        }
        Ok(options)
    }

    fn parse_grant_tls_value(&mut self) -> PResult<String> {
        let token = self.peek().clone();
        if token.kind != TokenKind::Str {
            return Err(self.err_here("expected GRANT TLS option string"));
        }
        self.advance();
        Ok(self.decode_string(&token.text))
    }

    /// Direct translation of the privilege branch in Go's `parseRevokeStmt`.
    /// Identifier-only dynamic privileges are retained as a typed
    /// [`GrantPrivilege::dynamic`] payload. Go's `REVOKE ALL, GRANT OPTION
    /// FROM ...` production is converted to the same `RevokeStmt` shape as
    /// the `ON ... FROM ...` branch, with an implicit global level; detect
    /// that exact two-privilege form before requiring `ON`.
    pub(crate) fn parse_revoke_privilege_stmt(&mut self) -> PResult<RevokeStmt> {
        self.expect_kw(kw::REVOKE)?;
        let mut privileges = vec![self.parse_revoke_privilege()?];
        while self.is_op(",") {
            self.advance();
            privileges.push(self.parse_revoke_privilege()?);
        }
        if self.is_kw(kw::FROM) {
            let is_all_grant_option = privileges.len() == 2
                && privileges[0].name == "ALL"
                && privileges[0].columns.is_empty()
                && !privileges[0].dynamic
                && privileges[1].name == "GRANT OPTION"
                && privileges[1].columns.is_empty()
                && !privileges[1].dynamic;
            if !is_all_grant_option {
                return Err(self.err_here("expected ON in REVOKE privilege statement"));
            }
            self.advance();
            let mut users = vec![self.parse_create_user_spec()?];
            while self.is_op(",") {
                self.advance();
                users.push(self.parse_create_user_spec()?);
            }
            return Ok(RevokeStmt {
                privileges,
                object_type: None,
                level: GrantLevel::Global,
                users,
            });
        }
        self.expect_kw(kw::ON)?;
        let object_type = self.parse_grant_object_type();
        let level = self.parse_grant_level()?;
        self.expect_kw(kw::FROM)?;
        let mut users = vec![self.parse_create_user_spec()?];
        while self.is_op(",") {
            self.advance();
            users.push(self.parse_create_user_spec()?);
        }
        Ok(RevokeStmt {
            privileges,
            object_type,
            level,
            users,
        })
    }

    /// Go's `ExtendedPriv` grammar accepts any identifier-only privilege name
    /// on the `REVOKE ... ON ... FROM ...` branch. Keep that arbitrary name
    /// in the typed dynamic payload; executor support remains a separate
    /// capability boundary.
    fn parse_revoke_privilege(&mut self) -> PResult<GrantPrivilege> {
        self.parse_grant_privilege()
    }

    /// Go's shared `parseObjectType` helper for privilege GRANT/REVOKE.
    fn parse_grant_object_type(&mut self) -> Option<ObjectTypeType> {
        if self.is_kw(kw::TABLE) {
            self.advance();
            Some(ObjectTypeType::Table)
        } else if self.is_kw(kw::FUNCTION) {
            self.advance();
            Some(ObjectTypeType::Function)
        } else if self.is_kw(kw::PROCEDURE) {
            self.advance();
            Some(ObjectTypeType::Procedure)
        } else {
            None
        }
    }

    /// Direct translation of Go's `parseGrantLevel`: `*.*`, `*`, `db.*`,
    /// `db.table`, or a single table name.
    fn parse_grant_level(&mut self) -> PResult<GrantLevel> {
        if self.is_op("*") {
            self.advance();
            if self.is_op(".") {
                self.advance();
                self.expect_op("*")?;
                return Ok(GrantLevel::Global);
            }
            return Ok(GrantLevel::Database(None));
        }
        let first = self.parse_name_or_keyword()?;
        if !self.is_op(".") {
            return Ok(GrantLevel::Table {
                database: None,
                table: first,
            });
        }
        self.advance();
        if self.is_op("*") {
            self.advance();
            Ok(GrantLevel::Database(Some(first)))
        } else {
            Ok(GrantLevel::Table {
                database: Some(first),
                table: self.parse_name_or_keyword()?,
            })
        }
    }

    /// Direct translation of Go's `tryParsePrivilege` plus its
    /// `ExtendedPriv` fallback. Dynamic privileges are identifier-only and
    /// restore as the canonical uppercase phrase just like Go's
    /// `format.RestoreCtx.WriteKeyWord` path.
    fn parse_grant_privilege(&mut self) -> PResult<GrantPrivilege> {
        self.parse_privilege(true)
    }

    fn parse_privilege(&mut self, allow_extended: bool) -> PResult<GrantPrivilege> {
        let known_multiword_dynamic = allow_extended
            && ((self.is_kw(kw::LOAD) && self.is_kw_at(1, kw::FROM))
                || (self.is_kw(kw::SELECT) && self.is_kw_at(1, kw::INTO))
                || self.is_kw("INVOKE"));
        // Go master `RoleOrPrivElem`: `"CREATE" | "ALTER" | "DROP"
        // "MASKING" "POLICY"`, a dynamic privilege of three words.
        let masking_policy = (self.is_kw(kw::CREATE) || self.is_kw(kw::ALTER) || self.is_kw(kw::DROP))
            && self.is_kw_at(1, "MASKING")
            && self.is_kw_at(2, "POLICY");
        let (name, dynamic) = if masking_policy {
            let verb = tidb_mysql::to_uppercase(&self.bump().text);
            self.advance();
            self.advance();
            (format!("{verb} MASKING POLICY"), true)
        } else if known_multiword_dynamic {
            let mut words = Vec::new();
            while matches!(self.peek().kind, TokenKind::Ident | TokenKind::Keyword)
                && !self.is_kw(kw::ON)
            {
                words.push(tidb_mysql::to_uppercase(&self.bump().text));
            }
            (words.join(" "), true)
        } else if self.is_kw(kw::ALL) {
            self.advance();
            if self.is_kw(kw::PRIVILEGES) {
                self.advance();
            }
            ("ALL".to_string(), false)
        } else if self.is_kw(kw::SELECT) {
            self.advance();
            ("SELECT".to_string(), false)
        } else if self.is_kw(kw::INSERT) {
            self.advance();
            ("INSERT".to_string(), false)
        } else if self.is_kw(kw::UPDATE) {
            self.advance();
            ("UPDATE".to_string(), false)
        } else if self.is_kw(kw::DELETE) {
            self.advance();
            ("DELETE".to_string(), false)
        } else if self.is_kw(kw::DROP) {
            self.advance();
            if self.is_kw(kw::ROLE) {
                self.advance();
                ("DROP ROLE".to_string(), false)
            } else {
                ("DROP".to_string(), false)
            }
        } else if self.is_kw(kw::GRANT) {
            self.advance();
            self.expect_kw(kw::OPTION)?;
            ("GRANT OPTION".to_string(), false)
        } else if self.is_kw(kw::INDEX) {
            self.advance();
            ("INDEX".to_string(), false)
        } else if self.is_kw(kw::ALTER) {
            self.advance();
            if self.is_kw(kw::ROUTINE) {
                self.advance();
                ("ALTER ROUTINE".to_string(), false)
            } else {
                ("ALTER".to_string(), false)
            }
        } else if self.is_kw(kw::EXECUTE) {
            self.advance();
            ("EXECUTE".to_string(), false)
        } else if self.is_kw(kw::CONFIG) {
            self.advance();
            ("CONFIG".to_string(), false)
        } else if self.is_kw(kw::REFERENCES) {
            self.advance();
            ("REFERENCES".to_string(), false)
        } else if self.is_kw(kw::USAGE) {
            self.advance();
            ("USAGE".to_string(), false)
        } else if self.is_kw(kw::PROCESS) {
            self.advance();
            ("PROCESS".to_string(), false)
        } else if self.is_kw(kw::SUPER) {
            self.advance();
            ("SUPER".to_string(), false)
        } else if self.is_kw(kw::EVENT) {
            self.advance();
            ("EVENT".to_string(), false)
        } else if self.is_kw(kw::FILE) {
            self.advance();
            ("FILE".to_string(), false)
        } else if self.is_kw(kw::TRIGGER) {
            self.advance();
            ("TRIGGER".to_string(), false)
        } else if self.is_kw(kw::SHUTDOWN) {
            self.advance();
            ("SHUTDOWN".to_string(), false)
        } else if self.is_kw(kw::RELOAD) {
            self.advance();
            ("RELOAD".to_string(), false)
        } else if self.is_kw(kw::REPLICATION) {
            self.advance();
            if self.is_kw(kw::CLIENT) {
                self.advance();
                ("REPLICATION CLIENT".to_string(), false)
            } else if self.is_kw(kw::SLAVE) {
                self.advance();
                ("REPLICATION SLAVE".to_string(), false)
            } else {
                return Err(self.err_here("expected CLIENT or SLAVE after REPLICATION"));
            }
        } else if self.is_kw(kw::BINLOG) {
            // MariaDB aliases BINLOG MONITOR to MySQL's REPLICATION CLIENT.
            // Go recognizes this through the standard-privilege branch only
            // when MariaDB compatibility is enabled; BINLOG is a keyword, so
            // it must not fall through to the identifier-only dynamic-
            // privilege grammar in strict MySQL mode.
            if !self.enable_mariadb || !self.is_kw_at(1, kw::MONITOR) {
                return Err(self.err_here("BINLOG MONITOR requires MariaDB compatibility mode"));
            }
            self.advance();
            self.advance();
            ("REPLICATION CLIENT".to_string(), false)
        } else if self.is_kw(kw::CREATE) {
            self.advance();
            if self.is_kw(kw::VIEW) {
                self.advance();
                ("CREATE VIEW".to_string(), false)
            } else if self.is_kw(kw::USER) {
                self.advance();
                ("CREATE USER".to_string(), false)
            } else if self.is_kw(kw::ROLE) {
                self.advance();
                ("CREATE ROLE".to_string(), false)
            } else if self.is_kw(kw::TEMPORARY) {
                self.advance();
                self.expect_kw(kw::TABLES)?;
                ("CREATE TEMPORARY TABLES".to_string(), false)
            } else if self.is_kw(kw::TABLESPACE) {
                self.advance();
                ("CREATE TABLESPACE".to_string(), false)
            } else if self.is_kw(kw::ROUTINE) {
                self.advance();
                ("CREATE ROUTINE".to_string(), false)
            } else {
                ("CREATE".to_string(), false)
            }
        } else if self.is_kw(kw::SHOW) {
            self.advance();
            if self.is_kw(kw::DATABASES) {
                self.advance();
                ("SHOW DATABASES".to_string(), false)
            } else if self.is_kw(kw::VIEW) {
                self.advance();
                ("SHOW VIEW".to_string(), false)
            } else {
                return Err(self.err_here("expected DATABASES or VIEW after SHOW"));
            }
        } else if self.peek().kind == TokenKind::Ident
            && self.peek().text.eq_ignore_ascii_case("OPERATE")
            && self.is_kw_at(1, kw::VIEW)
        {
            // Go's `identifier` arm: OPERATE is no keyword on this branch, so
            // the static `Operate View` privilege is an identifier followed by
            // VIEW (`IsKeyword` compares the literal).
            self.advance();
            self.advance();
            ("OPERATE VIEW".to_string(), false)
        } else if self.is_kw(kw::LOCK) {
            self.advance();
            self.expect_kw(kw::TABLES)?;
            ("LOCK TABLES".to_string(), false)
        } else {
            if !allow_extended {
                return Err(self.err_here("expected a standard privilege"));
            }
            // Go keeps the name as written and every consumer reads
            // `strings.ToUpper` of it (`grantDynamicPriv`, `IsDynamicPrivilege`).
            let mut words = Vec::new();
            while self.peek().kind == TokenKind::Ident {
                words.push(tidb_mysql::to_uppercase(&self.bump().text));
            }
            if words.is_empty() {
                return Err(self.err_here("expected a privilege"));
            }
            (words.join(" "), true)
        };
        let mut columns = Vec::new();
        if self.is_op("(") {
            self.advance();
            columns.push(self.parse_name_or_keyword()?);
            while self.is_op(",") {
                self.advance();
                columns.push(self.parse_name_or_keyword()?);
            }
            self.expect_op(")")?;
        }
        Ok(GrantPrivilege {
            name,
            columns,
            dynamic,
        })
    }
}
