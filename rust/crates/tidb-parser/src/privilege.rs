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

use tidb_ast::{
    AdminStmt, CreateUserSpec, GrantLevel, GrantPrivilege, GrantProxyStmt, GrantRoleStmt, GrantStmt,
    ObjectTypeType, RevokeRoleStmt, RevokeStmt, RoleIdentity,
};
use tidb_lexer::TokenKind;
use tidb_lexer::kw;

use crate::{PResult, Parser};

/// Go `RoleOrPriv`, one item of a GRANT or REVOKE list before the clause
/// after the list says what the items are.
enum RoleOrPriv {
    /// `PrivElem`.
    Privilege(GrantPrivilege),
    /// `RolenameWithoutIdent`.
    Role(RoleIdentity),
    /// Words that are a dynamic privilege or a role's name.
    Symbols(String),
}

impl RoleOrPriv {
    fn is_privilege(&self, name: &str) -> bool {
        matches!(self, Self::Privilege(privilege) if privilege.name == name && privilege.columns.is_empty())
    }
}

impl<'sql> Parser<'sql> {
    /// Go `WithGrantOptionOpt`: whether the grant can be passed on. The
    /// resource limits are read and mean nothing.
    fn parse_with_grant_option_opt(&mut self) -> PResult<bool> {
        if !self.is_kw(kw::WITH) {
            return Ok(false);
        }
        self.advance();
        let limits = [
            kw::MAX_QUERIES_PER_HOUR,
            kw::MAX_UPDATES_PER_HOUR,
            kw::MAX_CONNECTIONS_PER_HOUR,
            kw::MAX_USER_CONNECTIONS,
        ];
        if limits.into_iter().any(|word| self.is_kw(word)) {
            self.advance();
            self.parse_length_num()?;
            return Ok(false);
        }
        self.expect_kw(kw::GRANT)?;
        self.expect_kw(kw::OPTION)?;
        Ok(true)
    }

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
        let with_grant = self.parse_with_grant_option_opt()?;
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
        self.expect_kw(kw::GRANTS)?;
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
            roles = self.parse_rolename_list()?;
        }
        let mut show = tidb_ast::ShowStmt::new(tidb_ast::ShowStmtType::Grants);
        show.user = user;
        show.roles = roles;
        Ok(show)
    }

    /// Go `GrantStmt` and `GrantRoleStmt`.
    pub(crate) fn parse_grant_stmt(&mut self) -> PResult<AdminStmt> {
        self.expect_kw(kw::GRANT)?;
        let items = self.parse_role_or_priv_list()?;
        if !self.is_kw(kw::ON) {
            self.expect_kw(kw::TO)?;
            let users = self.parse_username_list()?;
            return Ok(AdminStmt::GrantRole(Box::new(GrantRoleStmt {
                roles: self.convert_to_role(items)?,
                users,
            })));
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
            self.parse_require_list()?
        } else {
            Vec::new()
        };
        let with_grant = self.parse_with_grant_option_opt()?;
        Ok(AdminStmt::Grant(Box::new(GrantStmt {
            privileges: self.convert_to_priv(items)?,
            object_type,
            level,
            users,
            tls_options,
            with_grant,
        })))
    }

    fn parse_username_list(&mut self) -> PResult<Vec<tidb_ast::UserSpec>> {
        let mut users = vec![self.parse_user_spec()?];
        while self.is_op(",") {
            self.advance();
            users.push(self.parse_user_spec()?);
        }
        Ok(users)
    }

    /// Go `RevokeStmt` and `RevokeRoleStmt`. `REVOKE ALL, GRANT OPTION FROM
    /// ...` has the role form but revokes privileges at the global level.
    pub(crate) fn parse_revoke_stmt(&mut self) -> PResult<AdminStmt> {
        self.expect_kw(kw::REVOKE)?;
        let items = self.parse_role_or_priv_list()?;
        if self.is_kw(kw::FROM) {
            self.advance();
            let users = self.parse_username_list()?;
            if matches!(items.as_slice(), [all, grant] if all.is_privilege("ALL") && grant.is_privilege("GRANT OPTION")) {
                return Ok(AdminStmt::Revoke(Box::new(RevokeStmt {
                    privileges: self.convert_to_priv(items)?,
                    object_type: None,
                    level: GrantLevel::Global,
                    users: users
                        .into_iter()
                        .map(|user| CreateUserSpec {
                            user,
                            auth: None,
                            dual_password: None,
                        })
                        .collect(),
                })));
            }
            return Ok(AdminStmt::RevokeRole(Box::new(RevokeRoleStmt {
                roles: self.convert_to_role(items)?,
                users,
            })));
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
        Ok(AdminStmt::Revoke(Box::new(RevokeStmt {
            privileges: self.convert_to_priv(items)?,
            object_type,
            level,
            users,
        })))
    }

    /// Go `RoleOrPrivElemList`.
    fn parse_role_or_priv_list(&mut self) -> PResult<Vec<RoleOrPriv>> {
        let mut items = vec![self.parse_role_or_priv()?];
        while self.is_op(",") {
            self.advance();
            items.push(self.parse_role_or_priv()?);
        }
        Ok(items)
    }

    /// The error of a finished statement; a token that cannot follow it comes
    /// first.
    fn err_conversion(&self, message: &str) -> crate::ParseError {
        if self.at_statement_end() {
            self.err_plain(message)
        } else {
            self.err_here(message)
        }
    }

    /// Go `convertToRole`.
    fn convert_to_role(&self, items: Vec<RoleOrPriv>) -> PResult<Vec<RoleIdentity>> {
        items
            .into_iter()
            .map(|item| match item {
                RoleOrPriv::Role(role) => Ok(role),
                RoleOrPriv::Symbols(role) => Ok(RoleIdentity {
                    role,
                    host: "%".to_string(),
                }),
                RoleOrPriv::Privilege(_) => {
                    Err(self.err_conversion("can't convert to RoleIdentity, type *ast.PrivElem"))
                }
            })
            .collect()
    }

    /// Go `convertToPriv`. Go keeps a dynamic privilege's name as written and
    /// every consumer reads `strings.ToUpper` of it (`grantDynamicPriv`,
    /// `IsDynamicPrivilege`, `WriteKeyWord`).
    fn convert_to_priv(&self, items: Vec<RoleOrPriv>) -> PResult<Vec<GrantPrivilege>> {
        items
            .into_iter()
            .map(|item| match item {
                RoleOrPriv::Privilege(privilege) => Ok(privilege),
                RoleOrPriv::Symbols(name) if name.is_empty() => {
                    Err(self.err_conversion("symbols should not be length 0"))
                }
                RoleOrPriv::Symbols(name) => Ok(GrantPrivilege {
                    name: tidb_mysql::to_uppercase(&name),
                    columns: Vec::new(),
                    dynamic: true,
                }),
                RoleOrPriv::Role(_) => {
                    Err(self.err_conversion("can't convert to PrivElem, type *auth.RoleIdentity"))
                }
            })
            .collect()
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
        let first = self.parse_identifier()?;
        if !self.is_op(".") {
            return Ok(GrantLevel::Table {
                database: None,
                table: first,
            });
        }
        self.advance();
        let database = Some(first).filter(|name| !name.is_empty());
        if self.is_op("*") {
            self.advance();
            Ok(GrantLevel::Database(database))
        } else {
            Ok(GrantLevel::Table {
                database,
                table: self.parse_identifier()?,
            })
        }
    }

    /// Go `RoleOrPrivElem`.
    fn parse_role_or_priv(&mut self) -> PResult<RoleOrPriv> {
        let phrases = [
            [kw::CREATE, kw::MASKING, kw::POLICY],
            [kw::ALTER, kw::MASKING, kw::POLICY],
            [kw::DROP, kw::MASKING, kw::POLICY],
            [kw::LOAD, kw::FROM, kw::S3],
            [kw::SELECT, kw::INTO, kw::S3],
        ];
        for phrase in phrases {
            if (0..phrase.len()).all(|at| self.is_kw_at(at, phrase[at])) {
                let words = phrase.map(|_| tidb_mysql::to_uppercase(&self.bump().text));
                return Ok(RoleOrPriv::Symbols(words.join(" ")));
            }
        }
        if self.peek().kind == TokenKind::Str
            || (crate::is_identifier(self.peek()) && self.is_account_host_at(1))
        {
            return Ok(RoleOrPriv::Role(self.parse_rolename()?));
        }
        // Go on as far as one of the phrases does; LOAD starts nothing else.
        let begun = phrases.iter().any(|phrase| {
            self.is_kw(phrase[0]) && (self.is_kw_at(1, phrase[1]) || phrase[0] == kw::LOAD)
        });
        if begun {
            return Err(self.err_in_phrases(
                &phrases.each_ref().map(|phrase| &phrase[..]),
                "expected a privilege",
            ));
        }
        if self.is_plain_name() {
            let mut words = self.parse_identifier()?;
            while self.is_plain_name() {
                words.push(' ');
                words.push_str(&self.parse_identifier()?);
            }
            return Ok(RoleOrPriv::Symbols(words));
        }
        let name = match self.parse_priv_type() {
            // Another keyword is a role name only before its host.
            Err(error) if error.terror.is_none() && crate::is_identifier(self.peek()) => {
                let named = usize::from(!self.is_full_outer_join_at(0));
                return Err(self.err_at(named, "expected a role's host"));
            }
            name => name?,
        };
        let mut columns = Vec::new();
        if self.is_op("(") {
            self.advance();
            columns.push(self.parse_column_name()?);
            while self.is_op(",") {
                self.advance();
                columns.push(self.parse_column_name()?);
            }
            self.expect_op(")")?;
        }
        Ok(RoleOrPriv::Privilege(GrantPrivilege {
            name: name.to_string(),
            columns,
            dynamic: false,
        }))
    }

    /// Go `PrivType`, by the spelling Go restores.
    fn parse_priv_type(&mut self) -> PResult<&'static str> {
        let phrases: &[(&[tidb_lexer::KeywordId], &'static str)] = &[
            (&[kw::ALL, kw::PRIVILEGES], "ALL"),
            (&[kw::ALL], "ALL"),
            (&[kw::ALTER, kw::ROUTINE], "ALTER ROUTINE"),
            (&[kw::ALTER], "ALTER"),
            (&[kw::CREATE, kw::USER], "CREATE USER"),
            (&[kw::CREATE, kw::TABLESPACE], "CREATE TABLESPACE"),
            (&[kw::CREATE, kw::TEMPORARY, kw::TABLES], "CREATE TEMPORARY TABLES"),
            (&[kw::CREATE, kw::VIEW], "CREATE VIEW"),
            (&[kw::CREATE, kw::ROLE], "CREATE ROLE"),
            (&[kw::CREATE, kw::ROUTINE], "CREATE ROUTINE"),
            (&[kw::CREATE], "CREATE"),
            (&[kw::TRIGGER], "TRIGGER"),
            (&[kw::DELETE], "DELETE"),
            (&[kw::DROP, kw::ROLE], "DROP ROLE"),
            (&[kw::DROP], "DROP"),
            (&[kw::PROCESS], "PROCESS"),
            (&[kw::EXECUTE], "EXECUTE"),
            (&[kw::INDEX], "INDEX"),
            (&[kw::INSERT], "INSERT"),
            (&[kw::SELECT], "SELECT"),
            (&[kw::SUPER], "SUPER"),
            (&[kw::SHOW, kw::DATABASES], "SHOW DATABASES"),
            (&[kw::SHOW, kw::VIEW], "SHOW VIEW"),
            (&[kw::UPDATE], "UPDATE"),
            (&[kw::GRANT, kw::OPTION], "GRANT OPTION"),
            (&[kw::REFERENCES], "REFERENCES"),
            (&[kw::REPLICATION, kw::SLAVE], "REPLICATION SLAVE"),
            (&[kw::REPLICATION, kw::CLIENT], "REPLICATION CLIENT"),
            (&[kw::BINLOG, kw::MONITOR], "REPLICATION CLIENT"),
            (&[kw::USAGE], "USAGE"),
            (&[kw::RELOAD], "RELOAD"),
            (&[kw::FILE], "FILE"),
            (&[kw::CONFIG], "CONFIG"),
            (&[kw::LOCK, kw::TABLES], "LOCK TABLES"),
            (&[kw::OPERATE, kw::VIEW], "OPERATE VIEW"),
            (&[kw::EVENT], "EVENT"),
            (&[kw::SHUTDOWN], "SHUTDOWN"),
        ];
        let matched = |words: &[tidb_lexer::KeywordId]| {
            (0..words.len())
                .take_while(|&n| self.is_kw_at(n, words[n]))
                .count()
        };
        // An LALR parser goes on as far as any privilege allows.
        let longest = phrases.iter().map(|(words, _)| matched(words)).max().unwrap_or(0);
        let Some((_, name)) = phrases
            .iter()
            .find(|(words, _)| words.len() == longest && matched(words) == longest)
        else {
            return Err(self.err_at(longest, "expected a privilege"));
        };
        // MariaDB's alias of MySQL's REPLICATION CLIENT.
        if self.is_kw(kw::BINLOG) && !self.enable_mariadb {
            return Err(self.err_coded(
                &crate::parser_errors::ERR_SYNTAX,
                "You have an error in your SQL syntax; check the manual that corresponds \
                 to your MySQL server version for the right syntax to use",
            ));
        }
        for _ in 0..longest {
            self.advance();
        }
        Ok(name)
    }
}
