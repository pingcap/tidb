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

//! Account DDL and authentication grammar translated from
//! `pkg/parser/ddl_user_parser.go` plus the account identity primitives in
//! `pkg/parser/parser_helpers.go`.

use tidb_ast::{
    AlterUserDualPassword, AlterUserResourceKind, AlterUserResourceOption, AlterUserStmt,
    AlterUserTlsOption, CreateUserAuth, CreateUserCredential, CreateUserSpec, AdminStmt,
    RenameUserPair, RoleIdentity, UserSpec,
};
use tidb_lexer::TokenKind;
use tidb_lexer::kw;

use crate::{PResult, Parser};

#[derive(Clone, Copy)]
enum UserDdlKind {
    Create,
    Alter,
    Rename,
    Drop,
}

impl<'sql> Parser<'sql> {
    /// Recognizes the complete account-owned DDL prefixes. Keeping the
    /// classifier here lets the statement root retain only dispatch while the
    /// Go-owned leaf controls every token after the statement leader.
    pub(crate) fn is_user_ddl_statement(&self) -> bool {
        self.user_ddl_kind().is_some()
    }

    pub(crate) fn parse_user_ddl_statement(&mut self) -> PResult<AdminStmt> {
        match self
            .user_ddl_kind()
            .ok_or_else(|| self.err_here("expected account DDL statement"))?
        {
            UserDdlKind::Create => self.parse_create_user_or_role(),
            UserDdlKind::Alter => Ok(AdminStmt::AlterUser(Box::new(parse_alter_user(self)?))),
            UserDdlKind::Rename => self.parse_rename_user(),
            UserDdlKind::Drop => self.parse_drop_user_or_role(),
        }
    }

    fn user_ddl_kind(&self) -> Option<UserDdlKind> {
        if self.is_kw(kw::CREATE) && (self.is_kw_at(1, kw::USER) || self.is_kw_at(1, kw::ROLE)) {
            Some(UserDdlKind::Create)
        } else if self.is_kw(kw::ALTER) && self.is_kw_at(1, kw::USER) {
            Some(UserDdlKind::Alter)
        } else if self.is_kw(kw::RENAME) && self.is_kw_at(1, kw::USER) {
            Some(UserDdlKind::Rename)
        } else if self.is_kw(kw::DROP) && (self.is_kw_at(1, kw::USER) || self.is_kw_at(1, kw::ROLE)) {
            Some(UserDdlKind::Drop)
        } else {
            None
        }
    }

    fn parse_create_user_or_role(&mut self) -> PResult<AdminStmt> {
        self.expect_kw(kw::CREATE)?;
        if self.is_kw(kw::ROLE) {
            self.advance();
            return Ok(AdminStmt::CreateRole {
                if_not_exists: self.parse_if_not_exists()?,
                roles: self.parse_rolename_list()?,
            });
        }

        self.expect_kw(kw::USER)?;
        let if_not_exists = self.parse_if_not_exists()?;
        let mut users = vec![self.parse_create_user_spec()?];
        while self.is_op(",") {
            self.advance();
            users.push(self.parse_create_user_spec()?);
        }
        // Go `parseCreateUserStmt` owns REQUIRE/WITH at statement scope,
        // after every comma-separated account specification and before
        // password/account policy options. Reuse the already source-shaped
        // shared parsers so ALTER USER retains exactly its current grammar.
        let tls_options = if self.is_kw(kw::REQUIRE) {
            self.advance();
            self.parse_require_list()?
        } else {
            Vec::new()
        };
        let resource_options = if self.is_kw(kw::WITH) {
            self.advance();
            parse_resource_options(self)?
        } else {
            Vec::new()
        };
        let password_options = self.parse_create_user_password_options()?;
        let comment_or_attribute = self.parse_create_user_comment_or_attribute()?;
        // Go parses RESOURCE GROUP after the statement-global annotation, not
        // as a per-user or `WITH` resource option. Reuse ALTER USER's exact
        // identifier/string-name grammar while keeping the typed payload on
        // CREATE USER itself.
        let resource_group = if self.is_kw(kw::RESOURCE) {
            self.advance();
            self.expect_kw(kw::GROUP)?;
            Some(self.parse_resource_group_name()?)
        } else {
            None
        };
        Ok(AdminStmt::CreateUser {
            if_not_exists,
            users,
            tls_options,
            resource_options,
            password_options,
            comment_or_attribute,
            resource_group,
        })
    }

    fn parse_rename_user(&mut self) -> PResult<AdminStmt> {
        self.expect_kw(kw::RENAME)?;
        self.expect_kw(kw::USER)?;
        let mut pairs = Vec::new();
        loop {
            let old_user = self.parse_user_spec()?;
            self.expect_kw(kw::TO)?;
            let new_user = self.parse_user_spec()?;
            pairs.push(RenameUserPair { old_user, new_user });
            if !self.is_op(",") {
                break;
            }
            self.advance();
        }
        Ok(AdminStmt::RenameUser { pairs })
    }

    fn parse_drop_user_or_role(&mut self) -> PResult<AdminStmt> {
        self.expect_kw(kw::DROP)?;
        let is_role = if self.is_kw(kw::ROLE) {
            self.advance();
            true
        } else {
            self.expect_kw(kw::USER)?;
            false
        };
        let if_exists = self.parse_if_exists()?;
        let parse = |parser: &mut Self| {
            if !is_role {
                return parser.parse_user_spec();
            }
            let role = parser.parse_rolename()?;
            Ok(UserSpec {
                current_user: false,
                user: role.role,
                host: role.host,
            })
        };
        let mut users = vec![parse(self)?];
        while self.is_op(",") {
            self.advance();
            users.push(parse(self)?);
        }
        Ok(AdminStmt::DropUser {
            is_role,
            if_exists,
            users,
        })
    }

    /// Parses `parseUserIdentity` and its `parseHostname` helper. Account
    /// hosts are decoded and lower-cased, and a missing host defaults to `%`.
    pub(crate) fn parse_user_spec(&mut self) -> PResult<UserSpec> {
        if self.is_kw(kw::CURRENT_USER) {
            self.advance();
            if self.is_op("(") {
                self.advance();
                self.expect_op(")")?;
            }
            return Ok(UserSpec {
                current_user: true,
                user: String::new(),
                host: String::new(),
            });
        }
        Ok(UserSpec {
            current_user: false,
            user: self.parse_string_name()?,
            host: self.parse_account_host(),
        })
    }

    /// Whether the token at `n` is Go's `singleAtIdentifier`.
    pub(crate) fn is_account_host_at(&self, n: usize) -> bool {
        let token = self.peek_n(n);
        token.kind == TokenKind::UserVar && !token.text.starts_with("@@")
    }

    /// The `@host` of an account or role, `%` when absent.
    fn parse_account_host(&mut self) -> String {
        if self.is_account_host_at(0) {
            tidb_mysql::to_lowercase(&self.bumped_at_name())
        } else {
            "%".to_string()
        }
    }

    /// Go `Rolename`: a string, a word that is no keyword, or a `StringName`
    /// with a host.
    pub(crate) fn parse_rolename(&mut self) -> PResult<RoleIdentity> {
        self.expect_rolename()?;
        Ok(RoleIdentity {
            role: self.parse_string_name()?,
            host: self.parse_account_host(),
        })
    }

    /// Refuses what cannot start a `Rolename`.
    pub(crate) fn expect_rolename(&self) -> PResult<()> {
        let named_host = crate::is_identifier(self.peek()) && self.is_account_host_at(1);
        if !(self.is_plain_name() || self.peek().kind == TokenKind::Str || named_host) {
            // A keyword is a role name only before its host.
            let named = crate::is_identifier(self.peek()) && !self.is_full_outer_join_at(0);
            return Err(self.err_at(usize::from(named), "expected a role name"));
        }
        Ok(())
    }

    /// Go `RolenameList`, which `RoleSpecList` repeats.
    pub(crate) fn parse_rolename_list(&mut self) -> PResult<Vec<RoleIdentity>> {
        let mut roles = vec![self.parse_rolename()?];
        while self.is_op(",") {
            self.advance();
            roles.push(self.parse_rolename()?);
        }
        Ok(roles)
    }

    /// Parses one CREATE/ALTER/GRANT user specification from Go's
    /// `parseUserSpec`, including every authentication spelling represented by
    /// this AST.
    pub(crate) fn parse_create_user_spec(&mut self) -> PResult<CreateUserSpec> {
        let user = self.parse_user_spec()?;
        let auth = if self.is_kw(kw::IDENTIFIED) {
            self.advance();
            if self.is_kw(kw::WITH) {
                self.advance();
                let plugin = self.parse_string_name()?;
                let credential = if self.is_kw(kw::BY) {
                    self.advance();
                    Some(CreateUserCredential::By(self.parse_string_literal(
                        "expected a string after IDENTIFIED WITH ... BY",
                    )?))
                } else if self.is_kw(kw::AS) {
                    self.advance();
                    Some(CreateUserCredential::As(self.parse_auth_hash()?))
                } else {
                    None
                };
                Some(CreateUserAuth::With { plugin, credential })
            } else {
                self.expect_kw(kw::BY)?;
                if self.is_kw(kw::PASSWORD) {
                    self.advance();
                    Some(CreateUserAuth::With {
                        plugin: "mysql_native_password".to_string(),
                        credential: Some(CreateUserCredential::As(
                            self.parse_auth_hash()?,
                        )),
                    })
                } else {
                    Some(CreateUserAuth::By(self.parse_string_literal(
                        "expected a string after IDENTIFIED BY",
                    )?))
                }
            }
        } else {
            None
        };
        Ok(CreateUserSpec {
            user,
            auth,
            dual_password: None,
        })
    }

    pub(crate) fn parse_create_user_password_options(
        &mut self,
    ) -> PResult<Vec<tidb_ast::CreateUserPasswordOption>> {
        let mut options = Vec::new();
        loop {
            let option = if self.is_kw(kw::PASSWORD) {
                self.advance();
                if self.is_kw(kw::EXPIRE) {
                    self.advance();
                    let expire = if self.is_kw(kw::DEFAULT) {
                        self.advance();
                        tidb_ast::AlterUserPasswordExpire::Default
                    } else if self.is_kw(kw::NEVER) {
                        self.advance();
                        tidb_ast::AlterUserPasswordExpire::Never
                    } else if self.is_kw(kw::INTERVAL) {
                        self.advance();
                        let days = self.parse_int64_num()?;
                        self.expect_kw(kw::DAY)?;
                        tidb_ast::AlterUserPasswordExpire::Interval(days)
                    } else {
                        tidb_ast::AlterUserPasswordExpire::Expire
                    };
                    tidb_ast::CreateUserPasswordOption::Expire(expire)
                } else if self.is_kw(kw::HISTORY) {
                    self.advance();
                    if self.is_kw(kw::DEFAULT) {
                        self.advance();
                        tidb_ast::CreateUserPasswordOption::HistoryDefault
                    } else {
                        tidb_ast::CreateUserPasswordOption::History(self.parse_user_policy_count()?)
                    }
                } else if self.is_kw(kw::REUSE) {
                    self.advance();
                    self.expect_kw(kw::INTERVAL)?;
                    if self.is_kw(kw::DEFAULT) {
                        self.advance();
                        tidb_ast::CreateUserPasswordOption::ReuseDefault
                    } else {
                        let days = self.parse_user_policy_count()?;
                        self.expect_kw(kw::DAY)?;
                        tidb_ast::CreateUserPasswordOption::ReuseInterval(days)
                    }
                } else if self.is_kw(kw::REQUIRE) {
                    self.advance();
                    self.expect_kw(kw::CURRENT)?;
                    self.expect_kw(kw::DEFAULT)?;
                    tidb_ast::CreateUserPasswordOption::RequireCurrentDefault
                } else {
                    return Err(self.err_here("expected user password policy"));
                }
            } else if self.is_kw(kw::ACCOUNT) {
                self.advance();
                if self.is_kw(kw::LOCK) {
                    self.advance();
                    tidb_ast::CreateUserPasswordOption::AccountLock
                } else if self.is_kw(kw::UNLOCK) {
                    self.advance();
                    tidb_ast::CreateUserPasswordOption::AccountUnlock
                } else {
                    return Err(self.err_here("expected LOCK or UNLOCK after ACCOUNT"));
                }
            } else if self.is_kw(kw::FAILED_LOGIN_ATTEMPTS) {
                self.advance();
                tidb_ast::CreateUserPasswordOption::FailedLoginAttempts(
                    self.parse_int64_num()?,
                )
            } else if self.is_kw(kw::PASSWORD_LOCK_TIME) {
                self.advance();
                if self.is_kw(kw::UNBOUNDED) {
                    self.advance();
                    tidb_ast::CreateUserPasswordOption::PasswordLockTimeUnbounded
                } else {
                    tidb_ast::CreateUserPasswordOption::PasswordLockTime(
                        self.parse_int64_num()?,
                    )
                }
            } else {
                break;
            };
            options.push(option);
        }
        Ok(options)
    }

    /// A `NUM` that Go converts to `int64` itself, which panics above it.
    fn parse_user_policy_count(&mut self) -> PResult<i64> {
        Ok(i64::try_from(self.parse_length_num()?).unwrap_or(i64::MAX))
    }

    pub(crate) fn parse_create_user_comment_or_attribute(
        &mut self,
    ) -> PResult<Option<tidb_ast::CreateUserCommentOrAttribute>> {
        let kind = if self.is_kw(kw::COMMENT) {
            self.advance();
            Some(true)
        } else if self.is_kw(kw::ATTRIBUTE) {
            self.advance();
            Some(false)
        } else {
            None
        };
        match kind {
            Some(true) => Ok(Some(tidb_ast::CreateUserCommentOrAttribute::Comment(
                self.parse_string_literal("expected a string after CREATE USER COMMENT")?,
            ))),
            Some(false) => Ok(Some(tidb_ast::CreateUserCommentOrAttribute::Attribute(
                self.parse_string_literal("expected a string after CREATE USER ATTRIBUTE")?,
            ))),
            None => Ok(None),
        }
    }

    fn parse_auth_hash(&mut self) -> PResult<String> {
        let token = self.peek().clone();
        match token.kind {
            TokenKind::Str => {
                self.advance();
                Ok(self.decode_string(&token.text))
            }
            TokenKind::HexLit => Ok(self.bumped_binary_string()),
            _ => Err(self.err_here("expected a string or hexadecimal auth hash after AS")),
        }
    }
}

/// Parses the account-owned `SHOW CREATE USER` form from Go's
/// `parseShowCreate`. It is kept with user grammar because its target is a
/// [`UserSpec`], not an ordinary schema object name.
pub(crate) fn parse_show_create_user(parser: &mut Parser) -> PResult<UserSpec> {
    parser.expect_kw(kw::SHOW)?;
    parser.expect_kw(kw::CREATE)?;
    parser.expect_kw(kw::USER)?;
    parser.parse_user_spec()
}

pub(crate) fn parse_alter_user(parser: &mut Parser) -> PResult<AlterUserStmt> {
    parser.expect_kw(kw::ALTER)?;
    parser.expect_kw(kw::USER)?;
    let if_exists = parser.parse_if_exists()?;
    if parser.is_kw(kw::USER) && parser.is_op_at(1, "(") {
        // The current user's form ends here.
        let (user_function_auth, user_function_dual_password) = parse_user_function(parser)?;
        return Ok(AlterUserStmt {
            if_exists,
            users: Vec::new(),
            user_function_auth,
            user_function_dual_password,
            tls_options: Vec::new(),
            resource_options: Vec::new(),
            password_options: Vec::new(),
            comment_or_attribute: None,
            resource_group: None,
        });
    }
    let mut users = vec![parse_user_spec(parser)?];
    while parser.is_op(",") {
        parser.bump();
        users.push(parse_user_spec(parser)?);
    }
    let tls_options = if parser.is_kw(kw::REQUIRE) {
        parser.bump();
        parser.parse_require_list()?
    } else {
        Vec::new()
    };
    let resource_options = if parser.is_kw(kw::WITH) {
        parser.bump();
        parse_resource_options(parser)?
    } else {
        Vec::new()
    };
    let password_options = parser.parse_create_user_password_options()?;
    let comment_or_attribute = parser.parse_create_user_comment_or_attribute()?;
    let resource_group = if parser.is_kw(kw::RESOURCE) {
        parser.bump();
        parser.expect_kw(kw::GROUP)?;
        Some(parser.parse_resource_group_name()?)
    } else {
        None
    };
    Ok(AlterUserStmt {
        if_exists,
        users,
        user_function_auth: None,
        user_function_dual_password: None,
        tls_options,
        resource_options,
        password_options,
        comment_or_attribute,
        resource_group,
    })
}

fn parse_user_spec(parser: &mut Parser) -> PResult<CreateUserSpec> {
    let mut spec = parser.parse_create_user_spec()?;
    if parser.is_kw(kw::RETAIN) {
        let can_retain = matches!(
            spec.auth,
            Some(CreateUserAuth::By(_))
                | Some(CreateUserAuth::With {
                    credential: Some(CreateUserCredential::By(_)),
                    ..
                })
        );
        if !can_retain {
            return Err(parser.err_here("RETAIN CURRENT PASSWORD requires IDENTIFIED BY"));
        }
        parser.bump();
        parser.expect_kw(kw::CURRENT)?;
        parser.expect_kw(kw::PASSWORD)?;
        spec.dual_password = Some(AlterUserDualPassword::RetainCurrent);
    } else if parser.is_kw(kw::DISCARD) {
        if spec.auth.is_some() {
            return Err(parser.err_here("DISCARD OLD PASSWORD cannot follow authentication"));
        }
        parser.bump();
        parser.expect_kw(kw::OLD)?;
        parser.expect_kw(kw::PASSWORD)?;
        spec.dual_password = Some(AlterUserDualPassword::DiscardOld);
    }
    Ok(spec)
}

fn parse_user_function(
    parser: &mut Parser,
) -> PResult<(Option<String>, Option<AlterUserDualPassword>)> {
    parser.expect_kw(kw::USER)?;
    parser.expect_op("(")?;
    parser.expect_op(")")?;
    if parser.is_kw(kw::DISCARD) {
        parser.bump();
        parser.expect_kw(kw::OLD)?;
        parser.expect_kw(kw::PASSWORD)?;
        return Ok((None, Some(AlterUserDualPassword::DiscardOld)));
    }
    parser.expect_kw(kw::IDENTIFIED)?;
    parser.expect_kw(kw::BY)?;
    if parser.is_kw(kw::PASSWORD) {
        return Err(parser.err_here("ALTER USER USER() does not support IDENTIFIED BY PASSWORD"));
    }
    let password =
        parser.parse_string_literal("expected a string after ALTER USER USER() IDENTIFIED BY")?;
    let dual_password = if parser.is_kw(kw::RETAIN) {
        parser.bump();
        parser.expect_kw(kw::CURRENT)?;
        parser.expect_kw(kw::PASSWORD)?;
        Some(AlterUserDualPassword::RetainCurrent)
    } else {
        None
    };
    Ok((Some(password), dual_password))
}

impl Parser<'_> {
    /// Go `RequireClause` after REQUIRE: NONE, SSL or X509 alone, or a list of
    /// certificate attributes.
    pub(crate) fn parse_require_list(&mut self) -> PResult<Vec<AlterUserTlsOption>> {
        for (word, option) in [
            (kw::NONE, AlterUserTlsOption::None),
            (kw::SSL, AlterUserTlsOption::Ssl),
            (kw::X509, AlterUserTlsOption::X509),
        ] {
            if self.is_kw(word) {
                self.advance();
                return Ok(vec![option]);
            }
        }
        let mut options = Vec::new();
        loop {
            let attribute: fn(String) -> AlterUserTlsOption = match self.peek().keyword {
                kw::CIPHER => AlterUserTlsOption::Cipher,
                kw::ISSUER => AlterUserTlsOption::Issuer,
                kw::SUBJECT => AlterUserTlsOption::Subject,
                kw::SAN => AlterUserTlsOption::San,
                kw::TOKEN_ISSUER => AlterUserTlsOption::TokenIssuer,
                _ => return Err(self.err_here("expected a REQUIRE option")),
            };
            self.advance();
            if self.peek().kind != TokenKind::Str {
                return Err(self.err_here("expected a string"));
            }
            options.push(attribute(self.bumped_string()));
            let another = [
                kw::CIPHER,
                kw::ISSUER,
                kw::SUBJECT,
                kw::SAN,
                kw::TOKEN_ISSUER,
            ]
            .iter()
            .any(|&word| self.is_kw(word));
            if self.is_kw(kw::AND) {
                self.advance();
            } else if !another {
                return Ok(options);
            }
        }
    }
}

fn parse_resource_options(parser: &mut Parser) -> PResult<Vec<AlterUserResourceOption>> {
    let mut options = Vec::new();
    while let Some(kind) = if parser.is_kw(kw::MAX_QUERIES_PER_HOUR) {
        Some(AlterUserResourceKind::MaxQueriesPerHour)
    } else if parser.is_kw(kw::MAX_UPDATES_PER_HOUR) {
        Some(AlterUserResourceKind::MaxUpdatesPerHour)
    } else if parser.is_kw(kw::MAX_CONNECTIONS_PER_HOUR) {
        Some(AlterUserResourceKind::MaxConnectionsPerHour)
    } else if parser.is_kw(kw::MAX_USER_CONNECTIONS) {
        Some(AlterUserResourceKind::MaxUserConnections)
    } else {
        None
    } {
        parser.bump();
        let count = parser.parse_int64_num()?;
        options.push(AlterUserResourceOption { kind, count });
    }
    if options.is_empty() {
        return Err(parser.err_here("expected a resource option after WITH"));
    }
    let ignored = |option: &AlterUserResourceOption| {
        !matches!(option.kind, AlterUserResourceKind::MaxUserConnections)
    };
    if options.iter().any(ignored) {
        parser.warn_near_next(
            "TiDB does not support WITH ConnectionOptions but MAX_USER_CONNECTIONS now, they would be parsed but ignored.",
        );
    }
    Ok(options)
}
