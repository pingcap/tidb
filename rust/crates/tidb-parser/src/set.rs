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

//! SET grammar translated from `pkg/parser/set_explain_parser.go`. The
//! statement router takes `SET BINDING` and `SET CONFIG` first; every other
//! SET enters [`Parser::parse_set_stmt`], Go's `parseSetStmt`.

use tidb_ast::{
    DefaultRoleSelection, Expr, RoleIdentity, SessionStmt, SetDefaultRoleStmt, SetPasswordStmt,
    SetResourceGroupStmt, SetRoleSelection, SetRoleStmt, SetSessionStatesStmt, SetStmt,
    VariableAssignment, SET_CHARSET, SET_NAMES,
};
use tidb_lexer::TokenKind;
use tidb_lexer::kw;

use crate::{prec, PResult, Parser};

impl<'sql> Parser<'sql> {
    /// Go `parseSetStmt`: the one-shot forms first, then the generic loop
    /// of `NAMES`, `CHARSET` and variable assignments, mixed in any order.
    pub(crate) fn parse_set_stmt(&mut self) -> PResult<SessionStmt> {
        self.expect_kw(kw::SET)?;
        if self.is_kw(kw::TRANSACTION) {
            return Ok(set_stmt(self.parse_set_transaction(false, false)?));
        }
        if (self.is_kw(kw::GLOBAL) || self.is_kw(kw::SESSION)) && self.is_kw_at(1, kw::TRANSACTION) {
            let is_global = self.bump().text.eq_ignore_ascii_case("GLOBAL");
            return Ok(set_stmt(self.parse_set_transaction(is_global, true)?));
        }
        if self.is_kw(kw::ROLE) || (self.is_kw(kw::DEFAULT) && self.is_kw_at(1, kw::ROLE)) {
            return self.parse_set_role_command();
        }
        if self.is_kw(kw::SESSION_STATES) {
            return Ok(SessionStmt::SetSessionStates(Box::new(
                self.parse_set_session_states()?,
            )));
        }
        if self.is_kw(kw::RESOURCE) {
            return Ok(SessionStmt::SetResourceGroup(Box::new(
                self.parse_set_resource_group()?,
            )));
        }
        if self.is_kw(kw::PASSWORD) {
            return Ok(SessionStmt::SetPassword(Box::new(
                self.parse_set_password()?,
            )));
        }
        let mut variables = Vec::new();
        loop {
            if self.is_kw(kw::NAMES) {
                self.advance();
                variables.push(self.parse_set_names_assignment()?);
            } else if self.is_kw(kw::CHARACTER) || self.is_kw(kw::CHAR) || self.is_kw(kw::CHARSET) {
                // CHARACTER and CHAR require SET after them.
                if !self.bump().text.eq_ignore_ascii_case("CHARSET") {
                    self.expect_kw(kw::SET)?;
                }
                variables.push(self.parse_set_charset_assignment()?);
            } else {
                variables.push(self.parse_variable_assignment()?);
            }
            if !self.is_op(",") {
                break;
            }
            self.advance();
        }
        Ok(set_stmt(SetStmt { variables }))
    }

    fn parse_set_password(&mut self) -> PResult<SetPasswordStmt> {
        self.expect_kw(kw::PASSWORD)?;
        let user = if self.is_kw(kw::FOR) {
            self.advance();
            Some(self.parse_user_spec()?)
        } else {
            None
        };
        if self.is_op(":=") {
            self.advance();
        } else {
            self.expect_op("=")?;
        }
        let password = if self.is_kw(kw::PASSWORD) {
            self.advance();
            self.expect_op("(")?;
            let token = self.peek().clone();
            if token.kind != TokenKind::Str {
                return Err(self.err_here("expected a string in PASSWORD(...)"));
            }
            self.advance();
            self.expect_op(")")?;
            self.decode_string(&token.text)
        } else {
            let token = self.peek().clone();
            if token.kind != TokenKind::Str {
                return Err(self.err_here("expected a password string"));
            }
            self.advance();
            self.decode_string(&token.text)
        };
        let retain_current_password = if self.is_kw(kw::RETAIN) {
            self.advance();
            self.expect_kw(kw::CURRENT)?;
            self.expect_kw(kw::PASSWORD)?;
            true
        } else {
            false
        };
        Ok(SetPasswordStmt {
            user,
            password,
            retain_current_password,
        })
    }

    fn parse_set_role_command(&mut self) -> PResult<SessionStmt> {
        if self.is_kw(kw::ROLE) {
            self.advance();
            let selection = if self.is_kw(kw::DEFAULT) {
                self.advance();
                SetRoleSelection::Default
            } else if self.is_kw(kw::NONE) {
                self.advance();
                SetRoleSelection::None
            } else if self.is_kw(kw::ALL) {
                self.advance();
                if self.is_kw(kw::EXCEPT) {
                    self.advance();
                    SetRoleSelection::AllExcept(self.parse_set_role_list()?)
                } else {
                    SetRoleSelection::All
                }
            } else {
                SetRoleSelection::Roles(self.parse_set_role_list()?)
            };
            return Ok(SessionStmt::SetRole(Box::new(SetRoleStmt { selection })));
        }

        self.expect_kw(kw::DEFAULT)?;
        self.expect_kw(kw::ROLE)?;
        let selection = if self.is_kw(kw::NONE) {
            self.advance();
            DefaultRoleSelection::None
        } else if self.is_kw(kw::ALL) {
            self.advance();
            DefaultRoleSelection::All
        } else {
            DefaultRoleSelection::Roles(self.parse_set_role_list()?)
        };
        self.expect_kw(kw::TO)?;
        let mut users = vec![self.parse_user_spec()?];
        while self.is_op(",") {
            self.advance();
            users.push(self.parse_user_spec()?);
        }
        Ok(SessionStmt::SetDefaultRole(Box::new(SetDefaultRoleStmt {
            selection,
            users,
        })))
    }

    /// Direct translation of Go's `parseUserAsRole`: SET ROLE parses an
    /// account identity and then projects username/host into RoleIdentity.
    /// This is deliberately wider than CREATE ROLE's strict role-name helper.
    fn parse_set_role_spec(&mut self) -> PResult<RoleIdentity> {
        let user = self.parse_user_spec()?;
        Ok(RoleIdentity {
            role: user.user,
            host: user.host,
        })
    }

    fn parse_set_role_list(&mut self) -> PResult<Vec<RoleIdentity>> {
        let mut roles = vec![self.parse_set_role_spec()?];
        while self.is_op(",") {
            self.advance();
            roles.push(self.parse_set_role_spec()?);
        }
        Ok(roles)
    }

    fn parse_set_session_states(&mut self) -> PResult<SetSessionStatesStmt> {
        self.expect_kw(kw::SESSION_STATES)?;
        let token = self.peek().clone();
        if token.kind != TokenKind::Str {
            return Err(self.err_here("expected serialized session state string"));
        }
        self.advance();
        Ok(SetSessionStatesStmt {
            session_states: self.decode_string(&token.text),
        })
    }

    fn parse_set_resource_group(&mut self) -> PResult<SetResourceGroupStmt> {
        self.expect_kw(kw::RESOURCE)?;
        self.expect_kw(kw::GROUP)?;
        let token = self.peek().clone();
        let name = match token.kind {
            // The hand parser consumes this position directly; identifiers
            // and DEFAULT all restore as identifier names.
            TokenKind::Ident | TokenKind::Keyword => {
                self.advance();
                token.text.into_owned()
            }
            _ => return Err(self.err_here("expected resource group name")),
        };
        Ok(SetResourceGroupStmt { name })
    }

    /// Go `parseSetNamesAssignment`, after `NAMES`.
    fn parse_set_names_assignment(&mut self) -> PResult<VariableAssignment> {
        let mut assignment = VariableAssignment {
            name: SET_NAMES.to_owned(),
            value: Expr::Default(None),
            is_instance: false,
            is_global: false,
            is_system: false,
            extend_value: None,
        };
        if self.is_kw(kw::DEFAULT) {
            self.advance();
            return Ok(assignment);
        }
        assignment.value = self.parse_set_charset_name()?;
        if self.is_kw(kw::COLLATE) {
            self.advance();
            if self.is_kw(kw::DEFAULT) {
                self.advance();
            } else {
                // Go: `COLLATE StringName`, a string literal or identifier,
                // kept as `ast.NewValueExpr(lit, "", "")`.
                let collation = match self.peek().kind {
                    TokenKind::Str => self.bumped_string(),
                    TokenKind::Ident | TokenKind::Keyword => self.bump().text.into_owned(),
                    _ => return Err(self.err_here("expected a collation name")),
                };
                assignment.extend_value = Some(Expr::RawString(collation));
            }
        }
        Ok(assignment)
    }

    /// Go `parseSetCharsetAssignment`, after `CHARSET` / `CHARACTER SET`.
    fn parse_set_charset_assignment(&mut self) -> PResult<VariableAssignment> {
        let value = if self.is_kw(kw::DEFAULT) {
            self.advance();
            Expr::Default(None)
        } else {
            self.parse_set_charset_name()?
        };
        Ok(VariableAssignment {
            name: SET_CHARSET.to_owned(),
            value,
            is_instance: false,
            is_global: false,
            is_system: false,
            extend_value: None,
        })
    }

    /// Go's charset operand of `SET NAMES` / `SET CHARSET`: whatever token
    /// comes next, validated by `charset.GetCharsetInfo` -- a name it does
    /// not support is `ErrUnknownCharacterSet` at parse time, so no earlier
    /// assignment of the statement runs -- and replaced by its canonical name.
    fn parse_set_charset_name(&mut self) -> PResult<Expr> {
        let name = if self.peek().kind == TokenKind::Str {
            self.bumped_string()
        } else {
            self.bump().text.into_owned()
        };
        let info = tidb_charset::get_charset_info(&name).map_err(|_| {
            self.err_coded(
                &crate::parser_errors::ERR_UNKNOWN_CHARACTER_SET,
                &format!("Unknown character set: '{name}'"),
            )
        })?;
        // Go `ast.NewValueExpr(cs.Name, "", "")`: no charset, so the restore
        // carries no introducer.
        Ok(Expr::RawString(info.name))
    }

    /// Go `parseVariableAssignment`.
    fn parse_variable_assignment(&mut self) -> PResult<VariableAssignment> {
        if self.peek().kind == TokenKind::UserVar && !self.peek().text.starts_with("@@") {
            let token = self.bump();
            let name = self.decode_at_name(&token.text);
            self.expect_eq_or_assign()?;
            let value = self.parse_set_expr_value()?;
            return Ok(VariableAssignment {
                name,
                value,
                is_instance: false,
                is_global: false,
                is_system: false,
                extend_value: None,
            });
        }
        if self.peek().kind == TokenKind::UserVar {
            let (is_global, is_instance, name) = self.parse_atat_system_variable_name()?;
            self.expect_eq_or_assign()?;
            return Ok(VariableAssignment {
                is_global,
                is_instance,
                ..VariableAssignment::system(name, self.parse_set_expr()?)
            });
        }
        // Go: a scope keyword directly followed by `=` is the variable's
        // name (`SET GLOBAL = DEFAULT`), not a scope.
        let (is_global, is_instance) = if self.is_assignment_at(1) {
            (false, false)
        } else if self.is_kw(kw::GLOBAL) {
            self.advance();
            (true, false)
        } else if self.is_kw(kw::INSTANCE) {
            self.advance();
            (false, true)
        } else {
            if self.is_kw(kw::SESSION) || self.is_kw(kw::LOCAL) {
                self.advance();
            }
            (false, false)
        };
        let name = self.parse_system_variable_name()?;
        self.expect_eq_or_assign()?;
        Ok(VariableAssignment {
            is_global,
            is_instance,
            ..VariableAssignment::system(name, self.parse_set_expr()?)
        })
    }

    /// Go `acceptEqOrAssign`.
    fn expect_eq_or_assign(&mut self) -> PResult<()> {
        if self.is_op(":=") {
            self.advance();
            Ok(())
        } else {
            self.expect_op("=")
        }
    }

    fn is_assignment_at(&self, offset: usize) -> bool {
        self.peek_n(offset).kind == TokenKind::Op
            && matches!(self.peek_n(offset).text.as_ref(), "=" | ":=")
    }

    /// Go's `doubleAtIdentifier` arm: `(is_global, is_instance, name)`, the
    /// name lowercased as Go lowercases the whole token.
    fn parse_atat_system_variable_name(&mut self) -> PResult<(bool, bool, String)> {
        let text = self.bump().text;
        let rest = text
            .strip_prefix("@@")
            .ok_or_else(|| self.err_here("expected a system variable"))?;
        let (is_global, is_instance, name) = match rest.split_once('.') {
            Some((prefix, name)) if prefix.eq_ignore_ascii_case("GLOBAL") => (true, false, name),
            Some((prefix, name)) if prefix.eq_ignore_ascii_case("INSTANCE") => (false, true, name),
            Some((prefix, name))
                if prefix.eq_ignore_ascii_case("SESSION")
                    || prefix.eq_ignore_ascii_case("LOCAL") =>
            {
                (false, false, name)
            }
            _ => (false, false, rest),
        };
        if name.is_empty() || name.split('.').count() > 2 {
            return Err(self.err_here("expected a one- or two-part system variable name"));
        }
        Ok((
            is_global,
            is_instance,
            decode_set_variable_name(self, name).to_ascii_lowercase(),
        ))
    }

    /// Go `parseVariableName`.
    fn parse_system_variable_name(&mut self) -> PResult<String> {
        let first = match self.peek().kind {
            TokenKind::Ident | TokenKind::Keyword => self.bump().text,
            _ => return Err(self.err_here("expected a system variable name")),
        };
        if !self.is_op(".") {
            return Ok(first.into_owned());
        }
        self.advance();
        let second = match self.peek().kind {
            TokenKind::Ident | TokenKind::Keyword => self.bump().text,
            _ => return Err(self.err_here("expected a system variable name after '.'")),
        };
        Ok(format!("{}.{}", first, second))
    }

    /// Go `parseSetExpr`: `DEFAULT` is Go's `DefaultExpr`; `BINARY` and `ON`
    /// are SET-specific strings, while `OFF` stays an identifier.
    pub(crate) fn parse_set_expr(&mut self) -> PResult<Expr> {
        if self.is_kw(kw::DEFAULT) {
            self.advance();
            return Ok(Expr::Default(None));
        }
        if self.is_kw(kw::BINARY) {
            self.advance();
            return Ok(Expr::String("BINARY".to_string()));
        }
        if self.is_kw(kw::ON) {
            self.advance();
            return Ok(Expr::String("ON".to_string()));
        }
        self.parse_set_expr_value()
    }

    /// Go's `parseExpression` at a SET value, with Go's restore of a bare
    /// trailing-dot decimal (`1.`) as the integer spelling (`1`).
    fn parse_set_expr_value(&mut self) -> PResult<Expr> {
        let expr = self.parse_expr(prec::NONE)?;
        Ok(match expr {
            Expr::Decimal(value) if value.ends_with('.') => {
                Expr::Decimal(value.trim_end_matches('.').into())
            }
            other => other,
        })
    }

    /// Go `parseSetTransaction`: each comma-separated characteristic is one
    /// system assignment; `has_scope` picks `tx_isolation` over the one-shot
    /// `tx_isolation_one_shot`.
    fn parse_set_transaction(&mut self, is_global: bool, has_scope: bool) -> PResult<SetStmt> {
        self.expect_kw(kw::TRANSACTION)?;
        let mut variables = Vec::new();
        loop {
            let (name, value) = if self.is_kw(kw::ISOLATION) {
                self.advance();
                self.expect_kw(kw::LEVEL)?;
                let level = if self.is_kw(kw::READ) {
                    self.advance();
                    if self.is_kw(kw::UNCOMMITTED) {
                        self.advance();
                        "READ-UNCOMMITTED"
                    } else {
                        self.expect_kw(kw::COMMITTED)?;
                        "READ-COMMITTED"
                    }
                } else if self.is_kw(kw::REPEATABLE) {
                    self.advance();
                    self.expect_kw(kw::READ)?;
                    "REPEATABLE-READ"
                } else if self.is_kw(kw::SERIALIZABLE) {
                    self.advance();
                    "SERIALIZABLE"
                } else {
                    return Err(self.err_here("expected an isolation level"));
                };
                let name = if has_scope {
                    "tx_isolation"
                } else {
                    "tx_isolation_one_shot"
                };
                (name, Expr::String(level.to_owned()))
            } else {
                self.expect_kw(kw::READ)?;
                if self.is_kw(kw::WRITE) {
                    self.advance();
                    ("tx_read_only", Expr::String("0".to_owned()))
                } else {
                    self.expect_kw(kw::ONLY)?;
                    if self.is_kw(kw::AS_OF) {
                        self.advance();
                        self.expect_kw(kw::TIMESTAMP)?;
                        ("tx_read_ts", self.parse_expr(prec::NONE)?)
                    } else {
                        ("tx_read_only", Expr::String("1".to_owned()))
                    }
                }
            };
            variables.push(VariableAssignment {
                is_global,
                ..VariableAssignment::system(name, value)
            });
            if !self.is_op(",") {
                break;
            }
            self.advance();
        }
        Ok(SetStmt { variables })
    }
}

fn set_stmt(set: SetStmt) -> SessionStmt {
    SessionStmt::Set(Box::new(set))
}

fn decode_set_variable_name(parser: &Parser<'_>, raw: &str) -> String {
    if matches!(raw.as_bytes().first(), Some(b'\'') | Some(b'"')) {
        parser.decode_string(raw)
    } else if raw.starts_with('`') && raw.ends_with('`') && raw.len() >= 2 {
        raw[1..raw.len() - 1].replace("``", "`")
    } else {
        raw.to_string()
    }
}
