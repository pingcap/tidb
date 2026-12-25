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

//! Complete structural translation of `pkg/parser/ddl_masking_parser.go`.

use tidb_ast::{
    AlterMaskingPolicyAction, AlterTableAction, CreateMaskingPolicyStmt, DdlStmt,
    MaskingPolicyRestrictOps, MaskingPolicyState,
};
use tidb_lexer::kw;

use crate::{prec, PResult, Parser};

impl<'sql> Parser<'sql> {
    pub(crate) fn is_create_masking_policy_source_statement(&self) -> bool {
        (self.is_kw(kw::CREATE) && self.is_kw_at(1, kw::MASKING) && self.is_kw_at(2, kw::POLICY))
            || (self.is_kw(kw::CREATE)
                && self.is_kw_at(1, kw::OR)
                && self.is_kw_at(2, kw::REPLACE)
                && self.is_kw_at(3, kw::MASKING)
                && self.is_kw_at(4, kw::POLICY))
    }

    pub(crate) fn parse_create_masking_policy_source_statement(&mut self) -> PResult<DdlStmt> {
        self.expect_kw(kw::CREATE)?;
        let or_replace = if self.is_kw(kw::OR) {
            self.advance();
            self.expect_kw(kw::REPLACE)?;
            true
        } else {
            false
        };
        self.expect_kw(kw::MASKING)?;
        self.expect_kw(kw::POLICY)?;
        let if_not_exists = self.parse_if_not_exists()?;
        let name = self.parse_identifier()?;
        self.expect_kw(kw::ON)?;
        let table = self.parse_table_name()?;
        self.expect_op("(")?;
        let column = self.parse_identifier()?;
        self.expect_op(")")?;
        self.expect_kw(kw::AS)?;
        let expr = self.parse_expr(prec::NONE)?;
        let restrict_ops = self.parse_masking_policy_restrict_on_opt()?;
        let state = self.parse_masking_policy_state_opt();
        if or_replace && if_not_exists {
            return Err(self.err_action("'OR REPLACE' and 'IF NOT EXISTS' are mutually exclusive"));
        }
        Ok(DdlStmt::CreateMaskingPolicy(Box::new(
            CreateMaskingPolicyStmt {
                or_replace,
                if_not_exists,
                name,
                table: table.into(),
                column,
                expr,
                restrict_ops,
                state,
            },
        )))
    }

    pub(crate) fn is_masking_policy_alter_action(&self) -> bool {
        (self.is_kw(kw::ADD)
            || self.is_kw(kw::DROP)
            || self.is_kw(kw::MODIFY)
            || self.is_kw(kw::ENABLE)
            || self.is_kw(kw::DISABLE))
            && self.is_kw_at(1, kw::MASKING)
            // A column may have the name.
            && (self.is_kw_at(2, kw::POLICY) || self.is_kw(kw::ENABLE) || self.is_kw(kw::DISABLE))
    }

    pub(crate) fn parse_masking_policy_alter_action(&mut self) -> PResult<AlterTableAction> {
        let action = if self.is_kw(kw::ADD) {
            self.advance();
            self.expect_kw(kw::MASKING)?;
            self.expect_kw(kw::POLICY)?;
            let name = self.parse_identifier()?;
            self.expect_kw(kw::ON)?;
            self.expect_op("(")?;
            let column = self.parse_identifier()?;
            self.expect_op(")")?;
            self.expect_kw(kw::AS)?;
            let expr = self.parse_expr(prec::NONE)?;
            let restrict_ops = self.parse_masking_policy_restrict_on_opt()?;
            let state = self.parse_masking_policy_state_opt();
            AlterMaskingPolicyAction::Add {
                name,
                column,
                expr,
                restrict_ops,
                state,
            }
        } else if self.is_kw(kw::MODIFY) {
            self.advance();
            self.expect_kw(kw::MASKING)?;
            self.expect_kw(kw::POLICY)?;
            let name = self.parse_identifier()?;
            self.expect_kw(kw::SET)?;
            if self.is_kw(kw::RESTRICT) {
                let restrict_ops = self.parse_required_masking_policy_restrict_on()?;
                AlterMaskingPolicyAction::ModifyRestrict { name, restrict_ops }
            } else {
                let option = self.parse_identifier()?;
                self.expect_op("=")?;
                let expr = self.parse_expr(prec::NONE)?;
                if !option.eq_ignore_ascii_case("expression") {
                    return Err(self.err_action(&format!("unsupported masking policy modify option: {option}")));
                }
                AlterMaskingPolicyAction::ModifyExpression { name, expr }
            }
        } else {
            let action = if self.is_kw(kw::ENABLE) {
                AlterMaskingPolicyAction::Enable
            } else if self.is_kw(kw::DISABLE) {
                AlterMaskingPolicyAction::Disable
            } else {
                AlterMaskingPolicyAction::Drop
            };
            self.advance();
            self.expect_kw(kw::MASKING)?;
            self.expect_kw(kw::POLICY)?;
            action(self.parse_identifier()?)
        };
        Ok(AlterTableAction::MaskingPolicy(Box::new(action)))
    }

    fn parse_masking_policy_restrict_on_opt(&mut self) -> PResult<MaskingPolicyRestrictOps> {
        if !self.is_kw(kw::RESTRICT) {
            return Ok(MaskingPolicyRestrictOps::default());
        }
        self.parse_required_masking_policy_restrict_on()
    }

    fn parse_required_masking_policy_restrict_on(&mut self) -> PResult<MaskingPolicyRestrictOps> {
        self.expect_kw(kw::RESTRICT)?;
        self.expect_kw(kw::ON)?;
        if self.is_kw(kw::NONE) {
            self.advance();
            return Ok(MaskingPolicyRestrictOps::default());
        }
        self.expect_op("(")?;
        let mut operations = MaskingPolicyRestrictOps::default();
        loop {
            let name = self.parse_identifier()?;
            if !operations.insert_name(&name) {
                return Err(self.err_action(&format!("unsupported masking policy restrict operation: {name}")));
            }
            if !self.is_op(",") {
                break;
            }
            self.advance();
        }
        self.expect_op(")")?;
        Ok(operations)
    }

    fn parse_masking_policy_state_opt(&mut self) -> MaskingPolicyState {
        if self.is_kw(kw::ENABLE) {
            self.advance();
            MaskingPolicyState::Enabled
        } else if self.is_kw(kw::DISABLE) {
            self.advance();
            MaskingPolicyState::Disabled
        } else {
            MaskingPolicyState::ImplicitEnabled
        }
    }
}
