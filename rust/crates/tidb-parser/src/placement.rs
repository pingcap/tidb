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

//! Complete structural translation of `pkg/parser/ddl_placement_parser.go`.

use tidb_ast::{
    AlterPlacementPolicyStmt, CreatePlacementPolicyStmt, DdlStmt, DropPlacementPolicyStmt,
    PlacementOption,
};
use tidb_lexer::kw;

use crate::{PResult, Parser};

impl<'sql> Parser<'sql> {
    pub(crate) fn is_placement_policy_source_statement(&self) -> bool {
        ((self.is_kw(kw::CREATE) || self.is_kw(kw::ALTER) || self.is_kw(kw::DROP))
            && self.is_kw_at(1, kw::PLACEMENT)
            && self.is_kw_at(2, kw::POLICY))
            || (self.is_kw(kw::CREATE)
                && self.is_kw_at(1, kw::OR)
                && self.is_kw_at(2, kw::REPLACE)
                && self.is_kw_at(3, kw::PLACEMENT)
                && self.is_kw_at(4, kw::POLICY))
    }

    pub(crate) fn parse_placement_policy_source_statement(&mut self) -> PResult<DdlStmt> {
        if self.is_kw(kw::CREATE) {
            Ok(DdlStmt::CreatePlacementPolicy(Box::new(
                self.parse_create_placement_policy()?,
            )))
        } else if self.is_kw(kw::ALTER) {
            Ok(DdlStmt::AlterPlacementPolicy(Box::new(
                self.parse_alter_placement_policy()?,
            )))
        } else {
            Ok(DdlStmt::DropPlacementPolicy(Box::new(
                self.parse_drop_placement_policy()?,
            )))
        }
    }

    fn parse_create_placement_policy(&mut self) -> PResult<CreatePlacementPolicyStmt> {
        self.expect_kw(kw::CREATE)?;
        let or_replace = if self.is_kw(kw::OR) {
            self.advance();
            self.expect_kw(kw::REPLACE)?;
            true
        } else {
            false
        };
        self.expect_kw(kw::PLACEMENT)?;
        self.expect_kw(kw::POLICY)?;
        let if_not_exists = self.parse_if_not_exists()?;
        let name = self.parse_placement_policy_name()?;
        let options = self.parse_placement_options()?;
        Ok(CreatePlacementPolicyStmt {
            or_replace,
            if_not_exists,
            name,
            options,
        })
    }

    fn parse_alter_placement_policy(&mut self) -> PResult<AlterPlacementPolicyStmt> {
        self.expect_kw(kw::ALTER)?;
        self.expect_kw(kw::PLACEMENT)?;
        self.expect_kw(kw::POLICY)?;
        let if_exists = self.parse_if_exists()?;
        let name = self.parse_placement_policy_name()?;
        let options = self.parse_placement_options()?;
        Ok(AlterPlacementPolicyStmt {
            if_exists,
            name,
            options,
        })
    }

    fn parse_drop_placement_policy(&mut self) -> PResult<DropPlacementPolicyStmt> {
        self.expect_kw(kw::DROP)?;
        self.expect_kw(kw::PLACEMENT)?;
        self.expect_kw(kw::POLICY)?;
        Ok(DropPlacementPolicyStmt {
            if_exists: self.parse_if_exists()?,
            name: self.parse_placement_policy_name()?,
        })
    }

    pub(crate) fn parse_placement_policy_name(&mut self) -> PResult<String> {
        self.parse_identifier()
    }

    /// Go `PlacementPolicyOption`: the policy, a name, a string or `DEFAULT`
    /// as written.
    pub(crate) fn parse_placement_policy_option(&mut self) -> PResult<String> {
        self.expect_kw(kw::PLACEMENT)?;
        self.expect_kw(kw::POLICY)?;
        if self.is_kw(kw::SET) {
            self.advance();
            if !self.is_kw(kw::DEFAULT) {
                return Err(self.err_here("expected DEFAULT after PLACEMENT POLICY SET"));
            }
        } else {
            self.accept_eq();
        }
        if self.is_kw(kw::DEFAULT) {
            Ok(self.bump().text.into_owned())
        } else {
            self.parse_string_name()
        }
    }

    fn parse_placement_options(&mut self) -> PResult<Vec<PlacementOption>> {
        let mut options = Vec::new();
        // Go `PlacementOptionList` holds at least one option: an ALTER with
        // none would erase every setting of the policy.
        let mut required = true;
        while let Some(option) = self.parse_placement_option()? {
            options.push(option);
            required = self.is_op(",");
            if required {
                self.advance();
            }
        }
        if required {
            return Err(self.err_here("expected a placement option"));
        }
        Ok(options)
    }

    /// Go `DirectPlacementOption`.
    pub(crate) fn parse_placement_option(&mut self) -> PResult<Option<PlacementOption>> {
        let string: Option<fn(String) -> PlacementOption> = match self.peek().keyword {
            kw::PRIMARY_REGION => Some(PlacementOption::PrimaryRegion),
            kw::REGIONS => Some(PlacementOption::Regions),
            kw::SCHEDULE => Some(PlacementOption::Schedule),
            kw::CONSTRAINTS => Some(PlacementOption::Constraints),
            kw::LEADER_CONSTRAINTS => Some(PlacementOption::LeaderConstraints),
            kw::FOLLOWER_CONSTRAINTS => Some(PlacementOption::FollowerConstraints),
            kw::VOTER_CONSTRAINTS => Some(PlacementOption::VoterConstraints),
            kw::LEARNER_CONSTRAINTS => Some(PlacementOption::LearnerConstraints),
            kw::SURVIVAL_PREFERENCES => Some(PlacementOption::SurvivalPreferences),
            _ => None,
        };
        if let Some(option) = string {
            self.advance();
            self.accept_eq();
            return self.parse_string_lit().map(|value| Some(option(value)));
        }
        let option: fn(u64) -> PlacementOption = match self.peek().keyword {
            kw::FOLLOWERS => PlacementOption::Followers,
            kw::VOTERS => PlacementOption::Voters,
            kw::LEARNERS => PlacementOption::Learners,
            _ => return Ok(None),
        };
        self.advance();
        self.accept_eq();
        let option = option(self.parse_length_num()?);
        if option == PlacementOption::Followers(0) {
            return Err(self.err_action("FOLLOWERS must be positive"));
        }
        Ok(Some(option))
    }
}
