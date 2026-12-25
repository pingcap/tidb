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

//! Complete structural translation of `pkg/parser/ddl_resource_group_parser.go`.

use tidb_ast::{
    AlterResourceGroupStmt, CreateResourceGroupStmt, DdlStmt, DropResourceGroupStmt,
    ResourceGroupBackgroundOption, ResourceGroupBurstable, ResourceGroupOption,
    ResourceGroupPriority, ResourceGroupRate, ResourceGroupRunawayAction,
    ResourceGroupRunawayOption, ResourceGroupRunawayRule, ResourceGroupRunawayWatch,
    RunawayWatchType,
};
use tidb_lexer::kw;

use crate::{PResult, Parser};

impl<'sql> Parser<'sql> {
    pub(crate) fn is_resource_group_source_statement(&self) -> bool {
        (self.is_kw(kw::CREATE) || self.is_kw(kw::ALTER) || self.is_kw(kw::DROP))
            && self.is_kw_at(1, kw::RESOURCE)
            && self.is_kw_at(2, kw::GROUP)
    }

    pub(crate) fn parse_resource_group_source_statement(&mut self) -> PResult<DdlStmt> {
        if self.is_kw(kw::CREATE) {
            Ok(DdlStmt::CreateResourceGroup(Box::new(
                self.parse_create_resource_group()?,
            )))
        } else if self.is_kw(kw::ALTER) {
            Ok(DdlStmt::AlterResourceGroup(Box::new(
                self.parse_alter_resource_group()?,
            )))
        } else {
            Ok(DdlStmt::DropResourceGroup(Box::new(
                self.parse_drop_resource_group()?,
            )))
        }
    }

    fn parse_create_resource_group(&mut self) -> PResult<CreateResourceGroupStmt> {
        self.expect_kw(kw::CREATE)?;
        self.expect_kw(kw::RESOURCE)?;
        self.expect_kw(kw::GROUP)?;
        let if_not_exists = self.parse_if_not_exists()?;
        let name = self.parse_resource_group_name()?;
        let options = self.parse_resource_group_options()?;
        Ok(CreateResourceGroupStmt {
            if_not_exists,
            name,
            options,
        })
    }

    fn parse_alter_resource_group(&mut self) -> PResult<AlterResourceGroupStmt> {
        self.expect_kw(kw::ALTER)?;
        self.expect_kw(kw::RESOURCE)?;
        self.expect_kw(kw::GROUP)?;
        let if_exists = self.parse_if_exists()?;
        let name = self.parse_resource_group_name()?;
        let options = self.parse_resource_group_options()?;
        Ok(AlterResourceGroupStmt {
            if_exists,
            name,
            options,
        })
    }

    fn parse_drop_resource_group(&mut self) -> PResult<DropResourceGroupStmt> {
        self.expect_kw(kw::DROP)?;
        self.expect_kw(kw::RESOURCE)?;
        self.expect_kw(kw::GROUP)?;
        let if_exists = self.parse_if_exists()?;
        Ok(DropResourceGroupStmt {
            if_exists,
            name: self.parse_resource_group_name()?,
        })
    }

    /// Go `ResourceGroupName`.
    pub(crate) fn parse_resource_group_name(&mut self) -> PResult<String> {
        if self.is_kw(kw::DEFAULT) {
            return Ok(self.bump().text.into_owned());
        }
        self.parse_identifier()
    }

    fn parse_resource_group_options(&mut self) -> PResult<Vec<ResourceGroupOption>> {
        self.parse_unique_options(
            Self::parse_resource_group_option,
            |left, right| std::mem::discriminant(left) == std::mem::discriminant(right),
            "Dupliated options specified",
        )
    }

    fn parse_resource_group_option(&mut self) -> PResult<ResourceGroupOption> {
        Ok(if self.is_kw(kw::RU_PER_SEC) {
            self.advance();
            self.accept_eq();
            ResourceGroupOption::RuPerSec(if self.is_kw(kw::UNLIMITED) {
                self.advance();
                ResourceGroupRate::Unlimited
            } else {
                ResourceGroupRate::Limited(self.parse_length_num()?)
            })
        } else if self.is_kw(kw::PRIORITY) {
            self.advance();
            self.accept_eq();
            let priority = match self.peek().keyword {
                kw::LOW => ResourceGroupPriority::Low,
                kw::MEDIUM => ResourceGroupPriority::Medium,
                kw::HIGH => ResourceGroupPriority::High,
                _ => return Err(self.err_here("expected LOW, MEDIUM, or HIGH resource group priority")),
            };
            self.advance();
            ResourceGroupOption::Priority(priority)
        } else if self.is_kw(kw::BURSTABLE) {
            self.advance();
            let written = self.is_op("=");
            self.accept_eq();
            let policy = match self.peek().keyword {
                kw::MODERATED => Some(ResourceGroupBurstable::Moderated),
                kw::UNLIMITED => Some(ResourceGroupBurstable::Unlimited),
                kw::OFF => Some(ResourceGroupBurstable::Off),
                _ if written => return Err(self.err_here("expected MODERATED, UNLIMITED or OFF")),
                _ => None,
            };
            if policy.is_some() {
                self.advance();
            }
            ResourceGroupOption::Burstable(policy.unwrap_or(ResourceGroupBurstable::Moderated))
        } else if self.is_kw(kw::QUERY_LIMIT) {
            self.advance();
            ResourceGroupOption::QueryLimit(self.parse_resource_group_list(
                Self::parse_runaway_option,
                duplicate_runaway_option,
                "Dupliated runaway options specified",
            )?)
        } else if self.is_kw(kw::BACKGROUND) {
            self.advance();
            ResourceGroupOption::Background(self.parse_resource_group_list(
                Self::parse_background_option,
                |left, right| std::mem::discriminant(left) == std::mem::discriminant(right),
                "Dupliated background options specified",
            )?)
        } else {
            return Err(self.err_here("expected a resource group option"));
        })
    }

    /// The options of `QUERY_LIMIT` and `BACKGROUND`: a parenthesized list,
    /// which may be empty, or `NULL`.
    fn parse_resource_group_list<T>(
        &mut self,
        parse: fn(&mut Self) -> PResult<T>,
        same: fn(&T, &T) -> bool,
        duplicated: &str,
    ) -> PResult<Vec<T>> {
        self.accept_eq();
        if self.is_kw(kw::NULL) {
            self.advance();
            return Ok(Vec::new());
        }
        self.expect_op("(")?;
        let options = if self.is_op(")") {
            Vec::new()
        } else {
            self.parse_unique_options(parse, same, duplicated)?
        };
        self.expect_op(")")?;
        Ok(options)
    }

    fn parse_background_option(&mut self) -> PResult<ResourceGroupBackgroundOption> {
        Ok(if self.is_kw(kw::TASK_TYPES) {
            self.advance();
            self.accept_eq();
            ResourceGroupBackgroundOption::TaskTypes(self.parse_string_lit()?)
        } else if self.is_kw(kw::UTILIZATION_LIMIT) {
            self.advance();
            self.accept_eq();
            ResourceGroupBackgroundOption::UtilizationLimit(self.parse_length_num()?)
        } else {
            return Err(self.err_here("expected a BACKGROUND option"));
        })
    }

    pub(crate) fn parse_string_lit(&mut self) -> PResult<String> {
        self.parse_string_literal("expected a string")
    }

    fn parse_runaway_option(&mut self) -> PResult<ResourceGroupRunawayOption> {
        let keyword = self.peek().keyword;
        if !matches!(
            keyword,
            kw::EXEC_ELAPSED | kw::PROCESSED_KEYS | kw::RU | kw::ACTION | kw::WATCH
        ) {
            return Err(self.err_here("expected a QUERY_LIMIT option"));
        }
        self.advance();
        self.accept_eq();
        Ok(match keyword {
            kw::EXEC_ELAPSED => {
                let value = self.parse_string_lit()?;
                self.check_go_duration("EXEC_ELAPSED", &value)?;
                ResourceGroupRunawayOption::Rule(ResourceGroupRunawayRule::ExecElapsed(value))
            }
            kw::PROCESSED_KEYS => {
                ResourceGroupRunawayOption::Rule(ResourceGroupRunawayRule::ProcessedKeys(self.parse_int64_num()?))
            }
            kw::RU => ResourceGroupRunawayOption::Rule(ResourceGroupRunawayRule::RequestUnit(self.parse_int64_num()?)),
            kw::ACTION => ResourceGroupRunawayOption::Action(self.parse_runaway_action()?),
            _ => {
                let watch_type = self.parse_runaway_watch_type()?;
                let mut duration = None;
                if self.is_kw(kw::DURATION) {
                    self.advance();
                    self.accept_eq();
                    if self.is_kw(kw::UNLIMITED) {
                        self.advance();
                    } else {
                        let value = tidb_mysql::to_lowercase(&self.parse_string_lit()?);
                        if value != "unlimited" && !value.is_empty() {
                            self.check_go_duration("WATCH DURATION", &value)?;
                            duration = Some(value);
                        }
                    }
                }
                ResourceGroupRunawayOption::Watch(ResourceGroupRunawayWatch { watch_type, duration })
            }
        })
    }

    /// Go `ResourceGroupRunawayActionOption`.
    pub(crate) fn parse_runaway_action(&mut self) -> PResult<ResourceGroupRunawayAction> {
        let action = match self.peek().keyword {
            kw::DRYRUN => ResourceGroupRunawayAction::DryRun,
            kw::COOLDOWN => ResourceGroupRunawayAction::Cooldown,
            kw::KILL => ResourceGroupRunawayAction::Kill,
            kw::SWITCH_GROUP => {
                self.advance();
                self.expect_op("(")?;
                let name = self.parse_resource_group_name()?;
                self.expect_op(")")?;
                return Ok(ResourceGroupRunawayAction::SwitchGroup(name));
            }
            _ => return Err(self.err_here("expected a runaway action")),
        };
        self.advance();
        Ok(action)
    }

    /// Go `ResourceGroupRunawayWatchOption`.
    pub(crate) fn parse_runaway_watch_type(&mut self) -> PResult<RunawayWatchType> {
        let watch_type = match self.peek().keyword {
            kw::EXACT => RunawayWatchType::Exact,
            kw::SIMILAR => RunawayWatchType::Similar,
            kw::PLAN => RunawayWatchType::Plan,
            _ => return Err(self.err_here("expected SIMILAR, EXACT, or PLAN")),
        };
        self.advance();
        Ok(watch_type)
    }

    /// Go's `time.ParseDuration` check of the string just read as the value of
    /// `option`.
    pub(crate) fn check_go_duration(&self, option: &str, value: &str) -> PResult<()> {
        tidb_config_configtypes::parse_duration(value).map(drop).map_err(|error| {
            self.err_action(&format!("The {option} option is not a valid duration: {error}"))
        })
    }
}

/// Go `CheckRunawayAppend`: every rule may stand, one action and one watch.
fn duplicate_runaway_option(
    existing: &ResourceGroupRunawayOption,
    candidate: &ResourceGroupRunawayOption,
) -> bool {
    matches!(
        (existing, candidate),
        (ResourceGroupRunawayOption::Action(_), ResourceGroupRunawayOption::Action(_))
            | (ResourceGroupRunawayOption::Watch(_), ResourceGroupRunawayOption::Watch(_))
    )
}
