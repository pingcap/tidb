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

//! The `tidb_enable_noop_functions` gate: the clauses TiDB parses but only
//! implements as no-ops, and the read-only variables whose ON value the same
//! variable guards.
//!
//! Go spells this in two places that read one setting -- `preprocessor`'s
//! `checkNoopFuncs` for a query's clauses and `varsutil.go`'s `checkReadOnly`
//! for the `noop.go` variables -- so both live behind the one
//! `SessionVars.NoopFuncsMode` read,
//! [`tidb_variable::SessionVars::noop_funcs_mode`].

use tidb_variable::set_hooks::NoopFuncsMode;

use crate::{DriverError, Session, WarningLevel};

impl Session {
    /// The three-way `tidb_enable_noop_functions` decision, which every gated
    /// clause takes: `OFF` refuses with 1235, `WARN` warns with the same text
    /// and continues, `ON` says nothing.
    ///
    /// Go spells this rule once per call site
    /// (`preprocessor.checkNoopFuncs`, `varsutil.checkReadOnly`,
    /// `SimpleExec.executeBegin`); keeping it in one place here is what makes
    /// a new gated clause a one-line addition rather than a fourth copy of
    /// the same `if`.
    pub(crate) fn gate_noop_clause(
        &mut self,
        clause: &'static str,
        global: bool,
    ) -> Result<(), DriverError> {
        match self.vars.noop_funcs_mode(global) {
            NoopFuncsMode::On => Ok(()),
            NoopFuncsMode::Off => {
                // go appends the statement error into the warning buffer as
                // well (driver_tidb.go:376's error door), so SHOW WARNINGS
                // after the refused statement carries the same 1235 row.
                let error = DriverError::from(
                    tidb_expr::expression_errors::ERR_FUNCTIONS_NOOP_IMPL
                        .gen_with_stack_by_args(&[(clause).into()]),
                );
                self.append_driver_error(WarningLevel::Error, &error);
                Err(error)
            }
            NoopFuncsMode::Warn => {
                // Go `StatementContext.AppendWarning(expression.ErrFunctionsNoopImpl...)`.
                self.append_driver_error(
                    WarningLevel::Warning,
                    &DriverError::from(
                        tidb_expr::expression_errors::ERR_FUNCTIONS_NOOP_IMPL
                            .gen_with_stack_by_args(&[(clause).into()]),
                    ),
                );
                Ok(())
            }
        }
    }
}
