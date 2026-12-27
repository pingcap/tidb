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

/// Go's `error` from the variable package: the `*terror.Error` its
/// validation raises (`ErrWrongValueForVar.GenWithStackByArgs(...)` and
/// friends), a catalogued `*mysql.SQLError`, or a `Validation` closure's own
/// `errors.Errorf` (unclassed, reported as 1105).
pub type VarError = tidb_terror::MysqlError;

fn of_name(prototype: &tidb_terror::TerrorError, name: &str) -> VarError {
    VarError::from_terror(&prototype.gen_with_stack_by_args(&[name.to_ascii_lowercase().into()]))
}

/// Go `ErrUnknownSystemVar.GenWithStackByArgs(name)` (1193).
#[must_use]
pub fn unknown_system_var(name: &str) -> VarError {
    of_name(&crate::variable_errors::ERR_UNKNOWN_SYSTEM_VAR, name)
}

/// Go `errLocalVariable.FastGenByArgs(name)` (1228).
#[must_use]
pub fn local_variable(name: &str) -> VarError {
    of_name(&crate::variable_errors::ERR_LOCAL_VARIABLE, name)
}

/// Go `errGlobalVariable.FastGenByArgs(name)` (1229).
#[must_use]
pub fn global_variable(name: &str) -> VarError {
    of_name(&crate::variable_errors::ERR_GLOBAL_VARIABLE, name)
}

/// Go `ErrIncorrectScope.FastGenByArgs(name, scope)` (1238).
#[must_use]
pub fn incorrect_scope(name: &str, scope: &str) -> VarError {
    VarError::from_terror(
        &crate::variable_errors::ERR_INCORRECT_SCOPE
            .gen_with_stack_by_args(&[name.to_ascii_lowercase().into(), scope.into()]),
    )
}
