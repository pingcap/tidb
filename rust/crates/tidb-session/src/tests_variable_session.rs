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

//! Variable-package tests that need a live `SessionVars`, which stays in
//! this crate until Go's `SessionVars` is ported into `tidb-variable`.

use tidb_variable::sysvar::*;

#[test]
fn setter_scope_contract_matches_go() {
    let mut vars = mock_session_vars();
    for definition in SYS_VARS {
        if !definition.has_session_scope() {
            let error = vars
                .set_system(definition.name, definition.value.to_owned())
                .expect_err("SESSION must reject a non-session variable");
            assert!(
                error.equal(&tidb_variable::variable_errors::ERR_INCORRECT_SCOPE)
                    || error.equal(&tidb_variable::variable_errors::ERR_GLOBAL_VARIABLE)
                    || error.equal(&tidb_variable::variable_errors::ERR_UNKNOWN_SYSTEM_VAR),
                "unexpected SESSION error for {}: {error:?}",
                definition.name
            );
        }
        if !definition.has_global_scope() && !definition.has_instance_scope() {
            let error = vars
                .set_global(definition.name, definition.value.to_owned())
                .expect_err("GLOBAL must reject a non-global/non-instance variable");
            assert!(
                error.equal(&tidb_variable::variable_errors::ERR_INCORRECT_SCOPE)
                    || error.equal(&tidb_variable::variable_errors::ERR_LOCAL_VARIABLE),
                "unexpected GLOBAL error for {}: {error:?}",
                definition.name
            );
        }
    }
}

/// Go `TestInstanceConfigHasMatchingSysvar`: every serialized `[instance]`
/// option must have a same-named system variable for unified routing.

#[test]
fn sem_enable_and_disable_change_new_session_defaults() {
    struct DisableSemOnDrop;

    impl Drop for DisableSemOnDrop {
        fn drop(&mut self) {
            tidb_sem::disable();
        }
    }

    tidb_sem::disable();
    let _reset = DisableSemOnDrop;

    tidb_sem::enable();
    let enabled = mock_session_vars();
    assert_eq!(
        enabled.get_system("tidb_enable_enhanced_security").unwrap(),
        "ON"
    );
    assert_eq!(enabled.get_system("hostname").unwrap(), "localhost");

    let mut recovery = crate::Session::new();
    recovery.set_user(tidb_parser::auth::UserIdentity::authenticated("recovery", "127.0.0.1", "recovery", "%"));
    recovery.attach_privileges(tidb_privilege::PrivilegeRegistry::default());
    assert!(recovery.sem_hides_status_var("tidb_gc_leader_desc"));
    recovery.enable_privilege_bypass();
    assert!(
        !recovery.sem_hides_status_var("tidb_gc_leader_desc"),
        "skip-grant-table satisfies RESTRICTED_STATUS_ADMIN verification",
    );

    tidb_sem::disable();
    let disabled = mock_session_vars();
    assert_eq!(
        disabled
            .get_system("tidb_enable_enhanced_security")
            .unwrap(),
        "OFF"
    );
}

/// `SessionVars` over a fresh domain's GLOBAL tier (Go's
/// `GlobalVarsAccessor`, with its scope checks and SetGlobal hooks), as a
/// session installs it.
fn mock_session_vars() -> tidb_variable::vars::SessionVars {
    let mut vars = tidb_variable::vars::SessionVars::new();
    vars.seed_from_globals(std::sync::Arc::new(
        tidb_domain::global_sysvars::GlobalSysvars::new(),
    ))
    .expect("the domain's GLOBAL tier seeds a session");
    vars
}
