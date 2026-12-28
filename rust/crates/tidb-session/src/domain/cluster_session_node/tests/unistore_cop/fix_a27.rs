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

//! What the account statements refuse, in which order, and whom they name
//! (`testdata/fix_a27_go.txt`, each section run on Go master).

use super::masking_policy_restrict::login_at;
use super::sql_kit::*;
use super::*;

go_answers! { "fix_a27_go.txt":
    /// Go `loadOptions` reads the expiry clauses backwards and stops at the
    /// first: one that is overwritten is not even checked.
    the_last_password_expire_clause_counts,
    /// Go `checkPasswordHistoryRule` and its siblings refuse a plugin they
    /// cannot compare (1524); without a reuse rule none of them runs.
    a_plugin_without_reuse_checks_needs_a_reuse_rule_to_be_refused,
    /// Go `buildAdditionalPasswordEntry` runs after `checkPasswordReusePolicy`.
    the_history_check_comes_before_the_secondary_password,
    an_anonymous_user_and_missing_ones,
    token_issuers_and_attributes,
}

/// Go `executeSetPwd` names `sessVars.User.Hostname`, where the client is,
/// and not the host pattern of the account it matched.
#[test]
fn set_password_for_another_account_names_the_clients_host() {
    let (stack, users) = cop_backed_stack();
    let mut root = session(&stack, 1);
    exec_all(&mut root, &["create user p27 identified by 'pw'", "create user q27", "grant select on test.* to p27"]);
    let mut tk = login_at(&stack, &users, "p27", "127.0.0.1", 2);
    let error = tk.run("set password for q27 = 'y'").expect_err("no SUPER").to_mysql_error();
    assert_eq!((error.code, error.message.as_str()), (1044, "Access denied for user 'p27'@'127.0.0.1' to database 'mysql'"));
}
