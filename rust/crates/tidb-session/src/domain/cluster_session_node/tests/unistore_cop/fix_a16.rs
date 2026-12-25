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

//! Statements about the protocol and the status server whose answers differed from Go's
//! (`testdata/fix_a16_go.txt`, each section run on Go master).

use super::*;
use crate::domain::cluster_session_node::do_bootstrap_sql_file;
use tidb_config::config_tree::config::{get_global_config, store_global_config, update_global};

/// The configuration's `initialize-sql-file` over a file holding `text`; both
/// go back when it is dropped, as in Go's tests.
struct InitializeSqlFile(std::path::PathBuf, Arc<tidb_config::config_tree::config::Config>);

impl InitializeSqlFile {
    fn new(text: &str) -> Self {
        let path = std::env::temp_dir().join(format!("a16-init-{}.sql", std::process::id()));
        std::fs::write(&path, text).unwrap();
        let name = path.to_string_lossy().into_owned();
        let restore = Self(path, get_global_config().into());
        update_global(|conf| conf.initialize_sql_file = name);
        restore
    }
}

impl Drop for InitializeSqlFile {
    fn drop(&mut self) {
        store_global_config(self.1.clone());
        let _ = std::fs::remove_file(&self.0);
    }
}

/// Go `TestEmptyInitSQLFile`, `TestInitSystemVariable`, `TestInitUsers` and
/// `TestErrorHappenWhileInit` (`pkg/session/test/session_test.go`): the file's
/// statements run, one that fails does not stop the rest, and a file that
/// cannot be read or parsed is an error.
#[test]
fn the_initialize_sql_file_runs_like_go() {
    let (stack, _users) = cop_backed_stack();
    assert_eq!(do_bootstrap_sql_file(&stack.factory), Ok(()), "no file is configured");
    {
        let file = InitializeSqlFile::new("create table test.t (c in);");
        assert_eq!(do_bootstrap_sql_file(&stack.factory).unwrap_err().0, "unable to parse InitializeSQLFile");
        std::fs::remove_file(&file.0).unwrap();
        assert_eq!(do_bootstrap_sql_file(&stack.factory).unwrap_err().0, "unable to read InitializeSQLFile");
    }
    let _file = InitializeSqlFile::new(
        "CREATE DATABASE initsqlfiletest;
SET GLOBAL tidb_enable_noop_variables = OFF;
create table test.t (c int);
insert into test.t values (\"abc\"); -- invalid statement
CREATE USER cloud_admin;
GRANT BACKUP_ADMIN, RESTORE_ADMIN ON *.* TO 'cloud_admin'@'%';
DROP USER root;
",
    );
    assert_eq!(do_bootstrap_sql_file(&stack.factory), Ok(()));
    let mut session = stack.factory.open_system_session().unwrap();
    assert_eq!(
        rows(&mut session, "select schema_name from information_schema.schemata where schema_name = 'initsqlfiletest'").len(),
        1
    );
    assert_eq!(rows(&mut session, "select * from test.t").len(), 0);
    assert_eq!(rows(&mut session, "select user from mysql.user where user = 'cloud_admin'").len(), 1);
    assert_eq!(rows(&mut session, "select user from mysql.user where user = 'root'").len(), 0);
    assert_eq!(
        rows(
            &mut session,
            "select variable_value from mysql.global_variables where variable_name = 'tidb_enable_noop_variables' and variable_value = 'OFF'",
        )
        .len(),
        1
    );
}
