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

//! Go master `pkg/ddl/ttl_test.go`'s Starter TTL job interval tests
//! (5da082e132b), NextGen only.

// Runs on jemalloc, as the server binary does.
use tidb_jemalloc as _;

use tidb_ddl_build::{check_ttl_job_interval, ttl_info_from_options};

fn options(sql: &str) -> Vec<tidb_ast::TableOption> {
    let tidb_ast::Stmt::Ddl(ddl) = tidb_parser::parse(sql).expect("CREATE TABLE parses") else {
        panic!("a DDL");
    };
    let tidb_ast::DdlStmt::CreateTable(create) = ddl.as_ref() else {
        panic!("a CREATE TABLE");
    };
    create.table_options.clone()
}

/// Go `TestGetTTLInfoInOptionsStarterDefault`.
#[test]
fn get_ttl_info_in_options_starter_default() {
    if !tidb_config_kerneltype::is_next_gen() {
        return;
    }
    tidb_config_deploymode::set(tidb_config_deploymode::Mode::Starter).unwrap();
    let ttl = "create table t (test_column datetime) TTL = test_column + interval 5 year";
    let info = ttl_info_from_options(&options(ttl))
        .unwrap()
        .expect("a TTL table");
    assert_eq!(
        info.job_interval,
        tidb_model::STARTER_DEFAULT_TTL_JOB_INTERVAL
    );

    let info = ttl_info_from_options(&options(&format!("{ttl} TTL_JOB_INTERVAL = '15m'")))
        .unwrap()
        .expect("a TTL table");
    assert_eq!(info.job_interval, "15m");

    let error =
        ttl_info_from_options(&options(&format!("{ttl} TTL_JOB_INTERVAL = '1h'"))).unwrap_err();
    assert!(error.to_string().contains("TTL_JOB_INTERVAL"), "{error}");
    tidb_config_deploymode::set(tidb_config_deploymode::Mode::Premium).unwrap();
}

/// Go `TestCheckTTLJobIntervalInStarter`.
#[test]
fn check_ttl_job_interval_in_starter() {
    if !tidb_config_kerneltype::is_next_gen() {
        return;
    }
    tidb_config_deploymode::set(tidb_config_deploymode::Mode::Starter).unwrap();
    check_ttl_job_interval("15m").unwrap();
    let error = check_ttl_job_interval("1h").unwrap_err();
    assert!(
        error
            .to_string()
            .contains("TTL_JOB_INTERVAL other than '15m'"),
        "{error}"
    );
    tidb_config_deploymode::set(tidb_config_deploymode::Mode::Premium).unwrap();
}
