// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! This branch's tests of `@@tidb_last_ddl_info`'s sequence number, kept out of upstream's
//! `tests_ddl_service.rs` (`rust/docs/multi-keyspace/CONTRIBUTING.md`, 5.4).

use super::*;

/// Go `recordLastDDLInfo`: `@@tidb_last_ddl_info.seq_num` is the finished
/// job's `job.SeqNum`, which the owner's job scheduler of the session's
/// keyspace assigned -- on this node or another. The session keeps no count
/// of its own: it reports each number the finished job carries, in whatever
/// order they come.
#[test]
fn the_last_ddl_info_reports_the_finished_jobs_sequence_number() {
    let mut session = Session::new();
    session.run("CREATE DATABASE d_seq").unwrap();
    for seq_num in [41, 7, 7] {
        let parsed = drop_database(&mut session, "d_seq");
        let report = ClusterDdlReport::Applied {
            schema_version: 9,
            created_id: None,
            warnings: Vec::new(),
            seq_num,
        };
        session.begin_ddl_statement(&parsed).unwrap();
        session
            .run_executor_call("DROP DATABASE d_seq", &parsed, |_| Ok(report))
            .unwrap();
        assert_eq!(
            row_text(session.run("SELECT @@tidb_last_ddl_info")),
            [[format!(
                r#"{{"query":"DROP DATABASE d_seq","seq_num":{seq_num}}}"#
            )]]
        );
    }
    // An error before the job reached history leaves the last info, as Go's
    // nil `historyJob` does.
    let parsed = drop_database(&mut session, "d_seq");
    session
        .run_executor_call("DROP DATABASE d_seq", &parsed, |_| {
            Err(tidb_terror::MysqlError::sql_error(1105, "the owner is gone"))
        })
        .unwrap_err();
    assert_eq!(
        row_text(session.run("SELECT @@tidb_last_ddl_info")),
        [[r#"{"query":"DROP DATABASE d_seq","seq_num":7}"#]]
    );
}
