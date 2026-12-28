// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.

use super::*;

#[test]
fn slow_purge_logging_follows_the_sessions_keyspace() {
    let session = || {
        let mut vars = tidb_variable::SessionVars::default();
        vars.set_vardef(std::sync::Arc::new(tidb_vardef::VardefSnapshot::per_keyspace()));
        vars
    };
    let a = session();
    let b = session();
    let _scope = tidb_vardef::snapshot::enter(b.vardef());
    for value in [true, false] {
        a.vardef().m_log_log_slow_purge().store(value, std::sync::atomic::Ordering::SeqCst);
        b.vardef().m_log_log_slow_purge().store(!value, std::sync::atomic::Ordering::SeqCst);
        let skip = should_skip_slow_log_for_internal_mv_maintenance;
        assert_eq!(skip(&a, "PurgeMaterializedViewLog"), !value);
        assert_eq!(skip(&b, "PurgeMaterializedViewLog"), value);
        assert!(!skip(&a, "Select"));
    }
}
