// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.

use super::*;

#[test]
fn live_planner_settings_follow_the_statements_keyspace() {
    let statement = || {
        let mut ctx = StmtContext::default();
        Arc::make_mut(&mut ctx.scope).vardef = Some(Arc::new(tidb_vardef::VardefSnapshot::per_keyspace()));
        ctx
    };
    let a = statement();
    let b = statement();
    // Both contexts already exist when another session changes the settings.
    // The worker runs in b's scope even when it asks about a.
    let _scope = tidb_vardef::snapshot::enter(b.vardef());
    for value in [true, false] {
        for (ctx, enabled) in [(&a, value), (&b, !value)] {
            ctx.vardef().ignore_inlist_plan_digest().store(enabled, Ordering::Relaxed);
            ctx.vardef().stats_load_pseudo_timeout().store(!enabled, Ordering::Relaxed);
        }
        for (ctx, enabled) in [(&a, value), (&b, !value)] {
            assert_eq!(ctx.ignore_inlist_plan_digest(), enabled);
            assert_eq!(ctx.stats_load_pseudo_timeout(), !enabled);
        }
    }
}
