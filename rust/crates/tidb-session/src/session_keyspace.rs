// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! This branch's inherent `Session` methods: the keyspace a session acts for
//! (`rust/docs/design/2026-11-24-multi-keyspace-server.md`, §6.1) and its
//! domain's RU version, kept out of upstream's files
//! (`rust/docs/multi-keyspace/CONTRIBUTING.md`, 5.1).

use std::sync::Arc;

use crate::Session;

impl Session {
    /// The keyspace this session acts for (design §6.1): its domain's
    /// runtime identity, or the process's configured keyspace for a session
    /// whose domain bound none. Its slow-log and statement-summary keyspace,
    /// resource-group tags, username policy and IMPORT INTO keys read it.
    #[must_use]
    pub fn keyspace_context(&self) -> Arc<tidb_keyspace::KeyspaceContext> {
        self.keyspace
            .clone()
            .unwrap_or_else(|| Arc::new(tidb_keyspace::KeyspaceContext::unbound()))
    }

    /// Go `domain.GetDomain(sctx).GetRUVersion()`: the RU version of the
    /// session's own domain's controller (its keyspace's), or the
    /// process-bound one where the domain has none.
    pub(crate) fn domain_ru_version(&self) -> tidb_pd_client::rm_client::RuVersion {
        self.domain_services()
            .and_then(|services| services.domain.upgrade())
            .and_then(|domain| domain.ru_version_provider())
            .map_or_else(tidb_topsql_stmtstats::bound_ru_version, |provider| {
                provider.get_ru_version()
            })
    }
}

#[test]
fn statement_taggers_reuse_unbound_settings_and_distinguish_bound_keyspaces() {
    let mut session = Session::new();
    let publish = |session: &mut Session| {
        session.run("select 1").unwrap();
        session.statement_kv_context_cell().get().resource_group_tagger.unwrap()
    };
    session.keyspace = None;
    let unbound = publish(&mut session);
    assert!(Arc::ptr_eq(&unbound, &publish(&mut session)));

    let first = Arc::new(tidb_keyspace::KeyspaceContext::new("tenant_a", Some(1)));
    session.keyspace = Some(Arc::clone(&first));
    let a = publish(&mut session);
    assert!(!Arc::ptr_eq(&unbound, &a));
    assert!(Arc::ptr_eq(&a, &publish(&mut session)));

    session.keyspace = Some(Arc::new(tidb_keyspace::KeyspaceContext::new("tenant_b", Some(2))));
    let b = publish(&mut session);
    assert!(!Arc::ptr_eq(&a, &b));
    session.keyspace = Some(first);
    assert!(Arc::ptr_eq(&a, &publish(&mut session)));
}
