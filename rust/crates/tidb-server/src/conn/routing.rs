// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.

//! Resolve a connection once, before authentication. A reset or change of
//! user still runs on that store, under its admission ticket.

use super::*;
use crate::keyspace_registry::{ConnectionRouter, Routed};
use tidb_domain::server_id::{AdmissionTicket, Greeting};

pub(super) struct Route<'a, F> {
    pub(super) router: Option<&'a dyn ConnectionRouter<F>>,
    pub(super) greeting: Option<Greeting>,
    pub(super) selected: Option<Routed<F>>,
    ticket: Option<AdmissionTicket>,
    keyspace: Option<Arc<tidb_keyspace::KeyspaceContext>>,
    tenant: Option<(tidb_logutil::TenantGuard, tidb_goruntime::proc::TenantScope)>,
}

impl<F> Default for Route<'_, F> {
    fn default() -> Self {
        Self { router: None, greeting: None, selected: None, ticket: None, keyspace: None, tenant: None }
    }
}

impl<F: QuerySessionFactory> ClientConn<'_, F> {
    pub(super) fn select_keyspace(&mut self, auth: &[u8]) -> Result<(), MysqlError> {
        if let Some(router) = self.route.router {
            let (selected, ticket) = router
                .route(&self.user, self.connection_id, self.route.greeting)
                .ok_or_else(|| self.route_error(auth))?;
            self.route.selected = Some(selected);
            self.route.ticket = ticket;
        }
        let keyspace = self
            .route
            .selected
            .as_ref()
            .map_or(self.factory, |r| r.0.as_ref())
            .keyspace_context()
            .unwrap_or_else(|| Arc::new(tidb_keyspace::KeyspaceContext::unbound()));
        if tidb_keyspace::is_multi_keyspace_mode() {
            self.route.tenant = Some((
                tidb_logutil::enter_tenant(keyspace.name()),
                tidb_goruntime::proc::enter_tenant(tidb_goruntime::tenant::register(keyspace.name(), keyspace.id())),
            ));
        }
        self.route.keyspace = Some(keyspace);
        Ok(())
    }

    fn route_error(&self, auth: &[u8]) -> MysqlError {
        login_error(ErrAccessDenied, *b"28000", access_denied_message(&self.user, &self.peer.peer_host(), auth))
    }

    pub(super) fn keyspace_name(&self) -> &str {
        self.route.keyspace.as_ref().map_or("", |ks| ks.name())
    }

    pub(super) fn error_keyspace(&self) -> &str {
        if self.route.tenant.is_some() {
            self.keyspace_name()
        } else {
            ""
        }
    }

    pub(super) fn accounts(&self) -> &ConfiguredUserStore {
        self.route.selected.as_ref().map_or(self.users, |r| r.1.as_ref())
    }

    pub(super) fn resolve_name(&mut self, resp: &AuthResponse) -> Result<(), MysqlError> {
        let multi = tidb_keyspace::is_multi_keyspace_mode();
        let token = resp.auth_plugin == tidb_mysql::consts::AuthTiDBSessionToken;
        if multi {
            if tidb_keyspace::keyspace_of_user(&self.user).is_some_and(|name| name != self.keyspace_name()) {
                return Err(MysqlError::from_terror(&tidb_server_err::ERR_USER_PREFIX_MISMATCH));
            }
            if token {
                return Err(self.route_error(&resp.auth));
            }
        }
        if (multi || tidb_config_deploymode::is_starter()) && !token {
            let policy = self.route.keyspace.as_ref().expect("routed connection").username_policy();
            let users = self.route.selected.as_ref().map_or(self.users, |r| r.1.as_ref());
            match_identity_with_variants(users, &policy, &mut self.user, &self.peer.peer_host())?;
        }
        Ok(())
    }

    pub(super) fn open_routed_session(&self, context: SessionContext) -> Result<F::Session, MysqlError> {
        let factory = self.route.selected.as_ref().map_or(self.factory, |r| r.0.as_ref());
        let open = || open_session_with_collation(factory, context, self.collation);
        match &self.route.ticket {
            None => open(),
            Some(ticket) => ticket.register(open).ok_or_else(|| self.route_error(&[]))?,
        }
    }
}
