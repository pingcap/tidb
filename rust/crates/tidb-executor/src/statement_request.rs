//! What every coprocessor request of a statement carries besides its ranges
//! and payload, for the requests that are built outside `distsql.Select`:
//! ANALYZE's and ADMIN CHECKSUM's.

/// The statement's part of its requests.
#[derive(Clone, Debug, Default)]
pub(crate) struct StatementRequest {
    /// Go `SetExplicitRequestSourceType(SessionVars.ExplicitRequestSourceType)`.
    pub(crate) explicit_request_source_type: String,
    pub(crate) rpc_interceptor: tidb_kv::RpcInterceptorOption,
    /// The statement ctx's values: its `RUDetails`, which the sends charge,
    /// and its `StmtCtx.GetResourceGroupTagger`.
    pub(crate) kv_context: tidb_kv::StatementKvContext,
    /// Go `SessionVars.KVVars`.
    pub(crate) kv_vars: tidb_kv::KvVars,
}

impl StatementRequest {
    /// The requests of `ctx`'s statement, sent under its ctx.
    pub(crate) fn of(ctx: &crate::StmtContext) -> Self {
        Self {
            explicit_request_source_type: ctx.request_source().explicit_source_type.clone(),
            rpc_interceptor: ctx.rpc_interceptor(),
            kv_context: ctx.statement_kv_context().map(|cell| cell.get()).unwrap_or_default(),
            kv_vars: ctx.kv_vars().clone(),
        }
    }

    /// The end of Go's builder chains: `SetResourceGroupTagger`,
    /// `SetExplicitRequestSourceType`, `Build`.
    pub(crate) fn build(
        self,
        builder: &mut tidb_distsql::RequestBuilder,
        cancellation: std::sync::Arc<tidb_kv::CancelHandle>,
    ) -> Result<tidb_kv::TransportRequest, String> {
        if let Some(tagger) = &self.kv_context.resource_group_tagger {
            builder.set_resource_group_tagger(tagger.tag_builder());
        }
        Ok(builder
            .set_explicit_request_source_type(self.explicit_request_source_type)
            .build_transport_request(cancellation)
            .map_err(|error| format!("{error:?}"))?
            .with_rpc_interceptor(self.rpc_interceptor)
            .with_kv_context(self.kv_context)
            .with_variables(self.kv_vars.0))
    }
}
