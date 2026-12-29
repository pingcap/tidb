// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::borrow::Cow;

use crate::trace::TraceContext;

pub const INTERNAL_TXN_OTHERS: &str = "others";
pub const INTERNAL_TXN_GC: &str = "gc";
pub const INTERNAL_TXN_META: &str = INTERNAL_TXN_OTHERS;
pub const INTERNAL_TXN_STATS: &str = "stats";
/// The type of region-cache refresh Gets.
pub const INTERNAL_TXN_STORE_CACHE_REFRESH: &str = "store_cache_refresh";

pub const EXPLICIT_TYPE_EMPTY: &str = "";
pub const EXPLICIT_TYPE_LIGHTNING: &str = "lightning";
pub const EXPLICIT_TYPE_BR: &str = "br";
pub const EXPLICIT_TYPE_DUMPLING: &str = "dumpling";
pub const EXPLICIT_TYPE_BACKGROUND: &str = "background";
pub const EXPLICIT_TYPE_DDL: &str = "ddl";
pub const EXPLICIT_TYPE_STATS: &str = "stats";
pub const EXPLICIT_TYPE_IMPORT: &str = "import";
pub const EXPLICIT_TYPE_LIST: [&str; 8] = [
    EXPLICIT_TYPE_EMPTY,
    EXPLICIT_TYPE_LIGHTNING,
    EXPLICIT_TYPE_BR,
    EXPLICIT_TYPE_DUMPLING,
    EXPLICIT_TYPE_BACKGROUND,
    EXPLICIT_TYPE_DDL,
    EXPLICIT_TYPE_STATS,
    EXPLICIT_TYPE_IMPORT,
];

pub const INTERNAL_REQUEST: &str = "internal";
pub const INTERNAL_REQUEST_PREFIX: &str = "internal_";
pub const EXTERNAL_REQUEST: &str = "external";
pub const SOURCE_UNKNOWN: &str = "unknown";

struct RequestSourceKey;
struct ResourceGroupNameKey;

/// Source identity carried by TiKV requests and resource-control admission.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RequestSource {
    pub internal: bool,
    /// Borrowed for the statement kinds a server names.
    pub source_type: Cow<'static, str>,
    pub explicit_source_type: String,
}

impl RequestSource {
    pub fn set_internal(&mut self, internal: bool) {
        self.internal = internal;
    }

    pub fn set_source_type(&mut self, source_type: impl Into<Cow<'static, str>>) {
        self.source_type = source_type.into();
    }

    pub fn set_explicit_source_type(&mut self, source_type: impl Into<String>) {
        self.explicit_source_type = source_type.into();
    }

    pub fn get_request_source(&self) -> String {
        build_request_source(self.internal, &self.source_type, &self.explicit_source_type)
    }

    pub fn context_value(&self) -> String {
        self.get_request_source()
    }

    #[inline]
    pub fn is_internal(&self) -> bool {
        self.internal && (!self.source_type.is_empty() || !self.explicit_source_type.is_empty())
    }
}

/// client-go `BuildRequestSource`, which `RequestSource.GetRequestSource`
/// is over its own fields: the labels `origin_source[_explicit]` joined by
/// `_`, or `unknown` when no source type is set. TiDB's request contexts
/// call it with their own fields.
pub fn build_request_source(internal: bool, source_type: &str, explicit_source_type: &str) -> String {
    if source_type.is_empty() && explicit_source_type.is_empty() {
        return SOURCE_UNKNOWN.to_owned();
    }
    let origin = if internal { INTERNAL_REQUEST } else { EXTERNAL_REQUEST };
    let source = if source_type.is_empty() { SOURCE_UNKNOWN } else { source_type };
    let explicit = (!explicit_source_type.is_empty() && explicit_source_type != source_type).then_some(explicit_source_type);
    // With room for the replica a read's sender puts before it
    // (`patchRequestSource`), so that it needs no second allocation.
    let mut value = String::with_capacity(
        "stale_follower_".len() + origin.len() + 1 + source.len() + explicit.map_or(0, |explicit| 1 + explicit.len()),
    );
    value.push_str(origin);
    value.push('_');
    value.push_str(source);
    if let Some(explicit) = explicit {
        value.push('_');
        value.push_str(explicit);
    }
    value
}

pub fn is_request_source_internal(source: Option<&RequestSource>) -> bool {
    source.is_some_and(RequestSource::is_internal)
}

pub fn is_internal_request(source: &str) -> bool {
    source.starts_with(INTERNAL_REQUEST)
}

pub fn with_internal_source_type(
    context: &TraceContext,
    source: impl Into<String>,
) -> TraceContext {
    context.with_value::<RequestSourceKey, _>(RequestSource {
        internal: true,
        source_type: Cow::Owned(source.into()),
        explicit_source_type: String::new(),
    })
}

pub fn with_internal_source_and_task_type(
    context: &TraceContext,
    source: impl Into<String>,
    task_name: impl Into<String>,
) -> TraceContext {
    context.with_value::<RequestSourceKey, _>(RequestSource {
        internal: true,
        source_type: Cow::Owned(source.into()),
        explicit_source_type: task_name.into(),
    })
}

pub fn with_request_source(context: &TraceContext, source: RequestSource) -> TraceContext {
    context.with_value::<RequestSourceKey, _>(source)
}

/// Go `ctx.Value(kv.RequestSourceKey).(kv.RequestSource)`: the source the
/// context carries, if any.
pub fn request_source_value(context: &TraceContext) -> Option<&RequestSource> {
    context.value::<RequestSourceKey, RequestSource>()
}

pub fn request_source_from_context(context: &TraceContext) -> String {
    context
        .value::<RequestSourceKey, RequestSource>()
        .map(RequestSource::get_request_source)
        .unwrap_or_else(|| SOURCE_UNKNOWN.to_owned())
}

pub fn with_resource_group_name(
    context: &TraceContext,
    group_name: impl Into<String>,
) -> TraceContext {
    context.with_value::<ResourceGroupNameKey, _>(group_name.into())
}

pub fn resource_group_name_from_context(context: &TraceContext) -> &str {
    context
        .value::<ResourceGroupNameKey, String>()
        .map(String::as_str)
        .unwrap_or_default()
}

/// client-go `ResourceGroupNameFromCtx(bo.GetCtx())` as a lock resolver
/// request's resource group: none (so no resource control) unless the
/// caller put one in the ctx with [`with_resource_group_name`].
pub(crate) fn resolver_resource_group_name(context: &TraceContext) -> Option<String> {
    Some(resource_group_name_from_context(context))
        .filter(|name| !name.is_empty())
        .map(str::to_owned)
}

#[cfg(test)]
mod tests {
    #![allow(non_snake_case)]

    use super::*;

    #[test]
    fn source_go_util_request_source_test_TestGetRequestSource() {
        let mut source = RequestSource {
            internal: true,
            source_type: "test".into(),
            explicit_source_type: "lightning".to_owned(),
        };
        assert_eq!(source.get_request_source(), "internal_test_lightning");
        source.internal = false;
        assert_eq!(source.get_request_source(), "external_test_lightning");
        assert_eq!(RequestSource::default().get_request_source(), "unknown");
        source.explicit_source_type.clear();
        assert_eq!(source.get_request_source(), "external_test");
        source.source_type = "".into();
        source.explicit_source_type = "lightning".to_owned();
        assert_eq!(source.get_request_source(), "external_unknown_lightning");
        source.source_type = "lightning".into();
        assert_eq!(source.get_request_source(), "external_lightning");
    }

    #[test]
    fn source_go_util_request_source_test_TestBuildRequestSource() {
        assert_eq!(
            build_request_source(true, "test", "lightning"),
            "internal_test_lightning"
        );
        assert_eq!(
            build_request_source(false, "test", "lightning"),
            "external_test_lightning"
        );
        assert_eq!(build_request_source(false, "test", ""), "external_test");
        assert_eq!(
            build_request_source(false, "", "lightning"),
            "external_unknown_lightning"
        );
        assert_eq!(build_request_source(true, "", ""), "unknown");
    }

    #[test]
    fn source_uncovered_typed_context_values_preserve_source_and_resource_group() {
        let base = TraceContext::new();
        assert_eq!(request_source_from_context(&base), SOURCE_UNKNOWN);
        assert_eq!(resource_group_name_from_context(&base), "");
        let context = with_internal_source_and_task_type(&base, "gc", "background");
        let context = with_resource_group_name(&context, "rg1");
        assert_eq!(
            request_source_from_context(&context),
            "internal_gc_background"
        );
        assert_eq!(resource_group_name_from_context(&context), "rg1");
        assert_eq!(request_source_from_context(&base), SOURCE_UNKNOWN);
    }

    // client-go's lock resolver requests carry ResourceGroupNameFromCtx:
    // nothing unless the ctx has a group.
    #[test]
    fn resolver_requests_take_the_ctx_resource_group() {
        let base = TraceContext::new();
        assert_eq!(resolver_resource_group_name(&base), None);
        let context = with_resource_group_name(&base, "rg1");
        assert_eq!(
            resolver_resource_group_name(&context),
            Some("rg1".to_owned())
        );
        assert_eq!(
            resolver_resource_group_name(&with_resource_group_name(&base, "")),
            None
        );
    }
}
