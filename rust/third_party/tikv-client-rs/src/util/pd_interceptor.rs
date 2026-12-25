// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! client-go `util/pd_interceptor.go`. Its `InterceptedPDClient` wraps the raw
//! `pd.Client` to charge each call's wait; the PD client here charges its own
//! calls, so there is nothing to wrap.

use std::time::Instant;

/// client-go `util.recordPDWaitTime(ctx, start)`: charge the PD wait since
/// `started` to the statement's `ExecDetails` (`ctx.Value(ExecDetailsKey)`).
pub(crate) fn record_pd_wait_time(started: Instant) {
    if let Some(details) = super::execdetails::current_stmt_exec_details() {
        details.add_wait_pd_response(started.elapsed());
    }
}
