// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! client-go `locate/metrics_collector.go`: the traffic of one physical RPC,
//! charged to its statement's `ExecDetails` and to the client's metrics.

pub(crate) struct NetworkCollector<'a> {
    pub(crate) stale_read: bool,
    pub(crate) access_location: crate::kv::AccessLocationType,
    pub(crate) endpoint_type: crate::store::EndpointType,
    /// client-go's `details *util.ExecDetails`: the statement's traffic.
    pub(crate) exec_details: Option<&'a crate::util::ExecDetails>,
}

impl NetworkCollector<'_> {
    pub(crate) fn observes_traffic(&self) -> bool {
        self.stale_read || self.exec_details.is_some()
    }

    #[cfg(test)]
    pub(crate) fn on_request(&self, request: &dyn crate::store::Request) -> Option<u64> {
        self.on_request_with_size(request, None)
    }

    pub(crate) fn on_request_with_size(
        &self,
        request: &dyn crate::store::Request,
        precomputed_size: Option<u64>,
    ) -> Option<u64> {
        if !self.observes_traffic() {
            return None;
        }
        let size = precomputed_size.unwrap_or_else(|| request.network_request_size());
        if size == 0 {
            return Some(size);
        }
        let cross_zone = self.access_location == crate::kv::AccessLocationType::CrossZone;
        let size_i64 = i64::try_from(size).unwrap_or(i64::MAX);
        let mpp = self.endpoint_type == crate::store::EndpointType::TiFlash;
        if let Some(exec_details) = &self.exec_details {
            exec_details.traffic.add_request(size_i64, mpp, cross_zone);
        }
        if self.stale_read {
            crate::stats::observe_stale_read_request(size, cross_zone);
        }
        Some(size)
    }

    pub(crate) fn on_response(
        &self,
        request: &dyn crate::store::Request,
        response: &dyn std::any::Any,
        request_size: Option<u64>,
        response_size: Option<u64>,
    ) {
        let observe_replica_read = matches!(
            self.access_location,
            crate::kv::AccessLocationType::LocalZone | crate::kv::AccessLocationType::CrossZone
        ) && request.is_network_read_request();
        if !self.observes_traffic() && !observe_replica_read {
            return;
        }
        let size = response_size.unwrap_or_else(|| crate::store::network_response_size(response));
        if size == 0 {
            return;
        }
        let cross_zone = self.access_location == crate::kv::AccessLocationType::CrossZone;
        let size_i64 = i64::try_from(size).unwrap_or(i64::MAX);
        let mpp = self.endpoint_type == crate::store::EndpointType::TiFlash;
        if let Some(exec_details) = &self.exec_details {
            exec_details.traffic.add_response(size_i64, mpp, cross_zone);
        }
        if self.stale_read {
            crate::stats::observe_stale_read_response(size, cross_zone);
        }
        if observe_replica_read {
            let follower = request
                .tikv_context()
                .is_some_and(|context| context.replica_read);
            crate::stats::observe_read_request_bytes(
                request_size
                    .unwrap_or_else(|| request.network_request_size())
                    .saturating_add(size),
                follower,
                self.access_location,
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kv::AccessLocationType;
    use crate::proto::{kvrpcpb, mpp};
    use crate::store::{EndpointType, Request};
    use crate::util::ExecDetails;
    use serial_test::serial;

    fn collector(
        details: &ExecDetails,
        stale_read: bool,
        access_location: AccessLocationType,
        endpoint_type: EndpointType,
    ) -> NetworkCollector<'_> {
        NetworkCollector {
            stale_read,
            access_location,
            endpoint_type,
            exec_details: Some(details),
        }
    }

    #[test]
    #[serial]
    #[allow(non_snake_case)]
    fn source_go_metrics_collector_TestNetworkCollectorOnReq() {
        let details = ExecDetails::default();
        let ordinary = kvrpcpb::GetRequest {
            context: Some(kvrpcpb::Context {
                busy_threshold_ms: 50,
                ..Default::default()
            }),
            key: b"key".to_vec(),
            ..Default::default()
        };
        let stale = kvrpcpb::GetRequest {
            context: Some(kvrpcpb::Context {
                stale_read: true,
                ..Default::default()
            }),
            key: b"key".to_vec(),
            ..Default::default()
        };
        assert_eq!(ordinary.network_request_size(), 10);
        assert_eq!(stale.network_request_size(), 10);

        collector(
            &details,
            false,
            AccessLocationType::LocalZone,
            EndpointType::TiKv,
        )
        .on_request(&ordinary);
        let stale_request_before = crate::stats::stale_read_request_count("local");
        let stale_out_before = crate::stats::stale_read_bytes("local", "out");
        collector(
            &details,
            true,
            AccessLocationType::LocalZone,
            EndpointType::TiKv,
        )
        .on_request(&stale);
        assert_eq!(details.traffic.snapshot().sent_kv_total, 20);
        assert_eq!(details.traffic.snapshot().sent_kv_cross_zone, 0);
        assert_eq!(
            crate::stats::stale_read_request_count("local") - stale_request_before,
            1
        );
        assert_eq!(
            crate::stats::stale_read_bytes("local", "out") - stale_out_before,
            10
        );
    }

    #[test]
    #[serial]
    #[allow(non_snake_case)]
    fn source_go_metrics_collector_TestNetworkCollectorOnResp() {
        let details = ExecDetails::default();
        let ordinary = kvrpcpb::GetRequest {
            key: b"key".to_vec(),
            ..Default::default()
        };
        let stale = kvrpcpb::GetRequest {
            context: Some(kvrpcpb::Context {
                stale_read: true,
                ..Default::default()
            }),
            key: b"key".to_vec(),
            ..Default::default()
        };
        let ordinary_response = kvrpcpb::GetResponse {
            value: b"value".to_vec(),
            ..Default::default()
        };
        let stale_response = kvrpcpb::GetResponse {
            value: b"stale-value".to_vec(),
            ..Default::default()
        };
        assert_eq!(crate::store::network_response_size(&ordinary_response), 7);
        assert_eq!(crate::store::network_response_size(&stale_response), 13);
        collector(
            &details,
            false,
            AccessLocationType::LocalZone,
            EndpointType::TiKv,
        )
        .on_response(&ordinary, &ordinary_response, None, None);
        let stale_in_before = crate::stats::stale_read_bytes("local", "in");
        collector(
            &details,
            true,
            AccessLocationType::LocalZone,
            EndpointType::TiKv,
        )
        .on_response(&stale, &stale_response, None, None);
        assert_eq!(details.traffic.snapshot().received_kv_total, 20);
        assert_eq!(details.traffic.snapshot().received_kv_cross_zone, 0);
        assert_eq!(
            crate::stats::stale_read_bytes("local", "in") - stale_in_before,
            13
        );
    }

    #[test]
    #[serial]
    #[allow(non_snake_case)]
    fn source_go_region_request3_TestStaleReadMetrics() {
        let details = ExecDetails::default();
        let mpp_request = mpp::DispatchTaskRequest {
            encoded_plan: vec![1, 2],
            ..Default::default()
        };
        let mpp_response = mpp::DispatchTaskResponse {
            error: Some(mpp::Error {
                msg: "retry".to_owned(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let mpp = collector(
            &details,
            false,
            AccessLocationType::CrossZone,
            EndpointType::TiFlash,
        );
        let request_size = mpp.on_request(&mpp_request);
        mpp.on_response(&mpp_request, &mpp_response, request_size, None);
        let snapshot = details.traffic.snapshot();
        assert_eq!(
            snapshot.sent_mpp_total,
            mpp_request.network_request_size() as i64
        );
        assert_eq!(snapshot.sent_mpp_cross_zone, snapshot.sent_mpp_total);
        assert_eq!(
            snapshot.received_mpp_total,
            crate::store::network_response_size(&mpp_response) as i64
        );
        assert_eq!(
            snapshot.received_mpp_cross_zone,
            snapshot.received_mpp_total
        );

        let follower = kvrpcpb::GetRequest {
            context: Some(kvrpcpb::Context {
                replica_read: true,
                ..Default::default()
            }),
            key: b"key".to_vec(),
            ..Default::default()
        };
        let response = kvrpcpb::GetResponse {
            value: b"value".to_vec(),
            ..Default::default()
        };
        let before = crate::stats::read_request_bytes_samples("follower", "cross-zone");
        let follower_traffic = collector(
            &details,
            false,
            AccessLocationType::CrossZone,
            EndpointType::TiKv,
        );
        let request_size = follower_traffic.on_request(&follower);
        follower_traffic.on_response(&follower, &response, request_size, None);
        let after = crate::stats::read_request_bytes_samples("follower", "cross-zone");
        assert_eq!(after.0 - before.0, 1);
        assert_eq!(
            after.1 - before.1,
            (follower.network_request_size() + crate::store::network_response_size(&response))
                as f64
        );

        assert_eq!(kvrpcpb::RawGetRequest::default().network_request_size(), 0);
        assert_eq!(
            crate::store::network_response_size(&kvrpcpb::RawGetResponse::default()),
            0
        );
    }
}
