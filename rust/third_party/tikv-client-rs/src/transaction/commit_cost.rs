// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! client-go `txnkv/transaction/commit_cost.go`.

use std::sync::Arc;

use crate::pd::resource_group::controller::{KVCalculator, RUConfig, ResourceCalculator};
use crate::proto::resource_manager::Consumption;
use crate::region::RegionWithLeader;
use crate::resource_control::RequestInfo;

/// client-go `CommitCost`: the expected successful write requests, weighted
/// by the charged replica count.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct CommitCost {
    pub weighted_write_bytes: f64,
    pub weighted_write_requests: f64,
}

impl CommitCost {
    /// client-go `CommitCost.EstimatedWRU`: PD's write model, without
    /// reserving tokens or changing any consumption.
    #[must_use]
    pub fn estimated_wru(&self, config: Option<&Arc<RUConfig>>) -> f64 {
        let Some(config) = config.filter(|_| self.weighted_write_requests > 0.0) else {
            return 0.0;
        };
        let calculator = KVCalculator { ru_config: Arc::clone(config) };
        let write_ru = |bytes: u64| {
            let mut consumption = Consumption::default();
            calculator.before_kv_request(&mut consumption, &RequestInfo::new(Some(bytes), 0, 1, false));
            consumption.w_r_u
        };
        write_ru(self.weighted_write_bytes as u64) + (self.weighted_write_requests - 1.0) * write_ru(0)
    }
}

/// client-go `commitCostBuilder`: prewrite and commit batches of mutations
/// that come in key order.
pub(crate) struct CommitCostBuilder {
    pub(crate) location: Option<RegionWithLeader>,
    replicas: usize,
    limit: usize,
    pre_size: usize,
    commit_size: usize,
    pre: CommitCost,
    commit: CommitCost,
    pre_batches: usize,
    commit_key_bytes: usize,
    primary_replicas: usize,
}

impl CommitCostBuilder {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            location: None,
            replicas: 0,
            limit,
            pre_size: 0,
            commit_size: 0,
            pre: CommitCost::default(),
            commit: CommitCost::default(),
            pre_batches: 0,
            commit_key_bytes: 0,
            primary_replicas: 0,
        }
    }

    /// The mutations that follow are in `region`.
    pub(crate) fn enter_region(&mut self, region: RegionWithLeader) {
        self.replicas = crate::store::resource_control_replica_count(&region).max(1) as usize;
        self.location = Some(region);
        self.pre_size = 0;
        self.commit_size = 0;
    }

    /// The mutation that follows is the primary's.
    pub(crate) fn at_primary(&mut self) {
        self.primary_replicas = self.replicas;
    }

    pub(crate) fn add(&mut self, key_bytes: usize, value_bytes: usize, commit: bool) {
        let weight = self.replicas as f64;
        if self.pre_size == 0 || self.pre_size >= self.limit {
            self.pre.weighted_write_requests += weight;
            self.pre_size = 0;
            self.pre_batches += 1;
        }
        let size = key_bytes + value_bytes;
        self.pre_size += size;
        self.pre.weighted_write_bytes += weight * size as f64;
        if commit {
            if self.commit_size == 0 || self.commit_size >= self.limit {
                self.commit.weighted_write_requests += weight;
                self.commit_size = 0;
            }
            self.commit_size += key_bytes;
            self.commit_key_bytes += key_bytes;
            self.commit.weighted_write_bytes += weight * key_bytes as f64;
        }
    }

    pub(crate) fn finish(self, primary_bytes: usize, async_commit: bool, one_pc: bool) -> CommitCost {
        let mut cost = self.pre;
        cost.weighted_write_bytes += cost.weighted_write_requests * primary_bytes as f64;
        // Only a batch containing the primary includes the secondary keys in
        // prewrite.
        if async_commit && self.primary_replicas > 0 {
            cost.weighted_write_bytes +=
                self.commit_key_bytes.saturating_sub(primary_bytes) as f64 * self.primary_replicas as f64;
        }
        // The successful 1PC estimate for a single batch. TiKV may still fall
        // back.
        if !one_pc || self.pre_batches != 1 {
            cost.weighted_write_bytes += self.commit.weighted_write_bytes;
            cost.weighted_write_requests += self.commit.weighted_write_requests;
        }
        cost
    }
}
