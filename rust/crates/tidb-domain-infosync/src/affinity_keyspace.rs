// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! The PD client behind Go's one affinity manager on a node serving several
//! keyspaces (`rust/docs/design/2026-11-24-multi-keyspace-server.md` §6.2):
//! each keyspace runtime opens its own PD client and closes it when it
//! retires, so a call uses the client of the keyspace that makes it, not the
//! one the last runtime to open installed. The group IDs and ranges carry
//! their keyspace already (Go `_tidb_ks<id>_...`).

use std::{collections::BTreeMap, sync::Arc};

use tidb_domain_affinity::{AffinityGroupStates, AffinityGroups, PdAffinityClient, PdHttpError};

/// The client of the info syncer the calling thread reads.
struct EnteredAffinityClient {
    /// The installing syncer's own, for a syncer that has none.
    installed: Arc<dyn PdAffinityClient>,
}

/// The process's client once a runtime installs `client`.
pub(crate) fn entered_client(client: Option<Arc<dyn PdAffinityClient>>) -> Option<Arc<dyn PdAffinityClient>> {
    client.map(|installed| Arc::new(EnteredAffinityClient { installed }) as _)
}

impl EnteredAffinityClient {
    fn client(&self) -> Arc<dyn PdAffinityClient> {
        crate::info_syncer::get().affinity_client().unwrap_or_else(|| Arc::clone(&self.installed))
    }
}

impl PdAffinityClient for EnteredAffinityClient {
    fn get_region_label_rules_by_ids(&self, ids: &[String]) -> Result<Vec<tidb_domain_affinity::RegionLabelRule>, PdHttpError> {
        self.client().get_region_label_rules_by_ids(ids)
    }

    fn create_affinity_groups(
        &self,
        groups: &AffinityGroups,
        skip_exist_check: bool,
        inherit_policy_from: &BTreeMap<String, String>,
    ) -> Result<AffinityGroupStates, PdHttpError> {
        self.client().create_affinity_groups(groups, skip_exist_check, inherit_policy_from)
    }

    fn get_affinity_groups(&self, ids: &[String]) -> Result<AffinityGroupStates, PdHttpError> {
        self.client().get_affinity_groups(ids)
    }

    fn get_affinity_groups_by_prefix(&self, prefix: &str) -> Result<AffinityGroupStates, PdHttpError> {
        self.client().get_affinity_groups_by_prefix(prefix)
    }

    fn update_affinity_group_policies(&self, ids: &[String], policy: &str) -> Result<AffinityGroupStates, PdHttpError> {
        self.client().update_affinity_group_policies(ids, policy)
    }

    fn batch_delete_affinity_groups(&self, ids: &[String], force: bool) -> Result<(), PdHttpError> {
        self.client().batch_delete_affinity_groups(ids, force)
    }
}
