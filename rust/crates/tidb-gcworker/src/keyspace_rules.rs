// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! GC's journaled PD rule changes on a keyspace-serving node.
use super::{GcError, GcResult};
use std::collections::BTreeMap;
use std::sync::Arc;

/// `infosync`'s placement and label rule calls, over the store's PD HTTP
/// client and the domain's info syncer.
pub(crate) struct NodeGcRules {
    /// The keyspace's meta store, which holds its PD journal: GC's deletes
    /// go through it ([`tidb_ddl_pdjournal::direct::write_through`]).
    pub(crate) journal: Arc<dyn tidb_ddl_pdjournal::journal::MetaStore>,
    /// The store's keyspace codec, `None` for an API-V1 store.
    pub(crate) codec: Option<tikv_client::request::ApiV2Codec>,
    /// The domain's PD managers (design §6.2); `None` reads the process's.
    pub(crate) info_syncer: Option<Arc<tidb_domain_infosync::info_syncer::InfoSyncer>>,
}

impl NodeGcRules {
    pub(crate) fn info_syncer(&self) -> Arc<tidb_domain_infosync::info_syncer::InfoSyncer> {
        self.info_syncer.clone().unwrap_or_else(tidb_domain_infosync::info_syncer::get)
    }

    /// Deletes `chosen` (each with the record GC chose it by) through the
    /// keyspace's PD journal.
    fn delete_through_journal(&self, chosen: Vec<tidb_ddl_pdjournal::Planned>) -> GcResult<()> {
        let info_syncer = self.info_syncer();
        let scope = tidb_ddl_pdjournal::pd::scope(&info_syncer);
        tidb_ddl_pdjournal::direct::write_through(
            self.journal.as_ref(),
            &tidb_ddl_pdjournal::pd::InfoSyncerPd(info_syncer),
            "gc",
            scope,
            &chosen,
        )
        .map_err(|error| GcError::new(error.to_string()))
    }

    /// The records of `keys`, read in one snapshot with the objects the
    /// cutover held back ([`tidb_ddl_pdjournal::direct::read_choice`]);
    /// refuses PD-only objects before the keyspace's cutover, and a
    /// held-back one with the operator-facing error: it has no record on
    /// purpose, and GC must not skip it as a reused name and complete its
    /// task.
    fn records(
        &self,
        keys: &[tidb_ddl_pdjournal::ObjectKey],
    ) -> GcResult<std::collections::BTreeMap<tidb_ddl_pdjournal::ObjectKey, tidb_ddl_pdjournal::Record>> {
        let (records, held_back, cutover) =
            tidb_ddl_pdjournal::direct::read_choice(self.journal.as_ref(), keys).map_err(GcError::new)?;
        if let Some(held) = held_back.into_iter().next() {
            return Err(GcError::new(tidb_ddl_pdjournal::JournalError::HeldBack(held.key, held.reason).to_string()));
        }
        if let Some(key) = keys
            .iter()
            .find(|key| !cutover && !key.catalog_reconstructible() && !records.contains_key(*key))
        {
            return Err(GcError::new(tidb_ddl_pdjournal::JournalError::NoBaseline(key.clone()).to_string()));
        }
        Ok(records)
    }

    /// Go `infosync.DeleteTiFlashPlacementRules`.
    pub(crate) fn delete_tiflash_placement_rules(&self, physical_table_ids: &[i64]) -> GcResult<()> {
        let _info_syncer = tidb_domain_infosync::info_syncer::enter(self.info_syncer());
        tidb_domain_infosync::tiflash_manager::delete_tiflash_placement_rules(physical_table_ids)
            .map_err(GcError::new)
    }

    /// GC's deletes of dropped tables' bundles (`bundles` are empty), each
    /// over the record it found, so a delayed retry cannot delete a bundle
    /// written since.
    pub(crate) fn put_rule_bundles(&self, bundles: Vec<tidb_placement::Bundle>) -> GcResult<()> {
        let keys = bundles
            .iter()
            .map(|bundle| {
                tidb_domain_infosync::placement_manager::encode_bundle(self.codec.as_ref(), bundle)
                    .map(|encoded| tidb_ddl_pdjournal::pd::bundle_entry(&encoded).0)
            })
            .collect::<Result<Vec<_>, _>>()
            .map_err(GcError::new)?;
        let records = self.records(&keys)?;
        let chosen = keys
            .into_iter()
            .map(|key| {
                let expect = records.get(&key).map(|record| (record.generation, record.op_id.clone()));
                tidb_ddl_pdjournal::Planned { key, value: None, expect: Some(expect) }
            })
            .collect();
        self.delete_through_journal(chosen)
    }

    /// Go `infosync.GetLabelRules`, kept to the rules of the store's keyspace
    /// (`filterRulesByKeyspace`): an ID a keyspace-less codec built (a job
    /// an older node ran) names no keyspace, and another keyspace may hold
    /// it, so the keyspace's GC leaves it alone.
    pub(crate) fn get_label_rules(
        &self,
        rule_ids: &[String],
    ) -> GcResult<BTreeMap<String, tidb_ddl_label::Rule>> {
        let info_syncer = self.info_syncer();
        let rules = info_syncer
            .label_rule_manager()
            .get_label_rules(rule_ids)
            .map_err(GcError::new)?;
        Ok(tidb_domain_infosync::label_manager::filter_rules_by_keyspace(
            rules.into_values().collect(),
            info_syncer.label_codec(),
        )
        .into_iter()
        .map(|rule| (rule.id.clone(), rule))
        .collect())
    }

    pub(crate) fn label_codec(&self) -> Box<dyn tidb_ddl_label::LabelCodec> {
        match self.codec {
            Some(codec) => Box::new(codec),
            None => Box::new(tidb_ddl_label::CodecV1),
        }
    }

    /// GC's deletes of the rules it chose from PD: each only while its
    /// record still holds the rule GC read (a reused name may hold another
    /// table's rule by now), and over that record's generation. A rule the
    /// cutover held back fails the delete, so its task stays pending until
    /// the operator resolves it.
    pub(crate) fn delete_label_rules(&self, rules: Vec<tidb_ddl_label::Rule>) -> GcResult<()> {
        let keys = rules
            .iter()
            .map(|rule| tidb_ddl_pdjournal::ObjectKey::label_rule(&rule.id))
            .collect::<Vec<_>>();
        let records = self.records(&keys)?;
        let keyspace_id = self.codec.as_ref().map(tikv_client::request::ApiV2Codec::keyspace_id);
        let mut chosen = Vec::new();
        for (key, rule) in keys.into_iter().zip(&rules) {
            let chose = tidb_ddl_pdjournal::pd::label_rule_value(rule);
            let record = records.get(&key);
            let same = record.is_some_and(|record| {
                tidb_ddl_pdjournal::normalize::in_sync(&key, record.value.as_ref(), Some(&chose), keyspace_id)
                    .unwrap_or(false)
            });
            if !same {
                tidb_logutil::bg_logger().warn(
                    "GC leaves a label rule whose record no longer holds the rule it chose",
                    &[tidb_log::Field::new("rule", tidb_log::Value::Str(key.id.clone()))],
                );
                continue;
            }
            let expect = record.map(|record| (record.generation, record.op_id.clone()));
            chosen.push(tidb_ddl_pdjournal::Planned { key, value: None, expect: Some(expect) });
        }
        self.delete_through_journal(chosen)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tidb_domain_infosync::info_syncer::InfoSyncer;
    use tidb_domain_infosync::label_manager::{LabelRuleManager, MockLabelManager};

    use super::*;

    /// A keyspace journal over an embedded store, and the store's PD (kept
    /// alive with it).
    fn journal() -> (tidb_unistore_tikv::tso::InProcessPd, Arc<dyn tidb_ddl_pdjournal::journal::MetaStore>) {
        let (pd, opener) = tidb_ddl::embedded_store::in_process_write_stack().unwrap();
        (pd, Arc::new(opener))
    }

    /// A keyspace's GC finds a dropped table's label rule by the ranges the
    /// rule was built with, its keyspace's (design §6.2). Go's `getGCRules`
    /// compares keyspace-less ranges, which never match a next-generation
    /// rule, so the rule stayed in PD forever.
    #[test]
    fn gc_finds_a_dropped_tables_keyspace_label_rule() {
        if !tidb_config_kerneltype::is_next_gen() {
            // Keyspace-aware label rules are next-generation only.
            return;
        }
        let own = InfoSyncer::new(1);
        let mut rule: tidb_ddl_label::Rule =
            serde_json::from_value(serde_json::json!({"labels": [{"key": "merge_option", "value": "deny"}]})).unwrap();
        rule.reset(own.label_codec(), "d", "t", "", &[100]);
        let (_pd, store) = journal();
        let rules = NodeGcRules {
            journal: store,
            codec: tidb_domain_infosync::info_syncer::store_codec(1),
            info_syncer: Some(Arc::new(own)),
        };
        let held = [(rule.id.clone(), rule)].into_iter().collect();
        assert_eq!(
            crate::gc_worker::get_gc_rules(&[100], &held, NodeGcRules::label_codec(&rules).as_ref()),
            ["keyspace/1/schema/d/t"]
        );
        assert!(crate::gc_worker::get_gc_rules(&[100], &held, &tidb_ddl_label::CodecV1).is_empty());
        assert!(crate::gc_worker::get_gc_rules(&[101], &held, NodeGcRules::label_codec(&rules).as_ref()).is_empty());
    }

    /// A keyspace's GC deletes a dropped table's TiFlash rule through its own
    /// keyspace's manager, on a node serving several (design §6.2).
    #[test]
    fn gc_deletes_its_own_keyspaces_tiflash_rule() {
        use tidb_domain_infosync::tiflash_manager::MockTiFlashReplicaManagerCtx;
        let own = InfoSyncer::new(1);
        let manager = Arc::new(MockTiFlashReplicaManagerCtx::default());
        own.init_tiflash_replica_manager(Some(manager.clone()));
        let (_pd, store) = journal();
        let rules = NodeGcRules {
            journal: store,
            codec: tidb_domain_infosync::info_syncer::store_codec(1),
            info_syncer: Some(Arc::new(own)),
        };
        NodeGcRules::delete_tiflash_placement_rules(&rules, &[300]).unwrap();
        assert_eq!(manager.calls(), ["set table-300-r 0"]);
        assert!(rules.info_syncer.as_ref().is_some());
    }

    /// GC's deletes go through the keyspace's PD journal: a dropped table's
    /// bundle leaves a tombstone record, and a label rule is refused before
    /// the keyspace's cutover (PD keeps it).
    #[test]
    fn gc_deletes_through_the_journal() {
        let (_pd, store) = journal();
        let syncer = Arc::new(InfoSyncer::default());
        let rules = NodeGcRules { journal: Arc::clone(&store), codec: None, info_syncer: Some(Arc::clone(&syncer)) };
        let pd = tidb_ddl_pdjournal::pd::InfoSyncerPd(Arc::clone(&syncer));
        let settings = tidb_model::placement::PlacementSettings { followers: 2, ..Default::default() };
        let mut bundle = tidb_placement::new_bundle_from_options(Some(&settings)).unwrap();
        bundle.reset(tidb_placement::RULE_INDEX_TABLE, &[300]);
        let (key, value) = tidb_ddl_pdjournal::pd::bundle_entry(&bundle);
        let planned = tidb_ddl_pdjournal::Planned::new(key.clone(), value);
        tidb_ddl_pdjournal::direct::write_through(store.as_ref(), &pd, "test", 7, &[planned]).unwrap();
        assert_eq!(tidb_ddl_pdjournal::pd::PdObjects::read(&pd, std::slice::from_ref(&key)).unwrap().len(), 1);

        NodeGcRules::put_rule_bundles(&rules, vec![tidb_placement::new_bundle(300)]).unwrap();
        assert!(tidb_ddl_pdjournal::pd::PdObjects::read(&pd, std::slice::from_ref(&key)).unwrap().is_empty());
        let (records, cutover) = tidb_ddl_pdjournal::direct::read_current(store.as_ref(), std::slice::from_ref(&key)).unwrap();
        assert_eq!(records[&key].value, None, "a tombstone");
        assert!(!cutover);

        let mut rule = tidb_ddl_label::Rule::new();
        rule.reset(&tidb_ddl_label::CodecV1, "d", "t", "", &[300]);
        syncer.label_rule_manager().put_label_rule(&rule).unwrap();
        let refused = NodeGcRules::delete_label_rules(&rules, vec![rule.clone()]).unwrap_err();
        assert!(refused.to_string().contains("PD journal cutover"), "{refused}");
        assert_eq!(syncer.label_rule_manager().get_label_rules(&[rule.id.clone()]).unwrap().len(), 1);
    }

    /// A dropped table's label rule the PD journal cutover held back (it
    /// has no record on purpose): GC finds it and its delete fails with the
    /// operator-facing error instead of skipping it as a reused name, so
    /// the delete-range task stays pending and PD keeps the rule. Once the
    /// operator resolves it (here: adopts it as TiDB's), GC deletes it.
    #[test]
    fn gc_waits_for_a_label_rule_the_cutover_held_back() {
        let (_pd, store) = journal();
        let syncer = Arc::new(InfoSyncer::new(1));
        let rules = NodeGcRules {
            journal: Arc::clone(&store),
            codec: tidb_domain_infosync::info_syncer::store_codec(1),
            info_syncer: Some(Arc::clone(&syncer)),
        };
        // A rule with an attribute label, as ALTER TABLE ATTRIBUTES left it.
        let mut rule: tidb_ddl_label::Rule =
            serde_json::from_value(serde_json::json!({ "labels": [{ "key": "merge_option", "value": "deny" }] })).unwrap();
        rule.reset(NodeGcRules::label_codec(&rules).as_ref(), "d", "t", "", &[300]);
        syncer.label_rule_manager().put_label_rule(&rule).unwrap();
        let key = tidb_ddl_pdjournal::ObjectKey::label_rule(&rule.id);
        let held = [(key.clone(), "its key ranges differ".to_owned())].into_iter().collect();
        tidb_ddl_pdjournal::journal::seed_cutover_holding_back(store.as_ref(), &Default::default(), &held).unwrap();

        let gc = |rules: &NodeGcRules| {
            let found = NodeGcRules::get_label_rules(rules, std::slice::from_ref(&rule.id))?;
            let chosen = crate::gc_worker::get_gc_rules(&[300], &found, NodeGcRules::label_codec(rules).as_ref());
            assert_eq!(chosen, [rule.id.clone()], "GC chooses the dropped table's rule");
            NodeGcRules::delete_label_rules(rules, chosen.iter().map(|id| found[id].clone()).collect())
        };
        let refused = gc(&rules).unwrap_err().to_string();
        assert!(refused.contains("held back at the PD journal cutover"), "{refused}");
        assert_eq!(syncer.label_rule_manager().get_label_rules(&[rule.id.clone()]).unwrap().len(), 1, "PD keeps it");

        let adopted = [(key.clone(), Some(tidb_ddl_pdjournal::pd::label_rule_value(&rule)))].into_iter().collect();
        assert_eq!(tidb_ddl_pdjournal::journal::resolve_held_back(store.as_ref(), &adopted).unwrap(), 1);
        gc(&rules).unwrap();
        assert!(syncer.label_rule_manager().get_label_rules(&[rule.id.clone()]).unwrap().is_empty());
        let (records, _) = tidb_ddl_pdjournal::direct::read_current(store.as_ref(), std::slice::from_ref(&key)).unwrap();
        assert_eq!(records[&key].value, None, "a tombstone");
    }

    /// A meta store that runs a hook once, after its next transaction.
    struct HookedStore {
        inner: Arc<dyn tidb_ddl_pdjournal::journal::MetaStore>,
        after_next: tidb_goruntime::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
    }

    impl tidb_ddl_pdjournal::journal::MetaStore for HookedStore {
        fn run_in_new_txn(
            &self,
            ctx: &tidb_gocontext::Context,
            source_type: &str,
            retryable: bool,
            f: &mut dyn FnMut(&mut dyn tidb_meta::transaction::MetaTransaction) -> tidb_meta::Result<()>,
        ) -> Result<(), String> {
            let result = self.inner.run_in_new_txn(ctx, source_type, retryable, f);
            let hook = self.after_next.lock().unwrap().take();
            if let Some(hook) = hook {
                hook();
            }
            result
        }
    }

    /// GC deletes a dropped table's rule that the cutover held back, and the
    /// operator adopts it right after GC's first journal read (where GC
    /// used to read the records, before it read the holds in a second
    /// transaction). GC classifies the rule from one snapshot: it either
    /// refuses with the hold or deletes through the journal, and never
    /// reports success with the rule left in PD. The next run deletes it.
    #[test]
    fn gc_sees_a_held_rule_and_its_adoption_in_one_snapshot() {
        let (_pd, inner) = journal();
        let syncer = Arc::new(InfoSyncer::new(1));
        let store = Arc::new(HookedStore { inner: Arc::clone(&inner), after_next: tidb_goruntime::sync::Mutex::default() });
        let rules = NodeGcRules {
            journal: Arc::clone(&store) as Arc<dyn tidb_ddl_pdjournal::journal::MetaStore>,
            codec: tidb_domain_infosync::info_syncer::store_codec(1),
            info_syncer: Some(Arc::clone(&syncer)),
        };
        let mut rule: tidb_ddl_label::Rule =
            serde_json::from_value(serde_json::json!({ "labels": [{ "key": "merge_option", "value": "deny" }] })).unwrap();
        rule.reset(NodeGcRules::label_codec(&rules).as_ref(), "d", "t", "", &[300]);
        syncer.label_rule_manager().put_label_rule(&rule).unwrap();
        let key = tidb_ddl_pdjournal::ObjectKey::label_rule(&rule.id);
        let held = [(key.clone(), "its key ranges differ".to_owned())].into_iter().collect();
        tidb_ddl_pdjournal::journal::seed_cutover_holding_back(inner.as_ref(), &Default::default(), &held).unwrap();

        *store.after_next.lock().unwrap() = Some(Box::new({
            let (inner, key, value) = (Arc::clone(&inner), key.clone(), tidb_ddl_pdjournal::pd::label_rule_value(&rule));
            move || {
                let adopted = [(key, Some(value))].into_iter().collect();
                assert_eq!(tidb_ddl_pdjournal::journal::resolve_held_back(inner.as_ref(), &adopted).unwrap(), 1);
            }
        }));
        let in_pd = || syncer.label_rule_manager().get_label_rules(&[rule.id.clone()]).unwrap().len();
        match NodeGcRules::delete_label_rules(&rules, vec![rule.clone()]) {
            Err(error) => {
                assert!(error.to_string().contains("held back at the PD journal cutover"), "{error}");
                assert_eq!(in_pd(), 1, "PD keeps the rule while GC refuses");
            }
            Ok(()) => assert_eq!(in_pd(), 0, "GC reported success with the rule left in PD"),
        }
        assert!(store.after_next.lock().unwrap().is_none(), "the operator adopted the rule");
        NodeGcRules::delete_label_rules(&rules, vec![rule.clone()]).unwrap();
        assert_eq!(in_pd(), 0);
        let (records, _) = tidb_ddl_pdjournal::direct::read_current(inner.as_ref(), std::slice::from_ref(&key)).unwrap();
        assert_eq!(records[&key].value, None, "deleted through the journal");
    }

    /// A keyspace's GC reads only its own keyspace's label rules (design
    /// §6.2): the same table rule of another keyspace, and one whose ID
    /// names no keyspace, stay for their own GC.
    #[test]
    fn gc_reads_only_its_keyspaces_label_rules() {
        if !tidb_config_kerneltype::is_next_gen() {
            // Keyspace-aware label rules are next-generation only.
            return;
        }
        let pd = Arc::new(MockLabelManager::default());
        let mut ids = Vec::new();
        for keyspace_id in [1, 2, u32::MAX] {
            let syncer = InfoSyncer::new(keyspace_id);
            let mut rule = tidb_ddl_label::Rule::new();
            rule.reset(syncer.label_codec(), "d", "t", "", &[100]);
            pd.put_label_rule(&rule).unwrap();
            ids.push(rule.id);
        }
        let own = InfoSyncer::new(1);
        own.init_label_rule_manager(Some(pd.clone()));
        let (_pd, store) = journal();
        let rules = NodeGcRules {
            journal: Arc::clone(&store),
            codec: None,
            info_syncer: Some(Arc::new(own)),
        };
        let found = NodeGcRules::get_label_rules(&rules, &ids).unwrap();
        assert_eq!(found.keys().cloned().collect::<Vec<_>>(), ["keyspace/1/schema/d/t"]);
        // The cutover seeds the rules from PD; GC deletes the one it chose
        // through the journal.
        let seeded = found
            .values()
            .map(|rule| (tidb_ddl_pdjournal::ObjectKey::label_rule(&rule.id), tidb_ddl_pdjournal::pd::label_rule_value(rule)))
            .collect();
        tidb_ddl_pdjournal::journal::seed_cutover(store.as_ref(), &seeded).unwrap();
        NodeGcRules::delete_label_rules(&rules, found.into_values().collect()).unwrap();
        let left = pd.get_all_label_rules(&tidb_ddl_label::CodecV1).unwrap();
        assert_eq!(
            left.into_iter().map(|rule| rule.id).collect::<Vec<_>>(),
            ["keyspace/2/schema/d/t", "schema/d/t"]
        );
    }
}
