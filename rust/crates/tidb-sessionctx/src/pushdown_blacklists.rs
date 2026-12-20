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

//! The instance's published `mysql.expr_pushdown_blacklist` and
//! `mysql.opt_rule_blacklist`, which every session of one server plans
//! against.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// Go `expression.DefaultExprPushDownBlacklist`'s map: a lowercased name to
/// its store-type mask (`tidb_expr::infer_pushdown::ExprPushDownBlacklist`).
type ExprPushDownBlacklist = HashMap<String, u32>;

/// Go's two process-wide atomics -- `expression.DefaultExprPushDownBlacklist`
/// and `plannercore.DefaultDisabledLogicalRulesList` -- held at this tier's
/// INSTANCE boundary instead.
///
/// Go's are package-level because its optimizer runs far from any session,
/// and the scope that gives them is one SERVER: `ADMIN RELOAD` on one
/// connection changes what every other connection plans. A per-session copy
/// would not, so this is a shared handle a front end installs on each session
/// it opens, the same way it installs `tidb_privilege::PrivilegeRegistry`.
///
/// A reload REPLACES the published map rather than mutating one, which is
/// what Go's atomic `Store` does: a statement that already snapshotted the
/// old map keeps planning against it, and no reader ever sees a half-built
/// one.
/// The two maps as one publication: a statement reads both with one load.
#[derive(Debug, Default)]
struct Published {
    expressions: Arc<ExprPushDownBlacklist>,
    rules: Arc<HashSet<String>>,
}

/// Go `DefaultExprPushDownBlacklist` and `DefaultDisabledLogicalRulesList`,
/// both `atomic.Value`s: read by every statement without a lock.
#[derive(Clone, Debug, Default)]
pub struct PushdownBlacklists {
    published: Arc<arc_swap::ArcSwap<Published>>,
    /// Go `ExprPushDownBlackListReloadTimeStamp`, as a counter rather than a
    /// wall clock: bumped by every publish, and mixed into the prepared plan
    /// cache's key (`plan_cache_utils.go:443`) so a reload invalidates every
    /// cached plan.
    generation: Arc<std::sync::atomic::AtomicU64>,
}

impl PushdownBlacklists {
    /// The two published maps as they stand now, for one statement to plan
    /// against.
    pub fn snapshot(&self) -> (Arc<ExprPushDownBlacklist>, Arc<HashSet<String>>) {
        let published = self.published.load();
        (Arc::clone(&published.expressions), Arc::clone(&published.rules))
    }

    /// Points `expressions` and `rules` at the published maps, keeping the
    /// handles a reused statement context already holds when nothing was
    /// published since.
    pub fn refresh(&self, expressions: &mut Arc<ExprPushDownBlacklist>, rules: &mut Arc<HashSet<String>>) {
        let published = self.published.load();
        if !Arc::ptr_eq(expressions, &published.expressions) {
            *expressions = Arc::clone(&published.expressions);
        }
        if !Arc::ptr_eq(rules, &published.rules) {
            *rules = Arc::clone(&published.rules);
        }
    }

    /// Publishes a reload of `mysql.expr_pushdown_blacklist`.
    pub fn publish_expressions(&self, loaded: ExprPushDownBlacklist) {
        let loaded = Arc::new(loaded);
        self.published.rcu(|current| Published {
            expressions: Arc::clone(&loaded),
            rules: Arc::clone(&current.rules),
        });
        self.generation
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    /// The reload counter the prepared plan cache mixes into its key.
    pub fn generation(&self) -> u64 {
        self.generation.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Publishes a reload of `mysql.opt_rule_blacklist`.
    pub fn publish_rules(&self, loaded: HashSet<String>) {
        let loaded = Arc::new(loaded);
        self.published.rcu(|current| Published {
            expressions: Arc::clone(&current.expressions),
            rules: Arc::clone(&loaded),
        });
    }
}


#[cfg(test)]
mod tests {
    use super::*;

    /// A reused statement context keeps its handles while nothing was
    /// published, and takes the new maps after a publish.
    #[test]
    fn refresh_keeps_unchanged_handles_and_takes_new_ones() {
        let blacklists = PushdownBlacklists::default();
        let (mut expressions, mut rules) = (Arc::default(), Arc::default());
        blacklists.refresh(&mut expressions, &mut rules);
        let (held_expressions, held_rules) = (Arc::clone(&expressions), Arc::clone(&rules));
        blacklists.refresh(&mut expressions, &mut rules);
        assert!(Arc::ptr_eq(&expressions, &held_expressions) && Arc::ptr_eq(&rules, &held_rules));

        blacklists.publish_expressions(HashMap::from([("abs".to_owned(), 1)]));
        blacklists.refresh(&mut expressions, &mut rules);
        assert_eq!(expressions.get("abs"), Some(&1));
        assert!(Arc::ptr_eq(&rules, &held_rules), "publishing one map keeps the other");
        blacklists.publish_rules(HashSet::from(["topn_push_down".to_owned()]));
        blacklists.refresh(&mut expressions, &mut rules);
        assert!(rules.contains("topn_push_down") && expressions.get("abs") == Some(&1));
        assert_eq!(blacklists.generation(), 1);
    }
}
