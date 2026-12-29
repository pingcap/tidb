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

//! Go `proto.go`.

use serde::{Deserialize, Serialize};
use tidb_sqlescape::SqlArg;

/// Go `TaskMeta`: the meta of both the task and its single subtask.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct TaskMeta {
    /// The analyze statement template, such as "analyze table %n.%n".
    pub sql: String,
    /// The identifiers to fill into `sql`.
    pub params: Vec<String>,
    /// The database of the table that the statement analyzes. A DXF service
    /// node needs it to read the table from the meta of the task keyspace.
    pub db_id: i64,
    /// The table that the statement analyzes.
    pub table_id: i64,
    /// The stats owner's process that waits for this task. The analyze jobs
    /// of a next-gen DXF service node store this ID, because KILL can reach
    /// the stats owner but not the service node.
    pub process_id: u64,
}

impl TaskMeta {
    /// Go `TaskMeta.args`.
    pub(crate) fn args(&self) -> Vec<SqlArg<'_>> {
        self.params.iter().map(|param| SqlArg::from(param.as_str())).collect()
    }

    /// Go `TaskMeta.coveredBy`: whether `meta`, the meta of another task,
    /// holds this statement, or the same statement on more partitions. A meta
    /// that does not decode is taken as another statement.
    pub(crate) fn covered_by(&self, meta: &[u8]) -> bool {
        let Ok(other) = serde_json::from_slice::<Self>(meta) else { return false };
        if self.sql == other.sql && self.params == other.params {
            return true;
        }
        let (Some(mine), Some(theirs)) = (self.split_partitions(), other.split_partitions()) else { return false };
        mine.sql == theirs.sql
            && mine.other_params == theirs.other_params
            && mine.partitions.iter().all(|partition| theirs.partitions.contains(partition))
    }

    /// Go `TaskMeta.splitPartitions`: takes the partition names out of the
    /// statement: "partition %n, %n index %n" with [p0, p1, idx] gives
    /// "partition %n index %n", [idx] and [p0, p1].
    fn split_partitions(&self) -> Option<PartitionedStatement<'_>> {
        // Go `partitionList`, `partition %n(, %n)*`: the partition list in a
        // statement template of the priority queue, one %n for each name.
        const FIRST: &str = "partition %n";
        const NEXT: &str = ", %n";
        let list_start = self.sql.find(FIRST)?;
        let mut rest = &self.sql[list_start + FIRST.len()..];
        while let Some(after) = rest.strip_prefix(NEXT) {
            rest = after;
        }
        let list_end = self.sql.len() - rest.len();
        // Each %n takes one parameter in order, so the counts give the positions of the names.
        let first_partition = self.sql[..list_start].matches("%n").count();
        let after_partitions = first_partition + self.sql[list_start..list_end].matches("%n").count();
        tidb_intest::assert_with_message(
            after_partitions <= self.params.len(),
            "the statement has fewer parameters than placeholders",
        );
        // Defensive check: no statement of the priority queue fails it, but a bad row of the task
        // table must not cause a panic.
        let partitions = self.params.get(first_partition..after_partitions)?;
        Some(PartitionedStatement {
            sql: format!("{}{FIRST}{rest}", &self.sql[..list_start]),
            other_params: self.params[..first_partition].iter().chain(&self.params[after_partitions..]).collect(),
            partitions,
        })
    }
}

/// Go `partitionedStatement`: a statement with its partition names taken out.
struct PartitionedStatement<'a> {
    /// One placeholder in place of the partition names.
    sql: String,
    /// The parameters outside the partition list, such as the schema, the
    /// table and an index. Two statements are the same only if they agree on
    /// them.
    other_params: Vec<&'a String>,
    partitions: &'a [String],
}

#[cfg(test)]
mod tests {
    use super::*;

    fn meta(sql: &str, params: &[&str]) -> TaskMeta {
        TaskMeta { sql: sql.to_owned(), params: params.iter().map(ToString::to_string).collect(), ..TaskMeta::default() }
    }

    /// The cases of Go `TestAutoAnalyzeThroughDXF`, and what must differ.
    #[test]
    fn a_statement_is_covered_by_the_same_one_on_more_partitions() {
        const TWO: &str = "analyze table %n.%n partition %n, %n";
        const ONE: &str = "analyze table %n.%n partition %n";
        const INDEX: &str = "analyze table %n.%n partition %n, %n index %n";
        for (theirs, mine, covered) in [
            (meta("analyze table %n.%n", &["test", "t"]), meta("analyze table %n.%n", &["test", "t"]), true),
            (meta("analyze table %n.%n index %n", &["test", "t", "i"]), meta("analyze table %n.%n", &["test", "t"]), false),
            (meta(TWO, &["test", "pt", "p0", "p1"]), meta(ONE, &["test", "pt", "p1"]), true),
            (meta(TWO, &["test", "pt", "p1", "p0"]), meta(TWO, &["test", "pt", "p0", "p1"]), true),
            (meta(TWO, &["test", "pt", "p0", "p1"]), meta(TWO, &["test", "pt", "p1", "p2"]), false),
            (meta(INDEX, &["test", "pt", "p0", "p1", "i"]), meta(ONE, &["test", "pt", "p1"]), false),
            (meta(INDEX, &["test", "pt", "p0", "p1", "i"]), meta(INDEX, &["test", "pt", "p1", "p0", "i"]), true),
            (meta(INDEX, &["test", "pt", "p0", "p1", "i"]), meta(INDEX, &["test", "pt", "p1", "p0", "j"]), false),
        ] {
            let stored = serde_json::to_vec(&theirs).unwrap();
            assert_eq!(mine.covered_by(&stored), covered, "{mine:?} by {theirs:?}");
        }
        assert!(!meta(ONE, &["test", "pt", "p1"]).covered_by(b"not a meta"));
    }
}
