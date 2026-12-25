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

//! Go `pkg/planner/core/fts_resolve_index_test.go`: `FTS_MATCH_WORD()` over a
//! TiFlash fulltext index, against Go's recorded
//! `testdata/fts_resolve_index_suite_out.json`.

use super::*;

/// Go `setupTiFlashFTSMatchWordTable`.
fn setup_tiflash_fts_match_word_table(stack: &UnistoreClusterStack, session: &mut Session) {
    rows(session, "CREATE DATABASE IF NOT EXISTS test");
    rows(session, "USE test");
    rows(session, "set global tidb_redact_log=OFF");
    rows(
        session,
        "create table fts_t(id int primary key, title text, body text, fulltext key ft_title(title))",
    );
    rows(session, "alter table fts_t set tiflash replica 1");
    // Go `testkit.SetTiFlashReplica`.
    let table_id: i64 = displayed(rows(
        session,
        "select tidb_table_id from information_schema.tables where table_name = 'fts_t'",
    ))[0][0]
        .parse()
        .unwrap();
    stack
        .factory
        .ddl
        .update_table_replica_info(table_id, true,
            &tidb_sessionctx::StmtContext::for_query(),
        )
        .unwrap();
}

fn must_contain_err_msg(session: &mut Session, sql: &str, want: &str) {
    let (_, message) = query_error(session, sql);
    assert!(message.contains(want), "{sql}: {message}");
}

/// A table's FULLTEXT keys pass Go's `checkConstraintGrammar`,
/// `checkIndexOptions`, `checkIndexSpecs`, `buildFullTextInfoWithCheck` and
/// `checkColumnarIndexIfNeedTiFlashReplica`: each statement's outcome is the
/// one a Go testkit gave over two mock TiFlash stores, the same in every
/// kernel and deployment. The testkit prints `int(11)` where a server prints
/// `int`.
#[test]
fn create_table_checks_its_full_text_keys_like_go() {
    let stack = super::tiflash_partition::tiflash_stack(2);
    let mut session = stack.factory.open_session(session_context(4304)).unwrap();
    rows(&mut session, "CREATE DATABASE IF NOT EXISTS test");
    rows(&mut session, "USE test");
    for line in include_str!("../../../../../testdata/fts_create_table_go.txt").lines() {
        let (sql, want) = line.split_once(" | ").unwrap();
        let want = want.replace("int(11)", "int");
        let got = if let Some(error) = want.strip_prefix("ERR ") {
            let (code, message) = query_error(&mut session, sql);
            let class_end = error.find(']').unwrap();
            let want_code: u16 = error[error.find(':').unwrap() + 1..class_end].parse().unwrap();
            assert_eq!(code, want_code, "{sql}: {message}");
            format!("ERR {}{message}", &error[..=class_end])
        } else if want == "OK" {
            rows(&mut session, sql);
            "OK".to_owned()
        } else {
            let shown: Vec<String> = displayed(rows(&mut session, sql))
                .into_iter()
                .map(|row| row.concat().replace('\n', "\\n"))
                .collect();
            format!("ROWS {}", shown.join(" ;; "))
        };
        assert_eq!(got, want, "{sql}");
    }
}

/// The parser type and the fields of the FULLTEXT index `name` of
/// `test.<table>`.
fn full_text_info(stack: &UnistoreClusterStack, table: &str, name: &str) -> tidb_model::FullTextIndexInfo {
    let catalog = stack.factory.catalog_snapshot();
    let (_, table) = catalog.table_info_by_name("test", table).unwrap();
    let table = table.read();
    let index = table.indices.iter_deref().find(|index| index.read().name.original() == name).expect(name);
    let index = index.read();
    assert_eq!(index.tp, tidb_ast::IndexType::FULLTEXT, "{name}");
    let info = index.full_text_info.as_ref().expect(name).read().clone();
    info
}

/// The analyzers of an index's fields.
fn analyzers(info: &tidb_model::FullTextIndexInfo) -> Vec<&str> {
    let fields = info.index_fields.as_deref().unwrap_or_default();
    fields.iter().map(|field| field.index_field_option.analyzer_type.as_str()).collect()
}

/// Go `TestFullTextIndexCreateTableEndToEnd`
/// (`pkg/ddl/index_full_text_ddl_test.go`), which holds in every deployment.
#[test]
fn full_text_index_create_table_end_to_end() {
    use tidb_ast::index_full_text::full_text_parser_type::{NGRAM_V1, PATH_HIERARCHY_V1, STANDARD_V1};
    let stack = super::tiflash_partition::tiflash_stack(2);
    let mut session = stack.factory.open_session(session_context(4305)).unwrap();
    rows(&mut session, "CREATE DATABASE IF NOT EXISTS test");
    rows(&mut session, "USE test");
    let mut create = "create table docs (id int primary key, title varchar(200), body text, \
        fulltext key ft_title (title), \
        fulltext index ft_body (body with (NGRAM(MIN_GRAM = 2, MAX_GRAM = 4), PATH_HIERARCHY(DELIMITER = '.'))), \
        fulltext (body))"
        .to_owned();
    // The second round runs what SHOW CREATE TABLE printed in the first.
    for _ in 0..2 {
        rows(&mut session, &create);
        let title = full_text_info(&stack, "docs", "ft_title");
        assert_eq!((title.parser_type.as_str(), analyzers(&title)), (STANDARD_V1, vec![STANDARD_V1]));
        let body = full_text_info(&stack, "docs", "ft_body");
        assert_eq!((body.parser_type.as_str(), analyzers(&body)), ("", vec![NGRAM_V1, PATH_HIERARCHY_V1]));
        let fields = body.index_fields.unwrap();
        let ngram = fields[0].index_field_option.ngram.as_ref().unwrap();
        assert_eq!((ngram.min_gram, ngram.max_gram), (2, 4));
        assert_eq!(fields[1].index_field_option.path_hierarchy.as_ref().unwrap().delimiter, ".");
        // The anonymous constraint takes its first column's name.
        assert_eq!(full_text_info(&stack, "docs", "body").parser_type, STANDARD_V1);

        create = displayed(rows(&mut session, "show create table docs")).remove(0).remove(1);
        for part in [
            "FULLTEXT INDEX `ft_title`(`title`) WITH PARSER STANDARD",
            "WITH (NGRAM(MIN_GRAM = 2, MAX_GRAM = 4, GRANULARITY = 'word'), PATH_HIERARCHY(DELIMITER = '.'))",
        ] {
            assert!(create.contains(part), "{create}");
        }
        rows(&mut session, "drop table docs");
    }
}

/// Go `TestFullTextIndexAddAndCreateEndToEnd`.
#[test]
fn full_text_index_add_and_create_end_to_end() {
    use tidb_ast::index_full_text::full_text_parser_type::{MULTILINGUAL_V1, STANDARD_V1};
    let _mock =
        tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarIndexProcess", "return(1)");
    let stack = super::tiflash_partition::tiflash_stack(2);
    tidb_domain_infosync::tiflash_manager::set_mock_tiflash(std::sync::Arc::new(
        tidb_domain_infosync::tiflash_manager::MockTiFlash::new(),
    ));
    let mut session = stack.factory.open_session(session_context(4306)).unwrap();
    rows(&mut session, "CREATE DATABASE IF NOT EXISTS test");
    rows(&mut session, "USE test");
    rows(&mut session, "create table t (id int primary key, title varchar(200), body text)");
    let add = "alter table t add fulltext index ft_body (body)";
    must_contain_err_msg(&mut session, add, "columnar replica must exist");
    rows(&mut session, "alter table t set tiflash replica 1");
    rows(&mut session, add);
    rows(&mut session, "create fulltext index ft_title on t (title with (MULTILINGUAL))");
    rows(&mut session, "create fulltext index ft_multi on t (title, body)");
    for (name, parser_type, fields) in [
        ("ft_body", STANDARD_V1, vec![STANDARD_V1]),
        ("ft_title", "", vec![MULTILINGUAL_V1]),
        ("ft_multi", STANDARD_V1, vec![STANDARD_V1; 2]),
    ] {
        let info = full_text_info(&stack, "t", name);
        assert_eq!((info.parser_type.as_str(), analyzers(&info)), (parser_type, fields), "{name}");
    }

    let bad = "create fulltext index ft_bad on t (body) with parser NGRAM(MAX_GRAM = 9)";
    let (code, message) = query_error(&mut session, bad);
    assert_eq!(code, 8200);
    assert!(message.contains("MAX_GRAM must be less than or equal to 5"), "{message}");
    for sql in [
        "create fulltext index ft_bad on t (body) with parser foo",
        "create fulltext index ft_bad on t (body with (foo))",
    ] {
        must_contain_err_msg(&mut session, sql, "Unsupported parser 'foo'");
    }
}

/// Go `TestTiFlashFTSMatchWordPushDown`.
#[test]
fn tiflash_fts_match_word_push_down() {
    let suites: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../../../../pkg/planner/core/testdata/fts_resolve_index_suite_out.json"
    ))
    .unwrap();
    let cases = suites
        .as_array()
        .unwrap()
        .iter()
        .find(|suite| suite["Name"] == "TestTiFlashFTSMatchWordPushDown")
        .unwrap()["Cases"]
        .as_array()
        .unwrap();
    assert_eq!(cases.len(), 8);
    let stack = super::tiflash_partition::tiflash_stack(2);
    let mut session = stack.factory.open_session(session_context(4301)).unwrap();
    setup_tiflash_fts_match_word_table(&stack, &mut session);
    for case in cases {
        let sql = case["SQL"].as_str().unwrap();
        let redact_log = if case["RedactLog"].as_bool().unwrap() { "ON" } else { "OFF" };
        rows(&mut session, &format!("set global tidb_redact_log={redact_log}"));
        let got: Vec<String> = displayed(rows(&mut session, &format!("explain format = 'plan_tree' {sql}")))
            .into_iter()
            .map(|row| row.join(" "))
            .collect();
        let want: Vec<&str> = case["Plan"].as_array().unwrap().iter().map(|row| row.as_str().unwrap()).collect();
        assert_eq!(got, want, "{sql}");
    }
    rows(&mut session, "set global tidb_redact_log=OFF");

    for (sql, want) in [
        (
            "explain select fts_match_word('hello', title) from fts_t",
            "'FTS_MATCH_WORD()' in SELECT requires a matching 'FTS_MATCH_WORD()' in WHERE",
        ),
        (
            "explain select fts_match_word('hello', title) * 2 from fts_t where fts_match_word('hello', title)",
            "'FTS_MATCH_WORD()' in SELECT must not be wrapped in expressions",
        ),
        (
            "explain select fts_match_word('world', title) from fts_t where fts_match_word('hello', title)",
            "'FTS_MATCH_WORD()' in SELECT must match the one in WHERE",
        ),
        (
            "explain select * from fts_t where fts_match_word('hello', title) and fts_match_word('world', title)",
            "Currently 'FTS_MATCH_WORD()' must be used alone",
        ),
        (
            "explain select * from fts_t where fts_match_word('hello', body)",
            "Full text search can only be used with a matching fulltext index",
        ),
        (
            "explain select * from fts_t order by fts_match_word('hello', title)",
            "Currently 'FTS_MATCH_WORD()' in ORDER BY without a LIMIT clause is not supported",
        ),
    ] {
        must_contain_err_msg(&mut session, sql, want);
    }
}

/// Go `TestTiFlashFTSMatchWordPreparedPlanCache`.
#[test]
fn tiflash_fts_match_word_prepared_plan_cache() {
    let stack = super::tiflash_partition::tiflash_stack(2);
    let mut session = stack.factory.open_session(session_context(4302)).unwrap();
    setup_tiflash_fts_match_word_table(&stack, &mut session);
    rows(&mut session, "set @@tidb_enable_prepared_plan_cache=1");
    rows(&mut session, "set @@tidb_enable_non_prepared_plan_cache=0");

    rows(
        &mut session,
        "prepare stmt from \"select * from fts_t where fts_match_word('hello', title)\"",
    );
    for _ in 0..2 {
        rows(&mut session, "execute stmt");
        assert_eq!(displayed(rows(&mut session, "select @@last_plan_from_cache")), [["0"]]);
    }
    rows(&mut session, "deallocate prepare stmt");

    must_contain_err_msg(
        &mut session,
        "prepare stmt_param from 'select * from fts_t where fts_match_word(?, title)'",
        "match against a non-constant string",
    );
}

/// Go `TestTiFlashFTSMatchWordDirtyTxn`.
#[test]
fn tiflash_fts_match_word_dirty_txn() {
    let stack = super::tiflash_partition::tiflash_stack(2);
    let mut session = stack.factory.open_session(session_context(4303)).unwrap();
    setup_tiflash_fts_match_word_table(&stack, &mut session);

    assert!(rows(&mut session, "select * from fts_t where fts_match_word('hello', title)").is_empty());

    rows(&mut session, "begin");
    rows(&mut session, "insert into fts_t values (1, 'hello', 'dirty')");
    must_contain_err_msg(
        &mut session,
        "select * from fts_t where fts_match_word('hello', title)",
        "FTS_MATCH_WORD() cannot be used in a transaction with uncommitted changes",
    );
    rows(&mut session, "rollback");
}
