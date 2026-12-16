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

package indexmergereadtest

import (
	"fmt"
	"math/rand"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/expression/fulltext"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

// fullTextCorpus fills a table with documents drawn from a small vocabulary
// and a few rare words, so that most searches are selective enough to be
// planned through the index while the scan plan stays available for
// comparison.
func fullTextCorpus(t *testing.T, tk *testkit.TestKit, table string, rows int, seed int64) {
	words := []string{"alpha", "beta", "gamma", "delta", "epsilon", "zeta", "eta", "theta", "of", "the", "distributed", "storage"}
	rng := rand.New(rand.NewSource(seed))
	values := make([]string, 0, rows)
	for i := 1; i <= rows; i++ {
		n := 3 + rng.Intn(10)
		parts := make([]string, n)
		for j := range parts {
			parts[j] = words[rng.Intn(len(words))]
		}
		if i%97 == 0 {
			parts = append(parts, "rareword")
		}
		values = append(values, fmt.Sprintf("(%d, %d, '%s')", i, i%7, strings.Join(parts, " ")))
	}
	tk.MustExec(fmt.Sprintf("insert into %s values %s", table, strings.Join(values, ",")))
}

func atoi(t *testing.T, v any) int {
	n, err := strconv.Atoi(fmt.Sprint(v))
	require.NoError(t, err)
	return n
}

// mustUseFullTextIndex asserts that the plan reads the FULLTEXT index under an
// IndexMerge and that the MATCH is consumed by it rather than re-evaluated.
func mustUseFullTextIndex(t *testing.T, tk *testkit.TestKit, sql, index, search string) {
	require.NotRegexp(t, `Selection.*match_against`, fullTextIndexPlan(t, tk, sql, index, search))
}

// mustRecheckFullTextIndex asserts that the plan reads the FULLTEXT index
// under an IndexMerge and evaluates the MATCH on the rows read, as it must
// when the index can name rows the MATCH does not accept.
func mustRecheckFullTextIndex(t *testing.T, tk *testkit.TestKit, sql, index, search string) {
	plan := fullTextIndexPlan(t, tk, sql, index, search)
	require.Regexp(t, `Selection [0-9.]+ root  ?match_against`, plan)
	// A limit counts the rows the MATCH accepts, so it is not the posting
	// scan that stops at it.
	require.NotContains(t, plan, "limit embedded", plan)
}

// fullTextIndexPlan returns the plan of sql after asserting that it reads the
// FULLTEXT index under an IndexMerge.
func fullTextIndexPlan(t *testing.T, tk *testkit.TestKit, sql, index, search string) string {
	plan := tk.MustQuery("explain format = 'brief' " + sql).Rows()
	var text strings.Builder
	for _, row := range plan {
		for _, col := range row {
			text.WriteString(fmt.Sprint(col))
			text.WriteString(" ")
		}
		text.WriteString("\n")
	}
	require.Contains(t, text.String(), "IndexMerge", text.String())
	require.Contains(t, text.String(), "FullTextIndexScan(Build)", text.String())
	require.Regexp(t, `FullTextIndexScan\(Build\) [0-9.]+ root table:`, text.String())
	require.Regexp(t, `TableRowIDScan(\(Probe\))? [0-9.]+ cop\[tikv\] table:`, text.String())
	require.Contains(t, text.String(), "index:"+index, text.String())
	require.Contains(t, text.String(), "fulltext:"+strconv.Quote(search), text.String())
	return text.String()
}

func mustScan(t *testing.T, tk *testkit.TestKit, sql string) {
	plan := tk.MustQuery("explain format = 'brief' " + sql).Rows()
	var text strings.Builder
	for _, row := range plan {
		text.WriteString(fmt.Sprint(row))
		text.WriteString("\n")
	}
	require.NotContains(t, text.String(), "fulltext:", text.String())
}

// TestFullTextIndexMatchAgainst covers MATCH ... AGAINST answered by a
// FULLTEXT index built in TiKV: the plan reads the index, and every result
// equals the one the full scan produces.
func TestFullTextIndexMatchAgainst(t *testing.T) {
	if !kerneltype.IsClassic() {
		t.Skip("FULLTEXT indexes are held by the columnar engine on the next-gen kernel")
	}
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (id int primary key, k int, body text, fulltext index idx (body))")
	fullTextCorpus(t, tk, "t", 1500, 1)
	tk.MustExec("analyze table t")

	searches := []string{
		"+rareword", "+rareword +alpha", "+rareword -alpha", "rareword theta",
		`"distributed storage"`, `+"alpha beta" +rareword`, "rare*", "+rareword +epsi*",
		"+nosuchword", "+of", "+rareword +of",
	}
	// The index competes on cost, so the result checks force it; the
	// optimizer's own choice is checked for a rare term below.
	for _, search := range searches {
		sql := fmt.Sprintf("select id from t use index (idx) where match(body) against('%s' in boolean mode) order by id", search)
		mustUseFullTextIndex(t, tk, sql, "idx(body)", search)
		expected := tk.MustQuery(fmt.Sprintf("select id from t ignore index (idx) where match(body) against('%s' in boolean mode) order by id", search)).Rows()
		tk.MustQuery(sql).Check(expected)
	}
	// The scan comparison above must itself be a scan, and must be enabled
	// by the index rather than the session variable, which stays off.
	tk.MustQuery("select @@tidb_enable_local_match_against").Check(testkit.Rows("0"))
	mustScan(t, tk, "select id from t ignore index (idx) where match(body) against('+rareword' in boolean mode)")

	mustUseFullTextIndex(t, tk, "select id from t where match(body) against('+rareword' in boolean mode)", "idx(body)", "+rareword")

	// Other predicates ride along on the table side.
	sql := "select id from t use index (idx) where match(body) against('+rareword' in boolean mode) and k = 3 order by id"
	mustUseFullTextIndex(t, tk, sql, "idx(body)", "+rareword")
	tk.MustQuery(sql).Check(tk.MustQuery("select id from t ignore index (idx) where match(body) against('+rareword' in boolean mode) and k = 3 order by id").Rows())
	tk.MustQuery("select count(*) from t where match(body) against('+rareword' in boolean mode)").Check(testkit.Rows("15"))

	// The index cannot serve a MATCH in negative position, in one branch of
	// an OR, or with a search string the plan cannot bake in.
	mustScan(t, tk, "select id from t where not match(body) against('+rareword' in boolean mode)")
	mustScan(t, tk, "select id from t where match(body) against('+rareword' in boolean mode) or k = 1")
	tk.MustExec("prepare stmt from 'select id from t where match(body) against(? in boolean mode) order by id'")
	tk.MustExec("set @s = '+rareword'")
	tk.MustQuery("execute stmt using @s").Check(tk.MustQuery("select id from t where match(body) against('+rareword' in boolean mode) order by id").Rows())
	tk.MustExec("set @s = '+alpha +beta'")
	tk.MustQuery("execute stmt using @s").Check(tk.MustQuery("select id from t ignore index (idx) where match(body) against('+alpha +beta' in boolean mode) order by id").Rows())
	// A user variable in a plain statement is folded at plan time, so the
	// index serves it; only a prepared parameter stays unknown.
	mustUseFullTextIndex(t, tk, "select id from t use index (idx) where match(body) against(@s in boolean mode)", "idx(body)", "+alpha +beta")
	// Natural language mode is not a boolean predicate the index can serve.
	mustScan(t, tk, "select id from t where match(body) against('rareword')")

	// EXPLAIN ANALYZE shows on the scan the rows it yielded and what reading
	// the index cost: every posting list the search opens, read in full.
	fullTextScanRow := func(sql string) []any {
		for _, row := range tk.MustQuery("explain analyze " + sql).Rows() {
			if strings.Contains(fmt.Sprint(row[0]), "FullTextIndexScan") {
				return row
			}
		}
		require.FailNow(t, "no FullTextIndexScan in the plan", sql)
		return nil
	}
	row := fullTextScanRow("select id from t use index (idx) where match(body) against('+rareword' in boolean mode)")
	require.Equal(t, "15", row[2])
	require.Contains(t, row[5], "time:")
	require.Regexp(t, `fulltext:\{posting_entries:15, posting_scans:1, scan_rpc:\{num:1, time:[^}]+\}\}`, row[5])
	alpha := tk.MustQuery("select count(*) from t ignore index (idx) where match(body) against('+alpha' in boolean mode)").Rows()[0][0]
	both := tk.MustQuery("select count(*) from t where match(body) against('+rareword +alpha' in boolean mode)").Rows()[0][0]
	// An intersection stops at the end of its shortest list, so it reads
	// all of rareword's postings and alpha's only up to the last of them.
	row = fullTextScanRow("select id from t use index (idx) where match(body) against('+rareword +alpha' in boolean mode)")
	require.Equal(t, fmt.Sprint(both), row[2])
	// Each seek into alpha's postings reads on within the batch it has
	// fetched, or else reopens the scan at its target, never fetching a
	// batch only to leave it: every request is a scan opened.
	m := regexp.MustCompile(`fulltext:\{posting_entries:(\d+), posting_scans:(\d+), scan_rpc:\{num:(\d+),`).FindStringSubmatch(fmt.Sprint(row[5]))
	require.Len(t, m, 4, row[5])
	require.Greater(t, atoi(t, m[1]), 15)
	require.LessOrEqual(t, atoi(t, m[1]), 15+atoi(t, alpha))
	require.GreaterOrEqual(t, atoi(t, m[2]), 2)
	require.Equal(t, m[2], m[3])
	row = fullTextScanRow("select id from t use index (idx) where match(body) against('+nosuchword' in boolean mode)")
	require.Equal(t, "0", row[2])
	require.Contains(t, row[5], "fulltext:{posting_entries:0, posting_scans:1, scan_rpc:{num:1, ")
	// A scan makes a kv_scan request for each batch of postings it reads.
	alphaRows := atoi(t, alpha)
	require.Greater(t, alphaRows, 2*fulltext.PostingScanBatch)
	row = fullTextScanRow("select id from t use index (idx) where match(body) against('+alpha' in boolean mode)")
	require.Contains(t, row[5], fmt.Sprintf("fulltext:{posting_entries:%d, posting_scans:1, scan_rpc:{num:%d, ",
		alphaRows, (alphaRows+fulltext.PostingScanBatch-1)/fulltext.PostingScanBatch))
	// A union reader that needs only the first rows stops the scan there.
	var limited string
	for _, r := range tk.MustQuery("explain analyze select id from t use index (idx) where match(body) against('+alpha' in boolean mode) limit 3").Rows() {
		if strings.Contains(fmt.Sprint(r[5]), "fulltext:{") {
			limited = fmt.Sprint(r[5])
		}
	}
	require.Contains(t, limited, "fulltext:{posting_entries:3, posting_scans:1, scan_rpc:{num:1, ")

	// Changes made earlier in the same transaction are visible through the
	// index, both ways.
	tk.MustExec("begin")
	tk.MustExec("insert into t values (100001, 0, 'rareword freshly inserted')")
	tk.MustExec("update t set body = 'no longer rare' where id = 97")
	tk.MustExec("delete from t where id = 194")
	tk.MustExec("update t set k = 99 where id = 291")
	sql = "select id from t use index (idx) where match(body) against('+rareword' in boolean mode) order by id"
	mustUseFullTextIndex(t, tk, sql, "idx(body)", "+rareword")
	tk.MustQuery(sql).Check(tk.MustQuery("select id from t ignore index (idx) where match(body) against('+rareword' in boolean mode) order by id").Rows())
	tk.MustQuery("select id, k from t where match(body) against('+rareword' in boolean mode) and id = 291").Check(testkit.Rows("291 99"))
	tk.MustExec("rollback")
	tk.MustQuery("select count(*) from t where match(body) against('+rareword' in boolean mode)").Check(testkit.Rows("15"))
	tk.MustExec("admin check table t")

	// The search string is user data: the plan shows it as it shows the
	// values of a range, redacted when the session redacts.
	explain := func(sql string) string {
		var text strings.Builder
		for _, row := range tk.MustQuery("explain format = 'brief' " + sql).Rows() {
			text.WriteString(fmt.Sprint(row))
			text.WriteString("\n")
		}
		return text.String()
	}
	sql = "select id from t use index (idx) where match(body) against('+rareword' in boolean mode)"
	tk.Session().GetSessionVars().EnableRedactLog = "ON"
	require.Contains(t, explain(sql), "fulltext:?, ")
	require.NotContains(t, explain(sql), `fulltext:"+rareword"`)
	tk.Session().GetSessionVars().EnableRedactLog = "MARKER"
	require.Contains(t, explain(sql), `fulltext:‹"+rareword"›, `)
	tk.Session().GetSessionVars().EnableRedactLog = "OFF"
	require.Contains(t, explain(sql), `fulltext:"+rareword", `)

	// Planning counts a term's postings in TiKV, which a statement kept from
	// TiKV, by the isolation read engines or a TiFlash hint, must not read:
	// its estimate stays the statistics' one. The table has no statistics,
	// so the two are told apart.
	tk.MustExec("create table iso (id int primary key, k int, body text, fulltext index idx (body))")
	fullTextCorpus(t, tk, "iso", 300, 1)
	testkit.SetTiFlashReplica(t, dom, "test", "iso")
	matchRows := func(hint string) string {
		rows := tk.MustQuery("explain format = 'brief' select " + hint + " id from iso ignore index (idx) where match(body) against('+rareword' in boolean mode)").Rows()
		for _, row := range rows {
			if strings.Contains(fmt.Sprint(row[0]), "Selection") {
				return fmt.Sprint(row[1])
			}
		}
		require.Fail(t, "no Selection in the plan", "%v", rows)
		return ""
	}
	require.Equal(t, "3.00", matchRows(""))
	require.NotEqual(t, "3.00", matchRows("/*+ read_from_storage(tiflash[iso]) */"))
	tk.MustExec("set tidb_isolation_read_engines = 'tiflash,tidb'")
	require.NotEqual(t, "3.00", matchRows(""))
	tk.MustExec("set tidb_isolation_read_engines = 'tikv,tiflash,tidb'")
}

// TestFullTextIndexMatchAgainstNgram covers the NGRAM analyzer on long
// documents, the case a token index without positions could not answer.
func TestFullTextIndexMatchAgainstNgram(t *testing.T) {
	if !kerneltype.IsClassic() {
		t.Skip("FULLTEXT indexes are held by the columnar engine on the next-gen kernel")
	}
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table ng (id int primary key, body text, fulltext index idx (body) with parser ngram)")
	rng := rand.New(rand.NewSource(2))
	alphabet := []rune("abcdefgh数据库系统")
	values := make([]string, 0, 400)
	for i := 1; i <= 400; i++ {
		n := 200 + rng.Intn(2000)
		doc := make([]rune, n)
		for j := range doc {
			doc[j] = alphabet[rng.Intn(len(alphabet))]
		}
		values = append(values, fmt.Sprintf("(%d, '%s')", i, string(doc)))
	}
	tk.MustExec("insert into ng values " + strings.Join(values, ","))
	tk.MustExec("analyze table ng")

	for _, search := range []string{"数据库", "abcd", "库系统数", "+abc -数据", "abc 数据库系"} {
		sql := fmt.Sprintf("select id from ng use index (idx) where match(body) against('%s' in boolean mode) order by id", search)
		mustUseFullTextIndex(t, tk, sql, "idx(body)", search)
		tk.MustQuery(sql).Check(tk.MustQuery(fmt.Sprintf("select id from ng ignore index (idx) where match(body) against('%s' in boolean mode) order by id", search)).Rows())
	}
}

// TestFullTextIndexMatchAgainstCollation covers an index whose terms are sort
// keys under its column's collation: the index finds the rows the column's
// collation calls a match, as the scan does, for exact words, prefixes,
// phrases and excluded words, including the extra terms a prefix range holds
// under expansions (ß weighs as ss).
func TestFullTextIndexMatchAgainstCollation(t *testing.T) {
	if !kerneltype.IsClassic() {
		t.Skip("FULLTEXT indexes are held by the columnar engine on the next-gen kernel")
	}
	store := testkit.CreateMockStore(t)
	docs := []string{"MySQL database", "mysql cafe", "MYSQL Café", "straße strasse", "Strasbourg", "ｆｕｌｌ text", "Full text"}
	values := make([]string, 0, len(docs))
	for i, doc := range docs {
		values = append(values, fmt.Sprintf("(%d, '%s')", i+1, doc))
	}
	for _, c := range []struct {
		collation string
		// The rows of two searches, pinned so the collation demonstrably
		// decides them.
		mysql, cafe []string
	}{
		{"utf8mb4_bin", []string{"2"}, []string{"2"}},
		{"utf8mb4_general_ci", []string{"1", "2", "3"}, []string{"2", "3"}},
		{"utf8mb4_0900_ai_ci", []string{"1", "2", "3"}, []string{"2", "3"}},
	} {
		t.Run(c.collation, func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("drop table if exists t")
			tk.MustExec(fmt.Sprintf("create table t (id int primary key, body text collate %s, fulltext index idx (body))", c.collation))
			tk.MustExec("insert into t values " + strings.Join(values, ","))
			for _, search := range []string{
				"mysql", "MySQL", "+cafe", "+Café", "caf*", "stra*", "+straße", "strass*", "ｆｕｌｌ", "full*",
				`"mysql cafe"`, "+mysql -café", "+text -full",
			} {
				sql := fmt.Sprintf("select id from t use index (idx) where match(body) against('%s' in boolean mode) order by id", search)
				if c.collation == "utf8mb4_0900_ai_ci" && strings.Contains(search, "*") {
					// The collation's expansions leave a prefix's postings
					// a superset of its rows.
					mustRecheckFullTextIndex(t, tk, sql, "idx(body)", search)
				} else {
					mustUseFullTextIndex(t, tk, sql, "idx(body)", search)
				}
				tk.MustQuery(sql).Check(tk.MustQuery(fmt.Sprintf("select id from t ignore index (idx) where match(body) against('%s' in boolean mode) order by id", search)).Rows())
			}
			tk.MustQuery("select id from t use index (idx) where match(body) against('+mysql' in boolean mode) order by id").Check(testkit.Rows(c.mysql...))
			tk.MustQuery("select id from t use index (idx) where match(body) against('+cafe' in boolean mode) order by id").Check(testkit.Rows(c.cafe...))
			tk.MustExec("admin check table t")
		})
	}
}

// TestFullTextIndexMatchAgainstPartitioned covers a partitioned table, where
// each partition holds its own index and the pruned partitions are scanned.
func TestFullTextIndexMatchAgainstPartitioned(t *testing.T) {
	if !kerneltype.IsClassic() {
		t.Skip("FULLTEXT indexes are held by the columnar engine on the next-gen kernel")
	}
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table pt (id int primary key, k int, body text, fulltext index idx (body)) partition by hash(id) partitions 4")
	fullTextCorpus(t, tk, "pt", 1500, 3)
	tk.MustExec("analyze table pt")
	for _, mode := range []string{"dynamic", "static"} {
		tk.MustExec("set @@tidb_partition_prune_mode = '" + mode + "'")
		for _, search := range []string{"+rareword", "+rareword +alpha", `"distributed storage"`} {
			sql := fmt.Sprintf("select id from pt use index (idx) where match(body) against('%s' in boolean mode) order by id", search)
			mustUseFullTextIndex(t, tk, sql, "idx(body)", search)
			tk.MustQuery(sql).Check(tk.MustQuery(fmt.Sprintf("select id from pt ignore index (idx) where match(body) against('%s' in boolean mode) order by id", search)).Rows())
		}
		sql := "select id from pt where match(body) against('+rareword' in boolean mode) and id in (97, 194, 291, 5) order by id"
		tk.MustQuery(sql).Check(testkit.Rows("97", "194", "291"))

		// Changes made earlier in the same transaction are visible through
		// the index of every partition they touch: UnionScan re-checks the
		// changed rows of each pruned partition against the MATCH. Changing
		// an id moves the row to another partition.
		tk.MustExec("begin")
		tk.MustExec("insert into pt values (100001, 0, 'rareword freshly inserted'), (100002, 0, 'rareword again')")
		tk.MustExec("update pt set body = 'no longer rare' where id = 97")
		tk.MustExec("delete from pt where id = 194")
		tk.MustExec("update pt set k = 99 where id = 291")
		tk.MustExec("update pt set id = 100003 where id = 388")
		tk.MustExec("update pt set body = 'now rareword' where id = 6")
		for _, search := range []string{"+rareword", "+rareword +alpha", "+rareword -freshly"} {
			sql := fmt.Sprintf("select id, k from pt use index (idx) where match(body) against('%s' in boolean mode) order by id", search)
			mustUseFullTextIndex(t, tk, sql, "idx(body)", search)
			tk.MustQuery(sql).Check(tk.MustQuery(fmt.Sprintf("select id, k from pt ignore index (idx) where match(body) against('%s' in boolean mode) order by id", search)).Rows())
		}
		// Pruned to some partitions while others hold changes too.
		sql = "select id from pt use index (idx) where match(body) against('+rareword' in boolean mode) and id in (6, 97, 194, 291, 388, 100001, 100003) order by id"
		tk.MustQuery(sql).Check(testkit.Rows("6", "291", "100001", "100003"))
		tk.MustExec("rollback")
		tk.MustQuery("select count(*) from pt where match(body) against('+rareword' in boolean mode)").Check(testkit.Rows("15"))
	}
	tk.MustExec("admin check table pt")
}

// TestFullTextIndexMatchAgainstOtherMatches covers MATCH predicates the
// IndexMerge reader does not serve itself: the one a FULLTEXT scan serves is
// consumed, every other MATCH on the table must still filter its rows.
func TestFullTextIndexMatchAgainstOtherMatches(t *testing.T) {
	if !kerneltype.IsClassic() {
		t.Skip("FULLTEXT indexes are held by the columnar engine on the next-gen kernel")
	}
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (id int primary key, k int, body text, fulltext index idx (body), index ik (k))")
	fullTextCorpus(t, tk, "t", 1500, 5)
	tk.MustExec("analyze table t")

	expected := tk.MustQuery("select id from t ignore index (idx) where match(body) against('+rareword +alpha' in boolean mode) order by id").Rows()
	require.NotEmpty(t, expected)
	for _, hint := range []string{"use index (idx)", ""} {
		sql := fmt.Sprintf("select id from t %s where match(body) against('+rareword' in boolean mode) and match(body) against('+alpha' in boolean mode) order by id", hint)
		tk.MustQuery(sql).Check(expected)
	}
	plan := tk.MustQuery("explain format = 'brief' select id from t use index (idx) where match(body) against('+rareword' in boolean mode) and match(body) against('+alpha' in boolean mode)").String()
	require.Contains(t, plan, `fulltext:"+rareword"`)
	require.Regexp(t, `Selection.*match_against\("\+alpha"`, plan)
	// An IndexMerge over ordinary indexes evaluates the MATCH above it.
	sql := "select /*+ use_index_merge(t, primary, ik) */ id from t where (id < 300 or k = 3) and match(body) against('+rareword' in boolean mode) order by id"
	require.Contains(t, tk.MustQuery("explain format = 'brief' "+sql).String(), "IndexMerge")
	tk.MustQuery(sql).Check(tk.MustQuery("select id from t ignore index (idx) where (id < 300 or k = 3) and match(body) against('+rareword' in boolean mode) order by id").Rows())
}

// TestFullTextIndexMatchAgainstKeyColumns covers an index with key columns
// ahead of the tokenized one, the multi-tenant shape: a search is answered
// by the index only within one value of every key column, which the query
// pins with an equality, and every result equals the scan's.
func TestFullTextIndexMatchAgainstKeyColumns(t *testing.T) {
	if !kerneltype.IsClassic() {
		t.Skip("FULLTEXT indexes are held by the columnar engine on the next-gen kernel")
	}
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table tn (id int primary key, tenant int, body text, fulltext index idx (body) key_columns (tenant))")
	fullTextCorpus(t, tk, "tn", 1500, 4)
	tk.MustExec("update tn set tenant = null where id % 50 = 0")
	tk.MustExec("analyze table tn")

	scanOf := func(sql string) string {
		return strings.Replace(strings.Replace(sql, "from tn use index (idx) where", "from tn where", 1), "from tn where", "from tn ignore index (idx) where", 1)
	}
	for _, search := range []string{"+rareword", "+rareword -alpha", "rareword theta", `"distributed storage"`, "rare*", "+of"} {
		for _, tenantCond := range []string{"tenant = 3", "tenant is null", "3 = tenant", "tenant = '3'"} {
			sql := fmt.Sprintf("select id from tn use index (idx) where %s and match(body) against('%s' in boolean mode) order by id", tenantCond, search)
			mustUseFullTextIndex(t, tk, sql, "idx(tenant, body)", search)
			plan := tk.MustQuery("explain format = 'brief' " + sql).Rows()
			var text strings.Builder
			for _, row := range plan {
				text.WriteString(fmt.Sprintln(row...))
			}
			// The equality is served by the index, not re-evaluated on the
			// table side.
			require.Regexp(t, `range:\[(3,3|NULL,NULL)\]`, text.String())
			require.NotContains(t, text.String(), "eq(test.tn.tenant", text.String())
			require.NotContains(t, text.String(), "isnull(test.tn.tenant", text.String())
			tk.MustQuery(sql).Check(tk.MustQuery(scanOf(sql)).Rows())
		}
	}
	tk.MustQuery("select count(*) from tn where tenant = 3 and match(body) against('+rareword' in boolean mode)").
		Check(tk.MustQuery("select count(*) from tn ignore index (idx) where tenant = 3 and match(body) against('+rareword' in boolean mode)").Rows())

	// Without one value for the key column the index cannot confine the
	// search, so the scan stays; the index still authorises the MATCH.
	tk.MustQuery("select @@tidb_enable_local_match_against").Check(testkit.Rows("0"))
	for _, sql := range []string{
		"select id from tn where match(body) against('+rareword' in boolean mode)",
		"select id from tn where tenant in (2, 3) and match(body) against('+rareword' in boolean mode)",
		"select id from tn where (tenant = 2 or tenant = 3) and match(body) against('+rareword' in boolean mode)",
		"select id from tn where tenant > 2 and match(body) against('+rareword' in boolean mode)",
		"select id from tn where tenant = 3 or match(body) against('+rareword' in boolean mode)",
	} {
		mustScan(t, tk, sql)
		tk.MustQuery(sql + " order by id").Check(tk.MustQuery(scanOf(sql) + " order by id").Rows())
	}

	// Changes made earlier in the same transaction are visible through the
	// index, including a row that moves between tenants.
	tk.MustExec("begin")
	tk.MustExec("insert into tn values (100001, 3, 'rareword freshly inserted'), (100002, 4, 'rareword elsewhere')")
	tk.MustExec("update tn set tenant = 3 where id = 97")
	tk.MustExec("update tn set tenant = 4 where id = 194")
	tk.MustExec("delete from tn where id = 291")
	sql := "select id from tn where tenant = 3 and match(body) against('+rareword' in boolean mode) order by id"
	mustUseFullTextIndex(t, tk, sql, "idx(tenant, body)", "+rareword")
	tk.MustQuery(sql).Check(tk.MustQuery(scanOf(sql)).Rows())
	tk.MustQuery("select id from tn where tenant = 3 and match(body) against('+rareword' in boolean mode) and id in (97, 194, 100001, 100002) order by id").Check(testkit.Rows("97", "100001"))
	tk.MustExec("rollback")
	tk.MustExec("admin check table tn")

	// A string key column under a case-insensitive collation: the key holds
	// the sort key, so an equality finds every spelling, as the scan does.
	tk.MustExec("create table ts (id int primary key, tenant varchar(16) collate utf8mb4_general_ci, body text, fulltext index idx (body) key_columns (tenant))")
	tk.MustExec("insert into ts values (1, 'acme', 'rareword one'), (2, 'Acme', 'rareword two'), (3, 'ACME ', 'rareword three'), (4, 'globex', 'rareword four'), (5, 'acme', 'nothing here')")
	sql = "select id from ts use index (idx) where tenant = 'ACME' and match(body) against('+rareword' in boolean mode) order by id"
	mustUseFullTextIndex(t, tk, sql, "idx(tenant, body)", "+rareword")
	tk.MustQuery(sql).Check(testkit.Rows("1", "2", "3"))
	tk.MustQuery(sql).Check(tk.MustQuery(strings.Replace(sql, "from ts use index (idx) where", "from ts ignore index (idx) where", 1)).Rows())
	tk.MustExec("admin check table ts")

	// Several key columns, and a partitioned table.
	tk.MustExec("create table tp (id int primary key, tenant int, region varchar(8), body text, fulltext index idx (body) key_columns (tenant, region)) partition by hash(id) partitions 4")
	tk.MustExec("insert into tp select id, tenant, if(id % 2 = 0, 'eu', 'us'), body from tn")
	tk.MustExec("analyze table tp")
	for _, mode := range []string{"dynamic", "static"} {
		tk.MustExec("set @@tidb_partition_prune_mode = '" + mode + "'")
		sql = "select id from tp use index (idx) where tenant = 3 and region = 'eu' and match(body) against('+rareword' in boolean mode) order by id"
		mustUseFullTextIndex(t, tk, sql, "idx(tenant, region, body)", "+rareword")
		tk.MustQuery(sql).Check(tk.MustQuery(strings.Replace(sql, "from tp use index (idx) where", "from tp ignore index (idx) where", 1)).Rows())
		mustScan(t, tk, "select id from tp where tenant = 3 and match(body) against('+rareword' in boolean mode)")
	}
	tk.MustExec("admin check table tp")
}

// TestFullTextIndexMatchAgainstClusteredHandle covers an index without key
// columns on a table whose clustered primary key leads with the tenant: a
// condition on a leading prefix of the handle columns confines each exact
// term's posting scan to the matching handles, and every result equals the
// scan's.
func TestFullTextIndexMatchAgainstClusteredHandle(t *testing.T) {
	if !kerneltype.IsClassic() {
		t.Skip("FULLTEXT indexes are held by the columnar engine on the next-gen kernel")
	}
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table th (id int, tenant int, body text, primary key (tenant, id) clustered, fulltext index idx (body))")
	fullTextCorpus(t, tk, "th", 1500, 5)
	tk.MustExec("analyze table th")

	explain := func(sql string) string {
		var text strings.Builder
		for _, row := range tk.MustQuery("explain format = 'brief' " + sql).Rows() {
			text.WriteString(fmt.Sprintln(row...))
		}
		return text.String()
	}
	// The index competes on cost, so the plans checked here force it; the
	// scan they are compared against forbids it.
	scanOf := func(sql string) string {
		return strings.Replace(sql, "from th use index (idx) where", "from th ignore index (idx) where", 1)
	}
	for _, search := range []string{"+rareword", "+rareword -alpha", "rareword theta", `"distributed storage"`, "rare*", "+rareword -alph*", "+of"} {
		for _, handleCond := range []string{
			"tenant = 3", "tenant in (2, 5)", "tenant > 4", "tenant between 2 and 3", "(tenant = 3 or tenant = 6)",
			"tenant = 3 and id > 700", "tenant = 3 and id between 100 and 900", "tenant = 3 and id in (97, 388, 1067)",
		} {
			sql := fmt.Sprintf("select id from th use index (idx) where %s and match(body) against('%s' in boolean mode) order by id", handleCond, search)
			mustUseFullTextIndex(t, tk, sql, "idx(body)", search)
			require.Contains(t, explain(sql), "range:", sql)
			tk.MustQuery(sql).Check(tk.MustQuery(scanOf(sql)).Rows())
		}
	}
	// A search of exact terms is confined by the index alone; a prefix
	// search reads every term with the prefix, so the condition is checked
	// on the rows as well.
	plan := explain("select id from th use index (idx) where tenant = 3 and match(body) against('+rareword' in boolean mode)")
	require.Contains(t, plan, "range:[3,3]", plan)
	require.NotContains(t, plan, "eq(test.th.tenant", plan)
	plan = explain("select id from th use index (idx) where tenant = 3 and match(body) against('rare*' in boolean mode)")
	require.Contains(t, plan, "range:[3,3]", plan)
	require.Contains(t, plan, "eq(test.th.tenant, 3)", plan)
	tk.MustQuery("select count(*) from th where tenant = 3 and match(body) against('+rareword' in boolean mode)").
		Check(tk.MustQuery("select count(*) from th ignore index (idx) where tenant = 3 and match(body) against('+rareword' in boolean mode)").Rows())
	// A condition on the trailing handle column alone selects no contiguous
	// slice of a term's postings.
	sql := "select tenant from th use index (idx) where id = 97 and match(body) against('+rareword' in boolean mode) order by tenant"
	mustUseFullTextIndex(t, tk, sql, "idx(body)", "+rareword")
	require.NotContains(t, explain(sql), "range:", sql)
	tk.MustQuery(sql).Check(tk.MustQuery(scanOf(sql)).Rows())

	// Changes made earlier in the same transaction are visible through the
	// index, including rows that move between tenants, which changes their
	// handles.
	tk.MustExec("begin")
	tk.MustExec("insert into th values (100001, 3, 'rareword freshly inserted'), (100002, 4, 'rareword elsewhere')")
	tk.MustExec("update th set tenant = 3 where id = 97")
	tk.MustExec("update th set tenant = 4 where id = 388")
	tk.MustExec("delete from th where id = 1067")
	sql = "select id from th use index (idx) where tenant = 3 and match(body) against('+rareword' in boolean mode) order by id"
	mustUseFullTextIndex(t, tk, sql, "idx(body)", "+rareword")
	tk.MustQuery(sql).Check(tk.MustQuery(scanOf(sql)).Rows())
	tk.MustQuery("select id from th where tenant = 3 and match(body) against('+rareword' in boolean mode) and id in (97, 388, 1067, 100001, 100002) order by id").Check(testkit.Rows("97", "100001"))
	tk.MustExec("rollback")
	tk.MustExec("admin check table th")

	// A string handle column under a case-insensitive collation: the key
	// holds the sort key, so an equality finds every spelling, as the scan
	// does.
	tk.MustExec("create table ts (tenant varchar(16) collate utf8mb4_general_ci, id int, body text, primary key (tenant, id) clustered, fulltext index idx (body))")
	tk.MustExec("insert into ts values ('acme', 1, 'rareword one'), ('Acme', 2, 'rareword two'), ('ACME ', 3, 'rareword three'), ('globex', 4, 'rareword four'), ('acme', 5, 'nothing here')")
	sql = "select id from ts use index (idx) where tenant = 'ACME' and match(body) against('+rareword' in boolean mode) order by id"
	mustUseFullTextIndex(t, tk, sql, "idx(body)", "+rareword")
	require.Contains(t, explain(sql), "range:", sql)
	tk.MustQuery(sql).Check(testkit.Rows("1", "2", "3"))
	tk.MustQuery(sql).Check(tk.MustQuery(strings.Replace(sql, "from ts use index (idx) where", "from ts ignore index (idx) where", 1)).Rows())
	tk.MustExec("admin check table ts")

	// An integer handle, and a partitioned table with a clustered key.
	tk.MustExec("create table ti (id int primary key, tenant int, body text, fulltext index idx (body))")
	tk.MustExec("insert into ti select id, tenant, body from th")
	for _, handleCond := range []string{"id between 100 and 900", "id in (97, 194, 291)", "id > 1400"} {
		sql = fmt.Sprintf("select id from ti use index (idx) where %s and match(body) against('+rareword' in boolean mode) order by id", handleCond)
		mustUseFullTextIndex(t, tk, sql, "idx(body)", "+rareword")
		require.Contains(t, explain(sql), "range:", sql)
		tk.MustQuery(sql).Check(tk.MustQuery(strings.Replace(sql, "from ti use index (idx) where", "from ti ignore index (idx) where", 1)).Rows())
	}
	tk.MustExec("create table tp (id int, tenant int, body text, primary key (tenant, id) clustered, fulltext index idx (body)) partition by hash(id) partitions 4")
	tk.MustExec("insert into tp select id, tenant, body from th")
	tk.MustExec("analyze table tp")
	for _, mode := range []string{"dynamic", "static"} {
		tk.MustExec("set @@tidb_partition_prune_mode = '" + mode + "'")
		sql = "select id from tp use index (idx) where tenant = 3 and id > 500 and match(body) against('+rareword' in boolean mode) order by id"
		mustUseFullTextIndex(t, tk, sql, "idx(body)", "+rareword")
		require.Contains(t, explain(sql), "range:", sql)
		tk.MustQuery(sql).Check(tk.MustQuery(strings.Replace(sql, "from tp use index (idx) where", "from tp ignore index (idx) where", 1)).Rows())
	}
	tk.MustExec("admin check table tp")

	// A nonclustered primary key is not in the index key, so nothing is
	// confined and the condition stays on the table side.
	tk.MustExec("create table tnc (id int, tenant int, body text, primary key (tenant, id) nonclustered, fulltext index idx (body))")
	tk.MustExec("insert into tnc select id, tenant, body from th")
	sql = "select id from tnc use index (idx) where tenant = 3 and match(body) against('+rareword' in boolean mode) order by id"
	mustUseFullTextIndex(t, tk, sql, "idx(body)", "+rareword")
	plan = explain(sql)
	require.NotContains(t, plan, "range:", plan)
	require.Contains(t, plan, "eq(test.tnc.tenant, 3)", plan)
	tk.MustQuery(sql).Check(tk.MustQuery(strings.Replace(sql, "from tnc use index (idx) where", "from tnc ignore index (idx) where", 1)).Rows())
}

// TestFullTextIndexMatchAgainstSeeks covers intersections over a rare and a
// common term: the common term's postings are read only around the rows the
// rare one proposes, reopening the scan to skip the rest, and every result
// equals the scan's, for an integer handle, a clustered common handle with
// and without a handle range, and a partitioned table.
func TestFullTextIndexMatchAgainstSeeks(t *testing.T) {
	if !kerneltype.IsClassic() {
		t.Skip("FULLTEXT indexes are held by the columnar engine on the next-gen kernel")
	}
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table ti (id int primary key, tenant varchar(8), body text, fulltext index idx (body))")
	const rows = 12000
	for start := 1; start <= rows; start += 2000 {
		values := make([]string, 0, 2000)
		for i := start; i < start+2000; i++ {
			body := "common filler"
			if i%3000 == 11 {
				body = "rareword common filler"
			}
			values = append(values, fmt.Sprintf("(%d, '%s', '%s')", i, []string{"acme", "globex"}[i%2], body))
		}
		tk.MustExec("insert into ti values " + strings.Join(values, ","))
	}
	tk.MustExec("create table tc (id int, tenant varchar(8), body text, primary key (tenant, id) clustered, fulltext index idx (body))")
	tk.MustExec("insert into tc select id, tenant, body from ti")
	tk.MustExec("create table tp (id int primary key, tenant varchar(8), body text, fulltext index idx (body)) partition by hash(id) partitions 3")
	tk.MustExec("insert into tp select id, tenant, body from ti")

	postingReads := func(sql string) (entries, scans int) {
		for _, row := range tk.MustQuery("explain analyze " + sql).Rows() {
			if strings.Contains(fmt.Sprint(row[0]), "FullTextIndexScan") {
				m := regexp.MustCompile(`fulltext:\{posting_entries:(\d+), posting_scans:(\d+), scan_rpc:`).FindStringSubmatch(fmt.Sprint(row[5]))
				require.Len(t, m, 3, row[5])
				return atoi(t, m[1]), atoi(t, m[2])
			}
		}
		require.FailNow(t, "no FullTextIndexScan in the plan", sql)
		return 0, 0
	}
	for _, table := range []string{"ti", "tc", "tp"} {
		for _, cond := range []string{"", "tenant = 'globex' and "} {
			for _, search := range []string{"+rareword +common", "+common +rareword", "+rareword +common +filler", `+"rareword common"`, "+rareword -common", "+rareword -filler", "+rareword common"} {
				sql := fmt.Sprintf("select id from %s use index (idx) where %smatch(body) against('%s' in boolean mode) order by id", table, cond, search)
				mustUseFullTextIndex(t, tk, sql, "idx(body)", search)
				tk.MustQuery(sql).Check(tk.MustQuery(strings.Replace(sql, "use index (idx)", "ignore index (idx)", 1)).Rows())
			}
		}
	}
	// Four rows hold the rare term; each costs at most a seek's forward read
	// and a reopened scan of the common term, not the thousands of postings
	// between them.
	entries, scans := postingReads("select id from ti use index (idx) where match(body) against('+rareword +common' in boolean mode)")
	require.Less(t, entries, 2000)
	require.Greater(t, scans, 2)
	entries, _ = postingReads("select id from ti use index (idx) where match(body) against('+rareword -common' in boolean mode)")
	require.Less(t, entries, 2000)
}

// TestFullTextIndexMatchAgainstIndexMergeControls covers the FULLTEXT path
// being an IndexMerge to the controls of one: what turns IndexMerge off turns
// the path off, and the MATCH is then evaluated on the rows scanned.
func TestFullTextIndexMatchAgainstIndexMergeControls(t *testing.T) {
	if !kerneltype.IsClassic() {
		t.Skip("FULLTEXT indexes are held by the columnar engine on the next-gen kernel")
	}
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (id int primary key, k int, body text, fulltext index idx (body))")
	fullTextCorpus(t, tk, "t", 1500, 1)
	tk.MustExec("analyze table t")
	where := "where match(body) against('+rareword' in boolean mode)"
	want := tk.MustQuery("select id from t ignore index (idx) " + where).Sort().Rows()
	require.NotEmpty(t, want)

	// The optimizer chooses the index for this search by itself.
	mustUseFullTextIndex(t, tk, "select id from t "+where, "idx(body)", "+rareword")
	mustScan(t, tk, "select /*+ no_index_merge() */ id from t "+where)
	tk.MustQuery("select /*+ no_index_merge() */ id from t " + where).Sort().Check(want)
	// The hint also overrides an index hint, as it does for other indexes.
	mustScan(t, tk, "select /*+ no_index_merge() */ id from t use index (idx) "+where)
	tk.MustQuery("select /*+ no_index_merge() */ id from t use index (idx) " + where).Sort().Check(want)

	tk.MustExec("set @@tidb_enable_index_merge = off")
	mustScan(t, tk, "select id from t "+where)
	tk.MustQuery("select id from t " + where).Sort().Check(want)
	// A hint that names the index still gets it.
	mustUseFullTextIndex(t, tk, "select id from t use index (idx) "+where, "idx(body)", "+rareword")
	tk.MustQuery("select id from t use index (idx) " + where).Sort().Check(want)
}

// TestFullTextIndexMatchAgainstLimit covers a LIMIT pushed to the IndexMerge:
// the posting scan stays the partial plan, shown as running in TiDB with its
// own runtime statistics, and stops opening partitions once the limit is met.
func TestFullTextIndexMatchAgainstLimit(t *testing.T) {
	if !kerneltype.IsClassic() {
		t.Skip("FULLTEXT indexes are held by the columnar engine on the next-gen kernel")
	}
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (id int primary key, k int, body text, fulltext index idx (body))")
	fullTextCorpus(t, tk, "t", 600, 5)
	tk.MustExec("analyze table t")
	sql := "select id from t use index (idx) where match(body) against('+alpha' in boolean mode) limit 3"
	mustUseFullTextIndex(t, tk, sql, "idx(body)", "+alpha")
	for _, row := range tk.MustQuery("explain format = 'brief' " + sql).Rows() {
		id := fmt.Sprint(row[0])
		require.NotContains(t, id, "Limit", "no Limit executor runs over a posting scan")
		if strings.Contains(id, "IndexMerge") {
			require.Contains(t, fmt.Sprint(row[4]), "limit embedded(offset:0, count:3)")
		}
	}
	scans := 0
	for _, row := range tk.MustQuery("explain analyze " + sql).Rows() {
		if !strings.Contains(fmt.Sprint(row[0]), "FullTextIndexScan") {
			require.NotContains(t, fmt.Sprint(row[5]), "fulltext:{")
			continue
		}
		scans++
		require.Equal(t, "3", fmt.Sprint(row[2]))
		require.Equal(t, "root", fmt.Sprint(row[3]))
		require.Contains(t, fmt.Sprint(row[5]), "fulltext:{posting_entries:3, posting_scans:1, ")
	}
	require.Equal(t, 1, scans)
	require.Len(t, tk.MustQuery(sql).Rows(), 3)

	// Every partition holds a match, and the first one opened meets the
	// limit, so the postings of the others are never opened.
	tk.MustExec("create table pt (id int primary key, body text, fulltext index idx (body)) partition by hash(id) partitions 8")
	tk.MustExec("insert into pt select id, 'alpha beta' from t")
	tk.MustExec("analyze table pt")
	tk.MustExec("set @@tidb_partition_prune_mode = 'dynamic'")
	sql = "select id from pt use index (idx) where match(body) against('+alpha' in boolean mode) limit 2"
	mustUseFullTextIndex(t, tk, sql, "idx(body)", "+alpha")
	scans = 0
	for _, row := range tk.MustQuery("explain analyze " + sql).Rows() {
		if strings.Contains(fmt.Sprint(row[0]), "FullTextIndexScan") {
			scans++
			require.Contains(t, fmt.Sprint(row[5]), "fulltext:{posting_entries:2, posting_scans:1, ")
		}
	}
	require.Equal(t, 1, scans)
	// Stopping early is not an error, whenever the reader stops.
	for range 20 {
		require.Len(t, tk.MustQuery(sql).Rows(), 2)
		require.Empty(t, tk.Session().GetSessionVars().StmtCtx.GetWarnings())
	}
}

// TestFullTextIndexMatchAgainstPointPlanCache covers a statement whose point
// lookup keeps the FULLTEXT path from being offered: no posting scan is in
// its plan, so the plan is cached, while a plan that scans the index for a
// search string given as a parameter is not.
func TestFullTextIndexMatchAgainstPointPlanCache(t *testing.T) {
	if !kerneltype.IsClassic() {
		t.Skip("FULLTEXT indexes are held by the columnar engine on the next-gen kernel")
	}
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (id int primary key, k int, body text, fulltext index idx (body))")
	tk.MustExec("insert into t values (1, 1, 'alpha beta'), (2, 2, 'gamma delta'), (3, 3, 'alpha gamma')")
	tk.MustExec("prepare point from 'select id from t where id = ? and match(body) against(? in boolean mode)'")
	tk.MustExec("set @id = 1, @search = '+alpha'")
	tk.MustQuery("execute point using @id, @search").Check(testkit.Rows("1"))
	tk.MustQuery("execute point using @id, @search").Check(testkit.Rows("1"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
	// The cached plan searches the string and the row of each execution.
	tk.MustExec("set @id = 2, @search = '+gamma'")
	tk.MustQuery("execute point using @id, @search").Check(testkit.Rows("2"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
	tk.MustExec("set @search = '+alpha'")
	tk.MustQuery("execute point using @id, @search").Check(testkit.Rows())
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))

	tk.MustExec("prepare scan from 'select id from t use index (idx) where match(body) against(? in boolean mode) order by id'")
	tk.MustQuery("execute scan using @search").Check(testkit.Rows("1", "3"))
	tk.MustQuery("execute scan using @search").Check(testkit.Rows("1", "3"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
}

// TestFullTextIndexMatchAgainstInexactPostings covers the searches whose
// postings are a superset of their rows, which the MATCH kept above the index
// read narrows to the rows a scan returns: a prefix under a collation that
// weighs one character as several ('ß' as "ss", the ligature 'ﬁ' as "fi"),
// and a phrase holding a stopword, which the index knows only by the gap it
// leaves. An excluded one is not subtracted by the index at all.
func TestFullTextIndexMatchAgainstInexactPostings(t *testing.T) {
	if !kerneltype.IsClassic() {
		t.Skip("FULLTEXT indexes are held by the columnar engine on the next-gen kernel")
	}
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	check := func(search string, rechecked bool, rows ...string) {
		sql := fmt.Sprintf("select id from t use index (idx) where match(body) against('%s' in boolean mode) order by id", search)
		if rechecked {
			mustRecheckFullTextIndex(t, tk, sql, "idx(body)", search)
		} else {
			mustUseFullTextIndex(t, tk, sql, "idx(body)", search)
		}
		tk.MustQuery(sql).Check(testkit.Rows(rows...))
		tk.MustQuery(fmt.Sprintf("select id from t ignore index (idx) where match(body) against('%s' in boolean mode) order by id", search)).Check(testkit.Rows(rows...))
	}

	for _, collation := range []string{"utf8mb4_0900_ai_ci", "utf8mb4_unicode_ci", "utf8mb4_general_ci", "utf8mb4_bin"} {
		t.Run(collation, func(t *testing.T) {
			// Only the first two collations weigh 'ß' as "ss".
			expands := collation == "utf8mb4_0900_ai_ci" || collation == "utf8mb4_unicode_ci"
			tk.MustExec("drop table if exists t")
			tk.MustExec(fmt.Sprintf("create table t (id int primary key, body text collate %s, fulltext index idx (body))", collation))
			tk.MustExec("insert into t values (1, 'foo ßar'), (2, 'foo ssar'), (3, 'foo ﬁxed'), (4, 'foo bar'), (5, 'bar hat')")
			check("+foo +ss*", expands, "2")
			check("ss*", expands, "2")
			check("ss* hat", expands, "2", "5")
			check("+foo -ss*", expands, "1", "3", "4")
			check("foo -ss*", expands, "1", "3", "4")
			check("+foo +fi*", expands)
			check("+foo -fi*", expands, "1", "2", "3", "4")
			// An exact term is one sort key, whatever the collation, and
			// the collations that weigh 'ß' as "ss" call the two words equal.
			if expands {
				check("+foo +ssar", false, "1", "2")
			} else {
				check("+foo +ssar", false, "2")
			}

			// A limit is applied to the rows the MATCH accepts.
			limited := "select id from t use index (idx) where match(body) against('+foo +ss*' in boolean mode) limit 1"
			if expands {
				mustRecheckFullTextIndex(t, tk, limited, "idx(body)", "+foo +ss*")
			} else {
				mustUseFullTextIndex(t, tk, limited, "idx(body)", "+foo +ss*")
			}
			tk.MustQuery(limited).Check(testkit.Rows("2"))

			// The rows a transaction wrote and the rows it did not are
			// matched alike.
			tk.MustExec("begin")
			tk.MustExec("insert into t values (6, 'foo ßar'), (7, 'foo ssar')")
			check("+foo +ss*", expands, "2", "7")
			tk.MustExec("rollback")
			tk.MustExec("admin check table t")
		})
	}

	t.Run("phrase with a stopword", func(t *testing.T) {
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (id int primary key, body text, fulltext index idx (body))")
		tk.MustExec("insert into t values (1, 'cat in hat'), (2, 'cat hat'), (3, 'cat on hat'), (4, 'cat'), (5, 'cat foo hat')")
		check(`+"cat in hat"`, true, "1")
		check(`"cat in hat"`, true, "1")
		check(`+cat -"cat in hat"`, true, "2", "3", "4", "5")
		// A phrase of indexed words is exact.
		check(`+"cat hat"`, false, "2")
		check(`+cat -"cat hat"`, false, "1", "3", "4", "5")
		limited := `select id from t use index (idx) where match(body) against('"cat in hat"' in boolean mode) limit 1`
		mustRecheckFullTextIndex(t, tk, limited, "idx(body)", `"cat in hat"`)
		tk.MustQuery(limited).Check(testkit.Rows("1"))
	})

	t.Run("estimate", func(t *testing.T) {
		// The MATCH's selectivity is in the rows of the index read, and is
		// not applied a second time by the Selection that re-evaluates it.
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (id int primary key, body text collate utf8mb4_0900_ai_ci, fulltext index idx (body))")
		rows := tk.MustQuery("explain format = 'brief' select id from t use index (idx) where match(body) against('+foo +ss*' in boolean mode)").Rows()
		var selection, indexMerge string
		for _, row := range rows {
			switch id := fmt.Sprint(row[0]); {
			case strings.Contains(id, "Selection"):
				selection = fmt.Sprint(row[1])
			case strings.Contains(id, "IndexMerge"):
				indexMerge = fmt.Sprint(row[1])
			}
		}
		require.NotEmpty(t, selection)
		require.Equal(t, indexMerge, selection)
	})
}
