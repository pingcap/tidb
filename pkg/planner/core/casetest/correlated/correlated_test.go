// Copyright 2023 PingCAP, Inc.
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

package correlated

import (
	"fmt"
	"strings"
	"testing"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testdata"
	"github.com/stretchr/testify/require"
)

func TestCorrelatedSubquery(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, testKit *testkit.TestKit, cascades, caller string) {
		testKit.MustExec("use test")
		testKit.MustExec(`CREATE TABLE tlc07c2a51 (
  col_1 date DEFAULT NULL,
  col_2 json NOT NULL,
  col_3 varbinary(345) DEFAULT 'vE5ARCSlc%iI$Q',
  col_4 json NOT NULL,
  col_5 varchar(247) COLLATE utf8_general_ci NOT NULL,
  col_6 bit(21) NOT NULL DEFAULT b'110000110101111111000',
  col_7 bigint(20) NOT NULL DEFAULT '8151770874925830095',
  PRIMARY KEY (col_7,col_5) /*T![clustered_index] CLUSTERED */
) ENGINE=InnoDB DEFAULT CHARSET=utf8 COLLATE=utf8_general_ci
PARTITION BY HASH (col_7) PARTITIONS 6;`)
		testKit.MustExec(`CREATE TABLE tc4cf4a6b (
  col_1 date DEFAULT NULL,
  col_2 json NOT NULL,
  col_3 varbinary(345) DEFAULT 'vE5ARCSlc%iI$Q',
  col_4 json NOT NULL,
  col_5 varchar(247) COLLATE utf8_general_ci NOT NULL,
  col_6 bit(21) NOT NULL DEFAULT b'110000110101111111000',
  col_7 bigint(20) NOT NULL DEFAULT '8151770874925830095',
  PRIMARY KEY (col_7,col_5) /*T![clustered_index] CLUSTERED */
) ENGINE=InnoDB DEFAULT CHARSET=utf8 COLLATE=utf8_general_ci
PARTITION BY HASH (col_7) PARTITIONS 6;`)
		testKit.MustExec("INSERT INTO `tlc07c2a51` VALUES('2025-02-16','[\"xyJVLmVKsRn2ReGAfFkByZOztvVD8Xk5LGeLZo1WxYdG8LrA4WqO67szs9dvpLwK\", \"XQlzkZj81WXYJzMeVJkM1J2BVXNLyVlGc5g2TXUnh92o2NQp9vkAwsl8szXzNtmv\", \"CgcdqXY0HtrPc06XPeVPA6EcbqKnxVMS6TxkZObriQzKtlKv3HOEavEoyBdIFNac\"]',x'46245164543872483543','[\"yzegaiBdfb7svUI0JPXPzpoT8bkqQFexLr33ptDUtHWG3YLmrAvPU6hDP6h8YMOW\", \"gO9YIayc2kdwvnZ9362i2U9vQlM78COelLXxE9dGmvhBexkhvbEXXFEOyTATET6n\", \"TB3coCHSmOLXvzXt2KS9rRkotZ9fZk2JKwBRHoVR45EH8hW5gbrWbzBEwsTKKO41\"]','J%GY9U+&1#peaZ&Lg',x'04fd7c',1425801567592606408),('2025-02-16','[\"QEcM0XVHagvAoGbWAPkeAN26zG5WYnn2VPrVnDkAu71BGXQgkcTh8YOHPoAl6Plt\", \"Ba2NxxuOAXB40XzAowXIQlm0V2Pm2v65mY6j3w2tPxOeKwWopSgoUMmcNpYjlTlR\", \"HXry0elnp7ACh5tcenWOnh9sUeEjlTxquZLTfVfs5DuYzThBEqNtot7Fx3moiogI\"]',x'46245164543872483543','[\"E0yDwpJcR9qD4yDpZHw6DubUo2iG33MS3n8LKHCpbfMrCdOGMlzCCX8UYayiEi2c\", \"hL4tNhJwACwWuCvMRPkGRuA33cxrTZ8sNE4Fhh8LPpp5cboNPfm0EmOZBYzhwHbZ\", \"EfUYPQcEiHnlMN1LQa7vNMaGnEZ4k7epGKOxIbPsBQWtWe2fnOr7ZsZUSsp14Rqg\"]','FhP6pCikhV@_3*fH_',x'1e3ee7',2351169536288823809),('2001-04-19','[\"sWbccKqdpkgbdT2V94wPXU2pRT9UfngWMh0XClnCsvF2e3f3bnxJBlVrNXsT0VAh\", \"d4DpAYeD9lIl8ElznHJZX4iMisZFJlvguO0epZN02s8eMqsMJa8jUtOXkZeUlwYL\"]',x'7e665e6d76346d433724505e63516938','[\"NP5pVB7KUOaEa6NwD6oCIs8jCUE8d6RiExRkJwxt52rkuvGqxYV8wqdLV6mGVH2Z\", \"jLuDxB3x7Wr7enKMnW62OFcHJenidyCoPVmomerdTmmLycuqsWlb4SE2bx41gwjj\", \"tcrn9AuYmnwrvdHSdrD8KvJLOSW9gKGxzEukgAZlWK8cGVjjYTZO6YJcNcdmzCay\"]','Y^$',x'0b11a2',3652259273996203228),('2033-02-27','[\"osJeD8MsHuzSH0xdSQablscHNffpStRRrgdnhyDxrDq8eul7XjG36GpNZfgGnFci\", \"5Z8yHsJcLTWnP2yqK67te0WIAyMxFmPCW7EswNfNPAhXRxR7wOkYShUsqHxQLjbg\"]',x'54','[\"1PwgCYrA4KVwdCdV7E483ZpaPEjMtTv5MNrHQDkKlAEfS8FFY44G5olC3WPHhxZk\"]','%CZLL',x'12bce2',3717145498561167222),('2012-06-02','[\"V54Y14kWulMThN1zS9fW1kN5O74Q7WEh4I5aBSLTzTfXm3wRyLfb0Iq4psea6HZf\"]',x'614b594855416c513164','[\"Tw5f9qrnS5OleyctGGsB5eNFeM4TsCx7fOIt1y4y3v1TFldmvTbMmZccPP6gG2nf\", \"mNCgtgW12foWs3dQiUcCVnbRjkZyiiqXfGf3X3xItp4l40psarAXQgYl31gwSWwX\", \"SQxPqFHQHhilYzCCAjvpOVTXXhsRg0nBzKqdsvBD4xYsbNEmfE73ErKVYaMoD0qB\", \"bXPrB8c8va8Q5fPNReZUs8IBJKF0LDBzD2Tuwi2P4J8HRGElg7ftrbajtuKBSlpW\"]','+ix8V+ft8~uVf',x'069f5c',6189906848193069044),('2008-08-10','[\"V0vn67z0oCJdhvnr0riW4gITlMHpv5YanbNNzVXkWLTkEUDoGUY55FN2ii7C5r4h\", \"bp0N4YFYOzkDB2rDSzKNmJpfGmwykzpwb7vRykXPwEpXWui8rNWRTPynBsNnLpMg\"]',x'5e5236575a3974592441','[\"v8GdeCQYeGF7Om3SrunPEOd20VElZdDilpeMSKrUFxgS3TjbeakTqrocJTFz6BNZ\", \"lGmK6aGmdSh0oPg0cs9QWuvq2uKEuLZb6EruoenXEFuS5EHUyPYNXT2tsI5FSPJz\", \"cLSbqVhAVVez4Vksx84SLdjRTPZGrPBoKgvpn3y80ro5DEkg8BRubhJETzRaSKVK\"]','b#',x'0cdcc0',6546519514658297081),('2009-01-22','[\"IbPY5E7yenD30IaHAUL3qC59dtPYxwERoqfWp6rqpL7hsOaBbUm2vek5NZ0itZHQ\"]',x'2166256c662d6c30334e38454748','[\"8FF6cqAisQx1L6xtScBjYNXVf9Lql9bHaGNpXuVt7AWQaGAGXW2xiPAyzapGHiGG\"]','X~9~N9jHba#GV8tB4Vi',x'164e11',6607813116980509751),('2002-11-04','[\"Tf9RAVEBF9PHTSosZh5lWsc7LPrS9B24SG9yCqruuInClfYuUNtXY0MwZmrLCX8k\", \"e4TWSCiURA4V0agGj4id8Q6L0wLkCEbb0mtpMKTjtzeq527RvS1fCJvLtUZMTUXZ\", \"7mLipNkFUVvdEbfcPfsCu1b5bD4kILowxXtzXXwm81NwItdQwsdocpmzTszP1cAP\"]',x'7a2576','[\"tnoSerc2aAakQ3P9QDsg66lGTWkZ9Gh9M4vop9gJdMpqRJwemyWQJpFOTrOSZipj\", \"D1YFyRHunNdMKh17fVZoGMWylXkSBwrbReamEw7wXQBaQDq2Wa3OjWKylEZ29zM7\", \"T6jtYPW9FgcAfRWfcP8b9pNyxykO6GGIHgsCcmWUCmla8vOVhjhWrUJadQhFPitY\", \"ut7hb4CC5bH9KQmC0Zo8OtWrFPAfFkvcopQeLAcYkselVIN5au3DjFu6Q1Wh8Qjs\", \"tlNxKzCNxsjxgTpsRAyEXSbTvWdAFNZdbP5KRm0eD6sI7mZIegsZtFrXHtUIjJKz\"]','+m(=E-7BD_PTO4xAlN',x'1d22e5',7517561678520304673),('2025-02-16','[\"ih1dfdPoKD9NQqkguZJtRDLhiBz7YX0EUbxWaKoOj6Jcdfu6Z0rVvXOdYsefYoih\"]',x'46245164543872483543','[\"sN2f5pJoSizXgV7B2PgaNdtQFGdJnnmEFR1xslNzkGeoYI79JvYvQ2JYCBqvRGAm\", \"ZeY4KZAr9Ofkre3hoKRSbQJPf5ewPIkndMCZ0dRUqnwPRUjZBN5aaiXI3vefD8fY\"]','4FY*GRDPu#x',x'032849',7726971008804453429),('1994-09-29','[\"yuVOcYYUdna4b3mQqmuBfR3C03Nf7LLshm2zeWUSUgV5pXfpCDr5eKZh2KZwvBk7\"]',x'2a682a674964595f757240684837575e65','[\"UekvSaOwHY7q4cY7WKDQsIMl6JFI1NFMWXjAVYO2xazXcBommPNg23Xzdy9tLVca\", \"1R9FT97KQeeXAhjwnt7lydI74Yhwhs73w4JVUHPWeCA6VTKDhSxNgE29NncuJljX\", \"1J6C6axIsgZTarapkIQEc4cJjCRPaMGnPqmyQz4Fpp8yS0oK8yt91y0ryxWZnxcz\", \"dsKflwi46pGNv13HIkXKr34QqzfQ5xfdgEARdOceitD6vPgCp63D2AzQVVdhXLF2\"]','-hTu_Tv6rT@lv',x'18bae9',8059165531753386662);")
		testKit.MustExec("INSERT INTO `tc4cf4a6b` VALUES('1997-09-05','[\"eHmlQuuQLz6Cr6RJbYMupozlc9H4C4y9iALlRW3K3idQXqAZqmHzzv1AvN0Z6kLC\"]',x'6321553645395e4631652b','[\"KbyfwnLn5f5XskAkAopGODRErHa2g9M0tKWf1hiGfn3ermF9A3wqpGUVgBrP2Iux\", \"vmlfVpV4shEqeSjelAyQYEXolbiGyBfD1KTYnneiKPNbk2YmsIkysXQJBdjNA14L\"]','QyzHu~fb&u^V!',x'000000',-9223372036854775808),('1997-09-05','[\"hfiExxjCGXpidyDlzCBUwDksJH0yB7IKMrx95R1N2ZvoompbxobSORfJWu4NdZES\", \"WLBPyTfd7GxOKIlccTI2kwXyb4UFyBwvt4X3NbADJkpkefpZP1VB6sjO2y73vJwh\", \"V73KjNUyfJHLQ2oFaOcK721AA8QWwaPz7VTsQ5aevwG7lewlW4Y1evLpVMz2LIbn\"]',x'742873664b4a256b57613823346128643830','[\"KbyfwnLn5f5XskAkAopGODRErHa2g9M0tKWf1hiGfn3ermF9A3wqpGUVgBrP2Iux\", \"vmlfVpV4shEqeSjelAyQYEXolbiGyBfD1KTYnneiKPNbk2YmsIkysXQJBdjNA14L\"]','XSnyU0E07X2',x'000000',-9223372036854775808);")
		testKit.MustExec("analyze table tlc07c2a51;")
		testKit.MustExec("analyze table tc4cf4a6b;")
		testKit.MustQuery(`SELECT 1
FROM tlc07c2a51
WHERE NOT (tlc07c2a51.col_1>=
             (SELECT GROUP_CONCAT(tc4cf4a6b.col_7
                                  ORDER BY tc4cf4a6b.col_7 SEPARATOR ',') AS r0
              FROM (tlc07c2a51)
              JOIN tc4cf4a6b
              WHERE ISNULL(tc4cf4a6b.col_3)
              HAVING tlc07c2a51.col_6>1951988)) ;`).Check(testkit.Rows())
		testKit.MustQuery(`SELECT 1
FROM tlc07c2a51
WHERE NOT (tlc07c2a51.col_1>=
            any (SELECT GROUP_CONCAT(tc4cf4a6b.col_7
                                  ORDER BY tc4cf4a6b.col_7 SEPARATOR ',') AS r0
              FROM tlc07c2a51
              JOIN tc4cf4a6b
              WHERE ISNULL(tc4cf4a6b.col_3)
              group by tlc07c2a51.col_6
              HAVING tlc07c2a51.col_6>0)) ;`).Check(testkit.Rows("1", "1", "1", "1", "1", "1", "1", "1", "1", "1"))
	})
}

func TestNaturalJoinWithCorrelatedSubquery(tt *testing.T) {
	testkit.RunTestUnderCascades(tt, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (a int)")
		// Keep duplicate and NULL rows so the regression also pins multiplicity
		// and NULL-handling for the correlated EXISTS predicate.
		tk.MustExec("insert into t values (1), (1), (2), (null)")

		var input []string
		var output []struct {
			SQL    string
			Plan   []string
			Result []string
		}
		suite := GetCorrelatedSubquerySuiteData()
		suite.LoadTestCases(t, &input, &output, cascades, caller)
		for i, sql := range input {
			testdata.OnRecord(func() {
				output[i].SQL = sql
				output[i].Plan = testdata.ConvertRowsToStrings(tk.MustQuery("explain format = 'plan_tree' " + sql).Rows())
				output[i].Result = testdata.ConvertRowsToStrings(tk.MustQuery(sql).Rows())
			})
			tk.MustQuery("explain format = 'plan_tree' " + sql).Check(testkit.Rows(output[i].Plan...))
			tk.MustQuery(sql).Check(testkit.Rows(output[i].Result...))
		}

		t.Run("AlternativeLogicalPlansChooseApply", func(t *testing.T) {
			tk.MustExec("use test")
			tk.MustExec("drop table if exists alt_pick_t1, alt_pick_t2, alt_pick_t3")
			tk.MustExec("create table alt_pick_t1(a int primary key)")
			tk.MustExec("create table alt_pick_t2(a int, b int, key idx_a(a))")
			tk.MustExec("create table alt_pick_t3(a int, c int, key idx_a(a))")
			tk.MustExec("insert into alt_pick_t1 values (1), (2)")

			vals2 := make([]string, 0, 200)
			vals3 := make([]string, 0, 200)
			for i := 0; i < 200; i++ {
				vals2 = append(vals2, fmt.Sprintf("(%d, %d)", i%100, i))
				vals3 = append(vals3, fmt.Sprintf("(%d, %d)", i%100, i))
			}
			tk.MustExec("insert into alt_pick_t2 values " + strings.Join(vals2, ","))
			tk.MustExec("insert into alt_pick_t3 values " + strings.Join(vals3, ","))
			tk.MustExec("analyze table alt_pick_t1, alt_pick_t2, alt_pick_t3")

			tk.MustExec("set @@tidb_opt_enable_alternative_logical_plans=off")
			sql := "select alt_pick_t1.a, (select count(*) from alt_pick_t2 join alt_pick_t3 on alt_pick_t2.a = alt_pick_t3.a where alt_pick_t2.a = alt_pick_t1.a) as cnt from alt_pick_t1 order by alt_pick_t1.a"
			explainSQL := "explain format = 'brief' " + sql

			offPlan := testdata.ConvertRowsToStrings(tk.MustQuery(explainSQL).Rows())
			tk.MustQuery(sql).Check(testkit.Rows("1 4", "2 4"))
			require.False(t, planContainsText(offPlan, "Apply"), strings.Join(offPlan, "\n"))

			tk.MustExec("set @@tidb_opt_enable_alternative_logical_plans=on")
			require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/planner/failIfAlternativeLogicalPlanRoundTriggered", fmt.Sprintf("return(%q)", "non-decorrelate:"+sql)))
			err := tk.ExecToErr(sql)
			stmtCtx := tk.Session().GetSessionVars().StmtCtx
			require.True(t, stmtCtx.AlternativeLogicalPlanDecorrelatedApply)
			require.False(t, stmtCtx.AlternativeLogicalPlanSameOrderIndexJoin)
			require.ErrorContains(t, err, "unexpected alternative logical plan round")
			require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/planner/failIfAlternativeLogicalPlanRoundTriggered"))

			onPlan := testdata.ConvertRowsToStrings(tk.MustQuery(explainSQL).Rows())
			tk.MustQuery(sql).Check(testkit.Rows("1 4", "2 4"))
			require.True(t, planContainsText(onPlan, "Apply"), strings.Join(onPlan, "\n"))
		})

		t.Run("AlternativeLogicalPlansSkipSecondRoundWhenIndexJoinExists", func(t *testing.T) {
			tk.MustExec("use test")
			tk.MustExec("set @@tidb_opt_enable_alternative_logical_plans=on")
			tk.MustExec("drop table if exists alt_skip_t1, alt_skip_t2")
			tk.MustExec("create table alt_skip_t1(a int primary key)")
			tk.MustExec("create table alt_skip_t2(a int, b int, key idx_a(a))")
			tk.MustExec("insert into alt_skip_t1 values (1), (2), (3)")
			tk.MustExec("insert into alt_skip_t2 values (1, 1), (1, 2), (2, 3), (3, 4)")
			tk.MustExec("analyze table alt_skip_t1, alt_skip_t2")

			sql := "select alt_skip_t1.a from alt_skip_t1 where exists (select 1 from alt_skip_t2 where alt_skip_t2.a = alt_skip_t1.a and alt_skip_t2.b > 0) order by alt_skip_t1.a"
			require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/planner/failIfAlternativeLogicalPlanRoundTriggered", fmt.Sprintf("return(%q)", "non-decorrelate:"+sql)))
			defer func() {
				require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/planner/failIfAlternativeLogicalPlanRoundTriggered"))
			}()

			require.NoError(t, tk.QueryToErr(sql))
			stmtCtx := tk.Session().GetSessionVars().StmtCtx
			require.True(t, stmtCtx.AlternativeLogicalPlanDecorrelatedApply)
			require.True(t, stmtCtx.AlternativeLogicalPlanSameOrderIndexJoin)
		})
	})
}

func TestWrongDecorrelate(t *testing.T) {
	t.Run("nested filtering apply", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table t(c1 int, c2 int)")
		tk.MustExec("insert into t values(null,null),(-7,null)")
		predicate := "(o.c2 in(select i.c1 from t i where o.c1 is not null)) and ((o.c1 in(select 1 from t)) or true)"
		tk.MustQuery("select o.c2 from t o where " + predicate).Check(testkit.Rows())
		tk.MustQuery("select o.c2 from t o where not(" + predicate + ") or (" + predicate + ") is null").Check(testkit.Rows("<nil>", "<nil>"))
		tk.MustExec("insert into t values(1,1)")
		tk.MustQuery("select o.c2 from t o where " + predicate).Check(testkit.Rows("1"))
		for _, ca := range []struct{ condition, count string }{
			{"exists(select 1 from t i where i.c1=o.c1)", "2"},
			{"not exists(select 1 from t i where i.c1=o.c1)", "1"},
			{"o.c2 not in(select i.c1 from t i where o.c1 is not null)", "1"},
		} {
			tk.MustQuery("select count(*) from t o where (" + ca.condition + ") and ((o.c1 in(select 1 from t)) or true)").Check(testkit.Rows(ca.count))
		}
	})
	t.Run("aggregate defaults on empty input", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table t1(a int)")
		tk.MustExec("create table t2(a int, b int)")
		tk.MustExec("insert into t1 values(1),(2)")
		tk.MustExec("insert into t2 values(1,10)")
		for _, ca := range []struct{ expr, suffix, matched, unmatched string }{
			{"approx_count_distinct(t2.b)", "", "1", "0"},
			{"approx_count_distinct(t2.b)+1", "", "2", "1"},
			{"approx_count_distinct(t2.b)", "having approx_count_distinct(t2.b)=0", "<nil>", "0"},
			{"approx_count_distinct(t2.b)", "having approx_count_distinct(t2.b)>0", "1", "<nil>"},
			{"max_count(t2.b)", "", "1", "0"},
			{"min_count(t2.b)", "", "1", "0"},
			{"count(t2.b)", "", "1", "0"},
			{"bit_or(t2.b)", "", "10", "0"},
			{"bit_xor(t2.b)", "", "10", "0"},
			{"bit_and(t2.b)", "", "10", "18446744073709551615"},
			{"sum(t2.b)", "", "10", "<nil>"},
		} {
			for _, hint := range []string{"", "/*+ NO_DECORRELATE() */ "} {
				query := "select t1.a, (select " + hint + ca.expr + " from t2 where t2.a=t1.a " + ca.suffix + ") from t1 order by t1.a"
				tk.MustQuery(query).Check(testkit.Rows("1 "+ca.matched, "2 "+ca.unmatched))
			}
		}
		for _, ca := range []struct{ groupBy, unmatched string }{{"", "0"}, {" group by t2.a", "<nil>"}} {
			tk.MustQuery("select t1.a, x.c from t1 left join lateral (select approx_count_distinct(t2.b) c from t2 where t2.a=t1.a" + ca.groupBy + ") x on true order by t1.a").Check(testkit.Rows("1 1", "2 "+ca.unmatched))
		}
	})
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t1 (amount decimal(65,20),segment1 varchar(50));")
	tk.MustExec("INSERT INTO t1 (amount, segment1) VALUES (6.23000000000000000000, '60021022342');")
	tk.MustExec("INSERT INTO t1 (amount, segment1) VALUES (30025.20000000000000000000, '60121022342');")
	tk.MustExec("INSERT INTO t1 (amount, segment1) VALUES (0.00000000000000000000, '60021022342');")
	tk.MustQuery("SELECT (SELECT IF(substr(dd.segment1,1,3)='600','X','') FROM dual WHERE dd.amount<>0) c1,dd.amount,dd.segment1 FROM t1 dd order by 1, 2, 3;").Check(testkit.Rows(
		"<nil> 0.00000000000000000000 60021022342",
		" 30025.20000000000000000000 60121022342",
		"X 6.23000000000000000000 60021022342"))
}

func planContainsText(plan []string, needle string) bool {
	for _, row := range plan {
		if strings.Contains(row, needle) {
			return true
		}
	}
	return false
}
