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

package ddl_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/ddl/placement"
	"github.com/pingcap/tidb/pkg/ddl/util"
	"github.com/pingcap/tidb/pkg/domain/infosync"
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/stretchr/testify/require"
)

func TestMaskingPolicyDDLBasic(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (id int primary key auto_increment, c char(120))")

	tk.MustExec("create masking policy p on t(c) as c")
	tk.MustQuery("select policy_name, db_name, table_name, column_name, expression, status, masking_type, restrict_on from mysql.tidb_masking_policy where policy_name = 'p'").
		Check(testkit.Rows("p test t c `c` ENABLED CUSTOM NONE"))

	tk.MustExec("alter table t disable masking policy p")
	tk.MustQuery("select status from mysql.tidb_masking_policy where policy_name = 'p'").
		Check(testkit.Rows("DISABLED"))

	tk.MustExec("alter table t enable masking policy p")
	tk.MustQuery("select status from mysql.tidb_masking_policy where policy_name = 'p'").
		Check(testkit.Rows("ENABLED"))

	tk.MustExec("create or replace masking policy p on t(c) as mask_full(c)")
	tk.MustQuery("select masking_type from mysql.tidb_masking_policy where policy_name = 'p'").
		Check(testkit.Rows("MASK_FULL"))

	tk.MustExec("alter table t drop masking policy p")
	tk.MustQuery("select count(*) from mysql.tidb_masking_policy where policy_name = 'p'").
		Check(testkit.Rows("0"))
}

func TestMaskingPolicyCaseExpression(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (c char(120))")

	tk.MustExec("create masking policy p_case on t(c) as case when current_user() = 'root' then c else 'xxx' end enable")
	tk.MustQuery("select policy_name, status from mysql.tidb_masking_policy where policy_name = 'p_case'").
		Check(testkit.Rows("p_case ENABLED"))
	tk.MustQuery("select expression like 'CASE WHEN %' from mysql.tidb_masking_policy where policy_name = 'p_case'").
		Check(testkit.Rows("1"))
	tk.MustQuery("select expression like '%CURRENT_USER()%' from mysql.tidb_masking_policy where policy_name = 'p_case'").
		Check(testkit.Rows("1"))
}

func TestMaskingPolicyUnsupportedExpressions(t *testing.T) {
	operations := []struct {
		name           string
		existingPolicy bool
		sql            string
	}{
		{name: "create", sql: "create masking policy p_masking on t_masking(c) as %s"},
		{name: "create_disabled", sql: "create masking policy p_masking on t_masking(c) as %s disable"},
		{name: "replace", existingPolicy: true, sql: "create or replace masking policy p_masking on t_masking(c) as %s"},
		{name: "modify", existingPolicy: true, sql: "alter table t_masking modify masking policy p_masking set expression=%s"},
	}
	for _, operation := range operations {
		t.Run("implicit_commit/"+operation.name, func(t *testing.T) {
			store := testkit.CreateMockStore(t)
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("create table t_masking(c bigint, b bigint default 10)")
			if operation.existingPolicy {
				tk.MustExec("create masking policy p_masking on t_masking(c) as c")
			}
			tk.MustExec("begin")
			tk.MustExec("insert into t_masking(c) values (7)")
			tk.MustGetErrCode(fmt.Sprintf(operation.sql, "default(b)"), errno.ErrUnsupportedDDLOperation)
			tk.MustExec("rollback")
			observer := testkit.NewTestKit(t, store)
			observer.MustQuery("select count(*) from test.t_masking").Check(testkit.Rows("1"))
		})
	}

	for _, tc := range []struct {
		name, sql string
		action    model.ActionType
	}{
		{"create", "create masking policy p on t(c) as c", model.ActionCreateMaskingPolicy},
		{"modify", "alter table t modify masking policy p set expression=c+1", model.ActionAlterMaskingPolicy},
	} {
		t.Run("owner_validation/"+tc.name, func(t *testing.T) {
			store := testkit.CreateMockStore(t)
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("create table t(c bigint default 10)")
			if tc.action == model.ActionAlterMaskingPolicy {
				tk.MustExec("create masking policy p on t(c) as c")
			}
			const policy = "select policy_id, column_id, expression, status, updated_at from mysql.tidb_masking_policy where policy_name='p'"
			before := tk.MustQuery(policy).Rows()
			var injected atomic.Bool
			// Simulate a persisted job from an older submitter that accepted DEFAULT().
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
				if job.Type != tc.action {
					return
				}
				args, err := model.GetMaskingPolicyArgs(job)
				if err != nil || args.Policy == nil {
					return
				}
				args.Policy.Expression = "DEFAULT(c)"
				job.FillArgs(args)
				_, err = job.Encode(true)
				injected.Store(err == nil)
			})
			tk.MustGetErrCode(tc.sql, errno.ErrUnsupportedDDLOperation)
			require.True(t, injected.Load())
			tk.MustQuery(policy).Check(before)
		})
	}

	for _, expr := range []string{
		"default(c)",
		"DEFAULT(test.t_masking.c)",
		"concat(default(t_masking.c), c)",
		"case when 1 then c else default(c) end",
		"nextval(s_unsupported)",
		"NeXtVaL(test.s_unsupported)",
		"next value for s_unsupported",
		"ifnull(c, nextval(s_unsupported))",
		"if(1, c, nextval(s_unsupported))",
		"setval(s_unsupported, 50)",
		"LaStVaL(s_unsupported)",
		"nextval(s_missing)",
		"`lastval`('s_unsupported')",
	} {
		for _, operation := range operations {
			t.Run(expr+"/"+operation.name, func(t *testing.T) {
				store := testkit.CreateMockStore(t)
				tk := testkit.NewTestKit(t, store)
				tk.MustExec("use test")
				tk.MustExec("create sequence s_unsupported start with 11 nocache")
				tk.MustExec("create table t_masking(c bigint not null default 10)")
				tk.MustExec("insert into t_masking values (7)")
				result := "7"
				if operation.existingPolicy {
					tk.MustExec("create masking policy p_masking on t_masking(c) as c * 0")
					result = "0"
				}
				query := "select column_id, column_name, expression, status from mysql.tidb_masking_policy where policy_name='p_masking'"
				before := tk.MustQuery(query).Rows()
				sql := fmt.Sprintf(operation.sql, expr)
				tk.MustGetErrCode(sql, errno.ErrUnsupportedDDLOperation)
				tk.MustQuery(query).Check(before)
				tk.MustQuery("select c from t_masking").Check(testkit.Rows(result))
				tk.MustQuery("select nextval(s_unsupported)").Check(testkit.Rows("11"))
			})
		}
	}

	for _, exhausted := range []bool{false, true} {
		for _, operation := range operations {
			t.Run(fmt.Sprintf("sequence_default/exhausted=%t/%s", exhausted, operation.name), func(t *testing.T) {
				store := testkit.CreateMockStore(t)
				tk := testkit.NewTestKit(t, store)
				tk.MustExec("use test")
				tk.MustExec("create sequence s_default start with 11 maxvalue 20 nocache")
				tk.MustExec("create table t_masking(c bigint default next value for s_default)")
				tk.MustExec("insert into t_masking values (7)")
				result := "7"
				if operation.existingPolicy {
					tk.MustExec("create masking policy p_masking on t_masking(c) as c * 0 restrict on (ctas)")
					result = "0"
				}
				if exhausted {
					tk.MustQuery("select setval(s_default, 20)").Check(testkit.Rows("20"))
				}
				query := "select policy_id, db_name, table_name, table_id, column_name, column_id, expression, status, masking_type, restrict_on, created_at, updated_at, created_by from mysql.tidb_masking_policy where policy_name='p_masking'"
				before := tk.MustQuery(query).Rows()
				for _, expr := range []string{"default(c)", "nextval(s_default)"} {
					sql := fmt.Sprintf(operation.sql, expr)
					tk.MustGetErrCode(sql, errno.ErrUnsupportedDDLOperation)
					tk.MustQuery(query).Check(before)
					tk.MustQuery("select c from t_masking").Check(testkit.Rows(result))
				}
				tk.MustQuery("select lastval(s_default)").Check(testkit.Rows("<nil>"))
				if exhausted {
					require.EqualError(t, tk.QueryToErr("select nextval(s_default)"), "[table:4135]Sequence 'test.s_default' has run out")
				} else {
					tk.MustQuery("select nextval(s_default)").Check(testkit.Rows("11"))
				}
			})
		}
	}

	t.Run("supported_defaults_and_literals", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create sequence s_default start with 11 nocache")
		tk.MustExec("create table t_default(c bigint default next value for s_default)")
		tk.MustExec("create masking policy p_default on t_default(c) as c * 0")
		tk.MustExec("insert into t_default values (default)")
		tk.MustQuery("select c from t_default").Check(testkit.Rows("0"))
		tk.MustExec("alter table t_default disable masking policy p_default")
		tk.MustQuery("select c from t_default").Check(testkit.Rows("11"))
		tk.MustQuery("select nextval(s_default)").Check(testkit.Rows("12"))
		tk.MustQuery("select `lastval`('s_default')").Check(testkit.Rows("12"))
		tk.MustGetErrCode("select nextval(s_missing)", errno.ErrNoSuchTable)
		tk.MustExec("create table t_literal(c bigint default 10)")
		tk.MustExec("insert into t_literal values (default)")
		tk.MustQuery("select c, default(c) from t_literal").Check(testkit.Rows("10 10"))
		tk.MustExec("create masking policy p_literal on t_literal(c) as concat('DEFAULT(c) NEXTVAL(s_default)', c)")
		tk.MustQuery("select c from t_literal").Check(testkit.Rows("DEFAULT(c) NEXTVAL(s_default)10"))
	})

	t.Run("expression_default", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table t_expr(c varchar(36) default (uuid()))")
		tk.MustExec("insert into t_expr values (default)")
		tk.MustQuery("select length(c), length(default(c)) from t_expr").Check(testkit.Rows("36 36"))
		tk.MustGetErrCode("create masking policy p_expr on t_expr(c) as default(c)", errno.ErrUnsupportedDDLOperation)
		tk.MustExec("create masking policy p_expr on t_expr(c) as mask_full(c)")
		tk.MustQuery("select c from t_expr").Check(testkit.Rows(strings.Repeat("X", 36)))
	})

	const legacySequenceExpr = "NEXTVAL(test.s_enable)"
	t.Run("enable_legacy/"+legacySequenceExpr, func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create sequence s_enable start with 11 nocache")
		tk.MustExec("create table t_enable(c bigint)")
		tk.MustExec("create masking policy p_enable on t_enable(c) as c disable")
		// Simulate a disabled policy persisted by an older binary and refresh the policy snapshot.
		tk.MustExec("update mysql.tidb_masking_policy set expression=? where policy_name='p_enable'", legacySequenceExpr)
		tk.MustExec("alter table t_enable disable masking policy p_enable")

		tk.MustExec("alter table t_enable enable masking policy p_enable")
		tk.MustQuery("select expression, status from mysql.tidb_masking_policy where policy_name='p_enable'").
			Check(testkit.Rows(legacySequenceExpr + " ENABLED"))
		tk.MustQuery("select nextval(s_enable)").Check(testkit.Rows("11"))
	})
}

func TestMaskingPolicyCreateWithRestrictOn(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t_restrict_on")
	tk.MustExec("create table t_restrict_on (c char(120))")

	tk.MustExec("create masking policy p_restrict_on on t_restrict_on(c) as c restrict on (insert_into_select, ctas) disable")
	tk.MustQuery("select status, restrict_on from mysql.tidb_masking_policy where policy_name = 'p_restrict_on'").
		Check(testkit.Rows("DISABLED INSERT_INTO_SELECT,CTAS"))
}

func TestMaskingPolicyModifyExpressionAndRestrictOn(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (c char(120))")

	tk.MustExec("create masking policy p on t(c) as c enable")
	tk.MustExec("alter table t modify masking policy p set expression = mask_full(c)")
	tk.MustQuery("select expression, masking_type from mysql.tidb_masking_policy where policy_name = 'p'").
		Check(testkit.Rows("MASK_FULL(`c`) MASK_FULL"))

	tk.MustExec("alter table t modify masking policy p set restrict on (insert_into_select, delete_select)")
	tk.MustQuery("select restrict_on from mysql.tidb_masking_policy where policy_name = 'p'").
		Check(testkit.Rows("INSERT_INTO_SELECT,DELETE_SELECT"))

	tk.MustExec("alter table t modify masking policy p set restrict on none")
	tk.MustQuery("select restrict_on from mysql.tidb_masking_policy where policy_name = 'p'").
		Check(testkit.Rows("NONE"))
}

func TestMaskingPolicyCurrentIdentityOperators(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (c char(120))")

	tk.MustExec(`create masking policy p on t(c) as
		case when current_user() != 'root@%' then mask_full(c) else c end enable`)
	tk.MustQuery("select expression like '%CURRENT_USER()%' from mysql.tidb_masking_policy where policy_name = 'p'").
		Check(testkit.Rows("1"))

	tk.MustExec(`alter table t modify masking policy p set expression =
		case when current_role() = 'NONE' then c else mask_full(c) end`)
	tk.MustQuery("select expression like '%CURRENT_ROLE()%' from mysql.tidb_masking_policy where policy_name = 'p'").
		Check(testkit.Rows("1"))
}

func TestMaskingPolicyCTEScenarios(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t_cte_src, t_cte_join, t_cte_dst")
	tk.MustExec("create table t_cte_src(id int primary key, c varchar(20))")
	tk.MustExec("create table t_cte_join(id int primary key, name varchar(20))")
	tk.MustExec("create table t_cte_dst(c varchar(20))")
	tk.MustExec("insert into t_cte_src values (1, 'secret'), (2, 'public')")
	tk.MustExec("insert into t_cte_join values (1, 'alice'), (2, 'bob')")
	tk.MustExec("create masking policy p_cte on t_cte_src(c) as mask_full(c) restrict on (insert_into_select) enable")

	tk.MustQuery("with cte as (select c from t_cte_src) select c from cte order by c").Check(testkit.Rows("XXXXXX", "XXXXXX"))
	tk.MustQuery("with cte as (select c from t_cte_src) select count(*) from cte where c = 'secret'").Check(testkit.Rows("1"))
	tk.MustQuery("with cte as (select id, c from t_cte_src) select j.name, cte.c from t_cte_join j join cte on j.id = cte.id order by j.id").
		Check(testkit.Rows("alice XXXXXX", "bob XXXXXX"))
	tk.MustQuery("with cte1 as (select c from t_cte_src), cte2 as (select c from cte1) select count(*) from cte2 where c = 'secret'").
		Check(testkit.Rows("1"))
	tk.MustQuery("with cte as (select c from t_cte_src) select count(*) from (select c from cte group by c) g").
		Check(testkit.Rows("2"))

	tk.MustGetErrCode("insert into t_cte_dst with cte as (select c from t_cte_src) select c from cte", errno.ErrAccessDeniedToMaskedColumn)
}

func TestMaskingPolicyCreateOrReplaceCoverage(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t_or_replace")
	tk.MustExec("create table t_or_replace(id int primary key, c1 varchar(20), c2 varchar(20))")
	tk.MustExec("insert into t_or_replace values (1, 'alpha', 'A1'), (2, 'bravo', 'B2')")

	// OR REPLACE should create policy when policy does not exist.
	tk.MustExec("create or replace masking policy p_or_replace on t_or_replace(c1) as c1 enable")
	tk.MustQuery("select policy_name, column_name, expression, status, restrict_on from mysql.tidb_masking_policy where policy_name='p_or_replace'").
		Check(testkit.Rows("p_or_replace c1 `c1` ENABLED NONE"))

	// OR REPLACE and IF NOT EXISTS are mutually exclusive.
	tk.MustGetErrCode(
		"create or replace masking policy if not exists p_or_replace on t_or_replace(c1) as c1 enable",
		errno.ErrParse,
	)

	// OR REPLACE can update status.
	tk.MustExec("create or replace masking policy p_or_replace on t_or_replace(c1) as c1 disable")
	tk.MustQuery("select expression, status from mysql.tidb_masking_policy where policy_name='p_or_replace'").
		Check(testkit.Rows("`c1` DISABLED"))

	// OR REPLACE can update RESTRICT ON.
	tk.MustExec("create or replace masking policy p_or_replace on t_or_replace(c1) as c1 restrict on (insert_into_select) enable")
	tk.MustQuery("select status, restrict_on from mysql.tidb_masking_policy where policy_name='p_or_replace'").
		Check(testkit.Rows("ENABLED INSERT_INTO_SELECT"))

	// OR REPLACE with the same policy name on a different column should fail.
	tk.MustGetErrCode("create or replace masking policy p_or_replace on t_or_replace(c2) as c2 enable", errno.ErrMaskingPolicyExists)

	// OR REPLACE should update updated_at and keep created_at unchanged.
	tk.MustExec("do sleep(0.01)")
	tk.MustExec("create or replace masking policy p_or_replace on t_or_replace(c1) as mask_full(c1) enable")
	tk.MustQuery("select timestampdiff(microsecond, created_at, updated_at) > 0 from mysql.tidb_masking_policy where policy_name='p_or_replace'").
		Check(testkit.Rows("1"))

	// OR REPLACE works for DISABLED -> ENABLED transition.
	tk.MustExec("create or replace masking policy p_or_replace on t_or_replace(c1) as mask_full(c1) disable")
	tk.MustQuery("select c1 from t_or_replace order by id").Check(testkit.Rows("alpha", "bravo"))
	tk.MustExec("create or replace masking policy p_or_replace on t_or_replace(c1) as mask_full(c1) enable")
	tk.MustQuery("select c1 from t_or_replace order by id").Check(testkit.Rows("XXXXX", "XXXXX"))
}

func TestMaskingPolicyCascadeCleanupOnDrop(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec("drop table if exists t_drop_col, t_drop_tbl")

	tk.MustExec("create table t_drop_col(id int primary key, c varchar(20))")
	tk.MustExec("create masking policy p_drop_col on t_drop_col(c) as c enable")
	tk.MustExec("alter table t_drop_col drop column c")
	tk.MustQuery("select count(*) from mysql.tidb_masking_policy where policy_name = 'p_drop_col'").
		Check(testkit.Rows("0"))

	tk.MustExec("create table t_drop_tbl(c varchar(20))")
	tk.MustExec("create masking policy p_drop_tbl on t_drop_tbl(c) as c enable")
	tk.MustExec("drop table t_drop_tbl")
	tk.MustQuery("select count(*) from mysql.tidb_masking_policy where policy_name = 'p_drop_tbl'").
		Check(testkit.Rows("0"))
}

func TestMaskingPolicyRenameColumnUpdatesPolicy(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t_rename_col")
	tk.MustExec("create table t_rename_col(id int primary key, c varchar(20))")
	tk.MustExec("insert into t_rename_col values (1, 'delta')")
	tk.MustExec("create masking policy p_rename_col on t_rename_col(c) as mask_full(c) enable")

	tk.MustExec("alter table t_rename_col rename column c to c_new")
	tk.MustQuery("select column_name, expression from mysql.tidb_masking_policy where policy_name = 'p_rename_col'").
		Check(testkit.Rows("c_new MASK_FULL(`c_new`)"))
	tk.MustQuery("select c_new from t_rename_col").Check(testkit.Rows("XXXXX"))

	for _, alter := range []string{
		"rename column c to c_new",
		"change column c c_new varchar(20) not null default 'redacted'",
	} {
		for _, tc := range []struct {
			name, expr, rewritten, result string
		}{
			{"column", "c", "`c_new`", "secret"},
			{"nested_column", "concat(c, '-', c)", "CONCAT(`c_new`, _UTF8MB4'-', `c_new`)", "secret-secret"},
		} {
			for _, status := range []string{"enable", "disable"} {
				t.Run(alter+"/"+tc.name+"/"+status, func(t *testing.T) {
					store := testkit.CreateMockStore(t)
					tk := testkit.NewTestKit(t, store)
					tk.MustExec("use test")
					tk.MustExec("create table t(c varchar(20) not null default 'redacted')")
					tk.MustExec("insert into t values ('secret')")
					tk.MustExec("create masking policy p on t(c) as " + tc.expr + " " + status)
					result, savedStatus := tc.result, "ENABLED"
					if status == "disable" {
						result, savedStatus = "secret", "DISABLED"
					}
					tk.MustQuery("select c from t").Check(testkit.Rows(result))

					tk.MustExec("alter table t " + alter)
					tk.MustQuery("select column_name, expression, status from mysql.tidb_masking_policy where policy_name = 'p'").
						Check(testkit.Rows("c_new " + tc.rewritten + " " + savedStatus))
					tk.MustQuery("select c_new from t").Check(testkit.Rows(result))
					tk.MustQuery("select * from t").Check(testkit.Rows(result))
					if status == "disable" {
						tk.MustExec("alter table t enable masking policy p")
						tk.MustQuery("select c_new from t").Check(testkit.Rows(tc.result))
					}
				})
			}
		}
	}
}

func TestMaskingPolicyModifyColumnGuard(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t_guard")
	tk.MustExec("create table t_guard(c varchar(20), d datetime(3))")
	tk.MustExec("create masking policy p_guard_c on t_guard(c) as c enable")
	tk.MustExec("create masking policy p_guard_d on t_guard(d) as d enable")

	tk.MustGetErrCode("alter table t_guard modify column c varchar(64)", errno.ErrUnsupportedDDLOperation)
	tk.MustGetErrCode("alter table t_guard modify column d datetime(6)", errno.ErrUnsupportedDDLOperation)
	tk.MustQuery("show create table t_guard").Check(testkit.Rows(
		"t_guard CREATE TABLE `t_guard` (\n" +
			"  `c` varchar(20) DEFAULT NULL /* MASKING POLICY `p_guard_c` ENABLED */,\n" +
			"  `d` datetime(3) DEFAULT NULL /* MASKING POLICY `p_guard_d` ENABLED */\n" +
			") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin",
	))

	t.Run("charset_collation_matrix", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table t_indexed_charset(c varchar(20), key idx(c)) charset utf8 collate utf8_bin")
		tk.MustExec("insert into t_indexed_charset values ('secret')")
		tk.MustExec("create masking policy p_indexed_charset on t_indexed_charset(c) as mask_full(c collate utf8_bin)")
		const modifyCharset = "modify column c varchar(20) charset utf8mb4 collate utf8mb4_bin"
		tk.MustGetErrCode("alter table t_indexed_charset "+modifyCharset, errno.ErrUnsupportedDDLOperation)
		tk.MustQuery("select character_set_name, collation_name from information_schema.columns where table_schema='test' and table_name='t_indexed_charset'").
			Check(testkit.Rows("utf8 utf8_bin"))
		tk.MustQuery("select c from t_indexed_charset").Check(testkit.Rows("XXXXXX"))
		tk.MustExec("admin check table t_indexed_charset")

		tk.MustExec("create table t_charset(id int primary key, c varchar(20), key idx(id)) charset utf8 collate utf8_bin")
		tk.MustExec("insert into t_charset values (1, 'secret')")
		tk.MustExec("create masking policy p_charset on t_charset(c) as mask_full(c)")
		checkRejected := func(want string, clauses ...string) {
			t.Helper()
			definition := tk.MustQuery("show create table t_charset").Rows()
			const policySQL = "select table_id, column_id, column_name, expression, status from mysql.tidb_masking_policy where policy_name='p_charset'"
			policy := tk.MustQuery(policySQL).Rows()
			for _, clause := range clauses {
				require.ErrorContains(t, tk.ExecToErr("alter table t_charset "+clause), "masked column", clause)
				tk.MustQuery("show create table t_charset").Check(definition)
				tk.MustQuery(policySQL).Check(policy)
				tk.MustQuery("select c from t_charset").Check(testkit.Rows(want))
				tk.MustExec("admin check table t_charset")
			}
		}
		const changeCollation = "change column c renamed varchar(20) collate utf8_general_ci"
		const convertCharset = "convert to charset utf8mb4 collate utf8mb4_bin"
		checkRejected("XXXXXX",
			modifyCharset,
			"change column c renamed varchar(20) charset utf8mb4 collate utf8mb4_bin",
			"modify column c varchar(20) collate utf8_general_ci",
			changeCollation,
			convertCharset,
			"convert to charset utf8 collate utf8_general_ci",
			"modify column c varchar(20) charset utf8mb4, add column d int",
			"add column d int, convert to charset utf8mb4",
			"convert to charset utf8mb4, modify column c varchar(20) charset utf8 collate utf8_bin",
			"modify column c varchar(20) charset utf8mb4, convert to charset utf8 collate utf8_bin",
			"convert to charset utf8mb4, default charset utf8 collate utf8_bin",
			"convert to charset utf8mb4, convert to charset utf8 collate utf8_bin",
		)
		tk.MustExec("alter table t_charset disable masking policy p_charset")
		checkRejected("secret", modifyCharset, changeCollation, convertCharset)
		tk.MustExec("alter table t_charset drop masking policy p_charset")
		tk.MustQuery("select c from t_charset").Check(testkit.Rows("secret"))
		tk.MustExec("alter table t_charset " + convertCharset)
		tk.MustExec("admin check table t_charset")
	})

	t.Run("charset_allowed_changes", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table t_allowed(c varchar(20), d int) charset utf8 collate utf8_bin")
		tk.MustExec("insert into t_allowed values ('secret', 1)")
		tk.MustExec("create masking policy p_allowed on t_allowed(c) as mask_full(c)")
		tk.MustExec("alter table t_allowed change column c renamed varchar(20) charset utf8 collate utf8_bin")
		tk.MustQuery("select renamed from t_allowed").Check(testkit.Rows("XXXXXX"))
		tk.MustExec("alter table t_allowed rename column renamed to c")
		for _, sql := range []string{
			"alter table t_allowed modify column c varchar(20)",
			"alter table t_allowed modify column c varchar(20) charset uTf8 collate UTF8_BIN",
			"alter table t_allowed convert to charset utf8 collate utf8_bin",
			"alter table t_allowed convert to charset utf8 collate utf8_bin, add column f int",
			"alter table t_allowed modify column c varchar(20) charset utf8, add column e int",
			"alter table t_allowed convert to charset utf8 collate utf8_bin, default charset utf8mb4 collate utf8mb4_bin",
			"alter table t_allowed default charset utf8mb4 collate utf8mb4_bin",
			"alter table t_allowed default collate utf8mb4_general_ci",
		} {
			tk.MustExec(sql)
			tk.MustQuery("select character_set_name, collation_name from information_schema.columns where table_schema='test' and table_name='t_allowed' and column_name='c'").
				Check(testkit.Rows("utf8 utf8_bin"))
			tk.MustQuery("select c from t_allowed").Check(testkit.Rows("XXXXXX"))
		}
		// A matching table default does not make a column conversion a no-op.
		tk.MustGetErrCode("alter table t_allowed convert to charset utf8mb4 collate utf8mb4_general_ci", errno.ErrUnsupportedDDLOperation)
		tk.MustExec("alter table t_allowed disable masking policy p_allowed")
		tk.MustGetErrCode("alter table t_allowed convert to charset utf8mb4 collate utf8mb4_bin", errno.ErrUnsupportedDDLOperation)
		tk.MustExec("alter table t_allowed drop masking policy p_allowed")
		tk.MustExec("alter table t_allowed modify column c varchar(20) charset utf8mb4 collate utf8mb4_bin")
		tk.MustExec("alter table t_allowed convert to charset utf8mb4 collate utf8mb4_bin")
		tk.MustQuery("select c from t_allowed").Check(testkit.Rows("secret"))

		// CONVERT changes only the unprotected character column d. Numeric and
		// binary protected columns, and c's matching attributes, stay unchanged.
		tk.MustExec("create table t_partial(n int, c varchar(20), d varchar(20) charset utf8, b varbinary(20)) charset utf8mb4 collate utf8mb4_bin")
		tk.MustExec("insert into t_partial values (1, 'secret', 'public', 'binary')")
		tk.MustExec("create masking policy p_partial_c on t_partial(c) as mask_full(c)")
		tk.MustExec("create masking policy p_partial_n on t_partial(n) as n")
		tk.MustExec("create masking policy p_partial_b on t_partial(b) as mask_full(b)")
		tk.MustExec("alter table t_partial convert to charset utf8mb4 collate utf8mb4_bin")
		tk.MustQuery("select n, c, d, b from t_partial").Check(testkit.Rows("1 XXXXXX public XXXXXX"))
		tk.MustQuery("select character_set_name, collation_name from information_schema.columns where table_schema='test' and table_name='t_partial' and column_name='d'").
			Check(testkit.Rows("utf8mb4 utf8mb4_bin"))
		tk.MustExec("alter table t_partial drop column c, convert to charset utf8mb4 collate utf8mb4_bin")
		tk.MustQuery("select count(*) from mysql.tidb_masking_policy where policy_name='p_partial_c'").Check(testkit.Rows("0"))
		tk.MustExec("admin check table t_partial")
	})

	t.Run("charset_no_affected_columns", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table t_numeric_charset(n int) charset utf8mb4 collate utf8mb4_bin")
		tk.MustExec("create table t_same_charset(c varchar(20) collate utf8mb4_general_ci) charset utf8mb4 collate utf8mb4_bin")

		tk.MustExec("set @saved_ddl_error_count_limit = @@global.tidb_ddl_error_count_limit")
		defer tk.MustExec("set global tidb_ddl_error_count_limit = @saved_ddl_error_count_limit")
		tk.MustExec("set global tidb_ddl_error_count_limit = 0")
		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockMissingMaskingPolicySysTable", "return(true)")

		for _, table := range []string{"t_numeric_charset", "t_same_charset"} {
			tk.MustExec("alter table " + table + " convert to charset utf8mb4 collate utf8mb4_general_ci")
			tk.MustQuery("select table_collation from information_schema.tables where table_schema='test' and table_name='" + table + "'").
				Check(testkit.Rows("utf8mb4_general_ci"))
		}
	})

	t.Run("charset_owner_check", func(t *testing.T) {
		for _, tc := range []struct{ name, sql, hook, state, want string }{
			{"modify_charset", "modify column c varchar(20) charset utf8mb4 collate utf8mb4_bin", "beforeSubmitModifyColumnJob", "enable", "XXXXXX"},
			{"change_collation", "change column c renamed varchar(20) collate utf8_general_ci", "beforeSubmitModifyColumnJob", "disable", "secret"},
			{"convert_charset", "convert to charset utf8mb4 collate utf8mb4_bin", "beforeSubmitModifyTableCharsetAndCollateJob", "disable", "secret"},
			{"convert_collation", "convert to charset utf8 collate utf8_general_ci", "beforeSubmitModifyTableCharsetAndCollateJob", "enable", "XXXXXX"},
			{"convert_charset_multi", "add column d int, convert to charset utf8mb4 collate utf8mb4_bin", "beforeSubmitModifyTableCharsetAndCollateJob", "enable", "XXXXXX"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				store := testkit.CreateMockStore(t)
				tk := testkit.NewTestKit(t, store)
				tk.MustExec("use test")
				tk.MustExec("create table t_charset_owner(id int primary key, c varchar(20), key idx(id)) charset utf8 collate utf8_bin")
				tk.MustExec("insert into t_charset_owner values (1, 'secret')")
				other := testkit.NewTestKit(t, store)
				other.MustExec("use test")
				prepared, release := make(chan struct{}), make(chan struct{})
				var releaseOnce sync.Once
				resume := func() { releaseOnce.Do(func() { close(release) }) }
				t.Cleanup(resume)
				testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/"+tc.hook, func() { close(prepared); <-release })
				done := make(chan error, 1)
				go func() { done <- other.ExecToErr("alter table t_charset_owner " + tc.sql) }()
				select {
				case <-prepared:
				case err := <-done:
					t.Fatalf("DDL finished before the submission hook: %v", err)
				case <-time.After(10 * time.Second):
					t.Fatal("DDL did not reach the submission hook")
				}
				// Admission saw no policy; only the owner's current-metadata
				// check can reject this job after the policy is created.
				tk.MustExec("create masking policy p_charset_owner on t_charset_owner(c) as mask_full(c) " + tc.state)
				definition := tk.MustQuery("show create table t_charset_owner").Rows()
				policySQL := "select table_id, column_id, column_name, expression, status from mysql.tidb_masking_policy where policy_name='p_charset_owner'"
				policy := tk.MustQuery(policySQL).Rows()
				resume()
				require.ErrorContains(t, <-done, "masked column")
				tk.MustQuery("show create table t_charset_owner").Check(definition)
				tk.MustQuery(policySQL).Check(policy)
				tk.MustQuery("select c from t_charset_owner").Check(testkit.Rows(tc.want))
				tk.MustExec("admin check table t_charset_owner")
				tk.MustExec("alter table t_charset_owner drop masking policy p_charset_owner")
				tk.MustQuery("select c from t_charset_owner").Check(testkit.Rows("secret"))
			})
		}
	})

	t.Run("charset_drop_in_progress", func(t *testing.T) {
		for _, state := range []string{"enable", "disable"} {
			t.Run(state, func(t *testing.T) {
				store, dom := testkit.CreateMockStoreAndDomain(t)
				tk := testkit.NewTestKit(t, store)
				tk.MustExec("use test")
				tk.MustExec("create table t_drop_charset(c varchar(20), d varchar(20), key idx(d)) charset utf8 collate utf8_bin")
				tk.MustExec("insert into t_drop_charset values ('secret', 'public')")
				tk.MustExec("create masking policy p_drop_charset on t_drop_charset(c) as mask_full(c) " + state)
				dropTK, convertTK := testkit.NewTestKit(t, store), testkit.NewTestKit(t, store)
				dropTK.MustExec("use test")
				convertTK.MustExec("use test")
				paused, release, admitted := make(chan struct{}), make(chan struct{}), make(chan struct{})
				var pauseOnce, releaseOnce sync.Once
				resume := func() { releaseOnce.Do(func() { close(release) }) }
				defer resume()
				testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/onDropColumnStateWriteOnly", func() {
					pauseOnce.Do(func() { close(paused); <-release })
				})
				testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeSubmitModifyTableCharsetAndCollateJob", func() { close(admitted) })
				dropDone, convertDone := make(chan error, 1), make(chan error, 1)
				go func() { dropDone <- dropTK.ExecToErr("alter table t_drop_charset drop column c") }()
				select {
				case <-paused:
				case err := <-dropDone:
					t.Fatalf("DROP finished before the write-only hook: %v", err)
				case <-time.After(10 * time.Second):
					t.Fatal("DROP did not reach write-only")
				}
				tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_drop_charset"))
				require.NoError(t, err)
				require.Equal(t, model.StateWriteOnly, model.FindColumnInfo(tbl.Meta().Columns, "c").State)
				tk.MustQuery("select count(*) from mysql.tidb_masking_policy where policy_name='p_drop_charset'").Check(testkit.Rows("1"))
				go func() {
					convertDone <- convertTK.ExecToErr("alter table t_drop_charset convert to charset utf8mb4 collate utf8mb4_bin")
				}()
				var convertErr error
				select {
				case <-admitted:
					resume()
					convertErr = <-convertDone
				case convertErr = <-convertDone:
					resume()
				case <-time.After(10 * time.Second):
					resume()
					t.Fatal("CONVERT neither reached submission nor returned")
				}
				require.NoError(t, <-dropDone)
				require.NoError(t, convertErr)
				tk.MustQuery("select d from t_drop_charset").Check(testkit.Rows("public"))
				tk.MustQuery("select column_name, character_set_name, collation_name from information_schema.columns where table_schema='test' and table_name='t_drop_charset'").
					Check(testkit.Rows("d utf8mb4 utf8mb4_bin"))
				tk.MustQuery("select count(*) from mysql.tidb_masking_policy where policy_name='p_drop_charset'").Check(testkit.Rows("0"))
				tk.MustExec("admin check table t_drop_charset")
			})
		}
	})

	t.Run("charset_drop_convert", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table t_drop_convert(c varchar(20), d varchar(20), key idx_c(c), key idx_d(d)) charset utf8 collate utf8_bin")
		tk.MustExec("insert into t_drop_convert values ('secret', 'public')")
		tk.MustExec("create masking policy p_drop_convert on t_drop_convert(c) as mask_full(c)")
		definition := tk.MustQuery("show create table t_drop_convert").Rows()
		const policySQL = "select policy_name, table_id, column_id, column_name, status from mysql.tidb_masking_policy where db_name='test' and table_name='t_drop_convert' order by policy_name"
		bindings := tk.MustQuery(policySQL).Rows()
		for _, sql := range []string{
			"alter table t_drop_convert convert to charset utf8mb4 collate utf8mb4_bin, drop column c",
			"alter table t_drop_convert rename column c to renamed, convert to charset utf8mb4",
			"alter table t_drop_convert drop column d, convert to charset utf8mb4",
		} {
			require.ErrorContains(t, tk.ExecToErr(sql), "masked column")
			tk.MustQuery("show create table t_drop_convert").Check(definition)
			tk.MustQuery(policySQL).Check(bindings)
		}

		tk.MustExec("create masking policy p_drop_remaining on t_drop_convert(d) as mask_full(d) disable")
		definition = tk.MustQuery("show create table t_drop_convert").Rows()
		bindings = tk.MustQuery(policySQL).Rows()
		const dropThenConvert = "alter table t_drop_convert drop column c, convert to charset utf8mb4 collate utf8mb4_bin"
		var stagedDrop, rejectedConvert atomic.Bool
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeBatchedMultiSchemaParentJobUpdate", func(parent, sub *model.Job) {
			if parent.Query != dropThenConvert {
				return
			}
			if sub.Type == model.ActionDropColumn && sub.SchemaState == model.StateWriteOnly {
				stagedDrop.Store(true)
			}
			if sub.Type == model.ActionModifyTableCharsetAndCollate && sub.IsCancelled() {
				rejectedConvert.Store(true)
			}
		})
		require.ErrorContains(t, tk.ExecToErr(dropThenConvert), "masked column")
		require.True(t, stagedDrop.Load(), "DROP must reach WriteOnly within the publication transaction")
		require.True(t, rejectedConvert.Load(), "CONVERT must reject the remaining policy in that transaction")
		tk.MustQuery("show create table t_drop_convert").Check(definition)
		tk.MustQuery(policySQL).Check(bindings)
		tk.MustQuery("select c, d from t_drop_convert").Check(testkit.Rows("XXXXXX public"))
		tk.MustExec("admin check table t_drop_convert")

		tk.MustExec("alter table t_drop_convert drop masking policy p_drop_remaining")
		tk.MustExec(dropThenConvert)
		tk.MustQuery("select d from t_drop_convert").Check(testkit.Rows("public"))
		tk.MustQuery("select column_name, character_set_name, collation_name from information_schema.columns where table_schema='test' and table_name='t_drop_convert'").
			Check(testkit.Rows("d utf8mb4 utf8mb4_bin"))
		tk.MustQuery(policySQL).Check(testkit.Rows())
		tk.MustExec("admin check table t_drop_convert")
	})

	t.Run("charset_legacy_metadata", func(t *testing.T) {
		for _, tc := range []struct{ name, clause, column string }{
			{"rename", "rename column c to renamed", "renamed"},
			{"convert", "convert to charset utf8mb4 collate utf8mb4_bin", "c"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				store, dom := testkit.CreateMockStoreAndDomain(t)
				tk := testkit.NewTestKit(t, store)
				tk.MustExec("use test")
				tk.MustExec("create table t_legacy_charset(c varchar(20), d varchar(20) charset utf8) charset utf8mb4 collate utf8mb4_bin")
				tk.MustExec("insert into t_legacy_charset values ('secret', 'public')")
				is := dom.InfoSchema()
				db, ok := is.SchemaByName(ast.NewCIStr("test"))
				require.True(t, ok)
				tbl, err := is.TableByName(context.Background(), db.Name, ast.NewCIStr("t_legacy_charset"))
				require.NoError(t, err)
				legacy := tbl.Meta().Clone()
				legacy.Version = model.TableInfoVersion2
				model.FindColumnInfo(legacy.Columns, "c").SetCollate("UTF8MB4_BIN")
				// Persist a supported old table representation, then reload it
				// without an intervening DDL that rewrites its column metadata.
				txn, err := store.Begin()
				require.NoError(t, err)
				defer func() { _ = txn.Rollback() }()
				mut := meta.NewMutator(txn)
				require.NoError(t, mut.UpdateTable(db.ID, legacy))
				version, err := mut.GenSchemaVersion()
				require.NoError(t, err)
				require.NoError(t, mut.SetSchemaDiff(&model.SchemaDiff{Version: version, Type: model.ActionModifyTableCharsetAndCollate, SchemaID: db.ID, TableID: legacy.ID}))
				require.NoError(t, txn.Commit(context.Background()))
				require.NoError(t, dom.Reload())
				tbl, err = dom.InfoSchema().TableByName(context.Background(), db.Name, legacy.Name)
				require.NoError(t, err)
				require.Equal(t, "utf8mb4_bin", model.FindColumnInfo(tbl.Meta().Columns, "c").GetCollate())
				tk.MustExec("create masking policy p_legacy_charset on t_legacy_charset(c) as mask_full(c)")
				checkTxn, err := store.Begin()
				require.NoError(t, err)
				stored, err := meta.NewReader(checkTxn).GetTable(db.ID, legacy.ID)
				require.NoError(t, err)
				require.Equal(t, "UTF8MB4_BIN", model.FindColumnInfo(stored.Columns, "c").GetCollate())
				require.NoError(t, checkTxn.Rollback())
				tk.MustGetErrCode("alter table t_legacy_charset modify column c varchar(20) collate utf8mb4_general_ci", errno.ErrUnsupportedDDLOperation)
				tk.MustExec("alter table t_legacy_charset " + tc.clause)
				tk.MustQuery("select " + tc.column + ", d from t_legacy_charset").Check(testkit.Rows("XXXXXX public"))
				tk.MustQuery("select column_name from mysql.tidb_masking_policy where policy_name='p_legacy_charset'").Check(testkit.Rows(tc.column))
				tk.MustExec("admin check table t_legacy_charset")
			})
		}
	})
}

func TestMaskingPolicyDatabaseScopedUniqueness(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop database if exists db1")
	tk.MustExec("drop database if exists db2")
	tk.MustExec("create database db1")
	tk.MustExec("create database db2")

	// Create table in db1
	tk.MustExec("use db1")
	tk.MustExec("drop table if exists t1")
	tk.MustExec("create table t1(c varchar(20))")
	tk.MustExec("create table t2(c varchar(20))")

	// Same policy name in different tables in same database should succeed
	tk.MustExec("create masking policy simple_mask on t1(c) as c enable")
	tk.MustExec("create masking policy simple_mask on t2(c) as c enable")

	// Same policy name in same table should fail
	tk.MustGetErrCode("create masking policy simple_mask on t1(c) as c enable", errno.ErrMaskingPolicyExists)

	// Different database - should also succeed since it's different table
	tk.MustExec("use db2")
	tk.MustExec("drop table if exists t3")
	tk.MustExec("create table t3(c varchar(20))")
	tk.MustExec("create masking policy simple_mask on t3(c) as c enable")
}

func TestMaskingPolicySameNameNoOverwrite(t *testing.T) {
	// This test verifies the critical bug fix: policy names are only unique per table, not globally.
	// Different tables can have policies with the same name, and they should not overwrite each other.
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t1, t2")

	// Create two tables
	tk.MustExec("create table t1(id int primary key, c varchar(20))")
	tk.MustExec("create table t2(id int primary key, c varchar(20))")
	tk.MustExec("insert into t1 values (1, 'secret1')")
	tk.MustExec("insert into t2 values (1, 'secret2')")

	// Create policies with the same name "p" on different tables with different expressions
	tk.MustExec("create masking policy p on t1(c) as mask_full(c) enable")
	tk.MustExec("create masking policy p on t2(c) as mask_partial(c, 0, 0, '#') enable")

	// Verify both policies are stored and work correctly (no overwrite)
	// t1 should use 'X' for masking
	tk.MustQuery("select c from t1").Check(testkit.Rows("XXXXXXX"))
	// t2 should use '#' for masking (not overwritten by t1's policy)
	tk.MustQuery("select c from t2").Check(testkit.Rows("#######"))

	// Verify both policies exist in system table
	tk.MustQuery("select count(*) from mysql.tidb_masking_policy where policy_name = 'p'").
		Check(testkit.Rows("2"))
}

func TestMaskingPolicyDropImmediateQuery(t *testing.T) {
	// This test verifies that after dropping a policy, the InfoSchema is immediately updated
	// and subsequent queries see the original values (not masked).
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")

	// Create table with masking policy
	tk.MustExec("create table t(id int primary key, c varchar(20))")
	tk.MustExec("insert into t values (1, 'secret')")
	tk.MustExec("create masking policy p on t(c) as mask_full(c) enable")

	// Verify masking is active
	tk.MustQuery("select c from t").Check(testkit.Rows("XXXXXX"))

	// Drop the policy
	tk.MustExec("alter table t drop masking policy p")

	// Immediately query - should see original value, not masked
	// This verifies refreshMaskingPoliciesForTableIDs works correctly
	tk.MustQuery("select c from t").Check(testkit.Rows("secret"))

	// Verify policy is removed from system table
	tk.MustQuery("select count(*) from mysql.tidb_masking_policy where policy_name = 'p'").
		Check(testkit.Rows("0"))
}

func TestMaskingPolicyAlterDropByTableWithSameName(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t1, t2")

	tk.MustExec("create table t1(id int primary key, c varchar(20))")
	tk.MustExec("create table t2(id int primary key, c varchar(20))")
	tk.MustExec("insert into t1 values (1, 'secret1')")
	tk.MustExec("insert into t2 values (1, 'secret2')")

	tk.MustExec("create masking policy p on t1(c) as mask_full(c) enable")
	tk.MustExec("create masking policy p on t2(c) as mask_partial(c, 0, 0, '#') enable")

	tk.MustExec("alter table t2 modify masking policy p set expression = mask_partial(c, 0, 0, '$')")
	tk.MustQuery("select c from t1").Check(testkit.Rows("XXXXXXX"))
	tk.MustQuery("select c from t2").Check(testkit.Rows("$$$$$$$"))

	tk.MustExec("alter table t1 drop masking policy p")
	tk.MustQuery("select c from t1").Check(testkit.Rows("secret1"))
	tk.MustQuery("select c from t2").Check(testkit.Rows("$$$$$$$"))
}

func TestMaskingPolicyRenameTable(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists old_table, new_table")

	// Create table and masking policy
	tk.MustExec("create table old_table(id int primary key, c varchar(100))")
	tk.MustExec("insert into old_table values (1, 'secret')")
	tk.MustExec("create masking policy p on old_table(c) as mask_full(c) enable")

	// Verify masking works before rename
	tk.MustQuery("select c from old_table").Check(testkit.Rows("XXXXXX"))
	tk.MustQuery("select db_name, table_name from mysql.tidb_masking_policy where policy_name = 'p'").
		Check(testkit.Rows("test old_table"))

	// Rename the table
	tk.MustExec("rename table old_table to new_table")

	// Verify policy metadata is updated in sys table
	tk.MustQuery("select db_name, table_name from mysql.tidb_masking_policy where policy_name = 'p'").
		Check(testkit.Rows("test new_table"))

	// Verify masking still works after rename
	tk.MustQuery("select c from new_table").Check(testkit.Rows("XXXXXX"))

	// Verify we can modify the policy after rename
	tk.MustExec("alter table new_table disable masking policy p")
	tk.MustQuery("select status from mysql.tidb_masking_policy where policy_name = 'p'").
		Check(testkit.Rows("DISABLED"))
	tk.MustQuery("select c from new_table").Check(testkit.Rows("secret"))

	tk.MustExec("alter table new_table enable masking policy p")
	tk.MustQuery("select status from mysql.tidb_masking_policy where policy_name = 'p'").
		Check(testkit.Rows("ENABLED"))
	tk.MustQuery("select c from new_table").Check(testkit.Rows("XXXXXX"))

	// Verify we can drop the policy after rename
	tk.MustExec("alter table new_table drop masking policy p")
	tk.MustQuery("select count(*) from mysql.tidb_masking_policy where policy_name = 'p'").
		Check(testkit.Rows("0"))
	tk.MustQuery("select c from new_table").Check(testkit.Rows("secret"))
}

func TestMaskingPolicyRenameTableCrossDatabase(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("drop database if exists db1")
	tk.MustExec("drop database if exists db2")

	// Create databases and table
	tk.MustExec("create database db1")
	tk.MustExec("create database db2")
	tk.MustExec("create table db1.t(id int primary key, c varchar(100))")
	tk.MustExec("insert into db1.t values (1, 'secret')")
	tk.MustExec("create masking policy p on db1.t(c) as mask_full(c) enable")

	// Verify masking works before rename
	tk.MustQuery("select c from db1.t").Check(testkit.Rows("XXXXXX"))
	tk.MustQuery("select db_name, table_name from mysql.tidb_masking_policy where policy_name = 'p'").
		Check(testkit.Rows("db1 t"))

	// Rename the table across databases
	tk.MustExec("rename table db1.t to db2.t")

	// Verify policy metadata is updated in sys table
	tk.MustQuery("select db_name, table_name from mysql.tidb_masking_policy where policy_name = 'p'").
		Check(testkit.Rows("db2 t"))

	// Verify masking still works after rename
	tk.MustQuery("select c from db2.t").Check(testkit.Rows("XXXXXX"))

	// Verify we can modify the policy after rename
	tk.MustExec("alter table db2.t disable masking policy p")
	tk.MustQuery("select status from mysql.tidb_masking_policy where policy_name = 'p'").
		Check(testkit.Rows("DISABLED"))
	tk.MustQuery("select c from db2.t").Check(testkit.Rows("secret"))

	tk.MustExec("alter table db2.t enable masking policy p")
	tk.MustQuery("select c from db2.t").Check(testkit.Rows("XXXXXX"))
}

func TestMaskingPolicyRenameTableNoPolicy(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists old_table, new_table")

	// Create table without masking policy
	tk.MustExec("create table old_table(id int primary key, c varchar(100))")
	tk.MustExec("insert into old_table values (1, 'secret')")

	// Rename the table (no policy to update)
	tk.MustExec("rename table old_table to new_table")

	// Verify no error and table works
	tk.MustQuery("select c from new_table").Check(testkit.Rows("secret"))
	tk.MustQuery("select count(*) from mysql.tidb_masking_policy").
		Check(testkit.Rows("0"))
}

func TestMaskingPolicyFailClosed(t *testing.T) {
	// Test that invalid masking policy expressions are rejected during creation (fail-closed)
	// and that queries fail when expression parsing errors occur instead of returning raw values
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(id int primary key, c varchar(20))")

	// Test 1: Creating policy with unknown function should fail
	_, err := tk.Exec("create masking policy p_invalid on t(c) as unknown_function(c)")
	if err == nil {
		t.Fatal("Expected error when creating masking policy with unknown function, got nil")
	}

	// Test 2: PointGet should fail with error if masking expression cannot be built
	// First, create a valid policy
	tk.MustExec("create masking policy p_valid on t(c) as mask_full(c) enable")
	tk.MustExec("insert into t values (1, 'secret')")

	// PointGet query with PK should return masked value
	tk.MustQuery("select c from t where id = 1").Check(testkit.Rows("XXXXXX"))
}

func TestMaskingPolicyMultilineName(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_multiline(c varchar(10), d varchar(10))")
	tk.MustExec("create masking policy p_single on t_multiline(c) as mask_full(c) enable")
	// The checker compares SHOW CREATE after stripping only policy annotations.
	tk.MustExec("create masking policy `p_multi\nline` on t_multiline(d) as mask_full(d) enable")
	ddl := tk.MustQuery("show create table t_multiline").Rows()[0][1]
	require.Contains(t, ddl, "/* MASKING POLICY `p_single` ENABLED */")
	require.Contains(t, ddl, "/* MASKING POLICY `p_multi\nline` ENABLED */")
	tk.MustExec("alter table t_multiline disable masking policy `p_multi\nline`")
	tk.MustExec("alter table t_multiline add column e int")
	tk.MustExec("alter table t_multiline drop masking policy `p_multi\nline`")
}

func TestMaskingPolicyIfNotExists(t *testing.T) {
	store := testkit.CreateMockStoreWithSchemaLease(t, 200*time.Millisecond)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create database test_db_state default charset utf8 default collate utf8_bin")
	tk.MustExec("use test_db_state")
	tk.MustExec("create table t_mask (c char(120))")

	dbChangeTestParallelExecSQL(t, store, "create masking policy if not exists p on t_mask(c) as c")

	tk.MustQuery("select count(*) from mysql.tidb_masking_policy where db_name = 'test_db_state' and table_name = 't_mask' and policy_name = 'p'").
		Check(testkit.Rows("1"))
}

func TestMaskingPolicyRenameColumn(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t_rename_col")
	tk.MustExec("create table t_rename_col(id int primary key, c varchar(20))")
	tk.MustExec("insert into t_rename_col values (1, 'delta')")
	tk.MustExec("create masking policy p_rename_col on t_rename_col(c) as c enable")

	// Verify policy exists before rename
	tk.MustQuery("select column_name, expression from mysql.tidb_masking_policy where policy_name = 'p_rename_col'").
		Check(testkit.Rows("c `c`"))

	// Rename column
	tk.MustExec("alter table t_rename_col rename column c to c_new")

	// Verify column_name and expression are updated in sys table
	tk.MustQuery("select column_name, expression from mysql.tidb_masking_policy where policy_name = 'p_rename_col'").
		Check(testkit.Rows("c_new `c_new`"))

		// Verify select still works
	tk.MustQuery("select c_new from t_rename_col").Check(testkit.Rows("delta"))
}

func TestMaskingPolicyModifyColumnRejectUnsupportedType(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t_mod")
	tk.MustExec("create table t_mod(id int primary key, c varchar(100))")
	tk.MustExec("create masking policy p on t_mod(c) as c enable")

	// MODIFY COLUMN to JSON (unsupported type) should be rejected.
	tk.MustGetErrCode("alter table t_mod modify column c json", errno.ErrUnsupportedDDLOperation)

	// CHANGE COLUMN to JSON should also be rejected.
	tk.MustGetErrCode("alter table t_mod change column c c2 json", errno.ErrUnsupportedDDLOperation)

	// Verify the policy is still intact.
	tk.MustQuery("select column_name, expression from mysql.tidb_masking_policy where policy_name = 'p'").
		Check(testkit.Rows("c `c`"))
}

func TestMaskingPolicyExpressionRejectsNonTargetColumn(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t_expr_dep")
	tk.MustExec("create table t_expr_dep(a varchar(100), b varchar(100))")

	// CREATE MASKING POLICY ... ON t(a) AS b must fail because expression references non-target column b.
	tk.MustGetErrCode("create masking policy p_expr_dep on t_expr_dep(a) as b", errno.ErrMaskingPolicyExprInvalidColumn)

	// Expression referencing both target and non-target columns must also fail.
	tk.MustGetErrCode("create masking policy p_expr_dep2 on t_expr_dep(a) as concat(a, b)", errno.ErrMaskingPolicyExprInvalidColumn)

	// Expression referencing only the target column must succeed.
	tk.MustExec("create masking policy p_valid on t_expr_dep(a) as a enable")
	tk.MustQuery("select expression from mysql.tidb_masking_policy where policy_name = 'p_valid'").
		Check(testkit.Rows("`a`"))

	// CREATE OR REPLACE with non-target column reference must also fail.
	tk.MustGetErrCode("create or replace masking policy p_valid on t_expr_dep(a) as b", errno.ErrMaskingPolicyExprInvalidColumn)

	// ALTER TABLE ... MODIFY MASKING POLICY with non-target column reference must fail.
	tk.MustGetErrCode("alter table t_expr_dep modify masking policy p_valid set expression = b", errno.ErrMaskingPolicyExprInvalidColumn)

	// ALTER TABLE ... MODIFY MASKING POLICY with target column reference must succeed.
	tk.MustExec("alter table t_expr_dep modify masking policy p_valid set expression = concat(a, '_masked')")
}

func TestMaskingPolicyTruncateKeepsPolicy(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t_trunc")
	tk.MustExec("create table t_trunc(id int primary key, c varchar(100))")
	tk.MustExec("insert into t_trunc values (1, 'secret')")
	tk.MustExec("create masking policy p_trunc on t_trunc(c) as mask_full(c) enable")

	// Verify policy exists before truncate
	tk.MustQuery("select count(*) from mysql.tidb_masking_policy where policy_name = 'p_trunc'").
		Check(testkit.Rows("1"))

	// Capture the table_id before truncate
	var oldTableID string
	rs := tk.MustQuery("select table_id from mysql.tidb_masking_policy where policy_name = 'p_trunc'")
	oldTableID = rs.Rows()[0][0].(string)

	// Warm the policy cache before the table ID changes.
	tk.MustQuery("select c from t_trunc").Check(testkit.Rows("XXXXXX"))
	tk.MustExec("truncate table t_trunc")
	tk.MustExec("insert into t_trunc values (2, 'secret')")
	tk.MustQuery("select c from t_trunc").Check(testkit.Rows("XXXXXX"))

	// Verify policy still exists after truncate
	tk.MustQuery("select count(*) from mysql.tidb_masking_policy where policy_name = 'p_trunc'").
		Check(testkit.Rows("1"))

	// Verify table_id was updated to a new table ID (different from old)
	rs = tk.MustQuery("select table_id from mysql.tidb_masking_policy where policy_name = 'p_trunc'")
	newTableID := rs.Rows()[0][0].(string)
	require.NotEqual(t, oldTableID, newTableID, "table_id should change after TRUNCATE TABLE")

	// Verify we can still operate on the policy after truncate
	tk.MustExec("alter table t_trunc disable masking policy p_trunc")
	tk.MustQuery("select status from mysql.tidb_masking_policy where policy_name = 'p_trunc'").
		Check(testkit.Rows("DISABLED"))

	tk.MustExec("alter table t_trunc enable masking policy p_trunc")
	tk.MustQuery("select status from mysql.tidb_masking_policy where policy_name = 'p_trunc'").
		Check(testkit.Rows("ENABLED"))

	// Verify we can drop the policy after truncate
	tk.MustExec("alter table t_trunc drop masking policy p_trunc")
	tk.MustQuery("select count(*) from mysql.tidb_masking_policy where policy_name = 'p_trunc'").
		Check(testkit.Rows("0"))
}

func TestMaskingPolicyDropDatabaseCleanup(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	// Create a separate database with tables and masking policies
	tk.MustExec("drop database if exists db_mask_cleanup")
	tk.MustExec("create database db_mask_cleanup")
	tk.MustExec("use db_mask_cleanup")
	tk.MustExec("create table t1(c varchar(100))")
	tk.MustExec("create table t2(c varchar(100))")
	tk.MustExec("create masking policy p1 on t1(c) as c enable")
	tk.MustExec("create masking policy p2 on t2(c) as c enable")

	// Verify policies exist
	tk.MustQuery("select count(*) from mysql.tidb_masking_policy where db_name = 'db_mask_cleanup'").
		Check(testkit.Rows("2"))

	// Drop the database
	tk.MustExec("drop database db_mask_cleanup")

	// Verify all policies for this database are cleaned up
	tk.MustQuery("select count(*) from mysql.tidb_masking_policy where db_name = 'db_mask_cleanup'").
		Check(testkit.Rows("0"))
}

func TestMaskingPolicyInvalidNameCharacters(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (c char(120))")

	// Test CREATE MASKING POLICY with invalid characters
	_, err := tk.Exec("create masking policy `p*` on t(c) as c")
	require.Error(t, err)
	require.Contains(t, err.Error(), "Cannot use character * or / in masking policy name")

	_, err = tk.Exec("create masking policy `p/x` on t(c) as c")
	require.Error(t, err)
	require.Contains(t, err.Error(), "Cannot use character * or / in masking policy name")

	_, err = tk.Exec("create masking policy `p*/x` on t(c) as c")
	require.Error(t, err)
	require.Contains(t, err.Error(), "Cannot use character * or / in masking policy name")

	_, err = tk.Exec("create masking policy `p*x/` on t(c) as c")
	require.Error(t, err)
	require.Contains(t, err.Error(), "Cannot use character * or / in masking policy name")

	// Test ALTER TABLE ... ADD MASKING POLICY with invalid characters
	_, err = tk.Exec("alter table t add masking policy `p*` on (c) as c")
	require.Error(t, err)
	require.Contains(t, err.Error(), "Cannot use character * or / in masking policy name")

	_, err = tk.Exec("alter table t add masking policy `p/x` on (c) as c")
	require.Error(t, err)
	require.Contains(t, err.Error(), "Cannot use character * or / in masking policy name")

	_, err = tk.Exec("alter table t add masking policy `p*/x` on (c) as c")
	require.Error(t, err)
	require.Contains(t, err.Error(), "Cannot use character * or / in masking policy name")

	_, err = tk.Exec("alter table t add masking policy `p*x/` on (c) as c")
	require.Error(t, err)
	require.Contains(t, err.Error(), "Cannot use character * or / in masking policy name")

	// Test that valid names still work
	tk.MustExec("create masking policy valid_name on t(c) as c")
	tk.MustExec("alter table t drop masking policy valid_name")

	tk.MustExec("alter table t add masking policy another_valid_name on (c) as c")
	tk.MustExec("alter table t drop masking policy another_valid_name")
}

func TestMaskingPolicyMaskNullOnNumeric(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t_numeric")
	tk.MustExec("create table t_numeric (id int primary key, salary decimal(10,2))")
	tk.MustExec("insert into t_numeric values (1, 85000.00)")

	tk.MustExec("create masking policy p_numeric on t_numeric(salary) as mask_null(salary) enable")
	tk.MustQuery("select salary is null from t_numeric where id = 1").Check(testkit.Rows("1"))
}

func TestMaskingPolicyDropCleanupRetries(t *testing.T) {
	for _, sql := range []string{"alter table t_cleanup drop column c", "drop table t_cleanup"} {
		t.Run(sql, func(t *testing.T) {
			store := testkit.CreateMockStore(t)
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("create table t_cleanup(id int, c varchar(20))")
			tk.MustExec("create masking policy p on t_cleanup(c) as mask_full(c)")
			var retried atomic.Bool
			testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockMissingMaskingPolicySysTable", "return(true)")
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterRunOneJobStep", func(job *model.Job) {
				if job.ErrorCount > 0 && (job.Type == model.ActionDropColumn || job.Type == model.ActionDropTable) {
					require.False(t, job.IsCancelled())
					retried.Store(true)
					require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockMissingMaskingPolicySysTable"))
				}
			})
			tk.MustExec(sql)
			require.True(t, retried.Load())
			tk.MustQuery("select count(*) from mysql.tidb_masking_policy where table_name='t_cleanup'").Check(testkit.Rows("0"))
		})
	}
}

func TestMaskingPolicyTruncateRollbackIsAtomic(t *testing.T) {
	for _, tc := range []struct {
		name, expr string
		cancelled  bool
	}{
		{"error", "1*off->1*return(true)->off", false},
		{"panic", `1*off->1*panic("policy update panic")->off`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, dom := testkit.CreateMockStoreAndDomain(t)
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("create placement policy p_atomic followers=2")
			tk.MustExec("create table t_atomic(a varchar(20), b varchar(20)) placement policy p_atomic")
			tk.MustExec("insert into t_atomic values ('secret','secret')")
			tk.MustExec("create masking policy p1 on t_atomic(a) as mask_full(a)")
			tk.MustExec("create masking policy p2 on t_atomic(b) as mask_full(b)")
			tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_atomic"))
			require.NoError(t, err)
			oldID := tbl.Meta().ID
			var observed atomic.Bool
			var leakedBundle atomic.Bool
			testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockMaskingPolicyUpdateError", tc.expr)
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeTransitOneJobStep", func(job *model.JobW) {
				if job.Job.Type == model.ActionTruncateTable && job.Job.ErrorCount > 0 && !observed.Swap(true) {
					args, err := model.GetTruncateTableArgs(job.Job)
					require.NoError(t, err)
					bundle, err := infosync.GetRuleBundle(context.Background(), placement.GroupID(args.NewTableID))
					require.NoError(t, err)
					leakedBundle.Store(len(bundle.Rules) > 0)
					txn, err := store.Begin()
					require.NoError(t, err)
					metaTable, err := meta.NewReader(txn).GetTable(job.Job.SchemaID, oldID)
					require.NoError(t, err)
					require.NotNil(t, metaTable)
					require.NoError(t, txn.Rollback())
					tkCheck := testkit.NewTestKit(t, store)
					tkCheck.MustQuery("select count(*) from mysql.tidb_masking_policy where table_id=" + fmt.Sprint(oldID)).Check(testkit.Rows("2"))
					tkCheck.MustQuery("select a,b from test.t_atomic").Check(testkit.Rows("XXXXXX XXXXXX"))
				}
			})
			err = tk.ExecToErr("truncate table t_atomic")
			if tc.cancelled {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			require.True(t, observed.Load())
			require.False(t, leakedBundle.Load(), "policy rebind failure must not publish replacement placement rules")
			if tc.cancelled {
				tk.MustQuery("select count(*) from mysql.tidb_masking_policy where table_id=" + fmt.Sprint(oldID)).Check(testkit.Rows("2"))
				tk.MustQuery("select a,b from t_atomic").Check(testkit.Rows("XXXXXX XXXXXX"))
				return
			}
			tk.MustQuery("select count(*) from mysql.tidb_masking_policy where table_id=" + fmt.Sprint(oldID)).Check(testkit.Rows("0"))
			tk.MustExec("insert into t_atomic values ('secret','secret')")
			tk.MustQuery("select a,b from t_atomic").Check(testkit.Rows("XXXXXX XXXXXX"))
		})
	}
}

func TestMaskingPolicyRenameRollbackIsAtomic(t *testing.T) {
	for _, sql := range []string{
		"rename table test.t_rename to rename_target.t_renamed",
		"rename table test.t_rename to rename_target.tmp, rename_target.tmp to rename_target.t_renamed",
	} {
		t.Run(sql, func(t *testing.T) {
			store := testkit.CreateMockStore(t)
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("create database rename_target")
			tk.MustExec("create table t_rename(a varchar(20), b varchar(20))")
			tk.MustExec("insert into t_rename values ('secret','secret')")
			tk.MustExec("create masking policy p1 on t_rename(a) as mask_full(a)")
			tk.MustExec("create masking policy p2 on t_rename(b) as mask_full(b)")
			var retried atomic.Bool
			testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockMaskingPolicyUpdateError", "1*off->1*return(true)->off")
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeTransitOneJobStep", func(job *model.JobW) {
				if job.Job.Query == sql && job.Job.ErrorCount > 0 && !retried.Swap(true) {
					check := testkit.NewTestKit(t, store)
					check.MustQuery("select db_name,table_name from mysql.tidb_masking_policy where table_name='t_rename' order by policy_id").Check(testkit.Rows("test t_rename", "test t_rename"))
					check.MustQuery("select a,b from test.t_rename").Check(testkit.Rows("XXXXXX XXXXXX"))
				}
			})
			tk.MustExec(sql)
			require.True(t, retried.Load())
			tk.MustQuery("select db_name,table_name from mysql.tidb_masking_policy where table_name='t_renamed' order by policy_id").Check(testkit.Rows("rename_target t_renamed", "rename_target t_renamed"))
			tk.MustQuery("select a,b from rename_target.t_renamed").Check(testkit.Rows("XXXXXX XXXXXX"))
		})
	}
}

func TestMaskingPolicyChainedCaseOnlyRename(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table a(c varchar(20))")
	tk.MustExec("insert into a values ('secret')")
	tk.MustExec("create masking policy p on a(c) as mask_full(c)")
	tk.MustExec("rename table a to tmp, tmp to A")
	tk.MustQuery("select table_name from mysql.tidb_masking_policy where policy_name='p'").Check(testkit.Rows("A"))
	tk.MustQuery("select c from A").Check(testkit.Rows("XXXXXX"))
}

func TestMaskingPolicyAddColumnRollbackWithoutSysTable(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_rollback(a int)")
	var rolledBack, readMissingTable atomic.Bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.Type == model.ActionAddColumn && job.SchemaState == model.StateWriteOnly && !rolledBack.Swap(true) {
			// Normal cancellation prepares the rollback arguments for both job versions.
			job.State = model.JobStateCancelling
			testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockMissingMaskingPolicySysTable", "return(true)")
		}
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterRunOneJobStep", func(job *model.Job) {
		if job.Type == model.ActionAddColumn && job.IsRollingback() && job.Error != nil && job.Error.Code() != errno.ErrCancelledDDLJob {
			readMissingTable.Store(true)
			require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockMissingMaskingPolicySysTable"))
		}
	})
	tk.MustGetErrCode("alter table t_rollback add column b int", errno.ErrCancelledDDLJob)
	require.True(t, rolledBack.Load())
	require.False(t, readMissingTable.Load(), "ADD COLUMN rollback must not query the missing policy table")
	tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_rollback"))
	require.NoError(t, err)
	require.Len(t, tbl.Meta().Columns, 1)
	require.Equal(t, "a", tbl.Meta().Columns[0].Name.L)
}

func TestMaskingPolicyModifyColumnPublication(t *testing.T) {
	store := testkit.CreateMockStore(t)
	root := testkit.NewTestKit(t, store)
	require.NoError(t, root.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "%"}, nil, nil, nil))
	root.MustExec("use test")
	root.MustExec("create table t_publish(c decimal(10,2))")
	root.MustExec("insert into t_publish values (123.45)")
	root.MustExec("create masking policy p on t_publish(c) as mask_full(c)")
	var checked atomic.Bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.Type == model.ActionModifyColumn && job.SchemaState == model.StatePublic && !checked.Swap(true) {
			user := testkit.NewTestKit(t, store)
			user.MustQuery("select c from test.t_publish").Check(testkit.Rows("0"))
		}
	})
	root.MustExec("alter table t_publish modify column c decimal(10,2) unsigned")
	require.True(t, checked.Load())
	root.MustQuery("select c from t_publish").Check(testkit.Rows("0"))
}

func TestMaskingPolicyRepartitionBinding(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_repartition(id int primary key, c varchar(20))")
	tk.MustExec("insert into t_repartition values (1, 'secret')")
	tk.MustExec("create masking policy p on t_repartition(c) as mask_full(c) restrict on (delete_select)")
	for _, sql := range []string{
		"alter table t_repartition partition by hash(id) partitions 2",
		"alter table t_repartition remove partitioning",
	} {
		tk.MustExec(sql)
		tk.MustQuery("select c from t_repartition").Check(testkit.Rows("XXXXXX"))
		tk.MustQuery("select p.table_id = t.tidb_table_id from mysql.tidb_masking_policy p join information_schema.tables t on p.db_name=t.table_schema and p.table_name=t.table_name where p.policy_name='p' and p.table_name='t_repartition'").Check(testkit.Rows("1"))
		tk.MustGetErrCode("delete from t_repartition where c=(select max(c) from t_repartition)", errno.ErrAccessDeniedToMaskedColumn)
	}
}

func TestMaskingPolicyQualifiedRename(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_qualified(a varchar(20), b varchar(20))")
	tk.MustExec("insert into t_qualified values ('secret', 'hidden')")
	tk.MustExec("create masking policy p1 on t_qualified(a) as mask_full(t_qualified.a)")
	tk.MustExec("create masking policy p2 on t_qualified(b) as mask_full(test.t_qualified.b)")
	tk.MustExec("rename table t_qualified to u_qualified")
	tk.MustQuery("select a,b from u_qualified").Check(testkit.Rows("XXXXXX XXXXXX"))
	tk.MustExec("create database rename_qualified")
	tk.MustExec("rename table u_qualified to rename_qualified.v_qualified")
	tk.MustQuery("select a,b from rename_qualified.v_qualified").Check(testkit.Rows("XXXXXX XXXXXX"))
}

func TestMaskingPolicyRejectFoldedDependencies(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_dependencies(a varchar(20), b varchar(20))")
	for _, expr := range []string{"if(1,a,b)", "case when 1 then a else b end", "ifnull(a,b)"} {
		tk.MustGetErrCode("create masking policy p on t_dependencies(a) as "+expr, errno.ErrMaskingPolicyExprInvalidColumn)
	}
	tk.MustExec("create masking policy p on t_dependencies(a) as mask_full(a)")
	tk.MustGetErrCode("alter table t_dependencies modify masking policy p set expression=if(1,a,b)", errno.ErrMaskingPolicyExprInvalidColumn)

	type invalidExpression struct {
		expr string
		code int
	}
	for _, tc := range []struct {
		name, columns, values, validExpr, original, masked string
		invalid                                            []invalidExpression
	}{
		{
			name: "not_null",
			columns: "a varchar(20) not null default '', " +
				"b varchar(20) not null default ''",
			values:    "'secret', 'backup'",
			validExpr: "mask_full(a)", original: "secret", masked: "XXXXXX",
			invalid: []invalidExpression{
				{"mask_full(ifnull(a,b))", errno.ErrMaskingPolicyExprInvalidColumn},
				{"mask_full(ifnull(t_dependencies.a,t_dependencies.b))", errno.ErrMaskingPolicyExprInvalidColumn},
				{"mask_full(ifnull(test.t_dependencies.a,test.t_dependencies.b))", errno.ErrMaskingPolicyExprInvalidColumn},
				{"if(1,a,b)", errno.ErrMaskingPolicyExprInvalidColumn},
				{"case when 1 then a else b end", errno.ErrMaskingPolicyExprInvalidColumn},
				{"default(b)", errno.ErrUnsupportedDDLOperation},
				{"concat(a, default(t_dependencies.b))", errno.ErrUnsupportedDDLOperation},
				{"if(1,a,default(b))", errno.ErrUnsupportedDDLOperation},
			},
		},
		{
			name: "unsigned",
			columns: "a bigint unsigned not null default 0, " +
				"b bigint unsigned not null default 0",
			values:    "7, 9",
			validExpr: "a", original: "7", masked: "7",
			invalid: []invalidExpression{
				{"b >= 0", errno.ErrMaskingPolicyExprInvalidColumn},
				{"b >= default(a)", errno.ErrUnsupportedDDLOperation},
				{"test.t_dependencies.b >= 0", errno.ErrMaskingPolicyExprInvalidColumn},
			},
		},
	} {
		for _, invalid := range tc.invalid {
			expr := invalid.expr
			for _, operation := range []string{"create", "replace", "modify"} {
				t.Run(tc.name+"/"+expr+"/"+operation, func(t *testing.T) {
					store := testkit.CreateMockStore(t)
					tk := testkit.NewTestKit(t, store)
					tk.MustExec("use test")
					tk.MustExec("create table t_dependencies(" + tc.columns + ")")
					tk.MustExec("insert into t_dependencies values (" + tc.values + ")")
					result := tc.original
					if operation != "create" {
						tk.MustExec("create masking policy p on t_dependencies(a) as " + tc.validExpr)
						result = tc.masked
					}
					query := "select column_id, column_name, expression, status from mysql.tidb_masking_policy where policy_name='p'"
					before := tk.MustQuery(query).Rows()
					stmt := "create masking policy p on t_dependencies(a) as " + expr
					switch operation {
					case "replace":
						stmt = "create or replace masking policy p on t_dependencies(a) as " + expr
					case "modify":
						stmt = "alter table t_dependencies modify masking policy p set expression=" + expr
					}
					tk.MustGetErrCode(stmt, invalid.code)
					tk.MustQuery(query).Check(before)
					// A schema change must not expose a saved dependency on b.
					tk.MustExec("alter table t_dependencies drop column b")
					tk.MustQuery("select a from t_dependencies").Check(testkit.Rows(result))
				})
			}
		}
	}

	t.Run("valid_target_references", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table t_valid(a varchar(20) not null default 'redacted', b varchar(20) not null default 'redacted')")
		tk.MustExec("insert into t_valid values ('secret', 'hidden')")
		for _, tc := range []struct{ expr, result string }{
			{"mask_full(a)", "XXXXXX"},
			{"mask_full(ifnull(a,a))", "XXXXXX"},
			{"mask_full(test.t_valid.a)", "XXXXXX"},
			{"if(1,a,a)", "secret"},
		} {
			tk.MustExec("create or replace masking policy p_valid on t_valid(a) as " + tc.expr)
			tk.MustQuery("select a from t_valid").Check(testkit.Rows(tc.result))
			tk.MustExec("alter table t_valid modify masking policy p_valid set expression=" + tc.expr)
			tk.MustQuery("select a from t_valid").Check(testkit.Rows(tc.result))
		}
		for _, expr := range []string{"default(a)", "concat(default(t_valid.A), '-', a)", "default(t_valid.missing)"} {
			tk.MustGetErrCode("create or replace masking policy p_valid on t_valid(a) as "+expr, errno.ErrUnsupportedDDLOperation)
			tk.MustGetErrCode("alter table t_valid modify masking policy p_valid set expression="+expr, errno.ErrUnsupportedDDLOperation)
		}
		tk.MustGetErrCode("create masking policy p_unknown on t_valid(a) as missing", errno.ErrBadField)
	})
}

func TestMaskingPolicyMultiRenameRollbackIsAtomic(t *testing.T) {
	for _, tc := range []struct {
		name, expr, rewrittenA, rewrittenB, result string
	}{
		{"column", "mask_full(%[1]s)", "MASK_FULL(`a`)", "MASK_FULL(`b`)", "XXXXXX XXXXXX"},
		{"nested_column", "concat(%[1]s, '-', %[1]s)", "CONCAT(`a`, _UTF8MB4'-', `a`)", "CONCAT(`b`, _UTF8MB4'-', `b`)", "secret-secret hidden-hidden"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := testkit.CreateMockStore(t)
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("create table t_multi_atomic(a varchar(20) default 'redacted', b varchar(20) default 'redacted')")
			tk.MustExec("insert into t_multi_atomic values ('secret', 'hidden')")
			tk.MustExec("create masking policy p1 on t_multi_atomic(a) as " + fmt.Sprintf(tc.expr, "a"))
			tk.MustExec("create masking policy p2 on t_multi_atomic(b) as " + fmt.Sprintf(tc.expr, "b"))
			testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockMaskingPolicyUpdateError", "1*off->1*return(true)->off")
			require.Error(t, tk.ExecToErr("alter table t_multi_atomic change a aa varchar(20) default 'redacted', change b bb varchar(20) default 'redacted'"))
			tk.MustQuery("select column_name,expression from mysql.tidb_masking_policy where table_name='t_multi_atomic' order by policy_name").
				Check(testkit.Rows("a "+tc.rewrittenA, "b "+tc.rewrittenB))
			tk.MustQuery("select a,b from t_multi_atomic").Check(testkit.Rows(tc.result))
		})
	}
}

func TestMaskingPolicyConcurrentAlterAttributes(t *testing.T) {
	for _, sql := range []string{
		"alter table t_concurrent modify masking policy p set restrict on (delete_select)",
		"alter table t_concurrent modify masking policy p set expression=mask_null(c)",
	} {
		t.Run(sql, func(t *testing.T) {
			store := testkit.CreateMockStore(t)
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("create table t_concurrent(c varchar(20))")
			tk.MustExec("create masking policy p on t_concurrent(c) as mask_full(c) disable")
			other := testkit.NewTestKit(t, store)
			other.MustExec("use test")
			prepared := make(chan struct{})
			release := make(chan struct{})
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeSubmitMaskingPolicyAlter", func(action ast.AlterTableType) {
				if action == ast.AlterTableModifyMaskingPolicyRestrictOn || action == ast.AlterTableModifyMaskingPolicyExpression {
					close(prepared)
					<-release
				}
			})
			done := make(chan error, 1)
			go func() { done <- other.ExecToErr(sql) }()
			<-prepared
			tk.MustExec("alter table t_concurrent enable masking policy p")
			close(release)
			require.NoError(t, <-done)
			tk.MustQuery("select status from mysql.tidb_masking_policy where table_name='t_concurrent'").Check(testkit.Rows("ENABLED"))
			if strings.Contains(sql, "restrict") {
				tk.MustQuery("select restrict_on from mysql.tidb_masking_policy where table_name='t_concurrent'").Check(testkit.Rows("DELETE_SELECT"))
			} else {
				tk.MustQuery("select expression from mysql.tidb_masking_policy where table_name='t_concurrent'").Check(testkit.Rows("MASK_NULL(`c`)"))
			}
		})
	}
}

func TestMaskingPolicyExchangePartition(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table pt_mask(id int, c varchar(20)) partition by range(id) (partition p0 values less than (10))")
	tk.MustExec("create table nt_mask(id int, c varchar(20))")
	tk.MustExec("insert into pt_mask values (1, 'partition')")
	tk.MustExec("insert into nt_mask values (2, 'standalone')")
	tk.MustExec("create masking policy p on nt_mask(c) as 'X'")
	tk.MustExec("create masking policy p on pt_mask(c) as 'Y'")
	// Warm the policy map before exchanging the physical IDs.
	tk.MustQuery("select c from nt_mask").Check(testkit.Rows("X"))
	tk.MustQuery("select c from pt_mask").Check(testkit.Rows("Y"))
	for range 2 {
		tk.MustExec("alter table pt_mask exchange partition p0 with table nt_mask")
		tk.MustQuery("select c from nt_mask").Check(testkit.Rows("X"))
		tk.MustQuery("select c from pt_mask").Check(testkit.Rows("Y"))
		tk.MustQuery("select count(*) from mysql.tidb_masking_policy p join information_schema.tables t on p.table_id=t.tidb_table_id where p.db_name='test' and p.table_name='nt_mask' and t.table_name='nt_mask'").Check(testkit.Rows("1"))
	}
	tk.MustExec("insert into nt_mask values (3, 'new secret')")
	tk.MustQuery("select c from nt_mask order by id").Check(testkit.Rows("X", "X"))
}

func TestMaskingPolicyAlterExpressionAfterConcurrentRename(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_rename_expr(c varchar(20))")
	tk.MustExec("insert into t_rename_expr values ('secret')")
	tk.MustExec("create masking policy p on t_rename_expr(c) as mask_full(c)")
	other := testkit.NewTestKit(t, store)
	other.MustExec("use test")
	prepared, release := make(chan struct{}), make(chan struct{})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeSubmitMaskingPolicyAlter", func(action ast.AlterTableType) {
		if action == ast.AlterTableModifyMaskingPolicyExpression {
			close(prepared)
			<-release
		}
	})
	done := make(chan error, 1)
	go func() {
		done <- other.ExecToErr("alter table t_rename_expr modify masking policy p set expression=mask_null(c)")
	}()
	<-prepared
	tk.MustExec("alter table t_rename_expr rename column c to d")
	close(release)
	require.NoError(t, <-done)
	tk.MustQuery("select d from t_rename_expr").Check(testkit.Rows("<nil>"))
	tk.MustQuery("select column_name,expression from mysql.tidb_masking_policy where table_name='t_rename_expr'").Check(testkit.Rows("d MASK_NULL(`d`)"))

	// The query recorded in DDL history names the column as it is now.
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/beforeSubmitMaskingPolicyAlter")
	query := lastDDLJobQuery(tk)
	t.Logf("history query: %s", query)
	tk.MustExec("drop table t_rename_expr")
	tk.MustExec("create table t_rename_expr(d varchar(20))")
	tk.MustExec("create masking policy p on t_rename_expr(d) as mask_full(d)")
	tk.MustExec(query)
	tk.MustQuery("select column_name,expression from mysql.tidb_masking_policy where table_name='t_rename_expr'").Check(testkit.Rows("d MASK_NULL(`d`)"))
}

func TestMaskingPolicyConcurrentCreateRename(t *testing.T) {
	for _, replace := range []bool{false, true} {
		t.Run(fmt.Sprint(replace), func(t *testing.T) {
			store := testkit.CreateMockStore(t)
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("create table t_create_rename(c varchar(20))")
			tk.MustExec("insert into t_create_rename values ('secret')")
			if replace {
				tk.MustExec("create masking policy p on t_create_rename(c) as mask_null(c)")
			}
			other := testkit.NewTestKit(t, store)
			other.MustExec("use test")
			prepared, release := make(chan struct{}), make(chan struct{})
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeSubmitMaskingPolicyCreate", func() { close(prepared); <-release })
			done := make(chan error, 1)
			sql := "create masking policy if not exists p on t_create_rename(c) as mask_full(c) restrict on (insert_into_select, ctas) enable"
			if replace {
				sql = "create or replace masking policy p on t_create_rename(c) as mask_full(c) restrict on (insert_into_select, ctas) enable"
			}
			go func() { done <- other.ExecToErr(sql) }()
			<-prepared
			tk.MustExec("alter table t_create_rename rename column c to d")
			close(release)
			require.NoError(t, <-done)
			policySQL := "select column_name,expression,status,restrict_on from mysql.tidb_masking_policy where table_name='t_create_rename'"
			policy := testkit.Rows("d MASK_FULL(`d`) ENABLED INSERT_INTO_SELECT,CTAS")
			tk.MustQuery(policySQL).Check(policy)
			tk.MustQuery("select d from t_create_rename").Check(testkit.Rows("XXXXXX"))

			// The query recorded in DDL history names the column as it is now.
			testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/beforeSubmitMaskingPolicyCreate")
			query := lastDDLJobQuery(tk)
			t.Logf("history query: %s", query)
			tk.MustExec("drop table t_create_rename")
			tk.MustExec("create table t_create_rename(d varchar(20))")
			if replace {
				tk.MustExec("create masking policy p on t_create_rename(d) as mask_null(d)")
			}
			tk.MustExec(query)
			tk.MustQuery(policySQL).Check(policy)
		})
	}
}

func TestMaskingPolicyConcurrentRenameTableHistoryQuery(t *testing.T) {
	const fullPolicy = "create masking policy p on %s(c) as mask_full(c)"
	for _, tc := range []struct {
		name string
		base string // creates the policy the statement operates on
		sql  string
		want string // column, expression, status and restrict options; empty if dropped
	}{
		{"create", "", "create masking policy if not exists p on t(c) as mask_full(c) restrict on (ctas) disable", "c MASK_FULL(`c`) DISABLED CTAS"},
		{"replace", "create masking policy p on %s(c) as mask_null(c)", "create or replace masking policy p on t(c) as mask_full(c)", "c MASK_FULL(`c`) ENABLED NONE"},
		{"add", "", "alter table t add masking policy p on (c) as mask_full(c) restrict on (ctas)", "c MASK_FULL(`c`) ENABLED CTAS"},
		{"expression", fullPolicy, "alter table t modify masking policy p set expression = mask_null(c)", "c MASK_NULL(`c`) ENABLED NONE"},
		{"restrict", fullPolicy, "alter table t modify masking policy p set restrict on (ctas)", "c MASK_FULL(`c`) ENABLED CTAS"},
		{"disable", fullPolicy, "alter table t disable masking policy p", "c MASK_FULL(`c`) DISABLED NONE"},
		{"enable", fullPolicy + " disable", "alter table t enable masking policy p", "c MASK_FULL(`c`) ENABLED NONE"},
		{"drop", fullPolicy, "alter table t drop masking policy p", ""},
	} {
		for _, dstDB := range []string{"mp_src", "mp_dst"} {
			t.Run(tc.name+"/"+dstDB, func(t *testing.T) {
				store := testkit.CreateMockStore(t)
				tk := testkit.NewTestKit(t, store)
				tk.MustExec("create database mp_src")
				tk.MustExec("create database mp_dst")
				tk.MustExec("create table mp_src.t(c varchar(20))")
				if tc.base != "" {
					tk.MustExec(fmt.Sprintf(tc.base, "mp_src.t"))
				}
				other := testkit.NewTestKit(t, store)
				other.MustExec("use mp_src")
				prepared, release := make(chan struct{}), make(chan struct{})
				var once sync.Once
				pause := func() { once.Do(func() { close(prepared); <-release }) }
				testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeSubmitMaskingPolicyCreate", pause)
				testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeSubmitMaskingPolicyAlter", func(ast.AlterTableType) { pause() })
				testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeSubmitMaskingPolicyDrop", pause)
				done := make(chan error, 1)
				go func() { done <- other.ExecToErr(tc.sql) }()
				<-prepared
				tk.MustExec("rename table mp_src.t to " + dstDB + ".t2")
				close(release)
				require.NoError(t, <-done)

				policySQL := "select db_name,table_name,column_name,expression,status,restrict_on from mysql.tidb_masking_policy where policy_name='p'"
				policy := testkit.Rows()
				if tc.want != "" {
					policy = testkit.Rows(dstDB + " t2 " + tc.want)
				}
				tk.MustQuery(policySQL).Check(policy)

				// The query recorded in DDL history is valid in the job's
				// database, where only the renamed table exists.
				job := tk.MustQuery("admin show ddl jobs 1").Rows()[0]
				query := lastDDLJobQuery(tk)
				t.Logf("history query: %s", query)
				tk.MustExec("drop database mp_src")
				tk.MustExec("drop database mp_dst")
				tk.MustExec("create database " + dstDB)
				tk.MustExec("create table " + dstDB + ".t2(c varchar(20))")
				if tc.base != "" {
					tk.MustExec(fmt.Sprintf(tc.base, dstDB+".t2"))
				}
				tk.MustExec("use " + job[1].(string))
				tk.MustExec(query)
				tk.MustQuery(policySQL).Check(policy)
				require.Equal(t, []any{dstDB, "t2"}, job[1:3])
			})
		}
	}
}

func TestMaskingPolicyCreateAfterConcurrentTableAndColumnRename(t *testing.T) {
	for _, tc := range []struct {
		name string
		sql  string
		want string // column, expression and status
		read string // select result after an insert
	}{
		{"full", "create masking policy p on t(c) as mask_full(c)", "d MASK_FULL(`d`) ENABLED", "XXXXXX"},
		{"case", "create masking policy p on t(c) as case when c = 'x' then c else mask_null(c) end",
			"d CASE WHEN `d`=_UTF8MB4'x' THEN `d` ELSE MASK_NULL(`d`) END ENABLED", "<nil>"},
		{"disabled", "create masking policy p on t(c) as mask_full(c) disable", "d MASK_FULL(`d`) DISABLED", "secret"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := testkit.CreateMockStore(t)
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("create table t(c varchar(20))")
			other := testkit.NewTestKit(t, store)
			other.MustExec("use test")
			prepared, release := make(chan struct{}), make(chan struct{})
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeSubmitMaskingPolicyCreate", func() { close(prepared); <-release })
			done := make(chan error, 1)
			go func() { done <- other.ExecToErr(tc.sql) }()
			<-prepared
			tk.MustExec("rename table t to u")
			tk.MustExec("alter table u rename column c to d")
			close(release)
			require.NoError(t, <-done)

			tableID := tk.MustQuery("select tidb_table_id from information_schema.tables where table_schema='test' and table_name='u'").Rows()[0][0]
			tk.MustQuery("select table_id,table_name,column_name,expression,status from mysql.tidb_masking_policy where policy_name='p'").
				Check(testkit.Rows(fmt.Sprintf("%v u %s", tableID, tc.want)))
			tk.MustExec("insert into u values ('secret')")
			tk.MustQuery("select d from u").Check(testkit.Rows(tc.read))
		})
	}
}

func TestMaskingPolicyRenamedTargetSerializesWithTruncate(t *testing.T) {
	for _, tc := range []struct {
		name string
		base string // creates the policy the statement operates on
		sql  string
		want string // select result after the TRUNCATE and a new insert
	}{
		{"create", "", "create masking policy p on t(c) as mask_full(c)", "XXXXXX"},
		{"enable", "create masking policy p on t(c) as mask_full(c) disable", "alter table t enable masking policy p", "XXXXXX"},
		{"drop", "create masking policy p on t(c) as mask_full(c)", "alter table t drop masking policy p", "secret"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := testkit.CreateMockStore(t)
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("create table t(c varchar(20))")
			if tc.base != "" {
				tk.MustExec(tc.base)
			}
			policyTK, truncateTK := testkit.NewTestKit(t, store), testkit.NewTestKit(t, store)
			policyTK.MustExec("use test")
			truncateTK.MustExec("use test")

			prepared, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			pause := func() { once.Do(func() { close(prepared); <-release }) }
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeSubmitMaskingPolicyCreate", pause)
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeSubmitMaskingPolicyAlter", func(ast.AlterTableType) { pause() })
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeSubmitMaskingPolicyDrop", pause)

			// While the policy job is about to commit the policy, submit a
			// TRUNCATE of the renamed table and see whether it gets scheduled.
			var policyStepRunning, truncateOverlapped atomic.Bool
			truncateDelivered := make(chan struct{}, 1)
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeDeliveryJob", func(job *model.Job) {
				if job.Type == model.ActionTruncateTable {
					truncateOverlapped.Store(policyStepRunning.Load())
					truncateDelivered <- struct{}{}
				}
			})
			truncateDone := make(chan error, 1)
			var startTruncate sync.Once
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterRunOneJobStep", func(job *model.Job) {
				switch job.Type {
				case model.ActionCreateMaskingPolicy, model.ActionAlterMaskingPolicy, model.ActionDropMaskingPolicy:
				default:
					return
				}
				if !job.IsDone() {
					return
				}
				startTruncate.Do(func() {
					policyStepRunning.Store(true)
					go func() { truncateDone <- truncateTK.ExecToErr("truncate table u") }()
					select {
					case <-truncateDelivered:
					case <-time.After(time.Second):
					}
					policyStepRunning.Store(false)
				})
			})

			policyDone := make(chan error, 1)
			go func() { policyDone <- policyTK.ExecToErr(tc.sql) }()
			<-prepared
			tk.MustExec("rename table t to u")
			close(release)
			require.NoError(t, <-policyDone)
			require.NoError(t, <-truncateDone)

			tableID := tk.MustQuery("select tidb_table_id from information_schema.tables where table_schema='test' and table_name='u'").Rows()[0][0]
			policies := tk.MustQuery("select table_id, table_name from mysql.tidb_masking_policy where policy_name='p'")
			if tc.name == "drop" {
				policies.Check(testkit.Rows())
			} else {
				policies.Check(testkit.Rows(fmt.Sprintf("%v u", tableID)))
			}
			tk.MustExec("insert into u values ('secret')")
			tk.MustQuery("select c from u").Check(testkit.Rows(tc.want))
			require.False(t, truncateOverlapped.Load(), "TRUNCATE ran while the policy job wrote the policy of its table")
		})
	}
}

func TestMaskingPolicyConcurrentColumnShapeChange(t *testing.T) {
	for _, tc := range []struct{ oldType, newType string }{
		{"double", "bigint"}, {"varchar(20)", "varchar(30)"}, {"decimal(10,2)", "decimal(12,3)"},
	} {
		t.Run(tc.oldType, func(t *testing.T) {
			store := testkit.CreateMockStore(t)
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("create table shape_change(c " + tc.oldType + ")")
			other := testkit.NewTestKit(t, store)
			other.MustExec("use test")
			prepared, release := make(chan struct{}), make(chan struct{})
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeSubmitModifyColumnJob", func() { close(prepared); <-release })
			done := make(chan error, 1)
			go func() { done <- other.ExecToErr("alter table shape_change modify column c " + tc.newType) }()
			<-prepared
			tk.MustExec("create masking policy p on shape_change(c) as mask_full(c)")
			close(release)
			err := <-done
			require.ErrorContains(t, err, "masked column type/length/precision/charset/collation change is forbidden")
			tk.MustQuery("select expression from mysql.tidb_masking_policy where table_name='shape_change'").Check(testkit.Rows("MASK_FULL(`c`)"))
			tk.MustExec("alter table shape_change rename column c to d")
			tk.MustQuery("select expression from mysql.tidb_masking_policy where table_name='shape_change'").Check(testkit.Rows("MASK_FULL(`d`)"))
		})
	}
}

func TestMaskingPolicyRecoverTable(t *testing.T) {
	for _, recoverSQL := range []string{"recover table t_recover_mask", "flashback table t_recover_mask to recovered_mask"} {
		t.Run(recoverSQL, func(t *testing.T) {
			gcEnabled := util.IsEmulatorGCEnable()
			util.EmulatorGCDisable()
			defer func() {
				if gcEnabled {
					util.EmulatorGCEnable()
				}
			}()
			store := testkit.CreateMockStore(t)
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("create table t_recover_mask(c varchar(20))")
			tk.MustExec("create table dst(c varchar(20))")
			tk.MustExec("insert into t_recover_mask values ('secret')")
			tk.MustExec("create masking policy p on t_recover_mask(c) as mask_full(t_recover_mask.c) restrict on (INSERT_INTO_SELECT)")
			tk.MustExec("insert into mysql.tidb(variable_name,variable_value) values ('tikv_gc_safe_point','20000101-00:00:00.000 +0000') on duplicate key update variable_value=values(variable_value)")
			tk.MustExec("drop table t_recover_mask")
			// A failed worker step must publish neither the table nor policies.
			var rolledBack atomic.Bool
			testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockRestoreMaskingPolicyError", "1*return(true)")
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeTransitOneJobStep", func(job *model.JobW) {
				if job.Job.Type == model.ActionRecoverTable && job.Job.ErrorCount > 0 && !rolledBack.Swap(true) {
					check := testkit.NewTestKit(t, store)
					check.MustQuery("select count(*) from mysql.tidb_masking_policy").Check(testkit.Rows("0"))
					check.MustGetErrCode("select c from test.t_recover_mask", errno.ErrNoSuchTable)
				}
			})
			tk.MustExec(recoverSQL)
			require.True(t, rolledBack.Load())
			table := "t_recover_mask"
			if strings.Contains(recoverSQL, " to ") {
				table = "recovered_mask"
			}
			tk.MustQuery("select c from " + table).Check(testkit.Rows("XXXXXX"))
			tk.MustGetErrCode("insert into dst select c from "+table, errno.ErrAccessDeniedToMaskedColumn)
			tk.MustQuery("select table_name, column_name, status, restrict_on from mysql.tidb_masking_policy where table_name='" + table + "'").Check(testkit.Rows(table + " c ENABLED INSERT_INTO_SELECT"))
		})
	}
}

func TestMaskingPolicyDropMixedCaseDatabase(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create database MixedCaseMask")
	tk.MustExec("create table MixedCaseMask.t(c varchar(20))")
	tk.MustExec("create masking policy p on MixedCaseMask.t(c) as mask_full(c)")
	tk.MustExec("drop database MixedCaseMask")
	tk.MustQuery("select count(*) from mysql.tidb_masking_policy").Check(testkit.Rows("0"))
}

func TestMaskingPolicyCreatedBeforeQueuedModifyColumnRuns(t *testing.T) {
	for _, sql := range []string{
		"alter table t_queued_modify modify column c varchar(64)",   // no reorg
		"alter table t_queued_modify modify column c varchar(8)",    // reorg
		"alter table t_queued_modify change column c d varchar(64)", // rename with a shape change
	} {
		t.Run(sql, func(t *testing.T) {
			store := testkit.CreateMockStore(t)
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("create table t_queued_modify(c varchar(20))")
			tk.MustExec("insert into t_queued_modify values ('secret')")
			other := testkit.NewTestKit(t, store)
			other.MustExec("use test")
			// The job is built while the column is unmasked, and only reaches
			// the DDL owner after the policy has been created.
			prepared, release := make(chan struct{}), make(chan struct{})
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeSubmitModifyColumnJob", func() { close(prepared); <-release })
			done := make(chan error, 1)
			go func() { done <- other.ExecToErr(sql) }()
			<-prepared
			tk.MustExec("create masking policy p on t_queued_modify(c) as mask_full(c)")
			close(release)
			require.ErrorContains(t, <-done, "masked column type/length/precision/charset/collation change is forbidden")
			tk.MustQuery("select column_name, column_type from information_schema.columns where table_schema='test' and table_name='t_queued_modify'").
				Check(testkit.Rows("c varchar(20)"))
			tk.MustQuery("select c from t_queued_modify").Check(testkit.Rows("XXXXXX"))
			tk.MustExec("admin check table t_queued_modify")
		})
	}
}

func TestMaskingPolicyMultiSchemaSubJobFailureIsAtomic(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_sub_atomic(a varchar(20))")
	tk.MustExec("insert into t_sub_atomic values ('secret')")
	tk.MustExec("create masking policy p on t_sub_atomic(a) as mask_full(a)")
	originalWait := ddl.GetWaitTimeWhenErrorOccurred()
	ddl.SetWaitTimeWhenErrorOccurred(10 * time.Millisecond)
	defer ddl.SetWaitTimeWhenErrorOccurred(originalWait)

	// A sub-job fails once after the rename has rewritten the policy. The
	// table definition is restored for the retry, and the policy must be
	// restored with it: after every step the policy names a column the table
	// has. Otherwise a cancellation at that point leaves the column unreadable.
	observer := testkit.NewTestKit(t, store)
	var steps, mismatches atomic.Int32
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
		if job.Type != model.ActionMultiSchemaChange {
			return
		}
		steps.Add(1)
		rows := observer.MustQuery(`select count(*) from mysql.tidb_masking_policy p
			left join information_schema.columns c
			on c.table_schema = p.db_name and c.table_name = p.table_name and c.column_name = p.column_name
			where p.table_name = 't_sub_atomic' and c.column_name is null`).Rows()
		if rows[0][0] != "0" {
			mismatches.Add(1)
		}
	})
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/asyncNotifyEventError", "1*return()")
	tk.MustExec("alter table t_sub_atomic change column a aa varchar(20), add column b int")
	require.Positive(t, steps.Load())
	require.Zero(t, mismatches.Load())
	tk.MustQuery("select column_name,expression from mysql.tidb_masking_policy where table_name='t_sub_atomic'").
		Check(testkit.Rows("aa MASK_FULL(`aa`)"))
	tk.MustQuery("select aa from t_sub_atomic").Check(testkit.Rows("XXXXXX"))
}

func TestMaskingPolicySingleTableModifyColumnFailureIsAtomic(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_mod_atomic(a varchar(20))")
	tk.MustExec("insert into t_mod_atomic values ('secret')")
	tk.MustExec("create masking policy p_mod on t_mod_atomic(a) as mask_full(a)")
	originalWait := ddl.GetWaitTimeWhenErrorOccurred()
	ddl.SetWaitTimeWhenErrorOccurred(10 * time.Millisecond)
	defer ddl.SetWaitTimeWhenErrorOccurred(originalWait)

	var injected, rolledBack atomic.Bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeUpdateSchemaVersion", func(job *model.Job, err *error) {
		if job.Type == model.ActionModifyColumn && job.IsRunning() && injected.CompareAndSwap(false, true) {
			*err = fmt.Errorf("mock modify column update version failure")
		}
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterRollbackStepForStepSavepoint", func(job *model.Job) {
		if job.Type == model.ActionModifyColumn && job.IsRollingback() {
			rolledBack.Store(true)
		}
	})

	err := tk.ExecToErr("alter table t_mod_atomic change column a aa varchar(20)")
	require.ErrorContains(t, err, "mock modify column update version failure")
	require.True(t, injected.Load())
	require.True(t, rolledBack.Load())
	// The statement-committed masking policy rename must be discarded along with
	// the failed MODIFY COLUMN step so policy and table column stay consistent.
	tk.MustQuery("select column_name,expression from mysql.tidb_masking_policy where table_name='t_mod_atomic'").
		Check(testkit.Rows("a MASK_FULL(`a`)"))
	tk.MustQuery("select a from t_mod_atomic").Check(testkit.Rows("XXXXXX"))
}

// lastDDLJobQuery returns the history SQL of the most recent DDL job.
func lastDDLJobQuery(tk *testkit.TestKit) string {
	return tk.MustQuery("admin show ddl job queries limit 1").Rows()[0][1].(string)
}

func TestMaskingPolicyMaterializedViewDependencyGuard(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set tidb_mview_enable = on")
	tk.MustExec("create table mv_policy_src (g int not null, v int, spare int)")
	tk.MustExec("create materialized view log on mv_policy_src (g, v)")
	const createMV = "create materialized view mv_policy (g, c) refresh fast as select g, count(*) from mv_policy_src where v > 0 group by g"

	t.Run("policy first", func(t *testing.T) {
		tk.MustExec("create masking policy p on mv_policy_src(v) as v")
		t.Cleanup(func() { tk.MustExec("alter table mv_policy_src drop masking policy p") })
		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockCreateMaterializedViewBuildErr", "return")
		require.ErrorContains(t, tk.ExecToErr(createMV), "enabled masking policy")
	})
	t.Run("MV first", func(t *testing.T) {
		tk.MustExec(createMV)
		t.Run("alter MV output", func(t *testing.T) {
			err := tk.ExecToErr("alter table mv_policy add masking policy p_output on (g) as g")
			require.ErrorContains(t, err, "on materialized view table")
		})
		t.Run("create", func(t *testing.T) {
			err := tk.ExecToErr("create masking policy p on mv_policy_src(v) as v")
			require.ErrorContains(t, err, "depends on masking policy target")
			tk.MustQuery("select status from mysql.tidb_masking_policy where policy_name='p'").Check(testkit.Rows())
		})
		tk.MustExec("create or replace masking policy p on mv_policy_src(v) as v disable")
		for _, tc := range []struct{ name, sql string }{
			{"replace", "create or replace masking policy p on mv_policy_src(v) as v + 1 enable"},
			{"enable", "alter table mv_policy_src enable masking policy p"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Cleanup(func() {
					tk.MustExec("create or replace masking policy p on mv_policy_src(v) as v disable")
				})
				require.ErrorContains(t, tk.ExecToErr(tc.sql), "depends on masking policy target")
				tk.MustQuery("select status, expression from mysql.tidb_masking_policy where policy_name='p'").Check(testkit.Rows("DISABLED `v`"))
			})
		}
		tk.MustExec("create masking policy p_spare on mv_policy_src(spare) as spare disable")
		require.NoError(t, tk.ExecToErr("alter table mv_policy_src enable masking policy p_spare"))
		tk.MustQuery("select status from mysql.tidb_masking_policy where policy_name='p_spare'").Check(testkit.Rows("ENABLED"))
		tk.MustExec("alter table mv_policy_src disable masking policy p_spare")
		tk.MustExec("alter table mv_policy_src drop masking policy p_spare")
	})

	for _, policyFirst := range []bool{true, false} {
		t.Run(fmt.Sprintf("concurrent policy first=%t", policyFirst), func(t *testing.T) {
			tk.MustExec("create table concurrent_masking_src (g int not null)")
			t.Cleanup(func() {
				tk.MustExec("drop materialized view if exists concurrent_masking_mv")
				tk.MustExec("drop materialized view log on concurrent_masking_src")
				tk.MustExec("drop table concurrent_masking_src")
			})
			tk.MustExec("create materialized view log on concurrent_masking_src (g)")
			firstSQL := "create materialized view concurrent_masking_mv (g, c) as select g, count(*) from concurrent_masking_src group by g"
			secondSQL := "create masking policy concurrent_p on concurrent_masking_src(g) as g"
			firstAction, secondAction := model.ActionCreateMaterializedView, model.ActionCreateMaskingPolicy
			if policyFirst {
				firstSQL, secondSQL = secondSQL, firstSQL
				firstAction, secondAction = secondAction, firstAction
				testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockCreateMaterializedViewBuildErr", "return")
			}
			admitted, proceed := make(chan struct{}), make(chan struct{})
			release := sync.OnceFunc(func() { close(proceed) })
			defer release()
			var blocked atomic.Bool
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
				if job.Type == firstAction && blocked.CompareAndSwap(false, true) {
					close(admitted)
					<-proceed
				}
			})
			firstTK, secondTK := testkit.NewTestKit(t, store), testkit.NewTestKit(t, store)
			firstTK.MustExec("use test")
			secondTK.MustExec("use test")
			firstTK.MustExec("set tidb_mview_enable = on")
			secondTK.MustExec("set tidb_mview_enable = on")
			firstResult, secondResult := make(chan error, 1), make(chan error, 1)
			go func() { firstResult <- firstTK.ExecToErr(firstSQL) }()
			select {
			case <-admitted:
			case err := <-firstResult:
				t.Fatalf("first DDL returned before reaching owner: %v", err)
			case <-time.After(10 * time.Second):
				t.Fatal("first DDL did not reach owner")
			}
			go func() { secondResult <- secondTK.ExecToErr(secondSQL) }()
			// The second job must be queued while the first still owns the source claim.
			require.Eventually(t, func() bool {
				return len(tk.MustQuery("select job_id from mysql.tidb_ddl_job where type=? and processing=0", int(secondAction)).Rows()) == 1
			}, 10*time.Second, 10*time.Millisecond)
			release()
			require.NoError(t, <-firstResult)
			require.ErrorContains(t, <-secondResult, "masking policy")
			if policyFirst {
				tk.MustQuery("show tables like 'concurrent_masking_mv'").Check(testkit.Rows())
			} else {
				tk.MustQuery("select status from mysql.tidb_masking_policy where policy_name='concurrent_p'").Check(testkit.Rows())
			}
		})
	}
}
