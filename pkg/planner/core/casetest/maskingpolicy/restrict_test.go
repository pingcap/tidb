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

package maskingpolicy

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/auth"
	core "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
	"github.com/stretchr/testify/require"
)

func TestMaskingPolicyRestrictOnSubquerySources(t *testing.T) {
	store, _ := testkit.CreateMockStoreAndDomain(t)
	tkRoot := testkit.NewTestKit(t, store)
	require.NoError(t, tkRoot.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "%"}, nil, nil, nil))
	tkRoot.MustExec("use test")

	tkRoot.MustExec("drop table if exists src_restrict, src_none, dst")
	tkRoot.MustExec("create table src_restrict(c varchar(20))")
	tkRoot.MustExec("create table src_none(c varchar(20))")
	tkRoot.MustExec("create table dst(c varchar(20))")
	tkRoot.MustExec("insert into src_restrict values ('secret')")
	tkRoot.MustExec("insert into src_none values ('secret')")

	tkRoot.MustExec(`create masking policy p_restrict on src_restrict(c) as
		case when current_user() = 'root@%' then c else mask_full(c) end
		restrict on (insert_into_select, update_select, delete_select) enable`)
	tkRoot.MustExec(`create masking policy p_none on src_none(c) as
		case when current_user() = 'root@%' then c else mask_full(c) end enable`)

	tkRoot.MustExec("create user if not exists 'u1'@'%'")
	tkRoot.MustExec("grant select, insert, update, delete on test.* to 'u1'@'%'")

	tkUser := testkit.NewTestKit(t, store)
	require.NoError(t, tkUser.Session().Auth(&auth.UserIdentity{Username: "u1", Hostname: "%"}, nil, nil, nil))
	tkUser.MustExec("use test")

	tkUser.MustGetErrCode("insert into dst select c from src_restrict", errno.ErrAccessDeniedToMaskedColumn)
	tkUser.MustGetErrCode("update dst set c = (select c from src_restrict limit 1)", errno.ErrAccessDeniedToMaskedColumn)
	tkUser.MustExec("insert into dst values ('secret')")
	tkUser.MustGetErrCode("delete from dst where c = (select c from src_restrict limit 1)", errno.ErrAccessDeniedToMaskedColumn)

	tkUser.MustExec("insert into dst select c from src_none")
	tkUser.MustQuery("select c from dst order by c").Check(testkit.Rows("XXXXXX", "secret"))

	tkRoot.MustExec("insert into dst select c from src_restrict")
	tkRoot.MustExec("update dst set c = (select c from src_restrict limit 1)")
	tkRoot.MustExec("delete from dst where c = (select c from src_restrict limit 1)")
}

func TestMaskingPolicyRestrictOnConstantDerivedOutput(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table src_constant(c varchar(20))")
	tk.MustExec("create table dst_constant(c varchar(20))")
	tk.MustExec("insert into src_constant values ('secret')")
	tk.MustExec("create masking policy p on src_constant(c) as 'X' restrict on (insert_into_select)")
	for _, source := range []string{
		"select c from src_constant",
		"select concat(c, '!') as v from src_constant",
		"select v from (select concat(c, '!') as v from src_constant) d",
		"with x as (select concat(c, '!') as v from src_constant) select v from x",
	} {
		tk.MustGetErrCode("insert into dst_constant "+source, errno.ErrAccessDeniedToMaskedColumn)
	}
	tk.MustExec("insert into dst_constant select 'public' from src_constant")
	tk.MustExec("alter table src_constant modify masking policy p set restrict on none")
	tk.MustExec("insert into dst_constant select concat(c, '!') from src_constant")
	tk.MustQuery("select c from dst_constant order by c").Check(testkit.Rows("X!", "public"))
}

func TestMaskingPolicyRestrictOnNoneToggle(t *testing.T) {
	store, _ := testkit.CreateMockStoreAndDomain(t)
	tkRoot := testkit.NewTestKit(t, store)
	require.NoError(t, tkRoot.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "%"}, nil, nil, nil))
	tkRoot.MustExec("use test")

	tkRoot.MustExec("drop table if exists src_toggle, dst_toggle")
	tkRoot.MustExec("create table src_toggle(c varchar(20))")
	tkRoot.MustExec("create table dst_toggle(c varchar(20))")
	tkRoot.MustExec("insert into src_toggle values ('secret')")

	tkRoot.MustExec(`create masking policy p_toggle on src_toggle(c) as
		case when current_user() = 'root@%' then c else mask_full(c) end
		restrict on (insert_into_select) enable`)

	tkRoot.MustExec("create user if not exists 'u_toggle'@'%'")
	tkRoot.MustExec("grant select, insert on test.* to 'u_toggle'@'%'")

	tkUser := testkit.NewTestKit(t, store)
	require.NoError(t, tkUser.Session().Auth(&auth.UserIdentity{Username: "u_toggle", Hostname: "%"}, nil, nil, nil))
	tkUser.MustExec("use test")

	tkUser.MustGetErrCode("insert into dst_toggle select c from src_toggle", errno.ErrAccessDeniedToMaskedColumn)
	tkRoot.MustExec("alter table src_toggle modify masking policy p_toggle set restrict on none")
	tkUser.MustExec("insert into dst_toggle select c from src_toggle")
	tkUser.MustQuery("select c from dst_toggle").Check(testkit.Rows("XXXXXX"))
}

func TestMaskingPolicyUpdateDerivedTableRestrictions(t *testing.T) {
	store := testkit.CreateMockStore(t)
	root := testkit.NewTestKit(t, store)
	require.NoError(t, root.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "%"}, nil, nil, nil))
	root.MustExec("use test")
	root.MustExec("create table update_source(c varchar(20))")
	root.MustExec("create table update_target(c varchar(20))")
	root.MustExec("insert into update_source values ('secret')")
	root.MustExec("insert into update_target values ('unchanged')")
	root.MustExec("create masking policy p on update_source(c) as case when current_user()='root@%' then c else mask_full(c) end restrict on (update_select)")
	root.MustExec("create user derived_update_user")
	root.MustExec("grant select,update on test.* to derived_update_user")
	user := testkit.NewTestKit(t, store)
	require.NoError(t, user.Session().Auth(&auth.UserIdentity{Username: "derived_update_user", Hostname: "%"}, nil, nil, nil))
	user.MustExec("use test")
	for _, sql := range []string{
		"update update_target join (select c from update_source) s on true set update_target.c=s.c",
		"with s as (select c from update_source) update update_target join s on true set update_target.c=s.c",
	} {
		user.MustGetErrCode(sql, errno.ErrAccessDeniedToMaskedColumn)
		root.MustQuery("select c from update_target").Check(testkit.Rows("unchanged"))
	}
	user.MustExec("update update_target set c=concat(c,'!')")
	root.MustExec("update update_target join (select c from update_source) s on true set update_target.c=s.c")
	root.MustQuery("select c from update_target").Check(testkit.Rows("secret"))
}

func TestMaskingPolicyRestrictionSourceBindings(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create database source_db")
	tk.MustExec("use test")
	tk.MustExec("create table protected(c varchar(20))")
	tk.MustExec("create table source_db.protected(c varchar(20))")
	tk.MustExec("create table plain(c varchar(20))")
	tk.MustExec("create table binding_dst(c varchar(20))")
	tk.MustExec("insert into source_db.protected values ('public')")
	tk.MustExec("insert into plain values ('plain')")
	tk.MustExec("create masking policy p on protected(c) as mask_full(c) restrict on (insert_into_select)")
	tk.MustExec("insert into binding_dst with x as (select c from source_db.protected) select c from x")
	tk.MustExec("insert into binding_dst select protected.c from (select 'constant' as c from plain) protected")
	tk.MustQuery("select c from binding_dst order by c").Check(testkit.Rows("constant", "public"))
	tk.MustExec("create masking policy p on source_db.protected(c) as mask_full(c) restrict on (insert_into_select)")
	tk.MustGetErrCode("insert into binding_dst with x as (select c from source_db.protected) select c from x", errno.ErrAccessDeniedToMaskedColumn)
	tk.MustGetErrCode("insert into binding_dst select p.c from (select c from source_db.protected) p", errno.ErrAccessDeniedToMaskedColumn)
}

func TestMaskingPolicyRestrictOnInsertSelectStar(t *testing.T) {
	store, _ := testkit.CreateMockStoreAndDomain(t)
	tkRoot := testkit.NewTestKit(t, store)
	require.NoError(t, tkRoot.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "%"}, nil, nil, nil))
	tkRoot.MustExec("use test")

	tkRoot.MustExec("drop table if exists payment_details, payment_details_copy")
	tkRoot.MustExec("create table payment_details (id int primary key, customer_id int, card_no varchar(20), expiry_date date)")
	tkRoot.MustExec("insert into payment_details values (1, 1, '23233438477283', '2030-05-06')")
	tkRoot.MustExec(`create masking policy p_pan_mask on payment_details(card_no) as
		case when current_user() = 'root@%' then card_no else mask_partial(card_no, 6, 4, '*') end enable`)
	tkRoot.MustExec("alter table payment_details modify masking policy p_pan_mask set restrict on (insert_into_select)")
	tkRoot.MustExec("create table payment_details_copy like payment_details")

	tkRoot.MustExec("create user if not exists 'u_star'@'%'")
	tkRoot.MustExec("grant select, insert on test.* to 'u_star'@'%'")

	tkUser := testkit.NewTestKit(t, store)
	require.NoError(t, tkUser.Session().Auth(&auth.UserIdentity{Username: "u_star", Hostname: "%"}, nil, nil, nil))
	tkUser.MustExec("use test")
	tkUser.MustGetErrCode("insert into payment_details_copy select * from payment_details", errno.ErrAccessDeniedToMaskedColumn)
}

func TestMaskingPolicyRestrictRequiresIdentity(t *testing.T) {
	store := testkit.CreateMockStore(t)
	root := testkit.NewTestKit(t, store)
	require.NoError(t, root.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "%"}, nil, nil, nil))
	root.MustExec("use test")
	root.MustExec("create user 'u_restrict'@'%'")
	root.MustExec("grant select, insert, update, delete on test.* to 'u_restrict'@'%'")
	user := testkit.NewTestKit(t, store)
	require.NoError(t, user.Session().Auth(&auth.UserIdentity{Username: "u_restrict", Hostname: "%"}, nil, nil, nil))
	user.MustExec("use test")
	cases := []struct{ tp, value, masked string }{
		{"decimal(10,2)", "123.45", "mask_full(c)"},
		{"float", "123.45", "mask_full(c)"},
		{"double", "123.45", "mask_full(c)"},
		{"varchar(64)", "'secret'", "case when c like 'TIDB_MASKING_SENTINEL_%' then c else mask_full(c) end"},
	}
	for i, tc := range cases {
		src, dst := fmt.Sprintf("restrict_src_%d", i), fmt.Sprintf("restrict_dst_%d", i)
		root.MustExec(fmt.Sprintf("create table %s(c %s)", src, tc.tp))
		root.MustExec(fmt.Sprintf("create table %s(c %s)", dst, tc.tp))
		root.MustExec(fmt.Sprintf("insert into %s values (%s)", src, tc.value))
		root.MustExec(fmt.Sprintf("create masking policy p on %s(c) as case when current_user() = 'root@%%' then c else %s end restrict on (insert_into_select, update_select, delete_select) enable", src, tc.masked))
		user.MustGetErrCode(fmt.Sprintf("insert into %s select c from %s", dst, src), errno.ErrAccessDeniedToMaskedColumn)
		user.MustGetErrCode(fmt.Sprintf("update %s set c = (select c from %s limit 1)", dst, src), errno.ErrAccessDeniedToMaskedColumn)
		user.MustGetErrCode(fmt.Sprintf("delete from %s where c = (select c from %s limit 1)", dst, src), errno.ErrAccessDeniedToMaskedColumn)
		root.MustExec(fmt.Sprintf("insert into %s select c from %s", dst, src))
	}
}

func TestMaskingPolicyRestrictRoleBranches(t *testing.T) {
	for _, instance := range []bool{false, true} {
		t.Run(fmt.Sprint(instance), func(t *testing.T) {
			store := testkit.CreateMockStore(t)
			root := testkit.NewTestKit(t, store)
			root.MustExec("create user restrict_role_user")
			root.MustExec("create role restrict_unmask_role")
			root.MustExec("grant restrict_unmask_role to restrict_role_user")
			root.MustExec("grant select,insert,update,delete on test.* to restrict_role_user")
			root.MustExec("create table test.role_src(c varchar(20))")
			root.MustExec("create table test.role_dst(c varchar(20))")
			root.MustExec("insert into test.role_src values ('secret')")
			root.MustExec("create masking policy p on test.role_src(c) as case when current_role() != 'NONE' then c else mask_full(c) end restrict on (insert_into_select,update_select,delete_select)")
			user := testkit.NewTestKit(t, store)
			require.NoError(t, user.Session().Auth(&auth.UserIdentity{Username: "restrict_role_user", Hostname: "%"}, nil, nil, nil))
			user.MustExec("set tidb_enable_plan_cache_for_subquery=1")
			ctx := context.Background()
			if instance {
				ctx = context.WithValue(ctx, core.PlanCacheKeyEnableInstancePlanCache{}, true)
			}
			for _, sql := range []string{
				"insert into test.role_dst select c from test.role_src",
				"update test.role_dst set c=c where c in (select c from test.role_src)",
				"delete from test.role_dst where c in (select c from test.role_src)",
			} {
				user.MustExec("set role all")
				user.MustExecWithContext(ctx, "prepare st from '"+sql+"'")
				for range 2 {
					user.MustExecWithContext(ctx, "execute st")
				}
				user.MustQueryWithContext(ctx, "select @@last_plan_from_cache").Check(testkit.Rows("1"))
				user.MustExec("set role none")
				_, err := user.ExecWithContext(ctx, "execute st")
				require.Error(t, err)
				require.ErrorContains(t, err, "Access to masked column")
				user.MustExec("set role all")
				user.MustExecWithContext(ctx, "execute st")
				user.MustQueryWithContext(ctx, "select @@last_plan_from_cache").Check(testkit.Rows("1"))
				user.MustExec("deallocate prepare st")
			}
		})
	}
}

func TestMaskingPolicyRestrictInstancePlanCache(t *testing.T) {
	for _, prepared := range []bool{false, true} {
		t.Run(fmt.Sprint("prepared=", prepared), func(t *testing.T) {
			store := testkit.CreateMockStore(t)
			root := testkit.NewTestKit(t, store)
			root.MustExec("create user 'restrict_host_user'@'%'")
			root.MustExec("create role restrict_host_role")
			root.MustExec("grant restrict_host_role to 'restrict_host_user'@'%'")
			root.MustExec("grant select,insert on test.* to 'restrict_host_user'@'%'")
			root.MustExec("create table test.host_src(c varchar(64))")
			root.MustExec("create table test.host_dst(c varchar(64))")
			root.MustExec("insert into test.host_src values ('secret')")
			root.MustExec("create masking policy p on test.host_src(c) as case when user()='restrict_host_user@192.0.2.1' or current_role()!='NONE' then c else mask_full(c) end restrict on (insert_into_select)")
			ctx := context.WithValue(context.Background(), core.PlanCacheKeyEnableInstancePlanCache{}, true)
			sql := "insert into test.host_dst select c from test.host_src"
			for sessionIdx, host := range []string{"192.0.2.1", "192.0.2.2", "192.0.2.1"} {
				tk := testkit.NewTestKit(t, store)
				require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "restrict_host_user", Hostname: host}, nil, nil, nil))
				executeSQL := sql
				tk.MustExec("set role all")
				if prepared {
					tk.MustExecWithContext(ctx, "prepare st from '"+sql+"'")
					executeSQL = "execute st"
				} else {
					tk.MustExec("set tidb_enable_non_prepared_plan_cache=1")
					tk.MustExec("set tidb_enable_non_prepared_plan_cache_for_dml=1")
					if sessionIdx == 1 {
						// Build the session-local statement descriptor before revoking access.
						tk.MustExecWithContext(ctx, executeSQL)
						tk.MustQueryWithContext(ctx, "select @@last_plan_from_cache").Check(testkit.Rows("1"))
					}
				}
				tk.MustExec("set role none")
				cloned := false
				execCtx := context.WithValue(ctx, core.PlanCacheKeyTestClone{}, func(base.Plan, base.Plan) { cloned = true })
				if sessionIdx == 1 {
					_, err := tk.ExecWithContext(execCtx, executeSQL)
					require.ErrorContains(t, err, "Access to masked column")
					require.True(t, cloned, "authorization must run after looking up the other session's cached plan")
					continue
				}
				for range 2 {
					tk.MustExecWithContext(execCtx, executeSQL)
				}
				require.True(t, cloned)
				tk.MustQueryWithContext(ctx, "select @@last_plan_from_cache").Check(testkit.Rows("1"))
			}
			rows := testkit.Rows("secret", "secret", "secret", "secret")
			if !prepared {
				rows = append(rows, []any{"secret"})
			}
			root.MustQuery("select c from test.host_dst").Check(rows)
		})
	}
}

func TestMaskingPolicyRestrictAggregateSources(t *testing.T) {
	store := testkit.CreateMockStore(t)
	root := testkit.NewTestKit(t, store)
	require.NoError(t, root.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "%"}, nil, nil, nil))
	root.MustExec("use test")
	root.MustExec("create table src_agg(c varchar(20))")
	root.MustExec("create table dst_agg(c varchar(20))")
	root.MustExec("insert into src_agg values ('secret')")
	root.MustExec("insert into dst_agg values ('secret')")
	root.MustExec("create masking policy p on src_agg(c) as case when current_user()='root@%' then c else mask_full(c) end restrict on (insert_into_select, update_select, delete_select)")
	root.MustExec("create user aggregate_user")
	root.MustExec("grant select,insert,update,delete on test.* to aggregate_user")
	user := testkit.NewTestKit(t, store)
	require.NoError(t, user.Session().Auth(&auth.UserIdentity{Username: "aggregate_user", Hostname: "%"}, nil, nil, nil))
	user.MustExec("use test")
	for _, agg := range []string{"max", "min"} {
		for _, sql := range []string{
			"delete from dst_agg where c = (select " + agg + "(c) from src_agg)",
			"update dst_agg set c=c where c = (select " + agg + "(c) from src_agg)",
			"insert into dst_agg select " + agg + "(c) from src_agg",
		} {
			user.MustGetErrCode(sql, errno.ErrAccessDeniedToMaskedColumn)
		}
	}
	root.MustExec("delete from dst_agg where c = (select max(c) from src_agg)")
	root.MustQuery("select count(*) from dst_agg").Check(testkit.Rows("0"))
}

func TestMaskingPolicyRestrictUsesScanSource(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create database restrict_archive")
	tk.MustExec("create database restrict_app")
	tk.MustExec("use restrict_app")
	tk.MustExec("create table restrict_archive.items(c varchar(20))")
	tk.MustExec("create table items(c varchar(20))")
	tk.MustExec("create table plain(c varchar(20))")
	tk.MustExec("create table dst(c varchar(20))")
	tk.MustExec("insert into restrict_archive.items values ('public')")
	tk.MustExec("insert into items values ('secret')")
	tk.MustExec("insert into plain values ('public')")
	tk.MustExec("create masking policy p on items(c) as 'X' restrict on (insert_into_select)")
	tk.MustExec("create view v_items as select c from items")

	// Names that match the protected table without reading it are not restricted.
	for _, source := range []string{
		// A CTE over the table of the same name in another database.
		"with x as (select c from restrict_archive.items) select c from x",
		"with x as (select c from restrict_archive.items) select c from x union all select c from x",
		"select c from restrict_archive.items",
		"select c from (select c from restrict_archive.items) d",
		// A derived table or a CTE named after the protected table.
		"select items.c from (select 'public' as c from plain) as items",
		"select c from (select 'public' as c from plain) as items",
		"select items.c from (select c from plain) as items",
		"select items.c from plain as items",
		"with items as (select c from plain) select c from items",
	} {
		tk.MustExec("insert into dst " + source)
	}
	tk.MustQuery("select distinct c from dst").Check(testkit.Rows("public"))

	// Reads of the protected column stay restricted under any name.
	for _, source := range []string{
		"select c from items",
		"select plain.c from items as plain",
		"select c from restrict_app.items",
		"with x as (select c from items) select c from x",
		"with x as (select c from items) select c from x union all select c from x",
		"with plain as (select concat(c, '') as c from items) select c from plain",
		"select d.v from (select concat(c, '!') as v from items) d",
		"select c from v_items",
		"select max(c) from items",
		"select l.c from items l join plain r using (c)",
		"select r.c from plain l natural join items r",
		"select c from items union all select c from items",
		"select c from items group by c with rollup",
	} {
		tk.MustGetErrCode("insert into dst "+source, errno.ErrAccessDeniedToMaskedColumn)
	}
	tk.MustExec("create temporary table items(c varchar(20))")
	tk.MustExec("insert into dst select c from items")
	tk.MustGetErrCode("insert into dst select c from v_items", errno.ErrAccessDeniedToMaskedColumn)
}

func TestMaskingPolicyRestrictTightenedAfterPrepare(t *testing.T) {
	store := testkit.CreateMockStore(t)
	root := testkit.NewTestKit(t, store)
	require.NoError(t, root.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "%"}, nil, nil, nil))
	root.MustExec("use test")
	root.MustExec("create table src_tighten(id int primary key, c varchar(20))")
	root.MustExec("create table dst_tighten(id int primary key, c varchar(20))")
	root.MustExec("insert into src_tighten values (1, 'secret')")
	root.MustExec("insert into dst_tighten values (1, 'old'), (2, 'secret')")
	root.MustExec(`create masking policy p_tighten on src_tighten(c) as
		case when current_user() = 'root@%' then c else mask_full(c) end restrict on none enable`)
	root.MustExec("create user 'u_tighten'@'%'")
	root.MustExec("grant select, insert, update, delete on test.* to 'u_tighten'@'%'")

	for _, tc := range []struct {
		restrictOn, sql string
		cacheable       bool
	}{
		{"insert_into_select", "insert into dst_tighten select id + 10, c from src_tighten", true},
		// Keep the scalar form as an uncacheable control; the JOIN form must hit.
		{"update_select", "update dst_tighten set c = (select c from src_tighten where id = 1) where id = 1", false},
		{"update_select", "update dst_tighten d join (select id,c from src_tighten) s on d.id=s.id set d.c=s.c", true},
		{"delete_select", "delete from dst_tighten where c in (select c from src_tighten)", true},
	} {
		for _, planCache := range []string{"1", "0"} {
			t.Run(tc.sql+"/plan_cache="+planCache, func(t *testing.T) {
				// Bound to the subtest, so a failure does not stop the other subtests.
				root := testkit.NewTestKit(t, store)
				require.NoError(t, root.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "%"}, nil, nil, nil))
				root.MustExec("use test")
				root.MustExec("alter table src_tighten modify masking policy p_tighten set restrict on none")
				user := testkit.NewTestKit(t, store)
				t.Cleanup(user.Session().Close)
				require.NoError(t, user.Session().Auth(&auth.UserIdentity{Username: "u_tighten", Hostname: "%"}, nil, nil, nil))
				user.MustExec("use test")
				user.MustExec("set tidb_enable_prepared_plan_cache = " + planCache)
				user.MustExec("begin")
				user.MustExec("prepare st from '" + tc.sql + "'")
				user.MustExec("execute st")
				user.MustExec("rollback")
				user.MustExec("begin")
				user.MustExec("execute st")
				cacheHit := user.MustQuery("select @@last_plan_from_cache")
				user.MustExec("rollback")
				expectedHit := "0"
				if tc.cacheable {
					expectedHit = planCache
				}
				cacheHit.Check(testkit.Rows(expectedHit))
				// A statement prepared while the operation was permitted must
				// observe a restriction added afterwards.
				root.MustExec("alter table src_tighten modify masking policy p_tighten set restrict on (" + tc.restrictOn + ")")
				before := root.MustQuery("select * from dst_tighten order by id").Rows()
				user.MustGetErrCode("execute st", errno.ErrAccessDeniedToMaskedColumn)
				user.MustGetErrCode(tc.sql, errno.ErrAccessDeniedToMaskedColumn)
				root.MustQuery("select * from dst_tighten order by id").Check(before)
			})
		}
	}
}

func TestMaskingPolicyUpdateRestrictOnDirtyAndCachedTable(t *testing.T) {
	store := testkit.CreateMockStore(t)
	root := testkit.NewTestKit(t, store)
	require.NoError(t, root.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "%"}, nil, nil, nil))
	root.MustExec("use test")
	root.MustExec("create user union_scan_user")
	root.MustExec("grant select,insert,update on test.* to union_scan_user")
	for _, table := range []string{"t_dirty_update", "t_cached_update"} {
		root.MustExec("create table " + table + "(id int primary key, c varchar(20), n varchar(20))")
		root.MustExec("insert into " + table + " values (1,'secret','x')")
		root.MustExec("create masking policy p on " + table + "(c) as case when current_user()='root@%' then c else mask_full(c) end restrict on (update_select)")
	}
	root.MustExec("alter table t_cached_update cache")
	user := testkit.NewTestKit(t, store)
	require.NoError(t, user.Session().Auth(&auth.UserIdentity{Username: "union_scan_user", Hostname: "%"}, nil, nil, nil))
	user.MustExec("use test")
	const update = "update %s set n = 'y' where c = 'secret'"
	// A plain target-table read keeps ordinary UPDATE semantics. That must not
	// depend on the table being read through a union scan, as a table that is
	// dirty in the transaction or cached is.
	user.MustExec(fmt.Sprintf(update, "t_dirty_update"))
	user.MustExec("begin")
	user.MustExec("insert into t_dirty_update values (2,'other','x')")
	user.MustExec(fmt.Sprintf(update, "t_dirty_update"))
	user.MustExec("rollback")
	for range 3 {
		user.MustQuery("select id from t_cached_update").Check(testkit.Rows("1"))
	}
	user.MustExec(fmt.Sprintf(update, "t_cached_update"))
	// A derived table over the same dirty table is still a SELECT source.
	user.MustExec("begin")
	user.MustExec("insert into t_dirty_update values (3,'other','x')")
	user.MustGetErrCode("update t_cached_update d join (select id, c from t_dirty_update) s on d.id = s.id set d.n = s.c", errno.ErrAccessDeniedToMaskedColumn)
	user.MustExec("rollback")
}

func TestMaskingPolicyDeleteRestrictOnFromSources(t *testing.T) {
	store := testkit.CreateMockStore(t)
	root := testkit.NewTestKit(t, store)
	require.NoError(t, root.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "%"}, nil, nil, nil))
	root.MustExec("use test")
	root.MustExec("create table delete_src(c varchar(20))")
	root.MustExec("create table delete_dst(c varchar(20))")
	root.MustExec("insert into delete_src values ('secret')")
	root.MustExec("insert into delete_dst values ('secret')")
	root.MustExec("create view delete_view as select c from delete_src")
	root.MustExec("create masking policy p on delete_src(c) as case when current_user()='root@%' then c else mask_full(c) end restrict on (delete_select)")
	root.MustExec("create user delete_source_user")
	root.MustExec("grant select,delete on test.* to delete_source_user")
	user := testkit.NewTestKit(t, store)
	require.NoError(t, user.Session().Auth(&auth.UserIdentity{Username: "delete_source_user", Hostname: "%"}, nil, nil, nil))
	user.MustExec("use test")
	for _, sql := range []string{
		"delete d from delete_dst d join (select c from delete_src) s on d.c=s.c",
		"delete d from delete_dst d join delete_view s on d.c=s.c",
		"with s as (select c from delete_src) delete d from delete_dst d join s on d.c=s.c",
		"with s as (select c from delete_src union all select c from delete_src) delete d from delete_dst d join s on d.c=s.c",
	} {
		user.MustGetErrCode(sql, errno.ErrAccessDeniedToMaskedColumn)
		root.MustQuery("select * from delete_dst").Check(testkit.Rows("secret"))
		root.MustExec("begin")
		root.MustExec(sql)
		root.MustQuery("select * from delete_dst").Check(testkit.Rows())
		root.MustExec("rollback")
	}
	user.MustExec("delete d from delete_dst d join (select 'secret' as c from delete_src) s on d.c=s.c")
	root.MustQuery("select * from delete_dst").Check(testkit.Rows())
	user.MustExec("delete from delete_src where c='secret'")
}

func TestMaskingPolicyScalarSemiJoinLineage(t *testing.T) {
	tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
	tk.MustExec("use test")
	tk.MustExec("create table semi_source(c varchar(20))")
	tk.MustExec("insert into semi_source values('secret')")
	tk.MustExec("create table semi_target(v int)")
	tk.MustExec("create masking policy p on semi_source(c) as mask_full(c) restrict on(insert_into_select)")
	for i, expr := range []string{"c in(select 'secret')", "c not in(select 'secret')", "c=any(select 'secret')"} {
		tk.MustGetErrCode("insert into semi_target select "+expr+" from semi_source", errno.ErrAccessDeniedToMaskedColumn)
		require.ErrorContains(t, tk.ExecToErr("select "+expr+" from semi_source"), "masking policy cannot be preserved")
		expected := testkit.Rows("1")
		if i == 1 {
			expected = testkit.Rows()
		}
		tk.MustQuery("select 1 from semi_source where " + expr).Check(expected)
	}
	tk.MustQuery("select * from semi_target").Check(testkit.Rows())
	tk.MustExec("alter table semi_source disable masking policy p")
	tk.MustExec("insert into semi_target select c in(select 'secret') from semi_source")
	tk.MustQuery("select * from semi_target").Check(testkit.Rows("1"))
}

func TestMaskingPolicyRestrictOnJoinOnSubquery(t *testing.T) {
	store := testkit.CreateMockStore(t)
	root := testkit.NewTestKit(t, store)
	require.NoError(t, root.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "%"}, nil, nil, nil))
	root.MustExec("use test")
	root.MustExec("create table on_src(c varchar(20))")
	root.MustExec("create table on_dst(c varchar(20), n int)")
	root.MustExec("create table on_dummy(id int)")
	root.MustExec("insert into on_src values ('secret')")
	root.MustExec("insert into on_dst values ('secret', 0)")
	root.MustExec("insert into on_dummy values (1)")
	root.MustExec("create masking policy p on on_src(c) as case when current_user()='root@%' then c else mask_full(c) end restrict on (update_select, delete_select)")
	root.MustExec("create user join_on_user")
	root.MustExec("grant select,update,delete on test.* to join_on_user")
	user := testkit.NewTestKit(t, store)
	require.NoError(t, user.Session().Auth(&auth.UserIdentity{Username: "join_on_user", Hostname: "%"}, nil, nil, nil))
	user.MustExec("use test")

	// Uncorrelated subqueries are evaluated while the ON clause is rewritten;
	// correlated ones are not supported there and must not leak either.
	subqueries := []string{
		"d.c = (select max(c) from on_src)",
		"d.c = (select min(c) from on_src)",
		"d.c = (select (select max(c) from on_src))",
		"d.c in (select c from on_src)",
		"d.c in (select s.c from on_src s where s.c = d.c)",
		"d.c = (select max(s.c) from on_src s where s.c = d.c)",
	}
	updates := make([]string, 0, len(subqueries)+2)
	deletes := make([]string, 0, len(subqueries)+2)
	for _, cond := range subqueries {
		updates = append(updates, "update on_dst d join on_dummy x on "+cond+" set d.n = 1")
		deletes = append(deletes, "delete d from on_dst d join on_dummy x on "+cond)
	}
	// The other clauses of a write statement that can run a subquery.
	updates = append(updates,
		"update on_dst d set d.n = 1 where d.c = (select max(c) from on_src)",
		"update on_dst d set d.n = 1 order by d.c = (select max(c) from on_src) limit 1")
	deletes = append(deletes,
		"delete from on_dst where c = (select max(c) from on_src)",
		"delete from on_dst order by c = (select max(c) from on_src) limit 1")
	// A restricted statement is denied before it runs. An unrestricted one
	// either runs or, for an unsupported form, fails for that other reason.
	check := func(sqls []string, denied bool) {
		for _, sql := range sqls {
			err := user.ExecToErr(sql)
			if denied {
				require.ErrorContains(t, err, "Access to masked column", sql)
				root.MustQuery("select * from on_dst").Check(testkit.Rows("secret 0"))
				continue
			}
			if err != nil {
				require.ErrorContains(t, err, "ON condition doesn't support subqueries yet", sql)
			}
			root.MustExec("delete from on_dst")
			root.MustExec("insert into on_dst values ('secret', 0)")
		}
	}
	check(updates, true)
	check(deletes, true)
	// A user the policy does not mask is not restricted.
	root.MustExec(updates[0])
	root.MustQuery("select * from on_dst").Check(testkit.Rows("secret 1"))
	root.MustExec("update on_dst set n = 0")

	// Each option restricts only its own statement type.
	root.MustExec("alter table on_src modify masking policy p set restrict on (update_select)")
	check(updates, true)
	check(deletes, false)
	root.MustExec("alter table on_src modify masking policy p set restrict on (delete_select)")
	check(deletes, true)
	check(updates, false)

	// A disabled policy restricts nothing.
	root.MustExec("alter table on_src modify masking policy p set restrict on (update_select, delete_select)")
	root.MustExec("alter table on_src disable masking policy p")
	user.MustExec("update on_dst d join on_dummy x on d.c = (select max(c) from on_src) set d.n = 1")
	root.MustQuery("select * from on_dst").Check(testkit.Rows("secret 1"))
	user.MustExec("delete d from on_dst d join on_dummy x on d.c = (select max(c) from on_src)")
	root.MustQuery("select * from on_dst").Check(testkit.Rows())
}

func TestMaskingPolicySequenceStateWrite(t *testing.T) {
	store := testkit.CreateMockStore(t)
	root := testkit.NewTestKit(t, store)
	require.NoError(t, root.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "%"}, nil, nil, nil))
	root.MustExec("use test")
	root.MustExec("create table seq_src(n bigint, plain bigint)")
	root.MustExec("insert into seq_src values (424242, 200)")
	root.MustExec("create masking policy p on seq_src(n) as case when current_user() = 'root@%' then n else mask_null(n) end enable")
	root.MustExec("create user seq_reader")
	root.MustExec("grant select on test.seq_src to seq_reader")
	user := testkit.NewTestKit(t, store)
	require.NoError(t, user.Session().Auth(&auth.UserIdentity{Username: "seq_reader", Hostname: "%"}, nil, nil, nil))
	user.MustExec("use test")
	user.MustExec("set session tidb_enable_non_prepared_plan_cache = off")

	for _, restrict := range []string{"none", "(insert_into_select, update_select, delete_select, ctas)"} {
		root.MustExec("alter table seq_src modify masking policy p set restrict on " + restrict)
		root.MustExec("create sequence mask_seq start with 1 increment by 1 nocache nocycle")
		root.MustExec("grant insert on test.mask_seq to seq_reader")
		user.MustQuery("select n from seq_src").Check(testkit.Rows("<nil>"))

		// Generic function calls accept expressions for both sequence arguments.
		for i, sql := range []string{
			"select 1 from seq_src where `setval`('test.mask_seq', n) > 0",
			"select 1 from seq_src where `SETVAL`('test.mask_seq', n + 1) > 0",
			"select 1 from seq_src order by `setval`('test.mask_seq', n)",
			"select 1 from (select n from seq_src) d where `setval`('test.mask_seq', d.n) > 0",
			"select 1 from seq_src where `setval`(cast(n as char), 1) > 0",
		} {
			require.ErrorContains(t, user.ExecToErr(sql), "masking policy cannot be preserved through SETVAL", sql)
			// Rejection must precede any sequence update. Only this NEXTVAL advances it.
			user.MustQuery("select nextval(mask_seq)").Check(testkit.Rows(fmt.Sprint(i + 1)))
		}

		// Constants and unprotected columns still work with only INSERT on the sequence.
		user.MustQuery("select setval(mask_seq, 100)").Check(testkit.Rows("100"))
		user.MustQuery("select nextval(mask_seq)").Check(testkit.Rows("101"))
		user.MustQuery("select 1 from seq_src where `setval`('test.mask_seq', plain) > 0").Check(testkit.Rows("1"))
		user.MustQuery("select nextval(mask_seq)").Check(testkit.Rows("201"))

		// A policy-exempt session and a disabled policy preserve ordinary writes.
		root.MustQuery("select 1 from seq_src where `setval`('test.mask_seq', n) > 0").Check(testkit.Rows("1"))
		user.MustQuery("select nextval(mask_seq)").Check(testkit.Rows("424243"))
		root.MustExec("alter table seq_src disable masking policy p")
		user.MustQuery("select 1 from seq_src where `setval`('test.mask_seq', n + 10) > 0").Check(testkit.Rows("1"))
		user.MustQuery("select nextval(mask_seq)").Check(testkit.Rows("424253"))
		root.MustExec("alter table seq_src enable masking policy p")
		root.MustExec("drop sequence mask_seq")
	}

	// Reusing a plan built while the policy exempts the session must not skip
	// the state-write check after its roles change.
	root.MustExec("create sequence mask_seq start with 1 increment by 1 nocache nocycle")
	root.MustExec("grant insert on test.mask_seq to seq_reader")
	root.MustExec("create role seq_unmask")
	root.MustExec("grant seq_unmask to seq_reader")
	root.MustExec("alter table seq_src modify masking policy p set expression = case when current_role() != 'NONE' then n else mask_null(n) end")
	for _, nonPrepared := range []bool{false, true} {
		user.MustExec(fmt.Sprintf("set session tidb_enable_non_prepared_plan_cache = %t", nonPrepared))
		user.MustExec("set role all")
		sql := "select 1 from seq_src where `setval`('test.mask_seq', n) > 0"
		if !nonPrepared {
			user.MustExec("prepare seq_write from 'select 1 from seq_src where `setval`(''test.mask_seq'', n) > 0'")
			sql = "execute seq_write"
		}
		for range 2 {
			user.MustQuery(sql)
		}
		user.MustExec("set role none")
		require.ErrorContains(t, user.ExecToErr(sql), "masking policy cannot be preserved through SETVAL")
	}

	// View definitions are absent from the outer prepared AST. Their SETVAL
	// calls must still prevent caching, including through another view.
	root.MustExec("grant seq_unmask to root")
	root.MustExec("set role all")
	root.MustExec("create view seq_write_view as select 1 as v from seq_src where `setval`('test.mask_seq', n) > 0")
	root.MustExec("create view seq_write_nested as select * from seq_write_view")
	root.MustExec("create view seq_plain_view as select 1 as v from seq_src where `setval`('test.mask_seq', plain) > 0")
	root.MustExec("create view seq_const_view as select setval(mask_seq, 100) as v")
	root.MustExec("create view seq_read_view as select plain from seq_src")
	for _, view := range []string{"seq_write_view", "seq_write_nested", "seq_plain_view", "seq_const_view", "seq_read_view"} {
		root.MustExec("grant select on test." + view + " to seq_reader")
	}
	user.MustExec("set session tidb_enable_prepared_plan_cache = on")
	protectedValue := 500000
	for _, instance := range []bool{false, true} {
		ctx := context.Background()
		if instance {
			ctx = context.WithValue(ctx, core.PlanCacheKeyEnableInstancePlanCache{}, true)
		}
		for _, force := range []string{"OFF", "ON"} {
			user.MustExec(fmt.Sprintf("set session tidb_opt_fix_control = '49736:%s'", force))
			for _, tc := range []struct {
				sql    string
				inView bool
			}{
				{"select 1 from seq_src where `setval`('test.mask_seq', n) > 0", false},
				{"select * from seq_write_view", true},
				{"select * from seq_write_nested", true},
			} {
				protectedValue += 100
				root.MustExec(fmt.Sprintf("update seq_src set n = %d", protectedValue))
				user.MustExec("set role all")
				user.MustExecWithContext(ctx, "prepare seq_view_write from '"+strings.ReplaceAll(tc.sql, "'", "''")+"'")
				for range 2 {
					user.MustQueryWithContext(ctx, "execute seq_view_write")
				}
				user.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
				root.MustQuery("select nextval(mask_seq)").Check(testkit.Rows(fmt.Sprint(protectedValue + 1)))

				// Change the source value so an unchecked write would advance the
				// sequence. Rejection must leave it at the preceding NEXTVAL.
				root.MustExec(fmt.Sprintf("update seq_src set n = %d", protectedValue+10))
				user.MustExec("set role none")
				_, err := user.ExecWithContext(ctx, "execute seq_view_write")
				if tc.inView {
					require.True(t, plannererrors.ErrViewInvalid.Equal(err), "%v", err)
				} else {
					require.ErrorContains(t, err, "masking policy cannot be preserved through SETVAL")
				}
				root.MustQuery("select nextval(mask_seq)").Check(testkit.Rows(fmt.Sprint(protectedValue + 2)))
				user.MustExec("deallocate prepare seq_view_write")
			}

			// Constants and unprotected values stay usable without caching.
			// An ordinary view remains a positive control for cache hits.
			for _, tc := range []struct {
				view, fromCache string
			}{
				{"seq_plain_view", "0"},
				{"seq_const_view", "0"},
				{"seq_read_view", "1"},
			} {
				user.MustExecWithContext(ctx, "prepare seq_view_read from 'select * from "+tc.view+"'")
				for range 2 {
					user.MustQueryWithContext(ctx, "execute seq_view_read")
				}
				user.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows(tc.fromCache))
				user.MustExec("deallocate prepare seq_view_read")
			}
		}
	}
}

func TestMaskingPolicyUserVarAssignment(t *testing.T) {
	store := testkit.CreateMockStore(t)
	root := testkit.NewTestKit(t, store)
	require.NoError(t, root.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "%"}, nil, nil, nil))
	root.MustExec("use test")
	root.MustExec("create table uv_src(id int primary key, c varchar(20), n bigint)")
	root.MustExec("insert into uv_src values (1, 'secret', 424242)")
	root.MustExec("create table uv_pub(id int primary key, v varchar(20))")
	root.MustExec("insert into uv_pub values (1, 'pub')")
	root.MustExec("create view uv_view as select id, c from uv_src")
	root.MustExec("create masking policy p on uv_src(c) as case when current_user() = 'root@%' then c else mask_full(c) end enable")
	root.MustExec("create masking policy pn on uv_src(n) as case when current_user() = 'root@%' then n else 0 end enable")
	root.MustExec("create user uv_select")
	root.MustExec("grant select on test.* to uv_select")
	root.MustExec("create user uv_dml")
	root.MustExec("grant select, insert, update, delete on test.* to uv_dml")
	user := testkit.NewTestKit(t, store)
	require.NoError(t, user.Session().Auth(&auth.UserIdentity{Username: "uv_select", Hostname: "%"}, nil, nil, nil))
	user.MustExec("use test")
	dml := testkit.NewTestKit(t, store)
	require.NoError(t, dml.Session().Auth(&auth.UserIdentity{Username: "uv_dml", Hostname: "%"}, nil, nil, nil))
	dml.MustExec("use test")

	const notPreserved = "masking policy cannot be preserved through "
	selects := []string{
		"select 1 from uv_src where length(@leak := c) > 0",
		"select 1 from uv_src where id = 1 and length(@leak := c) > 0",
		"select 1 from uv_src where (@leak := substr(c, 1, 3)) is not null",
		"select 1 from uv_src where (@leak := (@x := c)) is not null",
		"select 1 from uv_src a join uv_pub b on (@leak := a.c) is not null",
		"select 1 from uv_pub b left join uv_src a on (@leak := a.c) is not null",
		"select 1 from uv_src join uv_pub using (id) where (@leak := c) is not null",
		"select 1 from uv_src group by id having (@leak := max(c)) is not null",
		"select 1 from uv_src having (@leak := group_concat(c)) is not null",
		"select 1 from uv_src group by (@leak := c)",
		"select 1 from uv_src order by (@leak := c)",
		"select row_number() over (partition by (@leak := c)) from uv_src",
		"select row_number() over (order by (@leak := c)) from uv_src",
		"select 1 from dual where exists (select 1 from uv_src where (@leak := c) is not null)",
		"select 1 from dual where (select count(*) from uv_src where (@leak := c) is not null) > 0",
		"select 1 from uv_pub where 1 in (select id from uv_src where (@leak := c) is not null)",
		"select 1 from uv_src where (select @leak := uv_src.c) is not null",
		"select 1 from uv_src where exists (select 1 from uv_pub where (@leak := uv_src.c) is not null)",
		"with x as (select c from uv_src) select 1 from x where (@leak := c) is not null",
		"with x as (select c from uv_src where (@leak := c) is not null) select 1 from x",
		"select 1 from (select c from uv_src where (@leak := c) is not null) d",
		"select 1 from (select concat(c, '') d from uv_src) x where (@leak := d) is not null",
		"select 1 from (select c from uv_src union all select v from uv_pub) d where (@leak := c) is not null",
		"select 1 from (select max(c) over () m from uv_src) d where (@leak := m) is not null",
		"select 1 from (select @leak := c as x from uv_src) d",
		"select 1 from uv_view where (@leak := c) is not null",
		"select 1 from uv_pub union all select 1 from uv_src where (@leak := c) is not null",
		"do (select 1 from uv_src where (@leak := c) is not null)",
		"prepare st from 'select 1 from uv_src where length(@leak := c) > 0'",
		"explain analyze select 1 from uv_src where length(@leak := c) > 0",
		"select 1 from uv_src where setvar('leak', c) is not null",
		"select 1 from uv_src where last_insert_id(n) > 0",
		"select 1 from uv_src order by last_insert_id(n)",
		"select last_insert_id(n) from uv_src",
		// The result field itself was already rejected.
		"select @leak := c from uv_src",
		"select count(@leak := c) from uv_src",
	}
	dmls := []string{
		"update uv_src set n = n where (@leak := c) is not null",
		"update uv_src set n = n + 0 * length(@leak := c)",
		"update uv_pub set v = 'pub' where exists (select 1 from uv_src where (@leak := c) is not null)",
		"update uv_pub, uv_src set uv_pub.v = 'pub' where (@leak := uv_src.c) is not null",
		"delete from uv_src where (@leak := c) = 'nomatch'",
		"delete uv_pub from uv_pub, uv_src where (@leak := uv_src.c) = 'nomatch'",
		"insert into uv_pub select 5, 'x' from uv_src where (@leak := c) = 'nomatch'",
		"replace into uv_pub select 5, 'x' from uv_src where (@leak := c) = 'nomatch'",
		"insert into uv_src(id) values (1) on duplicate key update n = n + 0 * length(@leak := c)",
		"insert into uv_src(id) values (1) on duplicate key update n = last_insert_id(n)",
	}
	rejected := func(tk *testkit.TestKit, sqls []string, restricted bool) {
		for _, sql := range sqls {
			tk.MustExec("set @leak = null, @x = null")
			tk.MustQuery("select last_insert_id(1)")
			err := tk.ExecToErr(sql)
			if restricted {
				// RESTRICT ON may deny the statement first.
				require.Error(t, err, sql)
			} else {
				require.ErrorContains(t, err, notPreserved, sql)
			}
			tk.MustQuery("select @leak, @x, last_insert_id()").Check(testkit.Rows("<nil> <nil> 1"))
		}
	}
	for _, restrict := range []string{"none", "(insert_into_select, update_select, delete_select)"} {
		root.MustExec("alter table uv_src modify masking policy p set restrict on " + restrict)
		root.MustExec("alter table uv_src modify masking policy pn set restrict on " + restrict)
		rejected(user, selects, false)
		rejected(dml, dmls, restrict != "none")
		require.ErrorContains(t, user.ExecToErr(selects[0]), notPreserved+"user variable assignment")
		require.ErrorContains(t, user.ExecToErr("select 1 from uv_src where last_insert_id(n) > 0"), notPreserved+"LAST_INSERT_ID")

		// An assigned scalar subquery is a stored value and masks its own result.
		for _, sql := range []string{
			"select 1 from uv_pub where (@leak := (select max(c) from uv_src)) is not null",
			"select 1 from uv_pub where (@leak := (select c from uv_src where uv_src.id = uv_pub.id)) is not null",
			"select 1 from uv_pub group by (@leak := (select max(c) from uv_src))",
			"select @leak := (select c from uv_src where id = 1)",
		} {
			user.MustExec("set @leak = null")
			user.MustQuery(sql)
			user.MustQuery("select @leak").Check(testkit.Rows("XXXXXX"))
		}
		user.MustQuery("select 1 from uv_pub where last_insert_id((select max(n) from uv_src)) >= 0").Check(testkit.Rows("1"))
		// Master evaluates LAST_INSERT_ID(0) here, as it does for a constant
		// scalar subquery without policies. Keep that existing optimizer behavior.
		user.MustQuery("select last_insert_id()").Check(testkit.Rows("0"))

		// Assignments that read no masked column are unaffected.
		user.MustQuery("select 1 from uv_src where (@leak := id + 1) is not null").Check(testkit.Rows("1"))
		user.MustQuery("select @leak").Check(testkit.Rows("2"))
		user.MustQuery("select 1 from uv_pub join uv_src using (id) where (@leak := v) is not null").Check(testkit.Rows("1"))
		user.MustQuery("select @leak").Check(testkit.Rows("pub"))
		user.MustQuery("select @leak := v, last_insert_id(uv_pub.id + 6) from uv_pub").Check(testkit.Rows("pub 7"))
		user.MustQuery("select last_insert_id()").Check(testkit.Rows("7"))

		// A session the policy does not mask keeps its behavior.
		root.MustQuery("select 1 from uv_src where length(@leak := c) > 0 and last_insert_id(n) > 0").Check(testkit.Rows("1"))
		root.MustQuery("select @leak, last_insert_id()").Check(testkit.Rows("secret 424242"))
		root.MustExec("update uv_src set n = n where (@leak := concat(c, '!')) is not null")
		root.MustQuery("select @leak").Check(testkit.Rows("secret!"))
		require.ErrorContains(t, root.ExecToErr("select @leak := c from uv_src"), notPreserved+"mutable expression")
	}

	// A disabled policy does not reject the assignment, and enabling it again
	// applies to a statement prepared while it was disabled.
	root.MustExec("alter table uv_src disable masking policy p")
	user.MustExec("prepare st from 'select 1 from uv_src where length(@leak := c) > 0'")
	for range 2 {
		user.MustQuery("execute st").Check(testkit.Rows("1"))
		user.MustQuery("select @leak").Check(testkit.Rows("secret"))
	}
	user.MustQuery("select @leak := c from uv_src").Check(testkit.Rows("secret"))
	root.MustExec("alter table uv_src enable masking policy p")
	user.MustExec("set @leak = null")
	require.ErrorContains(t, user.ExecToErr("execute st"), notPreserved+"user variable assignment")
	user.MustQuery("select @leak").Check(testkit.Rows("<nil>"))
}

func TestMaskingPolicyUserVarSetVarFunction(t *testing.T) {
	store := testkit.CreateMockStore(t)
	root := testkit.NewTestKit(t, store)
	require.NoError(t, root.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "%"}, nil, nil, nil))
	root.MustExec("use test")
	root.MustExec("create table sv_src(id int primary key, c varchar(20), k varchar(20))")
	root.MustExec("insert into sv_src values (1, 'secret', 'pub')")
	root.MustExec("create masking policy p on sv_src(c) as case when current_role() != 'NONE' then c else mask_full(c) end enable")
	root.MustExec("create role sv_unmask")
	root.MustExec("create user sv_user")
	root.MustExec("create user sv_other")
	root.MustExec("grant select on test.* to sv_user, sv_other")
	root.MustExec("grant sv_unmask to sv_user")
	user := testkit.NewTestKit(t, store)
	require.NoError(t, user.Session().Auth(&auth.UserIdentity{Username: "sv_user", Hostname: "%"}, nil, nil, nil))
	user.MustExec("use test")
	other := testkit.NewTestKit(t, store)
	require.NoError(t, other.Session().Auth(&auth.UserIdentity{Username: "sv_other", Hostname: "%"}, nil, nil, nil))
	other.MustExec("use test")

	// SETVAR keeps both its name and its value in the session.
	const notPreserved = "masking policy cannot be preserved through SETVAR"
	for _, sql := range []string{
		"select 1 from sv_src where setvar(c, 1) is not null",
		"select 1 from sv_src where setvar(concat('k', c), 1) is not null",
		"select 1 from sv_src where setvar('x', c) is not null",
		"select setvar(c, 1) from sv_src",
		"select setvar(concat('k', c), 1) from sv_src",
		"select setvar('x', c) from sv_src",
		"select 1 from (select setvar(c, 1) from sv_src) d",
		"select 1 from (select setvar('x', c) from sv_src) d",
		"select 1 from (select c from sv_src) d where setvar(d.c, 1) is not null",
		"select 1 from sv_src order by setvar(c, 1)",
	} {
		require.ErrorContains(t, user.ExecToErr(sql), notPreserved, sql)
	}
	user.MustQuery("select @secret, @ksecret, @x").Check(testkit.Rows("<nil> <nil> <nil>"))
	// GETVAR only reads a variable; a masked column in its name is not rejected.
	user.MustQuery("select 1 from sv_src where getvar(c) is null").Check(testkit.Rows("1"))

	// Constant names and names from unprotected columns still work.
	user.MustQuery("select setvar('x', id + 1), setvar(k, 2), setvar(concat('k', k), 3) from sv_src where setvar('y', k) is not null").Check(testkit.Rows("2 2 3"))
	user.MustQuery("select @x, @pub, @kpub, @y").Check(testkit.Rows("2 2 3 pub"))
	user.MustQuery("select 1 from (select setvar(k, 4) from sv_src) d").Check(testkit.Rows("1"))
	user.MustQuery("select @pub").Check(testkit.Rows("4"))
	// A session the policy does not mask keeps its behavior.
	user.MustExec("set role all")
	user.MustQuery("select 1 from sv_src where setvar(c, 5) is not null and setvar('x', c) is not null").Check(testkit.Rows("1"))
	user.MustQuery("select @secret, @x").Check(testkit.Rows("5 secret"))
	user.MustExec("set @secret = null, @x = null")

	// GET_LOCK keeps its name; the other lock functions and ordinary names
	// are unaffected.
	user.MustExec("set role none")
	for _, sql := range []string{
		"select get_lock(c, 0) from sv_src",
		"select get_lock(concat('k', c), 0) from sv_src",
		"select 1 from sv_src where get_lock(c, 0) = 1",
		"select 1 from (select get_lock(c, 0) from sv_src) d",
		"select 1 from (select c from sv_src) d where get_lock(d.c, 0) = 1",
	} {
		require.ErrorContains(t, user.ExecToErr(sql), "masking policy cannot be preserved through GET_LOCK", sql)
	}
	other.MustQuery("select is_free_lock('secret'), is_free_lock('ksecret')").Check(testkit.Rows("1 1"))
	user.MustQuery("select get_lock('sv_const', 0), get_lock(k, 0), get_lock(concat('k', k), 0) from sv_src where get_lock('sv_where', 0) = 1").Check(testkit.Rows("1 1 1"))
	other.MustQuery("select is_free_lock('sv_const'), is_free_lock('pub'), is_free_lock('kpub'), is_free_lock('sv_where')").Check(testkit.Rows("0 0 0 0"))
	user.MustQuery("select release_lock('sv_const'), release_lock(k), release_lock(concat('k', k)), release_lock('sv_where') from sv_src").Check(testkit.Rows("1 1 1 1"))
	other.MustQuery("select is_free_lock('sv_const'), is_free_lock('pub'), is_free_lock('kpub'), is_free_lock('sv_where')").Check(testkit.Rows("1 1 1 1"))
	user.MustExec("set role all")
	user.MustQuery("select 1 from sv_src where get_lock(c, 0) = 1").Check(testkit.Rows("1"))
	other.MustQuery("select is_free_lock('secret')").Check(testkit.Rows("0"))
	user.MustQuery("select 1 from sv_src where release_lock(c) = 1").Check(testkit.Rows("1"))
	other.MustQuery("select is_free_lock('secret')").Check(testkit.Rows("1"))
	// In the select list a lock function over the protected column is a result
	// expression with side effects, which masking cannot substitute into: it
	// is rejected like the other functions of that kind, whoever runs it.
	require.ErrorContains(t, user.ExecToErr("select get_lock(c, 0) from sv_src"), "masking policy cannot be preserved through mutable expression")
	user.MustExec("set role none")

	// A statement with SETVAR or GET_LOCK is planned for every execution, so
	// neither a policy enabled later, nor a change of the session's roles, nor
	// another session can reuse a plan built when the column was not masked.
	same := testkit.NewTestKit(t, store)
	require.NoError(t, same.Session().Auth(&auth.UserIdentity{Username: "sv_user", Hostname: "%"}, nil, nil, nil))
	same.MustExec("use test")
	sessions := []*testkit.TestKit{user, same, other}
	for _, instance := range []bool{false, true} {
		ctx := context.Background()
		if instance {
			ctx = context.WithValue(ctx, core.PlanCacheKeyEnableInstancePlanCache{}, true)
		}
		executeTwice := func(tk *testkit.TestKit, name string) {
			for range 2 {
				tk.MustQueryWithContext(ctx, "execute "+name).Check(testkit.Rows("1"))
			}
			tk.MustQueryWithContext(ctx, "select @@last_plan_from_cache").Check(testkit.Rows("0"))
		}
		root.MustExec("alter table sv_src disable masking policy p")
		for _, tk := range sessions {
			tk.MustExecWithContext(ctx, "prepare plain from 'select 1 from sv_src where setvar(''x'', id) is not null'")
			tk.MustExecWithContext(ctx, "prepare st from 'select 1 from sv_src where setvar(''x'', c) is not null'")
			tk.MustExecWithContext(ctx, "prepare stname from 'select 1 from sv_src where setvar(c, 1) is not null'")
			tk.MustExecWithContext(ctx, "prepare lkplain from 'select get_lock(k, 0) from sv_src'")
			tk.MustExecWithContext(ctx, "prepare lk from 'select 1 from sv_src where get_lock(c, 0) = 1'")
			executeTwice(tk, "plain")
			executeTwice(tk, "st")
			executeTwice(tk, "stname")
			executeTwice(tk, "lkplain")
			executeTwice(tk, "lk")
			tk.MustQuery("select release_all_locks()").Check(testkit.Rows("4"))
			tk.MustQuery("select @x, @secret").Check(testkit.Rows("secret 1"))
			tk.MustExec("set @secret = null, @x = null")
		}
		root.MustExec("alter table sv_src enable masking policy p")
		user.MustExec("set role all")
		executeTwice(user, "st")
		executeTwice(user, "stname")
		executeTwice(user, "lk")
		user.MustQuery("select @x, @secret, release_all_locks()").Check(testkit.Rows("secret 1 2"))
		user.MustExec("set role none")
		user.MustExec("set @secret = null, @x = null")
		for _, tk := range sessions {
			for _, name := range []string{"st", "stname", "lk"} {
				_, err := tk.ExecWithContext(ctx, "execute "+name)
				require.ErrorContains(t, err, "masking policy cannot be preserved through ")
			}
			tk.MustQuery("select @x, @secret, release_all_locks()").Check(testkit.Rows("<nil> <nil> 0"))
			executeTwice(tk, "plain")
			executeTwice(tk, "lkplain")
			tk.MustQuery("select release_all_locks()").Check(testkit.Rows("2"))
		}
	}
}

func TestMaskingPolicyTrace(t *testing.T) {
	store := testkit.CreateMockStore(t)
	login := func(name string) *testkit.TestKit {
		tk := testkit.NewTestKit(t, store)
		require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: name, Hostname: "%"}, nil, nil, nil))
		tk.MustExec("use test")
		return tk
	}
	root := login("root")
	root.MustExec("create table tr_src(id int primary key, c varchar(20), n bigint)")
	root.MustExec("insert into tr_src values (1, 'alpha', 424242), (2, 'bravo', 424243)")
	root.MustExec("create table tr_none like tr_src")
	root.MustExec("insert into tr_none select * from tr_src")
	root.MustExec("create table tr_dst(id bigint primary key, c varchar(20))")
	const maskC = " as case when current_user() = 'root@%' then c else mask_full(c) end restrict on "
	root.MustExec("create masking policy p on tr_src(c)" + maskC + "(insert_into_select, update_select, delete_select) enable")
	root.MustExec("create masking policy pn on tr_src(n) as case when current_user() = 'root@%' then n else 0 end enable")
	root.MustExec("create masking policy p on tr_none(c)" + maskC + "none enable")
	root.MustExec("create user tr_user")
	root.MustExec("grant select, insert, update, delete on test.* to tr_user")
	user := login("tr_user")

	for _, format := range []string{"row", "json", "log"} {
		trace := "trace format='" + format + "' "
		// RESTRICT ON is enforced, and nothing is written.
		user.MustQuery(trace + "insert into tr_dst select id, c from tr_src")
		user.MustQuery(trace + "replace into tr_dst select id, c from tr_src")
		root.MustQuery("select * from tr_dst").Check(testkit.Rows())
		root.MustExec("insert into tr_dst values (1, 'alpha')")
		user.MustQuery(trace + "update tr_dst set c = (select c from tr_src where id = 2)")
		user.MustQuery(trace + "delete from tr_dst where c = (select c from tr_src where id = 1)")
		root.MustQuery("select * from tr_dst").Check(testkit.Rows("1 alpha"))
		root.MustExec("delete from tr_dst")

		// Without RESTRICT ON, the masked values are written, by normal and
		// fast plans.
		user.MustQuery(trace + "insert into tr_dst select id, c from tr_none")
		root.MustQuery("select * from tr_dst order by id").Check(testkit.Rows("1 XXXXX", "2 XXXXX"))
		root.MustExec("delete from tr_dst")
		user.MustQuery(trace + "insert into tr_dst select id, c from tr_none where id = 1")
		root.MustQuery("select * from tr_dst").Check(testkit.Rows("1 XXXXX"))
		root.MustExec("delete from tr_dst")

		// Original values cannot be kept in a user variable.
		user.MustExec("set @leak = null")
		user.MustQuery(trace + "select @leak := c from tr_src where id = 1")
		user.MustQuery(trace + "select 1 from tr_src where (@leak := c) is not null")
		user.MustQuery("select @leak").Check(testkit.Rows("<nil>"))

		// The user allowed by the policy is not affected.
		root.MustQuery(trace + "insert into tr_dst select id, c from tr_src")
		root.MustQuery("select * from tr_dst order by id").Check(testkit.Rows("1 alpha", "2 bravo"))
		root.MustExec("delete from tr_dst")
	}

	// The trace reports the denial.
	rows := user.MustQuery("trace format='log' insert into tr_dst select id, c from tr_src").Rows()
	require.Contains(t, fmt.Sprint(rows), "[planner:8278]Access to masked column 'c'")

	// The trace does not contain original values. A subquery is evaluated while
	// planning and becomes a scan range. The range is on the masked value, or it
	// is redacted if the predicate uses the original value.
	const maskedRange = "trace format='log' select id from tr_dst where id > (select n from tr_src where id = 1)"
	require.Contains(t, fmt.Sprint(user.MustQuery(maskedRange).Rows()), "range: [(0,+inf]]")
	for _, subquery := range []string{
		"select max(n) from tr_src where id = 1",
		"select sum(n) from tr_src where id = 1",
		"select max(n) over () from tr_src where id = 1",
		"select max(d) from (select n + 0 as d from tr_src where id = 1) x",
		"select group_concat(n) from tr_src where id = 1",
	} {
		for _, format := range []string{"row", "json", "log"} {
			sql := "trace format='" + format + "' select id from tr_dst where id > (" + subquery + ")"
			require.NotContains(t, fmt.Sprint(user.MustQuery(sql).Rows()), "424242", sql)
		}
		sql := "trace format='log' select id from tr_dst where id > (" + subquery + ")"
		require.Contains(t, fmt.Sprint(user.MustQuery(sql).Rows()), "range: [(?,+inf]]", sql)
		require.Contains(t, fmt.Sprint(root.MustQuery(sql).Rows()), "range: [(424242,+inf]]", sql)
	}

	// The session is back to normal after TRACE.
	user.MustQuery("select id, c from tr_src order by id").Check(testkit.Rows("1 XXXXX", "2 XXXXX"))
	require.False(t, user.Session().GetSessionVars().InTraceStmt)
	require.False(t, user.Session().GetSessionVars().InRestrictedSQL)

	// Internal SQL run by a traced statement in the same session stays exempt.
	vars := user.Session().GetSessionVars()
	vars.InRestrictedSQL, vars.InTraceStmt = true, true
	require.False(t, vars.SkipMaskingPolicy())
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnOthers)
	rs, err := user.Session().ExecuteInternal(ctx, "select c from test.tr_src where id = 1")
	require.NoError(t, err)
	user.ResultSetToResult(rs, "internal SQL").Check(testkit.Rows("alpha"))
	require.True(t, vars.InTraceStmt)
	vars.InRestrictedSQL, vars.InTraceStmt = false, false
}
