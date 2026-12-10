// Copyright 2018 PingCAP, Inc.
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

package session_test

import (
	"sync"
	"testing"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

func TestAsyncCommitSessionOverrides(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	enabled := "0"
	if config.ArchParallelCommit {
		enabled = "1"
	}
	modes := "select @@tidb_enable_async_commit, @@tidb_enable_1pc"
	tk.MustQuery(modes).Check(testkit.Rows(enabled + " " + enabled))
	tk.MustExec("set session tidb_enable_1pc=off")
	require.False(t, tk.Session().GetSessionVars().Enable1PC)
	tk.MustQuery(modes).Check(testkit.Rows(enabled + " 0"))
	tk.MustExec("set global tidb_enable_async_commit=off")
	tk.MustExec("set global tidb_enable_1pc=on")
	other := testkit.NewTestKit(t, store)
	other.MustQuery(modes).Check(testkit.Rows("0 1"))
	require.False(t, other.Session().GetSessionVars().EnableAsyncCommit)
	require.True(t, other.Session().GetSessionVars().Enable1PC)
}

func TestPessimisticLockHandoverSQL(t *testing.T) {
	store := testkit.CreateMockStore(t)
	setup := testkit.NewTestKit(t, store)
	setup.MustExec("use test")
	setup.MustExec("create table handover (id int primary key,v int)")
	setup.MustExec("insert into handover values (1,0),(2,0)")
	var wg sync.WaitGroup
	for range 4 {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		wg.Go(func() {
			for range 3 {
				tk.MustExec("begin pessimistic")
				tk.MustExec("update handover set v=v+1 where id in (2,1)")
				tk.MustExec("commit")
			}
		})
	}
	wg.Wait()
	setup.MustQuery("select v from handover order by id").Check(testkit.Rows("12", "12"))
	setup.MustQuery("select @@tidb_constraint_check_in_place_pessimistic").Check(testkit.Rows("1"))
}
