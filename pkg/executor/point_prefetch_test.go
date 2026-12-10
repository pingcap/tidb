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

package executor_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
)

type pointPrefetchRPCs struct {
	tikv.Client
	batch atomic.Int32
	get   atomic.Int32
}

type pointPrefetchTraceKey struct{}

func (c *pointPrefetchRPCs) SendRequest(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
	if ctx.Value(pointPrefetchTraceKey{}) != nil {
		switch req.Type {
		case tikvrpc.CmdGet:
			c.get.Add(1)
		case tikvrpc.CmdBatchGet:
			if len(req.BatchGet().Keys) == 2 {
				c.batch.Add(1)
			}
		}
	}
	return c.Client.SendRequest(ctx, addr, req, timeout)
}

func TestPointPrefetchJoin(t *testing.T) {
	calls := &pointPrefetchRPCs{}
	store := testkit.CreateMockStore(t, mockstore.WithClientHijacker(func(base tikv.Client) tikv.Client { calls.Client = base; return calls }))
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	for _, name := range []string{"a", "b"} {
		tk.MustExec("create table " + name + " (id int primary key clustered, v int)")
		tk.MustExec("insert into " + name + " values (1,10),(2,20)")
	}
	ctx := context.WithValue(context.Background(), pointPrefetchTraceKey{}, true)
	query := "select /*+ merge_join(a,b) */ a.v,b.v from a join b on a.id=b.id where a.id="
	tk.MustHavePlan(query+"1", "Point_Get")
	checkBatch := func(stmt string, rows [][]any, want bool) {
		t.Helper()
		before := calls.batch.Load()
		tk.MustQueryWithContext(ctx, stmt).Check(rows)
		expected := int32(0)
		if want && config.ArchPointPrefetch {
			expected = 1
		}
		require.Equal(t, expected, calls.batch.Load()-before, stmt)
	}
	checkBatch(query+"1", testkit.Rows("10 10"), true)
	tk.MustExec("begin pessimistic")
	checkBatch(query+"2", testkit.Rows("20 20"), true)
	tk.MustExec("update a set v=11 where id=1")
	checkBatch(query+"1", testkit.Rows("11 10"), false)
	checkBatch(query+"2 for update", testkit.Rows("20 20"), false)
	tk.MustExec("rollback")
	tk.MustExec("prepare stmt from '" + query + "?'")
	for _, id := range []string{"1", "2", "3", "1"} {
		tk.MustExec("set @id=" + id)
		expected := testkit.Rows(id + "0 " + id + "0")
		if id == "3" {
			expected = testkit.Rows()
		}
		checkBatch("execute stmt using @id", expected, true)
	}
}

func TestPointPrefetchCommonHandleJoin(t *testing.T) {
	calls := &pointPrefetchRPCs{}
	store := testkit.CreateMockStore(t, mockstore.WithClientHijacker(func(base tikv.Client) tikv.Client { calls.Client = base; return calls }))
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table p (id int primary key clustered, v int)")
	tk.MustExec("create table c (a int, b varchar(8), c int, v int, primary key(a,b,c) clustered)")
	tk.MustExec("insert into p values (1,10),(2,20)")
	tk.MustExec("insert into c values (1,'first',3,11),(2,'next',4,22),(2,'next',5,23)")
	tk.MustExec("set tidb_enable_prepared_plan_cache=on")
	tk.MustExec("prepare stmt from 'select /*+ merge_join(p,c) */ p.v,c.v from p join c on p.id=c.a where p.id=? and c.b=? and c.c=?'")
	ctx := context.WithValue(context.Background(), pointPrefetchTraceKey{}, true)
	for i, tc := range []struct {
		params string
		rows   [][]any
	}{
		{"@a=1,@b='first',@c=3", testkit.Rows("10 11")},
		{"@a=2,@b='next',@c=4", testkit.Rows("20 22")},
		{"@a=2,@b='next',@c=6", testkit.Rows()},
		{"@a=2,@b='next',@c=5", testkit.Rows("20 23")},
	} {
		tk.MustExec("set " + tc.params)
		before, gets := calls.batch.Load(), calls.get.Load()
		tk.MustQueryWithContext(ctx, "execute stmt using @a,@b,@c").Check(tc.rows)
		if i > 0 {
			tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
		}
		want := int32(0)
		if config.ArchPointPrefetch {
			require.Equal(t, gets, calls.get.Load(), "both leaves must consume their prefetched values")
			want = 1
		}
		require.Equal(t, want, calls.batch.Load()-before)
	}
}
