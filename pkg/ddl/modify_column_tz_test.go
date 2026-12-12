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
	"testing"

	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
)

// runModifyColumnWithWriter runs alter in a +00:00 session. At the hook, a
// +08:00 session runs writerSQLs. With afterBackfill the hook is the
// failpoint after the backfill and before the column swap, otherwise it is the
// step just before the backfill starts.
func runModifyColumnWithWriter(t *testing.T, afterBackfill bool, setupSQLs, writerSQLs []string, alterSQL string) *testkit.TestKit {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set time_zone = '+00:00'")
	for _, sql := range setupSQLs {
		tk.MustExec(sql)
	}

	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use test")
	tk2.MustExec("set time_zone = '+08:00'")

	done := false
	runWriter := func() {
		if done {
			return
		}
		done = true
		for _, sql := range writerSQLs {
			tk2.MustExec(sql)
		}
	}
	if afterBackfill {
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterReorgWorkForModifyColumn", runWriter)
	} else {
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
			if job.Type == model.ActionModifyColumn && job.SchemaState == model.StateWriteReorganization {
				runWriter()
			}
		})
	}
	tk.MustExec(alterSQL)
	return tk
}

// Issue #74205: rows written by another session during the reorg must be
// converted in the ALTER session's time zone, same as the backfilled rows.
func TestModifyColumnTimestampWriterTimeZone(t *testing.T) {
	for _, tp := range []string{"datetime", "varchar(30)"} {
		for _, afterBackfill := range []bool{false, true} {
			name := tp
			if afterBackfill {
				name += "/after-backfill"
			}
			t.Run(name, func(t *testing.T) {
				tk := runModifyColumnWithWriter(t, afterBackfill,
					[]string{
						"create table ev (id int primary key, ts timestamp, hits int)",
						"insert into ev values (1, from_unixtime(1700000000), 0), (2, from_unixtime(1700000001), 0)",
					},
					[]string{
						"update ev set hits = hits + 1 where id = 1",
						"insert into ev values (3, from_unixtime(1700000002), 1)",
					},
					"alter table ev modify column ts "+tp)
				tk.MustQuery("select id, ts, hits from ev order by id").Check(testkit.Rows(
					"1 2023-11-14 22:13:20 1", "2 2023-11-14 22:13:21 0", "3 2023-11-14 22:13:22 1"))
			})
		}
	}
}

// The reverse direction: a DATETIME wall clock is read in the ALTER session's
// time zone by the backfill, so DML must do the same.
func TestModifyColumnDatetimeToTimestampWriterTimeZone(t *testing.T) {
	for _, afterBackfill := range []bool{false, true} {
		name := "before-backfill"
		if afterBackfill {
			name = "after-backfill"
		}
		t.Run(name, func(t *testing.T) {
			tk := runModifyColumnWithWriter(t, afterBackfill,
				[]string{
					"create table ev (id int primary key, ts datetime, hits int)",
					"insert into ev values (1, '2023-11-14 22:13:20', 0), (2, '2023-11-14 22:13:21', 0)",
				},
				[]string{
					"update ev set hits = hits + 1 where id = 1",
					"insert into ev values (3, '2023-11-14 22:13:22', 1)",
				},
				"alter table ev modify column ts timestamp")
			tk.MustQuery("select id, ts, hits from ev order by id").Check(testkit.Rows(
				"1 2023-11-14 22:13:20 1", "2 2023-11-14 22:13:21 0", "3 2023-11-14 22:13:22 1"))
		})
	}
}

// 1970-01-01 02:00:00 is a valid TIMESTAMP in UTC (the job's zone) but not in
// +08:00 (the writer's), and the backfill accepts it.
func TestModifyColumnDatetimeToTimestampEpochEdge(t *testing.T) {
	tk := runModifyColumnWithWriter(t, false,
		[]string{
			"create table ev (id int primary key, ts datetime)",
			"insert into ev values (1, '2023-11-14 22:13:20')",
		},
		[]string{"insert into ev values (2, '1970-01-01 02:00:00')"},
		"alter table ev modify column ts timestamp")
	tk.MustQuery("select id, ts from ev order by id").Check(testkit.Rows(
		"1 2023-11-14 22:13:20", "2 1970-01-01 02:00:00"))
}

// The duplicate check of INSERT ... ON DUPLICATE KEY UPDATE builds the changing
// column value itself, it has to match the backfilled index entry.
func TestModifyColumnTimestampWriterTimeZoneUniqueCheck(t *testing.T) {
	tk := runModifyColumnWithWriter(t, true,
		[]string{
			"create table ev (id int primary key, ts timestamp, hits int, unique key uk(ts))",
			"insert into ev values (1, from_unixtime(1700000000), 0), (2, from_unixtime(1700000001), 0)",
		},
		[]string{
			"insert into ev values (3, from_unixtime(1700000001), 0) on duplicate key update hits = 7",
		},
		"alter table ev modify column ts datetime")
	tk.MustQuery("select id, ts, hits from ev order by id").Check(testkit.Rows(
		"1 2023-11-14 22:13:20 0", "2 2023-11-14 22:13:21 7"))
}

// TIMESTAMP to TIMESTAMP is stored in UTC on both sides, so the writer's and
// the ALTER session's time zones must not shift the value.
func TestModifyColumnTimestampToTimestampWriterTimeZone(t *testing.T) {
	for _, afterBackfill := range []bool{false, true} {
		name := "before-backfill"
		if afterBackfill {
			name = "after-backfill"
		}
		t.Run(name, func(t *testing.T) {
			tk := runModifyColumnWithWriter(t, afterBackfill,
				[]string{
					"create table ev (id int primary key, ts timestamp(6), hits int)",
					"insert into ev values (1, '2024-01-01 00:00:00.123456', 0), (2, '2024-01-01 00:00:01.4', 0)",
				},
				[]string{
					"update ev set hits = hits + 1 where id = 1",
					"insert into ev values (3, '2024-01-01 08:00:02.123456', 1)",
					"update ev set ts = '2024-01-01 08:00:03.6' where id = 2",
				},
				"alter table ev modify column ts timestamp(0)")
			tk.MustQuery("select id, ts, hits from ev order by id").Check(testkit.Rows(
				"1 2024-01-01 00:00:00 1", "2 2024-01-01 00:00:04 0", "3 2024-01-01 00:00:02 1"))
			tk.MustExec("admin check table ev")
		})
	}
}
