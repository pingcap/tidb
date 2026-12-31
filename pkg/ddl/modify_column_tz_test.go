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
	"fmt"
	"testing"

	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

// runModifyColumnWithWriter runs alter in a +00:00 session. At the hook, a
// +08:00 session runs writerSQLs. With afterBackfill the hook is the
// failpoint after the backfill and before the column swap, otherwise it is the
// step just before the backfill starts.
func runModifyColumnWithWriter(t *testing.T, afterBackfill bool, setupSQLs, writerSQLs []string, alterSQL string) *testkit.TestKit {
	tk, _ := runModifyColumnWithWriterFunc(t, afterBackfill, setupSQLs, alterSQL, func(tk2 *testkit.TestKit) {
		for _, sql := range writerSQLs {
			tk2.MustExec(sql)
		}
	})
	return tk
}

// runModifyColumnWithWriterFunc is runModifyColumnWithWriter with the writer's
// statements in a callback. It also returns the writer's session.
func runModifyColumnWithWriterFunc(t *testing.T, afterBackfill bool, setupSQLs []string, alterSQL string, write func(*testkit.TestKit)) (*testkit.TestKit, *testkit.TestKit) {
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
		write(tk2)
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
	require.True(t, done)
	return tk, tk2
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

// Here the two TIMESTAMP values differ, so the old unique index lets the insert
// through and only the check on the changing column can find the duplicate: both
// are 01:30 in the ALTER session's zone.
func TestModifyColumnTimestampUniqueCheckOnChangingColumn(t *testing.T) {
	tk := runModifyColumnWithWriter(t, true,
		[]string{
			"create table ev (id int primary key, ts timestamp, hits int, unique key uk(ts))",
			// 05:30 UTC.
			"insert into ev values (1, '2026-11-01 05:30:00', 0)",
			"set time_zone = 'America/New_York'",
		},
		[]string{
			"set time_zone = '+00:00'",
			"insert into ev values (2, '2026-11-01 06:30:00', 0) on duplicate key update hits = 7",
		},
		"alter table ev modify column ts datetime")
	tk.MustQuery("select id, ts, hits from ev").Check(testkit.Rows("1 2026-11-01 01:30:00 7"))
	tk.MustExec("admin check table ev")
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

// The writer's zone repeats 01:00 to 02:00 on 2026-11-01, so its wall clock can
// only express the first of those two instants (05:xx UTC). A write that needs
// the second one (06:xx UTC) fails until the ALTER is done.
func TestModifyColumnDatetimeToTimestampRepeatedHour(t *testing.T) {
	setup := []string{
		"create table ev (id int primary key, ts datetime, v int, unique key uk(ts))",
		"insert into ev values (1, '2026-11-01 05:30:00', 0), (2, '2026-11-01 06:30:00', 0)",
	}
	writes := []string{
		"insert into ev values (3, '2026-11-01 06:45:00', 0)",
		"insert ignore into ev values (3, '2026-11-01 06:45:00', 0)",
		"replace into ev values (3, '2026-11-01 06:45:00', 0)",
		"replace into ev values (3, '2026-11-01 06:30:00', 0)",
		"insert into ev values (3, '2026-11-01 06:45:00', 0) on duplicate key update v = 9",
		"insert into ev values (1, '2026-11-01 08:00:00', 0) on duplicate key update ts = '2026-11-01 06:45:00'",
		"update ev set ts = '2026-11-01 06:45:00' where id = 1",
		"update ev set v = v + 1 where id = 2",
	}
	for _, mode := range []string{"STRICT_TRANS_TABLES", ""} {
		for _, afterBackfill := range []bool{false, true} {
			name := fmt.Sprintf("sql_mode=%s/afterBackfill=%v", mode, afterBackfill)
			t.Run(name, func(t *testing.T) {
				tk, _ := runModifyColumnWithWriterFunc(t, afterBackfill, setup,
					"alter table ev modify column ts timestamp",
					func(tk2 *testkit.TestKit) {
						tk2.MustExec("set time_zone = 'America/New_York'")
						tk2.MustExec(fmt.Sprintf("set sql_mode = '%s'", mode))
						for _, sql := range writes {
							err := tk2.ExecToErr(sql)
							require.True(t, types.ErrTimestampInDSTTransition.Equal(err), "%s: %v", sql, err)
							require.ErrorContains(t, err, "for column 'ts' can't be represented in session time zone 'America/New_York'", sql)
						}
					})
				tk.MustQuery("select id, ts, v from ev order by id").Check(testkit.Rows(
					"1 2026-11-01 05:30:00 0", "2 2026-11-01 06:30:00 0"))
				tk.MustExec("admin check table ev")
			})
		}
	}

	// A row that isn't backfilled yet can still be deleted.
	t.Run("delete/before-backfill", func(t *testing.T) {
		tk, _ := runModifyColumnWithWriterFunc(t, false, setup,
			"alter table ev modify column ts timestamp",
			func(tk2 *testkit.TestKit) {
				tk2.MustExec("set time_zone = 'America/New_York'")
				tk2.MustExec("delete from ev where id = 2")
			})
		tk.MustQuery("select id, ts, v from ev order by id").Check(testkit.Rows("1 2026-11-01 05:30:00 0"))
		tk.MustExec("admin check table ev")
	})

	// The statements that write a new value go through once the column is a
	// TIMESTAMP. Rewriting the stored second occurrence, the last one, is #60861.
	for _, sql := range writes[:len(writes)-1] {
		t.Run("after alter/"+sql, func(t *testing.T) {
			tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
			tk.MustExec("use test")
			tk.MustExec("set time_zone = '+00:00'")
			for _, s := range setup {
				tk.MustExec(s)
			}
			tk.MustExec("alter table ev modify column ts timestamp")
			tk.MustExec("set time_zone = 'America/New_York'")
			tk.MustExec(sql)
			tk.MustExec("admin check table ev")
		})
	}
}

// Values the writer's wall clock can express keep the job's zone.
func TestModifyColumnDatetimeToTimestampAroundRepeatedHour(t *testing.T) {
	tk := runModifyColumnWithWriter(t, true,
		[]string{"create table ev (id int primary key, ts datetime, unique key uk(ts))"},
		[]string{
			"set time_zone = 'America/New_York'",
			"insert into ev values (1, '2026-11-01 05:59:59'), (2, '2026-11-01 07:00:00')",
		},
		"alter table ev modify column ts timestamp")
	tk.MustQuery("select id, ts from ev order by id").Check(testkit.Rows(
		"1 2026-11-01 05:59:59", "2 2026-11-01 07:00:00"))
	tk.MustExec("admin check table ev")
}

// A zero date has no instant to convert.
func TestModifyColumnDatetimeToTimestampZeroDate(t *testing.T) {
	tk := runModifyColumnWithWriter(t, true,
		[]string{"create table ev (id int primary key, ts datetime)"},
		[]string{
			"set time_zone = 'America/New_York'",
			"set sql_mode = ''",
			"insert into ev values (1, '0000-00-00 00:00:00')",
		},
		"alter table ev modify column ts timestamp")
	tk.MustQuery("select id, ts from ev").Check(testkit.Rows("1 0000-00-00 00:00:00"))
}

// A row the writer touches must get the same value as a backfilled one when the
// cast depends on the time zone: rounding at a DST gap, an explicit offset in a
// string, or the current date for TIME.
func TestModifyColumnCastInJobTimeZone(t *testing.T) {
	const ny = "America/New_York"
	for _, c := range []struct {
		name, srcType, dstType, value, alterTZ, writerTZ string
	}{
		{"timestamp/writer gap", "timestamp(6)", "datetime", "2026-03-08 01:59:59.600000", "+00:00", ny},
		{"datetime/writer gap", "datetime(6)", "datetime", "2026-03-08 01:59:59.600000", "+00:00", ny},
		{"datetime/job gap", "datetime(6)", "datetime", "2026-03-08 01:59:59.600000", ny, "+00:00"},
		{"string offset", "varchar(40)", "datetime", "2026-01-01 10:00:00+05:00", "+00:00", "+08:00"},
		// 26 hours apart, so the two zones are never on the same date.
		{"time", "time", "datetime", "10:00:00", "-12:00", "+14:00"},
	} {
		t.Run(c.name, func(t *testing.T) {
			tk := runModifyColumnWithWriter(t, false,
				[]string{
					fmt.Sprintf("set time_zone = '%s'", c.alterTZ),
					fmt.Sprintf("create table ev (id int primary key, ts %s, hits int)", c.srcType),
					fmt.Sprintf("insert into ev values (1, '%[1]s', 0), (2, '%[1]s', 0)", c.value),
				},
				[]string{
					fmt.Sprintf("set time_zone = '%s'", c.writerTZ),
					"update ev set hits = 1 where id = 1",
				},
				"alter table ev modify column ts "+c.dstType)
			// Row 1 is written by the writer, row 2 by the backfill.
			rows := tk.MustQuery("select ts, hits from ev order by id").Rows()
			require.Equal(t, "1", rows[0][1])
			require.Equal(t, rows[1][0], rows[0][0])
		})
	}
}
