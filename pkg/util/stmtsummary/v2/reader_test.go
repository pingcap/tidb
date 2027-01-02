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

package stmtsummary

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/set"
	"github.com/pingcap/tidb/pkg/util/stmtsummary"
	"github.com/stretchr/testify/require"
)

func TestStmtFileRotationTimeZone(t *testing.T) {
	restore := config.RestoreFunc()
	t.Cleanup(restore)
	oldLocal := time.Local
	t.Cleanup(func() { time.Local = oldLocal })
	dir := t.TempDir()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.Instance.StmtSummaryFilename = filepath.Join(dir, "tidb-statements.log")
	})
	for _, tc := range []struct {
		name, zone, stamp string
		unbounded         bool
	}{
		{"NewYorkFold", "America/New_York", "2024-11-03T01-45-00.000", true},
		{"NewYorkGap", "America/New_York", "2024-03-10T02-30-00.000", true},
		{"LordHoweFold", "Australia/Lord_Howe", "2024-04-07T01-45-00.000", true},
		{"LordHoweGap", "Australia/Lord_Howe", "2024-10-06T02-15-00.000", true},
		{"NewYorkAfterFold", "America/New_York", "2024-11-03T03-45-00.000", false},
		{"UTC", "UTC", "2024-11-03T01-45-00.000", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			loc, err := time.LoadLocation(tc.zone)
			require.NoError(t, err)
			time.Local = loc
			path := filepath.Join(dir, "tidb-statements-"+tc.stamp+".log")
			require.NoError(t, os.WriteFile(path, []byte("{\"begin\":1,\"end\":2}\n"), 0o600))
			file, err := openStmtFile(path)
			require.NoError(t, err)
			defer func() { require.NoError(t, file.close()) }()
			if tc.unbounded {
				require.Zero(t, file.end, "ambiguous or nonexistent wall time must not prune")
			} else {
				end, err := time.ParseInLocation(logFileTimeFormat, tc.stamp, loc)
				require.NoError(t, err)
				require.Equal(t, end.Unix(), file.end)
			}
		})
	}
}

func TestHistoryReaderRotationTimeFold(t *testing.T) {
	restore := config.RestoreFunc()
	t.Cleanup(restore)
	oldLocal := time.Local
	t.Cleanup(func() { time.Local = oldLocal })
	for _, tc := range []struct {
		name, zone, stamp, first, match string
	}{
		{"NewYork", "America/New_York", "2024-11-03T01-45-00.000", "2024-11-03T04:00:00Z", "2024-11-03T06:25:00Z"},
		{"LordHowe", "Australia/Lord_Howe", "2024-04-07T01-45-00.000", "2024-04-06T13:00:00Z", "2024-04-06T15:05:00Z"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			loc, err := time.LoadLocation(tc.zone)
			require.NoError(t, err)
			time.Local = loc
			dir := t.TempDir()
			config.UpdateGlobal(func(conf *config.Config) {
				conf.Instance.StmtSummaryFilename = filepath.Join(dir, "tidb-statements.log")
			})
			// The file spans the fall-back transition and rotates at the second
			// 01:45. An earlier interpretation must not hide the later row.
			path := filepath.Join(dir, "tidb-statements-"+tc.stamp+".log")
			first, err := time.Parse(time.RFC3339, tc.first)
			require.NoError(t, err)
			match, err := time.Parse(time.RFC3339, tc.match)
			require.NoError(t, err)
			content := fmt.Sprintf("{\"begin\":%d,\"end\":%d,\"digest\":\"early\"}\n{\"begin\":%d,\"end\":%d,\"digest\":\"matching\"}\n",
				first.Unix(), first.Unix()+600, match.Unix(), match.Unix()+300)
			require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
			window := &StmtTimeRange{Begin: match.Unix() - 300, End: match.Unix() + 900}

			// A direct JSON full scan is independent of filename parsing and
			// all optimized reader checks, including local-time uniqueness.
			data, err := os.ReadFile(path)
			require.NoError(t, err)
			var reference []string
			for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
				var record StmtRecord
				require.NoError(t, json.Unmarshal([]byte(line), &record))
				if record.Begin <= window.End && record.End >= window.Begin {
					reference = append(reference, record.Digest)
				}
			}
			require.Equal(t, []string{"matching"}, reference)

			columns := []*model.ColumnInfo{{Name: ast.NewCIStr(DigestStr)}}
			reader, err := NewHistoryReader(context.Background(), columns, "", time.UTC, nil, true, nil, []*StmtTimeRange{window}, 2)
			require.NoError(t, err)
			defer reader.Close()
			var actual []string
			for _, row := range readAllRows(t, reader) {
				actual = append(actual, row[0].GetString())
			}
			require.Equal(t, reference, actual)
		})
	}
}

func TestTimeRangeOverlap(t *testing.T) {
	require.False(t, timeRangeOverlap(1, 2, 3, 4))
	require.False(t, timeRangeOverlap(3, 4, 1, 2))
	require.True(t, timeRangeOverlap(1, 2, 2, 3))
	require.True(t, timeRangeOverlap(1, 3, 2, 4))
	require.True(t, timeRangeOverlap(2, 4, 1, 3))
	require.True(t, timeRangeOverlap(1, 0, 3, 4))
	require.True(t, timeRangeOverlap(1, 0, 2, 0))
}

func TestStmtFile(t *testing.T) {
	filename := "tidb-statements-2022-12-27T16-21-20.245.log"

	file, err := os.Create(filename)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, os.Remove(filename))
	}()
	_, err = file.WriteString("{\"begin\":1,\"end\":2}\n")
	require.NoError(t, err)
	_, err = file.WriteString("{\"begin\":3,\"end\":4}\n")
	require.NoError(t, err)
	require.NoError(t, file.Close())

	f, err := openStmtFile(filename)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, f.file.Close())
	}()
	require.Equal(t, int64(1), f.begin)
	require.Equal(t, time.Date(2022, 12, 27, 16, 21, 20, 245000000, time.Local).Unix(), f.end)

	// Check if seek 0.
	firstLine, err := util.ReadLine(bufio.NewReader(f.file), maxLineSize)
	require.NoError(t, err)
	require.Equal(t, `{"begin":1,"end":2}`, string(firstLine))
}

func TestStmtFileInvalidLine(t *testing.T) {
	filename := "tidb-statements-2022-12-27T16-21-20.245.log"

	file, err := os.Create(filename)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, os.Remove(filename))
	}()
	_, err = file.WriteString("invalid line\n")
	require.NoError(t, err)
	_, err = file.WriteString("{\"begin\":1,\"end\":2}\n")
	require.NoError(t, err)
	_, err = file.WriteString("{\"begin\":3,\"end\":4}\n")
	require.NoError(t, err)
	require.NoError(t, file.Close())

	f, err := openStmtFile(filename)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, f.file.Close())
	}()
	require.Equal(t, int64(1), f.begin)
	require.Equal(t, time.Date(2022, 12, 27, 16, 21, 20, 245000000, time.Local).Unix(), f.end)
}

func TestStmtFileAbsoluteConfiguredFilename(t *testing.T) {
	restore := config.RestoreFunc()
	t.Cleanup(restore)

	dir := t.TempDir()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.Instance.StmtSummaryFilename = filepath.Join(dir, "tidb-statements.log")
	})

	end := time.Date(2022, 12, 27, 16, 21, 20, 245000000, time.Local)
	rotated := filepath.Join(dir, "tidb-statements-2022-12-27T16-21-20.245.log")
	content := fmt.Sprintf("{\"begin\":%d,\"end\":%d}\n", end.Unix()-10, end.Unix())
	require.NoError(t, os.WriteFile(rotated, []byte(content), 0o600))

	f, err := openStmtFile(rotated)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, f.close()) })
	require.Equal(t, end.Unix(), f.end)

	checker := stmtChecker{timeRanges: []*StmtTimeRange{{Begin: end.Unix() + 1, End: end.Unix() + 2}}}
	require.False(t, checker.isTimeValid(f.begin, f.end))
}

type stmtDirEntryInfoError struct {
	os.DirEntry
}

func (stmtDirEntryInfoError) Info() (os.FileInfo, error) {
	return nil, os.ErrPermission
}

func TestStmtFiles(t *testing.T) {
	t1 := time.Date(2022, 12, 27, 16, 21, 20, 245000000, time.Local)
	filename1 := "tidb-statements-2022-12-27T16-21-20.245.log"
	filename2 := "tidb-statements.log"

	file, err := os.Create(filename1)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, os.Remove(filename1))
	}()
	_, err = file.WriteString(fmt.Sprintf("{\"begin\":%d,\"end\":%d}\n", t1.Unix()-760, t1.Unix()-750))
	require.NoError(t, err)
	_, err = file.WriteString(fmt.Sprintf("{\"begin\":%d,\"end\":%d}\n", t1.Unix()-10, t1.Unix()))
	require.NoError(t, err)
	require.NoError(t, file.Close())

	file, err = os.Create(filename2)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, os.Remove(filename2))
	}()
	_, err = file.WriteString(fmt.Sprintf("{\"begin\":%d,\"end\":%d}\n", t1.Unix()-10, t1.Unix()))
	require.NoError(t, err)
	_, err = file.WriteString(fmt.Sprintf("{\"begin\":%d,\"end\":%d}\n", t1.Unix()+100, t1.Unix()+110))
	require.NoError(t, err)
	require.NoError(t, file.Close())

	files, err := newStmtFiles(context.Background())
	require.NoError(t, err)
	defer files.close()
	require.Len(t, files.files, 2)
	require.Equal(t, filename1, files.files[0].path)
	require.Equal(t, filename2, files.files[1].path)
	require.Nil(t, files.files[0].file)
	require.NotNil(t, files.files[1].file)

	for _, tc := range []struct {
		name                     string
		rotateAfterEnumeration   bool
		failRotatedEntryMetadata bool
	}{
		{name: "rotation follows directory snapshot", rotateAfterEnumeration: true},
		{name: "rotation precedes directory snapshot"},
		{name: "rotated entry metadata lookup fails", failRotatedEntryMetadata: true},
	} {
		t.Run("preserves current file when "+tc.name, func(t *testing.T) {
			restore := config.RestoreFunc()
			defer restore()

			dir := t.TempDir()
			currentPath := filepath.Join(dir, "tidb-statements.log")
			rotatedPath := filepath.Join(dir, "tidb-statements-2022-12-27T16-21-20.245.log")
			config.UpdateGlobal(func(conf *config.Config) {
				conf.Instance.StmtSummaryFilename = currentPath
			})

			const oldRecord = `{"begin":1,"end":2,"digest":"old"}`
			const newRecord = `{"begin":3,"end":4,"digest":"new"}`
			require.NoError(t, os.WriteFile(currentPath, []byte(oldRecord+"\n"), 0o600))
			rotate := func() error {
				if err := os.Rename(currentPath, rotatedPath); err != nil {
					return err
				}
				return os.WriteFile(currentPath, []byte(newRecord+"\n"), 0o600)
			}

			files, err := newStmtFilesWithReadDir(context.Background(), func(dir string) ([]os.DirEntry, error) {
				if !tc.rotateAfterEnumeration {
					if err := rotate(); err != nil {
						return nil, err
					}
					entries, err := os.ReadDir(dir)
					if err != nil {
						return nil, err
					}
					if tc.failRotatedEntryMetadata {
						for i, entry := range entries {
							if filepath.Join(dir, entry.Name()) == rotatedPath {
								entries[i] = stmtDirEntryInfoError{DirEntry: entry}
							}
						}
					}
					return entries, nil
				}
				entries, err := os.ReadDir(dir)
				if err != nil {
					return nil, err
				}
				if err := rotate(); err != nil {
					return nil, err
				}
				return entries, nil
			})
			require.NoError(t, err)
			expectedFiles := 1
			if tc.failRotatedEntryMetadata {
				expectedFiles = 2
			}
			require.Len(t, files.files, expectedFiles)
			var snapshot *stmtFile
			for _, file := range files.files {
				if file.file != nil {
					snapshot = file
					break
				}
			}
			require.NotNil(t, snapshot)
			require.NotNil(t, snapshot.file)

			columns := []*model.ColumnInfo{{Name: ast.NewCIStr(DigestStr)}}
			ctx, cancel := context.WithCancel(context.Background())
			rowsCh := make(chan [][]types.Datum, 2)
			errCh := make(chan error, 2)
			reader := &HistoryReader{
				ctx:             ctx,
				cancel:          cancel,
				timeLocation:    time.Local,
				columnFactories: makeColumnFactories(columns),
				checker:         &stmtChecker{},
				files:           files,
				concurrent:      2,
				rowsCh:          rowsCh,
				errCh:           errCh,
			}
			reader.wg.Add(1)
			go func() {
				defer reader.wg.Done()
				reader.scheduleTasks(rowsCh, errCh)
			}()
			defer func() {
				require.NoError(t, reader.Close())
			}()

			rows := readAllRows(t, reader)
			require.Len(t, rows, 1)
			require.Equal(t, "old", rows[0][0].GetString())
		})
	}
}

func TestStmtChecker(t *testing.T) {
	checker := &stmtChecker{}
	require.True(t, checker.hasPrivilege(nil))

	checker = &stmtChecker{
		user: &auth.UserIdentity{Username: "user1"},
	}
	require.False(t, checker.hasPrivilege(nil))
	require.False(t, checker.hasPrivilege(map[string]struct{}{"user2": {}}))
	require.True(t, checker.hasPrivilege(map[string]struct{}{"user1": {}, "user2": {}}))

	checker = &stmtChecker{}
	require.True(t, checker.isDigestValid("digest1"))

	checker = &stmtChecker{
		digests: set.NewStringSet("digest2"),
	}
	require.False(t, checker.isDigestValid("digest1"))
	require.True(t, checker.isDigestValid("digest2"))

	checker = &stmtChecker{
		digests: set.NewStringSet("digest1", "digest2"),
	}
	require.True(t, checker.isDigestValid("digest1"))
	require.True(t, checker.isDigestValid("digest2"))

	checker = &stmtChecker{}
	require.True(t, checker.isTimeValid(1, 2))
	require.False(t, checker.needStop(2))
	require.False(t, checker.needStop(3))

	checker = &stmtChecker{
		timeRanges: []*StmtTimeRange{
			{Begin: 1, End: 2},
		},
	}
	require.True(t, checker.isTimeValid(1, 2))
	require.False(t, checker.isTimeValid(3, 4))
	require.False(t, checker.needStop(2))
	require.True(t, checker.needStop(3))
}

func TestMemReader(t *testing.T) {
	timeLocation, err := time.LoadLocation("Asia/Shanghai")
	require.NoError(t, err)
	columns := []*model.ColumnInfo{
		{Name: ast.NewCIStr(DigestStr)},
		{Name: ast.NewCIStr(ExecCountStr)},
		{Name: ast.NewCIStr(IAExecCountStr)},
	}

	ss := NewStmtSummary4Test(3)
	defer ss.Close()

	ss.Add(GenerateStmtExecInfo4Test("digest1"))
	ss.Add(GenerateStmtExecInfo4Test("digest1"))
	ss.Add(GenerateStmtExecInfo4Test("digest2"))
	ss.Add(GenerateStmtExecInfo4Test("digest2"))
	ss.Add(GenerateStmtExecInfo4Test("digest3"))
	ss.Add(GenerateStmtExecInfo4Test("digest3"))
	ss.Add(GenerateStmtExecInfo4Test("digest4"))
	ss.Add(GenerateStmtExecInfo4Test("digest4"))
	ss.Add(GenerateStmtExecInfo4Test("digest5"))
	ss.Add(GenerateStmtExecInfo4Test("digest5"))
	reader := NewMemReader(ss, columns, "", timeLocation, nil, false, nil, nil)
	rows := reader.Rows()
	require.Len(t, rows, 4) // 3 rows + 1 other
	require.Equal(t, len(reader.columnFactories), len(rows[0]))
	for _, row := range rows {
		require.Zero(t, row[2].GetInt64())
	}
	evicted := ss.Evicted()
	require.Len(t, evicted, 3) // begin, end, count
}

func TestHistoryReader(t *testing.T) {
	filename1 := "tidb-statements-2022-12-27T16-21-20.245.log"
	filename2 := "tidb-statements.log"

	file, err := os.Create(filename1)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, os.Remove(filename1))
	}()
	_, err = file.WriteString("{\"begin\":1672128520,\"end\":1672128530,\"digest\":\"digest1\",\"exec_count\":10,\"ia_exec_count\":3}\n")
	require.NoError(t, err)
	_, err = file.WriteString("{\"begin\":1672129270,\"end\":1672129280,\"digest\":\"digest2\",\"exec_count\":20}\n")
	require.NoError(t, err)
	_, err = file.WriteString("{\"begin\":1672129270,\"end\":1672129280,\"digest\":\"evicted_digest\",\"exec_count\":99,\"evicted\":true}\n")
	require.NoError(t, err)
	require.NoError(t, file.Close())

	file, err = os.Create(filename2)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, os.Remove(filename2))
	}()
	_, err = file.WriteString("{\"begin\":1672129270,\"end\":1672129280,\"digest\":\"digest2\",\"exec_count\":30}\n")
	require.NoError(t, err)
	_, err = file.WriteString("{\"begin\":1672129380,\"end\":1672129390,\"digest\":\"digest3\",\"exec_count\":40}\n")
	require.NoError(t, err)
	require.NoError(t, file.Close())

	timeLocation, err := time.LoadLocation("Asia/Shanghai")
	require.NoError(t, err)
	columns := []*model.ColumnInfo{
		{Name: ast.NewCIStr(DigestStr)},
		{Name: ast.NewCIStr(ExecCountStr)},
		{Name: ast.NewCIStr(IAExecCountStr)},
	}

	func() {
		reader, err := NewHistoryReader(context.Background(), columns, "", timeLocation, nil, false, nil, nil, 2)
		require.NoError(t, err)
		defer reader.Close()
		rows := readAllRows(t, reader)
		require.Len(t, rows, 4)
		for _, row := range rows {
			require.Equal(t, len(columns), len(row))
			if row[0].GetString() == "digest1" {
				require.Equal(t, int64(3), row[2].GetInt64())
			} else {
				require.Zero(t, row[2].GetInt64())
			}
		}
	}()

	func() {
		reader, err := NewHistoryReader(context.Background(), columns, "", timeLocation, nil, false, set.NewStringSet("digest2"), nil, 2)
		require.NoError(t, err)
		defer reader.Close()
		rows := readAllRows(t, reader)
		require.Len(t, rows, 2)
		for _, row := range rows {
			require.Equal(t, len(columns), len(row))
		}
	}()

	func() {
		// Digest filter combined with a time range; the parse worker's digest
		// pre-filter must not change the result.
		reader, err := NewHistoryReader(context.Background(), columns, "", timeLocation, nil, false, set.NewStringSet("digest2"), []*StmtTimeRange{
			{Begin: 0, End: 1672129270 - 1},
		}, 2)
		require.NoError(t, err)
		defer reader.Close()
		rows := readAllRows(t, reader)
		require.Len(t, rows, 0)
	}()

	func() {
		reader, err := NewHistoryReader(context.Background(), columns, "", timeLocation, nil, false, nil, []*StmtTimeRange{
			{Begin: 0, End: 1672128520 - 1},
		}, 2)
		require.NoError(t, err)
		defer reader.Close()
		rows := readAllRows(t, reader)
		require.Len(t, rows, 0)
	}()

	func() {
		reader, err := NewHistoryReader(context.Background(), columns, "", timeLocation, nil, false, nil, []*StmtTimeRange{
			{Begin: 0, End: 1672129270 - 1},
		}, 2)
		require.NoError(t, err)
		defer reader.Close()
		rows := readAllRows(t, reader)
		require.Len(t, rows, 1)
		for _, row := range rows {
			require.Equal(t, len(columns), len(row))
		}
	}()

	func() {
		reader, err := NewHistoryReader(context.Background(), columns, "", timeLocation, nil, false, nil, []*StmtTimeRange{
			{Begin: 0, End: 1672129270},
		}, 2)
		require.NoError(t, err)
		defer reader.Close()
		rows := readAllRows(t, reader)
		require.Len(t, rows, 3)
		for _, row := range rows {
			require.Equal(t, len(columns), len(row))
		}
	}()

	func() {
		reader, err := NewHistoryReader(context.Background(), columns, "", timeLocation, nil, false, nil, []*StmtTimeRange{
			{Begin: 0, End: 1672129380},
		}, 2)
		require.NoError(t, err)
		defer reader.Close()
		rows := readAllRows(t, reader)
		require.Len(t, rows, 4)
		for _, row := range rows {
			require.Equal(t, len(columns), len(row))
		}
	}()

	func() {
		reader, err := NewHistoryReader(context.Background(), columns, "", timeLocation, nil, false, nil, []*StmtTimeRange{
			{Begin: 1672129270, End: 1672129380},
		}, 2)
		require.NoError(t, err)
		defer reader.Close()
		rows := readAllRows(t, reader)
		require.Len(t, rows, 3)
		for _, row := range rows {
			require.Equal(t, len(columns), len(row))
		}
	}()

	func() {
		reader, err := NewHistoryReader(context.Background(), columns, "", timeLocation, nil, false, nil, []*StmtTimeRange{
			{Begin: 1672129390, End: 0},
		}, 2)
		require.NoError(t, err)
		defer reader.Close()
		rows := readAllRows(t, reader)
		require.Len(t, rows, 1)
		for _, row := range rows {
			require.Equal(t, len(columns), len(row))
		}
	}()

	func() {
		reader, err := NewHistoryReader(context.Background(), columns, "", timeLocation, nil, false, nil, []*StmtTimeRange{
			{Begin: 1672129391, End: 0},
		}, 2)
		require.NoError(t, err)
		defer reader.Close()
		rows := readAllRows(t, reader)
		require.Len(t, rows, 0)
	}()

	func() {
		reader, err := NewHistoryReader(context.Background(), columns, "", timeLocation, nil, false, nil, []*StmtTimeRange{
			{Begin: 0, End: 0},
		}, 2)
		require.NoError(t, err)
		defer reader.Close()
		rows := readAllRows(t, reader)
		require.Len(t, rows, 4)
		for _, row := range rows {
			require.Equal(t, len(columns), len(row))
		}
	}()

	func() {
		// Duplicate digest keys: the full decode keeps the last occurrence, and the
		// pre-filter must agree — either by picking the same last value or by
		// falling back to the full decode.
		dupName := time.Unix(1672129480, 0).In(timeLocation).Format(logFileTimeFormat)
		dupFile := "tidb-statements-" + dupName + ".log"
		file, err := os.Create(dupFile)
		require.NoError(t, err)
		defer func() {
			require.NoError(t, os.Remove(dupFile))
		}()
		_, err = file.WriteString("{\"begin\":1672129470,\"end\":1672129480,\"digest\":\"digest2\",\"digest\":\"digest_dup_last\",\"exec_count\":50}\n")
		require.NoError(t, err)
		require.NoError(t, file.Close())

		func() {
			// The full decode resolves the duplicate-key record to digest_dup_last,
			// so filtering for digest2 must still return only the two original rows.
			reader, err := NewHistoryReader(context.Background(), columns, "", timeLocation, nil, false, set.NewStringSet("digest2"), nil, 2)
			require.NoError(t, err)
			defer reader.Close()
			rows := readAllRows(t, reader)
			require.Len(t, rows, 2)
		}()
		func() {
			reader, err := NewHistoryReader(context.Background(), columns, "", timeLocation, nil, false, set.NewStringSet("digest_dup_last"), nil, 2)
			require.NoError(t, err)
			defer reader.Close()
			rows := readAllRows(t, reader)
			require.Len(t, rows, 1)
			require.Equal(t, "digest_dup_last", rows[0][0].GetString())
		}()
	}()

	func() {
		// The scanner must agree with encoding/json for case-folded duplicates
		// and invalid UTF-8 digest values, otherwise matching rows can be lost.
		defer config.RestoreFunc()()
		filename := filepath.Join(t.TempDir(), "tidb-statements.log")
		config.UpdateGlobal(func(conf *config.Config) { conf.Instance.StmtSummaryFilename = filename })
		lines := []string{
			`{"begin":1672128520,"end":1672128580,"digest":"miss","DIGEST":"target","exec_count":7}`,
			`{"begin":1672128520,"end":1672128580,"digest":"a` + string([]byte{0xff}) + `b","exec_count":8}`,
		}
		require.NoError(t, os.WriteFile(filename, []byte(strings.Join(lines, "\n")+"\n"), 0o600))
		reader, err := NewHistoryReader(context.Background(), columns, "", timeLocation, nil, false,
			set.NewStringSet("target", "a\ufffdb"), nil, 2)
		require.NoError(t, err)
		defer reader.Close()
		rows := readAllRows(t, reader)
		require.Len(t, rows, 2)
		digests := make([]string, 0, len(rows))
		for _, row := range rows {
			digests = append(digests, row[0].GetString())
		}
		require.ElementsMatch(t, []string{"target", "a\ufffdb"}, digests)
	}()

	t.Run("bounds open file descriptors", func(t *testing.T) {
		restore := config.RestoreFunc()
		defer restore()

		dir := t.TempDir()
		filename := filepath.Join(dir, "tidb-statements.log")
		config.UpdateGlobal(func(conf *config.Config) {
			conf.Instance.StmtSummaryFilename = filename
		})

		const fileCount = 32
		base := time.Date(2022, 12, 27, 0, 0, 0, 0, time.Local)
		for i := range fileCount {
			begin := base.Add(time.Duration(i) * 2 * time.Hour)
			end := begin.Add(10 * time.Minute)
			path := filepath.Join(dir, fmt.Sprintf("tidb-statements-%s.log", end.Format(logFileTimeFormat)))
			content := fmt.Sprintf("{\"begin\":%d,\"end\":%d,\"digest\":\"digest%d\",\"exec_count\":1}\n", begin.Unix(), end.Unix(), i)
			require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
		}
		currentBegin := base.Add(fileCount * 2 * time.Hour)
		currentEnd := currentBegin.Add(10 * time.Minute)
		currentContent := fmt.Sprintf("{\"begin\":%d,\"end\":%d,\"digest\":\"current\",\"exec_count\":1}\n", currentBegin.Unix(), currentEnd.Unix())
		require.NoError(t, os.WriteFile(filename, []byte(currentContent), 0o600))

		t.Run("matching files", func(t *testing.T) {
			before, canCount := countOpenFileDescriptors()
			reader, err := NewHistoryReader(context.Background(), columns, "", timeLocation, nil, false, nil, []*StmtTimeRange{
				{Begin: base.Unix(), End: 0},
			}, 2)
			require.NoError(t, err)
			if canCount {
				after, _ := countOpenFileDescriptors()
				require.LessOrEqual(t, after-before, 4)
			}
			require.NoError(t, reader.Close())
		})

		t.Run("rejected files", func(t *testing.T) {
			before, canCount := countOpenFileDescriptors()
			reader, err := NewHistoryReader(context.Background(), columns, "", timeLocation, nil, false, nil, []*StmtTimeRange{
				{Begin: 0, End: base.Add(-time.Minute).Unix()},
			}, 2)
			require.NoError(t, err)
			require.Empty(t, readAllRows(t, reader))
			require.NoError(t, reader.Close())
			if canCount {
				after, _ := countOpenFileDescriptors()
				require.LessOrEqual(t, after-before, 4)
			}
		})
	})
}

func TestHistoryReaderInvalidLine(t *testing.T) {
	filename := "tidb-statements.log"

	file, err := os.Create(filename)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, os.Remove(filename))
	}()
	_, err = file.WriteString("invalid header line\n")
	require.NoError(t, err)
	_, err = file.WriteString("{\"begin\":1672129270,\"end\":1672129280,\"digest\":\"digest2\",\"exec_count\":30}\n")
	require.NoError(t, err)
	_, err = file.WriteString("corrupted line\n")
	require.NoError(t, err)
	_, err = file.WriteString("{\"begin\":1672129380,\"end\":1672129390,\"digest\":\"digest3\",\"exec_count\":40}\n")
	require.NoError(t, err)
	_, err = file.WriteString("invalid footer line")
	require.NoError(t, err)
	require.NoError(t, file.Close())

	timeLocation, err := time.LoadLocation("Asia/Shanghai")
	require.NoError(t, err)
	columns := []*model.ColumnInfo{
		{Name: ast.NewCIStr(DigestStr)},
		{Name: ast.NewCIStr(ExecCountStr)},
	}

	reader, err := NewHistoryReader(context.Background(), columns, "", timeLocation, nil, false, nil, nil, 2)
	require.NoError(t, err)
	defer reader.Close()
	rows := readAllRows(t, reader)
	require.Len(t, rows, 2)
	for _, row := range rows {
		require.Equal(t, len(columns), len(row))
	}
}

func readAllRows(t *testing.T, reader *HistoryReader) [][]types.Datum {
	var results [][]types.Datum
	for {
		rows, err := reader.Rows()
		require.NoError(t, err)
		if rows == nil {
			break
		}
		results = append(results, rows...)
	}
	return results
}

// benchmarkHistoryReaderRows compares the same persisted-file workload before
// and after prefiltering, including high match rates and all text columns.
func benchmarkHistoryReaderRows(b *testing.B, matchPercent int, withDigestFilter bool, textSize int, allText bool) {
	const recordCount = 200
	const target = "digest_target"
	defer config.RestoreFunc()()
	filename := filepath.Join(b.TempDir(), "tidb-statements.log")
	config.UpdateGlobal(func(conf *config.Config) { conf.Instance.StmtSummaryFilename = filename })
	file, err := os.Create(filename)
	require.NoError(b, err)
	for i := 0; i < recordCount; i++ {
		digest := fmt.Sprintf("digest_%06d", i)
		if i%100 < matchPercent {
			digest = target
		}
		record := stmtPersistedRecord{StmtRecord: StmtRecord{
			Begin: 1672128520, End: 1672128580, Digest: digest, ExecCount: 10, StmtType: "Select",
			NormalizedSQL: "select ? from t", SampleSQL: strings.Repeat("s", textSize), SampleBinaryPlan: strings.Repeat("p", textSize),
		}}
		line, err := json.Marshal(record)
		require.NoError(b, err)
		_, err = file.Write(append(line, '\n'))
		require.NoError(b, err)
	}
	require.NoError(b, file.Close())
	names := []string{DigestStr, ExecCountStr}
	if allText {
		names = append(names, DigestTextStr, BindingDigestTextStr, QuerySampleTextStr, PrevSampleTextStr,
			PlanStr, BinaryPlan, PlanHint, PlanCacheUnqualifiedLastReasonStr)
	}
	columns := make([]*model.ColumnInfo, len(names))
	for i, name := range names {
		columns[i] = &model.ColumnInfo{Name: ast.NewCIStr(name)}
	}
	var digests set.StringSet
	expected := recordCount
	if withDigestFilter {
		digests = set.NewStringSet(target)
		expected = recordCount * matchPercent / 100
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		reader, err := NewHistoryReader(context.Background(), columns, "", time.UTC, nil, false, digests, nil, 2)
		require.NoError(b, err)
		count := 0
		for {
			rows, err := reader.Rows()
			require.NoError(b, err)
			if rows == nil {
				break
			}
			count += len(rows)
		}
		require.NoError(b, reader.Close())
		require.Equal(b, expected, count)
	}
}

func BenchmarkHistoryReaderDigestFilter(b *testing.B) {
	for _, size := range []int{1024, 32768} {
		for _, allText := range []bool{false, true} {
			columns := "narrow"
			if allText {
				columns = "all-text"
			}
			for _, percent := range []int{0, 1, 50, 100} {
				b.Run(fmt.Sprintf("%dB/%s/match-%d", size, columns, percent), func(b *testing.B) {
					benchmarkHistoryReaderRows(b, percent, true, size, allText)
				})
			}
			b.Run(fmt.Sprintf("%dB/%s/no-filter", size, columns), func(b *testing.B) {
				benchmarkHistoryReaderRows(b, 0, false, size, allText)
			})
		}
	}
}

func TestExtractDigest(t *testing.T) {
	// Regular shape: digest is the fourth field and the large fields follow it, so
	// the key walk never decodes any other value.
	line := `{"begin":1672128520,"end":1672128521,"schema_name":"test","digest":"digest1","plan_digest":"p","normalized_sql":"select ?","sample_sql":"` +
		strings.Repeat("s", 4096) + `"}`
	digest, ok := extractDigest([]byte(line))
	require.True(t, ok)
	require.Equal(t, "digest1", digest)

	// Whitespace-tolerant and digest-first shapes still work.
	digest, ok = extractDigest([]byte(`{ "begin" : 1 , "digest" : "d1" , "end" : 2 }`))
	require.True(t, ok)
	require.Equal(t, "d1", digest)
	digest, ok = extractDigest([]byte(`{"digest":"d2","begin":1}`))
	require.True(t, ok)
	require.Equal(t, "d2", digest)

	// Escapes in earlier string fields don't confuse the scan.
	digest, ok = extractDigest([]byte(`{"schema_name":"a\"b\u4e2d","digest":"d3"}`))
	require.True(t, ok)
	require.Equal(t, "d3", digest)

	// Container values are skipped without decoding.
	digest, ok = extractDigest([]byte(`{"arr":[1,2,{"x":"y"}],"obj":{"k":"v"},"digest":"d4"}`))
	require.True(t, ok)
	require.Equal(t, "d4", digest)

	// Duplicate keys: the full decode keeps the last one, and so does the scan.
	digest, ok = extractDigest([]byte(`{"begin":1,"end":2,"digest":"miss","digest":"target"}`))
	require.True(t, ok)
	require.Equal(t, "target", digest)

	t.Run("case insensitive duplicate digest", func(t *testing.T) {
		for _, key := range []string{"DIGEST", "digeſt"} {
			raw := []byte(`{"digest":"miss","` + key + `":"target"}`)
			var full StmtRecord
			require.NoError(t, json.Unmarshal(raw, &full))
			digest, ok := extractDigest(raw)
			require.True(t, ok)
			require.Equal(t, full.Digest, digest)
			require.Equal(t, "target", digest)
		}
	})
	t.Run("invalid UTF-8 requires full decoding", func(t *testing.T) {
		_, ok := extractDigest([]byte("{\"digest\":\"a" + string([]byte{0xff}) + "b\"}"))
		require.False(t, ok)
	})

	// Unknown shapes must report ok=false so the caller falls back to the full decode.
	for _, bad := range []string{
		`{"begin":1}`, // no digest key
		`{"digest":"miss","di\u0067est":"target"}`, // escaped key: defer to the full decode
		`{"digest":"a\"b"}`,                        // escaped digest value
		`{"digest":null}`,                          // non-string digest
		`{"digest" "d"}`,                           // missing colon
		`"digest"`,                                 // not an object
		`{"begin":1672128520,"end":1672128`,        // truncated
		`{"arr":[1,2`,                              // truncated container
	} {
		_, ok = extractDigest([]byte(bad))
		require.False(t, ok, bad)
	}
}

func TestAnonymousGrantAccountIsolation(t *testing.T) {
	columns := []*model.ColumnInfo{
		{Name: ast.NewCIStr(DigestStr)},
		{Name: ast.NewCIStr(ExecCountStr)},
	}
	anonAny := &auth.UserIdentity{
		Username:     "bob",
		Hostname:     "10.0.0.1",
		AuthUsername: "",
		AuthHostname: "%",
	}
	anonHost := &auth.UserIdentity{
		Username:     "bob",
		Hostname:     "10.0.0.2",
		AuthUsername: "",
		AuthHostname: "10.0.0.2",
	}
	namedAny := &auth.UserIdentity{
		Username:     "bob",
		Hostname:     "10.0.0.1",
		AuthUsername: "bob",
		AuthHostname: "%",
	}
	namedHost := &auth.UserIdentity{
		Username:     "bob",
		Hostname:     "10.0.0.1",
		AuthUsername: "bob",
		AuthHostname: "10.0.0.1",
	}

	for _, groupByUser := range []bool{false, true} {
		t.Run(fmt.Sprintf("group_by_user=%v", groupByUser), func(t *testing.T) {
			ss := NewStmtSummary4Test(10)
			defer ss.Close()
			require.NoError(t, ss.SetGroupByUser(groupByUser))

			infoAnon := GenerateStmtExecInfo4Test("digest_anon")
			infoAnon.User = anonAny.Username
			infoAnon.AuthAccount = stmtsummary.AuthAccountKey(anonAny)
			ss.Add(infoAnon)

			infoNamed := GenerateStmtExecInfo4Test("digest_named")
			infoNamed.User = namedAny.Username
			infoNamed.AuthAccount = stmtsummary.AuthAccountKey(namedAny)
			ss.Add(infoNamed)

			infoAnonOtherHost := GenerateStmtExecInfo4Test("digest_anon_host")
			infoAnonOtherHost.User = anonHost.Username
			infoAnonOtherHost.AuthAccount = stmtsummary.AuthAccountKey(anonHost)
			ss.Add(infoAnonOtherHost)

			// Anonymous ''@'%' sees only digest_anon.
			rows := NewMemReader(ss, columns, "", time.UTC, anonAny, false, nil, nil).Rows()
			require.Len(t, rows, 1)
			require.Equal(t, "digest_anon", rows[0][0].GetString())

			// Anonymous ''@'10.0.0.2' sees only digest_anon_host.
			rows = NewMemReader(ss, columns, "", time.UTC, anonHost, false, nil, nil).Rows()
			require.Len(t, rows, 1)
			require.Equal(t, "digest_anon_host", rows[0][0].GetString())

			// Named 'bob'@'%' sees only digest_named.
			rows = NewMemReader(ss, columns, "", time.UTC, namedAny, false, nil, nil).Rows()
			require.Len(t, rows, 1)
			require.Equal(t, "digest_named", rows[0][0].GetString())

			// Named 'bob'@'10.0.0.1' sees nothing.
			rows = NewMemReader(ss, columns, "", time.UTC, namedHost, false, nil, nil).Rows()
			require.Empty(t, rows)

			// PROCESS privilege sees all 3 rows.
			rows = NewMemReader(ss, columns, "", time.UTC, namedHost, true, nil, nil).Rows()
			require.Len(t, rows, 3)
		})
	}
}

func countOpenFileDescriptors() (int, bool) {
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return 0, false
	}
	return len(entries), true
}
