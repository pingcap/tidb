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

package domain_test

import (
	"archive/zip"
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/planner/extstore"
	"github.com/pingcap/tidb/pkg/testkit"
	stmtsummaryv2 "github.com/pingcap/tidb/pkg/util/stmtsummary/v2"
	"github.com/stretchr/testify/require"
)

func TestExtractPlanWithoutHistoryView(t *testing.T) {
	tempDir := t.TempDir()
	ctx := context.Background()
	storage, err := extstore.NewExtStorage(ctx, "file://"+tempDir, "")
	require.NoError(t, err)
	extstore.SetGlobalExtStorageForTest(storage)
	defer func() {
		extstore.SetGlobalExtStorageForTest(nil)
		storage.Close()
	}()

	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newTestKitWithRoot(t, store)
	tk.MustExec("set global tidb_enable_stmt_summary = 1")
	tk.MustExec("create table extract_visible (a int)")
	tk.MustExec("create table extract_protected (a int)")
	tk.MustExec("insert into extract_visible values (1)")
	tk.MustExec("insert into extract_protected values (2)")
	tk.MustExec("analyze table extract_visible, extract_protected")
	tk.MustExec("create masking policy p on extract_protected(a) as 0 enable")
	tk.MustQuery("select * from extract_visible join extract_protected").Check(testkit.Rows("1 0"))

	extractHandler := dom.GetExtractHandle()
	now := time.Now()
	task := domain.NewExtractPlanTask(now.Add(-time.Hour), now.Add(time.Hour))
	task.UseHistoryView = false
	for _, skipStats := range []bool{false, true} {
		task.SkipStats = skipStats
		name, err := extractHandler.ExtractTask(ctx, task)
		require.NoError(t, err)
		data, err := storage.ReadFile(ctx, filepath.Join(domain.GetExtractTaskDirName(), name))
		require.NoError(t, err)
		archive, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
		require.NoError(t, err)
		var statsFiles []string
		for _, file := range archive.File {
			if strings.HasPrefix(file.Name, "stats/") {
				statsFiles = append(statsFiles, file.Name)
			}
		}
		if skipStats {
			require.Empty(t, statsFiles)
		} else {
			require.ElementsMatch(t, []string{"stats/test.extract_visible.json"}, statsFiles)
		}
	}
}

func TestExtractWithoutStmtSummaryPersistedEnabled(t *testing.T) {
	tempDir := t.TempDir()
	ctx := context.Background()
	storage, err := extstore.NewExtStorage(ctx, "file://"+tempDir, "")
	require.NoError(t, err)
	extstore.SetGlobalExtStorageForTest(storage)
	defer func() {
		extstore.SetGlobalExtStorageForTest(nil)
		storage.Close()
	}()

	setupStmtSummary()
	closeStmtSummary()
	_, dom := testkit.CreateMockStoreAndDomain(t)
	extractHandler := dom.GetExtractHandle()
	task := domain.NewExtractPlanTask(time.Now(), time.Now())
	task.UseHistoryView = true
	_, err = extractHandler.ExtractTask(ctx, task)
	require.Error(t, err)
}

func TestExtractHandlePlanTask(t *testing.T) {
	tempDir := t.TempDir()
	ctx := context.Background()
	storage, err := extstore.NewExtStorage(ctx, "file://"+tempDir, "")
	require.NoError(t, err)
	extstore.SetGlobalExtStorageForTest(storage)
	defer func() {
		extstore.SetGlobalExtStorageForTest(nil)
		storage.Close()
	}()

	setupStmtSummary()
	defer closeStmtSummary()

	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newTestKitWithRoot(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(id int);")
	// Clear all statements.
	tk.MustExec("set global tidb_enable_stmt_summary = 0")
	tk.MustExec("set global tidb_enable_stmt_summary = 1")
	tk.MustQuery("select @@global.tidb_enable_stmt_summary").Check(testkit.Rows("1"))

	// new testkit
	tk = newTestKitWithRoot(t, store)
	tk.MustExec("use test")
	tk.MustQuery("select * from t")
	startTime := time.Now()
	time.Sleep(time.Second)
	tk.MustQuery("select COUNT(*) FROM INFORMATION_SCHEMA.STATEMENTS_SUMMARY_HISTORY WHERE STMT_TYPE = 'Select' AND SCHEMA_NAME = 'test' AND TABLE_NAMES = 'test.t'").Check(testkit.Rows("1"))
	time.Sleep(time.Second)
	end := time.Now()
	extractHandler := dom.GetExtractHandle()
	task := domain.NewExtractPlanTask(startTime, end)
	task.UseHistoryView = true
	name, err := extractHandler.ExtractTask(context.Background(), task)
	require.NoError(t, err)
	require.True(t, len(name) > 0)
}

func setupStmtSummary() {
	stmtsummaryv2.Setup(&stmtsummaryv2.Config{
		Filename: "tidb-statements.log",
	})
	config.UpdateGlobal(func(conf *config.Config) {
		conf.Instance.StmtSummaryEnablePersistent = true
	})
}

func closeStmtSummary() {
	config.UpdateGlobal(func(conf *config.Config) {
		conf.Instance.StmtSummaryEnablePersistent = false
	})
	stmtsummaryv2.GlobalStmtSummary.Close()
	_ = os.Remove(config.GetGlobalConfig().Instance.StmtSummaryFilename)
}

func newTestKit(t *testing.T, store kv.Storage) *testkit.TestKit {
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	return tk
}

func newTestKitWithRoot(t *testing.T, store kv.Storage) *testkit.TestKit {
	tk := newTestKit(t, store)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "%"}, nil, nil, nil))
	return tk
}
