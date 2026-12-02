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

package ingest

import (
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/lightning/backend"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func diskDiagnosticTestContext(ctx context.Context) (context.Context, *observer.ObservedLogs) {
	core, logs := observer.New(zap.WarnLevel)
	return context.WithValue(ctx, logutil.CtxLogKey, zap.New(core)), logs
}

func setDiskDiagnosticTestRoot(t *testing.T, root string) {
	t.Helper()
	t.Cleanup(config.RestoreFunc())
	config.UpdateGlobal(func(cfg *config.Config) { cfg.TempDir = root })
}

func requireDiskDiagnosticSummary(t *testing.T, logs *observer.ObservedLogs) map[string]any {
	t.Helper()
	summaries := logs.FilterMessage("ingest disk usage diagnostic summary").All()
	require.Len(t, summaries, 1)
	return summaries[0].ContextMap()
}

func TestCreateLocalBackendLogsDiskUsageOnPrecheckFailure(t *testing.T) {
	root := t.TempDir()
	setDiskDiagnosticTestRoot(t, root)
	files := map[string]string{
		"tmp_ddl-4000/1/current.sst": "current job",
		"tmp_ddl-4000/2/other.sst":   "other job data",
		"download.sst":               "outside any job",
	}
	var fileBytes int64
	for path, data := range files {
		path = filepath.Join(root, path)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o700))
		require.NoError(t, os.WriteFile(path, []byte(data), 0o600))
		fileBytes += int64(len(data))
	}
	outside := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(outside, "must-not-be-walked"), []byte("outside"), 0o600))
	require.NoError(t, os.Symlink(outside, filepath.Join(root, "outside-link")))
	diskErr := dbterror.ErrIngestCheckEnvFailed.FastGenByArgs("disk is full")
	setBackendTestDiskRoot(t, &backendTestDiskRoot{precheck: func() error { return diskErr }})
	ctx, logs := diskDiagnosticTestContext(context.Background())
	job := &model.Job{ID: 1, Type: model.ActionAddIndex, ReorgMeta: &model.DDLReorgMeta{}}
	cfg, be, err := CreateLocalBackend(ctx, nil, job, true, false, 0)
	require.Same(t, diskErr, err)
	require.Nil(t, cfg)
	require.Nil(t, be)

	entries := logs.FilterMessage("ingest disk usage diagnostic entry").All()
	require.Len(t, entries, 7)
	byPath := make(map[string]map[string]any, len(entries))
	for _, entry := range entries {
		fields := entry.ContextMap()
		require.Equal(t, root, fields["root"])
		require.Equal(t, int64(1), fields["jobID"])
		require.Equal(t, "create-backend", fields["stage"])
		byPath[fields["path"].(string)] = fields
	}
	for path, data := range files {
		require.Contains(t, byPath, path)
		require.Equal(t, "file", byPath[path]["kind"])
		require.Equal(t, int64(len(data)), byPath[path]["logicalSizeBytes"])
	}
	for _, path := range []string{"tmp_ddl-4000", "tmp_ddl-4000/1", "tmp_ddl-4000/2"} {
		require.Contains(t, byPath, path)
		require.Equal(t, "dir", byPath[path]["kind"])
	}
	require.Equal(t, "symlink", byPath["outside-link"]["kind"])
	require.Equal(t, int64(len(outside)), byPath["outside-link"]["logicalSizeBytes"])
	summary := requireDiskDiagnosticSummary(t, logs)
	require.EqualValues(t, 7, summary["entries"])
	require.EqualValues(t, 3, summary["files"])
	require.EqualValues(t, 3, summary["directories"])
	require.EqualValues(t, 1, summary["symlinks"])
	require.Equal(t, fileBytes, summary["observedLogicalFileBytes"])
	require.Equal(t, false, summary["truncated"])
	require.Equal(t, false, summary["partial"])
	require.EqualValues(t, 0, summary["errors"])

	t.Run("symlinked root", func(t *testing.T) {
		actualRoot := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(actualRoot, "data.sst"), []byte("data"), 0o600))
		configuredRoot := filepath.Join(t.TempDir(), "linked-root")
		require.NoError(t, os.Symlink(actualRoot, configuredRoot))
		setDiskDiagnosticTestRoot(t, configuredRoot)
		ctx, logs := diskDiagnosticTestContext(context.Background())
		_, _, err := CreateLocalBackend(ctx, nil, job, true, false, 0)
		require.Same(t, diskErr, err)
		entries := logs.FilterMessage("ingest disk usage diagnostic entry").All()
		require.Len(t, entries, 1)
		fields := entries[0].ContextMap()
		require.Equal(t, configuredRoot, fields["root"])
		require.Equal(t, "data.sst", fields["path"])
		require.Equal(t, "file", fields["kind"])
		require.EqualValues(t, 4, fields["logicalSizeBytes"])
		summary := requireDiskDiagnosticSummary(t, logs)
		require.Equal(t, false, summary["partial"])
		require.EqualValues(t, 0, summary["errors"])
		require.EqualValues(t, 4, summary["observedLogicalFileBytes"])
	})
}

func TestRegisterLogsDiskUsageBeforeCleanup(t *testing.T) {
	bc := newBackendForDiskPressureTest(t)
	setDiskDiagnosticTestRoot(t, bc.cfg.LocalStoreDir)
	ctx, logs := diskDiagnosticTestContext(context.Background())
	bc.ctx = ctx
	diskErr := dbterror.ErrIngestCheckEnvFailed.FastGenByArgs("disk is full")
	checks := 0
	setBackendTestDiskRoot(t, &backendTestDiskRoot{precheck: func() error {
		checks++
		if checks == 2 {
			return diskErr
		}
		return nil
	}})
	tbl := tables.MockTableFromMeta(&model.TableInfo{Name: ast.NewCIStr("t")})
	engines, err := bc.Register([]int64{9, 3}, []bool{false, false}, tbl)
	require.ErrorIs(t, err, diskErr)
	require.True(t, dbterror.ErrIngestCheckEnvFailed.Equal(err))
	require.Nil(t, engines)
	_, engineUUID := backend.MakeUUID("t", 9)
	require.NoDirExists(t, filepath.Join(bc.cfg.LocalStoreDir, engineUUID.String()))

	entries := logs.FilterMessage("ingest disk usage diagnostic entry").All()
	require.NotEmpty(t, entries, "the first engine must be listed before cleanup")
	foundEngine := false
	for _, entry := range entries {
		fields := entry.ContextMap()
		require.Equal(t, int64(1), fields["jobID"])
		require.Equal(t, int64(3), fields["indexID"])
		require.Equal(t, "open-engine", fields["stage"])
		if fields["path"] == engineUUID.String() {
			require.Equal(t, "dir", fields["kind"])
			foundEngine = true
		}
	}
	require.True(t, foundEngine)
	require.Equal(t, false, requireDiskDiagnosticSummary(t, logs)["partial"])
}

func TestDiskUsageDiagnosticsAreBounded(t *testing.T) {
	for _, scenario := range []string{"entry limit", "canceled", "missing directory"} {
		t.Run(scenario, func(t *testing.T) {
			root := t.TempDir()
			ctx := context.Background()
			switch scenario {
			case "entry limit":
				for i := range 1001 {
					require.NoError(t, os.WriteFile(filepath.Join(root, fmt.Sprintf("%04d.sst", i)), []byte("x"), 0o600))
				}
			case "canceled":
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			case "missing directory":
				root = filepath.Join(root, "missing?secret-access-key=missing-root-secret")
			}
			setDiskDiagnosticTestRoot(t, root)
			diskErr := dbterror.ErrIngestCheckEnvFailed.FastGenByArgs("disk is full")
			setBackendTestDiskRoot(t, &backendTestDiskRoot{precheck: func() error { return diskErr }})
			ctx, logs := diskDiagnosticTestContext(ctx)
			job := &model.Job{ID: 1, Type: model.ActionAddIndex, ReorgMeta: &model.DDLReorgMeta{}}
			_, _, err := CreateLocalBackend(ctx, nil, job, false, false, 0)
			require.Same(t, diskErr, err)
			summary := requireDiskDiagnosticSummary(t, logs)
			require.Equal(t, true, summary["partial"])
			entries := logs.FilterMessage("ingest disk usage diagnostic entry").All()
			switch scenario {
			case "entry limit":
				require.Len(t, entries, 1000)
				require.Equal(t, true, summary["truncated"])
				require.EqualValues(t, 1000, summary["entries"])
				require.EqualValues(t, 1000, summary["observedLogicalFileBytes"])
			case "canceled":
				require.Empty(t, entries)
				require.Equal(t, true, summary["truncated"])
				require.Equal(t, "context canceled", summary["reason"])
			case "missing directory":
				require.Empty(t, entries)
				require.EqualValues(t, 1, summary["errors"])
				for _, entry := range logs.All() {
					require.NotContains(t, fmt.Sprint(entry.ContextMap()), "missing-root-secret")
				}
			}
		})
	}
}

func TestDiskUsageDiagnosticsRedactPathsAndOmitContents(t *testing.T) {
	root := filepath.Join(t.TempDir(), "volume?access-key=root-secret")
	require.NoError(t, os.Mkdir(root, 0o700))
	setDiskDiagnosticTestRoot(t, root)
	const content = "file-content-secret"
	require.NoError(t, os.WriteFile(filepath.Join(root, "data.sst?secret-access-key=filename-secret"), []byte(content), 0o600))
	require.NoError(t, os.Symlink(filepath.Join(t.TempDir(), "symlink-target-secret"), filepath.Join(root, "link")))
	diskErr := dbterror.ErrIngestCheckEnvFailed.FastGenByArgs("disk is full")
	setBackendTestDiskRoot(t, &backendTestDiskRoot{precheck: func() error { return diskErr }})
	ctx, logs := diskDiagnosticTestContext(context.Background())
	job := &model.Job{ID: 1, Type: model.ActionAddIndex, ReorgMeta: &model.DDLReorgMeta{}}
	_, _, err := CreateLocalBackend(ctx, nil, job, false, false, 0)
	require.Same(t, diskErr, err)
	require.Len(t, logs.FilterMessage("ingest disk usage diagnostic entry").All(), 2)
	require.EqualValues(t, len(content), requireDiskDiagnosticSummary(t, logs)["observedLogicalFileBytes"])
	for _, entry := range logs.All() {
		logged := entry.Message + fmt.Sprint(entry.ContextMap())
		for _, secret := range []string{"root-secret", "filename-secret", content, "symlink-target-secret"} {
			require.NotContains(t, logged, secret)
		}
	}
}

func TestDiskUsageDiagnosticsSkipHealthyCloudSortAndReuse(t *testing.T) {
	setDiskDiagnosticTestRoot(t, t.TempDir())
	oldMemRoot := LitMemRoot
	LitMemRoot = NewMemRootImpl(math.MaxInt64)
	t.Cleanup(func() { LitMemRoot = oldMemRoot })
	diskRoot := &backendTestDiskRoot{}
	setBackendTestDiskRoot(t, diskRoot)
	ctx, logs := diskDiagnosticTestContext(context.Background())
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/ingest/skipCreateLocalBackend", "return")
	job := &model.Job{ID: 1, Type: model.ActionAddIndex, ReorgMeta: &model.DDLReorgMeta{}}
	_, _, err := CreateLocalBackend(ctx, nil, job, false, false, 0)
	require.NoError(t, err)
	job.ReorgMeta.UseCloudStorage = true
	_, _, err = CreateLocalBackend(ctx, nil, job, false, false, 0)
	require.NoError(t, err)
	bc := newBackendForDiskPressureTest(t)
	bc.ctx = ctx
	engines := registerBackendTestEngines(t, bc)
	diskRoot.precheck = func() error {
		return dbterror.ErrIngestCheckEnvFailed.FastGenByArgs("disk is full")
	}
	reused, err := bc.Register([]int64{9, 3}, []bool{false, false}, nil)
	require.NoError(t, err)
	require.Same(t, engines[0], reused[0])
	require.Same(t, engines[1], reused[1])
	require.Empty(t, logs.FilterMessage("ingest disk usage diagnostic entry").All())
	require.Empty(t, logs.FilterMessage("ingest disk usage diagnostic summary").All())
}
