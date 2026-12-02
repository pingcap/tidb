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

package importinto_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/lightning/pkg/importinto"
	mockimport "github.com/pingcap/tidb/lightning/pkg/importinto/mock"
	"github.com/pingcap/tidb/pkg/importsdk"
	sdkmock "github.com/pingcap/tidb/pkg/importsdk/mock"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/pingcap/tidb/pkg/lightning/config"
	"github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/pingcap/tidb/pkg/lightning/mydump"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

func observeContextDone(ctx context.Context) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		<-ctx.Done()
		close(done)
	}()
	return done
}

func channelClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// Keep identity preparation on the real submitter while mocking submission I/O.
func newMockJobSubmitter(ctrl *gomock.Controller, cfg *config.Config) *mockimport.MockJobSubmitter {
	if cfg == nil {
		cfg = config.NewConfig()
	}
	submitter := mockimport.NewMockJobSubmitter(ctrl)
	identityProvider := importinto.NewJobSubmitter(nil, cfg, "", log.L())
	submitter.EXPECT().ImportIdentity(gomock.Any()).DoAndReturn(identityProvider.ImportIdentity).AnyTimes()
	return submitter
}

// submittedCheckpoint exercises the real submission/checkpoint path when a test
// needs a checkpoint compatible with its current table and configuration.
func submittedCheckpoint(t *testing.T, cfg *config.Config, table *importsdk.TableMeta) *importinto.TableCheckpoint {
	t.Helper()
	ctx := context.Background()
	cpMgr := importinto.NewFileCheckpointManager(filepath.Join(t.TempDir(), "checkpoints.json"))
	require.NoError(t, cpMgr.Initialize(ctx))
	ctrl := gomock.NewController(t)
	submitter := newMockJobSubmitter(ctrl, cfg)
	submitter.EXPECT().StartBatch().Return("group1").AnyTimes()
	monitor := mockimport.NewMockJobMonitor(ctrl)
	submitter.EXPECT().SubmitTable(gomock.Any(), table).Return(&importinto.ImportJob{
		JobID: 1, TableMeta: table, GroupKey: "group1",
	}, nil)
	monitor.EXPECT().WaitForJobs(gomock.Any(), gomock.Any()).Return(nil)
	orchestrator := importinto.NewJobOrchestrator(importinto.OrchestratorConfig{
		Submitter: submitter, CheckpointMgr: cpMgr, Monitor: monitor, Logger: log.L(),
	})
	require.NoError(t, orchestrator.SubmitAndWait(ctx, []*importsdk.TableMeta{table}))
	cp, err := cpMgr.Get(ctx, common.UniqueTable(table.Database, table.Table))
	require.NoError(t, err)
	require.NotEmpty(t, cp.ImportIdentity)
	return cp
}

func TestJobOrchestratorSubmitAndWait(t *testing.T) {
	t.Run("identity preparation error stops preflight", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		submitter := mockimport.NewMockJobSubmitter(ctrl)
		cpMgr := mockimport.NewMockCheckpointManager(ctrl)
		table := &importsdk.TableMeta{Database: "db", Table: "t", TotalSize: 1, DataFiles: []importsdk.DataFileMeta{{Path: "t.csv"}}}
		identityErr := errors.New("identity preparation failed")
		cpMgr.EXPECT().Get(gomock.Any(), common.UniqueTable("db", "t")).Return(nil, nil)
		submitter.EXPECT().ImportIdentity(table).Return("", identityErr)
		orchestrator := importinto.NewJobOrchestrator(importinto.OrchestratorConfig{
			Submitter: submitter, CheckpointMgr: cpMgr, Monitor: mockimport.NewMockJobMonitor(ctrl), Logger: log.L(),
		})
		require.ErrorIs(t, orchestrator.SubmitAndWait(context.Background(), []*importsdk.TableMeta{table}), identityErr)
		require.NoError(t, orchestrator.Cancel(context.Background()))
	})
	t.Run("preflight reads overlap within the concurrency limit", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		cpMgr := mockimport.NewMockCheckpointManager(ctrl)
		var tables []*importsdk.TableMeta
		checkpoints := make(map[string]*importinto.TableCheckpoint)
		for _, name := range []string{"a", "b", "c", "d"} {
			table := &importsdk.TableMeta{Database: "db", Table: name, TotalSize: 1, DataFiles: []importsdk.DataFileMeta{{Path: name}}}
			tables = append(tables, table)
			cp := submittedCheckpoint(t, nil, table)
			cp.Status = importinto.CheckpointStatusFinished
			checkpoints[cp.TableName] = cp
		}
		var entered, active, maximum atomic.Int32
		bothStarted := make(chan struct{})
		cpMgr.EXPECT().Get(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, name string) (*importinto.TableCheckpoint, error) {
			concurrent := active.Add(1)
			defer active.Add(-1)
			for previous := maximum.Load(); concurrent > previous; previous = maximum.Load() {
				if maximum.CompareAndSwap(previous, concurrent) {
					break
				}
			}
			if entered.Add(1) == 2 {
				close(bothStarted)
			}
			select {
			case <-bothStarted:
				return checkpoints[name], nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}).AnyTimes()
		orchestrator := importinto.NewJobOrchestrator(importinto.OrchestratorConfig{
			Submitter: newMockJobSubmitter(ctrl, nil), CheckpointMgr: cpMgr,
			Monitor: mockimport.NewMockJobMonitor(ctrl), SDK: sdkmock.NewMockSDK(ctrl), Logger: log.L(), SubmitConcurrency: 2,
		})
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, orchestrator.SubmitAndWait(ctx, tables))
		require.Equal(t, int32(len(tables)), entered.Load())
		require.Equal(t, int32(2), maximum.Load())
	})
	for _, tableCount := range []int{1, 2} {
		t.Run("preflight cancellation after "+map[int]string{1: "last lookup", 2: "first lookup"}[tableCount], func(t *testing.T) {
			ctrl := gomock.NewController(t)
			cpMgr := mockimport.NewMockCheckpointManager(ctrl)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var tables []*importsdk.TableMeta
			for _, name := range []string{"a", "b"}[:tableCount] {
				table := &importsdk.TableMeta{Database: "db", Table: name, TotalSize: 1, DataFiles: []importsdk.DataFileMeta{{Path: name}}}
				tables = append(tables, table)
				cp := submittedCheckpoint(t, nil, table)
				cp.Status = importinto.CheckpointStatusFinished
				if name == "a" {
					cpMgr.EXPECT().Get(gomock.Any(), cp.TableName).DoAndReturn(func(context.Context, string) (*importinto.TableCheckpoint, error) {
						cancel()
						return cp, nil
					})
				}
			}
			orchestrator := importinto.NewJobOrchestrator(importinto.OrchestratorConfig{
				Submitter: newMockJobSubmitter(ctrl, nil), CheckpointMgr: cpMgr,
				Monitor: mockimport.NewMockJobMonitor(ctrl), SDK: sdkmock.NewMockSDK(ctrl), Logger: log.L(), SubmitConcurrency: 1,
			})
			require.ErrorIs(t, orchestrator.SubmitAndWait(ctx, tables), context.Canceled)
			require.NoError(t, orchestrator.Cancel(context.Background()))
		})
	}
	t.Run("canceled before submission has no group discovery authority", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		submitter := newMockJobSubmitter(ctrl, nil)
		cpMgr := mockimport.NewMockCheckpointManager(ctrl)
		orchestrator := importinto.NewJobOrchestrator(importinto.OrchestratorConfig{
			Submitter: submitter, CheckpointMgr: cpMgr, Monitor: mockimport.NewMockJobMonitor(ctrl), SDK: sdkmock.NewMockSDK(ctrl), Logger: log.L(),
		})
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		require.ErrorIs(t, orchestrator.SubmitAndWait(ctx, []*importsdk.TableMeta{{Database: "db", Table: "t1", TotalSize: 1, DataFiles: []importsdk.DataFileMeta{{Path: "f1"}}}}), context.Canceled)
		require.NoError(t, orchestrator.Cancel(context.Background()))
	})
	t.Run("no data skips checkpoint lookup", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		orchestrator := importinto.NewJobOrchestrator(importinto.OrchestratorConfig{
			Submitter: newMockJobSubmitter(ctrl, nil), CheckpointMgr: mockimport.NewMockCheckpointManager(ctrl),
			Monitor: mockimport.NewMockJobMonitor(ctrl), SDK: sdkmock.NewMockSDK(ctrl), Logger: log.L(),
		})
		require.NoError(t, orchestrator.SubmitAndWait(context.Background(), []*importsdk.TableMeta{
			{Database: "db", Table: "schema_only", TotalSize: 100},
			{Database: "db", Table: "empty", DataFiles: []importsdk.DataFileMeta{{Path: "empty"}}},
		}))
		require.NoError(t, orchestrator.Cancel(context.Background()))
	})
	fixture := submittedCheckpoint(t, nil, &importsdk.TableMeta{
		Database: "db", Table: "t1", DataFiles: []importsdk.DataFileMeta{{Path: "f1"}}, TotalSize: 100,
	})
	t.Run("finished checkpoint rejects another dump", func(t *testing.T) {
		ctx := context.Background()
		path := filepath.Join(t.TempDir(), "checkpoints.json")
		cpMgr := importinto.NewFileCheckpointManager(path)
		require.NoError(t, cpMgr.Initialize(ctx))
		ctrl := gomock.NewController(t)
		submitter := newMockJobSubmitter(ctrl, nil)
		submitter.EXPECT().StartBatch().Return("group1").AnyTimes()
		monitor := mockimport.NewMockJobMonitor(ctrl)
		sdk := sdkmock.NewMockSDK(ctrl)
		table := &importsdk.TableMeta{
			Database: "db", Table: "t1", TotalSize: 100,
			DataFiles: []importsdk.DataFileMeta{{Path: "dump-a/t1.csv", Size: 100}},
		}
		submitter.EXPECT().SubmitTable(gomock.Any(), table).Return(&importinto.ImportJob{
			JobID: 1, TableMeta: table, GroupKey: "group1",
		}, nil)
		monitor.EXPECT().WaitForJobs(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, _ []*importinto.ImportJob) error {
			cp, err := cpMgr.Get(ctx, common.UniqueTable("db", "t1"))
			require.NoError(t, err)
			cp.Status = importinto.CheckpointStatusFinished
			return cpMgr.Update(ctx, cp)
		})
		orchestrator := importinto.NewJobOrchestrator(importinto.OrchestratorConfig{
			Submitter: submitter, CheckpointMgr: cpMgr, Monitor: monitor, SDK: sdk, Logger: log.L(),
		})
		require.NoError(t, orchestrator.SubmitAndWait(ctx, []*importsdk.TableMeta{table}))

		cpMgr = importinto.NewFileCheckpointManager(path)
		require.NoError(t, cpMgr.Initialize(ctx))
		orchestrator = importinto.NewJobOrchestrator(importinto.OrchestratorConfig{
			Submitter: submitter, CheckpointMgr: cpMgr, Monitor: monitor, SDK: sdk, Logger: log.L(),
		})
		table.DataFiles[0].Path = "dump-b/t1.csv"
		// No submitter, monitor, or SDK expectations remain: a rejected restart
		// must not submit new work or cancel the restored job group.
		require.ErrorContains(t, orchestrator.SubmitAndWait(ctx, []*importsdk.TableMeta{table}), "checkpoint import identity")
	})
	for _, tc := range []struct {
		name    string
		mutate  func(*config.Config, *importsdk.TableMeta, *importinto.TableCheckpoint)
		matches bool
	}{
		{name: "unchanged finished restart", matches: true},
		{name: "reordered manifest", matches: true, mutate: func(_ *config.Config, table *importsdk.TableMeta, _ *importinto.TableCheckpoint) {
			table.DataFiles[0], table.DataFiles[1] = table.DataFiles[1], table.DataFiles[0]
		}},
		{name: "operational settings", matches: true, mutate: func(cfg *config.Config, _ *importsdk.TableMeta, cp *importinto.TableCheckpoint) {
			cfg.TaskID++
			cfg.App.TableConcurrency++
			cfg.Cron.LogProgress.Duration++
			cp.GroupKey = "another-group"
		}},
		{name: "source root", mutate: func(cfg *config.Config, _ *importsdk.TableMeta, _ *importinto.TableCheckpoint) {
			cfg.Mydumper.SourceDir += "/different"
		}},
		{name: "file size", mutate: func(_ *config.Config, table *importsdk.TableMeta, _ *importinto.TableCheckpoint) {
			table.DataFiles[0].Size++
		}},
		{name: "file format", mutate: func(_ *config.Config, table *importsdk.TableMeta, _ *importinto.TableCheckpoint) {
			table.DataFiles[0].Format = mydump.SourceTypeSQL
		}},
		{name: "file compression", mutate: func(_ *config.Config, table *importsdk.TableMeta, _ *importinto.TableCheckpoint) {
			table.DataFiles[0].Compression = mydump.CompressionGZ
		}},
		{name: "wildcard", mutate: func(_ *config.Config, table *importsdk.TableMeta, _ *importinto.TableCheckpoint) {
			table.WildcardPath += "/different"
		}},
		{name: "schema", mutate: func(_ *config.Config, table *importsdk.TableMeta, _ *importinto.TableCheckpoint) {
			table.SchemaFile += "/different"
		}},
		{name: "CSV options", mutate: func(cfg *config.Config, _ *importsdk.TableMeta, _ *importinto.TableCheckpoint) {
			cfg.Mydumper.CSV.FieldsTerminatedBy = "|"
		}},
		{name: "data charset", mutate: func(cfg *config.Config, _ *importsdk.TableMeta, _ *importinto.TableCheckpoint) {
			cfg.Mydumper.DataCharacterSet = "gbk"
		}},
		{name: "schema charset", mutate: func(cfg *config.Config, _ *importsdk.TableMeta, _ *importinto.TableCheckpoint) {
			cfg.Mydumper.CharacterSet = "gbk"
		}},
		{name: "SQL mode", mutate: func(cfg *config.Config, _ *importsdk.TableMeta, _ *importinto.TableCheckpoint) { cfg.TiDB.SQLMode++ }},
		{name: "session SQL mode", mutate: func(cfg *config.Config, _ *importsdk.TableMeta, _ *importinto.TableCheckpoint) {
			cfg.TiDB.Vars = map[string]string{"sql_mode": "ANSI_QUOTES"}
		}},
		{name: "session timezone", mutate: func(cfg *config.Config, _ *importsdk.TableMeta, _ *importinto.TableCheckpoint) {
			cfg.TiDB.Vars = map[string]string{"time_zone": "+08:00"}
		}},
		{name: "split file", mutate: func(cfg *config.Config, _ *importsdk.TableMeta, _ *importinto.TableCheckpoint) {
			cfg.Mydumper.StrictFormat = !cfg.Mydumper.StrictFormat
		}},
		{name: "target host", mutate: func(cfg *config.Config, _ *importsdk.TableMeta, _ *importinto.TableCheckpoint) {
			cfg.TiDB.Host = "another-host"
		}},
		{name: "target port", mutate: func(cfg *config.Config, _ *importsdk.TableMeta, _ *importinto.TableCheckpoint) { cfg.TiDB.Port++ }},
		{name: "target user", mutate: func(cfg *config.Config, _ *importsdk.TableMeta, _ *importinto.TableCheckpoint) {
			// A shared SQL endpoint can route keyspace-qualified logins to different targets.
			cfg.TiDB.User = "another-keyspace.root"
		}},
		{name: "target keyspace", mutate: func(cfg *config.Config, _ *importsdk.TableMeta, _ *importinto.TableCheckpoint) {
			cfg.TikvImporter.KeyspaceName = "another-keyspace"
		}},
		{name: "legacy checkpoint", mutate: func(_ *config.Config, _ *importsdk.TableMeta, cp *importinto.TableCheckpoint) { cp.ImportIdentity = "" }},
		{name: "unknown identity version", mutate: func(_ *config.Config, _ *importsdk.TableMeta, cp *importinto.TableCheckpoint) {
			cp.ImportIdentity = "v99:unknown"
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			cfg := config.NewConfig()
			cfg.Mydumper.SourceDir = "s3://bucket/dump?secret-access-key=checkpoint-secret"
			table := &importsdk.TableMeta{Database: "db", Table: "t1", TotalSize: 100,
				WildcardPath: "s3://bucket/dump/t1.*.csv", SchemaFile: "db.t1-schema.sql",
				DataFiles: []importsdk.DataFileMeta{
					{Path: "t1.1.csv", Size: 50, Format: mydump.SourceTypeCSV},
					{Path: "t1.2.csv", Size: 50, Format: mydump.SourceTypeCSV},
				},
			}
			cp := submittedCheckpoint(t, cfg, table)
			cp.Status = importinto.CheckpointStatusFinished
			if tc.mutate != nil {
				tc.mutate(cfg, table, cp)
			}
			path := filepath.Join(t.TempDir(), "checkpoints.json")
			cpMgr := importinto.NewFileCheckpointManager(path)
			require.NoError(t, cpMgr.Initialize(ctx))
			require.NoError(t, cpMgr.Update(ctx, cp))
			before, err := os.ReadFile(path)
			require.NoError(t, err)
			require.NotContains(t, string(before), "checkpoint-secret")
			cpMgr = importinto.NewFileCheckpointManager(path)
			require.NoError(t, cpMgr.Initialize(ctx))
			ctrl := gomock.NewController(t)
			orchestrator := importinto.NewJobOrchestrator(importinto.OrchestratorConfig{
				Submitter: newMockJobSubmitter(ctrl, cfg), CheckpointMgr: cpMgr,
				Monitor: mockimport.NewMockJobMonitor(ctrl), SDK: sdkmock.NewMockSDK(ctrl), Logger: log.L(),
			})
			err = orchestrator.SubmitAndWait(ctx, []*importsdk.TableMeta{table})
			if tc.matches {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, "checkpoint import identity")
				require.Contains(t, err.Error(), "new checkpoint location")
				if tc.name == "legacy checkpoint" {
					require.NotContains(t, err.Error(), "original input")
				}
				require.NotContains(t, err.Error(), "checkpoint-secret")
			}
			after, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Equal(t, before, after)
		})
	}

	for _, wrapped := range []bool{false, true} {
		name := "effective submitter options"
		if wrapped {
			name += " through interface wrapper"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			cfg := config.NewConfig()
			cfg.Mydumper.SourceDir = "s3://bucket/dump?external-id=external-value"
			table := &importsdk.TableMeta{Database: "db", Table: "t1", TotalSize: 100, DataFiles: []importsdk.DataFileMeta{{Path: "t1.csv"}}}
			cp := submittedCheckpoint(t, cfg, table)
			cp.Status = importinto.CheckpointStatusFinished
			cpMgr := importinto.NewFileCheckpointManager(filepath.Join(t.TempDir(), "checkpoints.json"))
			require.NoError(t, cpMgr.Initialize(ctx))
			require.NoError(t, cpMgr.Update(ctx, cp))
			ctrl := gomock.NewController(t)
			sdk := sdkmock.NewMockSDK(ctrl)
			submitter := importinto.NewJobSubmitter(sdk, cfg, "group1", log.L(), importinto.WithJobSubmitterStripS3ExternalIDForImportSQL(true))
			if wrapped {
				submitter = struct{ importinto.JobSubmitter }{submitter}
			}
			orchestrator := importinto.NewJobOrchestrator(importinto.OrchestratorConfig{
				Submitter: submitter, CheckpointMgr: cpMgr,
				Monitor: mockimport.NewMockJobMonitor(ctrl), SDK: sdk, Logger: log.L(),
			})
			require.ErrorContains(t, orchestrator.SubmitAndWait(ctx, []*importsdk.TableMeta{table}), "checkpoint import identity")
		})
	}

	for _, status := range []importinto.CheckpointStatus{importinto.CheckpointStatusFinished, importinto.CheckpointStatusRunning} {
		t.Run("mixed batch rejects "+status.String(), func(t *testing.T) {
			ctx := context.Background()
			path := filepath.Join(t.TempDir(), "checkpoints.json")
			cpMgr := importinto.NewFileCheckpointManager(path)
			require.NoError(t, cpMgr.Initialize(ctx))
			table := &importsdk.TableMeta{Database: "db", Table: "t1", TotalSize: 100, DataFiles: []importsdk.DataFileMeta{{Path: "dump-a"}}}
			cp := submittedCheckpoint(t, nil, table)
			cp.Status = status
			require.NoError(t, cpMgr.Update(ctx, cp))
			table.DataFiles[0].Path = "dump-b"
			fresh := &importsdk.TableMeta{Database: "db", Table: "fresh", TotalSize: 100, DataFiles: []importsdk.DataFileMeta{{Path: "fresh"}}}
			running := &importsdk.TableMeta{Database: "db", Table: "running", TotalSize: 100, DataFiles: []importsdk.DataFileMeta{{Path: "running"}}}
			require.NoError(t, cpMgr.Update(ctx, submittedCheckpoint(t, nil, running)))
			before, err := os.ReadFile(path)
			require.NoError(t, err)
			ctrl := gomock.NewController(t)
			orchestrator := importinto.NewJobOrchestrator(importinto.OrchestratorConfig{
				Submitter: newMockJobSubmitter(ctrl, nil), CheckpointMgr: cpMgr,
				Monitor: mockimport.NewMockJobMonitor(ctrl), SDK: sdkmock.NewMockSDK(ctrl), Logger: log.L(),
			})
			for _, tables := range [][]*importsdk.TableMeta{{fresh, running, table}, {table, running, fresh}} {
				require.ErrorContains(t, orchestrator.SubmitAndWait(ctx, tables), "checkpoint import identity")
			}
			after, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Equal(t, before, after)
		})
	}

	tests := []struct {
		name    string
		tables  []*importsdk.TableMeta
		setup   func(mockSubmitter *mockimport.MockJobSubmitter, mockCpMgr *mockimport.MockCheckpointManager, mockMonitor *mockimport.MockJobMonitor, mockSDK *sdkmock.MockSDK)
		wantErr bool
	}{
		{
			name:   "no tables",
			tables: []*importsdk.TableMeta{},
			setup: func(mockSubmitter *mockimport.MockJobSubmitter, mockCpMgr *mockimport.MockCheckpointManager, mockMonitor *mockimport.MockJobMonitor, mockSDK *sdkmock.MockSDK) {
			},
		},
		{
			name: "one table, successful submission",
			tables: []*importsdk.TableMeta{
				{Database: "db", Table: "t1", DataFiles: []importsdk.DataFileMeta{{Path: "f1"}}, TotalSize: 100},
				{Database: "db", Table: "schema_only", TotalSize: 100},
				{Database: "db", Table: "zero_size", DataFiles: []importsdk.DataFileMeta{{Path: "empty"}}},
			},
			setup: func(mockSubmitter *mockimport.MockJobSubmitter, mockCpMgr *mockimport.MockCheckpointManager, mockMonitor *mockimport.MockJobMonitor, mockSDK *sdkmock.MockSDK) {
				mockCpMgr.EXPECT().Get(gomock.Any(), gomock.Any()).Return(nil, nil)
				mockSubmitter.EXPECT().SubmitTable(gomock.Any(), gomock.Any()).Return(&importinto.ImportJob{
					JobID:     1,
					TableMeta: &importsdk.TableMeta{Database: "db", Table: "t1"},
					GroupKey:  "group1",
				}, nil)
				mockCpMgr.EXPECT().Update(gomock.Any(), gomock.Any()).Return(nil)
				mockMonitor.EXPECT().WaitForJobs(gomock.Any(), gomock.Any()).Return(nil)
			},
		},
		{
			name: "one table, already finished",
			tables: []*importsdk.TableMeta{
				{Database: "db", Table: "t1", DataFiles: []importsdk.DataFileMeta{{Path: "f1"}}, TotalSize: 100},
			},
			setup: func(mockSubmitter *mockimport.MockJobSubmitter, mockCpMgr *mockimport.MockCheckpointManager, mockMonitor *mockimport.MockJobMonitor, mockSDK *sdkmock.MockSDK) {
				mockCpMgr.EXPECT().Get(gomock.Any(), gomock.Any()).Return(&importinto.TableCheckpoint{
					Status:         importinto.CheckpointStatusFinished,
					ImportIdentity: fixture.ImportIdentity,
					GroupKey:       fixture.GroupKey,
				}, nil)
			},
		},
		{
			name: "one table, resume running",
			tables: []*importsdk.TableMeta{
				{Database: "db", Table: "t1", DataFiles: []importsdk.DataFileMeta{{Path: "f1"}}, TotalSize: 100},
			},
			setup: func(mockSubmitter *mockimport.MockJobSubmitter, mockCpMgr *mockimport.MockCheckpointManager, mockMonitor *mockimport.MockJobMonitor, mockSDK *sdkmock.MockSDK) {
				mockCpMgr.EXPECT().Get(gomock.Any(), gomock.Any()).Return(&importinto.TableCheckpoint{
					JobID:          1,
					Status:         importinto.CheckpointStatusRunning,
					ImportIdentity: fixture.ImportIdentity,
					GroupKey:       fixture.GroupKey,
				}, nil)

				mockMonitor.EXPECT().WaitForJobs(gomock.Any(), gomock.Any()).Return(nil)
			},
		},
		{
			name: "one table, resubmit failed",
			tables: []*importsdk.TableMeta{
				{Database: "db", Table: "t1", DataFiles: []importsdk.DataFileMeta{{Path: "f1"}}, TotalSize: 100},
			},
			setup: func(mockSubmitter *mockimport.MockJobSubmitter, mockCpMgr *mockimport.MockCheckpointManager, mockMonitor *mockimport.MockJobMonitor, mockSDK *sdkmock.MockSDK) {
				mockCpMgr.EXPECT().Get(gomock.Any(), gomock.Any()).Return(&importinto.TableCheckpoint{
					JobID:          1,
					Status:         importinto.CheckpointStatusFailed,
					ImportIdentity: fixture.ImportIdentity,
					GroupKey:       fixture.GroupKey,
				}, nil)
				mockSubmitter.EXPECT().SubmitTable(gomock.Any(), gomock.Any()).Return(&importinto.ImportJob{
					JobID:     2,
					TableMeta: &importsdk.TableMeta{Database: "db", Table: "t1"},
					GroupKey:  "group1",
				}, nil)
				mockCpMgr.EXPECT().Update(gomock.Any(), gomock.Any()).Return(nil)
				mockMonitor.EXPECT().WaitForJobs(gomock.Any(), gomock.Any()).Return(nil)
			},
		},
		{
			name: "submission error",
			tables: []*importsdk.TableMeta{
				{Database: "db", Table: "t1", DataFiles: []importsdk.DataFileMeta{{Path: "f1"}}, TotalSize: 100},
			},
			setup: func(mockSubmitter *mockimport.MockJobSubmitter, mockCpMgr *mockimport.MockCheckpointManager, mockMonitor *mockimport.MockJobMonitor, mockSDK *sdkmock.MockSDK) {
				mockCpMgr.EXPECT().Get(gomock.Any(), gomock.Any()).Return(nil, nil)
				mockSubmitter.EXPECT().SubmitTable(gomock.Any(), gomock.Any()).Return(nil, errors.New("submit error"))

				mockSDK.EXPECT().GetJobsByGroup(gomock.Any(), "group1").Return([]*importsdk.JobStatus{}, nil)
			},
			wantErr: true,
		},
		{
			name: "monitor error",
			tables: []*importsdk.TableMeta{
				{Database: "db", Table: "t1", DataFiles: []importsdk.DataFileMeta{{Path: "f1"}}, TotalSize: 100},
			},
			setup: func(mockSubmitter *mockimport.MockJobSubmitter, mockCpMgr *mockimport.MockCheckpointManager, mockMonitor *mockimport.MockJobMonitor, mockSDK *sdkmock.MockSDK) {
				mockCpMgr.EXPECT().Get(gomock.Any(), gomock.Any()).Return(nil, nil)
				mockSubmitter.EXPECT().SubmitTable(gomock.Any(), gomock.Any()).Return(&importinto.ImportJob{
					JobID:     1,
					TableMeta: &importsdk.TableMeta{Database: "db", Table: "t1"},
					GroupKey:  "group1",
				}, nil)
				mockCpMgr.EXPECT().Update(gomock.Any(), gomock.Any()).Return(nil)
				mockMonitor.EXPECT().WaitForJobs(gomock.Any(), gomock.Any()).Return(errors.New("monitor error"))
				mockSDK.EXPECT().GetJobsByGroup(gomock.Any(), "group1").Return([]*importsdk.JobStatus{
					{JobID: 1, Status: "running"},
				}, nil)
				mockSDK.EXPECT().CancelJob(gomock.Any(), int64(1)).Return(nil)
				mockCpMgr.EXPECT().Update(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, cp *importinto.TableCheckpoint) error {
					require.Equal(t, common.UniqueTable("db", "t1"), cp.TableName)
					require.Equal(t, int64(1), cp.JobID)
					require.Equal(t, importinto.CheckpointStatusFailed, cp.Status)
					require.Equal(t, "cancelled by user", cp.Message)
					require.Equal(t, "group1", cp.GroupKey)
					return nil
				})
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()
			mockSubmitter := newMockJobSubmitter(ctrl, nil)
			mockSubmitter.EXPECT().StartBatch().Return("group1").AnyTimes()
			mockCpMgr := mockimport.NewMockCheckpointManager(ctrl)
			mockMonitor := mockimport.NewMockJobMonitor(ctrl)
			mockSDK := sdkmock.NewMockSDK(ctrl)

			orchestrator := importinto.NewJobOrchestrator(importinto.OrchestratorConfig{
				Submitter:         mockSubmitter,
				CheckpointMgr:     mockCpMgr,
				SDK:               mockSDK,
				Monitor:           mockMonitor,
				SubmitConcurrency: 2,
				PollInterval:      time.Millisecond,
				Logger:            log.L(),
			})

			tt.setup(mockSubmitter, mockCpMgr, mockMonitor, mockSDK)
			err := orchestrator.SubmitAndWait(context.Background(), tt.tables)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestJobOrchestratorSubmissionErrorStillRecordsSubmittedJobs(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockSubmitter := newMockJobSubmitter(ctrl, nil)
	mockSubmitter.EXPECT().StartBatch().Return("group1").AnyTimes()
	mockCpMgr := mockimport.NewMockCheckpointManager(ctrl)
	mockMonitor := mockimport.NewMockJobMonitor(ctrl)
	mockSDK := sdkmock.NewMockSDK(ctrl)

	orchestrator := importinto.NewJobOrchestrator(importinto.OrchestratorConfig{
		Submitter:         mockSubmitter,
		CheckpointMgr:     mockCpMgr,
		SDK:               mockSDK,
		Monitor:           mockMonitor,
		SubmitConcurrency: 2,
		PollInterval:      time.Millisecond,
		Logger:            log.L(),
	})

	tables := []*importsdk.TableMeta{
		{Database: "db", Table: "t1", DataFiles: []importsdk.DataFileMeta{{Path: "f1"}}, TotalSize: 100},
		{Database: "db", Table: "t2", DataFiles: []importsdk.DataFileMeta{{Path: "f2"}}, TotalSize: 100},
	}

	mockCpMgr.EXPECT().Get(gomock.Any(), common.UniqueTable("db", "t1")).Return(nil, nil)
	mockCpMgr.EXPECT().Get(gomock.Any(), common.UniqueTable("db", "t2")).Return(nil, nil)

	t2Started := make(chan struct{})
	t1Failed := make(chan struct{})
	mockSubmitter.EXPECT().SubmitTable(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, tableMeta *importsdk.TableMeta) (*importinto.ImportJob, error) {
		switch tableMeta.Table {
		case "t1":
			<-t2Started
			close(t1Failed)
			return nil, errors.New("submit error")
		case "t2":
			close(t2Started)
			<-t1Failed
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			default:
			}
			return &importinto.ImportJob{
				JobID:     1,
				TableMeta: tableMeta,
				GroupKey:  "group1",
			}, nil
		default:
			return nil, errors.New("unexpected table")
		}
	}).Times(2)

	mockCpMgr.EXPECT().Update(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, cp *importinto.TableCheckpoint) error {
		require.NoError(t, ctx.Err())
		require.Equal(t, common.UniqueTable("db", "t2"), cp.TableName)
		require.Equal(t, int64(1), cp.JobID)
		require.Equal(t, importinto.CheckpointStatusRunning, cp.Status)
		require.Equal(t, "group1", cp.GroupKey)
		return nil
	})

	mockSDK.EXPECT().GetJobsByGroup(gomock.Any(), "group1").Return([]*importsdk.JobStatus{
		{JobID: 1, Status: "running"},
	}, nil)
	mockSDK.EXPECT().CancelJob(gomock.Any(), int64(1)).Return(nil)
	mockCpMgr.EXPECT().Update(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, cp *importinto.TableCheckpoint) error {
		require.Equal(t, common.UniqueTable("db", "t2"), cp.TableName)
		require.Equal(t, int64(1), cp.JobID)
		require.Equal(t, importinto.CheckpointStatusFailed, cp.Status)
		require.Equal(t, "cancelled by user", cp.Message)
		require.Equal(t, "group1", cp.GroupKey)
		return nil
	})

	require.Error(t, orchestrator.SubmitAndWait(context.Background(), tables))
}

func TestJobOrchestratorSubmissionErrorStillCancelsRunningCheckpointJobs(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockSubmitter := newMockJobSubmitter(ctrl, nil)
	mockSubmitter.EXPECT().StartBatch().Return("fresh-group")
	mockCpMgr := mockimport.NewMockCheckpointManager(ctrl)
	mockMonitor := mockimport.NewMockJobMonitor(ctrl)
	mockSDK := sdkmock.NewMockSDK(ctrl)

	orchestrator := importinto.NewJobOrchestrator(importinto.OrchestratorConfig{
		Submitter:         mockSubmitter,
		CheckpointMgr:     mockCpMgr,
		SDK:               mockSDK,
		Monitor:           mockMonitor,
		SubmitConcurrency: 1,
		PollInterval:      time.Millisecond,
		Logger:            log.L(),
	})

	tables := []*importsdk.TableMeta{
		{Database: "db", Table: "t2", DataFiles: []importsdk.DataFileMeta{{Path: "f2"}}, TotalSize: 100},
		{Database: "db", Table: "t1", DataFiles: []importsdk.DataFileMeta{{Path: "f1"}}, TotalSize: 100},
	}

	checkpoint := submittedCheckpoint(t, nil, tables[1])
	gomock.InOrder(
		mockCpMgr.EXPECT().Get(gomock.Any(), common.UniqueTable("db", "t2")).Return(nil, nil),
		mockCpMgr.EXPECT().Get(gomock.Any(), common.UniqueTable("db", "t1")).Return(checkpoint, nil),
		mockSubmitter.EXPECT().SubmitTable(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, tableMeta *importsdk.TableMeta) (*importinto.ImportJob, error) {
			require.Equal(t, "t2", tableMeta.Table)
			return nil, errors.New("submit error")
		}),

		mockSDK.EXPECT().GetJobsByGroup(gomock.Any(), "fresh-group").Return([]*importsdk.JobStatus{
			{JobID: 2, Status: "running"},
		}, nil),
		mockSDK.EXPECT().CancelJob(gomock.Any(), int64(2)).Return(nil),
		mockSDK.EXPECT().GetJobsByGroup(gomock.Any(), "group1").Return([]*importsdk.JobStatus{
			{JobID: 1, Status: "running"},
			{JobID: 99, Status: "running"},
		}, nil),
		mockSDK.EXPECT().CancelJob(gomock.Any(), int64(1)).Return(nil),
		mockCpMgr.EXPECT().Update(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, cp *importinto.TableCheckpoint) error {
			require.Equal(t, common.UniqueTable("db", "t1"), cp.TableName)
			require.Equal(t, int64(1), cp.JobID)
			require.Equal(t, importinto.CheckpointStatusFailed, cp.Status)
			require.Equal(t, "cancelled by user", cp.Message)
			require.Equal(t, "group1", cp.GroupKey)
			require.Equal(t, checkpoint.ImportIdentity, cp.ImportIdentity)
			return nil
		}),
	)

	require.Error(t, orchestrator.SubmitAndWait(context.Background(), tables))
}

func TestJobOrchestratorSubmitGraceStartsAfterContextCancel(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/lightning/pkg/importinto/setSubmitGraceTimeout", `return("50ms")`))
	t.Cleanup(func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/lightning/pkg/importinto/setSubmitGraceTimeout"))
	})

	mockSubmitter := newMockJobSubmitter(ctrl, nil)
	mockSubmitter.EXPECT().StartBatch().Return("group1").AnyTimes()
	mockCpMgr := mockimport.NewMockCheckpointManager(ctrl)
	mockMonitor := mockimport.NewMockJobMonitor(ctrl)
	mockSDK := sdkmock.NewMockSDK(ctrl)

	orchestrator := importinto.NewJobOrchestrator(importinto.OrchestratorConfig{
		Submitter:         mockSubmitter,
		CheckpointMgr:     mockCpMgr,
		SDK:               mockSDK,
		Monitor:           mockMonitor,
		SubmitConcurrency: 1,
		PollInterval:      time.Millisecond,
		Logger:            log.L(),
	})

	tables := []*importsdk.TableMeta{
		{Database: "db", Table: "t1", DataFiles: []importsdk.DataFileMeta{{Path: "f1"}}, TotalSize: 100},
	}

	mockCpMgr.EXPECT().Get(gomock.Any(), common.UniqueTable("db", "t1")).Return(nil, nil)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	submitStarted := make(chan struct{})
	parentCanceled := make(chan struct{})
	submitCheckedAfterCancel := make(chan struct{})
	allowSubmitReturn := make(chan struct{})
	var submitCtxDone <-chan struct{}
	mockSubmitter.EXPECT().SubmitTable(gomock.Any(), gomock.Any()).DoAndReturn(func(submitCtx context.Context, tableMeta *importsdk.TableMeta) (*importinto.ImportJob, error) {
		submitCtxDone = observeContextDone(submitCtx)
		close(submitStarted)
		<-parentCanceled
		select {
		case <-submitCtx.Done():
			return nil, submitCtx.Err()
		default:
		}
		close(submitCheckedAfterCancel)
		<-allowSubmitReturn
		return &importinto.ImportJob{
			JobID:     1,
			TableMeta: tableMeta,
			GroupKey:  "group1",
		}, nil
	})

	mockCpMgr.EXPECT().Update(gomock.Any(), gomock.Any()).DoAndReturn(func(updateCtx context.Context, cp *importinto.TableCheckpoint) error {
		require.NoError(t, updateCtx.Err())
		require.Equal(t, common.UniqueTable("db", "t1"), cp.TableName)
		require.Equal(t, int64(1), cp.JobID)
		require.Equal(t, importinto.CheckpointStatusRunning, cp.Status)
		require.Equal(t, "group1", cp.GroupKey)
		return nil
	})
	mockMonitor.EXPECT().WaitForJobs(gomock.Any(), gomock.Any()).Return(context.Canceled)

	errCh := make(chan error, 1)
	go func() {
		errCh <- orchestrator.SubmitAndWait(ctx, tables)
	}()

	<-submitStarted
	require.Never(t, func() bool {
		return channelClosed(submitCtxDone)
	}, 80*time.Millisecond, 10*time.Millisecond)
	cancel()
	close(parentCanceled)
	<-submitCheckedAfterCancel
	close(allowSubmitReturn)

	err := <-errCh
	require.ErrorIs(t, err, context.Canceled)
}

func TestJobOrchestratorRecordSubmissionGetsFreshGraceTimeout(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/lightning/pkg/importinto/setSubmitGraceTimeout", `return("50ms")`))
	t.Cleanup(func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/lightning/pkg/importinto/setSubmitGraceTimeout"))
	})

	mockSubmitter := newMockJobSubmitter(ctrl, nil)
	mockSubmitter.EXPECT().StartBatch().Return("group1").AnyTimes()
	mockCpMgr := mockimport.NewMockCheckpointManager(ctrl)
	mockMonitor := mockimport.NewMockJobMonitor(ctrl)
	mockSDK := sdkmock.NewMockSDK(ctrl)

	orchestrator := importinto.NewJobOrchestrator(importinto.OrchestratorConfig{
		Submitter:         mockSubmitter,
		CheckpointMgr:     mockCpMgr,
		SDK:               mockSDK,
		Monitor:           mockMonitor,
		SubmitConcurrency: 1,
		PollInterval:      time.Millisecond,
		Logger:            log.L(),
	})

	tables := []*importsdk.TableMeta{
		{Database: "db", Table: "t1", DataFiles: []importsdk.DataFileMeta{{Path: "f1"}}, TotalSize: 100},
	}

	mockCpMgr.EXPECT().Get(gomock.Any(), common.UniqueTable("db", "t1")).Return(nil, nil)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	submitStarted := make(chan struct{})
	parentCanceled := make(chan struct{})
	submitCheckedAfterCancel := make(chan struct{})
	allowSubmitReturn := make(chan struct{})
	updateStarted := make(chan struct{})
	allowUpdateReturn := make(chan struct{})
	var submitCtxDone <-chan struct{}
	var updateCtxDone <-chan struct{}
	mockSubmitter.EXPECT().SubmitTable(gomock.Any(), gomock.Any()).DoAndReturn(func(submitCtx context.Context, tableMeta *importsdk.TableMeta) (*importinto.ImportJob, error) {
		submitCtxDone = observeContextDone(submitCtx)
		close(submitStarted)
		<-parentCanceled
		select {
		case <-submitCtx.Done():
			return nil, submitCtx.Err()
		default:
		}
		close(submitCheckedAfterCancel)
		<-allowSubmitReturn
		return &importinto.ImportJob{
			JobID:     1,
			TableMeta: tableMeta,
			GroupKey:  "group1",
		}, nil
	})

	mockCpMgr.EXPECT().Update(gomock.Any(), gomock.Any()).DoAndReturn(func(updateCtx context.Context, cp *importinto.TableCheckpoint) error {
		updateCtxDone = observeContextDone(updateCtx)
		close(updateStarted)
		select {
		case <-updateCtx.Done():
			return updateCtx.Err()
		default:
		}
		<-allowUpdateReturn
		require.Equal(t, common.UniqueTable("db", "t1"), cp.TableName)
		require.Equal(t, int64(1), cp.JobID)
		require.Equal(t, importinto.CheckpointStatusRunning, cp.Status)
		require.Equal(t, "group1", cp.GroupKey)
		return nil
	})
	mockMonitor.EXPECT().WaitForJobs(gomock.Any(), gomock.Any()).Return(context.Canceled)

	errCh := make(chan error, 1)
	go func() {
		errCh <- orchestrator.SubmitAndWait(ctx, tables)
	}()

	<-submitStarted
	cancel()
	close(parentCanceled)
	<-submitCheckedAfterCancel
	require.Never(t, func() bool {
		return channelClosed(submitCtxDone)
	}, 40*time.Millisecond, 5*time.Millisecond)
	close(allowSubmitReturn)

	<-updateStarted
	require.Never(t, func() bool {
		return channelClosed(updateCtxDone)
	}, 20*time.Millisecond, 5*time.Millisecond)
	close(allowUpdateReturn)

	err := <-errCh
	require.ErrorIs(t, err, context.Canceled)
}

func TestJobOrchestratorCancel(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockSubmitter := newMockJobSubmitter(ctrl, nil)
	mockSubmitter.EXPECT().StartBatch().Return("group1").AnyTimes()
	mockCpMgr := mockimport.NewMockCheckpointManager(ctrl)
	mockMonitor := mockimport.NewMockJobMonitor(ctrl)
	mockSDK := sdkmock.NewMockSDK(ctrl)

	logger := log.L()

	orchestrator := importinto.NewJobOrchestrator(importinto.OrchestratorConfig{
		Submitter:         mockSubmitter,
		CheckpointMgr:     mockCpMgr,
		SDK:               mockSDK,
		Monitor:           mockMonitor,
		SubmitConcurrency: 2,
		PollInterval:      time.Millisecond,
		Logger:            logger,
	})

	// Setup active jobs
	tables := []*importsdk.TableMeta{
		{Database: "db", Table: "t1", DataFiles: []importsdk.DataFileMeta{{Path: "f1"}}, TotalSize: 100},
		{Database: "db", Table: "t2", DataFiles: []importsdk.DataFileMeta{{Path: "f2"}}, TotalSize: 100},
	}

	mockCpMgr.EXPECT().Get(gomock.Any(), gomock.Any()).Return(nil, nil)
	mockSubmitter.EXPECT().SubmitTable(gomock.Any(), gomock.Any()).Return(&importinto.ImportJob{
		JobID:     1,
		TableMeta: &importsdk.TableMeta{Database: "db", Table: "t1"},
		GroupKey:  "group1",
	}, nil)
	mockCpMgr.EXPECT().Update(gomock.Any(), gomock.Any()).Return(nil)

	mockCpMgr.EXPECT().Get(gomock.Any(), gomock.Any()).Return(nil, nil)
	mockSubmitter.EXPECT().SubmitTable(gomock.Any(), gomock.Any()).Return(&importinto.ImportJob{
		JobID:     2,
		TableMeta: &importsdk.TableMeta{Database: "db", Table: "t2"},
		GroupKey:  "group1",
	}, nil)
	mockCpMgr.EXPECT().Update(gomock.Any(), gomock.Any()).Return(nil)

	mockMonitor.EXPECT().WaitForJobs(gomock.Any(), gomock.Any()).Return(nil)

	err := orchestrator.SubmitAndWait(context.Background(), tables)
	require.NoError(t, err)

	// Now call Cancel
	// Expect GetJobsByGroup
	mockSDK.EXPECT().GetJobsByGroup(gomock.Any(), "group1").Return([]*importsdk.JobStatus{
		{JobID: 1, Status: "finished"},
		{JobID: 2, Status: "running"},
	}, nil)

	// Expect CancelJob only for job 2
	mockSDK.EXPECT().CancelJob(gomock.Any(), int64(2)).Return(nil)
	expectedCps := map[string]struct {
		jobID   int64
		status  importinto.CheckpointStatus
		message string
	}{
		common.UniqueTable("db", "t1"): {jobID: 1, status: importinto.CheckpointStatusFinished},
		common.UniqueTable("db", "t2"): {jobID: 2, status: importinto.CheckpointStatusFailed, message: "cancelled by user"},
	}
	mockCpMgr.EXPECT().Update(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, cp *importinto.TableCheckpoint) error {
		exp, ok := expectedCps[cp.TableName]
		require.True(t, ok)
		require.Equal(t, exp.jobID, cp.JobID)
		require.Equal(t, exp.status, cp.Status)
		require.Equal(t, exp.message, cp.Message)
		require.Equal(t, "group1", cp.GroupKey)
		delete(expectedCps, cp.TableName)
		return nil
	}).Times(2)

	err = orchestrator.Cancel(context.Background())
	require.NoError(t, err)
}

func TestJobOrchestratorCancelWithoutActiveJobs(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockSubmitter := newMockJobSubmitter(ctrl, nil)
	mockCpMgr := mockimport.NewMockCheckpointManager(ctrl)
	mockMonitor := mockimport.NewMockJobMonitor(ctrl)
	mockSDK := sdkmock.NewMockSDK(ctrl)

	orchestrator := importinto.NewJobOrchestrator(importinto.OrchestratorConfig{
		Submitter:     mockSubmitter,
		CheckpointMgr: mockCpMgr,
		SDK:           mockSDK,
		Monitor:       mockMonitor,
		Logger:        log.L(),
	})

	// A restored group is ineligible for cancellation before a nonempty batch
	// passes preflight, even when Cancel is called directly.
	require.NoError(t, orchestrator.Cancel(context.Background()))
	require.NoError(t, orchestrator.SubmitAndWait(context.Background(), nil))
	require.NoError(t, orchestrator.Cancel(context.Background()))
	table := &importsdk.TableMeta{Database: "db", Table: "t1", DataFiles: []importsdk.DataFileMeta{{Path: "f1"}}, TotalSize: 100}
	cp := submittedCheckpoint(t, nil, table)
	cp.Status = importinto.CheckpointStatusFinished
	mockCpMgr.EXPECT().Get(gomock.Any(), cp.TableName).Return(cp, nil)
	require.NoError(t, orchestrator.SubmitAndWait(context.Background(), []*importsdk.TableMeta{table}))

	require.NoError(t, orchestrator.Cancel(context.Background()))

	// A subsequent failed preflight revokes the earlier batch's eligibility.
	cp.ImportIdentity = ""
	mockCpMgr.EXPECT().Get(gomock.Any(), cp.TableName).Return(cp, nil)
	require.ErrorContains(t, orchestrator.SubmitAndWait(context.Background(), []*importsdk.TableMeta{table}), "checkpoint import identity")
	require.NoError(t, orchestrator.Cancel(context.Background()))
}

func TestJobOrchestratorCancelRetriesOnTaskNotFound(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockSubmitter := newMockJobSubmitter(ctrl, nil)
	mockSubmitter.EXPECT().StartBatch().Return("group1").AnyTimes()
	mockCpMgr := mockimport.NewMockCheckpointManager(ctrl)
	mockMonitor := mockimport.NewMockJobMonitor(ctrl)
	mockSDK := sdkmock.NewMockSDK(ctrl)

	orchestrator := importinto.NewJobOrchestrator(importinto.OrchestratorConfig{
		Submitter:     mockSubmitter,
		CheckpointMgr: mockCpMgr,
		SDK:           mockSDK,
		Monitor:       mockMonitor,
		Logger:        log.L(),
	})

	// A restored group is ineligible for cancellation before a nonempty batch
	// passes preflight, even when Cancel is called directly.
	require.NoError(t, orchestrator.Cancel(context.Background()))
	require.NoError(t, orchestrator.SubmitAndWait(context.Background(), nil))
	require.NoError(t, orchestrator.Cancel(context.Background()))
	table := &importsdk.TableMeta{Database: "db", Table: "t1", DataFiles: []importsdk.DataFileMeta{{Path: "f1"}}, TotalSize: 100}
	cp := submittedCheckpoint(t, nil, table)
	cp.Status = importinto.CheckpointStatusRunning
	mockCpMgr.EXPECT().Get(gomock.Any(), cp.TableName).Return(cp, nil)
	mockMonitor.EXPECT().WaitForJobs(gomock.Any(), gomock.Any()).Return(context.Canceled)
	require.ErrorIs(t, orchestrator.SubmitAndWait(context.Background(), []*importsdk.TableMeta{table}), context.Canceled)

	mockSDK.EXPECT().GetJobsByGroup(gomock.Any(), "group1").Return([]*importsdk.JobStatus{
		{JobID: 1, Status: "running"},
	}, nil)

	gomock.InOrder(
		mockSDK.EXPECT().CancelJob(gomock.Any(), int64(1)).Return(errors.New("task not found")),
		mockSDK.EXPECT().CancelJob(gomock.Any(), int64(1)).Return(errors.New("task not found")),
		mockSDK.EXPECT().CancelJob(gomock.Any(), int64(1)).Return(nil),
	)

	mockCpMgr.EXPECT().Update(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, updated *importinto.TableCheckpoint) error {
		require.Equal(t, cp.GroupKey, updated.GroupKey)
		require.Equal(t, cp.ImportIdentity, updated.ImportIdentity)
		require.Equal(t, importinto.CheckpointStatusFailed, updated.Status)
		return nil
	})
	require.NoError(t, orchestrator.Cancel(context.Background()))
}

func TestJobOrchestratorGroupOwnership(t *testing.T) {
	for _, lookupFails := range []bool{false, true} {
		t.Run(map[bool]string{false: "all groups", true: "one group lookup fails"}[lookupFails], func(t *testing.T) {
			ctx := context.Background()
			cpMgr := importinto.NewFileCheckpointManager(filepath.Join(t.TempDir(), "cp.json"))
			require.NoError(t, cpMgr.Initialize(ctx))
			groups := []string{"old-a", "old-b", "", "new-group"}
			tables := make([]*importsdk.TableMeta, 4)
			identities := make(map[int64]string)
			for i, name := range []string{"a", "b", "ungrouped", "new"} {
				tables[i] = &importsdk.TableMeta{Database: "db", Table: name, TotalSize: 100, DataFiles: []importsdk.DataFileMeta{{Path: name + ".csv"}}}
				if i < 3 {
					cp := submittedCheckpoint(t, nil, tables[i])
					cp.JobID, cp.GroupKey = int64(i+1), groups[i]
					identities[cp.JobID] = cp.ImportIdentity
					require.NoError(t, cpMgr.Update(ctx, cp))
				}
			}
			ctrl := gomock.NewController(t)
			submitter := newMockJobSubmitter(ctrl, nil)
			monitor := mockimport.NewMockJobMonitor(ctrl)
			sdk := sdkmock.NewMockSDK(ctrl)
			submitter.EXPECT().StartBatch().Return("new-group")
			submitter.EXPECT().SubmitTable(gomock.Any(), tables[3]).Return(&importinto.ImportJob{JobID: 4, TableMeta: tables[3], GroupKey: "new-group"}, nil)
			monitor.EXPECT().WaitForJobs(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, jobs []*importinto.ImportJob) error {
				require.Len(t, jobs, 4)
				for _, job := range jobs {
					require.Equal(t, groups[job.JobID-1], job.GroupKey)
					if job.JobID < 4 {
						require.Equal(t, identities[job.JobID], job.ImportIdentity)
					} else {
						identities[job.JobID] = job.ImportIdentity
					}
				}
				return nil
			})
			orchestrator := importinto.NewJobOrchestrator(importinto.OrchestratorConfig{Submitter: submitter, CheckpointMgr: cpMgr, Monitor: monitor, SDK: sdk, Logger: log.L()})
			require.NoError(t, orchestrator.SubmitAndWait(ctx, tables))
			sdk.EXPECT().GetJobStatus(gomock.Any(), int64(3)).Return(&importsdk.JobStatus{JobID: 3, Status: "running"}, nil)
			sdk.EXPECT().GetJobsByGroup(gomock.Any(), "new-group").Return([]*importsdk.JobStatus{{JobID: 4, Status: "running"}, {JobID: 5, Status: "running"}}, nil)
			if lookupFails {
				sdk.EXPECT().GetJobsByGroup(gomock.Any(), "old-a").Return(nil, errors.New("group lookup failed"))
			} else {
				sdk.EXPECT().GetJobsByGroup(gomock.Any(), "old-a").Return([]*importsdk.JobStatus{{JobID: 1, Status: "running"}, {JobID: 99, Status: "running"}}, nil)
				sdk.EXPECT().CancelJob(gomock.Any(), int64(1)).Return(nil)
			}
			sdk.EXPECT().GetJobsByGroup(gomock.Any(), "old-b").Return([]*importsdk.JobStatus{{JobID: 2, Status: "finished"}, {JobID: 98, Status: "running"}}, nil)
			for _, id := range []int64{3, 4, 5} {
				sdk.EXPECT().CancelJob(gomock.Any(), id).Return(nil)
			}
			err := orchestrator.Cancel(ctx)
			if lookupFails {
				require.ErrorContains(t, err, "group lookup failed")
			} else {
				require.NoError(t, err)
			}
			for i, table := range tables {
				cp, err := cpMgr.Get(ctx, common.UniqueTable(table.Database, table.Table))
				require.NoError(t, err)
				require.Equal(t, groups[i], cp.GroupKey)
				require.Equal(t, identities[int64(i+1)], cp.ImportIdentity)
				want := importinto.CheckpointStatusFailed
				if i == 1 {
					want = importinto.CheckpointStatusFinished
				}
				if i == 0 && lookupFails {
					want = importinto.CheckpointStatusRunning
				}
				require.Equal(t, want, cp.Status)
			}
			// A later finished-only batch loses all authority over the previous groups.
			require.NoError(t, orchestrator.SubmitAndWait(ctx, tables[1:2]))
			require.NoError(t, orchestrator.Cancel(ctx))
		})
	}
}
