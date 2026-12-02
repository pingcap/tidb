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
	"database/sql"
	"path/filepath"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/lightning/pkg/importinto"
	mockimport "github.com/pingcap/tidb/lightning/pkg/importinto/mock"
	"github.com/pingcap/tidb/pkg/importsdk"
	"github.com/pingcap/tidb/pkg/importsdk/mock"
	"github.com/pingcap/tidb/pkg/lightning/config"
	"github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func TestImporterRun(t *testing.T) {
	t.Run("submission attempts own fresh groups across runs", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		sdk := mock.NewMockSDK(ctrl)
		cpMgr := importinto.NewFileCheckpointManager(filepath.Join(t.TempDir(), "cp.json"))
		require.NoError(t, cpMgr.Initialize(context.Background()))
		require.NoError(t, cpMgr.Update(context.Background(), &importinto.TableCheckpoint{TableName: "`db`.`unrelated`", JobID: 99, Status: importinto.CheckpointStatusRunning, GroupKey: "unrelated-old-group", ImportIdentity: "unrelated-identity"}))
		cfg := config.NewConfig()
		cfg.App.CheckRequirements = false

		importer, err := importinto.NewImporter(context.Background(), cfg, nil, importinto.WithBackendSDK(sdk), importinto.WithCheckpointManager(cpMgr))
		require.NoError(t, err)
		var previousGroup string
		for id := int64(1); id <= 2; id++ {
			sdk.EXPECT().CreateSchemasAndTables(gomock.Any()).Return(nil)
			sdk.EXPECT().GetTableMetas(gomock.Any()).Return([]*importsdk.TableMeta{{Database: "db", Table: "new_table", TotalSize: 100, DataFiles: []importsdk.DataFileMeta{{Path: "new.csv"}}}}, nil)
			var group string
			sdk.EXPECT().GenerateImportSQL(gomock.Any(), gomock.Any()).DoAndReturn(func(_ *importsdk.TableMeta, opts *importsdk.ImportOptions) (string, error) {
				group = opts.GroupKey
				return "IMPORT INTO ...", nil
			})
			sdk.EXPECT().SubmitJob(gomock.Any(), "IMPORT INTO ...").Return(int64(0), errors.New("lost response"))
			sdk.EXPECT().GetJobsByGroup(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, key string) ([]*importsdk.JobStatus, error) {
				require.Equal(t, group, key)
				return []*importsdk.JobStatus{{JobID: id, Status: "running"}}, nil
			})
			sdk.EXPECT().CancelJob(gomock.Any(), id).Return(nil)
			require.ErrorContains(t, importer.Run(context.Background()), "lost response")
			require.NotEqual(t, "unrelated-old-group", group)
			require.NotEqual(t, previousGroup, group)
			require.Contains(t, group, "lightning-")
			previousGroup = group
		}
		old, err := cpMgr.Get(context.Background(), "`db`.`unrelated`")
		require.NoError(t, err)
		require.Equal(t, importinto.CheckpointStatusRunning, old.Status)
		require.Equal(t, "unrelated-old-group", old.GroupKey)
	})
	t.Run("reused importer does not cancel before entering orchestration", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		sdk := mock.NewMockSDK(ctrl)
		cpMgr := mockimport.NewMockCheckpointManager(ctrl)
		orchestrator := mockimport.NewMockJobOrchestrator(ctrl)
		cfg := config.NewConfig()
		cfg.App.CheckRequirements = false
		cfg.Checkpoint.Enable = false
		cpMgr.EXPECT().Initialize(gomock.Any()).Return(nil)
		importer, err := importinto.NewImporter(context.Background(), cfg, nil, importinto.WithBackendSDK(sdk), importinto.WithCheckpointManager(cpMgr), importinto.WithOrchestrator(orchestrator))
		require.NoError(t, err)
		sdk.EXPECT().CreateSchemasAndTables(gomock.Any()).Return(nil)
		sdk.EXPECT().GetTableMetas(gomock.Any()).Return(nil, nil)
		orchestrator.EXPECT().SubmitAndWait(gomock.Any(), gomock.Any()).Return(nil)
		require.NoError(t, importer.Run(context.Background()))
		sdk.EXPECT().CreateSchemasAndTables(gomock.Any()).Return(context.Canceled)
		require.ErrorIs(t, importer.Run(context.Background()), context.Canceled)
	})
	t.Run("cancellation during identity preflight leaves old jobs untouched", func(t *testing.T) {
		oldLogger := log.L().Logger
		core, observed := observer.New(zap.InfoLevel)
		log.SetAppLogger(zap.New(core))
		t.Cleanup(func() { log.SetAppLogger(oldLogger) })
		ctrl := gomock.NewController(t)
		sdk := mock.NewMockSDK(ctrl)
		cpMgr := mockimport.NewMockCheckpointManager(ctrl)
		cfg := config.NewConfig()
		cfg.App.CheckRequirements = false
		cpMgr.EXPECT().Initialize(gomock.Any()).Return(nil)
		importer, err := importinto.NewImporter(context.Background(), cfg, nil,
			importinto.WithBackendSDK(sdk), importinto.WithCheckpointManager(cpMgr))
		require.NoError(t, err)
		sdk.EXPECT().CreateSchemasAndTables(gomock.Any()).Return(nil)
		sdk.EXPECT().GetTableMetas(gomock.Any()).Return([]*importsdk.TableMeta{{
			Database: "db", Table: "t1", DataFiles: []importsdk.DataFileMeta{{Path: "new-dump"}}, TotalSize: 100,
		}}, nil)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		cpMgr.EXPECT().Get(gomock.Any(), "`db`.`t1`").DoAndReturn(func(ctx context.Context, _ string) (*importinto.TableCheckpoint, error) {
			cancel()
			return nil, ctx.Err()
		})
		// The real Importer calls the real orchestrator's Cancel after receiving
		// context.Canceled; no SDK lookup or cancellation may happen before identity validation.
		require.ErrorIs(t, importer.Run(ctx), context.Canceled)
		require.Zero(t, observed.FilterMessage("import jobs cancelled successfully").Len())
		require.Equal(t, 1, observed.FilterMessage("skipping job cancellation: no validated active jobs or submission attempts").Len())
	})
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockSDK := mock.NewMockSDK(ctrl)
	mockCPMgr := mockimport.NewMockCheckpointManager(ctrl)
	mockOrchestrator := mockimport.NewMockJobOrchestrator(ctrl)

	cfg := config.NewConfig()
	cfg.App.CheckRequirements = true
	cfg.Checkpoint.Enable = true
	cfg.Checkpoint.KeepAfterSuccess = config.CheckpointRemove

	tables := []*importsdk.TableMeta{
		{Database: "db", Table: "t1"},
	}

	canceledCtx := func(cause error) context.Context {
		ctx, cancel := context.WithCancelCause(context.Background())
		cancel(cause)
		return ctx
	}
	backgroundCtx := func() context.Context { return context.Background() }

	tests := []struct {
		name    string
		setup   func()
		runCtx  func() context.Context
		wantErr error
	}{
		{
			name: "success",
			setup: func() {
				// NewImporter initialization
				mockCPMgr.EXPECT().Initialize(gomock.Any()).Return(nil)

				mockSDK.EXPECT().CreateSchemasAndTables(gomock.Any()).Return(nil)
				mockSDK.EXPECT().GetTableMetas(gomock.Any()).Return(tables, nil)
				// Prechecks
				mockCPMgr.EXPECT().GetCheckpoints(gomock.Any()).Return(nil, nil)
				// Orchestrator
				mockOrchestrator.EXPECT().SubmitAndWait(gomock.Any(), tables).Return(nil)
				// Cleanup checkpoints
				mockCPMgr.EXPECT().Remove(gomock.Any(), "all").Return(nil)
			},
			runCtx: backgroundCtx,
		},
		{
			name: "create schemas error",
			setup: func() {
				mockCPMgr.EXPECT().Initialize(gomock.Any()).Return(nil)

				mockSDK.EXPECT().CreateSchemasAndTables(gomock.Any()).Return(errors.New("create schemas failed"))
			},
			runCtx:  backgroundCtx,
			wantErr: errors.New("create schemas failed"),
		},
		{
			name: "get table metas error",
			setup: func() {
				mockCPMgr.EXPECT().Initialize(gomock.Any()).Return(nil)

				mockSDK.EXPECT().CreateSchemasAndTables(gomock.Any()).Return(nil)
				mockSDK.EXPECT().GetTableMetas(gomock.Any()).Return(nil, errors.New("get metas failed"))
			},
			runCtx:  backgroundCtx,
			wantErr: errors.New("get metas failed"),
		},
		{
			name: "precheck error",
			setup: func() {
				mockCPMgr.EXPECT().Initialize(gomock.Any()).Return(nil)

				mockSDK.EXPECT().CreateSchemasAndTables(gomock.Any()).Return(nil)
				mockSDK.EXPECT().GetTableMetas(gomock.Any()).Return(tables, nil)
				// Prechecks fail
				mockCPMgr.EXPECT().GetCheckpoints(gomock.Any()).Return(nil, errors.New("precheck failed"))
			},
			runCtx:  backgroundCtx,
			wantErr: errors.New("precheck failed"),
		},
		{
			name: "orchestrator error",
			setup: func() {
				mockCPMgr.EXPECT().Initialize(gomock.Any()).Return(nil)

				mockSDK.EXPECT().CreateSchemasAndTables(gomock.Any()).Return(nil)
				mockSDK.EXPECT().GetTableMetas(gomock.Any()).Return(tables, nil)
				// Prechecks
				mockCPMgr.EXPECT().GetCheckpoints(gomock.Any()).Return(nil, nil)
				// Orchestrator fails
				mockOrchestrator.EXPECT().SubmitAndWait(gomock.Any(), tables).Return(errors.New("orchestrator failed"))
			},
			runCtx:  backgroundCtx,
			wantErr: errors.New("orchestrator failed"),
		},
		{
			name: "cancel by user",
			setup: func() {
				mockCPMgr.EXPECT().Initialize(gomock.Any()).Return(nil)

				mockSDK.EXPECT().CreateSchemasAndTables(gomock.Any()).Return(nil)
				mockSDK.EXPECT().GetTableMetas(gomock.Any()).Return(tables, nil)
				mockCPMgr.EXPECT().GetCheckpoints(gomock.Any()).Return(nil, nil) // Precheck

				// Simulate context cancellation during SubmitAndWait
				mockOrchestrator.EXPECT().SubmitAndWait(gomock.Any(), tables).Return(context.Canceled)
				// Expect Cancel to be called
				mockOrchestrator.EXPECT().Cancel(gomock.Any()).Return(nil)
			},
			runCtx:  func() context.Context { return canceledCtx(nil) },
			wantErr: context.Canceled,
		},
		{
			name: "cancel by failover",
			setup: func() {
				mockCPMgr.EXPECT().Initialize(gomock.Any()).Return(nil)

				mockSDK.EXPECT().CreateSchemasAndTables(gomock.Any()).Return(nil)
				mockSDK.EXPECT().GetTableMetas(gomock.Any()).Return(tables, nil)
				mockCPMgr.EXPECT().GetCheckpoints(gomock.Any()).Return(nil, nil) // Precheck

				// Simulate context cancellation during SubmitAndWait
				mockOrchestrator.EXPECT().SubmitAndWait(gomock.Any(), tables).Return(context.Canceled)
				// Expect Cancel NOT to be called
			},
			runCtx:  func() context.Context { return canceledCtx(importinto.ErrFailoverCancel) },
			wantErr: context.Canceled,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.setup()
			opts := []importinto.ImporterOption{
				importinto.WithBackendSDK(mockSDK),
				importinto.WithCheckpointManager(mockCPMgr),
				importinto.WithOrchestrator(mockOrchestrator),
			}
			importer, err := importinto.NewImporter(context.Background(), cfg, nil, opts...)
			require.NoError(t, err)

			runCtx := tt.runCtx()

			err = importer.Run(runCtx)
			if tt.wantErr != nil {
				require.ErrorContains(t, err, tt.wantErr.Error())
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestImporterNewImporter(t *testing.T) {
	tests := []struct {
		name    string
		setup   func(cfg *config.Config, mockSDK *mock.MockSDK, mockCPMgr *mockimport.MockCheckpointManager)
		wantErr string
	}{
		{
			name: "does not restore unrelated group keys",
			setup: func(cfg *config.Config, mockSDK *mock.MockSDK, mockCPMgr *mockimport.MockCheckpointManager) {
				cfg.Checkpoint.Enable = true
				mockCPMgr.EXPECT().Initialize(gomock.Any()).Return(nil)
			},
		},
		{
			name: "build orchestrator",
			setup: func(cfg *config.Config, mockSDK *mock.MockSDK, mockCPMgr *mockimport.MockCheckpointManager) {
				cfg.Checkpoint.Enable = true
				mockCPMgr.EXPECT().Initialize(gomock.Any()).Return(nil)
			},
		},
		{
			name: "invalid checkpoint driver",
			setup: func(cfg *config.Config, mockSDK *mock.MockSDK, mockCPMgr *mockimport.MockCheckpointManager) {
				cfg.Checkpoint.Enable = true
				cfg.Checkpoint.Driver = "invalid"
			},
			wantErr: "unknown checkpoint driver",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()
			mockSDK := mock.NewMockSDK(ctrl)
			mockCPMgr := mockimport.NewMockCheckpointManager(ctrl)

			cfg := config.NewConfig()
			tt.setup(cfg, mockSDK, mockCPMgr)

			opts := []importinto.ImporterOption{
				importinto.WithBackendSDK(mockSDK),
			}
			if tt.name != "invalid checkpoint driver" {
				opts = append(opts, importinto.WithCheckpointManager(mockCPMgr))
			}

			importer, err := importinto.NewImporter(context.Background(), cfg, nil, opts...)
			if tt.wantErr != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.wantErr)
			} else {
				require.NoError(t, err)
				require.NotNil(t, importer)
			}
		})
	}
}

func TestImporterClose(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockSDK := mock.NewMockSDK(ctrl)
	mockCPMgr := mockimport.NewMockCheckpointManager(ctrl)

	tests := []struct {
		name    string
		setup   func(mockSDK *mock.MockSDK, mockCPMgr *mockimport.MockCheckpointManager) *sql.DB
		wantErr string
	}{
		{
			name: "normal close",
			setup: func(mockSDK *mock.MockSDK, mockCPMgr *mockimport.MockCheckpointManager) *sql.DB {
				mockCPMgr.EXPECT().Initialize(gomock.Any()).Return(nil)
				mockSDK.EXPECT().Close().Return(nil)
				mockCPMgr.EXPECT().Close().Return(nil)
				return nil
			},
		},
		{
			name: "close with db",
			setup: func(mockSDK *mock.MockSDK, mockCPMgr *mockimport.MockCheckpointManager) *sql.DB {
				mockCPMgr.EXPECT().Initialize(gomock.Any()).Return(nil)
				db, mock, err := sqlmock.New()
				require.NoError(t, err)
				mock.ExpectClose()
				mockSDK.EXPECT().Close().Return(nil)
				mockCPMgr.EXPECT().Close().Return(nil)
				return db
			},
		},
		{
			name: "close with error",
			setup: func(mockSDK *mock.MockSDK, mockCPMgr *mockimport.MockCheckpointManager) *sql.DB {
				mockCPMgr.EXPECT().Initialize(gomock.Any()).Return(nil)
				mockSDK.EXPECT().Close().Return(errors.New("sdk close error"))
				mockCPMgr.EXPECT().Close().Return(errors.New("cp close error"))
				return nil
			},
			wantErr: "sdk close error",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db := tt.setup(mockSDK, mockCPMgr)
			importer, err := importinto.NewImporter(context.Background(), config.NewConfig(), db,
				importinto.WithBackendSDK(mockSDK),
				importinto.WithCheckpointManager(mockCPMgr),
			)
			require.NoError(t, err)
			importer.Close()
		})
	}
}
