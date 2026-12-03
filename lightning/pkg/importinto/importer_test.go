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
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/lightning/pkg/importinto"
	mockimport "github.com/pingcap/tidb/lightning/pkg/importinto/mock"
	"github.com/pingcap/tidb/pkg/importsdk"
	"github.com/pingcap/tidb/pkg/importsdk/mock"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/pingcap/tidb/pkg/lightning/config"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

func TestImporterRun(t *testing.T) {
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
				// initGroupKey
				mockCPMgr.EXPECT().GetCheckpoints(gomock.Any()).Return(nil, nil)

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
				mockCPMgr.EXPECT().GetCheckpoints(gomock.Any()).Return(nil, nil)

				mockSDK.EXPECT().CreateSchemasAndTables(gomock.Any()).Return(errors.New("create schemas failed"))
			},
			runCtx:  backgroundCtx,
			wantErr: errors.New("create schemas failed"),
		},
		{
			name: "get table metas error",
			setup: func() {
				mockCPMgr.EXPECT().Initialize(gomock.Any()).Return(nil)
				mockCPMgr.EXPECT().GetCheckpoints(gomock.Any()).Return(nil, nil)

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
				mockCPMgr.EXPECT().GetCheckpoints(gomock.Any()).Return(nil, nil)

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
				mockCPMgr.EXPECT().GetCheckpoints(gomock.Any()).Return(nil, nil)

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
				mockCPMgr.EXPECT().GetCheckpoints(gomock.Any()).Return(nil, nil)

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
				mockCPMgr.EXPECT().GetCheckpoints(gomock.Any()).Return(nil, nil)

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

	for _, tt := range []struct {
		name       string
		enabled    bool
		result     error
		wantCancel bool
	}{
		{name: "file marker persists after successful origin run", enabled: true},
		{name: "externally supplied file manager marks with checkpoint config disabled"},
		{name: "orchestrator error leaves file unmarked", enabled: true, result: errors.New("orchestrator failed")},
		{name: "cancellation leaves file unmarked", enabled: true, result: context.Canceled, wantCancel: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			sdk := mock.NewMockSDK(ctrl)
			orchestrator := mockimport.NewMockJobOrchestrator(ctrl)
			cfg := config.NewConfig()
			cfg.App.CheckRequirements = false
			cfg.Checkpoint.Enable = tt.enabled
			cfg.Checkpoint.KeepAfterSuccess = config.CheckpointOrigin
			filePath := filepath.Join(t.TempDir(), "checkpoints.json")
			mgr := importinto.NewFileCheckpointManager(filePath)
			ctx := context.Background()
			importer, err := importinto.NewImporter(ctx, cfg, nil,
				importinto.WithBackendSDK(sdk),
				importinto.WithCheckpointManager(mgr),
				importinto.WithOrchestrator(orchestrator))
			require.NoError(t, err)
			require.False(t, mgr.IsCompleted())
			sdk.EXPECT().CreateSchemasAndTables(gomock.Any()).Return(nil)
			sdk.EXPECT().GetTableMetas(gomock.Any()).Return(tables, nil)
			orchestrator.EXPECT().SubmitAndWait(gomock.Any(), tables).Return(tt.result)
			if tt.wantCancel {
				orchestrator.EXPECT().Cancel(gomock.Any()).Return(nil)
			}
			err = importer.Run(ctx)
			if tt.result == nil {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tt.result.Error())
			}
			require.Equal(t, tt.result == nil, mgr.IsCompleted())
			reopened := importinto.NewFileCheckpointManager(filePath)
			require.NoError(t, reopened.Initialize(ctx))
			require.Equal(t, tt.result == nil, reopened.IsCompleted())
		})
	}

	for _, tt := range []struct {
		name        string
		keep        config.CheckpointKeepStrategy
		wantRemoved bool
	}{
		{name: "cancellation after success removes file", keep: config.CheckpointRemove, wantRemoved: true},
		{name: "cancellation after success marks retained file", keep: config.CheckpointOrigin},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			sdk := mock.NewMockSDK(ctrl)
			orchestrator := mockimport.NewMockJobOrchestrator(ctrl)
			cfg := config.NewConfig()
			cfg.App.CheckRequirements = false
			cfg.Checkpoint.Enable = true
			cfg.Checkpoint.KeepAfterSuccess = tt.keep
			filePath := filepath.Join(t.TempDir(), "checkpoints.json")
			mgr := importinto.NewFileCheckpointManager(filePath)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			importer, err := importinto.NewImporter(ctx, cfg, nil,
				importinto.WithBackendSDK(sdk),
				importinto.WithCheckpointManager(mgr),
				importinto.WithOrchestrator(orchestrator))
			require.NoError(t, err)
			require.NoError(t, mgr.Update(ctx, &importinto.TableCheckpoint{
				TableName: "db.t1", Status: importinto.CheckpointStatusFinished,
			}))
			sdk.EXPECT().CreateSchemasAndTables(gomock.Any()).Return(nil)
			sdk.EXPECT().GetTableMetas(gomock.Any()).Return(tables, nil)
			orchestrator.EXPECT().SubmitAndWait(gomock.Any(), tables).DoAndReturn(func(context.Context, []*importsdk.TableMeta) error {
				cancel()
				return nil
			})
			require.NoError(t, importer.Run(ctx))
			if tt.wantRemoved {
				require.NoFileExists(t, filePath)
			} else {
				reopened := importinto.NewFileCheckpointManager(filePath)
				require.NoError(t, reopened.Initialize(context.Background()))
				require.True(t, reopened.IsCompleted())
			}
		})
	}

	for _, tc := range []struct {
		name       string
		keep       config.CheckpointKeepStrategy
		failDelete bool
	}{
		{name: "file marker write failure falls back to removal"},
		{name: "file marker and removal failure leaves unsafe file", failDelete: true},
		{name: "file marker failure warns on origin retention", keep: config.CheckpointOrigin},
		{name: "file marker failure warns on rename retention", keep: config.CheckpointRename},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			sdk := mock.NewMockSDK(ctrl)
			orchestrator := mockimport.NewMockJobOrchestrator(ctrl)
			cfg := config.NewConfig()
			cfg.App.CheckRequirements = false
			cfg.Checkpoint.Enable = true
			cfg.Checkpoint.KeepAfterSuccess = tc.keep
			filePath := filepath.Join(t.TempDir(), "checkpoints.json")
			mgr := importinto.NewFileCheckpointManager(filePath)
			ctx := context.Background()
			importer, err := importinto.NewImporter(ctx, cfg, nil,
				importinto.WithBackendSDK(sdk),
				importinto.WithCheckpointManager(mgr),
				importinto.WithOrchestrator(orchestrator))
			require.NoError(t, err)
			require.NoError(t, mgr.Update(ctx, &importinto.TableCheckpoint{TableName: "db.t1"}))
			sdk.EXPECT().CreateSchemasAndTables(gomock.Any()).Return(nil)
			sdk.EXPECT().GetTableMetas(gomock.Any()).Return(tables, nil)
			orchestrator.EXPECT().SubmitAndWait(gomock.Any(), tables).Return(nil)
			require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/objstore/local_write_file_err", `return("marker write failed")`))
			t.Cleanup(func() {
				require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/objstore/local_write_file_err"))
			})
			if tc.failDelete {
				require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/objstore/local_delete_file_err", `return("checkpoint delete failed")`))
				t.Cleanup(func() {
					require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/objstore/local_delete_file_err"))
				})
			}
			err = importer.Run(ctx)
			if tc.failDelete || tc.keep != config.CheckpointRemove {
				require.ErrorContains(t, err, "marker write failed")
				require.ErrorContains(t, err, "choose a new checkpoint file path")
				require.FileExists(t, filePath)
				if tc.failDelete {
					require.ErrorContains(t, err, "checkpoint delete failed")
				}
			} else {
				require.NoError(t, err)
				require.NoFileExists(t, filePath)
			}
			require.False(t, mgr.IsCompleted())
			reopened := importinto.NewFileCheckpointManager(filePath)
			require.NoError(t, reopened.Initialize(ctx))
			require.False(t, reopened.IsCompleted())
			cp, err := reopened.Get(ctx, "db.t1")
			require.NoError(t, err)
			if tc.failDelete || tc.keep != config.CheckpointRemove {
				require.NotNil(t, cp)
			} else {
				require.Nil(t, cp)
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
			name: "restored group key",
			setup: func(cfg *config.Config, mockSDK *mock.MockSDK, mockCPMgr *mockimport.MockCheckpointManager) {
				cfg.Checkpoint.Enable = true
				mockCPMgr.EXPECT().Initialize(gomock.Any()).Return(nil)
				mockCPMgr.EXPECT().GetCheckpoints(gomock.Any()).Return([]*importinto.TableCheckpoint{
					{GroupKey: "restored-group-key"},
				}, nil)
			},
		},
		{
			name: "build orchestrator",
			setup: func(cfg *config.Config, mockSDK *mock.MockSDK, mockCPMgr *mockimport.MockCheckpointManager) {
				cfg.Checkpoint.Enable = true
				mockCPMgr.EXPECT().Initialize(gomock.Any()).Return(nil)
				mockCPMgr.EXPECT().GetCheckpoints(gomock.Any()).Return(nil, nil)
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

	for _, enabled := range []bool{true, false} {
		name := "completed configured file rejected before import"
		if !enabled {
			name = "completed external file rejected before import"
		}
		t.Run(name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			sdk := mock.NewMockSDK(ctrl)
			ctx := context.Background()
			filePath := filepath.Join(t.TempDir(), "secret-checkpoint-file.json")
			mgr := importinto.NewFileCheckpointManager(filePath)
			require.NoError(t, mgr.Initialize(ctx))
			require.NoError(t, mgr.MarkCompleted(ctx))

			cfg := config.NewConfig()
			cfg.App.CheckRequirements = false
			cfg.Checkpoint.Enable = enabled
			cfg.Checkpoint.Driver = config.CheckpointDriverFile
			cfg.Checkpoint.DSN = filePath
			opts := []importinto.ImporterOption{importinto.WithBackendSDK(sdk)}
			if !enabled {
				opts = append(opts, importinto.WithCheckpointManager(importinto.NewFileCheckpointManager(filePath)))
			}
			importer, err := importinto.NewImporter(ctx, cfg, nil, opts...)
			require.Nil(t, importer)
			require.True(t, common.ErrInvalidCheckpoint.Equal(err))
			require.ErrorContains(t, err, "choose a new checkpoint file path")
			require.ErrorContains(t, err, "remove or rename")
			require.NotContains(t, err.Error(), "secret")
		})
	}

	t.Run("completed file is rejected before source setup", func(t *testing.T) {
		ctx := context.Background()
		filePath := filepath.Join(t.TempDir(), "checkpoints.json")
		mgr := importinto.NewFileCheckpointManager(filePath)
		require.NoError(t, mgr.Initialize(ctx))
		require.NoError(t, mgr.MarkCompleted(ctx))

		cfg := config.NewConfig()
		cfg.App.CheckRequirements = false
		cfg.Checkpoint.Enable = true
		cfg.Checkpoint.Driver = config.CheckpointDriverFile
		cfg.Checkpoint.DSN = filePath
		cfg.Mydumper.SourceDir = "unsupported://unavailable"
		importer, err := importinto.NewImporter(ctx, cfg, nil)
		require.Nil(t, importer)
		require.True(t, common.ErrInvalidCheckpoint.Equal(err), "expected completed checkpoint error, got %v", err)
		require.ErrorContains(t, err, "choose a new checkpoint file path")
	})

	t.Run("nonfile checkpoint manager waits for source setup", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		cpMgr := mockimport.NewMockCheckpointManager(ctrl)
		cfg := config.NewConfig()
		cfg.Checkpoint.Enable = true
		cfg.Checkpoint.Driver = config.CheckpointDriverMySQL
		cfg.Mydumper.SourceDir = "unsupported://unavailable"
		importer, err := importinto.NewImporter(context.Background(), cfg, nil, importinto.WithCheckpointManager(cpMgr))
		require.Nil(t, importer)
		require.ErrorContains(t, err, "failed to parse storage backend URL")
	})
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
				mockCPMgr.EXPECT().GetCheckpoints(gomock.Any()).Return(nil, nil)
				mockSDK.EXPECT().Close().Return(nil)
				mockCPMgr.EXPECT().Close().Return(nil)
				return nil
			},
		},
		{
			name: "close with db",
			setup: func(mockSDK *mock.MockSDK, mockCPMgr *mockimport.MockCheckpointManager) *sql.DB {
				mockCPMgr.EXPECT().Initialize(gomock.Any()).Return(nil)
				mockCPMgr.EXPECT().GetCheckpoints(gomock.Any()).Return(nil, nil)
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
				mockCPMgr.EXPECT().GetCheckpoints(gomock.Any()).Return(nil, nil)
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
