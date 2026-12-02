// Copyright 2025 PingCAP, Inc.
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

package importinto

import (
	"bytes"
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-sql-driver/mysql"
	perrors "github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/stretchr/testify/require"
)

func TestFileCheckpointManager(t *testing.T) {
	tests := []struct {
		name      string
		setup     func(t *testing.T, mgr *FileCheckpointManager, ctx context.Context)
		operation func(t *testing.T, mgr *FileCheckpointManager, ctx context.Context, filePath string)
	}{
		{
			name:  "Initialize and Get empty",
			setup: func(t *testing.T, mgr *FileCheckpointManager, ctx context.Context) {},
			operation: func(t *testing.T, mgr *FileCheckpointManager, ctx context.Context, filePath string) {
				cp, err := mgr.Get(ctx, "db.t1")
				require.NoError(t, err)
				require.Nil(t, cp)
			},
		},
		{
			name:  "Update and Get",
			setup: func(t *testing.T, mgr *FileCheckpointManager, ctx context.Context) {},
			operation: func(t *testing.T, mgr *FileCheckpointManager, ctx context.Context, filePath string) {
				cp1 := &TableCheckpoint{
					TableName:      "db.t1",
					JobID:          1,
					Status:         CheckpointStatusRunning,
					GroupKey:       "g1",
					ImportIdentity: "v1:digest",
				}
				require.NoError(t, mgr.Update(ctx, cp1))

				cp, err := mgr.Get(ctx, "db.t1")
				require.NoError(t, err)
				require.NotNil(t, cp)
				require.Equal(t, cp1.JobID, cp.JobID)
				require.Equal(t, cp1.Status, cp.Status)
			},
		},
		{
			name: "Persistence across manager instances",
			setup: func(t *testing.T, mgr *FileCheckpointManager, ctx context.Context) {
				cp1 := &TableCheckpoint{
					TableName:      "db.t1",
					JobID:          1,
					Status:         CheckpointStatusRunning,
					ImportIdentity: "v1:digest",
				}
				require.NoError(t, mgr.Update(ctx, cp1))
			},
			operation: func(t *testing.T, mgr *FileCheckpointManager, ctx context.Context, filePath string) {
				// Create a new manager instance and verify data persisted
				mgr2 := NewFileCheckpointManager(filePath)
				require.NoError(t, mgr2.Initialize(ctx))
				cp, err := mgr2.Get(ctx, "db.t1")
				require.NoError(t, err)
				require.NotNil(t, cp)
				require.Equal(t, int64(1), cp.JobID)
				require.Equal(t, "v1:digest", cp.ImportIdentity)
			},
		},
		{
			name: "IgnoreError resets status",
			setup: func(t *testing.T, mgr *FileCheckpointManager, ctx context.Context) {
				cp1 := &TableCheckpoint{
					TableName: "db.t1",
					JobID:     1,
					Status:    CheckpointStatusFailed,
				}
				require.NoError(t, mgr.Update(ctx, cp1))
			},
			operation: func(t *testing.T, mgr *FileCheckpointManager, ctx context.Context, filePath string) {
				require.NoError(t, mgr.IgnoreError(ctx, "db.t1"))
				cp, err := mgr.Get(ctx, "db.t1")
				require.NoError(t, err)
				require.Equal(t, CheckpointStatusPending, cp.Status)
				require.Equal(t, int64(0), cp.JobID)
			},
		},
		{
			name:  "IgnoreError returns not found for missing table",
			setup: func(t *testing.T, mgr *FileCheckpointManager, ctx context.Context) {},
			operation: func(t *testing.T, mgr *FileCheckpointManager, ctx context.Context, filePath string) {
				err := mgr.IgnoreError(ctx, "db.t404")
				require.Error(t, err)
				require.True(t, perrors.IsNotFound(err))
				require.Contains(t, err.Error(), "checkpoint for table db.t404 not found")
				require.NotContains(t, err.Error(), "--checkpoint-error-ignore")
				require.NotContains(t, err.Error(), "--checkpoint-error-destroy")
			},
		},
		{
			name: "DestroyError removes checkpoint",
			setup: func(t *testing.T, mgr *FileCheckpointManager, ctx context.Context) {
				cp1 := &TableCheckpoint{
					TableName: "db.t1",
					JobID:     1,
					Status:    CheckpointStatusFailed,
				}
				require.NoError(t, mgr.Update(ctx, cp1))
			},
			operation: func(t *testing.T, mgr *FileCheckpointManager, ctx context.Context, filePath string) {
				destroyed, err := mgr.DestroyError(ctx, "db.t1")
				require.NoError(t, err)
				require.Len(t, destroyed, 1)
				require.Equal(t, "db.t1", destroyed[0].TableName)

				cp, err := mgr.Get(ctx, "db.t1")
				require.NoError(t, err)
				require.Nil(t, cp)
			},
		},
		{
			name:  "DestroyError returns not found for missing table",
			setup: func(t *testing.T, mgr *FileCheckpointManager, ctx context.Context) {},
			operation: func(t *testing.T, mgr *FileCheckpointManager, ctx context.Context, filePath string) {
				destroyed, err := mgr.DestroyError(ctx, "db.t404")
				require.Error(t, err)
				require.True(t, perrors.IsNotFound(err))
				require.Nil(t, destroyed)
				require.Contains(t, err.Error(), "checkpoint for table db.t404 not found")
				require.NotContains(t, err.Error(), "--checkpoint-error-ignore")
				require.NotContains(t, err.Error(), "--checkpoint-error-destroy")
			},
		},
		{
			name: "DumpTables writes CSV",
			setup: func(t *testing.T, mgr *FileCheckpointManager, ctx context.Context) {
				cp1 := &TableCheckpoint{
					TableName:      "db.t1",
					JobID:          1,
					Status:         CheckpointStatusRunning,
					GroupKey:       "g1",
					ImportIdentity: "v1:digest",
				}
				require.NoError(t, mgr.Update(ctx, cp1))
			},
			operation: func(t *testing.T, mgr *FileCheckpointManager, ctx context.Context, filePath string) {
				var buf bytes.Buffer
				require.NoError(t, mgr.DumpTables(ctx, &buf))
				require.Contains(t, buf.String(), "db.t1,1,1,,g1,v1:digest")
			},
		},
		{
			name:  "DumpEngines and DumpChunks are no-ops",
			setup: func(t *testing.T, mgr *FileCheckpointManager, ctx context.Context) {},
			operation: func(t *testing.T, mgr *FileCheckpointManager, ctx context.Context, filePath string) {
				require.NoError(t, mgr.DumpEngines(ctx, nil))
				require.NoError(t, mgr.DumpChunks(ctx, nil))
			},
		},
		{
			name: "Remove single checkpoint",
			setup: func(t *testing.T, mgr *FileCheckpointManager, ctx context.Context) {
				cp1 := &TableCheckpoint{TableName: "db.t1", JobID: 1, Status: CheckpointStatusRunning}
				require.NoError(t, mgr.Update(ctx, cp1))
			},
			operation: func(t *testing.T, mgr *FileCheckpointManager, ctx context.Context, filePath string) {
				require.NoError(t, mgr.Remove(ctx, "db.t1"))
				cp, err := mgr.Get(ctx, "db.t1")
				require.NoError(t, err)
				require.Nil(t, cp)
			},
		},
		{
			name: "Remove all checkpoints",
			setup: func(t *testing.T, mgr *FileCheckpointManager, ctx context.Context) {
				cp1 := &TableCheckpoint{TableName: "db.t1", JobID: 1, Status: CheckpointStatusRunning}
				require.NoError(t, mgr.Update(ctx, cp1))
			},
			operation: func(t *testing.T, mgr *FileCheckpointManager, ctx context.Context, filePath string) {
				require.NoError(t, mgr.Remove(ctx, common.AllTables))
				_, err := os.Stat(filePath)
				require.True(t, os.IsNotExist(err))
			},
		},
		{
			name: "GetCheckpoints returns all",
			setup: func(t *testing.T, mgr *FileCheckpointManager, ctx context.Context) {
				cp1 := &TableCheckpoint{TableName: "db.t1", JobID: 1, Status: CheckpointStatusRunning}
				cp2 := &TableCheckpoint{TableName: "db.t2", JobID: 2, Status: CheckpointStatusFinished}
				require.NoError(t, mgr.Update(ctx, cp1))
				require.NoError(t, mgr.Update(ctx, cp2))
			},
			operation: func(t *testing.T, mgr *FileCheckpointManager, ctx context.Context, filePath string) {
				cps, err := mgr.GetCheckpoints(ctx)
				require.NoError(t, err)
				require.Len(t, cps, 2)

				m := make(map[string]*TableCheckpoint)
				for _, cp := range cps {
					m[cp.TableName] = cp
				}
				require.Contains(t, m, "db.t1")
				require.Contains(t, m, "db.t2")
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tempDir := t.TempDir()
			filePath := filepath.Join(tempDir, "checkpoints.json")
			mgr := NewFileCheckpointManager(filePath)
			ctx := context.Background()

			require.NoError(t, mgr.Initialize(ctx))
			tt.setup(t, mgr, ctx)
			tt.operation(t, mgr, ctx, filePath)
		})
	}
}

func TestNoopCheckpointManager(t *testing.T) {
	mgr := &NoopCheckpointManager{}
	ctx := context.Background()

	require.NoError(t, mgr.Initialize(ctx))
	cp, err := mgr.Get(ctx, "db.t1")
	require.NoError(t, err)
	require.Nil(t, cp)

	require.NoError(t, mgr.Update(ctx, nil))
	require.NoError(t, mgr.Remove(ctx, "db.t1"))
	require.NoError(t, mgr.IgnoreError(ctx, "db.t1"))
	destroyed, err := mgr.DestroyError(ctx, "db.t1")
	require.NoError(t, err)
	require.Nil(t, destroyed)
	var buf bytes.Buffer
	require.NoError(t, mgr.DumpTables(ctx, &buf))
	require.Empty(t, buf.String())
	require.NoError(t, mgr.DumpEngines(ctx, nil))
	require.NoError(t, mgr.DumpChunks(ctx, nil))

	cps, err := mgr.GetCheckpoints(ctx)
	require.NoError(t, err)
	require.Nil(t, cps)

	require.NoError(t, mgr.Close())
}

func TestMySQLCheckpointManager(t *testing.T) {
	schemaName := "test_schema"
	tableName := "import_into_checkpoints"

	tests := []struct {
		name      string
		setup     func(mock sqlmock.Sqlmock)
		operation func(t *testing.T, mgr *MySQLCheckpointManager, ctx context.Context)
	}{
		{
			name: "Initialize creates schema and table",
			setup: func(mock sqlmock.Sqlmock) {
				mock.ExpectExec("CREATE DATABASE IF NOT EXISTS `test_schema`").WillReturnResult(sqlmock.NewResult(0, 0))
				mock.ExpectExec("CREATE TABLE IF NOT EXISTS `test_schema`.`import_into_checkpoints` .*import_identity VARCHAR.*").WillReturnResult(sqlmock.NewResult(0, 0))
				mock.ExpectQuery("SELECT COUNT.*FROM information_schema.columns").WithArgs("test_schema", "import_into_checkpoints").WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(1))
			},
			operation: func(t *testing.T, mgr *MySQLCheckpointManager, ctx context.Context) {
				require.NoError(t, mgr.Initialize(ctx))
			},
		},
		{
			name: "Get not found returns nil",
			setup: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery("SELECT job_id, status, message, group_key, import_identity FROM `test_schema`.`import_into_checkpoints` WHERE table_name = \\?").
					WithArgs("db.t1").
					WillReturnError(sql.ErrNoRows)
			},
			operation: func(t *testing.T, mgr *MySQLCheckpointManager, ctx context.Context) {
				cp, err := mgr.Get(ctx, "db.t1")
				require.NoError(t, err)
				require.Nil(t, cp)
			},
		},
		{
			name: "Get found returns checkpoint",
			setup: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery("SELECT job_id, status, message, group_key, import_identity FROM `test_schema`.`import_into_checkpoints` WHERE table_name = \\?").
					WithArgs("db.t1").
					WillReturnRows(sqlmock.NewRows([]string{"job_id", "status", "message", "group_key", "import_identity"}).
						AddRow(123, CheckpointStatusRunning, "msg", "g1", "v1:digest"))
			},
			operation: func(t *testing.T, mgr *MySQLCheckpointManager, ctx context.Context) {
				cp, err := mgr.Get(ctx, "db.t1")
				require.NoError(t, err)
				require.NotNil(t, cp)
				require.Equal(t, int64(123), cp.JobID)
				require.Equal(t, CheckpointStatusRunning, cp.Status)
				require.Equal(t, "msg", cp.Message)
				require.Equal(t, "g1", cp.GroupKey)
				require.Equal(t, "v1:digest", cp.ImportIdentity)
			},
		},
		{
			name: "Update inserts or updates checkpoint",
			setup: func(mock sqlmock.Sqlmock) {
				mock.ExpectExec("INSERT INTO `test_schema`.`import_into_checkpoints` .* ON DUPLICATE KEY UPDATE .*").
					WithArgs("db.t1", 123, CheckpointStatusRunning, "msg", "g1", "v1:digest").
					WillReturnResult(sqlmock.NewResult(0, 1))
			},
			operation: func(t *testing.T, mgr *MySQLCheckpointManager, ctx context.Context) {
				cp := &TableCheckpoint{
					TableName:      "db.t1",
					JobID:          123,
					Status:         CheckpointStatusRunning,
					Message:        "msg",
					GroupKey:       "g1",
					ImportIdentity: "v1:digest",
				}
				require.NoError(t, mgr.Update(ctx, cp))
			},
		},
		{
			name: "Remove single checkpoint",
			setup: func(mock sqlmock.Sqlmock) {
				mock.ExpectExec("DELETE FROM `test_schema`.`import_into_checkpoints` WHERE table_name = \\?").
					WithArgs("db.t1").
					WillReturnResult(sqlmock.NewResult(0, 1))
			},
			operation: func(t *testing.T, mgr *MySQLCheckpointManager, ctx context.Context) {
				require.NoError(t, mgr.Remove(ctx, "db.t1"))
			},
		},
		{
			name: "Remove all checkpoints",
			setup: func(mock sqlmock.Sqlmock) {
				mock.ExpectExec("DELETE FROM `test_schema`.`import_into_checkpoints`").
					WillReturnResult(sqlmock.NewResult(0, 1))
			},
			operation: func(t *testing.T, mgr *MySQLCheckpointManager, ctx context.Context) {
				require.NoError(t, mgr.Remove(ctx, common.AllTables))
			},
		},
		{
			name: "IgnoreError single checkpoint",
			setup: func(mock sqlmock.Sqlmock) {
				mock.ExpectExec("UPDATE `test_schema`.`import_into_checkpoints` SET status = \\?, message = '', job_id = 0 WHERE table_name = \\? AND status = \\?").
					WithArgs(CheckpointStatusPending, "db.t1", CheckpointStatusFailed).
					WillReturnResult(sqlmock.NewResult(0, 1))
			},
			operation: func(t *testing.T, mgr *MySQLCheckpointManager, ctx context.Context) {
				require.NoError(t, mgr.IgnoreError(ctx, "db.t1"))
			},
		},
		{
			name: "IgnoreError single checkpoint not found",
			setup: func(mock sqlmock.Sqlmock) {
				mock.ExpectExec("UPDATE `test_schema`.`import_into_checkpoints` SET status = \\?, message = '', job_id = 0 WHERE table_name = \\? AND status = \\?").
					WithArgs(CheckpointStatusPending, "db.t404", CheckpointStatusFailed).
					WillReturnResult(sqlmock.NewResult(0, 0))
				mock.ExpectQuery("SELECT job_id, status, message, group_key, import_identity FROM `test_schema`.`import_into_checkpoints` WHERE table_name = \\?").
					WithArgs("db.t404").
					WillReturnError(sql.ErrNoRows)
			},
			operation: func(t *testing.T, mgr *MySQLCheckpointManager, ctx context.Context) {
				err := mgr.IgnoreError(ctx, "db.t404")
				require.Error(t, err)
				require.True(t, perrors.IsNotFound(err))
				require.Contains(t, err.Error(), "checkpoint for table db.t404 not found")
				require.NotContains(t, err.Error(), "--checkpoint-error-ignore")
				require.NotContains(t, err.Error(), "--checkpoint-error-destroy")
			},
		},
		{
			name: "IgnoreError all checkpoints",
			setup: func(mock sqlmock.Sqlmock) {
				mock.ExpectExec("UPDATE `test_schema`.`import_into_checkpoints` SET status = \\?, message = '', job_id = 0 WHERE status = \\?").
					WithArgs(CheckpointStatusPending, CheckpointStatusFailed).
					WillReturnResult(sqlmock.NewResult(0, 1))
			},
			operation: func(t *testing.T, mgr *MySQLCheckpointManager, ctx context.Context) {
				require.NoError(t, mgr.IgnoreError(ctx, common.AllTables))
			},
		},
		{
			name: "DestroyError single checkpoint",
			setup: func(mock sqlmock.Sqlmock) {
				mock.ExpectBegin()
				mock.ExpectQuery("SELECT table_name, job_id, status, message, group_key, import_identity FROM `test_schema`.`import_into_checkpoints` WHERE table_name = \\? AND status = \\?").
					WithArgs("db.t1", CheckpointStatusFailed).
					WillReturnRows(sqlmock.NewRows([]string{"table_name", "job_id", "status", "message", "group_key", "import_identity"}).
						AddRow("db.t1", 123, CheckpointStatusFailed, "msg", "g1", "v1:digest"))
				mock.ExpectExec("DELETE FROM `test_schema`.`import_into_checkpoints` WHERE table_name = \\? AND status = \\?").
					WithArgs("db.t1", CheckpointStatusFailed).
					WillReturnResult(sqlmock.NewResult(0, 1))
				mock.ExpectCommit()
			},
			operation: func(t *testing.T, mgr *MySQLCheckpointManager, ctx context.Context) {
				destroyed, err := mgr.DestroyError(ctx, "db.t1")
				require.NoError(t, err)
				require.Len(t, destroyed, 1)
				require.Equal(t, "v1:digest", destroyed[0].ImportIdentity)
				require.Equal(t, "db.t1", destroyed[0].TableName)
			},
		},
		{
			name: "DestroyError single checkpoint not found",
			setup: func(mock sqlmock.Sqlmock) {
				mock.ExpectBegin()
				mock.ExpectQuery("SELECT table_name, job_id, status, message, group_key, import_identity FROM `test_schema`.`import_into_checkpoints` WHERE table_name = \\? AND status = \\?").
					WithArgs("db.t404", CheckpointStatusFailed).
					WillReturnRows(sqlmock.NewRows([]string{"table_name", "job_id", "status", "message", "group_key", "import_identity"}))
				mock.ExpectExec("DELETE FROM `test_schema`.`import_into_checkpoints` WHERE table_name = \\? AND status = \\?").
					WithArgs("db.t404", CheckpointStatusFailed).
					WillReturnResult(sqlmock.NewResult(0, 0))
				mock.ExpectCommit()
				mock.ExpectQuery("SELECT job_id, status, message, group_key, import_identity FROM `test_schema`.`import_into_checkpoints` WHERE table_name = \\?").
					WithArgs("db.t404").
					WillReturnError(sql.ErrNoRows)
			},
			operation: func(t *testing.T, mgr *MySQLCheckpointManager, ctx context.Context) {
				destroyed, err := mgr.DestroyError(ctx, "db.t404")
				require.Error(t, err)
				require.True(t, perrors.IsNotFound(err))
				require.Nil(t, destroyed)
				require.Contains(t, err.Error(), "checkpoint for table db.t404 not found")
				require.NotContains(t, err.Error(), "--checkpoint-error-ignore")
				require.NotContains(t, err.Error(), "--checkpoint-error-destroy")
			},
		},
		{
			name: "DestroyError all checkpoints",
			setup: func(mock sqlmock.Sqlmock) {
				mock.ExpectBegin()
				mock.ExpectQuery("SELECT table_name, job_id, status, message, group_key, import_identity FROM `test_schema`.`import_into_checkpoints` WHERE status = \\?").
					WithArgs(CheckpointStatusFailed).
					WillReturnRows(sqlmock.NewRows([]string{"table_name", "job_id", "status", "message", "group_key", "import_identity"}).
						AddRow("db.t1", 123, CheckpointStatusFailed, "msg", "g1", "v1:digest"))
				mock.ExpectExec("DELETE FROM `test_schema`.`import_into_checkpoints` WHERE status = \\?").
					WithArgs(CheckpointStatusFailed).
					WillReturnResult(sqlmock.NewResult(0, 1))
				mock.ExpectCommit()
			},
			operation: func(t *testing.T, mgr *MySQLCheckpointManager, ctx context.Context) {
				destroyed, err := mgr.DestroyError(ctx, common.AllTables)
				require.NoError(t, err)
				require.Len(t, destroyed, 1)
				require.Equal(t, "v1:digest", destroyed[0].ImportIdentity)
			},
		},
		{
			name: "GetCheckpoints returns all",
			setup: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery("SELECT table_name, job_id, status, message, group_key, import_identity FROM `test_schema`.`import_into_checkpoints`").
					WillReturnRows(sqlmock.NewRows([]string{"table_name", "job_id", "status", "message", "group_key", "import_identity"}).
						AddRow("db.t1", 123, CheckpointStatusRunning, "msg", "g1", "v1:digest"))
			},
			operation: func(t *testing.T, mgr *MySQLCheckpointManager, ctx context.Context) {
				cps, err := mgr.GetCheckpoints(ctx)
				require.NoError(t, err)
				require.Len(t, cps, 1)
				require.Equal(t, "db.t1", cps[0].TableName)
				require.Equal(t, "v1:digest", cps[0].ImportIdentity)
			},
		},
		{
			name: "DumpTables writes CSV",
			setup: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery("SELECT table_name, job_id, status, message, group_key, import_identity FROM `test_schema`.`import_into_checkpoints`").
					WillReturnRows(sqlmock.NewRows([]string{"table_name", "job_id", "status", "message", "group_key", "import_identity"}).
						AddRow("db.t1", 123, CheckpointStatusRunning, "msg", "g1", "v1:digest"))
			},
			operation: func(t *testing.T, mgr *MySQLCheckpointManager, ctx context.Context) {
				var buf bytes.Buffer
				require.NoError(t, mgr.DumpTables(ctx, &buf))
				require.Contains(t, buf.String(), "db.t1,123,1,msg,g1,v1:digest")
			},
		},
		{
			name:  "DumpEngines and DumpChunks are no-ops",
			setup: func(mock sqlmock.Sqlmock) {},
			operation: func(t *testing.T, mgr *MySQLCheckpointManager, ctx context.Context) {
				require.NoError(t, mgr.DumpEngines(ctx, nil))
				require.NoError(t, mgr.DumpChunks(ctx, nil))
			},
		},
	}

	for _, tc := range []struct {
		name         string
		migrationErr error
		wantErr      bool
	}{
		{name: "migrate legacy schema"},
		{name: "concurrent migration", migrationErr: &mysql.MySQLError{Number: errno.ErrDupFieldName}},
		{name: "migration denied", migrationErr: &mysql.MySQLError{Number: errno.ErrAccessDenied}, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			mgr := &MySQLCheckpointManager{db: db, schemaName: schemaName, tableName: tableName}
			mock.ExpectExec("CREATE DATABASE IF NOT EXISTS").WillReturnResult(sqlmock.NewResult(0, 0))
			mock.ExpectExec("CREATE TABLE IF NOT EXISTS").WillReturnResult(sqlmock.NewResult(0, 0))
			mock.ExpectQuery("SELECT COUNT.*FROM information_schema.columns").WithArgs(schemaName, tableName).WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(0))
			alter := mock.ExpectExec("ALTER TABLE `test_schema`.`import_into_checkpoints` ADD COLUMN import_identity VARCHAR\\(80\\) NOT NULL DEFAULT ''")
			if tc.migrationErr != nil {
				alter.WillReturnError(tc.migrationErr)
			} else {
				alter.WillReturnResult(sqlmock.NewResult(0, 0))
			}
			err = mgr.Initialize(context.Background())
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				mock.ExpectQuery("SELECT job_id, status, message, group_key, import_identity FROM").WithArgs("db.t1").WillReturnRows(sqlmock.NewRows([]string{"job_id", "status", "message", "group_key", "import_identity"}).AddRow(1, CheckpointStatusFinished, nil, "old-group", ""))
				cp, err := mgr.Get(context.Background(), "db.t1")
				require.NoError(t, err)
				require.Empty(t, cp.ImportIdentity)
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}

	// lightning-ctl opens a manager without Initialize. Reading or destroying
	// old checkpoint rows must not require a schema migration or DDL privileges.
	for _, operation := range []string{"Get", "DumpTables", "DestroyError"} {
		t.Run("legacy schema without initialization "+operation, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			mgr := &MySQLCheckpointManager{db: db, schemaName: schemaName, tableName: tableName}
			if operation == "DestroyError" {
				mock.ExpectBegin()
			}
			mock.ExpectQuery("SELECT .*import_identity FROM `test_schema`.`import_into_checkpoints`").WillReturnError(&mysql.MySQLError{
				Number: errno.ErrBadField, Message: "Unknown column 'import_identity' in 'field list'",
			})
			columns := []string{"table_name", "job_id", "status", "message", "group_key", "import_identity"}
			if operation == "Get" {
				columns = columns[1:]
			}
			rows := sqlmock.NewRows(columns)
			if operation == "Get" {
				rows.AddRow(1, CheckpointStatusFailed, "failed", "old-group", "")
			} else {
				rows.AddRow("db.t1", 1, CheckpointStatusFailed, "failed", "old-group", "")
			}
			mock.ExpectQuery("SELECT .*'' AS import_identity FROM `test_schema`.`import_into_checkpoints`").WillReturnRows(rows)
			if operation == "DestroyError" {
				mock.ExpectExec("DELETE FROM `test_schema`.`import_into_checkpoints` WHERE table_name = \\? AND status = \\?").WithArgs("db.t1", CheckpointStatusFailed).WillReturnResult(sqlmock.NewResult(0, 1))
				mock.ExpectCommit()
			}
			ctx := context.Background()
			switch operation {
			case "Get":
				cp, err := mgr.Get(ctx, "db.t1")
				require.NoError(t, err)
				require.Empty(t, cp.ImportIdentity)
			case "DumpTables":
				var buf bytes.Buffer
				require.NoError(t, mgr.DumpTables(ctx, &buf))
				require.Contains(t, buf.String(), "db.t1,1,3,failed,old-group,")
			case "DestroyError":
				cps, err := mgr.DestroyError(ctx, "db.t1")
				require.NoError(t, err)
				require.Len(t, cps, 1)
				require.Empty(t, cps[0].ImportIdentity)
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}

	t.Run("legacy IgnoreError checks unchanged checkpoint", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()
		mgr := &MySQLCheckpointManager{db: db, schemaName: schemaName, tableName: tableName}
		mock.ExpectExec("UPDATE .* SET status = .* WHERE table_name = .* AND status =").WithArgs(CheckpointStatusPending, "db.t1", CheckpointStatusFailed).WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectQuery("SELECT .*import_identity FROM").WithArgs("db.t1").WillReturnError(&mysql.MySQLError{Number: errno.ErrBadField})
		mock.ExpectQuery("SELECT .*'' AS import_identity FROM").WithArgs("db.t1").WillReturnRows(sqlmock.NewRows([]string{"job_id", "status", "message", "group_key", "import_identity"}).AddRow(1, CheckpointStatusFinished, nil, "old-group", ""))
		require.NoError(t, mgr.IgnoreError(context.Background(), "db.t1"))
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("dump permission error is not retried as legacy schema", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()
		mgr := &MySQLCheckpointManager{db: db, schemaName: schemaName, tableName: tableName}
		denied := &mysql.MySQLError{Number: errno.ErrAccessDenied}
		mock.ExpectQuery("SELECT .*import_identity FROM").WillReturnError(denied)
		var buf bytes.Buffer
		require.ErrorIs(t, mgr.DumpTables(context.Background(), &buf), denied)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()

			mgr := &MySQLCheckpointManager{
				db:         db,
				schemaName: schemaName,
				tableName:  tableName,
			}
			ctx := context.Background()

			tt.setup(mock)
			tt.operation(t, mgr, ctx)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestCheckpointStatus_String(t *testing.T) {
	tests := []struct {
		status CheckpointStatus
		want   string
	}{
		{CheckpointStatusPending, "pending"},
		{CheckpointStatusRunning, "running"},
		{CheckpointStatusFinished, "finished"},
		{CheckpointStatusFailed, "failed"},
		{CheckpointStatus(999), "unknown"},
	}

	for _, tt := range tests {
		t.Run(tt.want, func(t *testing.T) {
			require.Equal(t, tt.want, tt.status.String())
		})
	}
}
