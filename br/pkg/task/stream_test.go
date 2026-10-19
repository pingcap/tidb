// Copyright 2022 PingCAP, Inc.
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

package task

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/golang/protobuf/proto"
	"github.com/pingcap/errors"
	backuppb "github.com/pingcap/kvproto/pkg/brpb"
	"github.com/pingcap/kvproto/pkg/encryptionpb"
	berrors "github.com/pingcap/tidb/br/pkg/errors"
	"github.com/pingcap/tidb/br/pkg/metautil"
	"github.com/pingcap/tidb/br/pkg/repo"
	"github.com/pingcap/tidb/br/pkg/storage"
	"github.com/pingcap/tidb/br/pkg/stream"
	brutils "github.com/pingcap/tidb/br/pkg/utils"
<<<<<<< HEAD
=======
	"github.com/pingcap/tidb/br/pkg/utils/consts"
	"github.com/pingcap/tidb/br/pkg/utils/iter"
	"github.com/pingcap/tidb/pkg/objstore"
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/oracle"
)

type recordingRestoreConflictChecker struct {
	called        int
	restoreID     uint64
	targets       *brutils.PiTRIdTracker
	currentRoutes []string
	err           error
}

func (c *recordingRestoreConflictChecker) CheckTablesWithRegisteredTasksAndRoutes(
	_ context.Context,
	restoreID uint64,
	targets *brutils.PiTRIdTracker,
	_ []*metautil.Database,
	_ []*metautil.Table,
	currentRoutes []string,
) error {
	c.called++
	c.restoreID = restoreID
	c.targets = targets
	c.currentRoutes = currentRoutes
	return c.err
}

func TestShiftTS(t *testing.T) {
	var startTS uint64 = 433155751280640000
	shiftTS := ShiftTS(startTS)
	require.Equal(t, true, shiftTS < startTS)

	delta := oracle.GetTimeFromTS(startTS).Sub(oracle.GetTimeFromTS(shiftTS))
	require.Equal(t, delta, streamShiftDuration)
}

func TestCheckLogOnlyPiTRRegistryConflictsUsesEffectiveTargets(t *testing.T) {
	mapping := stream.NewTableMappingManager()
	mapping.DBReplaceMap = map[stream.UpstreamID]*stream.DBReplace{
		1: {
			Name: "source",
			TableMap: map[stream.UpstreamID]*stream.TableReplace{
				11: {Name: "orders_copy", TargetDBName: "target"},
				12: {Name: "ignored", FilteredOut: true},
			},
		},
		2: {
			Name:     "empty_target",
			TableMap: map[stream.UpstreamID]*stream.TableReplace{},
		},
		3: {
			Name:        "filtered_db",
			FilteredOut: true,
			TableMap:    map[stream.UpstreamID]*stream.TableReplace{},
		},
	}
	cfg := &LogRestoreConfig{
		RestoreConfig:       &RestoreConfig{RestoreID: 42},
		tableMappingManager: mapping,
	}
	checker := &recordingRestoreConflictChecker{}

<<<<<<< HEAD
=======
func TestCheckLogOnlyPiTRRegistryConflictsUsesEffectiveTargets(t *testing.T) {
	mapping := stream.NewTableMappingManager()
	mapping.DBReplaceMap = map[stream.UpstreamID]*stream.DBReplace{
		1: {
			Name: "source",
			TableMap: map[stream.UpstreamID]*stream.TableReplace{
				11: {Name: "orders_copy", TargetDBName: "target"},
				12: {Name: "ignored", FilteredOut: true},
			},
		},
		2: {
			Name:     "empty_target",
			TableMap: map[stream.UpstreamID]*stream.TableReplace{},
		},
		3: {
			Name:        "filtered_db",
			FilteredOut: true,
			TableMap:    map[stream.UpstreamID]*stream.TableReplace{},
		},
	}
	cfg := &LogRestoreConfig{
		RestoreConfig:       &RestoreConfig{RestoreID: 42},
		tableMappingManager: mapping,
	}
	checker := &recordingRestoreConflictChecker{}

>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
	require.NoError(t, checkLogOnlyPiTRRegistryConflicts(context.Background(), cfg, checker))
	require.Equal(t, 1, checker.called)
	require.Equal(t, uint64(42), checker.restoreID)
	require.Empty(t, checker.currentRoutes)
	require.Equal(t, map[string]map[string]struct{}{
		"target":       {"orders_copy": {}},
		"empty_target": {},
	}, checker.targets.GetDBNameToTableName())
<<<<<<< HEAD
=======

	t.Run("schema route keeps its target when all tables go elsewhere", func(t *testing.T) {
		checker := &recordingRestoreConflictChecker{}
		t.Cleanup(func() { delete(mapping.DBReplaceMap, 4) })
		mapping.DBReplaceMap[4] = &stream.DBReplace{
			Name: "schema_target", SourceName: "b", SchemaRouted: true,
			TableMap: map[stream.UpstreamID]*stream.TableReplace{
				14: {Name: "copy", TargetDBName: "table_target"},
			},
		}
		require.NoError(t, checkLogOnlyPiTRRegistryConflicts(context.Background(), cfg, checker))
		require.Equal(t, map[string]map[string]struct{}{
			"target": {"orders_copy": {}}, "empty_target": {},
			"schema_target": {}, "table_target": {"copy": {}},
		}, checker.targets.GetDBNameToTableName())
	})

	cfg.FullBackupStorage = "local:///snapshot"
	require.NoError(t, checkLogOnlyPiTRRegistryConflicts(context.Background(), cfg, checker))
	require.Equal(t, 1, checker.called)
}

func TestMarkRestoreConcurrencyPerStoreAdjusted(t *testing.T) {
	cfg := RestoreConfig{}
	cfg.ConcurrencyPerStore.Value = 132
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))

	t.Run("schema route keeps its target when all tables go elsewhere", func(t *testing.T) {
		checker := &recordingRestoreConflictChecker{}
		t.Cleanup(func() { delete(mapping.DBReplaceMap, 4) })
		mapping.DBReplaceMap[4] = &stream.DBReplace{
			Name: "schema_target", SourceName: "b", SchemaRouted: true,
			TableMap: map[stream.UpstreamID]*stream.TableReplace{
				14: {Name: "copy", TargetDBName: "table_target"},
			},
		}
		require.NoError(t, checkLogOnlyPiTRRegistryConflicts(context.Background(), cfg, checker))
		require.Equal(t, map[string]map[string]struct{}{
			"target": {"orders_copy": {}}, "empty_target": {},
			"schema_target": {}, "table_target": {"copy": {}},
		}, checker.targets.GetDBNameToTableName())
	})

	cfg.FullBackupStorage = "local:///snapshot"
	require.NoError(t, checkLogOnlyPiTRRegistryConflicts(context.Background(), cfg, checker))
	require.Equal(t, 1, checker.called)
}

func TestCheckLogRange(t *testing.T) {
	cases := []struct {
		restoreFrom uint64
		restoreTo   uint64
		logMinTS    uint64
		logMaxTS    uint64
		result      bool
	}{
		{
			logMinTS:    1,
			restoreFrom: 10,
			restoreTo:   99,
			logMaxTS:    100,
			result:      true,
		},
		{
			logMinTS:    1,
			restoreFrom: 1,
			restoreTo:   99,
			logMaxTS:    100,
			result:      true,
		},
		{
			logMinTS:    1,
			restoreFrom: 10,
			restoreTo:   10,
			logMaxTS:    100,
			result:      true,
		},
		{
			logMinTS:    11,
			restoreFrom: 10,
			restoreTo:   99,
			logMaxTS:    100,
			result:      false,
		},
		{
			logMinTS:    1,
			restoreFrom: 10,
			restoreTo:   9,
			logMaxTS:    100,
			result:      false,
		},
		{
			logMinTS:    1,
			restoreFrom: 9,
			restoreTo:   99,
			logMaxTS:    99,
			result:      true,
		},
		{
			logMinTS:    1,
			restoreFrom: 9,
			restoreTo:   99,
			logMaxTS:    98,
			result:      false,
		},
	}

	for _, c := range cases {
		err := checkLogRange(c.restoreFrom, c.restoreTo, c.logMinTS, c.logMaxTS)
		if c.result {
			require.Nil(t, err)
		} else {
			require.NotNil(t, err)
		}
	}
}

func fakeCheckpointFiles(
	ctx context.Context,
	tmpDir string,
	infos []fakeGlobalCheckPoint,
) error {
	cpDir := filepath.Join(tmpDir, stream.GetStreamBackupGlobalCheckpointPrefix())
	s, err := storage.NewLocalStorage(cpDir)
	if err != nil {
		return errors.Trace(err)
	}

	// create normal files belong to global-checkpoint files
	for _, info := range infos {
		filename := fmt.Sprintf("%v.ts", info.storeID)
		buff := make([]byte, 8)
		binary.LittleEndian.PutUint64(buff, info.globalCheckpoint)
		if _, err := s.Create(ctx, filename, nil); err != nil {
			return errors.Trace(err)
		}
		if err := s.WriteFile(ctx, filename, buff); err != nil {
			return errors.Trace(err)
		}
	}

	// create a file not belonging to global-checkpoint-ts files
	filename := fmt.Sprintf("%v.tst", 1)
	err = s.WriteFile(ctx, filename, []byte("ping"))
	return errors.AddStack(err)
}

type fakeGlobalCheckPoint struct {
	storeID          int64
	globalCheckpoint uint64
}

func TestGetGlobalCheckpointFromStorage(t *testing.T) {
	ctx := context.Background()
	tmpdir := t.TempDir()
	s, err := storage.NewLocalStorage(tmpdir)
	require.Nil(t, err)

	infos := []fakeGlobalCheckPoint{
		{
			storeID:          1,
			globalCheckpoint: 98,
		},
		{
			storeID:          2,
			globalCheckpoint: 90,
		},
		{
			storeID:          2,
			globalCheckpoint: 99,
		},
	}

	err = fakeCheckpointFiles(ctx, tmpdir, infos)
	require.Nil(t, err)

	ts, err := getGlobalCheckpointFromStorage(ctx, s)
	require.Nil(t, err)
	require.Equal(t, ts, uint64(99))
}

func TestGetLogRangeWithFullBackupDir(t *testing.T) {
	var fullBackupTS uint64 = 123456
	testDir := t.TempDir()
	stg, err := storage.NewLocalStorage(testDir)
	require.Nil(t, err)

	m := backuppb.BackupMeta{
		EndVersion: fullBackupTS,
	}
	data, err := proto.Marshal(&m)
	require.Nil(t, err)

	err = stg.WriteFile(context.TODO(), metautil.MetaFile, data)
	require.Nil(t, err)

	cfg := Config{
		Storage: testDir,
	}
	_, err = getLogInfo(context.TODO(), &cfg)
	require.ErrorIs(t, err, berrors.ErrStorageUnknown)
	require.ErrorContains(t, err, "the storage has been used for full backup")

	t.Run("full backup ts checks backupmeta compatibility", func(t *testing.T) {
		testDir := t.TempDir()
		stg, err := storage.NewLocalStorage(testDir)
		require.NoError(t, err)

		const fullBackupTS uint64 = 223344
		const fullClusterID uint64 = 556677
		m := backuppb.BackupMeta{
			BackupSchemaVersion: backuppb.BackupSchemaVersion + 1,
			ClusterVersion:      "8.5.6",
			BrVersion:           "v8.5.6",
			EndVersion:          fullBackupTS,
			ClusterId:           fullClusterID,
		}
		data, err := proto.Marshal(&m)
		require.NoError(t, err)
		require.NoError(t, stg.WriteFile(context.TODO(), metautil.MetaFile, data))

		restoreCfg := &RestoreConfig{
			Config: Config{
				CheckRequirements: true,
			},
			FullBackupStorage: testDir,
		}
		_, _, err = getFullBackupTS(context.TODO(), restoreCfg)
		require.ErrorContains(t, err, "requires schema version")

		restoreCfg.CheckRequirements = false
		startTS, clusterID, err := getFullBackupTS(context.TODO(), restoreCfg)
		require.NoError(t, err)
		require.Equal(t, fullBackupTS, startTS)
		require.Equal(t, fullClusterID, clusterID)
	})

	t.Run("rename rejects incremental snapshot before PiTR registration", func(t *testing.T) {
		testDir := t.TempDir()
<<<<<<< HEAD
		storage, err := storage.NewLocalStorage(testDir)
=======
		storage, err := objstore.NewLocalStorage(testDir)
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
		require.NoError(t, err)

		m := backuppb.BackupMeta{
			StartVersion:        100,
			EndVersion:          200,
			BackupSchemaVersion: backuppb.BackupSchemaVersion,
		}
		data, err := proto.Marshal(&m)
		require.NoError(t, err)
		require.NoError(t, storage.WriteFile(context.TODO(), metautil.MetaFile, data))

		restoreCfg := &RestoreConfig{
			Config:            Config{CheckRequirements: true},
			FullBackupStorage: testDir,
			Rename:            []string{"source:target"},
		}
		_, _, err = getFullBackupTS(context.TODO(), restoreCfg)
		require.ErrorContains(t, err, "--rename is not supported for incremental snapshot restore")
	})
}

func TestGetLogRangeWithLogBackupDir(t *testing.T) {
	var startLogBackupTS uint64 = 123456
	testDir := t.TempDir()
	stg, err := storage.NewLocalStorage(testDir)
	require.Nil(t, err)

	m := backuppb.BackupMeta{
		StartVersion: startLogBackupTS,
	}
	data, err := proto.Marshal(&m)
	require.Nil(t, err)

	err = stg.WriteFile(context.TODO(), metautil.MetaFile, data)
	require.Nil(t, err)

	cfg := Config{
		Storage: testDir,
	}
	logInfo, err := getLogInfo(context.TODO(), &cfg)
	require.Nil(t, err)
	require.Equal(t, logInfo.logMinTS, startLogBackupTS)

	t.Run("log info checks backupmeta compatibility", func(t *testing.T) {
		testDir := t.TempDir()
		stg, err := storage.NewLocalStorage(testDir)
		require.NoError(t, err)

		m := backuppb.BackupMeta{
			BackupSchemaVersion: backuppb.BackupSchemaVersion + 1,
			ClusterVersion:      "8.5.6",
			BrVersion:           "v8.5.6",
			StartVersion:        startLogBackupTS,
		}
		data, err := proto.Marshal(&m)
		require.NoError(t, err)
		require.NoError(t, stg.WriteFile(context.TODO(), metautil.MetaFile, data))

		cfg := Config{
			Storage:           testDir,
			CheckRequirements: true,
		}
		_, err = getLogInfo(context.TODO(), &cfg)
		require.ErrorContains(t, err, "requires schema version")

		cfg.CheckRequirements = false
		logInfo, err := getLogInfo(context.TODO(), &cfg)
		require.NoError(t, err)
		require.Equal(t, startLogBackupTS, logInfo.logMinTS)
	})
}

func TestGetFullBackupTSReadsRepoMetadataStorage(t *testing.T) {
	ctx := context.Background()
	testDir := t.TempDir()
	storage, err := storage.NewLocalStorage(testDir)
	require.NoError(t, err)

	backupID := repo.BackupID(0x1234)
	_, err = repo.EnsureRepo(ctx, storage, "test")
	require.NoError(t, err)
	require.NoError(t, storage.WriteFile(ctx, metautil.MetaFile, []byte("not-backupmeta")))

	metaStorage := repo.NewPrefixedStorage(storage, repo.SnapshotMetadataDir(backupID))
	cipher := &backuppb.CipherInfo{CipherType: encryptionpb.EncryptionMethod_PLAINTEXT}
	metaWriter := metautil.NewMetaWriter(metaStorage, metautil.MetaFileSize, false, "", cipher)
	metaWriter.Update(func(m *backuppb.BackupMeta) {
		m.EndVersion = 123456
		m.ClusterId = 42
	})
	require.NoError(t, metaWriter.FlushBackupMeta(ctx))

	cfg := &RestoreConfig{
		Config: Config{
			CipherInfo: *cipher,
		},
		FullBackupStorage: testDir,
		Layout:            repo.LayoutRepo,
		BackupID:          backupID,
	}
	fullBackupTS, clusterID, err := getFullBackupTS(ctx, cfg)
	require.NoError(t, err)
	require.Equal(t, uint64(123456), fullBackupTS)
	require.Equal(t, uint64(42), clusterID)

	cfg.Rename = []string{"source:target"}
	fullBackupTS, clusterID, err = getFullBackupTS(ctx, cfg)
	require.NoError(t, err)
	require.Equal(t, uint64(123456), fullBackupTS)
	require.Equal(t, uint64(42), clusterID)

	metaWriter.Update(func(m *backuppb.BackupMeta) {
		m.StartVersion = 1
	})
	require.NoError(t, metaWriter.FlushBackupMeta(ctx))
	_, _, err = getFullBackupTS(ctx, cfg)
	require.ErrorContains(t, err, "--rename is not supported for incremental snapshot restore")
}

func TestGetExternalStorageOptions(t *testing.T) {
	cfg := Config{}
	u, err := storage.ParseBackend("s3://bucket/path", nil)
	require.NoError(t, err)
	options := getExternalStorageOptions(&cfg, u)
	require.NotNil(t, options.HTTPClient)
}

func TestBuildKeyRangesFromSchemasReplace(t *testing.T) {
	testCases := []struct {
		name                  string
		schemasReplace        *stream.SchemasReplace
		snapshotRange         [2]int64
		expectedRangeCount    int
		expectedLogMessage    string
		hasValidSnapshotRange bool
	}{
		{
			name: "with valid snapshot range and log restore tables",
			schemasReplace: &stream.SchemasReplace{
				DbReplaceMap: map[stream.UpstreamID]*stream.DBReplace{
					1: {
						Name:        "test_db",
						FilteredOut: false,
						TableMap: map[int64]*stream.TableReplace{
							// snapshot tables (within range [100, 200))
							150: {TableID: 150, Name: "table1", FilteredOut: false, PartitionMap: map[int64]int64{}},
							160: {TableID: 160, Name: "table2", FilteredOut: false, PartitionMap: map[int64]int64{}},
							// log restore tables (outside range)
							300: {TableID: 300, Name: "table3", FilteredOut: false, PartitionMap: map[int64]int64{301: 301, 302: 302}},
						},
					},
				},
			},
			snapshotRange:         [2]int64{100, 200},
			expectedRangeCount:    2, // snapshot range + log restore range
			hasValidSnapshotRange: true,
		},
		{
			name: "with valid snapshot range, no log restore tables",
			schemasReplace: &stream.SchemasReplace{
				DbReplaceMap: map[stream.UpstreamID]*stream.DBReplace{
					2: {
						Name:        "test_db",
						FilteredOut: false,
						TableMap: map[int64]*stream.TableReplace{
							150: {TableID: 150, Name: "table1", FilteredOut: false, PartitionMap: map[int64]int64{}},
							160: {TableID: 160, Name: "table2", FilteredOut: false, PartitionMap: map[int64]int64{}},
						},
					},
				},
			},
			snapshotRange:         [2]int64{100, 200},
			expectedRangeCount:    1, // only snapshot range
			hasValidSnapshotRange: true,
		},
		{
			name: "without valid snapshot range",
			schemasReplace: &stream.SchemasReplace{
				DbReplaceMap: map[stream.UpstreamID]*stream.DBReplace{
					3: {
						Name:        "test_db",
						FilteredOut: false,
						TableMap: map[int64]*stream.TableReplace{
							150: {TableID: 150, Name: "table1", FilteredOut: false, PartitionMap: map[int64]int64{}},
							160: {TableID: 160, Name: "table2", FilteredOut: false, PartitionMap: map[int64]int64{}},
							300: {TableID: 300, Name: "table3", FilteredOut: false, PartitionMap: map[int64]int64{}},
						},
					},
				},
			},
			snapshotRange:         [2]int64{},
			expectedRangeCount:    1, // fallback range covering all tables
			hasValidSnapshotRange: false,
		},
		{
			name: "empty schemas replace",
			schemasReplace: &stream.SchemasReplace{
				DbReplaceMap: map[stream.UpstreamID]*stream.DBReplace{},
			},
			snapshotRange:         [2]int64{100, 200},
			expectedRangeCount:    1, // only snapshot range
			hasValidSnapshotRange: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Create a mock LogRestoreConfig
			cfg := &LogRestoreConfig{
				RestoreConfig: &RestoreConfig{}, // Initialize the embedded RestoreConfig
				tableMappingManager: &stream.TableMappingManager{
					PreallocatedRange: tc.snapshotRange,
				},
			}

			keyRanges := buildKeyRangesFromSchemasReplace(tc.schemasReplace, cfg)
			require.Equal(t, tc.expectedRangeCount, len(keyRanges))

			// Verify that all ranges are properly formed (start < end)
			for i, keyRange := range keyRanges {
				require.True(t, len(keyRange[0]) > 0, "start key should not be empty for range %d", i)
				require.True(t, len(keyRange[1]) > 0, "end key should not be empty for range %d", i)
				require.True(t, bytes.Compare(keyRange[0], keyRange[1]) < 0, "start key should be less than end key for range %d", i)
			}
		})
	}
}
