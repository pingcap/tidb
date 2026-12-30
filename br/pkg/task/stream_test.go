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
	"time"

	"github.com/golang/protobuf/proto"
	"github.com/ngaut/pools"
	"github.com/pingcap/errors"
	backuppb "github.com/pingcap/kvproto/pkg/brpb"
	"github.com/pingcap/kvproto/pkg/encryptionpb"
	berrors "github.com/pingcap/tidb/br/pkg/errors"
	"github.com/pingcap/tidb/br/pkg/metautil"
	"github.com/pingcap/tidb/br/pkg/repo"
	logclient "github.com/pingcap/tidb/br/pkg/restore/log_client"
	"github.com/pingcap/tidb/br/pkg/stream"
	brutils "github.com/pingcap/tidb/br/pkg/utils"
	"github.com/pingcap/tidb/br/pkg/utils/consts"
	"github.com/pingcap/tidb/br/pkg/utils/iter"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/objstore"
	"github.com/pingcap/tidb/pkg/store/mockstore"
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

func TestShouldOpenPiTRAddIndexSQLStorage(t *testing.T) {
	tests := []struct {
		name string
		cfg  RestoreConfig
		want bool
	}{
		{
			name: "empty storage",
			cfg:  RestoreConfig{},
			want: false,
		},
		{
			name: "full flow opens storage",
			cfg: RestoreConfig{
				PiTRAddIndexSQLStorage: "local:///tmp/pitr-add-index",
			},
			want: true,
		},
		{
			name: "phase 1 does not open storage",
			cfg: RestoreConfig{
				PiTRAddIndexSQLStorage: "local:///tmp/pitr-add-index",
				RestorePhase:           1,
			},
			want: false,
		},
		{
			name: "phase 2 opens storage",
			cfg: RestoreConfig{
				PiTRAddIndexSQLStorage: "local:///tmp/pitr-add-index",
				RestorePhase:           2,
			},
			want: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, shouldOpenPiTRAddIndexSQLStorage(&tt.cfg))
		})
	}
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

	require.NoError(t, checkLogOnlyPiTRRegistryConflicts(context.Background(), cfg, checker))
	require.Equal(t, 1, checker.called)
	require.Equal(t, uint64(42), checker.restoreID)
	require.Empty(t, checker.currentRoutes)
	require.Equal(t, map[string]map[string]struct{}{
		"target":       {"orders_copy": {}},
		"empty_target": {},
	}, checker.targets.GetDBNameToTableName())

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

	cfg.ConcurrencyPerStore = markRestoreConcurrencyPerStoreAdjusted(cfg.ConcurrencyPerStore)

	require.Equal(t, uint(132), cfg.ConcurrencyPerStore.Value)
	require.True(t, cfg.ConcurrencyPerStore.Modified)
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
	s, err := objstore.NewLocalStorage(cpDir)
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
	s, err := objstore.NewLocalStorage(tmpdir)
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

func TestHasAnyWriteCFLogFile(t *testing.T) {
	makeLogFile := func(cf string) *logclient.LogDataFileInfo {
		return &logclient.LogDataFileInfo{
			DataFileInfo: &backuppb.DataFileInfo{
				Cf: cf,
			},
		}
	}
	defaultFile := makeLogFile(consts.DefaultCF)
	writeFile := makeLogFile(consts.WriteCF)

	cases := []struct {
		name  string
		files []*logclient.LogDataFileInfo
		want  *logclient.LogDataFileInfo
	}{
		{
			name: "empty",
		},
		{
			name:  "default only",
			files: []*logclient.LogDataFileInfo{defaultFile},
		},
		{
			name: "ignore default before write",
			files: []*logclient.LogDataFileInfo{
				defaultFile,
				writeFile,
			},
			want: writeFile,
		},
		{
			name: "write only",
			files: []*logclient.LogDataFileInfo{
				writeFile,
			},
			want: writeFile,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			file, err := hasAnyWriteCFLogFile(context.Background(), iter.FromSlice(c.files))
			require.NoError(t, err)
			require.Same(t, c.want, file)
		})
	}

	_, err := hasAnyWriteCFLogFile(context.Background(), iter.Fail[*logclient.LogDataFileInfo](errors.New("failed to read log file")))
	require.Error(t, err)
}

func TestGetMaxRecoverableCheckpointFromStoragePrefersResumeState(t *testing.T) {
	ctx := context.Background()
	tmpdir := t.TempDir()
	s, err := objstore.NewLocalStorage(tmpdir)
	require.Nil(t, err)

	err = fakeCheckpointFiles(ctx, tmpdir, []fakeGlobalCheckPoint{
		{
			storeID:          1,
			globalCheckpoint: 99,
		},
	})
	require.Nil(t, err)

	err = s.WriteFile(ctx, resumeStateFileName, []byte(`{"last_checkpoint":88}`))
	require.Nil(t, err)

	ts, err := getMaxRecoverableCheckpointFromStorage(ctx, s)
	require.Nil(t, err)
	require.Equal(t, uint64(88), ts)
}

func TestGetMaxRecoverableCheckpointFromStorageFallbackToGlobalCheckpoint(t *testing.T) {
	ctx := context.Background()
	tmpdir := t.TempDir()
	s, err := objstore.NewLocalStorage(tmpdir)
	require.Nil(t, err)

	err = fakeCheckpointFiles(ctx, tmpdir, []fakeGlobalCheckPoint{
		{
			storeID:          1,
			globalCheckpoint: 98,
		},
		{
			storeID:          2,
			globalCheckpoint: 99,
		},
	})
	require.Nil(t, err)

	ts, err := getMaxRecoverableCheckpointFromStorage(ctx, s)
	require.Nil(t, err)
	require.Equal(t, uint64(99), ts)
}

func TestGetLogRangeWithFullBackupDir(t *testing.T) {
	var fullBackupTS uint64 = 123456
	testDir := t.TempDir()
	storage, err := objstore.NewLocalStorage(testDir)
	require.Nil(t, err)

	m := backuppb.BackupMeta{
		EndVersion: fullBackupTS,
	}
	data, err := proto.Marshal(&m)
	require.Nil(t, err)

	err = storage.WriteFile(context.TODO(), metautil.MetaFile, data)
	require.Nil(t, err)

	cfg := Config{
		Storage: testDir,
	}
	_, err = getLogInfo(context.TODO(), &cfg)
	require.ErrorIs(t, err, berrors.ErrStorageUnknown)
	require.ErrorContains(t, err, "the storage has been used for full backup")

	t.Run("full backup ts checks backupmeta compatibility", func(t *testing.T) {
		testDir := t.TempDir()
		storage, err := objstore.NewLocalStorage(testDir)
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
		require.NoError(t, storage.WriteFile(context.TODO(), metautil.MetaFile, data))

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
		storage, err := objstore.NewLocalStorage(testDir)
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
	storage, err := objstore.NewLocalStorage(testDir)
	require.Nil(t, err)

	m := backuppb.BackupMeta{
		StartVersion: startLogBackupTS,
	}
	data, err := proto.Marshal(&m)
	require.Nil(t, err)

	err = storage.WriteFile(context.TODO(), metautil.MetaFile, data)
	require.Nil(t, err)

	cfg := Config{
		Storage: testDir,
	}
	logInfo, err := getLogInfo(context.TODO(), &cfg)
	require.Nil(t, err)
	require.Equal(t, logInfo.logMinTS, startLogBackupTS)

	t.Run("log info checks backupmeta compatibility", func(t *testing.T) {
		testDir := t.TempDir()
		storage, err := objstore.NewLocalStorage(testDir)
		require.NoError(t, err)

		m := backuppb.BackupMeta{
			BackupSchemaVersion: backuppb.BackupSchemaVersion + 1,
			ClusterVersion:      "8.5.6",
			BrVersion:           "v8.5.6",
			StartVersion:        startLogBackupTS,
		}
		data, err := proto.Marshal(&m)
		require.NoError(t, err)
		require.NoError(t, storage.WriteFile(context.TODO(), metautil.MetaFile, data))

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

	t.Run("log truncate dry-run preserves blocklist files", func(t *testing.T) {
		ctx := context.Background()
		testDir := t.TempDir()
		storage, err := objstore.NewLocalStorage(testDir)
		require.NoError(t, err)

		writeMetaGroup := func(
			metaPath, logPath string,
			payload []byte,
			minTS, maxTS uint64,
		) {
			require.NoError(t, storage.WriteFile(ctx, logPath, payload))
			meta := &backuppb.Metadata{
				MetaVersion: backuppb.MetaVersion_V2,
				MinTs:       minTS,
				MaxTs:       maxTS,
				ResolvedTs:  maxTS,
				FileGroups: []*backuppb.DataFileGroup{
					{
						Path:          logPath,
						Length:        uint64(len(payload)),
						MinTs:         minTS,
						MaxTs:         maxTS,
						MinResolvedTs: maxTS,
						DataFilesInfo: []*backuppb.DataFileInfo{
							{
								Cf:                    consts.WriteCF,
								Type:                  backuppb.FileType_Put,
								MinTs:                 minTS,
								MaxTs:                 maxTS,
								ResolvedTs:            maxTS,
								MinBeginTsInDefaultCf: minTS,
								NumberOfEntries:       1,
								Length:                uint64(len(payload)),
							},
						},
					},
				},
			}
			raw, marshalErr := proto.Marshal(meta)
			require.NoError(t, marshalErr)
			require.NoError(t, storage.WriteFile(ctx, metaPath, raw))
		}

		metaDir := "v1/backupmeta/"
		expiredLog := "v1/log/expired.log"
		expiredMeta := metaDir +
			"0000000000000096-0000000000000064-" +
			"0000000000000064-0000000000000096.meta"
		activeLog := "v1/log/active.log"
		activeMeta := metaDir +
			"000000000000012C-00000000000000FA-" +
			"00000000000000FA-000000000000012C.meta"
		writeMetaGroup(expiredMeta, expiredLog, []byte("expired"), 100, 150)
		writeMetaGroup(activeMeta, activeLog, []byte("active"), 250, 300)

		// Valid checksummed LogRestoreTableIDsBlocklistFile payloads for
		// RestoreCommitTs=100 (expired) and RestoreCommitTs=300 (active).
		blocklistDir := "v1/log_restore_tables_blocklists/"
		expiredBlocklist := blocklistDir +
			"R0000000000000064_S0000000000000032.meta"
		expiredBlocklistBytes := []byte{
			0x08, 0x64, 0x1a, 0x01, 0x65, 0x22, 0x20,
			0x88, 0x94, 0x71, 0x0c, 0xc9, 0x68, 0x5f, 0x96,
			0xb8, 0x59, 0x78, 0xe0, 0x22, 0xa0, 0x34, 0xef,
			0x51, 0x72, 0xd9, 0xd7, 0xb3, 0x39, 0xcf, 0x3f,
			0x72, 0xcd, 0xfe, 0x78, 0x2a, 0x43, 0x4b, 0x4e,
			0x2a, 0x01, 0x0a, 0x30, 0x50, 0x38, 0x32,
		}
		activeBlocklist := blocklistDir +
			"R000000000000012C_S00000000000000FA.meta"
		activeBlocklistBytes := []byte{
			0x08, 0xac, 0x02, 0x1a, 0x02, 0xc9, 0x01, 0x22, 0x20,
			0x10, 0x80, 0xdd, 0x90, 0x2d, 0x13, 0x13, 0x72,
			0x6d, 0xdd, 0x82, 0x5c, 0x18, 0xec, 0x6c, 0x15,
			0x66, 0xe6, 0x9b, 0x9d, 0x51, 0x05, 0xe0, 0xe8,
			0x99, 0x83, 0xbd, 0xe2, 0xc8, 0x36, 0x97, 0x9c,
			0x2a, 0x01, 0x14, 0x30, 0x98, 0x02, 0x38, 0xfa, 0x01,
		}
		err = storage.WriteFile(ctx, expiredBlocklist, expiredBlocklistBytes)
		require.NoError(t, err)
		err = storage.WriteFile(ctx, activeBlocklist, activeBlocklistBytes)
		require.NoError(t, err)

		assertExists := func(path string, expected bool) {
			exists, existErr := storage.FileExists(ctx, path)
			require.NoError(t, existErr)
			require.Equal(t, expected, exists, "path=%s", path)
		}

		runTruncate := func(dryRun bool) {
			truncCfg := &StreamConfig{
				Config: Config{
					Storage:                   testDir,
					MetadataDownloadBatchSize: 4,
				},
				Until:      200,
				DryRun:     dryRun,
				SkipPrompt: true,
			}
			err := RunStreamTruncate(ctx, nil, StreamTruncate, truncCfg)
			require.NoError(t, err)
		}

		runTruncate(true)

		safePointFile := stream.TruncateSafePointFileName
		sp, err := stream.GetTSFromFile(ctx, storage, safePointFile)
		require.NoError(t, err)
		require.Zero(t, sp)
		assertExists(truncateLockPath, false)
		assertExists(expiredLog, true)
		assertExists(expiredMeta, true)
		assertExists(expiredBlocklist, true)
		assertExists(activeLog, true)
		assertExists(activeMeta, true)
		assertExists(activeBlocklist, true)

		runTruncate(false)

		sp, err = stream.GetTSFromFile(ctx, storage, safePointFile)
		require.NoError(t, err)
		require.Equal(t, uint64(200), sp)
		assertExists(truncateLockPath, false)
		assertExists(expiredLog, false)
		assertExists(expiredMeta, false)
		assertExists(expiredBlocklist, false)
		assertExists(activeLog, true)
		assertExists(activeMeta, true)
		assertExists(activeBlocklist, true)
	})
}

func TestGetFullBackupTSReadsRepoMetadataStorage(t *testing.T) {
	ctx := context.Background()
	testDir := t.TempDir()
	storage, err := objstore.NewLocalStorage(testDir)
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

	fullBackupTS, clusterID, err := getFullBackupTS(ctx, &RestoreConfig{
		Config: Config{
			CipherInfo: *cipher,
		},
		FullBackupStorage: testDir,
		Layout:            repo.LayoutRepo,
		BackupID:          backupID,
	})
	require.NoError(t, err)
	require.Equal(t, uint64(123456), fullBackupTS)
	require.Equal(t, uint64(42), clusterID)
}

func TestGetExternalStorageOptions(t *testing.T) {
	cfg := Config{}
	u, err := objstore.ParseBackend("s3://bucket/path", nil)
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

func TestWaitUntilSchemaReloadWaitsForTargetVersion(t *testing.T) {
	ctx := context.Background()
	store, err := mockstore.NewMockStore()
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, store.Close())
	})

	dom := domain.NewDomain(store, 45*time.Second, 0, 0, func() (pools.Resource, error) {
		return nil, errors.New("mock factory should not be called")
	})
	require.NoError(t, dom.Init(func(*domain.Domain) (pools.Resource, error) {
		return nil, nil
	}, nil))
	t.Cleanup(dom.Close)
	require.False(t, dom.IsLeaseExpired())

	origInterval, origTimeout := waitInfoSchemaReloadCheckInterval, waitInfoSchemaReloadTimeout
	waitInfoSchemaReloadCheckInterval = 5 * time.Millisecond
	waitInfoSchemaReloadTimeout = 25 * time.Millisecond
	t.Cleanup(func() {
		waitInfoSchemaReloadCheckInterval = origInterval
		waitInfoSchemaReloadTimeout = origTimeout
	})

	// Even when the domain's lease is still valid, waitUntilSchemaReload must not
	// succeed before InfoSchema reaches the target version.
	loadedVer := dom.InfoSchema().SchemaMetaVersion()
	err = waitUntilSchemaReload(ctx, dom, loadedVer+100)
	require.ErrorContains(t, err, "failed to wait until schema reload")

	// Simulate meta restore advancing the persisted schema version in storage.
	var bumpedVer int64
	require.NoError(t, kv.RunInNewTxn(ctx, store, true, func(_ context.Context, txn kv.Transaction) error {
		m := meta.NewMutator(txn)
		var err1 error
		bumpedVer, err1 = m.GenSchemaVersions(5)
		if err1 != nil {
			return err1
		}
		return m.SetSchemaDiff(&model.SchemaDiff{
			Version:             bumpedVer,
			Type:                model.ActionNone,
			SchemaID:            -1,
			TableID:             -1,
			RegenerateSchemaMap: true,
		})
	}))

	// Advance the raw schema version counter without writing a diff (simulating an
	// unrelated DDL reserving a version before committing/writing its diff).
	// currentStorageSchemaVersion must still target the latest loadable version.
	require.NoError(t, kv.RunInNewTxn(ctx, store, true, func(_ context.Context, txn kv.Transaction) error {
		_, err1 := meta.NewMutator(txn).GenSchemaVersions(1)
		return err1
	}))

	targetVer, err := currentStorageSchemaVersion(ctx, store)
	require.NoError(t, err)
	require.Equal(t, bumpedVer, targetVer)

	// Once the domain reloads the target schema version, waiting succeeds without
	// blocking on the un-diffed version.
	require.NoError(t, dom.Reload())
	require.Equal(t, bumpedVer, dom.InfoSchema().SchemaMetaVersion())
	waitInfoSchemaReloadTimeout = time.Second
	require.NoError(t, waitUntilSchemaReload(ctx, dom, targetVer))
}
