// Copyright 2020 PingCAP, Inc. Licensed under Apache-2.0.

package task

import (
	"context"
	"fmt"
	"testing"
	"time"

	backup "github.com/pingcap/kvproto/pkg/brpb"
	"github.com/pingcap/kvproto/pkg/encryptionpb"
	kvconfig "github.com/pingcap/tidb/br/pkg/config"
	"github.com/pingcap/tidb/br/pkg/conn"
	"github.com/pingcap/tidb/br/pkg/gc"
	"github.com/pingcap/tidb/br/pkg/metautil"
	"github.com/pingcap/tidb/br/pkg/operation"
	"github.com/pingcap/tidb/br/pkg/repo"
	"github.com/pingcap/tidb/br/pkg/restore/nameroute"
	restoresplit "github.com/pingcap/tidb/br/pkg/restore/split"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/objstore"
	"github.com/pingcap/tidb/pkg/objstore/s3like"
	"github.com/pingcap/tidb/pkg/parser/ast"
	filter "github.com/pingcap/tidb/pkg/util/table-filter"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"github.com/stretchr/testify/require"
)

type fakeValue string

func (f fakeValue) String() string {
	return string(f)
}

func (f fakeValue) Set(string) error {
	panic("implement me")
}

func (f fakeValue) Type() string {
	panic("implement me")
}

type fakeRestoreFileClient struct {
	dbs []*metautil.Database
}

func (c fakeRestoreFileClient) GetDatabases() []*metautil.Database {
	return c.dbs
}

func TestUrlNoQuery(t *testing.T) {
	for _, testCase := range []struct{ name, input, expected string }{
		{flagStorage, "s3://FAKE_FLAG_USER:FAKE_FLAG_PASS@bucket/path?token=FAKE_FLAG_QUERY#FAKE_FLAG_FRAGMENT", "s3://bucket/path"},
		{FlagStreamFullBackupStorage, "s3://FAKE_FLAG_USER:FAKE_FLAG_PASS@bucket/path?token=FAKE_FLAG_QUERY", "s3://bucket/path"},
		{FlagPiTRAddIndexSQLStorage, "s3://FAKE_FLAG_USER:FAKE_FLAG_PASS@bucket/path?token=FAKE_FLAG_QUERY", "s3://bucket/path"},
		{flagCheckpointStorage, "local://FAKE_FLAG_USER:FAKE_FLAG_PASS@/tmp/checkpoint?token=FAKE_FLAG_QUERY", "local:///tmp/checkpoint"},
		{"azblob.account-key", "FAKE_FLAG_AZURE_KEY", "<redacted>"},
		{"azblob.sas-token", "FAKE_FLAG_SAS", "<redacted>"},
		{"azblob.endpoint", "https://FAKE_FLAG_USER:FAKE_FLAG_PASS@account.blob.core.windows.net/container?sig=FAKE_FLAG_SIGNATURE", "https://account.blob.core.windows.net/container"},
		{"s3.endpoint", "https://FAKE_FLAG_USER:FAKE_FLAG_PASS@host/path?sig=FAKE_FLAG_SIGNATURE#FAKE_FLAG_FRAGMENT", "https://host/path"},
		{"gcs.endpoint", "https://FAKE_FLAG_USER:FAKE_FLAG_PASS@host/path?sig=FAKE_FLAG_SIGNATURE#FAKE_FLAG_FRAGMENT", "https://host/path"},
		{"s3.endpoint", "https://FAKE_FLAG_USER:FAKE_FLAG_PASS@host/path%zz?sig=FAKE_FLAG_SIGNATURE", "<invalid URI>"},
		{"gcs.endpoint", "https://FAKE_FLAG_USER:FAKE_FLAG_PASS@host/path%zz?sig=FAKE_FLAG_SIGNATURE", "<invalid URI>"},
		{"azblob.endpoint", "https://FAKE_FLAG_USER:FAKE_FLAG_PASS@host/path%zz?sig=FAKE_FLAG_SIGNATURE", "<invalid URI>"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			field := flagToZapField(&pflag.Flag{Name: testCase.name, Value: fakeValue(testCase.input)})
			output := field.String
			if stringer, ok := field.Interface.(fmt.Stringer); ok {
				output = stringer.String()
			}
			for _, secret := range []string{"FAKE_FLAG_USER", "FAKE_FLAG_PASS", "FAKE_FLAG_QUERY", "FAKE_FLAG_FRAGMENT", "FAKE_FLAG_AZURE_KEY", "FAKE_FLAG_SAS", "FAKE_FLAG_SIGNATURE"} {
				t.Run(secret, func(t *testing.T) { require.NotContains(t, output, secret) })
			}
			require.Equal(t, testCase.expected, output)
		})
	}
	testCases := []struct {
		inputName     string
		expectedName  string
		inputValue    string
		expectedValue string
	}{
		{
			inputName:     flagSendCreds,
			expectedName:  "send-credentials-to-tikv",
			inputValue:    "true",
			expectedValue: "true",
		},
		{
			inputName:     flagStorage,
			expectedName:  "storage",
			inputValue:    "s3://some/what?secret=a123456789&key=987654321",
			expectedValue: "s3://some/what",
		},
		{
			inputName:     flagStorage,
			expectedName:  "storage",
			inputValue:    `s3://bucket/prefix?sse-kms-context={"tenant":"#context-value"}`,
			expectedValue: "s3://bucket/prefix",
		},
		{
			inputName:     FlagStreamFullBackupStorage,
			expectedName:  "full-backup-storage",
			inputValue:    "s3://bucket/prefix/?access-key=1&secret-key=2",
			expectedValue: "s3://bucket/prefix/",
		},
		{
			inputName:     FlagPiTRAddIndexSQLStorage,
			expectedName:  "pitr-add-index-sql-storage",
			inputValue:    "s3://bucket/pitr/add-index?access-key=1&secret-key=2",
			expectedValue: "s3://bucket/pitr/add-index",
		},
		{
			inputName:     "upstream-storage",
			expectedName:  "upstream-storage",
			inputValue:    "s3://bucket/prefix?sse-kms-context=%7B%22tenant%22%3A%22context-value%22%7D",
			expectedValue: "s3://bucket/prefix",
		},
		{
			inputName:     "downstream-storage",
			expectedName:  "downstream-storage",
			inputValue:    "s3://bucket/prefix?sse-kms-context=%7B%22tenant%22%3A%22context-value%22%7D",
			expectedValue: "s3://bucket/prefix",
		},
		{
			inputName:     flagFullBackupCipherKey,
			expectedName:  "crypter.key",
			inputValue:    "537570657253656372657456616C7565",
			expectedValue: "<redacted>",
		},
		{
			inputName:     flagLogBackupCipherKey,
			expectedName:  "log.crypter.key",
			inputValue:    "537570657253656372657456616C7565",
			expectedValue: "<redacted>",
		},
		{
			inputName:     "azblob.encryption-key",
			expectedName:  "azblob.encryption-key",
			inputValue:    "SUPERSECRET_AZURE_ENCRYPTION_KEY",
			expectedValue: "<redacted>",
		},
		{
			inputName:     "s3.sse-kms-context",
			expectedName:  "s3.sse-kms-context",
			inputValue:    `{"tenant":"context-value"}`,
			expectedValue: "<redacted>",
		},
		{
			inputName:     flagMasterKeyConfig,
			expectedName:  "master-key",
			inputValue:    "local:///path/abcd,aws-kms:///abcd?AWS_ACCESS_KEY_ID=SECRET1&AWS_SECRET_ACCESS_KEY=SECRET2&REGION=us-east-1,azure-kms:///abcd/v1?AZURE_TENANT_ID=tenant-id&AZURE_CLIENT_ID=client-id&AZURE_CLIENT_SECRET=client-secret&AZURE_VAULT_NAME=vault-name",
			expectedValue: "<redacted>",
			// expectedValue: "local:///path/abcd,aws-kms:///abcd,azure-kms:///abcd/v1"
		},
	}

	for _, tc := range testCases {
		flag := pflag.Flag{
			Name:  tc.inputName,
			Value: fakeValue(tc.inputValue),
		}
		field := flagToZapField(&flag)
		require.Equal(t, tc.expectedName, field.Key, `test-case [%s="%s"]`, tc.expectedName, tc.expectedValue)
		if stringer, ok := field.Interface.(fmt.Stringer); ok {
			field.String = stringer.String()
		}
		require.Equal(t, tc.expectedValue, field.String, `test-case [%s="%s"]`, tc.expectedName, tc.expectedValue)
	}
}

func TestParseStreamRestoreFlagsPiTRAddIndexSQLStorage(t *testing.T) {
	command := &cobra.Command{}
	DefineStreamRestoreFlags(command)
	require.NoError(t, command.Flags().Set(FlagPiTRAddIndexSQLStorage, "local:///tmp/pitr-add-index"))

	cfg := RestoreConfig{}
	require.NoError(t, cfg.ParseStreamRestoreFlags(command.Flags()))
	require.Equal(t, "local:///tmp/pitr-add-index", cfg.PiTRAddIndexSQLStorage)
}

func TestPiTRRejectsSkipTiFlashReplica(t *testing.T) {
	const message = "--skip-tiflash-replica is not yet supported for PiTR"
	for _, arg := range []string{"--skip-tiflash-replica", "--skip-tiflash-replica=false"} {
		t.Run("flags/"+arg, func(t *testing.T) {
			command := &cobra.Command{Use: "point"}
			flags := command.Flags()
			DefineCommonFlags(flags)
			DefineRestoreFlags(flags)
			DefineStreamRestoreFlags(command)
			require.NoError(t, flags.Parse([]string{arg}))
			var cfg RestoreConfig
			require.NoError(t, cfg.ParseFromFlags(flags, false))
			require.ErrorContains(t, cfg.ParseStreamRestoreFlags(flags), message)
		})
	}

	t.Run("programmatic restore", func(t *testing.T) {
		cfg := &RestoreConfig{SkipTiFlashReplica: true}
		require.ErrorContains(t, RunRestore(t.Context(), nil, PointRestoreCmd, cfg), message)
		require.ErrorContains(t, RunStreamRestore(t.Context(), nil, nil, cfg), message)
	})
}

func TestFilterRestoreFilesSkipsMaterializedObjects(t *testing.T) {
	dbInfo := &model.DBInfo{ID: 1, Name: ast.NewCIStr("test")}
	baseTable := &metautil.Table{
		DB: dbInfo,
		Info: &model.TableInfo{
			ID:   11,
			Name: ast.NewCIStr("base_table"),
			MaterializedViewBase: &model.MaterializedViewBaseInfo{
				MLogID:   12,
				MViewIDs: []int64{13},
			},
		},
		FilesOfPhysicals: map[int64][]*backup.File{
			11: {{Name: "base_table_write.sst"}},
		},
	}
	database := &metautil.Database{
		Info: dbInfo,
		Tables: []*metautil.Table{
			baseTable,
			{
				DB:   dbInfo,
				Info: &model.TableInfo{ID: 12, Name: ast.NewCIStr("$mlog$base_table"), MaterializedViewLog: &model.MaterializedViewLogInfo{BaseTableID: 11}},
				FilesOfPhysicals: map[int64][]*backup.File{
					12: {{Name: "mlog_write.sst"}},
				},
			},
			{
				DB:   dbInfo,
				Info: &model.TableInfo{ID: 13, Name: ast.NewCIStr("mv_table"), MaterializedView: &model.MaterializedViewInfo{BaseTableIDs: []int64{11}}},
				FilesOfPhysicals: map[int64][]*backup.File{
					13: {{Name: "mv_write.sst"}},
				},
			},
			{
				DB:   dbInfo,
				Info: &model.TableInfo{ID: 14, Name: ast.NewCIStr("_mv_shadow"), MaterializedViewShadow: &model.MaterializedViewShadowInfo{SourceMViewID: 13}},
				FilesOfPhysicals: map[int64][]*backup.File{
					14: {{Name: "shadow_write.sst"}},
				},
			},
		},
	}
	cfg := &RestoreConfig{
		Config: Config{
			TableFilter: filter.CaseInsensitive(must(filter.Parse([]string{"*.*"}))),
		},
	}

	tableMap, dbMap, err := filterRestoreFiles(fakeRestoreFileClient{dbs: []*metautil.Database{database}}, cfg, false)

	require.NoError(t, err)
	require.Len(t, dbMap, 1)
	require.Same(t, database, dbMap[1])
	require.Len(t, tableMap, 1)
	require.Same(t, baseTable, tableMap[11])
	require.NotContains(t, tableMap, int64(12))
	require.NotContains(t, tableMap, int64(13))
	require.NotContains(t, tableMap, int64(14))
	require.Nil(t, baseTable.Info.MaterializedViewBase)
	require.Equal(t, map[int64][]*backup.File{
		11: {{Name: "base_table_write.sst"}},
	}, tableMap[11].FilesOfPhysicals)
}

func TestTiDBConfigUnchanged(t *testing.T) {
	cfg := config.GetGlobalConfig()
	restoreConfig := tweakLocalConfForRestore()
	require.NotEqual(t, config.GetGlobalConfig(), cfg)
	restoreConfig()
	require.Equal(t, config.GetGlobalConfig(), cfg)
}

func TestEnsureOperationContext(t *testing.T) {
	t.Run("creates command boundary identity", func(t *testing.T) {
		var cfg Config

		require.NoError(t, cfg.EnsureOperationContext("log-restore"))

		require.NotEmpty(t, cfg.OperationContext.OperationID)
		require.False(t, cfg.OperationContext.StartedAt.IsZero())
	})

	t.Run("keeps existing identity snapshot", func(t *testing.T) {
		startedAt := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
		cfg := Config{
			OperationContext: operation.Context{
				OperationID: "operation-id",
				StartedAt:   startedAt,
			},
		}

		require.NoError(t, cfg.EnsureOperationContext("log-restore"))

		require.Equal(t, "operation-id", cfg.OperationContext.OperationID)
		require.Equal(t, startedAt, cfg.OperationContext.StartedAt)
	})

	t.Run("rejects incomplete identity snapshot", func(t *testing.T) {
		cfg := Config{
			OperationContext: operation.Context{
				OperationID: "operation-id",
			},
		}

		err := cfg.EnsureOperationContext("log-restore")

		require.Error(t, err)
		require.ErrorContains(t, err, "operation started time")
	})

	t.Run("rejects started time without operation ID", func(t *testing.T) {
		cfg := Config{
			OperationContext: operation.Context{
				StartedAt: time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC),
			},
		}

		err := cfg.EnsureOperationContext("log-restore")

		require.Error(t, err)
		require.ErrorContains(t, err, "operation ID")
	})
}

func TestStripingPDURL(t *testing.T) {
	nor1, err := normalizePDURL("https://pd:5432", true)
	require.NoError(t, err)
	require.Equal(t, "pd:5432", nor1)
	_, err = normalizePDURL("https://pd.pingcap.com", false)
	require.Error(t, err)
	require.Regexp(t, ".*pd url starts with https while TLS disabled.*", err.Error())
	_, err = normalizePDURL("http://127.0.0.1:2379", true)
	require.Error(t, err)
	require.Regexp(t, ".*pd url starts with http while TLS enabled.*", err.Error())
	nor, err := normalizePDURL("http://127.0.0.1", false)
	require.NoError(t, err)
	require.Equal(t, "127.0.0.1", nor)
	noChange, err := normalizePDURL("127.0.0.1:2379", false)
	require.NoError(t, err)
	require.Equal(t, "127.0.0.1:2379", noChange)
}

func TestCheckCipherKeyMatch(t *testing.T) {
	cases := []struct {
		name       string
		cipherInfo *backup.CipherInfo
		expectErr  bool
		errMsg     string
	}{
		{
			name: "PLAINTEXT",
			cipherInfo: &backup.CipherInfo{
				CipherType: encryptionpb.EncryptionMethod_PLAINTEXT,
			},
			expectErr: false,
		},
		{
			name: "UNKNOWN",
			cipherInfo: &backup.CipherInfo{
				CipherType: encryptionpb.EncryptionMethod_UNKNOWN,
			},
			expectErr: true,
			errMsg:    "Unknown encryption method: UNKNOWN",
		},
		{
			name: "AES128_CTR valid",
			cipherInfo: &backup.CipherInfo{
				CipherType: encryptionpb.EncryptionMethod_AES128_CTR,
				CipherKey:  make([]byte, crypterAES128KeyLen),
			},
			expectErr: false,
		},
		{
			name: "AES128_CTR invalid length",
			cipherInfo: &backup.CipherInfo{
				CipherType: encryptionpb.EncryptionMethod_AES128_CTR,
				CipherKey:  make([]byte, crypterAES128KeyLen-1),
			},
			expectErr: true,
			errMsg:    fmt.Sprintf("AES-128 key length mismatch: expected %d, got %d", crypterAES128KeyLen, crypterAES128KeyLen-1),
		},
		{
			name: "AES192_CTR valid",
			cipherInfo: &backup.CipherInfo{
				CipherType: encryptionpb.EncryptionMethod_AES192_CTR,
				CipherKey:  make([]byte, crypterAES192KeyLen),
			},
			expectErr: false,
		},
		{
			name: "AES192_CTR invalid length",
			cipherInfo: &backup.CipherInfo{
				CipherType: encryptionpb.EncryptionMethod_AES192_CTR,
				CipherKey:  make([]byte, crypterAES192KeyLen+1),
			},
			expectErr: true,
			errMsg:    fmt.Sprintf("AES-192 key length mismatch: expected %d, got %d", crypterAES192KeyLen, crypterAES192KeyLen+1),
		},
		{
			name: "AES256_CTR valid",
			cipherInfo: &backup.CipherInfo{
				CipherType: encryptionpb.EncryptionMethod_AES256_CTR,
				CipherKey:  make([]byte, crypterAES256KeyLen),
			},
			expectErr: false,
		},
		{
			name: "AES256_CTR invalid length",
			cipherInfo: &backup.CipherInfo{
				CipherType: encryptionpb.EncryptionMethod_AES256_CTR,
				CipherKey:  make([]byte, 0),
			},
			expectErr: true,
			errMsg:    fmt.Sprintf("AES-256 key length mismatch: expected %d, got %d", crypterAES256KeyLen, 0),
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := checkCipherKeyMatch(c.cipherInfo)
			if c.expectErr {
				require.Error(t, err)
				require.Contains(t, err.Error(), c.errMsg)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestCheckCipherKey(t *testing.T) {
	cases := []struct {
		cipherKey string
		keyFile   string
		ok        bool
	}{
		{
			cipherKey: "0123456789abcdef0123456789abcdef",
			keyFile:   "",
			ok:        true,
		},
		{
			cipherKey: "0123456789abcdef0123456789abcdef",
			keyFile:   "/tmp/abc",
			ok:        false,
		},
		{
			cipherKey: "",
			keyFile:   "/tmp/abc",
			ok:        true,
		},
		{
			cipherKey: "",
			keyFile:   "",
			ok:        false,
		},
	}

	for _, c := range cases {
		err := checkCipherKey(c.cipherKey, c.keyFile)
		if c.ok {
			require.NoError(t, err)
		} else {
			require.Error(t, err)
		}
	}
}

func TestGetCipherKey(t *testing.T) {
	nonHexKey := "this is not a hex string"
	_, err := GetCipherKeyContent(nonHexKey, "")
	require.Error(t, err)
	require.Contains(t, err.Error(), cipherKeyNonHexErrorMsg)
}

func must[T any](t T, err error) T {
	if err != nil {
		panic(err)
	}
	return t
}

func expectedDefaultConfig() Config {
	return Config{
		BackendOptions:            objstore.BackendOptions{S3: s3like.S3BackendOptions{ForcePathStyle: true}},
		PD:                        []string{"127.0.0.1:2379"},
		ChecksumConcurrency:       4,
		Checksum:                  false,
		SendCreds:                 true,
		CheckRequirements:         true,
		FilterStr:                 []string{"*.*"},
		TableFilter:               filter.CaseInsensitive(must(filter.Parse([]string{"*.*"}))),
		Schemas:                   map[string]struct{}{},
		Tables:                    map[string]struct{}{},
		SwitchModeInterval:        300000000000,
		GRPCKeepaliveTime:         10000000000,
		GRPCKeepaliveTimeout:      3000000000,
		CipherInfo:                backup.CipherInfo{CipherType: 1},
		LogBackupCipherInfo:       backup.CipherInfo{CipherType: 1},
		MetadataDownloadBatchSize: 0x80,
	}
}

func expectedDefaultBackupConfig() BackupConfig {
	defaultConfig := expectedDefaultConfig()
	return BackupConfig{
		Config: defaultConfig,
		GCTTL:  gc.DefaultBRGCSafePointTTL,
		CompressionConfig: CompressionConfig{
			CompressionType: backup.CompressionType_ZSTD,
		},
		RangeLimit:       30000000,
		IgnoreStats:      true,
		UseBackupMetaV2:  true,
		UseCheckpoint:    true,
		Layout:           repo.LayoutLegacy,
		TableConcurrency: 64,
	}
}

func expectedDefaultRestoreConfig() RestoreConfig {
	defaultConfig := expectedDefaultConfig()
	// ParseFromFlags validates and caches the (empty) name router, and the flag
	// parser materializes Rename as an empty slice, so mirror both here.
	emptyRouter, err := nameroute.Parse([]string{})
	if err != nil {
		panic(err)
	}
	return RestoreConfig{
		Config: defaultConfig,
		RestoreCommonConfig: RestoreCommonConfig{
			Online:                    false,
			Granularity:               "coarse-grained",
			ConcurrencyPerStore:       kvconfig.ConfigTerm[uint]{Value: conn.DefaultImportNumGoroutines},
			MergeSmallRegionSizeBytes: kvconfig.ConfigTerm[uint64]{Value: 0x6000000},
			MergeSmallRegionKeyCount:  kvconfig.ConfigTerm[uint64]{Value: 0xea600},
			WithSysTable:              true,
			ResetSysUsers:             []string{"cloud_admin", "root"},
			SysCheckCollation:         true,
		},
		NoSchema:                 false,
		Rename:                   []string{},
		LoadStats:                true,
		FastLoadSysTables:        true,
		PDConcurrency:            0x1,
		StatsConcurrency:         0xc,
		BatchFlushInterval:       16000000000,
		DdlBatchSize:             0x80,
		RegionScanConcurrency:    256,
		SplitRegionIndexStep:     restoresplit.DefaultRegionIndexStep,
		WithPlacementPolicy:      "STRICT",
		Layout:                   repo.LayoutLegacy,
		UseCheckpoint:            true,
		AllowPITRFromIncremental: true,
		nameRouter:               emptyRouter,
		nameRouterRules:          []string{},
	}
}

func TestDefault(t *testing.T) {
	def := DefaultConfig()
	defaultConfig := expectedDefaultConfig()
	require.Equal(t, defaultConfig, def)

	t.Run("ParseKeyspaceName", func(t *testing.T) {
		flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
		DefineCommonFlags(flags)
		flags.String(FlagKeyspaceName, "", "")
		require.NoError(t, flags.Set(FlagKeyspaceName, "restore-keyspace"))

		var cfg Config
		require.NoError(t, cfg.ParseFromFlags(flags))
		require.Equal(t, "restore-keyspace", cfg.KeyspaceName)
	})

	t.Run("ParseRawBackupKeyspaceName", func(t *testing.T) {
		flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
		DefineCommonFlags(flags)
		DefineBackupFlags(flags)
		flags.String(flagKeyFormat, "hex", "")
		flags.String(flagTiKVColumnFamily, "default", "")
		flags.String(flagStartKey, "", "")
		flags.String(flagEndKey, "", "")
		require.NoError(t, flags.Set(flagKeyspaceName, "backup-keyspace"))

		var cfg RawKvConfig
		require.NoError(t, cfg.ParseBackupConfigFromFlags(flags))
		require.Equal(t, "backup-keyspace", cfg.KeyspaceName)
	})
}

func TestDefaultBackup(t *testing.T) {
	commonConfig := DefaultConfig()
	commonConfig.OverrideDefaultForBackup()
	def := DefaultBackupConfig(commonConfig)
	defaultConfig := expectedDefaultBackupConfig()
	require.Equal(t, defaultConfig, def)
}

func TestDefaultRestore(t *testing.T) {
	commonConfig := DefaultConfig()
	def := DefaultRestoreConfig(commonConfig)
	defaultConfig := expectedDefaultRestoreConfig()
	require.Equal(t, defaultConfig, def)

	t.Run("restore flags only", func(t *testing.T) {
		flags := pflag.NewFlagSet("restore", pflag.ContinueOnError)
		DefineRestoreFlags(flags)
		require.NoError(t, flags.Parse([]string{"--skip-tiflash-replica"}))
		var cfg RestoreConfig
		require.NoError(t, cfg.ParseFromFlags(flags, true))
		require.True(t, cfg.SkipTiFlashReplica)
	})

	for _, tc := range []struct {
		name string
		args []string
		skip bool
	}{
		{name: "default"},
		{name: "keep TiFlash", args: []string{"--skip-tiflash-replica=false"}},
		{name: "skip TiFlash replica", args: []string{"--skip-tiflash-replica"}, skip: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flags := pflag.NewFlagSet("restore", pflag.ContinueOnError)
			DefineCommonFlags(flags)
			DefineRestoreFlags(flags)
			require.NoError(t, flags.Parse(tc.args))
			var cfg RestoreConfig
			require.NoError(t, cfg.ParseFromFlags(flags, false))
			require.Equal(t, tc.skip, cfg.SkipTiFlashReplica)

			db := &model.DBInfo{ID: 1, Name: ast.NewCIStr("test")}
			table := &metautil.Table{DB: db, Info: &model.TableInfo{
				ID: 2, Name: ast.NewCIStr("t"), TiFlashReplica: &model.TiFlashReplicaInfo{Count: 1},
			}}
			client := fakeRestoreFileClient{dbs: []*metautil.Database{{Info: db, Tables: []*metautil.Table{table}}}}
			tables, _, err := filterRestoreFiles(client, &cfg, false)
			require.NoError(t, err)
			require.Contains(t, tables, int64(2))
			require.Equal(t, tc.skip, tables[2].Info.TiFlashReplica == nil)

			table.Info.Indices = []*model.IndexInfo{{VectorInfo: &model.VectorIndexInfo{}}}
			_, _, err = filterRestoreFiles(client, &cfg, false)
			if tc.skip {
				require.ErrorContains(t, err, "columnar indexes require TiFlash replicas")
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestParseAndValidateMasterKeyInfo(t *testing.T) {
	for _, testCase := range []struct{ name, input string }{
		{"missing AWS region", "aws-kms:///key-id?AWS_ACCESS_KEY_ID=FAKE_KMS_AK&AWS_SECRET_ACCESS_KEY=FAKE_KMS_SK"},
		{"malformed URL", "aws-kms://FAKE_KMS_USER:FAKE_KMS_PASS@/key%zz?AWS_SECRET_ACCESS_KEY=FAKE_KMS_PARSE_SK"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			cfg := &Config{}
			flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
			flags.String(flagMasterKeyConfig, testCase.input, "")
			flags.String(flagMasterKeyCipherType, "aes256-ctr", "")

			err := cfg.parseAndValidateMasterKeyInfo(false, flags)

			require.Error(t, err)
			for _, output := range []string{err.Error(), fmt.Sprintf("%+v", err)} {
				for _, secret := range []string{"FAKE_KMS_AK", "FAKE_KMS_SK", "FAKE_KMS_USER", "FAKE_KMS_PASS", "FAKE_KMS_PARSE_SK"} {
					t.Run(secret, func(t *testing.T) { require.NotContains(t, output, secret) })
				}
			}
		})
	}
	tests := []struct {
		name         string
		input        string
		expectedKeys []*encryptionpb.MasterKey
		expectError  bool
	}{
		{
			name:         "Empty input",
			input:        "",
			expectedKeys: nil,
			expectError:  false,
		},
		{
			name:  "Single local config",
			input: "local:///path/to/key",
			expectedKeys: []*encryptionpb.MasterKey{
				{
					Backend: &encryptionpb.MasterKey_File{
						File: &encryptionpb.MasterKeyFile{Path: "/path/to/key"},
					},
				},
			},
			expectError: false,
		},
		{
			name:  "Single AWS config",
			input: "aws-kms:///key-id?AWS_ACCESS_KEY_ID=AKIAIOSFODNN7EXAMPLE&AWS_SECRET_ACCESS_KEY=wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY&REGION=us-west-2",
			expectedKeys: []*encryptionpb.MasterKey{
				{
					Backend: &encryptionpb.MasterKey_Kms{
						Kms: &encryptionpb.MasterKeyKms{
							Vendor: "aws",
							KeyId:  "key-id",
							Region: "us-west-2",
							AwsKms: &encryptionpb.AwsKms{
								AccessKey:       "AKIAIOSFODNN7EXAMPLE",
								SecretAccessKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
							},
						},
					},
				},
			},
			expectError: false,
		},
		{
			name:  "Single Azure config",
			input: "azure-kms:///key-name/key-version?AZURE_TENANT_ID=tenant-id&AZURE_CLIENT_ID=client-id&AZURE_CLIENT_SECRET=client-secret&AZURE_VAULT_NAME=vault-name",
			expectedKeys: []*encryptionpb.MasterKey{
				{
					Backend: &encryptionpb.MasterKey_Kms{
						Kms: &encryptionpb.MasterKeyKms{
							Vendor: "azure",
							KeyId:  "key-name/key-version",
							AzureKms: &encryptionpb.AzureKms{
								TenantId:     "tenant-id",
								ClientId:     "client-id",
								ClientSecret: "client-secret",
								KeyVaultUrl:  "vault-name",
							},
						},
					},
				},
			},
			expectError: false,
		},
		{
			name:  "Single GCP config",
			input: "gcp-kms:///projects/project-id/locations/global/keyRings/ring-name/cryptoKeys/key-name?CREDENTIALS=credentials",
			expectedKeys: []*encryptionpb.MasterKey{
				{
					Backend: &encryptionpb.MasterKey_Kms{
						Kms: &encryptionpb.MasterKeyKms{
							Vendor: "gcp",
							KeyId:  "projects/project-id/locations/global/keyRings/ring-name/cryptoKeys/key-name",
							GcpKms: &encryptionpb.GcpKms{
								Credential: "credentials",
							},
						},
					},
				},
			},
			expectError: false,
		},
		{
			name: "Multiple configs",
			input: "local:///path/to/key," +
				"aws-kms:///key-id?AWS_ACCESS_KEY_ID=AKIAIOSFODNN7EXAMPLE&AWS_SECRET_ACCESS_KEY=wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY&REGION=us-west-2",
			expectedKeys: []*encryptionpb.MasterKey{
				{
					Backend: &encryptionpb.MasterKey_File{
						File: &encryptionpb.MasterKeyFile{Path: "/path/to/key"},
					},
				},
				{
					Backend: &encryptionpb.MasterKey_Kms{
						Kms: &encryptionpb.MasterKeyKms{
							Vendor: "aws",
							KeyId:  "key-id",
							Region: "us-west-2",
							AwsKms: &encryptionpb.AwsKms{
								AccessKey:       "AKIAIOSFODNN7EXAMPLE",
								SecretAccessKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
							},
						},
					},
				},
			},
			expectError: false,
		},
		{
			name:         "Invalid config",
			input:        "invalid:///config",
			expectedKeys: nil,
			expectError:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := &Config{}
			flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
			flags.String(flagMasterKeyConfig, tt.input, "")
			flags.String(flagMasterKeyCipherType, "aes256-ctr", "")

			err := cfg.parseAndValidateMasterKeyInfo(false, flags)

			if tt.expectError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.Equal(t, tt.expectedKeys, cfg.MasterKeyConfig.MasterKeys)
			}
		})
	}
}

func (cfg *RestoreConfig) CreateStorageCheckpointMetaManagersForTest(ctx context.Context, clusterID, restoreID uint64) error {
	return cfg.newStorageCheckpointMetaManagerPITR(ctx, clusterID, restoreID)
}
