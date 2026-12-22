// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package task

import (
	"context"
	"encoding/json"
	"net/url"
	"testing"

	"github.com/gogo/protobuf/proto"
	backuppb "github.com/pingcap/kvproto/pkg/brpb"
	"github.com/pingcap/kvproto/pkg/encryptionpb"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/log"
	"github.com/pingcap/tidb/br/pkg/metautil"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/objstore"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/spf13/pflag"
	"github.com/stretchr/testify/require"
	tikvkv "github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/testutils"
	"github.com/tikv/client-go/v2/tikv"
	pd "github.com/tikv/pd/client"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func TestPhysicalRestoreSysTables(t *testing.T) {
	usePhysicalCfg := &SnapshotRestoreConfig{RestoreConfig: &RestoreConfig{
		FastLoadSysTables: true,
		RestoreCommonConfig: RestoreCommonConfig{
			WithSysTable: true,
		},
		LoadStats: true,
	}}
	loadSysTablePhysical, loadStatsPhysical := isRestoreSysTablesPhysically(usePhysicalCfg)
	// we only test how it works on next-gen, won't test other combinations
	if kerneltype.IsNextGen() {
		require.False(t, loadSysTablePhysical)
		require.False(t, loadStatsPhysical)
	} else {
		require.True(t, loadSysTablePhysical)
		require.True(t, loadStatsPhysical)
	}
}

func TestRestorePhaseRequiresCheckpoint(t *testing.T) {
	flags := pflag.NewFlagSet("restore", pflag.ContinueOnError)
	DefineRestoreFlags(flags)
	require.NoError(t, flags.Set(FlagRestorePhase, "1"))
	require.NoError(t, flags.Set(flagUseCheckpoint, "false"))

	cfg := &RestoreConfig{}
	err := cfg.ParseFromFlags(flags, true)
	require.Error(t, err)
	require.ErrorContains(t, err, FlagRestorePhase)
	require.ErrorContains(t, err, flagUseCheckpoint)
}

func TestSplitRegionIndexStepFlag(t *testing.T) {
	t.Run("coarse scatter", func(t *testing.T) {
		flags := pflag.NewFlagSet("restore", pflag.ContinueOnError)
		DefineRestoreFlags(flags)
		require.NoError(t, flags.Set("coarse-scatter", "true"))

		cfg := &RestoreConfig{}
		require.NoError(t, cfg.ParseFromFlags(flags, true))
		require.True(t, cfg.CoarseScatter)
	})

	t.Run("custom", func(t *testing.T) {
		flags := pflag.NewFlagSet("restore", pflag.ContinueOnError)
		DefineRestoreFlags(flags)
		require.NoError(t, flags.Set(FlagSplitRegionIndexStep, "64"))

		cfg := &RestoreConfig{}
		require.NoError(t, cfg.ParseFromFlags(flags, true))
		require.Equal(t, uint(64), cfg.SplitRegionIndexStep)
	})

	t.Run("zero", func(t *testing.T) {
		flags := pflag.NewFlagSet("restore", pflag.ContinueOnError)
		DefineRestoreFlags(flags)
		require.NoError(t, flags.Set(FlagSplitRegionIndexStep, "0"))

		cfg := &RestoreConfig{}
		err := cfg.ParseFromFlags(flags, true)
		require.Error(t, err)
		require.ErrorContains(t, err, FlagSplitRegionIndexStep)
		require.ErrorContains(t, err, "greater than 0")
	})
}

func TestRewriteKeyRangesUsesStorageCodec(t *testing.T) {
	preAlloced := [2]int64{11, 89}
	tableStart := tablecodec.EncodeTablePrefix(preAlloced[0])
	tableEnd := tablecodec.EncodeTablePrefix(preAlloced[1])
	legacyStart := codec.EncodeBytes(nil, tableStart)
	legacyEnd := codec.EncodeBytes(nil, tableEnd)

	ranges := rewriteKeyRanges(tikv.NewCodecV1(tikv.ModeTxn), preAlloced)
	require.Len(t, ranges, 1)
	require.Equal(t, legacyStart, []byte(ranges[0][0]))
	require.Equal(t, legacyEnd, []byte(ranges[0][1]))

	v2Codec, err := tikv.NewCodecV2(tikv.ModeTxn, &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 1},
		Name:     "user-keyspace",
	})
	require.NoError(t, err)

	ranges = rewriteKeyRanges(v2Codec, preAlloced)
	require.Len(t, ranges, 1)
	require.NotEqual(t, legacyStart, []byte(ranges[0][0]))
	require.NotEqual(t, legacyEnd, []byte(ranges[0][1]))

	decodedStart, decodedEnd, err := v2Codec.DecodeRegionRange(ranges[0][0], ranges[0][1])
	require.NoError(t, err)
	require.Equal(t, []byte(tableStart), decodedStart)
	require.Equal(t, []byte(tableEnd), decodedEnd)

	_, _, err = v2Codec.DecodeRegionRange(legacyStart, legacyEnd)
	require.Error(t, err)
	require.Nil(t, rewriteKeyRanges(v2Codec, [2]int64{}))
}

func TestCheckSnapshotRestoreMode(t *testing.T) {
	testCheck := func(t *testing.T, meta *backuppb.BackupMeta, rename []string) error {
		ctx := context.Background()
		store, err := objstore.NewLocalStorage(t.TempDir())
		require.NoError(t, err)

		meta.BackupSchemaVersion = backuppb.BackupSchemaVersion
		data, err := proto.Marshal(meta)
		require.NoError(t, err)
		require.NoError(t, store.WriteFile(ctx, metautil.MetaFile, data))

		cfg := &RestoreConfig{
			Config: Config{
				Storage: "local://" + store.URI(),
				CipherInfo: backuppb.CipherInfo{
					CipherType: encryptionpb.EncryptionMethod_PLAINTEXT,
				},
			},
			Rename: rename,
		}
		return checkSnapshotRestoreMode(ctx, cfg)
	}

	t.Run("reject raw backup", func(t *testing.T) {
		err := testCheck(t, &backuppb.BackupMeta{IsRawKv: true}, nil)
		require.ErrorContains(t, err, "restore mode mismatch")
	})

	t.Run("allow full snapshot rename", func(t *testing.T) {
		err := testCheck(t, &backuppb.BackupMeta{StartVersion: 0, EndVersion: 2}, []string{"source:target"})
		require.NoError(t, err)
	})

	t.Run("reject incremental snapshot rename", func(t *testing.T) {
		err := testCheck(t, &backuppb.BackupMeta{StartVersion: 1, EndVersion: 2}, []string{"source:target"})
		require.ErrorContains(t, err, "--rename is not supported for incremental snapshot restore")
	})
}

func TestCheckpointStorageLogRedaction(t *testing.T) {
	core, logs := observer.New(zap.InfoLevel)
	restoreLogger := log.ReplaceGlobals(zap.New(core), &log.ZapProperties{})
	defer restoreLogger()
	contextJSON := `{"tenant":"context-value"}`
	cfg := &RestoreConfig{
		// A missing bucket stops the test before any storage request.
		CheckpointStorage: "s3:///?sse-kms-context=" + url.QueryEscape(contextJSON),
	}
	require.Error(t, cfg.newStorageCheckpointMetaManagerPITR(context.Background(), 1, 2))
	entries := logs.FilterMessage("creating storage checkpoint meta managers for PiTR").All()
	require.Len(t, entries, 1)
	logged, err := json.Marshal(entries[0].ContextMap())
	require.NoError(t, err)
	require.NotContains(t, string(logged), "context-value")
	require.Contains(t, cfg.CheckpointStorage, "context-value")
}

type splitRegionTestPD struct{ pd.Client }

func (splitRegionTestPD) LoadKeyspace(context.Context, string) (*keyspacepb.KeyspaceMeta, error) {
	return &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 27},
		Name:     "restore",
		State:    keyspacepb.KeyspaceState_ENABLED,
	}, nil
}

func TestInvalidateRestoreSplitRegions(t *testing.T) {
	for _, version := range []string{"V1", "V2"} {
		t.Run(version, func(t *testing.T) {
			ctx := context.Background()
			client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
			require.NoError(t, err)
			defer client.Close()
			defer pdClient.Close()

			codecPD := tikv.NewCodecPDClient(tikv.ModeTxn, pdClient)
			if version == "V2" {
				codecPD, err = tikv.NewCodecPDClientWithKeyspace(tikv.ModeTxn, splitRegionTestPD{pdClient}, "restore")
				require.NoError(t, err)
			}
			codec := codecPD.GetCodec()
			require.Nil(t, newSplitRegionInvalidator(nil, codec))
			encode := func(s string) []byte { return codec.EncodeKey([]byte(s)) }
			_, regions, _ := testutils.BootstrapWithMultiRegions(cluster, encode("b"), encode("x"))
			cache := tikv.NewRegionCache(codecPD)
			defer cache.Close()
			bo := tikv.NewBackoffer(ctx, 1000)
			_, err = cache.LocateKey(bo, []byte("c"))
			require.NoError(t, err)
			_, err = cache.LocateKey(bo, []byte("z"))
			require.NoError(t, err)

			invalidate := newSplitRegionInvalidator(cache, codec)
			parent := regions[1]
			for _, key := range []string{"f", "k", "u"} {
				next, peer := cluster.AllocID(), cluster.AllocID()
				cluster.Split(parent, next, encode(key), []uint64{peer}, peer)
				parent = next
			}

			req := []tikvkv.KeyRange{{StartKey: []byte("c"), EndKey: []byte("w")}}
			before, err := cache.BatchLocateKeyRanges(bo, req)
			require.NoError(t, err)
			require.Len(t, before, 1)

			// Empty keys, aligned boundaries, and uncached ranges provide no evidence of a split.
			noChange := [][]byte{nil, encode("a"), encode("b"), encode("x")}
			if version == "V2" {
				foreign := encode("c")
				foreign[len(codec.GetKeyspace())-1] ^= 1
				noChange = append(noChange, foreign, codec.GetKeyspace())
			}
			invalidate(ctx, noChange)
			canceled, cancel := context.WithCancel(ctx)
			cancel()
			invalidate(canceled, [][]byte{encode("f")})
			require.NotNil(t, cache.TryLocateKey([]byte("c")))
			require.NotNil(t, cache.TryLocateKey([]byte("z")))
			require.Nil(t, cache.TryLocateKey([]byte("a")))

			keys := [][]byte{encode("b"), encode("f"), encode("f"), encode("k"), encode("u"), encode("x")}
			invalidate(ctx, keys)
			require.Nil(t, cache.TryLocateKey([]byte("c")), "cached parent still spans a restored split point")
			require.NotNil(t, cache.TryLocateKey([]byte("z")), "unchanged neighbor was invalidated")

			after, err := cache.BatchLocateKeyRanges(bo, req)
			require.NoError(t, err)
			require.Len(t, after, 4)
			invalidate(ctx, keys)
			for _, key := range []string{"b", "f", "k", "u", "x"} {
				require.NotNil(t, cache.TryLocateKey([]byte(key)), "aligned route at %s was invalidated", key)
			}

			invalidate(ctx, [][]byte{encode("zz")})
			require.Nil(t, cache.TryLocateKey([]byte("z")), "last cached range has an unbounded end")
		})
	}
}
