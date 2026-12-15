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

package task

import (
	"bytes"
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	backuppb "github.com/pingcap/kvproto/pkg/brpb"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/tidb/br/pkg/checksum"
	"github.com/pingcap/tidb/br/pkg/metautil"
	snapclient "github.com/pingcap/tidb/br/pkg/restore/snap_client"
	restoreutils "github.com/pingcap/tidb/br/pkg/restore/utils"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/stretchr/testify/require"
	tikvkv "github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/testutils"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/clients/router"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/caller"
)

type splitRegionTestPD struct{ pd.Client }

func (splitRegionTestPD) LoadKeyspace(context.Context, string) (*keyspacepb.KeyspaceMeta, error) {
	return &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 27},
		Name:     "restore",
		State:    keyspacepb.KeyspaceState_ENABLED,
	}, nil
}

type splitRegionTestStorage struct {
	kv.Storage
	cache *tikv.RegionCache
	codec tikv.Codec
}

func (s splitRegionTestStorage) GetRegionCache() *tikv.RegionCache { return s.cache }
func (s splitRegionTestStorage) GetCodec() tikv.Codec              { return s.codec }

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
			encode := func(s string) []byte { return codec.EncodeKey([]byte(s)) }
			_, regions, _ := testutils.BootstrapWithMultiRegions(cluster, encode("b"), encode("x"))
			cache := tikv.NewRegionCache(codecPD)
			defer cache.Close()
			bo := tikv.NewBackoffer(ctx, 1000)
			_, err = cache.LocateKey(bo, []byte("c"))
			require.NoError(t, err)
			_, err = cache.LocateKey(bo, []byte("z"))
			require.NoError(t, err)

			invalidate := newSplitRegionInvalidator(splitRegionTestStorage{cache: cache, codec: codec})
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

	// A storage without a cache, or with a nil cache, still permits restore.
	newSplitRegionInvalidator(struct{ kv.Storage }{})(context.Background(), [][]byte{[]byte("x")})
	newSplitRegionInvalidator(splitRegionTestStorage{})(context.Background(), [][]byte{[]byte("x")})
}

// Pause at the next key so a reader can install an intermediate routing view.
type splitReadCodec struct {
	tikv.Codec
	beforeDecode func([]byte)
}

func (c splitReadCodec) DecodeKey(key []byte) ([]byte, error) {
	c.beforeDecode(key)
	return c.Codec.DecodeKey(key)
}

type splitChecksumClient struct {
	tikv.Client
	epochErrors atomic.Int32
}

func (c *splitChecksumClient) SendRequest(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
	resp, err := c.Client.SendRequest(ctx, addr, req, timeout)
	if err == nil && req.Type == tikvrpc.CmdCop {
		if regionErr, err := resp.GetRegionError(); err == nil && regionErr.GetEpochNotMatch() != nil {
			c.epochErrors.Add(1)
		}
	}
	return resp, err
}

// Model a delayed PD response by splitting after the scan, before the caller receives it.
type splitDelayedPD struct {
	pd.Client
	afterScan func()
}

func (c *splitDelayedPD) WithCallerComponent(component caller.Component) pd.Client {
	return &splitDelayedPD{Client: c.Client.WithCallerComponent(component), afterScan: c.afterScan}
}

func (c *splitDelayedPD) BatchScanRegions(ctx context.Context, ranges []router.KeyRange, limit int, opts ...opt.GetRegionOption) ([]*router.Region, error) {
	regions, err := c.Client.BatchScanRegions(ctx, ranges, limit, opts...)
	if err == nil {
		c.afterScan()
	}
	return regions, err
}

func TestRestoreSplitRefill(t *testing.T) {
	for _, timing := range []string{"between points", "after check", "tail only", "expired during check", "delayed PD response"} {
		t.Run(timing, func(t *testing.T) {
			var cluster testutils.Cluster
			var parent uint64
			observer := &splitChecksumClient{}
			var delayedSplit func()
			store, err := mockstore.NewMockStore(mockstore.WithStoreType(mockstore.MockTiKV),
				mockstore.WithPDClientHijacker(func(client pd.Client) pd.Client {
					if timing != "delayed PD response" {
						return client
					}
					// NewKVStore needs the codec wrapper to remain the outer client.
					codecPD := client.(*tikv.CodecPDClient)
					codecPD.Client = &splitDelayedPD{Client: codecPD.Client, afterScan: sync.OnceFunc(func() { delayedSplit() })}
					return codecPD
				}),
				mockstore.WithClientHijacker(func(client tikv.Client) tikv.Client {
					observer.Client = client
					return observer
				}),
				mockstore.WithClusterInspector(func(c testutils.Cluster) {
					cluster = c
					_, _, parent = mockstore.BootstrapWithSingleStore(c)
				}))
			require.NoError(t, err)
			defer store.Close()
			cache := store.(interface{ GetRegionCache() *tikv.RegionCache }).GetRegionCache()
			ctx := context.Background()
			bo := tikv.NewBackoffer(ctx, 1000)
			table := &model.TableInfo{ID: 200}
			first := tablecodec.EncodeRowKeyWithHandle(table.ID, kv.IntHandle(10))
			second := tablecodec.EncodeRowKeyWithHandle(table.ID, kv.IntHandle(20))
			load := func() *tikv.KeyLocation {
				loc, err := cache.LocateKey(bo, second)
				require.NoError(t, err)
				return loc
			}
			split := func(key []byte) {
				next, peer := cluster.AllocID(), cluster.AllocID()
				cluster.Split(parent, next, key, []uint64{peer}, peer)
				parent = next
			}

			delayedSplit = func() { split(second) }
			original := load()
			split(first)
			refill := func() {
				require.Nil(t, cache.TryLocateKey(second))
				loc := load()
				require.Equal(t, []byte(first), loc.StartKey)
				split(second)
			}
			codec := splitReadCodec{Codec: store.GetCodec(), beforeDecode: func(key []byte) {
				switch timing {
				case "between points":
					if bytes.Equal(key, second) {
						refill()
					}
				case "expired during check":
					if bytes.Equal(key, first) {
						cache.InvalidateCachedRegion(original.Region)
						split(second)
					}
				}
			}}
			invalidate := newSplitRegionInvalidator(splitRegionTestStorage{cache: cache, codec: codec})
			invalidate(ctx, [][]byte{first, second})
			require.Nil(t, cache.TryLocateKey(second))
			if timing == "after check" || timing == "tail only" {
				if timing == "after check" {
					// A miss at the scan start would reload the entire range from PD.
					_, err = cache.LocateKey(bo, tablecodec.EncodeRowKeyWithHandle(table.ID, kv.IntHandle(1)))
					require.NoError(t, err)
				}
				refill()
				// A cold scan start will bypass this cached intermediate route.
				stale := cache.TryLocateKey(second)
				require.NotNil(t, stale)
				require.Equal(t, []byte(first), stale.StartKey)
			}

			version, err := store.CurrentVersion(kv.GlobalTxnScope)
			require.NoError(t, err)
			executor, err := checksum.NewExecutorBuilder(table, version.Ver).SetConcurrency(4).Build()
			require.NoError(t, err)
			result, err := executor.Execute(ctx, store.GetClient(), func() {})
			require.NoError(t, err)
			// MockTiKV returns one KV per successful checksum fragment, including retries.
			require.Equal(t, uint64(3), result.TotalKvs)
			if timing == "after check" || timing == "delayed PD response" {
				require.Positive(t, observer.epochErrors.Load(), "stale refill must exercise Cop retry")
			} else {
				require.Zero(t, observer.epochErrors.Load())
			}
			updated := cache.TryLocateKey(second)
			require.NotNil(t, updated)
			require.Equal(t, []byte(second), updated.StartKey)
		})
	}
}

func TestInvalidateRewrittenRestoreSplitRegions(t *testing.T) {
	for _, tc := range []struct {
		name         string
		sourceAPI    kvrpcpb.APIVersion
		sourcePrefix []byte
		targetV2     bool
	}{
		{name: "V1ToV1", sourceAPI: kvrpcpb.APIVersion_V1},
		{name: "V1ToV2", sourceAPI: kvrpcpb.APIVersion_V1, targetV2: true},
		{name: "V2ToDifferentV2", sourceAPI: kvrpcpb.APIVersion_V2, sourcePrefix: []byte{'x', 0, 0, 35}, targetV2: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
			require.NoError(t, err)
			defer client.Close()
			defer pdClient.Close()

			codecPD := tikv.NewCodecPDClient(tikv.ModeTxn, pdClient)
			if tc.targetV2 {
				codecPD, err = tikv.NewCodecPDClientWithKeyspace(tikv.ModeTxn, splitRegionTestPD{pdClient}, "restore")
				require.NoError(t, err)
			}
			targetCodec := codecPD.GetCodec()

			oldTable, newTable := &model.TableInfo{ID: 100}, &model.TableInfo{ID: 200}
			row := func(tableID int64, handle kv.IntHandle) []byte {
				return tablecodec.EncodeRowKeyWithHandle(tableID, handle)
			}
			leftKey := row(oldTable.ID, 2)
			parentStart := row(newTable.ID, 1)
			splitKey := row(newTable.ID, 2)
			rightKey := row(newTable.ID, 3)
			sourceKey := func(handle kv.IntHandle) []byte {
				return append(append([]byte(nil), tc.sourcePrefix...), row(oldTable.ID, handle)...)
			}
			file := &backuppb.File{
				Name: "1_1_1_100_1_write.sst", Cf: "write", TotalKvs: 1, TotalBytes: 1,
				StartKey: sourceKey(1), EndKey: sourceKey(2),
			}
			source := &metautil.Table{
				Info:             oldTable,
				FilesOfPhysicals: map[int64][]*backuppb.File{oldTable.ID: {file}},
			}
			rules := restoreutils.GetRewriteRules(newTable, oldTable, 0, true)
			// Use the same source-key and target-codec inputs as the restore task.
			rules.OldKeyspace, _, err = tikv.DecodeKey(getAnyFileKeyFromTables([]*metautil.Table{source}), tc.sourceAPI)
			require.NoError(t, err)
			rules.NewKeyspace = targetCodec.GetKeyspace()
			if tc.sourceAPI == kvrpcpb.APIVersion_V2 {
				require.NotEqual(t, rules.OldKeyspace, rules.NewKeyspace)
			}
			for _, rule := range rules.Data {
				rule.OldKeyPrefix = append(append([]byte(nil), rules.OldKeyspace...), rule.OldKeyPrefix...)
				rule.NewKeyPrefix = targetCodec.EncodeKey(rule.NewKeyPrefix)
			}
			splitKeys, _, err := snapclient.SortAndValidateFileRanges([]*restoreutils.CreatedTable{{
				Table: newTable, OldTable: source, RewriteRule: rules,
			}}, nil, 1, 1, false)
			require.NoError(t, err)
			require.Equal(t, [][]byte{targetCodec.EncodeKey(splitKey)}, splitKeys)

			// The [w,y) interval contains a logical key beginning with the V2 txn prefix.
			probeStart := []byte("w")
			_, regions, _ := testutils.BootstrapWithMultiRegions(cluster,
				targetCodec.EncodeKey(parentStart), targetCodec.EncodeKey(rightKey),
				targetCodec.EncodeKey(probeStart), targetCodec.EncodeKey([]byte("y")),
			)
			cache := tikv.NewRegionCache(codecPD)
			defer cache.Close()
			bo := tikv.NewBackoffer(ctx, 1000)
			left, err := cache.LocateKey(bo, leftKey)
			require.NoError(t, err)
			parent, err := cache.LocateKey(bo, splitKey)
			require.NoError(t, err)
			right, err := cache.LocateKey(bo, rightKey)
			require.NoError(t, err)
			require.Equal(t, parentStart, parent.StartKey)
			require.Equal(t, rightKey, parent.EndKey)

			newRegion, newPeer := cluster.AllocID(), cluster.AllocID()
			cluster.Split(regions[1], newRegion, splitKeys[0], []uint64{newPeer}, newPeer)
			invalidate := newSplitRegionInvalidator(splitRegionTestStorage{cache: cache, codec: targetCodec})
			if tc.targetV2 {
				_, err := cache.LocateKey(bo, probeStart)
				require.NoError(t, err)
				// A second keyspace prefix leaves the inner prefix after DecodeKey.
				// This fixture places the resulting lookup inside [w,y).
				inner := splitKeys[0]
				require.NotNil(t, cache.TryLocateKey(inner))
				invalidate(ctx, [][]byte{targetCodec.EncodeKey(inner)})
				require.Nil(t, cache.TryLocateKey(inner))
				require.Equal(t, parent, cache.TryLocateKey(splitKey))
			}

			invalidate(ctx, splitKeys)
			require.Nil(t, cache.TryLocateKey(splitKey))
			require.Equal(t, left, cache.TryLocateKey(leftKey))
			require.Equal(t, right, cache.TryLocateKey(rightKey))

			reloaded, err := cache.LocateKey(bo, splitKey)
			require.NoError(t, err)
			require.Equal(t, newRegion, reloaded.Region.GetID())
			require.Equal(t, splitKey, reloaded.StartKey)
		})
	}
}
