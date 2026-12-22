// Copyright 2025 PingCAP, Inc.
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

package serverinfo

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"path"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/ddl/util"
	"github.com/pingcap/tidb/pkg/keyspace"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/testkit/testsetup"
	util2 "github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/etcd"
	"github.com/pingcap/tidb/pkg/util/versioninfo"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/tests/v3/integration"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	testsetup.SetupForCommonTest()
	opts := []goleak.Option{
		goleak.IgnoreTopFunction("github.com/golang/glog.(*fileSink).flushDaemon"),
		goleak.IgnoreTopFunction("github.com/bazelbuild/rules_go/go/tools/bzltestutil.RegisterTimeoutHandler.func1"),
		goleak.IgnoreTopFunction("github.com/lestrrat-go/httprc.runFetchWorker"),
		goleak.IgnoreTopFunction("go.etcd.io/etcd/client/pkg/v3/logutil.(*MergeLogger).outputLoop"),
		goleak.IgnoreTopFunction("go.opencensus.io/stats/view.(*worker).start"),
	}
	goleak.VerifyTestMain(m, opts...)
}

func TestTopology(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("integration.NewClusterV3 will create file contains a colon which is not allowed on Windows")
	}
	integration.BeforeTestExternal(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	currentID := "test"

	cluster := integration.NewClusterV3(t, &integration.ClusterConfig{Size: 1})
	defer cluster.Terminate(t)

	client := cluster.RandClient()

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/domain/serverinfo/mockServerInfo", "return(true)"))
	defer func() {
		err := failpoint.Disable("github.com/pingcap/tidb/pkg/domain/serverinfo/mockServerInfo")
		require.NoError(t, err)
	}()

	info := NewSyncer(currentID, func() uint64 { return 1 }, client, nil)

	err := info.NewTopologySessionAndStoreServerInfo(ctx)
	require.NoError(t, err)

	topology, err := info.getTopologyFromEtcd(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(1282967700), topology.StartTimestamp)

	v, ok := topology.Labels["foo"]
	require.True(t, ok)
	require.Equal(t, "bar", v)
	selfInfo := info.GetLocalServerInfo()
	require.True(t, selfInfo.SchemaReadOnly)
	require.True(t, selfInfo.StorageClassInterval)
	require.Equal(t, selfInfo.ToTopologyInfo(), *topology)

	nonTTLKey := fmt.Sprintf("%s/%s:%v/info", TopologyInformationPath, selfInfo.IP, selfInfo.Port)
	ttlKey := fmt.Sprintf("%s/%s:%v/ttl", TopologyInformationPath, selfInfo.IP, selfInfo.Port)

	err = etcd.DeleteKeyFromEtcd(nonTTLKey, client, util2.NewSessionDefaultRetryCnt, time.Second)
	require.NoError(t, err)

	// Refresh and re-test if the key exists
	err = info.RestartTopology(ctx)
	require.NoError(t, err)

	topology, err = info.getTopologyFromEtcd(ctx)
	require.NoError(t, err)

	s, err := os.Executable()
	require.NoError(t, err)

	dir := path.Dir(s)
	require.Equal(t, dir, topology.DeployPath)
	require.Equal(t, int64(1282967700), topology.StartTimestamp)
	require.Equal(t, info.GetLocalServerInfo().ToTopologyInfo(), *topology)

	// check ttl key
	ttlExists, err := info.ttlKeyExists(ctx)
	require.NoError(t, err)
	require.True(t, ttlExists)

	err = etcd.DeleteKeyFromEtcd(ttlKey, client, util2.NewSessionDefaultRetryCnt, time.Second)
	require.NoError(t, err)

	err = info.updateTopologyAliveness(ctx)
	require.NoError(t, err)

	ttlExists, err = info.ttlKeyExists(ctx)
	require.NoError(t, err)
	require.True(t, ttlExists)
}

func TestBuildStatusEndpointClaim(t *testing.T) {
	// Verify endpoint normalization, claim-key encoding, and cases that should not create a claim.
	tests := []struct {
		name             string
		host             string
		statusPort       uint
		reportStatus     bool
		assumedKeyspace  string
		expectedEndpoint string
	}{
		{name: "IPv4", host: " 127.0.0.1 ", statusPort: 10080, reportStatus: true, expectedEndpoint: "127.0.0.1:10080"},
		{name: "expanded IPv6", host: "2001:0db8:0000:0000:0000:0000:0000:0001", statusPort: 10080, reportStatus: true, expectedEndpoint: "[2001:db8::1]:10080"},
		{name: "compressed IPv6", host: "2001:db8::1", statusPort: 10080, reportStatus: true, expectedEndpoint: "[2001:db8::1]:10080"},
		{name: "DNS case and root dot", host: "DB.Example.COM.", statusPort: 10080, reportStatus: true, expectedEndpoint: "db.example.com:10080"},
		{name: "different DNS name", host: "db-b.example.com", statusPort: 10080, reportStatus: true, expectedEndpoint: "db-b.example.com:10080"},
		{name: "different port", host: "db.example.com", statusPort: 10081, reportStatus: true, expectedEndpoint: "db.example.com:10081"},
		{name: "special hostname text", host: "db/name", statusPort: 10080, reportStatus: true, expectedEndpoint: "db/name:10080"},
		{name: "status reporting disabled", host: "127.0.0.1", statusPort: 10080},
		{name: "assumed keyspace", host: "127.0.0.1", statusPort: 10080, reportStatus: true, assumedKeyspace: "ks1"},
		{name: "empty host", statusPort: 10080, reportStatus: true},
		{name: "zero status port uses production default", host: "127.0.0.1", reportStatus: true, expectedEndpoint: "127.0.0.1:10080"},
	}

	keys := make(map[string]string)
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			info := &ServerInfo{StaticInfo: StaticInfo{
				ID:              "server",
				IP:              test.host,
				StatusPort:      test.statusPort,
				AssumedKeyspace: test.assumedKeyspace,
			}}
			endpoint, key := buildStatusEndpointClaim(info, test.reportStatus)
			if test.expectedEndpoint == "" {
				require.Empty(t, endpoint)
				require.Empty(t, key)
				return
			}

			require.Equal(t, test.expectedEndpoint, endpoint)
			require.Equal(t, claimTestKey(test.expectedEndpoint), key)
			segment := strings.TrimPrefix(key, "/tidb/server/status_addr/")
			require.NotEmpty(t, segment)
			require.NotContains(t, segment, "/")
			require.Equal(t, 4, strings.Count(key, "/"))
			keys[test.name] = key
		})
	}

	require.Equal(t, keys["expanded IPv6"], keys["compressed IPv6"])
	require.NotEqual(t, keys["DNS case and root dot"], keys["different DNS name"])
	require.NotEqual(t, keys["DNS case and root dot"], keys["different port"])
}

func TestStatusEndpointClaim(t *testing.T) {
	// Verify claim ownership remains safe across conflicts, restarts, cleanup, namespaces, and failures.
	if runtime.GOOS == "windows" {
		t.Skip("integration.NewClusterV3 will create file contains a colon which is not allowed on Windows")
	}
	integration.BeforeTestExternal(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cluster := integration.NewClusterV3(t, &integration.ClusterConfig{Size: 1})
	defer cluster.Terminate(t)
	client := cluster.RandClient()

	bak := config.GetGlobalConfig()
	t.Cleanup(func() {
		config.StoreGlobalConfig(bak)
	})
	t.Run("different ID conflict is warning-only", func(t *testing.T) {
		first, firstRecorder := startClaimTestSyncer(
			ctx, t, client, "server-r", "127.0.0.1", 4000, 10080, true,
		)
		second, secondRecorder := startClaimTestSyncer(
			ctx, t, client, "server-o", "127.0.0.1", 4001, 10080, true,
		)

		claimKey := claimTestKey("127.0.0.1:10080")
		value, lease := requireEtcdKV(ctx, t, client, claimKey)
		require.Equal(t, "server-r", value)
		require.Equal(t, first.session.Lease(), lease)
		requireServerInfoKey(ctx, t, client, first.serverInfoPath)
		requireServerInfoKey(ctx, t, client, second.serverInfoPath)

		firstRecorder.requireSingle(t, statusEndpointClaimAcquired)
		secondResult := secondRecorder.requireSingle(t, statusEndpointClaimConflict)
		require.Equal(t, "127.0.0.1:10080", secondResult.endpoint)
		require.Equal(t, claimKey, secondResult.claimKey)
		require.Equal(t, "server-o", secondResult.localID)
		require.Equal(t, "server-r", secondResult.existingID)
		require.Equal(t, first.session.Lease(), secondResult.existingLease)
	})

	t.Run("different endpoints acquire independent claims", func(t *testing.T) {
		first, firstRecorder := startClaimTestSyncer(
			ctx, t, client, "different-endpoint-a", "127.0.0.2", 4010, 10081, true,
		)
		second, secondRecorder := startClaimTestSyncer(
			ctx, t, client, "different-endpoint-b", "127.0.0.2", 4011, 10082, true,
		)
		firstRecorder.requireSingle(t, statusEndpointClaimAcquired)
		secondRecorder.requireSingle(t, statusEndpointClaimAcquired)

		value, lease := requireEtcdKV(ctx, t, client, claimTestKey("127.0.0.2:10081"))
		require.Equal(t, "different-endpoint-a", value)
		require.Equal(t, first.session.Lease(), lease)
		value, lease = requireEtcdKV(ctx, t, client, claimTestKey("127.0.0.2:10082"))
		require.Equal(t, "different-endpoint-b", value)
		require.Equal(t, second.session.Lease(), lease)
	})

	t.Run("concurrent registrations choose one claim holder", func(t *testing.T) {
		first, firstRecorder := newClaimTestSyncer(
			t, client, "concurrent-a", "127.0.0.3", 4020, 10083, true,
		)
		second, secondRecorder := newClaimTestSyncer(
			t, client, "concurrent-b", "127.0.0.3", 4021, 10083, true,
		)

		start := make(chan struct{})
		errCh := make(chan error, 2)
		go func() {
			<-start
			errCh <- first.NewSessionAndStoreServerInfo(ctx)
		}()
		go func() {
			<-start
			errCh <- second.NewSessionAndStoreServerInfo(ctx)
		}()
		close(start)
		require.NoError(t, <-errCh)
		require.NoError(t, <-errCh)

		firstResult := firstRecorder.single(t)
		secondResult := secondRecorder.single(t)
		states := []endpointClaimState{firstResult.state, secondResult.state}
		require.ElementsMatch(t,
			[]endpointClaimState{statusEndpointClaimAcquired, statusEndpointClaimConflict},
			states,
		)

		claimKey := claimTestKey("127.0.0.3:10083")
		value, lease := requireEtcdKV(ctx, t, client, claimKey)
		switch value {
		case "concurrent-a":
			require.Equal(t, first.session.Lease(), lease)
			require.Equal(t, "concurrent-b", secondResult.localID)
			require.Equal(t, "concurrent-a", secondResult.existingID)
		case "concurrent-b":
			require.Equal(t, second.session.Lease(), lease)
			require.Equal(t, "concurrent-a", firstResult.localID)
			require.Equal(t, "concurrent-b", firstResult.existingID)
		default:
			require.Failf(t, "unexpected claim holder", "value: %s", value)
		}
		requireServerInfoKey(ctx, t, client, first.serverInfoPath)
		requireServerInfoKey(ctx, t, client, second.serverInfoPath)
	})

	t.Run("same ID restart reattaches the claim to the new lease", func(t *testing.T) {
		syncer, recorder := startClaimTestSyncer(
			ctx, t, client, "restart-same-id", "127.0.0.4", 4030, 10084, true,
		)
		oldSession := syncer.session
		oldLease := oldSession.Lease()
		defer oldSession.Orphan()

		require.NoError(t, syncer.Restart(ctx))
		newSession := syncer.session
		require.NotEqual(t, oldLease, newSession.Lease())

		value, lease := requireEtcdKV(ctx, t, client, syncer.endpointClaim.key)
		require.Equal(t, "restart-same-id", value)
		require.Equal(t, newSession.Lease(), lease)
		require.Len(t, recorder.results, 2)
		require.Equal(t, statusEndpointClaimAcquired, recorder.results[0].state)
		require.Equal(t, statusEndpointClaimAcquired, recorder.results[1].state)

		serverInfoValue, serverInfoLease := requireEtcdKV(ctx, t, client, syncer.serverInfoPath)
		require.NotEmpty(t, serverInfoValue)
		require.Equal(t, newSession.Lease(), serverInfoLease)
	})

	t.Run("reattach race reports the current claim without blind overwrite", func(t *testing.T) {
		startClaimTestSyncer(
			ctx, t, client, "reattach-race", "127.0.0.5", 4040, 10085, true,
		)

		faultClient, err := cluster.NewClientV3(0)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, faultClient.Close()) })
		faultKV := &claimFaultKV{
			KV:           faultClient.KV,
			beforeCommit: make(map[int]func()),
		}
		faultClient.KV = faultKV

		second, recorder := newClaimTestSyncer(
			t, faultClient, "reattach-race", "127.0.0.5", 4041, 10085, true,
		)
		newGeneration, err := client.Grant(ctx, util.SessionTTL)
		require.NoError(t, err)
		defer func() {
			_, revokeErr := client.Revoke(ctx, newGeneration.ID)
			require.NoError(t, revokeErr)
		}()
		faultKV.beforeCommit[2] = func() {
			_, putErr := client.Put(ctx, second.endpointClaim.key, "reattach-race",
				clientv3.WithLease(newGeneration.ID))
			require.NoError(t, putErr)
		}
		require.NoError(t, second.NewSessionAndStoreServerInfo(ctx))

		result := recorder.requireSingle(t, statusEndpointClaimCheckFailed)
		require.Equal(t, "reattach-race", result.localID)
		require.Equal(t, "reattach-race", result.existingID)
		require.Equal(t, newGeneration.ID, result.existingLease)
		require.ErrorContains(t, result.err, "claim changed while reattaching")
		value, lease := requireEtcdKV(ctx, t, client, second.endpointClaim.key)
		require.Equal(t, "reattach-race", value)
		require.Equal(t, newGeneration.ID, lease)
		require.Equal(t, 3, faultKV.transactionCount())
		requireServerInfoKey(ctx, t, client, second.serverInfoPath)
	})

	t.Run("graceful removal releases only the owner claim", func(t *testing.T) {
		holder, _ := startClaimTestSyncer(
			ctx, t, client, "graceful-holder", "127.0.0.6", 4050, 10086, true,
		)
		claimKey := holder.endpointClaim.key

		holder.RemoveServerInfo()
		requireEtcdKeyAbsent(ctx, t, client, claimKey)
		requireEtcdKeyAbsent(ctx, t, client, holder.serverInfoPath)

		replacement, recorder := startClaimTestSyncer(
			ctx, t, client, "graceful-replacement", "127.0.0.6", 4051, 10086, true,
		)
		recorder.requireSingle(t, statusEndpointClaimAcquired)
		value, lease := requireEtcdKV(ctx, t, client, claimKey)
		require.Equal(t, "graceful-replacement", value)
		require.Equal(t, replacement.session.Lease(), lease)
	})

	t.Run("loser removal leaves the winner claim", func(t *testing.T) {
		holder, _ := startClaimTestSyncer(
			ctx, t, client, "loser-cleanup-holder", "127.0.0.7", 4060, 10087, true,
		)
		loser, recorder := startClaimTestSyncer(
			ctx, t, client, "loser-cleanup-loser", "127.0.0.7", 4061, 10087, true,
		)
		recorder.requireSingle(t, statusEndpointClaimConflict)

		loser.RemoveServerInfo()
		value, lease := requireEtcdKV(ctx, t, client, holder.endpointClaim.key)
		require.Equal(t, "loser-cleanup-holder", value)
		require.Equal(t, holder.session.Lease(), lease)
		requireEtcdKeyAbsent(ctx, t, client, loser.serverInfoPath)
	})

	t.Run("old same-ID generation cannot remove the new claim", func(t *testing.T) {
		syncer, _ := startClaimTestSyncer(
			ctx, t, client, "same-id-cleanup", "127.0.0.8", 4070, 10088, true,
		)
		oldSession := syncer.session
		oldLease := oldSession.Lease()
		defer oldSession.Orphan()

		require.NoError(t, syncer.Restart(ctx))
		newSession := syncer.session
		require.NotEqual(t, oldLease, newSession.Lease())

		require.NoError(t, syncer.endpointClaim.remove(ctx, oldLease))
		value, lease := requireEtcdKV(ctx, t, client, syncer.endpointClaim.key)
		require.Equal(t, "same-id-cleanup", value)
		require.Equal(t, newSession.Lease(), lease)
	})

	t.Run("lease revoke removes the claim and server info together", func(t *testing.T) {
		syncer, _ := startClaimTestSyncer(
			ctx, t, client, "lease-revoke", "127.0.0.9", 4080, 10089, true,
		)

		lease := syncer.session.Lease()
		ttl, err := client.TimeToLive(ctx, lease)
		require.NoError(t, err)
		require.Equal(t, int64(util.SessionTTL), ttl.GrantedTTL)
		_, err = client.Revoke(ctx, lease)
		require.NoError(t, err)

		require.Eventually(t, func() bool {
			claimResp, claimErr := client.Get(ctx, syncer.endpointClaim.key)
			infoResp, infoErr := client.Get(ctx, syncer.serverInfoPath)
			return claimErr == nil && infoErr == nil && len(claimResp.Kvs) == 0 && len(infoResp.Kvs) == 0
		}, 5*time.Second, 20*time.Millisecond)
	})

	t.Run("namespaced primary clients claim independently", func(t *testing.T) {
		firstClient, err := cluster.NewClientV3(0)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, firstClient.Close()) })
		secondClient, err := cluster.NewClientV3(0)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, secondClient.Close()) })
		etcd.SetEtcdCliByNamespace(firstClient, "keyspace-a/")
		etcd.SetEtcdCliByNamespace(secondClient, "keyspace-b/")

		first, firstRecorder := startClaimTestSyncer(
			ctx, t, firstClient, "namespaced-a", "127.0.0.10", 4090, 10090, true,
		)
		second, secondRecorder := startClaimTestSyncer(
			ctx, t, secondClient, "namespaced-b", "127.0.0.10", 4091, 10090, true,
		)

		firstRecorder.requireSingle(t, statusEndpointClaimAcquired)
		secondRecorder.requireSingle(t, statusEndpointClaimAcquired)
		value, lease := requireEtcdKV(ctx, t, firstClient, first.endpointClaim.key)
		require.Equal(t, "namespaced-a", value)
		require.Equal(t, first.session.Lease(), lease)
		value, lease = requireEtcdKV(ctx, t, secondClient, second.endpointClaim.key)
		require.Equal(t, "namespaced-b", value)
		require.Equal(t, second.session.Lease(), lease)
	})

	t.Run("CrossKS registration stores server info without a claim", func(t *testing.T) {
		crossClient, err := cluster.NewClientV3(0)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, crossClient.Close()) })
		etcd.SetEtcdCliByNamespace(crossClient, "cross-keyspace/")

		setClaimTestConfig("127.0.0.11", 4100, 10091, true)
		syncer := NewCrossKSSyncer("cross-virtual", func() uint64 { return 100 }, crossClient, nil, "target-ks")
		recorder := &claimRecorder{}
		syncer.endpointClaim.report = recorder.record
		t.Cleanup(func() { orphanSyncerSession(syncer) })
		require.NoError(t, syncer.NewSessionAndStoreServerInfo(ctx))

		require.True(t, syncer.info.Load().IsAssumed())
		require.Empty(t, syncer.endpointClaim.endpoint)
		require.Empty(t, syncer.endpointClaim.key)
		recorder.requireSingle(t, statusEndpointClaimSkipped)
		requireServerInfoKey(ctx, t, crossClient, syncer.serverInfoPath)
		resp, err := crossClient.Get(ctx, serverStatusAddressPath, clientv3.WithPrefix())
		require.NoError(t, err)
		require.Empty(t, resp.Kvs)
	})

	t.Run("explicitly disabled claim keeps server registration", func(t *testing.T) {
		syncer, recorder := startClaimTestSyncer(
			ctx, t, client, "claim-disabled", "127.0.0.20", 4200, 10100, true,
			WithoutStatusEndpointClaim(),
		)

		require.Empty(t, syncer.endpointClaim.endpoint)
		require.Empty(t, syncer.endpointClaim.key)
		recorder.requireSingle(t, statusEndpointClaimSkipped)
		requireServerInfoKey(ctx, t, client, syncer.serverInfoPath)
		requireEtcdKeyAbsent(ctx, t, client, claimTestKey("127.0.0.20:10100"))

		oldSession := syncer.session
		oldLease := oldSession.Lease()
		defer oldSession.Orphan()
		require.NoError(t, syncer.Restart(ctx))
		require.NotEqual(t, oldLease, syncer.session.Lease())
		require.Len(t, recorder.results, 2)
		require.Equal(t, statusEndpointClaimSkipped, recorder.results[1].state)
		_, serverInfoLease := requireEtcdKV(ctx, t, client, syncer.serverInfoPath)
		require.Equal(t, syncer.session.Lease(), serverInfoLease)
		requireEtcdKeyAbsent(ctx, t, client, claimTestKey("127.0.0.20:10100"))
	})

	t.Run("status services without a claim keep registration", func(t *testing.T) {
		tests := []struct {
			name         string
			host         string
			statusPort   uint
			reportStatus bool
			sqlPort      uint
		}{
			{name: "report status disabled", host: "127.0.0.12", statusPort: 10092, reportStatus: false, sqlPort: 4110},
			{name: "empty advertised host", statusPort: 10093, reportStatus: true, sqlPort: 4111},
		}
		for i, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				id := fmt.Sprintf("skip-claim-%d", i)
				syncer, recorder := startClaimTestSyncer(
					ctx, t, client, id, test.host, test.sqlPort, test.statusPort, test.reportStatus,
				)

				require.Empty(t, syncer.endpointClaim.key)
				recorder.requireSingle(t, statusEndpointClaimSkipped)
				requireServerInfoKey(ctx, t, client, syncer.serverInfoPath)
			})
		}
	})

	t.Run("zero status port claims the production default endpoint", func(t *testing.T) {
		syncer, recorder := startClaimTestSyncer(
			ctx, t, client, "zero-status-port", "127.0.0.13", 4112, 0, true,
		)

		claimKey := claimTestKey("127.0.0.13:10080")
		result := recorder.requireSingle(t, statusEndpointClaimAcquired)
		require.Equal(t, "127.0.0.13:10080", result.endpoint)
		require.Equal(t, claimKey, result.claimKey)
		value, lease := requireEtcdKV(ctx, t, client, claimKey)
		require.Equal(t, "zero-status-port", value)
		require.Equal(t, syncer.session.Lease(), lease)
		require.Equal(t, uint(0), syncer.GetLocalServerInfo().StatusPort)
		requireServerInfoKey(ctx, t, client, syncer.serverInfoPath)
	})

	t.Run("nil etcd client returns before the claim attempt", func(t *testing.T) {
		syncer, recorder := newClaimTestSyncer(
			t, nil, "nil-etcd-client", "127.0.0.14", 4120, 10094, true,
		)

		require.NoError(t, syncer.NewSessionAndStoreServerInfo(ctx))
		require.Empty(t, recorder.results)
		require.Nil(t, syncer.session)
	})

	t.Run("claim check error does not block server info registration", func(t *testing.T) {
		faultClient, err := cluster.NewClientV3(0)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, faultClient.Close()) })
		faultClient.KV = &claimFaultKV{
			KV:        faultClient.KV,
			txnFaults: []claimTxnFault{claimTxnFailBeforeCommit},
		}

		syncer, recorder := newClaimTestSyncer(
			t, faultClient, "claim-check-error", "127.0.0.15", 4130, 10095, true,
		)
		require.NoError(t, syncer.NewSessionAndStoreServerInfo(ctx))

		result := recorder.requireSingle(t, statusEndpointClaimCheckFailed)
		require.ErrorIs(t, result.err, errClaimTxnFault)
		requireEtcdKeyAbsent(ctx, t, client, syncer.endpointClaim.key)
		requireServerInfoKey(ctx, t, client, syncer.serverInfoPath)
	})

	t.Run("unknown claim outcome is cleaned after server info failure", func(t *testing.T) {
		faultClient, err := cluster.NewClientV3(0)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, faultClient.Close()) })
		storeErr := errors.New("injected server info put failure")
		faultKV := &claimFaultKV{
			KV:        faultClient.KV,
			txnFaults: []claimTxnFault{claimTxnFailAfterCommit},
			putErr:    storeErr,
		}
		faultClient.KV = faultKV

		syncer, recorder := newClaimTestSyncer(
			t, faultClient, "unknown-outcome", "127.0.0.16", 4140, 10096, true,
		)
		faultKV.failPutKey = syncer.serverInfoPath

		err = syncer.NewSessionAndStoreServerInfo(ctx)
		require.ErrorIs(t, err, storeErr)
		result := recorder.requireSingle(t, statusEndpointClaimCheckFailed)
		require.ErrorIs(t, result.err, errClaimTxnFault)
		requireSessionDone(t, syncer)
		require.Eventually(t, func() bool {
			resp, getErr := client.Get(ctx, syncer.endpointClaim.key)
			return getErr == nil && len(resp.Kvs) == 0
		}, 5*time.Second, 20*time.Millisecond)
		requireEtcdKeyAbsent(ctx, t, client, syncer.serverInfoPath)

		replacement, replacementRecorder := startClaimTestSyncer(
			ctx, t, client, "unknown-outcome-replacement", "127.0.0.16", 4141, 10096, true,
		)
		replacementRecorder.requireSingle(t, statusEndpointClaimAcquired)
		value, lease := requireEtcdKV(ctx, t, client, replacement.endpointClaim.key)
		require.Equal(t, "unknown-outcome-replacement", value)
		require.Equal(t, replacement.session.Lease(), lease)
	})

	t.Run("failed conflict registration cannot remove the winner claim", func(t *testing.T) {
		holder, _ := startClaimTestSyncer(
			ctx, t, client, "failed-conflict-holder", "127.0.0.17", 4150, 10097, true,
		)

		faultClient, err := cluster.NewClientV3(0)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, faultClient.Close()) })
		storeErr := errors.New("injected conflict server info put failure")
		faultKV := &claimFaultKV{KV: faultClient.KV, putErr: storeErr}
		faultClient.KV = faultKV

		loser, recorder := newClaimTestSyncer(
			t, faultClient, "failed-conflict-loser", "127.0.0.17", 4151, 10097, true,
		)
		faultKV.failPutKey = loser.serverInfoPath

		err = loser.NewSessionAndStoreServerInfo(ctx)
		require.ErrorIs(t, err, storeErr)
		recorder.requireSingle(t, statusEndpointClaimConflict)
		requireSessionDone(t, loser)
		value, lease := requireEtcdKV(ctx, t, client, holder.endpointClaim.key)
		require.Equal(t, "failed-conflict-holder", value)
		require.Equal(t, holder.session.Lease(), lease)
		requireEtcdKeyAbsent(ctx, t, client, loser.serverInfoPath)
	})

	t.Run("failed registration cleanup remains bounded when etcd operations fail", func(t *testing.T) {
		faultClient, err := cluster.NewClientV3(0)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, faultClient.Close()) })
		storeErr := errors.New("injected bounded cleanup store failure")
		cleanupErr := errors.New("injected cleanup failure")
		faultKV := &claimFaultKV{
			KV: faultClient.KV,
			txnFaults: []claimTxnFault{
				claimTxnNoFault,
				claimTxnWaitForContext,
			},
			putErr: storeErr,
		}
		faultClient.KV = faultKV
		faultLease := &claimFaultLease{
			Lease:     faultClient.Lease,
			revokeErr: cleanupErr,
		}
		faultClient.Lease = faultLease

		syncer, recorder := newClaimTestSyncer(
			t, faultClient, "bounded-cleanup", "127.0.0.18", 4160, 10098, true,
		)
		faultKV.failPutKey = syncer.serverInfoPath

		start := time.Now()
		err = syncer.NewSessionAndStoreServerInfo(ctx)
		elapsed := time.Since(start)
		require.ErrorIs(t, err, storeErr)
		require.GreaterOrEqual(t, elapsed, 900*time.Millisecond)
		require.Less(t, elapsed, 10*time.Second)
		require.Equal(t, 2, faultKV.transactionCount())
		recorder.requireSingle(t, statusEndpointClaimAcquired)
		requireSessionDone(t, syncer)
		revokeCalls := faultLease.revokeCallsSnapshot()
		require.Len(t, revokeCalls, 1)
		require.True(t, revokeCalls[0].hasDeadline)
		require.GreaterOrEqual(t, revokeCalls[0].deadline.Sub(start), 900*time.Millisecond)
		require.Less(t, revokeCalls[0].deadline.Sub(start), 10*time.Second)

		value, lease := requireEtcdKV(ctx, t, client, syncer.endpointClaim.key)
		require.Equal(t, "bounded-cleanup", value)
		require.Equal(t, syncer.session.Lease(), lease)
		requireEtcdKeyAbsent(ctx, t, client, syncer.serverInfoPath)

		_, err = client.Revoke(ctx, lease)
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			resp, getErr := client.Get(ctx, syncer.endpointClaim.key)
			return getErr == nil && len(resp.Kvs) == 0
		}, 5*time.Second, 20*time.Millisecond)
	})

	t.Run("parent cancellation produces no misleading claim warning", func(t *testing.T) {
		faultClient, err := cluster.NewClientV3(0)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, faultClient.Close()) })
		started := make(chan struct{})
		faultClient.KV = &claimFaultKV{
			KV:        faultClient.KV,
			txnFaults: []claimTxnFault{claimTxnWaitForContext},
			started:   started,
		}

		syncer, recorder := newClaimTestSyncer(
			t, faultClient, "parent-cancel", "127.0.0.19", 4170, 10099, true,
		)
		cancelCtx, cancelClaim := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() {
			errCh <- syncer.NewSessionAndStoreServerInfo(cancelCtx)
		}()
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			require.FailNow(t, "claim transaction did not start")
		}
		cancelClaim()
		err = <-errCh

		require.ErrorIs(t, err, context.Canceled)
		require.Empty(t, recorder.results)
		requireSessionDone(t, syncer)
		requireEtcdKeyAbsent(ctx, t, client, syncer.endpointClaim.key)
		requireEtcdKeyAbsent(ctx, t, client, syncer.serverInfoPath)
	})

	t.Run("server info sync loop observes shutdown before restart", func(t *testing.T) {
		exitCh := make(chan struct{})
		require.False(t, isExitRequested(exitCh))
		close(exitCh)
		require.True(t, isExitRequested(exitCh))
	})

	t.Run("server info sync loop cancels an in-flight restart", func(t *testing.T) {
		faultClient, err := cluster.NewClientV3(0)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, faultClient.Close()) })
		loopCtx, cancelLoop := context.WithCancel(ctx)
		defer cancelLoop()
		syncer := NewCrossKSSyncer("restart-cancel", func() uint64 { return 0 }, faultClient, nil, "tenant")
		require.NoError(t, syncer.NewSessionAndStoreServerInfo(loopCtx))
		defer syncer.RevokeSession()
		syncer.session.Orphan()

		started, unblock := make(chan struct{}), make(chan struct{})
		faultClient.Lease = &blockingGrantLease{Lease: faultClient.Lease, started: started, unblock: unblock}
		exitCh, done := make(chan struct{}), make(chan struct{})
		stop := sync.OnceFunc(func() {
			close(exitCh)
			cancelLoop()
		})
		defer func() {
			stop()
			// Let a broken restart finish so a regression cannot leak the worker.
			close(unblock)
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Error("server info sync loop did not finish cleanup")
			}
		}()
		go func() {
			defer close(done)
			syncer.ServerInfoSyncLoop(loopCtx, nil, exitCh)
		}()
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatal("server info restart did not reach lease grant")
		}
		stop()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("shutdown did not cancel the in-flight server info restart")
		}
	})
}

type blockingGrantLease struct {
	clientv3.Lease
	started chan struct{}
	unblock <-chan struct{}
}

func (lease *blockingGrantLease) Grant(ctx context.Context, _ int64) (*clientv3.LeaseGrantResponse, error) {
	close(lease.started)
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-lease.unblock:
		return nil, context.Canceled
	}
}

type claimRecorder struct {
	results []statusEndpointClaimResult
}

func (r *claimRecorder) record(result statusEndpointClaimResult) {
	r.results = append(r.results, result)
}

func (r *claimRecorder) requireSingle(
	t *testing.T,
	state endpointClaimState,
) statusEndpointClaimResult {
	t.Helper()
	result := r.single(t)
	require.Equal(t, state, result.state)
	return result
}

func (r *claimRecorder) single(t *testing.T) statusEndpointClaimResult {
	t.Helper()
	require.Len(t, r.results, 1)
	return r.results[0]
}

func newClaimTestSyncer(
	t *testing.T,
	client *clientv3.Client,
	id, host string,
	sqlPort, statusPort uint,
	reportStatus bool,
	options ...SyncerOption,
) (*Syncer, *claimRecorder) {
	t.Helper()
	setClaimTestConfig(host, sqlPort, statusPort, reportStatus)
	syncer := NewSyncer(id, func() uint64 { return uint64(sqlPort) }, client, nil, options...)
	recorder := &claimRecorder{}
	syncer.endpointClaim.report = recorder.record
	t.Cleanup(func() { orphanSyncerSession(syncer) })
	return syncer, recorder
}

func startClaimTestSyncer(
	ctx context.Context,
	t *testing.T,
	client *clientv3.Client,
	id, host string,
	sqlPort, statusPort uint,
	reportStatus bool,
	options ...SyncerOption,
) (*Syncer, *claimRecorder) {
	t.Helper()
	syncer, recorder := newClaimTestSyncer(
		t, client, id, host, sqlPort, statusPort, reportStatus, options...,
	)
	require.NoError(t, syncer.NewSessionAndStoreServerInfo(ctx))
	return syncer, recorder
}

func claimTestKey(endpoint string) string {
	return "/tidb/server/status_addr/" + base64.RawURLEncoding.EncodeToString([]byte(endpoint))
}

func setClaimTestConfig(host string, sqlPort, statusPort uint, reportStatus bool) {
	config.UpdateGlobal(func(conf *config.Config) {
		conf.AdvertiseAddress = host
		conf.Port = sqlPort
		conf.Status.ReportStatus = reportStatus
		conf.Status.StatusPort = statusPort
	})
}

func requireEtcdKV(
	ctx context.Context,
	t *testing.T,
	client *clientv3.Client,
	key string,
) (string, clientv3.LeaseID) {
	t.Helper()
	resp, err := client.Get(ctx, key)
	require.NoError(t, err)
	require.Len(t, resp.Kvs, 1)
	return string(resp.Kvs[0].Value), clientv3.LeaseID(resp.Kvs[0].Lease)
}

func requireEtcdKeyAbsent(ctx context.Context, t *testing.T, client *clientv3.Client, key string) {
	t.Helper()
	resp, err := client.Get(ctx, key)
	require.NoError(t, err)
	require.Empty(t, resp.Kvs)
}

func requireServerInfoKey(ctx context.Context, t *testing.T, client *clientv3.Client, key string) {
	t.Helper()
	resp, err := client.Get(ctx, key)
	require.NoError(t, err)
	require.Len(t, resp.Kvs, 1)
}

func orphanSyncerSession(syncer *Syncer) {
	if syncer.session != nil {
		syncer.session.Orphan()
	}
}

func requireSessionDone(t *testing.T, syncer *Syncer) {
	t.Helper()
	select {
	case <-syncer.session.Done():
	default:
		require.Fail(t, "server info session is still running")
	}
}

type claimTxnFault int

const (
	claimTxnNoFault claimTxnFault = iota
	claimTxnFailBeforeCommit
	claimTxnFailAfterCommit
	claimTxnWaitForContext
)

var errClaimTxnFault = errors.New("injected status endpoint transaction failure")

type claimFaultKV struct {
	clientv3.KV

	mu           sync.Mutex
	txnFaults    []claimTxnFault
	txnCount     int
	beforeCommit map[int]func()
	failPutKey   string
	putErr       error
	started      chan struct{}
	startOnce    sync.Once
}

func (kv *claimFaultKV) Put(
	ctx context.Context,
	key, value string,
	opts ...clientv3.OpOption,
) (*clientv3.PutResponse, error) {
	if key == kv.failPutKey && kv.putErr != nil {
		return nil, kv.putErr
	}
	return kv.KV.Put(ctx, key, value, opts...)
}

func (kv *claimFaultKV) Txn(ctx context.Context) clientv3.Txn {
	kv.mu.Lock()
	kv.txnCount++
	txnNumber := kv.txnCount
	fault := claimTxnNoFault
	if len(kv.txnFaults) > 0 {
		fault = kv.txnFaults[0]
		kv.txnFaults = kv.txnFaults[1:]
	}
	beforeCommit := kv.beforeCommit[txnNumber]
	kv.mu.Unlock()
	return &claimFaultTxn{
		Txn:          kv.KV.Txn(ctx),
		ctx:          ctx,
		fault:        fault,
		beforeCommit: beforeCommit,
		signalStarted: func() {
			if kv.started != nil {
				kv.startOnce.Do(func() { close(kv.started) })
			}
		},
	}
}

func (kv *claimFaultKV) transactionCount() int {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	return kv.txnCount
}

type claimFaultTxn struct {
	clientv3.Txn

	ctx           context.Context
	fault         claimTxnFault
	beforeCommit  func()
	signalStarted func()
}

func (txn *claimFaultTxn) If(cmps ...clientv3.Cmp) clientv3.Txn {
	txn.Txn = txn.Txn.If(cmps...)
	return txn
}

func (txn *claimFaultTxn) Then(ops ...clientv3.Op) clientv3.Txn {
	txn.Txn = txn.Txn.Then(ops...)
	return txn
}

func (txn *claimFaultTxn) Else(ops ...clientv3.Op) clientv3.Txn {
	txn.Txn = txn.Txn.Else(ops...)
	return txn
}

func (txn *claimFaultTxn) Commit() (*clientv3.TxnResponse, error) {
	if txn.beforeCommit != nil {
		txn.beforeCommit()
	}
	switch txn.fault {
	case claimTxnFailBeforeCommit:
		return nil, errClaimTxnFault
	case claimTxnFailAfterCommit:
		resp, err := txn.Txn.Commit()
		if err != nil {
			return resp, err
		}
		return nil, errClaimTxnFault
	case claimTxnWaitForContext:
		txn.signalStarted()
		<-txn.ctx.Done()
		return nil, txn.ctx.Err()
	default:
		return txn.Txn.Commit()
	}
}

type claimFaultLease struct {
	clientv3.Lease

	mu          sync.Mutex
	revokeErr   error
	revokeCalls []claimRevokeCall
}

func (lease *claimFaultLease) Revoke(
	ctx context.Context,
	id clientv3.LeaseID,
) (*clientv3.LeaseRevokeResponse, error) {
	deadline, hasDeadline := ctx.Deadline()
	lease.mu.Lock()
	lease.revokeCalls = append(lease.revokeCalls, claimRevokeCall{
		deadline:    deadline,
		hasDeadline: hasDeadline,
	})
	revokeErr := lease.revokeErr
	lease.mu.Unlock()
	if revokeErr != nil {
		return nil, revokeErr
	}
	return lease.Lease.Revoke(ctx, id)
}

func (lease *claimFaultLease) revokeCallsSnapshot() []claimRevokeCall {
	lease.mu.Lock()
	defer lease.mu.Unlock()
	return append([]claimRevokeCall(nil), lease.revokeCalls...)
}

type claimRevokeCall struct {
	deadline    time.Time
	hasDeadline bool
}

func (s *Syncer) getTopologyFromEtcd(ctx context.Context) (*TopologyInfo, error) {
	info := s.GetLocalServerInfo()
	key := fmt.Sprintf("%s/%s:%v/info", TopologyInformationPath, info.IP, info.Port)
	resp, err := s.etcdCli.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	if len(resp.Kvs) == 0 {
		return nil, errors.New("not-exists")
	}
	if len(resp.Kvs) != 1 {
		return nil, errors.New("resp.Kvs error")
	}
	var ret TopologyInfo
	err = json.Unmarshal(resp.Kvs[0].Value, &ret)
	if err != nil {
		return nil, err
	}
	return &ret, nil
}

func (s *Syncer) ttlKeyExists(ctx context.Context) (bool, error) {
	info := s.GetLocalServerInfo()
	key := fmt.Sprintf("%s/%s:%v/ttl", TopologyInformationPath, info.IP, info.Port)
	resp, err := s.etcdCli.Get(ctx, key)
	if err != nil {
		return false, err
	}
	if len(resp.Kvs) >= 2 {
		return false, errors.New("too many arguments in resp.Kvs")
	}
	return len(resp.Kvs) == 1, nil
}

func TestCleanupStaleServerAndOwnerInfo(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("integration.NewClusterV3 will create file contains a colon which is not allowed on Windows")
	}
	integration.BeforeTestExternal(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cluster := integration.NewClusterV3(t, &integration.ClusterConfig{Size: 1})
	defer cluster.Terminate(t)

	client := cluster.RandClient()

	// Configure global config so that new Syncers get IP=1.1.1.1, Port=4000.
	bak := config.GetGlobalConfig()
	t.Cleanup(func() {
		config.StoreGlobalConfig(bak)
	})
	config.UpdateGlobal(func(conf *config.Config) {
		conf.AdvertiseAddress = "1.1.1.1"
		conf.Port = 4000
	})

	// --- Setup: write stale ServerInfo with same IP+Port but different UUID ---
	staleID := "stale-uuid-old"
	staleInfo := &ServerInfo{
		StaticInfo: StaticInfo{
			ID:             staleID,
			IP:             "1.1.1.1",
			Port:           4000,
			ServerIDGetter: func() uint64 { return 0 },
		},
	}
	staleInfoBuf, err := staleInfo.Marshal()
	require.NoError(t, err)
	staleInfoPath := serverInfoKeyPath(staleID)
	_, err = client.Put(ctx, staleInfoPath, string(staleInfoBuf))
	require.NoError(t, err)

	// --- Setup: write stale DDL owner election key with the stale UUID as value ---
	staleOwnerKey := util.DDLOwnerKey + "/12345"
	_, err = client.Put(ctx, staleOwnerKey, staleID)
	require.NoError(t, err)

	// --- Setup: write another node's ServerInfo with different IP (should NOT be deleted) ---
	otherID := "other-uuid"
	otherInfo := &ServerInfo{
		StaticInfo: StaticInfo{
			ID:             otherID,
			IP:             "2.2.2.2",
			Port:           4000,
			ServerIDGetter: func() uint64 { return 0 },
		},
	}
	otherInfoBuf, err := otherInfo.Marshal()
	require.NoError(t, err)
	otherInfoPath := serverInfoKeyPath(otherID)
	_, err = client.Put(ctx, otherInfoPath, string(otherInfoBuf))
	require.NoError(t, err)

	// --- Act: create a new Syncer with same IP+Port and call NewSessionAndStoreServerInfo ---
	newID := "new-uuid"
	syncer := NewSyncer(newID, func() uint64 { return 1 }, client, nil)
	// Verify the new Syncer has the same IP+Port as the stale entry.
	newInfo := syncer.GetLocalServerInfo()
	require.Equal(t, "1.1.1.1", newInfo.IP)
	require.Equal(t, uint(4000), newInfo.Port)
	err = syncer.NewSessionAndStoreServerInfo(ctx)
	require.NoError(t, err)

	// --- Assert: stale ServerInfo should be deleted ---
	resp, err := client.Get(ctx, staleInfoPath)
	require.NoError(t, err)
	require.Empty(t, resp.Kvs, "stale server info should have been deleted")

	// --- Assert: stale DDL owner key should be deleted ---
	resp, err = client.Get(ctx, staleOwnerKey)
	require.NoError(t, err)
	require.Empty(t, resp.Kvs, "stale DDL owner key should have been deleted")

	// --- Assert: other node's ServerInfo should still exist ---
	resp, err = client.Get(ctx, otherInfoPath)
	require.NoError(t, err)
	require.Len(t, resp.Kvs, 1, "other node's server info should not be deleted")

	// --- Assert: new ServerInfo should be registered ---
	newInfoPath := serverInfoKeyPath(newID)
	resp, err = client.Get(ctx, newInfoPath)
	require.NoError(t, err)
	require.Len(t, resp.Kvs, 1, "new server info should be registered")

	for _, assumedCaller := range []bool{true, false} {
		t.Run(fmt.Sprintf("assumed caller=%t", assumedCaller), func(t *testing.T) {
			scopedClient, err := cluster.NewClientV3(0)
			require.NoError(t, err)
			defer scopedClient.Close()
			etcd.SetEtcdCliByNamespace(scopedClient, t.Name()+"/")

			member := staleInfo.Clone()
			member.ID = "existing-member"
			if !assumedCaller {
				member.AssumedKeyspace = "target-ks"
			}
			memberBuf, err := member.Marshal()
			require.NoError(t, err)
			memberPath := serverInfoKeyPath(member.ID)
			_, err = scopedClient.Put(ctx, memberPath, string(memberBuf))
			require.NoError(t, err)
			ownerKey := util.DDLOwnerKey + "/existing-member"
			_, err = scopedClient.Put(ctx, ownerKey, member.ID)
			require.NoError(t, err)

			caller := NewSyncer("registering-member", func() uint64 { return 1 }, scopedClient, nil)
			if assumedCaller {
				caller = NewCrossKSSyncer("registering-member", func() uint64 { return 1 }, scopedClient, nil, "target-ks")
			}
			defer caller.RevokeSession()
			require.NoError(t, caller.NewSessionAndStoreServerInfo(ctx))

			// A cross-keyspace participant sharing an address is not evidence
			// of a native process restart, in either registration direction.
			requireServerInfoKey(ctx, t, scopedClient, memberPath)
			ownerID, _ := requireEtcdKV(ctx, t, scopedClient, ownerKey)
			require.Equal(t, member.ID, ownerID)
			requireServerInfoKey(ctx, t, scopedClient, caller.serverInfoPath)
		})
	}
}

func TestCrossKeyspaceSyncerPreservesServerStartTime(t *testing.T) {
	gauge := metrics.ServerInfo.WithLabelValues(mysql.TiDBReleaseVersion, versioninfo.TiDBGitHash)
	original := testutil.ToFloat64(gauge)
	t.Cleanup(func() { gauge.Set(original) })
	gauge.Set(0)
	primary := NewSyncer("primary", func() uint64 { return 1 }, nil, nil)
	require.Equal(t, float64(primary.GetLocalServerInfo().StartTimestamp), testutil.ToFloat64(gauge))

	// Model a process that has been running longer than the virtual runtime.
	earlier := float64(primary.GetLocalServerInfo().StartTimestamp - 60)
	gauge.Set(earlier)
	NewCrossKSSyncer("virtual", func() uint64 { return 0 }, nil, nil, "tenant")
	require.Equal(t, earlier, testutil.ToFloat64(gauge))
}

func TestAssumedServerInfoSyncer(t *testing.T) {
	if kerneltype.IsClassic() {
		t.Skip("only for nextgen kernel")
	}
	bak := config.GetGlobalConfig()
	t.Cleanup(func() {
		config.StoreGlobalConfig(bak)
	})
	config.UpdateGlobal(func(conf *config.Config) {
		conf.KeyspaceName = keyspace.System
	})

	// current ks
	syncer := NewSyncer("1", func() uint64 { return 1 }, nil, nil)
	info := syncer.GetLocalServerInfo()
	require.False(t, info.IsAssumed())
	require.Empty(t, info.AssumedKeyspace)
	require.EqualValues(t, keyspace.System, info.Keyspace)

	// cross ks
	syncer = NewCrossKSSyncer("1", func() uint64 { return 1 }, nil, nil, "ks1")
	info = syncer.GetLocalServerInfo()
	require.True(t, info.IsAssumed())
	require.Equal(t, "ks1", info.AssumedKeyspace)
	require.EqualValues(t, keyspace.System, info.Keyspace)

	var decoded ServerInfo
	require.NoError(t, json.Unmarshal([]byte(info.String()), &decoded))
	require.Equal(t, info.ID, decoded.ID)
	require.Equal(t, info.Keyspace, decoded.Keyspace)
	require.Equal(t, info.AssumedKeyspace, decoded.AssumedKeyspace)
	require.Equal(t, uint64(1), decoded.JSONServerID)
}

func TestCanServeTiDBRPC(t *testing.T) {
	var info StaticInfo
	require.False(t, info.IsDisableRPC())

	info.DisableRPC = false
	require.False(t, info.IsDisableRPC())

	info.DisableRPC = true
	require.True(t, info.IsDisableRPC())

	syncer := NewSyncer("br", func() uint64 { return 1 }, nil, nil, WithDisableRPC())
	require.True(t, syncer.GetLocalServerInfo().IsDisableRPC())
	plain := NewSyncer("tidb", func() uint64 { return 1 }, nil, nil)
	require.False(t, plain.GetLocalServerInfo().IsDisableRPC())
}

func TestServerInfoLeaseValidityAndCallbacks(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("integration.NewClusterV3 will create file contains a colon which is not allowed on Windows")
	}
	integration.BeforeTestExternal(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cluster := integration.NewClusterV3(t, &integration.ClusterConfig{Size: 1})
	defer cluster.Terminate(t)
	client := cluster.RandClient()

	syncer := NewCrossKSSyncer("lease-validity-node", func() uint64 { return 1 }, client, nil, "tenant")
	// Before registration, etcd-backed membership is fail-closed.
	require.False(t, syncer.IsLeaseValid(time.Now()))

	lostCh := make(chan struct{}, 8)
	restoredCh := make(chan bool, 8)
	syncer.SetLeaseCallbacks(
		func() {
			lostCh <- struct{}{}
		},
		func() {
			// Server info must already be registered in etcd before onLeaseRestored runs.
			all, err := syncer.GetAllServerInfo(ctx)
			restoredCh <- (err == nil && all["lease-validity-node"] != nil)
		},
	)

	require.NoError(t, syncer.NewSessionAndStoreServerInfo(ctx))
	defer syncer.RevokeSession()

	// Wait for initial watch establishment and ownership confirmation.
	require.Eventually(t, func() bool {
		return syncer.IsLeaseValid(time.Now())
	}, 5*time.Second, 10*time.Millisecond)
	select {
	case registeredBeforeCallback := <-restoredCh:
		require.True(t, registeredBeforeCallback)
	case <-time.After(5 * time.Second):
		t.Fatal("expected initial ownership confirmation to invoke onLeaseRestored")
	}

	now := time.Now()
	require.True(t, syncer.IsLeaseValid(now))
	// Must fail closed before server-side TTL expiry due to safety margin.
	ttl := time.Duration(util.SessionTTL) * time.Second
	require.False(t, syncer.IsLeaseValid(now.Add(ttl-time.Second)))

	// Delayed keepalive responses must anchor validity to reqStart, not receipt time.
	// Exercise renewAndVerifyLease with a real delayed KeepAliveOnce wrapper.
	delayedClient, err := cluster.NewClientV3(0)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, delayedClient.Close()) })
	const keepAliveDelay = 250 * time.Millisecond
	delayedClient.Lease = &delayedKeepAliveLease{Lease: delayedClient.Lease, delay: keepAliveDelay}
	delayedSyncer := NewCrossKSSyncer("delayed-keepalive-node", func() uint64 { return 1 }, delayedClient, nil, "tenant")
	require.NoError(t, delayedSyncer.NewSessionAndStoreServerInfo(ctx))
	defer delayedSyncer.RevokeSession()
	require.Eventually(t, func() bool {
		return delayedSyncer.IsLeaseValid(time.Now())
	}, 5*time.Second, 10*time.Millisecond)
	beforeRenew := time.Now()
	_, renewOK := delayedSyncer.renewAndVerifyLease(ctx, delayedSyncer.CurrentLeaseID(), 5*time.Second)
	afterRenew := time.Now()
	require.True(t, renewOK)
	require.GreaterOrEqual(t, afterRenew.Sub(beforeRenew), keepAliveDelay)
	// Deadline must be anchored before the response delay, not to afterRenew.
	delayedSyncer.leaseMu.RLock()
	validUntil := delayedSyncer.leaseValidUntil
	delayedSyncer.leaseMu.RUnlock()
	maxExpectedDeadline := beforeRenew.Add(ttl - ttl/6 + 100*time.Millisecond)
	require.True(t, !validUntil.After(maxExpectedDeadline),
		"leaseValidUntil %v must be anchored to reqStart (%v), not receipt time (%v)", validUntil, beforeRenew, afterRenew)

	// Deletion occurring AFTER Put(storeRev) and BEFORE watch creation must keep
	// validation fail-closed while watch creation is stalled, and then invalidate
	// and orphan the session once watch creation unblocks without ever restoring.
	watchClient, err := cluster.NewClientV3(0)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, watchClient.Close()) })
	watchStarted, unblockWatch := make(chan struct{}), make(chan struct{})
	watchClient.Watcher = &blockingWatcher{
		Watcher: watchClient.Watcher,
		started: watchStarted,
		unblock: unblockWatch,
	}
	preWatchSyncer := NewCrossKSSyncer("pre-watch-delete-node", func() uint64 { return 1 }, watchClient, nil, "tenant")
	preWatchLost := make(chan struct{}, 4)
	preWatchRestored := make(chan struct{}, 4)
	preWatchSyncer.SetLeaseCallbacks(
		func() { preWatchLost <- struct{}{} },
		func() { preWatchRestored <- struct{}{} },
	)
	grantStart := time.Now()
	preWatchSess, err := util2.NewSessionWithMetricLabel(ctx, "pre-watch", "server-info-syncer", watchClient, util2.NewSessionDefaultRetryCnt, util.SessionTTL)
	require.NoError(t, err)
	preWatchSyncer.setSession(preWatchSess)
	storeRev, err := preWatchSyncer.putInitialServerInfo(ctx, preWatchSess.Lease())
	require.NoError(t, err)
	// Delete the key BEFORE watch establishment completes.
	_, err = client.Delete(ctx, preWatchSyncer.serverInfoPath)
	require.NoError(t, err)
	preWatchSyncer.startLeaseWatch(ctx, preWatchSess, grantStart, storeRev)
	select {
	case <-watchStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("expected async watch attempt to start")
	}
	// While watch creation is stalled, membership must remain fail-closed and unconfirmed.
	require.False(t, preWatchSyncer.IsLeaseValid(time.Now()))
	require.False(t, preWatchSyncer.RunIfCurrentLease(preWatchSess.Lease(), func() {}))
	require.Empty(t, preWatchRestored)

	close(unblockWatch)
	select {
	case <-preWatchLost:
	case <-time.After(5 * time.Second):
		t.Fatal("expected revision-anchored watch to catch deletion before watch creation")
	}
	select {
	case <-preWatchSess.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("expected session to be orphaned after pre-watch deletion")
	}
	require.False(t, preWatchSyncer.IsLeaseValid(time.Now()))
	require.Empty(t, preWatchRestored, "deleted registration must never trigger onLeaseRestored")

	// Watch interruption after initial confirmation must fence validation while
	// replacement watch establishment is stalled, and restore once re-established.
	rewatchClient, err := cluster.NewClientV3(0)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, rewatchClient.Close()) })
	firstWatchCh := make(chan clientv3.WatchResponse, 2)
	secondWatchStarted, unblockSecondWatch := make(chan struct{}), make(chan struct{})
	rewatchClient.Watcher = &interruptibleWatcher{
		Watcher:            rewatchClient.Watcher,
		firstWatchCh:       firstWatchCh,
		secondWatchStarted: secondWatchStarted,
		unblockSecondWatch: unblockSecondWatch,
	}
	rewatchSyncer := NewCrossKSSyncer("rewatch-fence-node", func() uint64 { return 1 }, rewatchClient, nil, "tenant")
	rewatchLost := make(chan struct{}, 4)
	rewatchRestored := make(chan struct{}, 4)
	rewatchSyncer.SetLeaseCallbacks(
		func() { rewatchLost <- struct{}{} },
		func() { rewatchRestored <- struct{}{} },
	)
	require.NoError(t, rewatchSyncer.NewSessionAndStoreServerInfo(ctx))
	defer rewatchSyncer.RevokeSession()

	// Complete initial watch creation and confirm membership.
	firstWatchCh <- clientv3.WatchResponse{Created: true}
	select {
	case <-rewatchRestored:
	case <-time.After(5 * time.Second):
		t.Fatal("expected initial watch confirmation to invoke onLeaseRestored")
	}
	require.True(t, rewatchSyncer.IsLeaseValid(time.Now()))

	// Drop the first watch while second watch creation is blocked.
	close(firstWatchCh)
	select {
	case <-rewatchLost:
	case <-time.After(5 * time.Second):
		t.Fatal("expected watch interruption to invoke onLeaseLost")
	}
	select {
	case <-secondWatchStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("expected replacement watch attempt to start")
	}
	require.False(t, rewatchSyncer.IsLeaseValid(time.Now()))
	require.False(t, rewatchSyncer.RunIfCurrentLease(rewatchSyncer.CurrentLeaseID(), func() {}))

	// Unblock replacement watch: ownership reconciles and membership resumes.
	close(unblockSecondWatch)
	select {
	case <-rewatchRestored:
	case <-time.After(5 * time.Second):
		t.Fatal("expected replacement watch confirmation to invoke onLeaseRestored")
	}
	require.True(t, rewatchSyncer.IsLeaseValid(time.Now()))

	// Failed lease CAS on StoreServerInfo and UpdateServerLabel with a stale lease
	// must reject the update without reattaching the key to the stale lease.
	casSyncer := NewCrossKSSyncer("cas-stale-node", func() uint64 { return 1 }, client, nil, "tenant")
	require.NoError(t, casSyncer.NewSessionAndStoreServerInfo(ctx))
	defer casSyncer.RevokeSession()
	staleLease := casSyncer.CurrentLeaseID()
	newerLease, err := client.Grant(ctx, 30)
	require.NoError(t, err)
	// Simulate another session taking over the key under newerLease, then invoke
	// putServerInfoWithLeaseCAS with staleLease directly.
	_, err = client.Put(ctx, casSyncer.serverInfoPath, "{}", clientv3.WithLease(newerLease.ID))
	require.NoError(t, err)
	err = casSyncer.putServerInfoWithLeaseCAS(ctx, staleLease, `{"stale":true}`)
	require.ErrorContains(t, err, "lease changed")
	getResp, err := client.Get(ctx, casSyncer.serverInfoPath)
	require.NoError(t, err)
	require.Len(t, getResp.Kvs, 1)
	require.Equal(t, int64(newerLease.ID), getResp.Kvs[0].Lease, "stale CAS must not reattach key to old lease")

	exitCh, loopDone := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(loopDone)
		syncer.ServerInfoSyncLoop(ctx, nil, exitCh)
	}()
	defer func() {
		close(exitCh)
		cancel()
		<-loopDone
	}()

	// Orphan the current lease to trigger loss detection and ServerInfoSyncLoop recovery.
	oldLease := syncer.CurrentLeaseID()
	syncer.currentSession().Orphan()
	select {
	case <-lostCh:
	case <-time.After(5 * time.Second):
		t.Fatal("expected onLeaseLost callback when server-info session ended")
	}
	select {
	case registeredBeforeCallback := <-restoredCh:
		require.True(t, registeredBeforeCallback, "server info must be stored in etcd before onLeaseRestored runs")
	case <-time.After(5 * time.Second):
		t.Fatal("expected onLeaseRestored callback after ServerInfoSyncLoop restarted")
	}
	require.True(t, syncer.IsLeaseValid(time.Now()))
	newLease := syncer.CurrentLeaseID()
	require.NotEqual(t, oldLease, newLease)

	// A delayed stale-lease handleLeaseLost for oldLease must never invoke onLeaseLost
	// or invalidate the newly recovered lease.
	syncer.handleLeaseLost(oldLease)
	syncer.notifyLostIfUnconfirmed()
	require.True(t, syncer.IsLeaseValid(time.Now()))
	require.True(t, syncer.RunIfCurrentLease(newLease, func() {}))
	require.False(t, syncer.RunIfCurrentLease(oldLease, func() {}))

	// External deletion of /tidb/server/info/<id> while the lease is healthy must
	// immediately invalidate membership and trigger ServerInfoSyncLoop recovery.
drainLost:
	for {
		select {
		case <-lostCh:
		default:
			break drainLost
		}
	}
	_, err = client.Delete(ctx, syncer.serverInfoPath)
	require.NoError(t, err)
	select {
	case <-lostCh:
	case <-time.After(5 * time.Second):
		t.Fatal("expected external deletion of server-info key to trigger onLeaseLost")
	}
	select {
	case registeredBeforeCallback := <-restoredCh:
		require.True(t, registeredBeforeCallback)
	case <-time.After(5 * time.Second):
		t.Fatal("expected ServerInfoSyncLoop to re-register server-info key after external deletion")
	}
	require.True(t, syncer.IsLeaseValid(time.Now()))

	// UpdateServerLabel CAS must succeed on current lease and lease reassignment must trigger recovery.
	require.NoError(t, syncer.UpdateServerLabel(ctx, map[string]string{"zone": "a"}))
	require.Equal(t, "a", syncer.GetLocalServerInfo().Labels["zone"])
	otherLease, err := client.Grant(ctx, 30)
	require.NoError(t, err)
	_, err = client.Put(ctx, syncer.serverInfoPath, "{}", clientv3.WithLease(otherLease.ID))
	require.NoError(t, err)
	select {
	case <-lostCh:
	case <-time.After(5 * time.Second):
		t.Fatal("expected lease reassignment of server-info key to trigger onLeaseLost")
	}
	select {
	case registeredBeforeCallback := <-restoredCh:
		require.True(t, registeredBeforeCallback)
	case <-time.After(5 * time.Second):
		t.Fatal("expected ServerInfoSyncLoop to re-register server-info key after lease reassignment")
	}
	require.True(t, syncer.IsLeaseValid(time.Now()))
}

type delayedKeepAliveLease struct {
	clientv3.Lease
	delay time.Duration
}

func (l *delayedKeepAliveLease) KeepAliveOnce(ctx context.Context, id clientv3.LeaseID) (*clientv3.LeaseKeepAliveResponse, error) {
	resp, err := l.Lease.KeepAliveOnce(ctx, id)
	if err != nil {
		return nil, err
	}
	select {
	case <-time.After(l.delay):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return resp, nil
}

type blockingWatcher struct {
	clientv3.Watcher
	once    sync.Once
	started chan struct{}
	unblock <-chan struct{}
}

func (w *blockingWatcher) Watch(ctx context.Context, key string, opts ...clientv3.OpOption) clientv3.WatchChan {
	w.once.Do(func() {
		close(w.started)
	})
	select {
	case <-w.unblock:
		return w.Watcher.Watch(ctx, key, opts...)
	case <-ctx.Done():
		ch := make(chan clientv3.WatchResponse)
		close(ch)
		return ch
	}
}

type interruptibleWatcher struct {
	clientv3.Watcher
	mu                 sync.Mutex
	calls              int
	firstWatchCh       chan clientv3.WatchResponse
	secondWatchStarted chan struct{}
	unblockSecondWatch <-chan struct{}
}

func (w *interruptibleWatcher) Watch(ctx context.Context, key string, opts ...clientv3.OpOption) clientv3.WatchChan {
	w.mu.Lock()
	w.calls++
	call := w.calls
	w.mu.Unlock()
	if call == 1 {
		return w.firstWatchCh
	}
	if call == 2 {
		close(w.secondWatchStarted)
		select {
		case <-w.unblockSecondWatch:
			return w.Watcher.Watch(ctx, key, opts...)
		case <-ctx.Done():
			ch := make(chan clientv3.WatchResponse)
			close(ch)
			return ch
		}
	}
	return w.Watcher.Watch(ctx, key, opts...)
}
