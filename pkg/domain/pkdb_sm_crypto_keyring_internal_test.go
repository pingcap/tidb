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

package domain

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/pingcap/tidb/pkg/util/pkdb_smcrypto"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/tests/v3/integration"
)

// SetSMKeyringEtcdClientForTest supplies the backend absent from mockstore.
func SetSMKeyringEtcdClientForTest(do *Domain, cli *clientv3.Client) {
	do.unprefixedEtcdCli = cli
}

// SMKeyringStoreForTest exposes the persistent store to integration tests.
func SMKeyringStoreForTest(do *Domain) smcrypto.Store {
	return &smCryptoKeyringStore{do: do}
}

// TestSMKeyringAtomicIdentifier verifies that independent domains converge on
// one immutable identifier, including writers that lose the create transaction.
func TestSMKeyringAtomicIdentifier(t *testing.T) {
	integration.BeforeTestExternal(t)
	cluster := integration.NewClusterV3(t, &integration.ClusterConfig{Size: 1})
	defer cluster.Terminate(t)
	cli := cluster.RandClient()
	ctx := context.Background()
	key := smCryptoIdentifierKey
	s := &smCryptoKeyringStore{do: &Domain{unprefixedEtcdCli: cli}}
	value, err := s.Identifier(ctx)
	require.NoError(t, err)
	require.Nil(t, value)
	const writers = 16
	errs := make(chan error, writers)
	values := make(chan []byte, writers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range writers {
		wg.Go(func() {
			<-start
			// Separate stores model independent domains sharing persistent etcd.
			s := &smCryptoKeyringStore{do: &Domain{unprefixedEtcdCli: cli}}
			value, err := s.PutIdentifier(ctx, []byte(fmt.Sprintf("candidate-%d", i)))
			errs <- err
			values <- value
		})
	}
	close(start)
	wg.Wait()
	close(errs)
	close(values)
	for err := range errs {
		require.NoError(t, err)
	}
	resp, err := cli.Get(ctx, key)
	require.NoError(t, err)
	require.Len(t, resp.Kvs, 1)
	require.Equal(t, int64(1), resp.Kvs[0].Version)
	for value := range values {
		require.Equal(t, resp.Kvs[0].Value, value)
	}
	value, err = s.Identifier(ctx)
	require.NoError(t, err)
	require.Equal(t, resp.Kvs[0].Value, value)
	value, err = s.PutIdentifier(ctx, []byte("replacement"))
	require.NoError(t, err)
	require.Equal(t, resp.Kvs[0].Value, value)
	after, err := cli.Get(ctx, key)
	require.NoError(t, err)
	require.Equal(t, resp.Kvs, after.Kvs)
	_, err = s.PutIdentifier(ctx, nil)
	require.ErrorContains(t, err, "must not be empty")
	_, err = (&smCryptoKeyringStore{do: &Domain{}}).PutIdentifier(ctx, []byte("candidate"))
	require.ErrorContains(t, err, "unprefixed etcd client is unavailable")
}
