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

package txntest

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/tests/realtikvtest"
	"github.com/stretchr/testify/require"
)

func TestSMKeyringConcurrentSaltCreation(t *testing.T) {
	store := realtikvtest.CreateMockStoreAndSetup(t)
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnMeta)
	const writers = 16
	errs := make(chan error, writers)
	values := make(chan []byte, writers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range writers {
		wg.Go(func() {
			<-start
			var authoritative []byte
			errs <- kv.RunInNewTxn(ctx, store, true, func(_ context.Context, txn kv.Transaction) error {
				var err error
				authoritative, err = meta.NewMutator(txn).PutSMKekSaltIfAbsent(
					[]byte(fmt.Sprintf("candidate-%d", i)))
				return err
			})
			values <- authoritative
		})
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	var salt []byte
	require.NoError(t, kv.RunInNewTxn(ctx, store, true, func(_ context.Context, txn kv.Transaction) error {
		var err error
		salt, err = meta.NewMutator(txn).GetSMKekSalt()
		return err
	}))
	require.NotEmpty(t, salt)
	close(values)
	for value := range values {
		require.Equal(t, salt, value)
	}
}
