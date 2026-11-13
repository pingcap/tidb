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

package smcrypto

import (
	"bytes"
	"context"
	"slices"
	"sync"
	"testing"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/stretchr/testify/require"
)

type memStore struct {
	mu         sync.Mutex
	identifier []byte
	salt       []byte
	keys       map[uint32]*Record
	baselines  map[string]*SelfCheckRecord
	idPuts     int
	saltPuts   int
}

func newMemStore() *memStore {
	return &memStore{
		keys:      make(map[uint32]*Record),
		baselines: make(map[string]*SelfCheckRecord),
	}
}

func cloneRecord(r *Record) *Record {
	if r == nil {
		return nil
	}
	return &Record{
		Version:        r.Version,
		KEKVersion:     r.KEKVersion,
		KEKFingerprint: slices.Clone(r.KEKFingerprint),
		IV:             slices.Clone(r.IV),
		Ciphertext:     slices.Clone(r.Ciphertext),
		Digest:         slices.Clone(r.Digest),
	}
}

func (m *memStore) Identifier(context.Context) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.identifier), nil
}

func (m *memStore) PutIdentifier(_ context.Context, value []byte) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.identifier != nil {
		return slices.Clone(m.identifier), nil
	}
	m.identifier = slices.Clone(value)
	m.idPuts++
	return slices.Clone(m.identifier), nil
}

func (m *memStore) Salt(context.Context) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.salt), nil
}

func (m *memStore) PutSalt(_ context.Context, value []byte) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.salt != nil {
		return slices.Clone(m.salt), nil
	}
	m.salt = slices.Clone(value)
	m.saltPuts++
	return slices.Clone(m.salt), nil
}

func (m *memStore) Key(_ context.Context, version uint32) (*Record, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return cloneRecord(m.keys[version]), nil
}

func (m *memStore) PutKeyIfAbsent(_ context.Context, rec *Record) (*Record, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := rec.Version
	if existing, ok := m.keys[key]; ok {
		return cloneRecord(existing), nil
	}
	m.keys[key] = cloneRecord(rec)
	return cloneRecord(rec), nil
}

func (m *memStore) keyCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.keys)
}

func useSoftwareConfig(t *testing.T, autoCreate bool) {
	original := config.GetGlobalConfig().Security.SMCrypto
	config.GetGlobalConfig().Security.SMCrypto.Backend = config.SMCryptoBackendSoftware
	config.GetGlobalConfig().Security.SMCrypto.AutoCreate = autoCreate
	t.Cleanup(func() {
		config.GetGlobalConfig().Security.SMCrypto = original
		SetStore(nil)
	})
}

func TestConcurrentIndependentInitialization(t *testing.T) {
	useSoftwareConfig(t, true)
	store := newMemStore()
	SetStore(store)
	const writers = 16
	states := make(chan *keyState, writers)
	errs := make(chan error, writers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			// Bypass the process-local stateMu/cache to model separate TiDBs.
			state, err := initState(context.Background(), true)
			states <- state
			errs <- err
		}()
	}
	close(start)
	wg.Wait()
	close(states)
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	var first *keyState
	for state := range states {
		if first == nil {
			first = state
		}
		require.Equal(t, first, state)
		kek := deriveKEK(state.identifier, state.salt)
		key, err := unwrapKey(kek, state.record)
		require.NoError(t, err)
		clearBytes(kek)
		clearBytes(key)
	}
	require.Equal(t, 1, store.keyCount())
	require.Equal(t, 1, store.idPuts)
	require.Equal(t, 1, store.saltPuts)
}

func TestHMACSM3ManagedMaterialLost(t *testing.T) {
	useSoftwareConfig(t, true)
	store := newMemStore()
	SetStore(store)
	resetKeyringForTest()

	ctx := context.Background()
	_, _, err := HMACSM3Managed(ctx, []byte("data"))
	require.NoError(t, err)

	t.Run("missing salt", func(t *testing.T) {
		resetKeyringForTest()
		store.mu.Lock()
		saved := store.salt
		store.salt = nil
		store.mu.Unlock()
		t.Cleanup(func() {
			store.mu.Lock()
			store.salt = saved
			store.mu.Unlock()
			resetKeyringForTest()
		})

		_, _, err := HMACSM3Managed(ctx, []byte("data"))
		require.ErrorIs(t, err, ErrKEKMaterialLost)
	})

	t.Run("missing identifier", func(t *testing.T) {
		resetKeyringForTest()
		store.mu.Lock()
		saved := store.identifier
		store.identifier = nil
		store.mu.Unlock()
		t.Cleanup(func() {
			store.mu.Lock()
			store.identifier = saved
			store.mu.Unlock()
			resetKeyringForTest()
		})

		_, _, err := HMACSM3Managed(ctx, []byte("data"))
		require.ErrorIs(t, err, ErrKEKMaterialLost)
	})

	t.Run("changed salt", func(t *testing.T) {
		resetKeyringForTest()
		store.mu.Lock()
		saved := slices.Clone(store.salt)
		store.salt = bytes.Repeat([]byte{0x7f}, saltSize)
		store.mu.Unlock()
		t.Cleanup(func() {
			store.mu.Lock()
			store.salt = saved
			store.mu.Unlock()
			resetKeyringForTest()
		})

		_, _, err := HMACSM3Managed(ctx, []byte("data"))
		require.ErrorIs(t, err, ErrKEKMaterialLost)
	})
}

func TestHMACSM3ManagedConcurrent(t *testing.T) {
	useSoftwareConfig(t, true)
	store := newMemStore()
	SetStore(store)
	resetKeyringForTest()

	const workers = 16
	digests := make([][]byte, workers)
	errs := make(chan error, workers)
	var wg sync.WaitGroup
	for i := range workers {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			digest, _, err := HMACSM3Managed(context.Background(), []byte("data"))
			if err != nil {
				errs <- err
				return
			}
			digests[i] = digest
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}

	for i := 1; i < workers; i++ {
		require.Equal(t, digests[0], digests[i])
	}
	require.Equal(t, 1, store.keyCount())
	require.Equal(t, 1, store.idPuts)
	require.Equal(t, 1, store.saltPuts)
}

func TestHMACSM3ManagedWithoutAutoCreate(t *testing.T) {
	useSoftwareConfig(t, false)
	store := newMemStore()
	SetStore(store)
	resetKeyringForTest()

	ctx := context.Background()
	_, _, err := HMACSM3Managed(ctx, []byte("data"))
	require.ErrorIs(t, err, ErrKeyNotInitialized)
	require.Equal(t, 0, store.keyCount())
	require.Equal(t, 0, store.idPuts)
	require.Equal(t, 0, store.saltPuts)

	// Explicit initialization creates the key and later calls can use it
	// even though auto create stays disabled.
	version, err := InitializeKeyring(ctx)
	require.NoError(t, err)
	require.Equal(t, uint32(initialKeyVersion), version)
	require.Equal(t, 1, store.keyCount())

	_, gotVersion, err := HMACSM3Managed(ctx, []byte("data"))
	require.NoError(t, err)
	require.Equal(t, version, gotVersion)
}
