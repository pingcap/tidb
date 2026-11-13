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
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func cloneSelfCheckRecord(r *SelfCheckRecord) *SelfCheckRecord {
	if r == nil {
		return nil
	}
	return &SelfCheckRecord{
		Version:    r.Version,
		Digest:     slices.Clone(r.Digest),
		KeyVersion: r.KeyVersion,
		FileSize:   r.FileSize,
	}
}

func (m *memStore) SelfCheckBaseline(_ context.Context, version string) (*SelfCheckRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return cloneSelfCheckRecord(m.baselines[version]), nil
}

func (m *memStore) PutSelfCheckBaselineIfAbsent(_ context.Context, rec *SelfCheckRecord) (*SelfCheckRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if existing, ok := m.baselines[rec.Version]; ok {
		return cloneSelfCheckRecord(existing), nil
	}
	m.baselines[rec.Version] = cloneSelfCheckRecord(rec)
	return cloneSelfCheckRecord(rec), nil
}

func (m *memStore) baselineCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.baselines)
}

func useSelfCheckStore(t *testing.T, autoCreate bool) *memStore {
	useSoftwareConfig(t, autoCreate)
	store := newMemStore()
	SetStore(store)
	resetKeyringForTest()
	t.Cleanup(resetKeyringForTest)
	return store
}

func writeImage(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "image")
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	return path
}

func TestRunningImagePath(t *testing.T) {
	path, err := RunningImagePath()
	require.NoError(t, err)
	require.NotEmpty(t, path)
	_, err = os.Stat(path)
	require.NoError(t, err)
}

func TestVerifySelfIntegrityBaselineLifecycle(t *testing.T) {
	store := useSelfCheckStore(t, true)
	ctx := context.Background()

	// The first run of a build version records its digest (TOFU)...
	path := writeImage(t, "binary image")
	require.NoError(t, VerifySelfIntegrity(ctx, store, "v9.1.0", path))

	want, _, err := HMACSM3Managed(ctx, []byte("binary image"))
	require.NoError(t, err)
	baseline, err := store.SelfCheckBaseline(ctx, "v9.1.0")
	require.NoError(t, err)
	require.Equal(t, want, baseline.Digest)
	require.Equal(t, uint32(initialKeyVersion), baseline.KeyVersion)
	require.Equal(t, int64(len("binary image")), baseline.FileSize)
	require.Equal(t, 1, store.baselineCount())

	// ...a second run of the same image passes...
	require.NoError(t, VerifySelfIntegrity(ctx, store, "v9.1.0", path))
	require.Equal(t, 1, store.baselineCount())

	// ...a tampered image with the same version is rejected and never
	// overwrites the baseline...
	err = VerifySelfIntegrity(ctx, store, "v9.1.0", writeImage(t, "tampered binary"))
	require.ErrorIs(t, err, ErrSelfIntegrityMismatch)
	after, err := store.SelfCheckBaseline(ctx, "v9.1.0")
	require.NoError(t, err)
	require.Equal(t, baseline, after)

	// ...and a different build version records its own baseline, which
	// keeps rolling upgrades working.
	require.NoError(t, VerifySelfIntegrity(ctx, store, "v9.1.1", writeImage(t, "image v9.1.1")))
	require.Equal(t, 2, store.baselineCount())
	err = VerifySelfIntegrity(ctx, store, "v9.1.0", writeImage(t, "tampered v9.1.0"))
	require.ErrorIs(t, err, ErrSelfIntegrityMismatch)
}

// racingStore hides the existing baseline from the first lookup, so the
// PutSelfCheckBaselineIfAbsent call races against a writer that already won.
type racingStore struct {
	*memStore
	hideBaseline bool
}

func (r *racingStore) SelfCheckBaseline(ctx context.Context, version string) (*SelfCheckRecord, error) {
	if r.hideBaseline {
		return nil, nil
	}
	return r.memStore.SelfCheckBaseline(ctx, version)
}

func TestVerifySelfIntegrityLostInsertRace(t *testing.T) {
	store := useSelfCheckStore(t, true)
	ctx := context.Background()

	// Another program recorded its own baseline first.
	require.NoError(t, VerifySelfIntegrity(ctx, store, "v9.1.0", writeImage(t, "other binary")))

	racing := &racingStore{memStore: store, hideBaseline: true}
	err := VerifySelfIntegrity(ctx, racing, "v9.1.0", writeImage(t, "binary image"))
	require.ErrorIs(t, err, ErrSelfIntegrityMismatch)
}

func TestVerifySelfIntegrityConcurrentFirstRun(t *testing.T) {
	store := useSelfCheckStore(t, true)
	path := writeImage(t, "binary image")
	ctx := context.Background()

	const workers = 8
	errs := make(chan error, workers)
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- VerifySelfIntegrity(ctx, store, "v9.1.0", path)
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	require.Equal(t, 1, store.baselineCount())
}

func TestVerifySelfIntegrityWithoutAutoCreate(t *testing.T) {
	store := useSelfCheckStore(t, false)
	path := writeImage(t, "binary image")

	err := VerifySelfIntegrity(context.Background(), store, "v9.1.0", path)
	require.ErrorIs(t, err, ErrKeyNotInitialized)
	require.Equal(t, 0, store.baselineCount())
}

func TestVerifySelfIntegrityMissingImage(t *testing.T) {
	store := useSelfCheckStore(t, true)
	path := filepath.Join(t.TempDir(), "missing")
	err := VerifySelfIntegrity(context.Background(), store, "v9.1.0", path)
	require.Error(t, err)
	require.False(t, errors.Is(err, ErrSelfIntegrityMismatch))
	// The message must state plainly what failed and where.
	require.ErrorContains(t, err, "read image "+path+" for self check")
}
