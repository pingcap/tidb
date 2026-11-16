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

package ukeyauth

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/extension"
	"github.com/stretchr/testify/require"
)

func TestGenerateAndValidateAuthString(t *testing.T) {
	// `BY '<PIN>'` must never be stored.
	got, ok := generateAuthString("12345678")
	require.False(t, ok)
	require.Empty(t, got)

	b := testBinding(t, "UKEY0001", 0)
	require.True(t, validateAuthString(b))

	// A bare serial number is not a binding: it would let any device that
	// reports the same serial number authenticate.
	for _, invalid := range []string{"", "UKEY0001", " UKEY0001", "UKEY0001 ", "UKEY\x00", "UKEY\n0001"} {
		require.False(t, validateAuthString(invalid), "input %q", invalid)
	}
}

func TestAuthenticateUserCallsProverWithBoundKeyAndClearsPIN(t *testing.T) {
	var seenSerial string
	var seenIndex uint32
	var seen []byte
	var captured []byte
	plugin := newPluginWithProver(config.UKeyAuth{Enabled: true}, "/ca.crt", func(_ config.UKeyAuth, _ string, b *binding, pin []byte) error {
		seenSerial = b.serial
		seenIndex = b.keyIndex
		seen = append([]byte(nil), pin...)
		captured = pin
		return nil
	})
	stored := testBinding(t, "UKEY0001", 5)
	request := extension.AuthenticateRequest{
		User:             "alice",
		StoredAuthString: stored,
		InputAuthString:  []byte("test-pin\x00"),
	}
	require.NoError(t, plugin.AuthenticateUser(request))
	require.Equal(t, "UKEY0001", seenSerial)
	require.Equal(t, uint32(5), seenIndex)
	require.Equal(t, []byte("test-pin"), seen)
	for _, b := range captured {
		require.Zero(t, b)
	}
	// The handshake buffer must be wiped as well, not just the copy handed to
	// the vendor SDK.
	for _, b := range request.InputAuthString {
		require.Zero(t, b)
	}
	require.Len(t, request.InputAuthString, len("test-pin")+1)
}

func TestAuthenticateUserUsesPerUserBinding(t *testing.T) {
	bound := map[string]uint32{}
	plugin := newPluginWithProver(config.UKeyAuth{Enabled: true}, "/ca.crt", func(_ config.UKeyAuth, _ string, b *binding, _ []byte) error {
		bound[b.serial] = b.keyIndex
		return nil
	})
	aliceBinding := testBinding(t, "UKEY0001", 1)
	bobBinding := testBinding(t, "UKEY0002", 2)
	for user, stored := range map[string]string{"alice": aliceBinding, "bob": bobBinding} {
		require.NoError(t, plugin.AuthenticateUser(extension.AuthenticateRequest{
			User:             user,
			StoredAuthString: stored,
			InputAuthString:  []byte("test-pin"),
		}))
	}
	require.Equal(t, map[string]uint32{"UKEY0001": 1, "UKEY0002": 2}, bound)
}

func TestAuthenticateUserRejectsUnboundUser(t *testing.T) {
	called := false
	plugin := newPluginWithProver(config.UKeyAuth{Enabled: true}, "/ca.crt", func(config.UKeyAuth, string, *binding, []byte) error {
		called = true
		return nil
	})
	for _, stored := range []string{"", " UKEY0001", "UKEY0001", "UKEY\x00"} {
		request := extension.AuthenticateRequest{
			User:             "alice",
			StoredAuthString: stored,
			InputAuthString:  []byte("test-pin"),
		}
		require.Error(t, plugin.AuthenticateUser(request), "stored %q", stored)
	}
	require.False(t, called)
}

func TestAuthenticateUserRejectsEmptyPIN(t *testing.T) {
	called := false
	plugin := newPluginWithProver(config.UKeyAuth{Enabled: true}, "/ca.crt", func(config.UKeyAuth, string, *binding, []byte) error {
		called = true
		return nil
	})
	stored := testBinding(t, "UKEY0001", 0)
	request := extension.AuthenticateRequest{
		User:             "alice",
		StoredAuthString: stored,
	}
	require.Error(t, plugin.AuthenticateUser(request))
	require.False(t, called)
}

func TestAuthenticateUserPropagatesProverError(t *testing.T) {
	want := errors.New("device unavailable")
	plugin := newPluginWithProver(config.UKeyAuth{Enabled: true}, "/ca.crt", func(config.UKeyAuth, string, *binding, []byte) error {
		return want
	})
	stored := testBinding(t, "UKEY0001", 0)
	request := extension.AuthenticateRequest{
		User:             "alice",
		StoredAuthString: stored,
		InputAuthString:  []byte("test-pin"),
	}
	require.ErrorIs(t, plugin.AuthenticateUser(request), want)
	// The PIN is wiped from the handshake buffer even when the prover fails.
	for _, b := range request.InputAuthString {
		require.Zero(t, b)
	}
}

// The plugin layer must not serialise logins: each authenticateUser call is
// independent, matching proveWithUKey, which opens its own device handle per
// login. The fake prover stands in for the device and reports whether calls
// actually overlapped.
func TestAuthenticateUserRunsProversConcurrently(t *testing.T) {
	const concurrency = 8
	var inflight, highWater atomic.Int32
	plugin := newPluginWithProver(config.UKeyAuth{Enabled: true}, "/ca.crt", func(config.UKeyAuth, string, *binding, []byte) error {
		cur := inflight.Add(1)
		for {
			old := highWater.Load()
			if cur <= old || highWater.CompareAndSwap(old, cur) {
				break
			}
		}
		time.Sleep(50 * time.Millisecond)
		inflight.Add(-1)
		return nil
	})
	stored := testBinding(t, "UKEY0001", 0)
	var wg sync.WaitGroup
	errCh := make(chan error, concurrency)
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errCh <- plugin.AuthenticateUser(extension.AuthenticateRequest{
				User:             "alice",
				StoredAuthString: stored,
				InputAuthString:  []byte("test-pin"),
			})
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		require.NoError(t, err)
	}
	require.Greater(t, highWater.Load(), int32(1), "logins were serialised")
}
