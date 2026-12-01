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
	"crypto/hmac"
	"crypto/rand"
	"errors"
	"fmt"
	"runtime"
	"sync"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/metrics"
	encryptionselfcheck "github.com/pingcap/tidb/pkg/util/encryption-self-check"
	"github.com/pingcap/tidb/pkg/util/logutil"
	smsoft "github.com/pingcap/tidb/pkg/util/pkdb_smsoft"
	"go.uber.org/zap"
)

const (
	initialKeyVersion = 1
	currentKEKVersion = 1

	dataKeySize     = 32
	identifierSize  = 32
	saltSize        = 32
	kekSize         = 16
	ivSize          = 16
	digestSize      = 32
	fingerprintSize = 8
)

var (
	// ErrNoStore means the keyring storage has not been configured.
	ErrNoStore = errors.New("sm crypto keyring store is not configured")
	// ErrKeyNotInitialized means auto creation is disabled and no active key
	// exists yet. It applies to both the software keyring and the hardware key
	// index, so the message refers to the key rather than the keyring.
	ErrKeyNotInitialized = errors.New("sm crypto key is not initialized")
	// ErrKEKMaterialLost means the identifier or salt is missing while an
	// wrapped key exists. The material must be restored, never regenerated.
	ErrKEKMaterialLost = errors.New("sm crypto KEK material is missing")
	// ErrDecrypt means a wrapped key failed authentication or could not be
	// decoded.
	ErrDecrypt = errors.New("sm crypto key decrypt failed")
	// ErrDisabled means no SM crypto backend is selected.
	ErrDisabled = errors.New("sm crypto is disabled")
)

// Record is a persisted version of the managed HMAC-SM3 data key.
type Record struct {
	Version        uint32 // Data key version, which also identifies its wrapping format.
	KEKVersion     uint32 // Version of the key-encryption key used for wrapping.
	KEKFingerprint []byte // Fingerprint binding the row to the cluster KEK material.
	IV             []byte // Initialization vector used for encryption.
	Ciphertext     []byte // Wrapped data key ciphertext.
	Digest         []byte // HMAC-SM3 digest authenticating the encrypted key and metadata.
}

// Store persists the keyring material. The identifier lives in PD, the salt
// lives in TiKV meta KV and data keys live in mysql.tidb_keyring.
type Store interface {
	// Identifier returns nil when absent; existing values must be nonempty.
	Identifier(ctx context.Context) (value []byte, err error)
	// PutIdentifier atomically creates the identifier if absent and returns the
	// existing or newly inserted value.
	PutIdentifier(ctx context.Context, value []byte) ([]byte, error)
	// Salt returns nil when absent; existing values must be nonempty.
	Salt(ctx context.Context) (value []byte, err error)
	// PutSalt atomically creates the salt if absent and returns the existing or
	// newly inserted value.
	PutSalt(ctx context.Context, value []byte) ([]byte, error)
	// Key returns the managed HMAC-SM3 key version, or nil if absent.
	Key(ctx context.Context, version uint32) (*Record, error)
	// PutKeyIfAbsent inserts a wrapped key and returns the authoritative row.
	// When a concurrent writer already inserted one, it returns that row.
	PutKeyIfAbsent(ctx context.Context, rec *Record) (*Record, error)
}

var (
	// storeMu protects keyStore, including the replacement performed by
	// SetStore. When both locks are needed, acquire stateMu before storeMu.
	storeMu  sync.RWMutex
	keyStore Store

	// stateMu protects managedState. Store methods must not call back into
	// these operations.
	stateMu      sync.RWMutex
	managedState *keyState
)

type keyState struct {
	identifier []byte
	salt       []byte
	record     *Record
}

// SetStore installs the keyring storage. It is called once during server
// startup. It also drops any cached key state.
func SetStore(store Store) {
	stateMu.Lock()
	storeMu.Lock()
	keyStore = store
	managedState = nil
	storeMu.Unlock()
	stateMu.Unlock()
}

func getStore() Store {
	storeMu.RLock()
	defer storeMu.RUnlock()
	return keyStore
}

func autoCreate() bool {
	return config.GetGlobalConfig().Security.SMCrypto.AutoCreate
}

// HMACSM3Managed computes HMAC-SM3 with the cluster managed key. With the
// hardware backend the key is read from the configured device key index and
// never leaves the card; otherwise the data key is decrypted from the keyring
// for the duration of the call and cleared afterwards.
//
// The returned version identifies the key that produced the digest: the
// keyring key version for software keys, which can be used to look up the
// keyring row, or the device key index for hardware keys. The two are not
// interchangeable — the software version increments on key rotation while the
// hardware index is the configured card slot and stays constant across
// regeneration at that slot.
func HMACSM3Managed(ctx context.Context, data []byte) ([]byte, uint32, error) {
	switch config.GetGlobalConfig().Security.SMCrypto.Backend {
	case config.SMCryptoBackendFisecCryptoCard:
		return hardwareHMACSM3Managed(data)
	case config.SMCryptoBackendSoftware:
		if err := encryptionselfcheck.LoadSMCrypto(); err != nil {
			return nil, 0, err
		}
		state, err := loadOrInitState(ctx)
		if err != nil {
			return nil, 0, err
		}
		kek := deriveKEK(state.identifier, state.salt)
		dataKey, err := unwrapKey(kek, state.record)
		clearBytes(kek)
		if err != nil {
			return nil, 0, err
		}
		defer clearBytes(dataKey)

		digest, err := smsoft.HMACSM3(dataKey, data)
		if err != nil {
			return nil, 0, err
		}
		return digest, state.record.Version, nil
	default:
		return nil, 0, ErrDisabled
	}
}

// resetKeyringForTest drops the in-process key cache. It must only be used by
// tests.
func resetKeyringForTest() {
	stateMu.Lock()
	managedState = nil
	stateMu.Unlock()
}

// InitializeKeyring creates the managed key if it does not exist yet,
// regardless of the auto-create setting. It is meant for an explicit
// administrative initialization when auto creation is disabled.
func InitializeKeyring(ctx context.Context) (uint32, error) {
	if backend := config.GetGlobalConfig().Security.SMCrypto.Backend; backend != config.SMCryptoBackendSoftware {
		return 0, fmt.Errorf("keyring initialization requires the %q backend, got %q", config.SMCryptoBackendSoftware, backend)
	}
	if err := encryptionselfcheck.LoadSMCrypto(); err != nil {
		return 0, err
	}
	stateMu.Lock()
	defer stateMu.Unlock()
	if managedState == nil {
		state, err := initState(ctx, true)
		if err != nil {
			return 0, err
		}
		managedState = state
	}
	return managedState.record.Version, nil
}

func loadOrInitState(ctx context.Context) (*keyState, error) {
	stateMu.RLock()
	state := managedState
	stateMu.RUnlock()
	if state != nil {
		return state, nil
	}

	stateMu.Lock()
	defer stateMu.Unlock()
	if managedState != nil {
		return managedState, nil
	}
	state, err := initState(ctx, false)
	if err != nil {
		return nil, err
	}
	managedState = state
	return state, nil
}

func initState(ctx context.Context, force bool) (*keyState, error) {
	store := getStore()
	if store == nil {
		return nil, ErrNoStore
	}

	rec, err := store.Key(ctx, initialKeyVersion)
	if err != nil {
		return nil, err
	}
	if rec != nil {
		return stateFromRecord(ctx, store, rec)
	}
	if !force && !autoCreate() {
		return nil, ErrKeyNotInitialized
	}

	identifier, err := ensureIdentifier(ctx, store)
	if err != nil {
		return nil, err
	}
	salt, err := ensureSalt(ctx, store)
	if err != nil {
		return nil, err
	}
	dataKey, err := randomBytes(dataKeySize)
	if err != nil {
		return nil, err
	}
	defer clearBytes(dataKey)

	rec, err = newRecord(identifier, salt, dataKey)
	if err != nil {
		return nil, err
	}
	stored, err := store.PutKeyIfAbsent(ctx, rec)
	if err != nil {
		return nil, err
	}
	if stored == nil {
		return nil, errors.New("sm crypto keyring returned no key row")
	}
	created := hmac.Equal(stored.Ciphertext, rec.Ciphertext)
	out := &keyState{identifier: identifier, salt: salt, record: stored}
	if created {
		metrics.SMCryptoKeyringKeyCreatedCounter.Inc()
		logutil.BgLogger().Warn(
			"sm crypto keyring created a new key",
			zap.Uint32("version", out.record.Version),
		)
	}
	return out, nil
}

func stateFromRecord(ctx context.Context, store Store, rec *Record) (*keyState, error) {
	identifier, err := store.Identifier(ctx)
	if err != nil {
		return nil, err
	}
	if identifier == nil {
		return nil, ErrKEKMaterialLost
	}
	salt, err := store.Salt(ctx)
	if err != nil {
		return nil, err
	}
	if salt == nil {
		return nil, ErrKEKMaterialLost
	}
	if !hmac.Equal(deriveKEKFingerprint(identifier, salt), rec.KEKFingerprint) {
		return nil, ErrKEKMaterialLost
	}
	return &keyState{identifier: identifier, salt: salt, record: rec}, nil
}

func ensureIdentifier(ctx context.Context, store Store) ([]byte, error) {
	value, err := store.Identifier(ctx)
	if err != nil {
		return nil, err
	}
	if value != nil {
		return value, nil
	}
	generated, err := randomBytes(identifierSize)
	if err != nil {
		return nil, err
	}
	defer clearBytes(generated)
	value, err = store.PutIdentifier(ctx, generated)
	if err != nil {
		return nil, err
	}
	return value, nil
}

func ensureSalt(ctx context.Context, store Store) ([]byte, error) {
	value, err := store.Salt(ctx)
	if err != nil {
		return nil, err
	}
	if value != nil {
		return value, nil
	}
	generated, err := randomBytes(saltSize)
	if err != nil {
		return nil, err
	}
	defer clearBytes(generated)
	value, err = store.PutSalt(ctx, generated)
	if err != nil {
		return nil, err
	}
	return value, nil
}

func newRecord(identifier, salt, dataKey []byte) (*Record, error) {
	rec := &Record{
		Version:        initialKeyVersion,
		KEKVersion:     currentKEKVersion,
		KEKFingerprint: deriveKEKFingerprint(identifier, salt),
	}
	kek := deriveKEK(identifier, salt)
	defer clearBytes(kek)
	iv, ciphertext, digest, err := wrapKey(kek, dataKey, recordAAD(rec))
	if err != nil {
		return nil, err
	}
	rec.IV = iv
	rec.Ciphertext = ciphertext
	rec.Digest = digest
	return rec, nil
}

func randomBytes(n int) ([]byte, error) {
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		return nil, err
	}
	return buf, nil
}

// clearBytes overwrites sensitive buffer contents. Go may still copy the
// buffer elsewhere, so this is best effort.
func clearBytes(buf []byte) {
	clear(buf)
	runtime.KeepAlive(buf)
}
