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

// Package smcrypto provides commercial cryptography helpers backed by either
// the configured hardware card or a software implementation.
package smcrypto

import (
	"crypto/hmac"
	"fmt"
	"sync"
	"unsafe"

	"github.com/emmansun/gmsm/sm3"
	sdfapi "github.com/pingcap/tidb/cryptographic-card/lib"
	"github.com/pingcap/tidb/pkg/config"
	encryptionselfcheck "github.com/pingcap/tidb/pkg/util/encryption-self-check"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"go.uber.org/zap"
)

// hardwareHMACSM3KeySize is the size of the generated device key. It matches
// the software keyring data key size.
const hardwareHMACSM3KeySize = dataKeySize

// openHardwareDevice opens one device handle lazily and caches it for the
// process lifetime. The card supports multithreaded use of a handle, but not
// concurrent OpenDevice and CloseDevice calls, so all callers share this one
// handle. Library loading stays retryable because LoadSMCrypto runs first, but
// failed device opens remain retryable.
var hardwareDevice struct {
	sync.Mutex
	device unsafe.Pointer
}

func openHardwareDevice() (unsafe.Pointer, error) {
	if backend := config.GetGlobalConfig().Security.SMCrypto.Backend; backend != config.SMCryptoBackendFisecCryptoCard {
		return nil, fmt.Errorf("SM crypto backend %q does not use the crypto card", backend)
	}
	hardwareDevice.Lock()
	defer hardwareDevice.Unlock()
	if hardwareDevice.device != nil {
		return hardwareDevice.device, nil
	}
	device, err := sdfapi.OpenCpCDev()
	if err != nil {
		return nil, fmt.Errorf("open crypto card: %w", err)
	}
	hardwareDevice.device = device
	return device, nil
}

// hardwareHMACSM3 computes HMAC-SM3 with the key stored at keyIndex on the
// card. The key never leaves the device.
func hardwareHMACSM3(keyIndex uint32, data []byte) ([]byte, error) {
	if err := encryptionselfcheck.LoadSMCrypto(); err != nil {
		return nil, err
	}
	device, err := openHardwareDevice()
	if err != nil {
		return nil, err
	}
	digest, err := sdfapi.FMCPCHMACSM3WithKeyIndex(device, uint(keyIndex), data)
	if err != nil {
		return nil, err
	}
	if len(digest) != sm3.Size {
		return nil, fmt.Errorf("crypto card returned HMAC-SM3 digest of %d bytes, want %d", len(digest), sm3.Size)
	}
	return digest, nil
}

// hardwareInitMu serializes device key creation so concurrent first use does
// not generate competing keys at the same index.
var hardwareInitMu sync.Mutex

// hardwareHMACSM3Managed computes HMAC-SM3 with the card key at the configured
// key index, creating the key on first use when auto creation is enabled. The
// returned version is the device key index: it identifies the card key that
// produced the digest and matches the configured index. Unlike the software
// keyring version it does not track regeneration — explicitly deleting and
// re-initializing the key at the same index changes the key material but not
// the index, which invalidates all digests made with the old key.
func hardwareHMACSM3Managed(data []byte) ([]byte, uint32, error) {
	keyIndex := config.GetGlobalConfig().Security.SMCrypto.FisecCryptoCard.HMACSM3KeyIndex
	digest, err := hardwareHMACSM3(keyIndex, data)
	if err == nil {
		return digest, keyIndex, nil
	}
	if !sdfapi.IsKeyNotExist(err) {
		return nil, 0, err
	}

	hardwareInitMu.Lock()
	defer hardwareInitMu.Unlock()
	// Another caller may have created the key while this one waited.
	digest, err = hardwareHMACSM3(keyIndex, data)
	if err == nil {
		return digest, keyIndex, nil
	}
	if !sdfapi.IsKeyNotExist(err) {
		return nil, 0, err
	}
	if !autoCreate() {
		return nil, 0, ErrKeyNotInitialized
	}
	if err := generateHardwareKey(keyIndex); err != nil {
		return nil, 0, err
	}
	digest, err = hardwareHMACSM3(keyIndex, data)
	if err != nil {
		return nil, 0, err
	}
	return digest, keyIndex, nil
}

// generateHardwareKey asks the card to generate and store a new key at
// keyIndex. The card returns the key bytes, which are discarded immediately.
func generateHardwareKey(keyIndex uint32) error {
	if err := encryptionselfcheck.LoadSMCrypto(); err != nil {
		return err
	}
	device, err := openHardwareDevice()
	if err != nil {
		return err
	}
	if err := sdfapi.FMCPCGenerateKey(device, uint(keyIndex), hardwareHMACSM3KeySize); err != nil {
		return err
	}
	logutil.BgLogger().Warn(
		"sm crypto created a hardware HMAC-SM3 key",
		zap.Uint32("key_index", keyIndex),
	)
	return nil
}

// InitializeHardwareKey creates the hardware HMAC-SM3 key at the configured
// key index if it does not exist yet, regardless of the auto-create setting.
// It is meant for explicit administrative initialization.
func InitializeHardwareKey() (uint32, error) {
	if backend := config.GetGlobalConfig().Security.SMCrypto.Backend; backend != config.SMCryptoBackendFisecCryptoCard {
		return 0, fmt.Errorf("hardware key initialization requires the %q backend, got %q", config.SMCryptoBackendFisecCryptoCard, backend)
	}
	keyIndex := config.GetGlobalConfig().Security.SMCrypto.FisecCryptoCard.HMACSM3KeyIndex
	hardwareInitMu.Lock()
	defer hardwareInitMu.Unlock()

	if _, err := hardwareHMACSM3(keyIndex, []byte("probe")); err == nil {
		return keyIndex, nil
	} else if !sdfapi.IsKeyNotExist(err) {
		return 0, err
	}
	if err := generateHardwareKey(keyIndex); err != nil {
		return 0, err
	}
	return keyIndex, nil
}

func softwareHMACSM3(key, data []byte) ([]byte, error) {
	mac := hmac.New(sm3.New, key)
	if _, err := mac.Write(data); err != nil {
		return nil, err
	}
	return mac.Sum(nil), nil
}
