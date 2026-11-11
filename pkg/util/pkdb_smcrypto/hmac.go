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
)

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

// hmacSM3WithKey returns the HMAC-SM3 digest of data under key.
//
// When security.sm-crypto is enabled the digest is computed by the configured
// crypto card; otherwise a software implementation is used. Keys longer than
// the SM3 block size are hashed first, as required by HMAC (RFC 2104).
//
// Callers must not pass external keys: production code goes through
// HMACSM3Managed so the key is never chosen outside the keyring.
func hmacSM3WithKey(key, data []byte) ([]byte, error) {
	if !config.GetGlobalConfig().Security.SMCrypto.Enabled {
		return softwareHMACSM3(key, data)
	}
	if len(key) > sdfapi.HMACSM3BlockSize {
		hashedKey := sm3.Sum(key)
		key = hashedKey[:]
	}
	return hardwareHMACSM3(key, data)
}

func softwareHMACSM3(key, data []byte) ([]byte, error) {
	mac := hmac.New(sm3.New, key)
	if _, err := mac.Write(data); err != nil {
		return nil, err
	}
	return mac.Sum(nil), nil
}

func hardwareHMACSM3(key, data []byte) ([]byte, error) {
	if err := encryptionselfcheck.LoadSMCrypto(); err != nil {
		return nil, err
	}
	device, err := openHardwareDevice()
	if err != nil {
		return nil, err
	}
	digest, err := sdfapi.FMCPCHMACSM3(device, key, data)
	if err != nil {
		return nil, err
	}
	if len(digest) != sm3.Size {
		return nil, fmt.Errorf("crypto card returned HMAC-SM3 digest of %d bytes, want %d", len(digest), sm3.Size)
	}
	return digest, nil
}
