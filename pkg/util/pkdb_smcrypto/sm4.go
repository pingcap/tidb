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
	"fmt"

	"github.com/pingcap/tidb/cryptographic-card/lib"
	"github.com/pingcap/tidb/pkg/config"
	encryptionselfcheck "github.com/pingcap/tidb/pkg/util/encryption-self-check"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"go.uber.org/zap"
)

// SM4BlockSize is the SM4 block size in bytes.
const SM4BlockSize = 16

// EncryptSM4CBC encrypts data in SM4-CBC with the crypto card key at keyIndex.
// data must be a multiple of SM4BlockSize and iv must be one block. Only the
// fisec-crypto-card backend is supported: the key never leaves the card.
func EncryptSM4CBC(keyIndex uint32, iv, data []byte) ([]byte, error) {
	return cardSM4(keyIndex, iv, data, false)
}

// DecryptSM4CBC decrypts data in SM4-CBC with the key card key at keyIndex.
// Its arguments follow EncryptSM4CBC.
func DecryptSM4CBC(keyIndex uint32, iv, data []byte) ([]byte, error) {
	return cardSM4(keyIndex, iv, data, true)
}

func cardSM4(keyIndex uint32, iv, data []byte, decrypt bool) ([]byte, error) {
	if backend := config.GetGlobalConfig().Security.SMCrypto.Backend; backend != config.SMCryptoBackendFisecCryptoCard {
		return nil, fmt.Errorf("sm4 with the crypto card requires the %q backend, got %q", config.SMCryptoBackendFisecCryptoCard, backend)
	}
	if len(data) == 0 || len(data)%SM4BlockSize != 0 {
		return nil, fmt.Errorf("sm4 data length %d is not a positive multiple of %d", len(data), SM4BlockSize)
	}
	if len(iv) != SM4BlockSize {
		return nil, fmt.Errorf("sm4 CBC IV length %d, want %d", len(iv), SM4BlockSize)
	}
	if err := encryptionselfcheck.LoadSMCrypto(); err != nil {
		return nil, err
	}
	device, err := openHardwareDevice()
	if err != nil {
		return nil, err
	}
	if decrypt {
		return sdfapi.FMCPCSM4Decrypt(device, uint(keyIndex), sdfapi.FM_ALGMODE_CBC, iv, data)
	}
	return sdfapi.FMCPCSM4Encrypt(device, uint(keyIndex), sdfapi.FM_ALGMODE_CBC, iv, data)
}

// EnsureSM4Key creates the card key at keyIndex when nothing is stored there
// yet. An existing key is never replaced: regenerating it would make every file
// encrypted with the old key unreadable. Creation follows the auto-create
// setting, like the managed HMAC-SM3 key.
func EnsureSM4Key(keyIndex uint32) error {
	if backend := config.GetGlobalConfig().Security.SMCrypto.Backend; backend != config.SMCryptoBackendFisecCryptoCard {
		return fmt.Errorf("sm4 key initialization requires the %q backend, got %q", config.SMCryptoBackendFisecCryptoCard, backend)
	}
	probe := make([]byte, SM4BlockSize)
	_, err := EncryptSM4CBC(keyIndex, probe, probe)
	if err == nil {
		return nil
	}
	if !sdfapi.IsKeyNotExist(err) {
		return err
	}
	if !autoCreate() {
		return ErrKeyNotInitialized
	}

	hardwareInitMu.Lock()
	defer hardwareInitMu.Unlock()
	// Another caller may have created the key while this one waited.
	if _, err = EncryptSM4CBC(keyIndex, probe, probe); err == nil {
		return nil
	} else if !sdfapi.IsKeyNotExist(err) {
		return err
	}
	if err = encryptionselfcheck.LoadSMCrypto(); err != nil {
		return err
	}
	device, err := openHardwareDevice()
	if err != nil {
		return err
	}
	if err = sdfapi.FMCPCGenerateKey(device, uint(keyIndex), SM4BlockSize); err != nil {
		return err
	}
	logutil.BgLogger().Warn("sm crypto created a hardware SM4 key", zap.Uint32("key_index", keyIndex))
	return nil
}
