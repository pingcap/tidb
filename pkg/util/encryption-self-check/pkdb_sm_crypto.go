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

package encryptionselfcheck

import (
	"encoding/hex"
	"fmt"
	"unsafe"

	sdfapi "github.com/pingcap/tidb/cryptographic-card/lib"
	"github.com/pingcap/tidb/pkg/config"
)

// SMCryptoEnabled reports whether an SM crypto backend is selected.
func SMCryptoEnabled() bool {
	return config.GetGlobalConfig().Security.SMCrypto.IsEnabled()
}

// SMCryptoBackend returns the configured SM crypto backend. An empty string
// means SM crypto is disabled.
func SMCryptoBackend() string {
	return config.GetGlobalConfig().Security.SMCrypto.Backend
}

// LoadSMCrypto validates the configured backend and caches a successful
// known-answer test on first use. The software backend runs the software KAT;
// the crypto card backend loads the vendor libraries and runs the hardware
// KAT. Configuration validation and server startup do not call this function.
func LoadSMCrypto() error {
	cfg := config.GetGlobalConfig().Security.SMCrypto
	if err := cfg.Valid(); err != nil {
		return err
	}
	switch cfg.Backend {
	case config.SMCryptoBackendSoftware:
		return ensureSoftwareKAT()
	case config.SMCryptoBackendFisecCryptoCard:
		if err := sdfapi.LoadLibraries(cfg.FisecCryptoCard.SDFLibraryPath, cfg.FisecCryptoCard.CPCLibraryPath); err != nil {
			return err
		}
		return ensureKAT()
	default:
		return nil
	}
}

func requireHardwareBackend() error {
	backend := config.GetGlobalConfig().Security.SMCrypto.Backend
	if backend == "" {
		return fmt.Errorf("SM crypto is disabled")
	}
	if backend != config.SMCryptoBackendFisecCryptoCard {
		return fmt.Errorf("SM crypto backend %q does not use the crypto card", backend)
	}
	return nil
}

func openSDFDevice() (unsafe.Pointer, error) {
	if err := requireHardwareBackend(); err != nil {
		return nil, err
	}
	if err := LoadSMCrypto(); err != nil {
		return nil, err
	}
	return sdfapi.OpenSDFDev()
}

func openCPCDevice() (unsafe.Pointer, error) {
	if err := requireHardwareBackend(); err != nil {
		return nil, err
	}
	if err := LoadSMCrypto(); err != nil {
		return nil, err
	}
	return sdfapi.OpenCpCDev()
}

// ProbeSMCrypto requires the fixed KAT and exercises both APIs without stored
// keys. It is only valid for the crypto card backend and returns 16 SDF random
// bytes encoded as hex. Sessions and devices are closed even when an operation
// fails.
func ProbeSMCrypto() (string, error) {
	if err := requireHardwareBackend(); err != nil {
		return "", err
	}
	random, err := probeSDFRandom()
	if err != nil {
		return "", err
	}
	cpcDevice, err := openCPCDevice()
	if err != nil {
		return "", err
	}
	if err := sdfapi.CloseCpCDev(cpcDevice); err != nil {
		return "", err
	}
	return hex.EncodeToString([]byte(random)), nil
}

// Close the SDF session and device before probing CPC so the two APIs do not
// need to hold the same physical device open simultaneously.
func probeSDFRandom() (random string, err error) {
	device, err := openSDFDevice()
	if err != nil {
		return "", err
	}
	defer func() {
		if closeErr := sdfapi.CloseSDFDev(device); err == nil {
			err = closeErr
		}
	}()
	session, err := sdfapi.OpenSDFSession(device)
	if err != nil {
		return "", err
	}
	defer func() {
		if closeErr := sdfapi.CloseSDFSession(session); err == nil {
			err = closeErr
		}
	}()
	return sdfapi.SDFRandom(session, 16)
}
