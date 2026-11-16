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
	"crypto/rand"
	"fmt"
	"unsafe"

	"github.com/pingcap/tidb/pkg/config"

	sdfapi "github.com/pingcap/tidb/cryptographic-card/lib"
)

const challengeLength = 32

// proveWithUKey drives the login flow of doc.go: it generates the random
// challenge (step 8), opens the bound UKey with the PIN (step 9), has the
// slot sign the challenge (step 12) and hands over to proveWithCert for the
// certificate checks and signature verification (steps 10, 11 and 13). The
// key slot is used as-is: generating a new key here would change the public
// key and invalidate the certificate. The device is accessed through its own
// handle per login and supports concurrent sessions, so no extra
// serialisation is needed here.
//
// Precondition: the extension factory only registers the plugin when UKey
// authentication is enabled and the configuration passes Valid(), so cfg is
// valid here and is not re-checked.
func proveWithUKey(cfg config.UKeyAuth, rootCert string, b *binding, pin []byte) error {
	if err := sdfapi.LoadUSBKeyLibrary(cfg.LibraryPath); err != nil {
		return err
	}

	handle, err := sdfapi.UKeyOpenBySerial(b.serial)
	if err != nil {
		return fmt.Errorf("open UKey with serial %q: %w", b.serial, err)
	}
	defer func() { _ = sdfapi.UKeyCloseDevice(handle) }()

	user, retry, err := sdfapi.UKeyLogin(handle, sdfapi.UKeyPINTypeUser, pin)
	if err != nil {
		return fmt.Errorf("UKey login failed (remaining retries: %d): %w", retry, err)
	}
	defer func() {
		// Logout failures do not invalidate an otherwise successful proof.
		_ = sdfapi.UKeyLogout(handle, user)
	}()

	challenge := make([]byte, challengeLength)
	if _, err := rand.Read(challenge); err != nil {
		return fmt.Errorf("generate login challenge: %w", err)
	}
	signature, err := sdfapi.UKeyECCSign(handle, b.keyIndex, challenge)
	if err != nil {
		return err
	}
	return proveWithCert(rootCert, handle, b, challenge, signature)
}

// proveWithCert reads the device certificate from the UKey (step 9),
// checks that it is the certificate pinned by the account and chains to the
// configured root (verifyDeviceCert, steps 10 and 11), and verifies the
// signature with the certificate's public key (verifyBindingSignature,
// step 13).
func proveWithCert(rootCert string, handle unsafe.Pointer, b *binding, challenge, signature []byte) error {
	certDER, err := sdfapi.UKeyContainerRead(handle, sdfapi.UKeyCertSign, CertContainerName(b.keyIndex))
	if err != nil {
		return fmt.Errorf("read UKey certificate for key slot %d: %w", b.keyIndex, err)
	}
	pub, err := verifyDeviceCert(rootCert, b, certDER)
	if err != nil {
		return err
	}
	if err := verifyBindingSignature(pub, challenge, signature); err != nil {
		return fmt.Errorf("%w (signature checked against the UKey certificate)", err)
	}
	return nil
}
