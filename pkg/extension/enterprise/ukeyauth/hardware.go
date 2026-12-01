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
	"bytes"
	"crypto/rand"
	"errors"
	"fmt"
	"time"
	"unsafe"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/util/pkdb_smsoft/gmx509"

	smsoft "github.com/pingcap/tidb/pkg/util/pkdb_smsoft"

	sdfapi "github.com/pingcap/tidb/cryptographic-card/lib"
)

const challengeLength = 32

// proveWithUKey drives the login flow of doc.go: it generates the random
// challenge (step 8), opens the bound UKey with the PIN, reads the device
// certificate as the value attached to the login message (step 9), has the
// slot sign the challenge (step 10), and then verifies the login proof: the
// attached certificate (fingerprint, chain and validity period) followed by
// the P1 signature (steps 11 to 13). All certificate checks happen at the end
// and against the attached certificate, never a separately trusted one. The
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
	certDER, err := sdfapi.UKeyContainerRead(handle, sdfapi.UKeyCertSign, CertContainerName(b.keyIndex))
	if err != nil {
		return fmt.Errorf("read UKey certificate for key slot %d: %w", b.keyIndex, err)
	}
	// P1 bare signature: UKeyECCSign signs the raw challenge as the SM2
	// e-value, so only the challenge is signed; certDER stays outside the
	// signature and is attached to the proof below.
	signature, err := sdfapi.UKeyECCSign(handle, b.keyIndex, challenge)
	if err != nil {
		return err
	}
	proof := &loginProof{challenge: challenge, certDER: certDER, signature: signature}
	return proof.verify(rootCert, b)
}

// loginProof is the login message: a bare P1 signature plus the device
// certificate attached to it as a value outside the signature (the attached
// value of the message). The certificate is read from the device for each
// login and is never persisted; only its SM3 fingerprint is pinned in the
// account binding.
type loginProof struct {
	challenge []byte
	certDER   []byte
	signature []byte
}

// verify completes the two stages over the same attached certificate: stage 1
// validates that the certificate is the one pinned by the account and chains to
// the configured root within its validity period (verifyDeviceCert, steps 11
// and 12); stage 2 verifies the P1 signature with the certificate public key
// (verifyBindingSignature, step 13).
func (p *loginProof) verify(rootCert string, b *binding) error {
	pubXY, err := verifyDeviceCert(rootCert, b, p.certDER)
	if err != nil {
		return err
	}
	if err := verifyBindingSignature(pubXY, p.challenge, p.signature); err != nil {
		return fmt.Errorf("%w (signature checked against the UKey certificate)", err)
	}
	return nil
}

// CreateUKeyCSR implements step 2 of doc.go with PKCS#10: it exports the
// public key of a key slot, builds a certification request for it and has the
// device sign the request, so the request itself proves possession of the
// private key. The request can be submitted to the local CA or to any
// external CA; the private key never leaves the device. The signer computes
// the standard e = SM3(ZA || message) with the default SM2 user ID in
// software and hands the e-value to the UKey, whose P1 signature returns the
// fixed-width r||s layout that sm2RawSignatureToASN1 converts to DER.
func CreateUKeyCSR(handle unsafe.Pointer, serial string, keyIndex uint32, pubXY []byte) ([]byte, error) {
	if err := validateSerial(serial); err != nil {
		return nil, err
	}
	pub, err := parseSM2PublicKey(pubXY)
	if err != nil {
		return nil, err
	}
	sign := func(message []byte) ([]byte, error) {
		digest, err := smsoft.SM2Digest(pub, message)
		if err != nil {
			return nil, fmt.Errorf("compute SM2 digest for the UKey CSR: %w", err)
		}
		// P1 bare signature: the UKey signs the SM2 e-value digest directly.
		raw, err := sdfapi.UKeyECCSign(handle, keyIndex, digest)
		if err != nil {
			return nil, err
		}
		return sm2RawSignatureToASN1(raw)
	}
	return CreateCSR(sign, pub, DeviceCertSubject(serial, keyIndex))
}

// InstallDeviceCert implements steps 4 and 5 of doc.go: it checks that
// certDER certifies exactly the key stored in the slot and that it chains to
// rootCertPath, writes the certificate into the UKey container, reads it back
// byte for byte and returns the binding that pins its SM3 fingerprint. It is
// the entry point for a certificate issued by an external CA. rootCertPath is
// required because login later verifies the certificate against the same
// root, so installing a certificate that does not chain to it would only
// produce a binding that can never authenticate.
func InstallDeviceCert(
	handle unsafe.Pointer, serial string, keyIndex uint32,
	pubXY, certDER []byte, rootCertPath string,
) (string, error) {
	if err := validateSerial(serial); err != nil {
		return "", err
	}
	if rootCertPath == "" {
		return "", fmt.Errorf("a CA certificate is required to verify the device certificate")
	}
	cert, err := gmx509.ParseCertificate(certDER)
	if err != nil {
		if errors.Is(err, gmx509.ErrNotSM2Key) {
			return "", fmt.Errorf("device certificate does not carry an SM2 public key: %w", err)
		}
		return "", fmt.Errorf("parse device certificate: %w", err)
	}
	pub, err := parseSM2PublicKey(pubXY)
	if err != nil {
		return "", err
	}
	if !bytes.Equal(cert.PubXY, pub) {
		return "", fmt.Errorf("device certificate public key does not match the UKey key slot")
	}
	roots, err := rootCerts(rootCertPath)
	if err != nil {
		return "", err
	}
	if err := gmx509.VerifyChain(cert, roots, time.Now()); err != nil {
		return "", fmt.Errorf("device certificate is not trusted: %w", err)
	}
	container := CertContainerName(keyIndex)
	if err := sdfapi.UKeyContainerWriteECCCert(handle, sdfapi.UKeyCertSign, container, certDER); err != nil {
		return "", fmt.Errorf("write certificate to UKey container %q: %w", container, err)
	}
	stored, err := sdfapi.UKeyContainerRead(handle, sdfapi.UKeyCertSign, container)
	if err != nil {
		return "", fmt.Errorf("read back certificate from UKey container %q: %w", container, err)
	}
	if !bytes.Equal(stored, certDER) {
		return "", fmt.Errorf("certificate read back from UKey container %q differs from the installed one", container)
	}
	return FormatBinding(serial, keyIndex, CertFingerprint(certDER))
}
