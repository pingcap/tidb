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
	"encoding/asn1"
	"encoding/base64"
	"fmt"
	"math/big"
	"strconv"
	"strings"

	smsoft "github.com/pingcap/tidb/pkg/util/pkdb_smsoft"
)

const (
	// bindingPrefix versions the authentication string format. Bump it when the
	// meaning of the fields changes.
	bindingPrefix     = "ukey1"
	bindingFieldCount = 4
	maxBindingLength  = 256
	maxSerialLength   = 64
	maxKeyIndex       = 65535
)

// binding is the credential stored in mysql.user.authentication_string. It
// selects one key slot on one UKey by serial number and pins the fingerprint of
// the device certificate issued for that slot by the local root CA. The
// certificate itself lives in the UKey container; the fingerprint is what stops
// another device that reports the same serial number from authenticating.
type binding struct {
	serial   string
	keyIndex uint32
	certFP   []byte
}

func validateSerial(serial string) error {
	if serial == "" {
		return fmt.Errorf("UKey serial number is empty")
	}
	if len(serial) > maxSerialLength {
		return fmt.Errorf("UKey serial number is longer than %d bytes", maxSerialLength)
	}
	for i := 0; i < len(serial); i++ {
		c := serial[i]
		if c < 0x21 || c > 0x7e || c == ':' {
			return fmt.Errorf("UKey serial number contains an unsupported character")
		}
	}
	return nil
}

// parseBinding implements step 7 of doc.go: it validates and decodes the
// authentication string. The format is
// ukey1:<serial>:<key-index>:<base64url(SM3(certificate))>.
func parseBinding(authString string) (*binding, error) {
	if authString == "" {
		return nil, fmt.Errorf("account is not bound to a UKey")
	}
	if len(authString) > maxBindingLength {
		return nil, fmt.Errorf("UKey binding is longer than %d bytes", maxBindingLength)
	}
	parts := strings.Split(authString, ":")
	if len(parts) != bindingFieldCount || parts[0] != bindingPrefix {
		return nil, fmt.Errorf("UKey binding must have the form %q",
			bindingPrefix+":<serial>:<key-index>:<certificate-fingerprint>")
	}
	if err := validateSerial(parts[1]); err != nil {
		return nil, err
	}
	keyIndex, err := strconv.ParseUint(parts[2], 10, 16)
	if err != nil {
		return nil, fmt.Errorf("UKey key index must be a decimal number between 0 and %d", maxKeyIndex)
	}
	fingerprint, err := base64.RawURLEncoding.DecodeString(parts[3])
	if err != nil {
		return nil, fmt.Errorf("UKey certificate fingerprint is not valid base64")
	}
	if len(fingerprint) != smsoft.SM3Size {
		return nil, fmt.Errorf("UKey certificate fingerprint must be %d bytes", smsoft.SM3Size)
	}
	return &binding{serial: parts[1], keyIndex: uint32(keyIndex), certFP: fingerprint}, nil
}

// FormatBinding builds the authentication string persisted in step 5 of
// doc.go: ukey1:<serial>:<key-index>:<base64url(SM3(cert))>.
func FormatBinding(serial string, keyIndex uint32, fingerprint []byte) (string, error) {
	if err := validateSerial(serial); err != nil {
		return "", err
	}
	if keyIndex > maxKeyIndex {
		return "", fmt.Errorf("UKey key index must be between 0 and %d", maxKeyIndex)
	}
	if len(fingerprint) != smsoft.SM3Size {
		return "", fmt.Errorf("UKey certificate fingerprint must be %d bytes", smsoft.SM3Size)
	}
	s := bindingPrefix + ":" + serial + ":" + strconv.FormatUint(uint64(keyIndex), 10) + ":" +
		base64.RawURLEncoding.EncodeToString(fingerprint)
	if len(s) > maxBindingLength {
		return "", fmt.Errorf("UKey binding is longer than %d bytes", maxBindingLength)
	}
	return s, nil
}

// parseSM2PublicKey validates that pubXY is a point on the SM2 curve.
func parseSM2PublicKey(pubXY []byte) ([]byte, error) {
	if err := smsoft.SM2ValidatePublicKey(pubXY); err != nil {
		return nil, fmt.Errorf("UKey public %w", err)
	}
	return pubXY, nil
}

// sm2RawSignatureToRS splits the vendor r||s signature (followed by padding)
// into its two components, which are fixed-width big-endian integers in the
// vendor output.
func sm2RawSignatureToRS(raw []byte) (r, s *big.Int, err error) {
	if len(raw) < 2*challengeLength {
		return nil, nil, fmt.Errorf("UKey signature must be at least %d bytes", 2*challengeLength)
	}
	r = new(big.Int).SetBytes(raw[:challengeLength])
	s = new(big.Int).SetBytes(raw[challengeLength : 2*challengeLength])
	if r.Sign() <= 0 || s.Sign() <= 0 {
		return nil, nil, fmt.Errorf("UKey returned an invalid signature")
	}
	return r, s, nil
}

// sm2RawSignatureToASN1 converts the vendor r||s signature (followed by
// padding) to the ASN.1 DER form used by X.509 and PKCS#10. Both components
// are fixed-width big-endian integers in the vendor output.
func sm2RawSignatureToASN1(raw []byte) ([]byte, error) {
	r, s, err := sm2RawSignatureToRS(raw)
	if err != nil {
		return nil, err
	}
	return asn1.Marshal(struct{ R, S *big.Int }{R: r, S: s})
}

// verifyBindingSignature implements step 13 of doc.go: it checks that the
// UKey signature over the challenge was produced by the private key of the
// given public key. The vendor library signs the challenge directly as the
// SM2 e-value, without hashing it or prepending the default SM2 user ID, so
// the same e-value is verified here.
func verifyBindingSignature(pubXY, challenge, signature []byte) error {
	if len(challenge) != challengeLength {
		return fmt.Errorf("UKey challenge must be %d bytes", challengeLength)
	}
	r, s, err := sm2RawSignatureToRS(signature)
	if err != nil {
		return err
	}
	if !smsoft.SM2VerifyRS(pubXY, challenge, r, s) {
		return fmt.Errorf("UKey signature does not match the UKey certificate")
	}
	return nil
}
