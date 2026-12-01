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

//go:build !cgo

package gmx509

// This file keeps builds with CGO_ENABLED=0 compiling (lint, static
// analysis, cross-tooling): the GmSSL cgo backend is skipped and every
// entry point reports errCGORequired instead. Native GmSSL operation needs
// `go generate ./pkg/util/pkdb_smsoft/...` (or `make gmssl-build`) first;
// see pkg/util/pkdb_smsoft/gmssl-libs/README.md.

import (
	"time"
)

const errCGORequired = "gmx509: the native GmSSL backend requires CGO_ENABLED=1; build with cgo enabled and run `go generate ./pkg/util/pkdb_smsoft/...` (or `make gmssl-build`) first"

// PrivateKey is an SM2 private key for CA operations. With CGO_ENABLED=0 it
// cannot hold a native key, so all operations fail.
type PrivateKey struct{}

// GenerateSM2KeyPair generates a fresh SM2 key pair.
func GenerateSM2KeyPair() (*PrivateKey, error) {
	panic(errCGORequired)
}

// ParsePrivateKey parses a PKCS #8 DER SM2 private key.
func ParsePrivateKey(der []byte) (*PrivateKey, error) {
	panic(errCGORequired)
}

// PKCS8DER returns the PKCS #8 DER encoding of the key.
func (k *PrivateKey) PKCS8DER() ([]byte, error) {
	panic(errCGORequired)
}

// PubXY returns the 64-byte X||Y public key of the key.
func (k *PrivateKey) PubXY() []byte {
	panic(errCGORequired)
}

// SignMessage signs message with the standard SM2 with SM3 signature.
func (k *PrivateKey) SignMessage(message []byte) ([]byte, error) {
	panic(errCGORequired)
}

// SignDigest signs a precomputed 32-byte e-value.
func (k *PrivateKey) SignDigest(dgst []byte) ([]byte, error) {
	panic(errCGORequired)
}

// SignCertificate issues a certificate for subjectPubXY, signed by caKey.
func SignCertificate(t CertTemplate, subjectPubXY []byte, caKey *PrivateKey, caSubject Subject) ([]byte, error) {
	panic(errCGORequired)
}

// ParseCertificate parses an SM2 X.509 certificate.
func ParseCertificate(certDER []byte) (*Certificate, error) {
	panic(errCGORequired)
}

// VerifyChain checks that cert chains to one of the root DER certificates.
func VerifyChain(cert *Certificate, rootDERs [][]byte, now time.Time) error {
	panic(errCGORequired)
}

// ParseCertificateRequest parses a PKCS #10 request and checks its signature.
func ParseCertificateRequest(csrDER []byte) (*CertificateRequest, error) {
	panic(errCGORequired)
}

// CreateCertificateRequest builds and self-signs a PKCS #10 request.
func CreateCertificateRequest(subject Subject, pubXY []byte, sign SignerFunc) ([]byte, error) {
	panic(errCGORequired)
}
