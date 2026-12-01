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

// Package gmx509 provides the SM2 certificate and PKCS #10 certificate
// request assembly used by the UKey authentication protocol: parsing device
// certificates, verifying them against the configured root CA, issuing the
// root and device certificates, and building and parsing CSRs. Public keys
// are carried as 64-byte raw X||Y coordinates, matching how the UKey and the
// smsoft primitive layer see them.
//
// The implementation is the cgo binding of the GmSSL 3.2.0 C library. The
// library is built by `go generate ./pkg/util/pkdb_smsoft/...` (or
// `make gmssl-build`); see the smsoft package documentation. All
// certificates and requests read and write standard DER.
package gmx509

import (
	"errors"
	"time"
)

// Errors reported by both implementations. The sentinel messages are part of
// the API: callers wrap them into user-facing errors and tests assert on
// them.
var (
	// ErrNotSM2Key reports a private key or a public key that is not an SM2
	// key, or a certificate that does not carry one.
	ErrNotSM2Key = errors.New("gmx509: key is not an SM2 key")
	// ErrSelfSignature reports a PKCS #10 request whose self-signature does
	// not verify.
	ErrSelfSignature = errors.New("gmx509: self-signature is invalid")
)

// Subject is the X.509 subject name of the UKey protocol: the device serial
// number as CommonName and the key slot as a single OrganizationalUnit.
type Subject struct {
	CommonName         string
	OrganizationalUnit string
}

// KeyUsage is the set of key-usage bits the UKey protocol issues certificates
// with.
type KeyUsage int

const (
	// KeyUsageDigitalSignature marks keys allowed to sign data, the usage of
	// every UKey device key.
	KeyUsageDigitalSignature KeyUsage = 1 << iota
	// KeyUsageCertSign marks keys allowed to sign certificates, the usage of
	// the root CA key.
	KeyUsageCertSign
)

// CertTemplate describes the certificate to issue.
type CertTemplate struct {
	// SerialNumber is a positive big-endian integer of 1 to 20 bytes with
	// no leading zero bytes and a clear top bit, so the DER encoding needs
	// no sign padding and stays within the X.509 serial number limit
	// (RFC 5280 section 4.1.2.2).
	SerialNumber []byte
	Subject      Subject
	NotBefore    time.Time
	NotAfter     time.Time
	IsCA         bool
	KeyUsage     KeyUsage
}

// Certificate is a parsed SM2 X.509 certificate, reduced to what the UKey
// protocol consumes: the subject, the public key, the validity window and
// the raw DER for the fingerprint.
type Certificate struct {
	Subject   Subject
	PubXY     []byte
	NotBefore time.Time
	NotAfter  time.Time
	Raw       []byte
}

// CertificateRequest is a parsed PKCS #10 certificate request that passed
// its self-signature check.
type CertificateRequest struct {
	Subject Subject
	PubXY   []byte
}

// SignerFunc signs a raw message with standard SM2 with SM3: the digest is
// e = SM3(ZA || message) with the default SM2 user ID, computed over the
// message itself, and the result is the ASN.1 DER-encoded r,s pair. The
// UKey signer implements it by precomputing the digest in software and
// letting the device sign the e-value; a software key signs directly.
type SignerFunc func(message []byte) (signature []byte, err error)
