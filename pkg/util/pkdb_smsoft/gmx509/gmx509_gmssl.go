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

//go:build cgo

package gmx509

/*
// The X509_KEY layout in gmssl/x509_key.h depends on the ENABLE_SM9,
// ENABLE_SECP256R1, ENABLE_LMS, ENABLE_XMSS, ENABLE_SPHINCS and ENABLE_KYBER
// build options, and the installed headers do not record which options the
// library was built with. GmSSL's default CMake configuration and
// gmssl-build.sh both leave these options ON, so the same defines must be
// given here to make sizeof(X509_KEY) match the linked library; a mismatch
// makes library calls such as x509_key_set_sm2_key memset past
// Go-allocated X509_KEY values and corrupt memory. gmx509_abi_probe below
// fails fast if the library was built with additional union members.
#cgo CFLAGS: -I${SRCDIR}/../gmssl-libs/include -DENABLE_SM9 -DENABLE_SECP256R1 -DENABLE_LMS -DENABLE_XMSS -DENABLE_SPHINCS -DENABLE_KYBER
#include <string.h>
#include <time.h>
#include <limits.h>
#include <gmssl/sm2.h>
#include <gmssl/sm2_z256.h>
#include <gmssl/x509.h>
#include <gmssl/x509_alg.h>
#include <gmssl/x509_req.h>
#include <gmssl/x509_key.h>
#include <gmssl/x509_ext.h>

#define GMX509_DER_MAX 1024
#define GMX509_NAME_MAX 256

// gmx509_abi_probe checks that the library's X509_KEY is not larger than
// the one these headers see. x509_key_set_sm2_key zeroes the whole
// library-side struct, so any zero appearing past our sizeof(X509_KEY)
// (the buffer is pre-filled with 0xAA) means the library has extra union
// members and every Go-held X509_KEY is too small.
static int gmx509_abi_probe(void) {
	static unsigned char buf[262144];
	SM2_KEY sm2_key;
	size_t guard = sizeof(X509_KEY);
	memset(buf, 0xAA, sizeof(buf));
	memset(&sm2_key, 0, sizeof(sm2_key));
	if (x509_key_set_sm2_key((X509_KEY *)buf, &sm2_key) != 1) {
		return 0;
	}
	for (size_t i = guard; i < guard + 4096; i++) {
		if (buf[i] != 0xAA) {
			return 0;
		}
	}
	return 1;
}

static int gmx509_is_sm2_key(const X509_KEY *key) {
	return key->algor == OID_ec_public_key && key->algor_param == OID_sm2;
}

// gmx509_pub_to_key loads a 64-byte X||Y public key into an X509_KEY after
// checking it is a valid curve point.
static int gmx509_pub_to_key(X509_KEY *x509_key, const unsigned char pub_xy[64]) {
	SM2_KEY sm2_key;
	SM2_Z256_POINT point;
	memset(x509_key, 0, sizeof(*x509_key));
	memset(&sm2_key, 0, sizeof(sm2_key));
	memset(&point, 0, sizeof(point));
	if (sm2_z256_point_from_bytes(&point, pub_xy) != 1) return -1;
	if (sm2_z256_point_is_on_curve(&point) != 1) return -1;
	if (sm2_key_set_public_key(&sm2_key, &point) != 1) return -1;
	if (x509_key_set_sm2_key(x509_key, &sm2_key) != 1) return -1;
	return 1;
}

// gmx509_key_pub64 writes the public key of an X509_KEY as 64-byte X||Y.
static int gmx509_key_pub64(const X509_KEY *key, unsigned char pub64[64]) {
	if (!gmx509_is_sm2_key(key)) return -1;
	if (sm2_z256_point_to_bytes(&key->u.sm2_key.public_key, pub64) != 1) return -1;
	return 1;
}

// gmx509_generate generates an SM2 key pair into key and writes the public
// key as 64-byte X||Y.
static int gmx509_generate(X509_KEY *key, unsigned char pub64[64]) {
	SM2_KEY sm2_key;
	memset(&sm2_key, 0, sizeof(sm2_key));
	if (sm2_key_generate(&sm2_key) != 1) return -1;
	if (sm2_z256_point_to_bytes(&sm2_key.public_key, pub64) != 1) return -1;
	if (x509_key_set_sm2_key(key, &sm2_key) != 1) return -1;
	return 1;
}

// gmx509_parse_private parses a PKCS #8 PrivateKeyInfo or a SEC 1
// ECPrivateKey SM2 private key.
static int gmx509_parse_private(X509_KEY *key, const unsigned char *der, size_t derlen) {
	const unsigned char *in = der;
	size_t inlen = derlen;
	const unsigned char *attrs;
	size_t attrslen;
	memset(key, 0, sizeof(*key));
	if (x509_private_key_info_from_der(key, &attrs, &attrslen, &in, &inlen) != 1) {
		in = der;
		inlen = derlen;
		if (ec_private_key_from_der(key, OID_undef, &in, &inlen) != 1) return -1;
	}
	if (!gmx509_is_sm2_key(key)) return -1;
	return 1;
}

// gmx509_private_to_pkcs8 writes the private key as PKCS #8 DER.
static int gmx509_private_to_pkcs8(const X509_KEY *key, unsigned char *out, size_t *outlen) {
	unsigned char *p = out;
	*outlen = 0;
	if (x509_private_key_info_to_der(key, &p, outlen) != 1) return -1;
	return 1;
}

// gmx509_sign_message signs msg with standard SM2 with SM3 (ZA with the
// default user ID) and returns the DER-encoded signature.
static int gmx509_sign_message(const X509_KEY *key, const unsigned char *msg, size_t msglen,
		unsigned char *sig, size_t *siglen) {
	SM2_SIGN_CTX ctx;
	memset(&ctx, 0, sizeof(ctx));
	if (!gmx509_is_sm2_key(key)) return -1;
	if (sm2_sign_init(&ctx, &key->u.sm2_key, SM2_DEFAULT_ID, SM2_DEFAULT_ID_LENGTH) != 1) return -1;
	if (msglen && sm2_sign_update(&ctx, msg, msglen) != 1) return -1;
	*siglen = SM2_MAX_SIGNATURE_SIZE;
	if (sm2_sign_finish(&ctx, sig, siglen) != 1) return -1;
	return 1;
}

// gmx509_sign_digest signs the precomputed 32-byte SM2 e-value in dgst
// directly (no ZA, no hashing), the way the UKey device signs a challenge,
// and returns the DER-encoded signature.
static int gmx509_sign_digest(const X509_KEY *key, const unsigned char *dgst,
		unsigned char *sig, size_t *siglen) {
	if (!gmx509_is_sm2_key(key)) return -1;
	*siglen = SM2_MAX_SIGNATURE_SIZE;
	return sm2_sign(&key->u.sm2_key, dgst, sig, siglen);
}

// gmx509_build_name assembles an X.509 Name DER from a common name and an
// optional organizational unit. NULL means the attribute is absent.
static int gmx509_build_name(unsigned char *out, size_t *outlen,
		const char *cn, const char *ou) {
	return x509_name_set(out, outlen, GMX509_NAME_MAX, NULL, NULL, NULL, NULL, ou, cn);
}

// gmx509_name_cn_ou extracts the common name and the first organizational
// unit from a Name DER. NULL outputs are skipped.
static int gmx509_name_cn_ou(const unsigned char *name, size_t namelen,
		const unsigned char **cn, size_t *cnlen,
		const unsigned char **ou, size_t *oulen) {
	int tag;
	if (cn) {
		if (x509_name_get_common_name(name, namelen, &tag, cn, cnlen) != 1) return -1;
	}
	if (ou) {
		if (x509_name_get_value_by_type(name, namelen, OID_at_organizational_unit_name,
				&tag, ou, oulen) != 1) {
			*ou = NULL;
			*oulen = 0;
		}
	}
	return 1;
}

// gmx509_cert_sign issues a certificate: BasicConstraints and KeyUsage
// extensions are emitted to mirror what the pure-Go backend writes.
static int gmx509_cert_sign(
		int is_ca, int key_usage,
		const unsigned char *serial, size_t serial_len,
		const unsigned char *issuer, size_t issuer_len,
		time_t not_before, time_t not_after,
		const unsigned char *subject, size_t subject_len,
		const unsigned char pub_xy[64],
		X509_KEY *sign_key,
		unsigned char *out, size_t *outlen) {
	X509_KEY subject_key;
	unsigned char exts[256];
	size_t extslen = 0;
	unsigned char *p = out;
	if (gmx509_pub_to_key(&subject_key, pub_xy) != 1) return -1;
	// The serial number must be a positive integer of at most 20 bytes
	// (RFC 5280 section 4.1.2.2) with no sign padding, which also keeps the
	// certificate well below the GMX509_DER_MAX output buffer.
	if (serial_len == 0 || serial_len > 20 || serial[0] == 0x00 || (serial[0] & 0x80) != 0) return -1;
	if (key_usage) {
		if (x509_exts_add_key_usage(exts, &extslen, sizeof(exts), X509_critical, key_usage) != 1) return -1;
	}
	if (x509_exts_add_basic_constraints(exts, &extslen, sizeof(exts), X509_critical, is_ca ? 1 : 0, -1) != 1) return -1;
	*outlen = 0;
	if (x509_cert_sign_to_der(
		X509_version_v3,
		serial, serial_len,
		OID_sm2sign_with_sm3,
		issuer, issuer_len,
		not_before, not_after,
		subject, subject_len,
		&subject_key,
		NULL, 0,
		NULL, 0,
		exts, extslen,
		sign_key, SM2_DEFAULT_ID, SM2_DEFAULT_ID_LENGTH,
		&p, outlen) != 1) return -1;
	return 1;
}

// gmx509_cert_parse extracts the subject, public key and validity window of
// a certificate. The subject Name DER is returned for later field access.
// Returns -2 when the certificate parses but does not use SM2 with SM3, so
// the caller can report a non-SM2 certificate distinctly from a malformed
// one.
static int gmx509_cert_parse(const unsigned char *cert, size_t certlen,
		const unsigned char **subject, size_t *subject_len,
		unsigned char pub64[64],
		time_t *not_before, time_t *not_after) {
	X509_KEY pub;
	int version, inner_sig_algor, sig_algor;
	const unsigned char *serial;
	size_t serial_len;
	const unsigned char *issuer;
	size_t issuer_len;
	const unsigned char *exts;
	size_t exts_len;
	memset(&pub, 0, sizeof(pub));
	if (x509_cert_get_details(cert, certlen,
			&version, &serial, &serial_len, &inner_sig_algor,
			&issuer, &issuer_len,
			not_before, not_after,
			subject, subject_len,
			&pub,
			NULL, NULL, NULL, NULL,
			&exts, &exts_len,
			&sig_algor, NULL, NULL) != 1) return -1;
	if (inner_sig_algor != OID_sm2sign_with_sm3 || sig_algor != OID_sm2sign_with_sm3) return -2;
	if (!gmx509_is_sm2_key(&pub)) return -2;
	if (gmx509_key_pub64(&pub, pub64) != 1) return -1;
	return 1;
}

// gmx509_exts_policy checks the extension policy of a UKey protocol
// certificate: only basicConstraints, keyUsage, subjectKeyIdentifier and
// authorityKeyIdentifier may be present, and any other extension must not
// be critical. ca_required is 1 for a root CA certificate, which must carry
// basicConstraints CA=true and, when keyUsage is present, the keyCertSign
// bit; it is 0 for a leaf certificate, which must not claim to be a CA.
// Returns 1 when the policy passes, 0 when it is violated, -1 on error.
static int gmx509_exts_policy(const unsigned char *exts, size_t extslen, int ca_required) {
	const unsigned char *p = exts;
	size_t left = extslen;
	int oid;
	uint32_t nodes[32];
	size_t nodes_cnt;
	int critical;
	const unsigned char *val;
	size_t vlen;
	int have_bc = 0, have_ku = 0, ca = 0, path_len = -1, ku = 0;

	while (left) {
		if (x509_ext_from_der(&oid, nodes, &nodes_cnt, &critical, &val, &vlen, &p, &left) != 1) {
			return -1;
		}
		switch (oid) {
		case OID_ce_basic_constraints:
		case OID_ce_key_usage:
		case OID_ce_subject_key_identifier:
		case OID_ce_authority_key_identifier:
			break;
		default:
			if (critical) {
				return 0;
			}
			break;
		}
	}
	if (x509_exts_get_ext_by_oid(exts, extslen, OID_ce_basic_constraints, &critical, &val, &vlen) == 1) {
		if (x509_basic_constraints_from_der(&ca, &path_len, &val, &vlen) != 1) return -1;
		have_bc = 1;
	}
	if (x509_exts_get_ext_by_oid(exts, extslen, OID_ce_key_usage, &critical, &val, &vlen) == 1) {
		if (x509_key_usage_from_der(&ku, &val, &vlen) != 1) return -1;
		have_ku = 1;
	}
	if (ca_required) {
		if (!have_bc || ca != 1) return 0;
		if (have_ku && !(ku & X509_KU_KEY_CERT_SIGN)) return 0;
	} else if (have_bc && ca == 1) {
		return 0;
	}
	return 1;
}

// gmx509_cert_policy parses cert and applies the UKey protocol policy at
// time now: the validity window plus gmx509_exts_policy (ca_required as
// described there). Returns 1 when the policy passes, 0 on a policy
// violation, -2 when the validity window does not cover now, -1 on error.
static int gmx509_cert_policy(const unsigned char *cert, size_t certlen,
		int ca_required, time_t now) {
	int version, inner_sig_algor, sig_algor;
	const unsigned char *serial;
	size_t serial_len;
	const unsigned char *issuer;
	size_t issuer_len;
	time_t not_before, not_after;
	const unsigned char *subject;
	size_t subject_len;
	const unsigned char *exts;
	size_t exts_len;
	X509_KEY pub;
	const unsigned char *sig;
	size_t siglen;
	int ret;

	memset(&pub, 0, sizeof(pub));
	if (x509_cert_get_details(cert, certlen,
			&version, &serial, &serial_len, &inner_sig_algor,
			&issuer, &issuer_len, &not_before, &not_after,
			&subject, &subject_len, &pub,
			NULL, NULL, NULL, NULL,
			&exts, &exts_len,
			&sig_algor, &sig, &siglen) != 1) return -1;
	if (x509_validity_check(not_before, not_after, now, INT_MAX) != 1) return -2;
	ret = gmx509_exts_policy(exts, exts_len, ca_required);
	return ret;
}

// gmx509_sig_is_sm2_der reports whether sig is a well-formed DER-encoded
// SM2 signature: an ASN.1 SEQUENCE of the INTEGERs r and s within the SM2
// signature size limit, with no trailing data.
static int gmx509_sig_is_sm2_der(const unsigned char *sig, size_t siglen) {
	SM2_SIGNATURE sm2_sig;
	const unsigned char *in = sig;
	size_t inlen = siglen;
	if (siglen == 0 || siglen > SM2_MAX_SIGNATURE_SIZE) return 0;
	memset(&sm2_sig, 0, sizeof(sm2_sig));
	if (sm2_signature_from_der(&sm2_sig, &in, &inlen) != 1) return 0;
	return inlen == 0;
}

// gmx509_cert_verify checks that cert is issued and signed by cacert.
static int gmx509_cert_verify(const unsigned char *cert, size_t certlen,
		const unsigned char *cacert, size_t cacertlen) {
	return x509_cert_verify_by_ca_cert(cert, certlen, cacert, cacertlen,
		SM2_DEFAULT_ID, SM2_DEFAULT_ID_LENGTH);
}

// gmx509_csr_parse extracts the subject Name DER and public key of a PKCS
// #10 request. Returns -2 when the request parses but does not carry an
// SM2 key, so the caller can report a non-SM2 request distinctly from a
// malformed one.
static int gmx509_csr_parse(const unsigned char *csr, size_t csrlen,
		const unsigned char **subject, size_t *subject_len,
		unsigned char pub64[64]) {
	X509_KEY pub;
	int version, sig_algor;
	const unsigned char *attrs;
	size_t attrslen;
	const unsigned char *sig;
	size_t siglen;
	memset(&pub, 0, sizeof(pub));
	if (x509_req_get_details(csr, csrlen, &version,
			subject, subject_len, &pub,
			&attrs, &attrslen, &sig_algor, &sig, &siglen) != 1) return -1;
	if (sig_algor != OID_sm2sign_with_sm3) return -2;
	if (!gmx509_is_sm2_key(&pub)) return -2;
	if (gmx509_key_pub64(&pub, pub64) != 1) return -1;
	return 1;
}

// gmx509_csr_verify checks the self-signature of a PKCS #10 request.
static int gmx509_csr_verify(const unsigned char *csr, size_t csrlen) {
	return x509_req_verify(csr, csrlen, SM2_DEFAULT_ID, SM2_DEFAULT_ID_LENGTH);
}

// gmx509_req_info assembles the CertificationRequestInfo DER for a subject
// and public key, with no attributes.
static int gmx509_req_info(const unsigned char *subject, size_t subject_len,
		const unsigned char pub_xy[64], unsigned char *out, size_t *outlen) {
	X509_KEY pub;
	unsigned char attrs[1];
	unsigned char *p = out;
	if (gmx509_pub_to_key(&pub, pub_xy) != 1) return -1;
	*outlen = 0;
	if (x509_request_info_to_der(X509_version_v1, subject, subject_len, &pub,
			attrs, 0, &p, outlen) != 1) return -1;
	return 1;
}

// gmx509_req_wrap wraps a signed CertificationRequestInfo into the full
// CertificationRequest: SEQUENCE { info, signatureAlgorithm, BIT STRING sig }.
static int gmx509_req_wrap(const unsigned char *info, size_t infolen,
		const unsigned char *sig, size_t siglen,
		unsigned char *out, size_t *outlen) {
	unsigned char alg[64];
	unsigned char *alg_p = alg;
	size_t alg_len = 0;
	unsigned char bits[SM2_MAX_SIGNATURE_SIZE + 8];
	unsigned char *bits_p = bits;
	size_t bits_len = 0;
	unsigned char *p = out;
	size_t len = 0;
	if (infolen + SM2_MAX_SIGNATURE_SIZE + 128 > GMX509_DER_MAX) return -1;
	// The signature comes from a caller-supplied callback: bound it before
	// the DER encoding writes it into the bits buffer.
	if (siglen == 0 || siglen > SM2_MAX_SIGNATURE_SIZE) return -1;
	if (x509_signature_algor_to_der(OID_sm2sign_with_sm3, &alg_p, &alg_len) != 1) return -1;
	if (asn1_bit_octets_to_der(sig, siglen, &bits_p, &bits_len) != 1) return -1;
	if (asn1_sequence_header_to_der(infolen + alg_len + bits_len, &p, &len) != 1) return -1;
	memcpy(p, info, infolen);
	memcpy(p + infolen, alg, alg_len);
	memcpy(p + infolen + alg_len, bits, bits_len);
	*outlen = len + infolen + alg_len + bits_len;
	return 1;
}
*/
import "C"

import (
	"fmt"
	"time"
	"unsafe"
)

func init() {
	if C.gmx509_abi_probe() != 1 {
		panic("gmx509: GmSSL ABI mismatch: the linked libgmssl was built with a larger X509_KEY than the cgo flags expect (ENABLE_SM9/SECP256R1/LMS/XMSS/SPHINCS/KYBER layout options). Build GmSSL with `make gmssl-build` or the default CMake configuration")
	}
}

// PrivateKey is an SM2 private key for CA operations, held as a GmSSL
// X509_KEY. The type only contains fixed-size C arrays, so it is safe to
// keep it in Go memory and pass its address to C.
type PrivateKey struct {
	key C.X509_KEY
}

// GenerateSM2KeyPair returns a fresh SM2 key pair.
func GenerateSM2KeyPair() (*PrivateKey, error) {
	k := &PrivateKey{}
	var pubXY [64]byte
	if C.gmx509_generate(&k.key, (*C.uchar)(unsafe.Pointer(&pubXY[0]))) != 1 {
		return nil, fmt.Errorf("gmx509: generate SM2 key")
	}
	return k, nil
}

// ParsePrivateKey parses a PKCS #8 PrivateKeyInfo (or a SEC 1 ECPrivateKey)
// SM2 private key.
func ParsePrivateKey(der []byte) (*PrivateKey, error) {
	k := &PrivateKey{}
	if len(der) == 0 {
		return nil, fmt.Errorf("%w: empty private key", ErrNotSM2Key)
	}
	if C.gmx509_parse_private(&k.key, (*C.uchar)(unsafe.Pointer(&der[0])), C.size_t(len(der))) != 1 {
		return nil, fmt.Errorf("%w: cannot parse as PKCS #8 or SEC 1 SM2 key", ErrNotSM2Key)
	}
	return k, nil
}

// PKCS8DER returns the key in PKCS #8 PrivateKeyInfo DER.
func (k *PrivateKey) PKCS8DER() ([]byte, error) {
	var out [512]byte
	var outlen C.size_t
	if C.gmx509_private_to_pkcs8(&k.key, (*C.uchar)(unsafe.Pointer(&out[0])), &outlen) != 1 {
		return nil, fmt.Errorf("gmx509: marshal SM2 key")
	}
	return out[:outlen], nil
}

// PubXY returns the public key as 64-byte X||Y coordinates.
func (k *PrivateKey) PubXY() []byte {
	pubXY := make([]byte, 64)
	if C.gmx509_key_pub64(&k.key, (*C.uchar)(unsafe.Pointer(&pubXY[0]))) != 1 {
		return nil
	}
	return pubXY
}

// SignMessage signs msg with standard SM2 with SM3 over the raw message
// (ZA with the default user ID) and returns the DER-encoded signature.
func (k *PrivateKey) SignMessage(message []byte) ([]byte, error) {
	var sig [C.SM2_MAX_SIGNATURE_SIZE]byte
	var siglen C.size_t
	msg := message
	if len(msg) == 0 {
		msg = nil
	}
	if C.gmx509_sign_message(&k.key, (*C.uchar)(safePtr(msg)), C.size_t(len(message)),
		(*C.uchar)(unsafe.Pointer(&sig[0])), &siglen) != 1 {
		return nil, fmt.Errorf("gmx509: SM2 sign")
	}
	return sig[:siglen], nil
}

// SignDigest signs the 32-byte SM2 e-value dgst directly (no ZA value, no
// hashing) and returns the DER-encoded signature, mirroring the raw
// e-value verify side smsoft.SM2VerifyRS and the way the UKey device signs
// a challenge.
func (k *PrivateKey) SignDigest(dgst []byte) ([]byte, error) {
	if len(dgst) != 32 {
		return nil, fmt.Errorf("gmx509: SM2 digest must be 32 bytes, got %d", len(dgst))
	}
	var sig [C.SM2_MAX_SIGNATURE_SIZE]byte
	var siglen C.size_t
	if C.gmx509_sign_digest(&k.key, (*C.uchar)(unsafe.Pointer(&dgst[0])),
		(*C.uchar)(unsafe.Pointer(&sig[0])), &siglen) != 1 {
		return nil, fmt.Errorf("gmx509: SM2 sign digest")
	}
	return sig[:siglen], nil
}

func safePtr(b []byte) unsafe.Pointer {
	if len(b) == 0 {
		return nil
	}
	return unsafe.Pointer(&b[0])
}

func cstr(s string) *C.char {
	if s == "" {
		return nil
	}
	return C.CString(s)
}

func goBytes(p *C.uchar, n C.size_t) []byte {
	if p == nil || n == 0 {
		return nil
	}
	return C.GoBytes(unsafe.Pointer(p), C.int(n))
}

// SignCertificate issues an X.509 certificate for subjectPubXY. The issuer
// name is caSubject, which the CA-side caller takes from its own certificate
// (or from the template itself for a self-signed root).
func SignCertificate(t CertTemplate, subjectPubXY []byte, caKey *PrivateKey, caSubject Subject) ([]byte, error) {
	if len(subjectPubXY) != 64 {
		return nil, fmt.Errorf("gmx509: SM2 public key must be 64 bytes, got %d", len(subjectPubXY))
	}
	if len(t.SerialNumber) == 0 {
		return nil, fmt.Errorf("gmx509: certificate serial number is empty")
	}
	// RFC 5280 section 4.1.2.2: a positive serial number of at most 20
	// bytes. No leading zero bytes and a clear top bit keep the DER INTEGER
	// free of sign padding, and the length bound keeps the DER output far
	// below the fixed-size C buffer.
	if len(t.SerialNumber) > 20 {
		return nil, fmt.Errorf("gmx509: certificate serial number is %d bytes, X.509 allows at most 20", len(t.SerialNumber))
	}
	if t.SerialNumber[0] == 0 {
		return nil, fmt.Errorf("gmx509: certificate serial number must be positive with no leading zero bytes")
	}
	if t.SerialNumber[0]&0x80 != 0 {
		return nil, fmt.Errorf("gmx509: certificate serial number must have its top bit clear")
	}
	subject, subjectLen, err := buildName(t.Subject)
	if err != nil {
		return nil, err
	}
	issuer, issuerLen, err := buildName(caSubject)
	if err != nil {
		return nil, err
	}
	var keyUsage C.int
	if t.KeyUsage&KeyUsageDigitalSignature != 0 {
		keyUsage |= C.X509_KU_DIGITAL_SIGNATURE
	}
	if t.KeyUsage&KeyUsageCertSign != 0 {
		keyUsage |= C.X509_KU_KEY_CERT_SIGN
	}
	var out [C.GMX509_DER_MAX]byte
	var outlen C.size_t
	if C.gmx509_cert_sign(boolToInt(t.IsCA), keyUsage,
		(*C.uchar)(safePtr(t.SerialNumber)), C.size_t(len(t.SerialNumber)),
		(*C.uchar)(safePtr(issuer)), C.size_t(issuerLen),
		C.time_t(t.NotBefore.Unix()), C.time_t(t.NotAfter.Unix()),
		(*C.uchar)(safePtr(subject)), C.size_t(subjectLen),
		(*C.uchar)(unsafe.Pointer(&subjectPubXY[0])),
		&caKey.key, (*C.uchar)(unsafe.Pointer(&out[0])), &outlen) != 1 {
		return nil, fmt.Errorf("gmx509: create certificate")
	}
	return out[:outlen], nil
}

func boolToInt(b bool) C.int {
	if b {
		return 1
	}
	return 0
}

func buildName(subject Subject) ([]byte, int, error) {
	var name [C.GMX509_NAME_MAX]byte
	var nameLen C.size_t
	cn := cstr(subject.CommonName)
	defer C.free(unsafe.Pointer(cn))
	ou := cstr(subject.OrganizationalUnit)
	defer C.free(unsafe.Pointer(ou))
	if C.gmx509_build_name((*C.uchar)(unsafe.Pointer(&name[0])), &nameLen, cn, ou) != 1 {
		return nil, 0, fmt.Errorf("gmx509: build certificate subject")
	}
	return name[:nameLen], int(nameLen), nil
}

func parseSubject(name *C.uchar, nameLen C.size_t) (Subject, error) {
	var cn, ou *C.uchar
	var cnLen, ouLen C.size_t
	if C.gmx509_name_cn_ou(name, nameLen, &cn, &cnLen, &ou, &ouLen) != 1 {
		return Subject{}, fmt.Errorf("gmx509: read certificate subject")
	}
	return Subject{
		CommonName:         string(goBytes(cn, cnLen)),
		OrganizationalUnit: string(goBytes(ou, ouLen)),
	}, nil
}

// ParseCertificate parses an SM2 X.509 certificate.
func ParseCertificate(certDER []byte) (*Certificate, error) {
	if len(certDER) == 0 {
		return nil, fmt.Errorf("gmx509: parse certificate: empty input")
	}
	var pubXY [64]byte
	var subject *C.uchar
	var subjectLen C.size_t
	var notBefore, notAfter C.time_t
	switch C.gmx509_cert_parse((*C.uchar)(unsafe.Pointer(&certDER[0])), C.size_t(len(certDER)),
		&subject, &subjectLen, (*C.uchar)(unsafe.Pointer(&pubXY[0])), &notBefore, &notAfter) {
	case 1:
	case C.int(-2):
		return nil, fmt.Errorf("gmx509: certificate %w", ErrNotSM2Key)
	default:
		return nil, fmt.Errorf("gmx509: parse certificate")
	}
	subjectParsed, err := parseSubject(subject, subjectLen)
	if err != nil {
		return nil, err
	}
	return &Certificate{
		Subject:   subjectParsed,
		PubXY:     pubXY[:],
		NotBefore: time.Unix(int64(notBefore), 0),
		NotAfter:  time.Unix(int64(notAfter), 0),
		Raw:       certDER,
	}, nil
}

// VerifyChain reports whether cert is a valid UKey protocol leaf at now:
// within its validity window, not claiming to be a CA, free of unknown
// critical extensions, and signed by a root certificate that is itself
// within its validity window, carries basicConstraints CA=true with the
// keyCertSign key usage bit when it carries a key usage at all, and has no
// unknown critical extensions either.
func VerifyChain(cert *Certificate, rootDERs [][]byte, now time.Time) error {
	if len(rootDERs) == 0 {
		return fmt.Errorf("gmx509: no root certificates to verify against")
	}
	switch C.gmx509_cert_policy((*C.uchar)(unsafe.Pointer(&cert.Raw[0])), C.size_t(len(cert.Raw)), 0, C.time_t(now.Unix())) {
	case 1:
	case C.int(-2):
		return fmt.Errorf("gmx509: certificate is not trusted: expired or not yet valid")
	case C.int(-1):
		return fmt.Errorf("gmx509: certificate is not trusted: malformed certificate")
	default:
		return fmt.Errorf("gmx509: certificate is not trusted: leaf certificate policy violation")
	}
	for _, rootDER := range rootDERs {
		if len(rootDER) == 0 {
			continue
		}
		if C.gmx509_cert_policy((*C.uchar)(unsafe.Pointer(&rootDER[0])), C.size_t(len(rootDER)), 1, C.time_t(now.Unix())) != 1 {
			continue
		}
		if C.gmx509_cert_verify((*C.uchar)(unsafe.Pointer(&cert.Raw[0])), C.size_t(len(cert.Raw)),
			(*C.uchar)(unsafe.Pointer(&rootDER[0])), C.size_t(len(rootDER))) == 1 {
			return nil
		}
	}
	return fmt.Errorf("gmx509: certificate is not trusted: not signed by a valid configured root")
}

// ParseCertificateRequest parses a PKCS #10 request and checks that it is
// signed by the key it asks to certify, which is the proof of possession a
// CA requires before issuing.
func ParseCertificateRequest(csrDER []byte) (*CertificateRequest, error) {
	if len(csrDER) == 0 {
		return nil, fmt.Errorf("gmx509: parse certificate request: empty input")
	}
	var pubXY [64]byte
	var subject *C.uchar
	var subjectLen C.size_t
	switch C.gmx509_csr_parse((*C.uchar)(unsafe.Pointer(&csrDER[0])), C.size_t(len(csrDER)),
		&subject, &subjectLen, (*C.uchar)(unsafe.Pointer(&pubXY[0]))) {
	case 1:
	case C.int(-2):
		return nil, fmt.Errorf("gmx509: certificate request %w", ErrNotSM2Key)
	default:
		return nil, fmt.Errorf("gmx509: parse certificate request")
	}
	switch C.gmx509_csr_verify((*C.uchar)(unsafe.Pointer(&csrDER[0])), C.size_t(len(csrDER))) {
	case 1:
	default:
		return nil, ErrSelfSignature
	}
	subjectParsed, err := parseSubject(subject, subjectLen)
	if err != nil {
		return nil, err
	}
	return &CertificateRequest{
		Subject: subjectParsed,
		PubXY:   pubXY[:],
	}, nil
}

// CreateCertificateRequest builds a PKCS #10 request for pubXY: the
// CertificationRequestInfo is assembled with the GmSSL C library, signed
// through sign (which must be the private key matching pubXY, running on
// the UKey in the protocol), and wrapped into the full request.
func CreateCertificateRequest(subject Subject, pubXY []byte, sign SignerFunc) ([]byte, error) {
	if sign == nil {
		return nil, fmt.Errorf("gmx509: CSR signer is required")
	}
	if len(pubXY) != 64 {
		return nil, fmt.Errorf("gmx509: SM2 public key must be 64 bytes, got %d", len(pubXY))
	}
	name, nameLen, err := buildName(subject)
	if err != nil {
		return nil, err
	}
	var info [C.GMX509_DER_MAX]byte
	var infoLen C.size_t
	if C.gmx509_req_info((*C.uchar)(safePtr(name)), C.size_t(nameLen),
		(*C.uchar)(unsafe.Pointer(&pubXY[0])), (*C.uchar)(unsafe.Pointer(&info[0])), &infoLen) != 1 {
		return nil, fmt.Errorf("gmx509: build certificate request info")
	}
	sig, err := sign(info[:infoLen])
	if err != nil {
		return nil, fmt.Errorf("gmx509: sign certificate request: %w", err)
	}
	if len(sig) == 0 {
		return nil, fmt.Errorf("gmx509: CSR signer returned an empty signature")
	}
	// The signature comes from a caller-supplied callback, so bound it
	// before it reaches the fixed-size C buffers: a valid SM2 DER signature
	// never exceeds SM2_MAX_SIGNATURE_SIZE.
	if C.gmx509_sig_is_sm2_der((*C.uchar)(unsafe.Pointer(&sig[0])), C.size_t(len(sig))) != 1 {
		return nil, fmt.Errorf("gmx509: CSR signer returned a malformed or oversized SM2 signature")
	}
	var out [C.GMX509_DER_MAX]byte
	var outlen C.size_t
	if C.gmx509_req_wrap((*C.uchar)(unsafe.Pointer(&info[0])), C.size_t(infoLen),
		(*C.uchar)(unsafe.Pointer(&sig[0])), C.size_t(len(sig)),
		(*C.uchar)(unsafe.Pointer(&out[0])), &outlen) != 1 {
		return nil, fmt.Errorf("gmx509: assemble certificate request")
	}
	return out[:outlen], nil
}
