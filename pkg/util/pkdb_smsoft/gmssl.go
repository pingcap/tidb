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

package smsoft

/*
#cgo CFLAGS: -I${SRCDIR}/gmssl-libs/include
#include <string.h>
#include <gmssl/sm2.h>
#include <gmssl/sm2_z256.h>
#include <gmssl/sm3.h>
#include <gmssl/sm4.h>

// sm3_sum computes the SM3 digest of data in one shot.
static void sm3_sum(unsigned char dgst[32], const unsigned char *data, size_t datalen) {
	SM3_CTX ctx;
	memset(&ctx, 0, sizeof(ctx));
	sm3_init(&ctx);
	if (datalen > 0) {
		sm3_update(&ctx, data, datalen);
	}
	sm3_finish(&ctx, dgst);
}

// sm3_hmac computes the HMAC-SM3 of data under key in one shot.
static void sm3_hmac(unsigned char mac[32], const unsigned char *key, size_t keylen,
		const unsigned char *data, size_t datalen) {
	SM3_HMAC_CTX ctx;
	memset(&ctx, 0, sizeof(ctx));
	sm3_hmac_init(&ctx, key, keylen);
	if (datalen > 0) {
		sm3_hmac_update(&ctx, data, datalen);
	}
	sm3_hmac_finish(&ctx, mac);
}

// sm2_valid_xy reports whether the 64-byte X||Y coordinates form a point on
// the SM2 curve.
static int sm2_valid_xy(const unsigned char *pub_xy) {
	SM2_Z256_POINT point;
	memset(&point, 0, sizeof(point));
	if (sm2_z256_point_from_bytes(&point, pub_xy) != 1) {
		return 0;
	}
	return sm2_z256_point_is_on_curve(&point) == 1;
}

// sm2_digest_message computes the standard SM2 e-value
// SM3(ZA || message) for the public key in pub_xy, using the default SM2
// user ID, so callers can hand it to a signer that signs the e-value
// directly.
static int sm2_digest_message(unsigned char dgst[32], const unsigned char *pub_xy,
		const unsigned char *msg, size_t msglen) {
	SM2_Z256_POINT point;
	unsigned char za[32];
	SM3_CTX ctx;
	memset(&point, 0, sizeof(point));
	memset(&ctx, 0, sizeof(ctx));
	if (sm2_z256_point_from_bytes(&point, pub_xy) != 1) {
		return 0;
	}
	if (sm2_z256_point_is_on_curve(&point) != 1) {
		return 0;
	}
	if (sm2_compute_z(za, &point, "1234567812345678", 16) != 1) {
		return 0;
	}
	sm3_init(&ctx);
	sm3_update(&ctx, za, 32);
	sm3_update(&ctx, msg, msglen);
	sm3_finish(&ctx, dgst);
	return 1;
}

// sm2_verify_xy loads an SM2 public key from affine coordinates, checks that
// it is a valid curve point and verifies a DER-encoded SM2 signature over
// the 32-byte digest. The digest is used as the SM2 e-value directly: GmSSL
// does not hash it or prepend a ZA value, matching the callers that compute
// the e-value themselves.
static int sm2_verify_xy(const unsigned char *pub_xy, const unsigned char *dgst,
		const unsigned char *sig, size_t siglen) {
	SM2_Z256_POINT point;
	SM2_KEY key;
	memset(&point, 0, sizeof(point));
	memset(&key, 0, sizeof(key));
	if (sm2_z256_point_from_bytes(&point, pub_xy) != 1) {
		return 0;
	}
	if (sm2_z256_point_is_on_curve(&point) != 1) {
		return 0;
	}
	if (sm2_key_set_public_key(&key, &point) != 1) {
		return 0;
	}
	return sm2_verify(&key, dgst, sig, siglen) == 1;
}
*/
import "C"

import (
	"crypto/cipher"
	"encoding/asn1"
	"fmt"
	"hash"
	"math/big"
	"unsafe"
)

// sm3Hash adapts a by-value SM3_CTX to the hash.Hash interface. The context
// lives in a value field, so copying the struct snapshots the running state;
// Sum finishes a copy and leaves the original writable.
type sm3Hash struct {
	ctx C.SM3_CTX
}

// NewSM3 returns a hash.Hash computing SM3 digests.
func NewSM3() hash.Hash {
	h := &sm3Hash{}
	h.Reset()
	return h
}

func (h *sm3Hash) Write(p []byte) (int, error) {
	if len(p) > 0 {
		C.sm3_update(&h.ctx, (*C.uchar)(unsafe.Pointer(&p[0])), C.size_t(len(p)))
	}
	return len(p), nil
}

func (h *sm3Hash) Sum(b []byte) []byte {
	var dgst [32]byte
	snapshot := h.ctx
	C.sm3_finish(&snapshot, (*C.uchar)(unsafe.Pointer(&dgst[0])))
	return append(b, dgst[:]...)
}

func (h *sm3Hash) Reset() {
	C.sm3_init(&h.ctx)
}

func (h *sm3Hash) Size() int {
	return SM3Size
}

func (h *sm3Hash) BlockSize() int {
	return sm3BlockSize
}

// Sum returns the SM3 digest of data.
func Sum(data []byte) []byte {
	var dgst [32]byte
	if len(data) > 0 {
		C.sm3_sum((*C.uchar)(unsafe.Pointer(&dgst[0])),
			(*C.uchar)(unsafe.Pointer(&data[0])), C.size_t(len(data)))
	} else {
		C.sm3_sum((*C.uchar)(unsafe.Pointer(&dgst[0])), nil, 0)
	}
	return dgst[:]
}

// HMACSM3 computes the HMAC-SM3 message authentication code of data. GmSSL
// accepts keys of 16 to 64 bytes, so keys outside that range go through the
// standard HMAC key preprocessing first: longer keys are hashed to one
// digest and shorter keys are zero-padded. Both produce the same effective
// key HMAC is defined over, so the result is the standard HMAC-SM3 for
// every key length.
func HMACSM3(key, data []byte) ([]byte, error) {
	if len(key) > 64 {
		key = Sum(key)
	} else if len(key) < 16 {
		padded := make([]byte, 16)
		copy(padded, key)
		key = padded
	}
	var mac [32]byte
	var dataPtr *C.uchar
	if len(data) > 0 {
		dataPtr = (*C.uchar)(unsafe.Pointer(&data[0]))
	}
	C.sm3_hmac((*C.uchar)(unsafe.Pointer(&mac[0])),
		(*C.uchar)(unsafe.Pointer(&key[0])), C.size_t(len(key)),
		dataPtr, C.size_t(len(data)))
	return mac[:], nil
}

// sm4Block adapts two SM4_KEY schedules (one per direction, because a GmSSL
// key schedule is single-direction) to cipher.Block.
type sm4Block struct {
	encrypt C.SM4_KEY
	decrypt C.SM4_KEY
}

// NewSM4Block returns an SM4 block cipher for the 16-byte key.
func NewSM4Block(key []byte) (cipher.Block, error) {
	if len(key) != 16 {
		return nil, fmt.Errorf("smsoft: SM4 key must be 16 bytes, got %d", len(key))
	}
	b := &sm4Block{}
	C.sm4_set_encrypt_key(&b.encrypt, (*C.uchar)(unsafe.Pointer(&key[0])))
	C.sm4_set_decrypt_key(&b.decrypt, (*C.uchar)(unsafe.Pointer(&key[0])))
	return b, nil
}

func (b *sm4Block) BlockSize() int {
	return 16
}

func (b *sm4Block) Encrypt(dst, src []byte) {
	C.sm4_encrypt(&b.encrypt, (*C.uchar)(unsafe.Pointer(&src[0])), (*C.uchar)(unsafe.Pointer(&dst[0])))
}

func (b *sm4Block) Decrypt(dst, src []byte) {
	// SM4 decryption runs the same block function over the decryption key
	// schedule (the standard SM4 equivalent of a decryption primitive).
	C.sm4_encrypt(&b.decrypt, (*C.uchar)(unsafe.Pointer(&src[0])), (*C.uchar)(unsafe.Pointer(&dst[0])))
}

// SM2ValidatePublicKey reports whether pubXY (64 bytes, X||Y) is a point on
// the SM2 curve.
func SM2ValidatePublicKey(pubXY []byte) error {
	if len(pubXY) != 64 {
		return fmt.Errorf("SM2 public key must be 64 bytes, got %d", len(pubXY))
	}
	if C.sm2_valid_xy((*C.uchar)(unsafe.Pointer(&pubXY[0]))) != 1 {
		return fmt.Errorf("SM2 public key is not a valid point on the SM2 curve")
	}
	return nil
}

// SM2VerifyRS verifies the SM2 signature (r, s) over the 32-byte digest e
// with the public key pubXY (64 bytes, X||Y). The digest is the SM2 e-value:
// it is not hashed again and no ZA value is prepended.
func SM2VerifyRS(pubXY, e []byte, r, s *big.Int) bool {
	if len(pubXY) != 64 || len(e) != 32 || r == nil || s == nil || r.Sign() <= 0 || s.Sign() <= 0 {
		return false
	}
	sig, err := asn1.Marshal(struct {
		R, S *big.Int
	}{r, s})
	if err != nil {
		return false
	}
	return C.sm2_verify_xy((*C.uchar)(unsafe.Pointer(&pubXY[0])),
		(*C.uchar)(unsafe.Pointer(&e[0])),
		(*C.uchar)(unsafe.Pointer(&sig[0])),
		C.size_t(len(sig))) == 1
}

// SM2Digest computes the standard SM2 message digest e = SM3(ZA || message)
// with the default user ID, where ZA is the Z-value of pubXY. Callers hand
// the result to a signer that signs the e-value directly.
func SM2Digest(pubXY, message []byte) ([]byte, error) {
	if len(pubXY) != 64 {
		return nil, fmt.Errorf("smsoft: SM2 public key must be 64 bytes, got %d", len(pubXY))
	}
	dgst := make([]byte, 32)
	msg := message
	if len(msg) == 0 {
		msg = nil // avoid taking the address of an empty slice
	}
	if C.sm2_digest_message((*C.uchar)(unsafe.Pointer(&dgst[0])),
		(*C.uchar)(unsafe.Pointer(&pubXY[0])),
		(*C.uchar)(unsafe.Pointer(&msg[0])),
		C.size_t(len(message))) != 1 {
		return nil, fmt.Errorf("smsoft: compute SM2 digest")
	}
	return dgst, nil
}
