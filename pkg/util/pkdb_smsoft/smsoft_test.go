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

package smsoft

import (
	"bytes"
	"encoding/hex"
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"
)

// Every expectation in this file is a fixed golden vector produced by the
// standard algorithms, so the GmSSL backend must match them exactly:
// persisted keyring material and audit digests depend on that.

var sm3Vectors = []struct {
	in   string
	want string
}{
	{"abc", "66c7f0f462eeedd9d1f2d46bdc10e4e24167c4875cf2f7a2297da02b8f4ba8e0"},
	{"abcdabcdabcdabcdabcdabcdabcdabcdabcdabcdabcdabcdabcdabcdabcdabcd", "debe9ff92275b8a138604889c18e5a4d6fdb70e5387e5765293dcba39c0c5732"},
}

func TestSum(t *testing.T) {
	for i, v := range sm3Vectors {
		got := hex.EncodeToString(Sum([]byte(v.in)))
		require.Equal(t, v.want, got, "vector %d", i)
	}
}

func TestHashStreaming(t *testing.T) {
	for i, v := range sm3Vectors {
		h := NewSM3()
		require.Equal(t, SM3Size, h.Size())
		require.Equal(t, sm3BlockSize, h.BlockSize())
		// Feed in odd chunks to exercise incremental updates.
		in := []byte(v.in)
		for off := 0; off < len(in); {
			n := off % 7
			if n == 0 {
				n = 3
			}
			if off+n > len(in) {
				n = len(in) - off
			}
			written, err := h.Write(in[off : off+n])
			require.NoError(t, err)
			require.Equal(t, n, written)
			off += n
		}
		require.Equal(t, v.want, hex.EncodeToString(h.Sum(nil)), "vector %d", i)

		// Sum must be non-destructive: hashing more data afterwards still
		// matches a one-shot digest of the concatenation.
		h.Write([]byte("tail"))
		want := hex.EncodeToString(Sum(append(append([]byte{}, in...), []byte("tail")...)))
		require.Equal(t, want, hex.EncodeToString(h.Sum(nil)))

		// Reset restores the initial state.
		h.Reset()
		h.Write([]byte("abc"))
		require.Equal(t, sm3Vectors[0].want, hex.EncodeToString(h.Sum(nil)))
	}
}

// TestHashMatchesHashInterface keeps the adapter honest for io.Copy users.
func TestHashMatchesHashInterface(t *testing.T) {
	h := NewSM3()
	data := bytes.Repeat([]byte("x"), 1000)
	h.Write(data)
	require.Equal(t, hex.EncodeToString(Sum(data)), hex.EncodeToString(h.Sum(nil)))
}

func TestHMACSM3(t *testing.T) {
	key, _ := hex.DecodeString("000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f")
	mac, err := HMACSM3(key, []byte("hello"))
	require.NoError(t, err)
	require.Equal(t, "6004aa01dfe9ddb3d5faadedc3306310bc8e7b80aba8419f0e9c3735b9da8cbf",
		hex.EncodeToString(mac))

	mac2, err := HMACSM3([]byte("0123456789abcdef0123456789abcdef"), []byte("smsoft hmac vector"))
	require.NoError(t, err)
	require.Equal(t, "4cbf8f89e84039c875fb4057ea63af20d096b1aabfd3c6563122c4efd1a20985",
		hex.EncodeToString(mac2))

	// Keys outside GmSSL's native 16..64 range still work through the
	// standard HMAC key preprocessing and must match on every backend.
	mac3, err := HMACSM3([]byte("key"), []byte("The quick brown fox jumps over the lazy dog"))
	require.NoError(t, err)
	require.Equal(t, "bd4a34077888162b210645b8ebf74b9af357303789357a27c7fc457244ebd398",
		hex.EncodeToString(mac3))

	mac4, err := HMACSM3(nil, []byte("abc"))
	require.NoError(t, err)
	require.Equal(t, "36525058ca466791502435c910517f1a7e86613d5f35ac1f18a94def0eaac81f",
		hex.EncodeToString(mac4))
}

func TestKdf(t *testing.T) {
	require.Equal(t, "daf7fecbba92289908be55640b0dcfab",
		hex.EncodeToString(Kdf([]byte("smsoft-kat-z"), 16)))

	z := make([]byte, 48)
	for i := range z {
		z[i] = byte(i)
	}
	require.Equal(t,
		"335f50306fb88581c779d3470f6c5ffc6061528cfd5b731468ea592300d2df93946074092309801c",
		hex.EncodeToString(Kdf(z, 40)))
}

func TestSM4Block(t *testing.T) {
	// The first SM4 standard vector: single-block ECB.
	key, _ := hex.DecodeString("0123456789abcdeffedcba9876543210")
	block, err := NewSM4Block(key)
	require.NoError(t, err)
	require.Equal(t, 16, block.BlockSize())

	src, _ := hex.DecodeString("0123456789abcdeffedcba9876543210")
	enc := make([]byte, 16)
	block.Encrypt(enc, src)
	require.Equal(t, "681edf34d206965e86b3e94f536e4246", hex.EncodeToString(enc))

	dec := make([]byte, 16)
	block.Decrypt(dec, enc)
	require.Equal(t, hex.EncodeToString(src), hex.EncodeToString(dec))

	short := make([]byte, 15)
	for i := range short {
		short[i] = byte(i)
	}
	_, err = NewSM4Block(short)
	require.ErrorContains(t, err, "SM4 key must be 16 bytes")
}

// sm2VerifyKey holds a valid SM2 public key point and signature taken from
// attachment vector 1 of the SM2 KAT set in encryption-self-check, whose
// positive verification is already covered by that package's unit tests.
// The tests here only exercise the rejection paths.
var sm2VerifyKey = []string{
	"910B81DA1B6BA0A614ADD2ED3926545EDD6CDB975B005BAEE51E5BB980F44EF6",
	"DA6AA751BF4592DA3A2DB674ADCFC7C87E1C3467AEB4A3D6983DB1B885F0180A",
	"414E1122856F92586BE2B9CE79CFA18BB8952F47CB9B875C6D14FE7E9D0C8C1E",
	"3FAA7164646ED535FD23ECCA07950BAF5EC7DCD6E2D5A98E8C62929D4B4209DCA4C8D861BBEDF46E661C56C40B32199DE055CA2C4DE1FA8C29D89D2724FFCF99",
}

func TestSM2VerifyAndValidate(t *testing.T) {
	x, _ := hex.DecodeString(sm2VerifyKey[0])
	y, _ := hex.DecodeString(sm2VerifyKey[1])
	e, _ := hex.DecodeString(sm2VerifyKey[2])
	rawSig, _ := hex.DecodeString(sm2VerifyKey[3])
	pubXY := append(append([]byte{}, x...), y...)

	require.NoError(t, SM2ValidatePublicKey(pubXY))

	// A tampered digest must fail.
	badE := append([]byte{}, e...)
	badE[0] ^= 1
	require.False(t, SM2VerifyRS(pubXY, badE,
		new(big.Int).SetBytes(rawSig[:32]), new(big.Int).SetBytes(rawSig[32:])))

	// Off-curve coordinates must be rejected by validation and verification.
	invalid := append([]byte{}, pubXY...)
	invalid[0] ^= 1
	require.ErrorContains(t, SM2ValidatePublicKey(invalid), "not a valid point")
	require.False(t, SM2VerifyRS(invalid, e,
		new(big.Int).SetBytes(rawSig[:32]), new(big.Int).SetBytes(rawSig[32:])))

	require.ErrorContains(t, SM2ValidatePublicKey(pubXY[:63]), "must be 64 bytes")
	require.False(t, SM2VerifyRS(pubXY[:63], e, big.NewInt(1), big.NewInt(1)))
}

func TestSM2Digest(t *testing.T) {
	x, _ := hex.DecodeString(sm2VerifyKey[0])
	y, _ := hex.DecodeString(sm2VerifyKey[1])
	pubXY := append(append([]byte{}, x...), y...)
	dgst, err := SM2Digest(pubXY, []byte("hello"))
	require.NoError(t, err)
	require.Equal(t, "a6eef98c1f6c463022b0a007af2bf2cbf63e9f937128dc9757e966da9b2e63db",
		hex.EncodeToString(dgst))

	_, err = SM2Digest(pubXY[:32], nil)
	require.ErrorContains(t, err, "must be 64 bytes")

	invalid := append([]byte{}, pubXY...)
	invalid[0] ^= 1
	_, err = SM2Digest(invalid, []byte("hello"))
	require.ErrorContains(t, err, "compute SM2 digest")
}

func TestPKCS7(t *testing.T) {
	for _, n := range []int{0, 1, 15, 16, 17, 32, 33} {
		data := make([]byte, n)
		for i := range data {
			data[i] = byte(i)
		}
		padded := PKCS7Pad(data, 16)
		require.Len(t, padded, (n/16+1)*16)
		unpadded, err := PKCS7Unpad(padded, 16)
		require.NoError(t, err)
		require.Equal(t, hex.EncodeToString(data), hex.EncodeToString(unpadded))
	}

	// Truncated, zero, overlong and mismatched padding must be rejected.
	for _, bad := range [][]byte{
		{},
		make([]byte, 16),             // zero padding byte
		append(make([]byte, 15), 17), // padding longer than block
		append(make([]byte, 15), 2),  // padding bytes do not match
		append(make([]byte, 14), 1),  // not a block multiple
	} {
		_, err := PKCS7Unpad(bad, 16)
		require.ErrorContains(t, err, "invalid PKCS7 padding", "input %x", bad)
	}
}
