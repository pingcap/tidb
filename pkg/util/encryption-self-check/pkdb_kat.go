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
	"bytes"
	"crypto/cipher"
	"crypto/ecdsa"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math/big"
	"strings"
	"sync"

	"github.com/emmansun/gmsm/sm2"
	"github.com/emmansun/gmsm/sm3"
	"github.com/emmansun/gmsm/sm4"
	sdfapi "github.com/pingcap/tidb/cryptographic-card/lib"
)

// Only a successful complete v1 KAT is cached. Failed attempts remain retryable.
var katState struct {
	sync.Mutex
	passed bool
}

func ensureKAT() error {
	return cacheKAT(runKAT)
}

func cacheKAT(run func() error) error {
	katState.Lock()
	defer katState.Unlock()
	if katState.passed {
		return nil
	}
	if err := run(); err != nil {
		return fmt.Errorf("SM crypto KAT v1 unavailable: %w", err)
	}
	katState.passed = true
	return nil
}

func mustHexDecodeString(s string) []byte {
	b, err := hex.DecodeString(s)
	if err != nil {
		panic(err) // All inputs are fixed, versioned source literals.
	}
	return b
}

// These complete 32-byte fields are attachment vectors 1 and 7. Input is e,
// not a message: verification must not hash it or add ZA again.
var sm2KAT = [][4]string{
	{"910B81DA1B6BA0A614ADD2ED3926545EDD6CDB975B005BAEE51E5BB980F44EF6", "DA6AA751BF4592DA3A2DB674ADCFC7C87E1C3467AEB4A3D6983DB1B885F0180A", "414E1122856F92586BE2B9CE79CFA18BB8952F47CB9B875C6D14FE7E9D0C8C1E", "3FAA7164646ED535FD23ECCA07950BAF5EC7DCD6E2D5A98E8C62929D4B4209DCA4C8D861BBEDF46E661C56C40B32199DE055CA2C4DE1FA8C29D89D2724FFCF99"},
	{"8E292713247E488D59F5A9302192BA749FDECB76729CDD9C0D38BC4026E9C282", "6D09F092D10E06D3BCA3DEF25A26B33D6DEE20E6D39658759B73DF115C9B5821", "18251688D2B607B1DDCE0FB4261D1C7593EFD5A41D20150261F6FE51B28679C0", "7463D0FF3CA7653E7535DD9B20DD1875948F46611286F470647FF84B544994B74F79BDE961194A45D07953B12B73F8A116F134130063C7B84C74DC23E0DE2CFE"},
}

var sm3KAT = [][2]string{
	{"abc", "66c7f0f462eeedd9d1f2d46bdc10e4e24167c4875cf2f7a2297da02b8f4ba8e0"},
	{strings.Repeat("abcd", 16), "debe9ff92275b8a138604889c18e5a4d6fdb70e5387e5765293dcba39c0c5732"},
}

// sm4KAT vectors use ECB when the IV is empty and CBC otherwise.
var sm4KAT = [][4]string{
	{"3E16A3330AC4C20CFBC6184CDC48C2E7", "", "137355DC9A5B7FB66573D508C60B8258", "468048E91ABA82540E0F9C31F32F9D00"},
	{"DBF43AA3AB64DF2ECFB8EA6D6AC89124", "11590A1CB0581B1C7160D2C558CA2566", "EADEB4315C72D87CDF1408CAEAE62002", "72ABE1E42330EB85D46B5DF72CC7CE67"},
	{"CD32CF5D4507EFFEDF42AD67D1AA2942", "11590A1CB0581B1C7160D2C558CA2566", "BD09B47EE01ED72BA474F6315C486BB93179BC7053CC74F6EE2C3DD944B712BC", "445719483E12FBDA7F4A804309D820F28C3B33B37F4AEE996C7710FB476BD7C5"},
}

func runSDFKAT() (err error) {
	device, err := sdfapi.OpenSDFDev() // Raw APIs avoid recursive initialization.
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := sdfapi.CloseSDFDev(device); err == nil {
			err = closeErr
		}
	}()
	session, err := sdfapi.OpenSDFSession(device)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := sdfapi.CloseSDFSession(session); err == nil {
			err = closeErr
		}
	}()
	for i, v := range sm2KAT {
		pub, sig := make([]byte, 132), make([]byte, 128)
		binary.LittleEndian.PutUint32(pub, 256)
		copy(pub[36:68], mustHexDecodeString(v[0]))
		copy(pub[100:132], mustHexDecodeString(v[1]))
		raw := mustHexDecodeString(v[3])
		copy(sig[32:64], raw[:32])
		copy(sig[96:128], raw[32:])
		if err := sdfapi.SDFExternalVerifyECC(session, sdfapi.SDFSM2SIGN, string(pub), string(mustHexDecodeString(v[2])), string(sig)); err != nil {
			return fmt.Errorf("SM2 vector %d: %w", i+1, err)
		}
	}
	for _, v := range sm3KAT {
		if err := sdfapi.InitSM3Hash(session, 0, "", ""); err != nil {
			return err
		}
		if err := sdfapi.UpdateSM3HASH(session, v[0]); err != nil {
			return err
		}
		digest, err := sdfapi.FinalSM3HASH(session)
		if err != nil {
			return err
		}
		if digest != string(mustHexDecodeString(v[1])) {
			return fmt.Errorf("SM3 digest mismatch")
		}
	}
	return nil
}

func runKAT() (err error) {
	if err := runSDFKAT(); err != nil {
		return err
	}
	device, err := sdfapi.OpenCpCDev()
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := sdfapi.CloseCpCDev(device); err == nil {
			err = closeErr
		}
	}()
	for i, v := range sm4KAT {
		mode := sdfapi.FM_ALGMODE_ECB
		if v[1] != "" {
			mode = sdfapi.FM_ALGMODE_CBC
		}
		key, iv, plain, cipher := mustHexDecodeString(v[0]), string(mustHexDecodeString(v[1])), string(mustHexDecodeString(v[2])), string(mustHexDecodeString(v[3]))
		enc, err := sdfapi.FMCPCEncrypt(device, sdfapi.FM_USE_IMPORT_KEY, sdfapi.FM_ALG_SM4, mode, plain, key, iv)
		if err != nil {
			return err
		}
		if enc != cipher {
			return fmt.Errorf("SM4 vector %d encryption mismatch", i+1)
		}
		dec, err := sdfapi.FMCPCDecrypt(device, sdfapi.FM_USE_IMPORT_KEY, sdfapi.FM_ALG_SM4, mode, cipher, key, iv)
		if err != nil {
			return err
		}
		if dec != plain {
			return fmt.Errorf("SM4 vector %d decryption mismatch", i+1)
		}
	}
	return nil
}

// softwareKATState caches a successful software KAT for the process lifetime.
// Failed attempts stay retryable, matching the hardware behavior.
var softwareKATState struct {
	sync.Mutex
	passed bool
}

func ensureSoftwareKAT() error {
	softwareKATState.Lock()
	defer softwareKATState.Unlock()
	if softwareKATState.passed {
		return nil
	}
	if err := runSoftwareKAT(); err != nil {
		return fmt.Errorf("SM crypto software KAT v1 unavailable: %w", err)
	}
	softwareKATState.passed = true
	return nil
}

// runSoftwareKAT validates the software primitives with the same v1 vectors as
// the hardware KAT so both backends provide equivalent startup assurance.
func runSoftwareKAT() error {
	for i, v := range sm2KAT {
		pub := &ecdsa.PublicKey{
			Curve: sm2.P256(),
			X:     new(big.Int).SetBytes(mustHexDecodeString(v[0])),
			Y:     new(big.Int).SetBytes(mustHexDecodeString(v[1])),
		}
		sig := mustHexDecodeString(v[3])
		if len(sig) != 64 {
			return fmt.Errorf("SM2 vector %d: signature is %d bytes, want 64", i+1, len(sig))
		}
		r := new(big.Int).SetBytes(sig[:32])
		s := new(big.Int).SetBytes(sig[32:])
		if !sm2.Verify(pub, mustHexDecodeString(v[2]), r, s) {
			return fmt.Errorf("SM2 vector %d: verification failed", i+1)
		}
	}
	for i, v := range sm3KAT {
		digest := sm3.Sum([]byte(v[0]))
		if hex.EncodeToString(digest[:]) != v[1] {
			return fmt.Errorf("SM3 vector %d: digest mismatch", i+1)
		}
	}
	for i, v := range sm4KAT {
		key := mustHexDecodeString(v[0])
		plain := mustHexDecodeString(v[2])
		want := mustHexDecodeString(v[3])
		block, err := sm4.NewCipher(key)
		if err != nil {
			return fmt.Errorf("SM4 vector %d: %w", i+1, err)
		}
		got := make([]byte, len(plain))
		if v[1] == "" {
			for off := 0; off < len(plain); off += block.BlockSize() {
				block.Encrypt(got[off:off+block.BlockSize()], plain[off:off+block.BlockSize()])
			}
		} else {
			cipher.NewCBCEncrypter(block, mustHexDecodeString(v[1])).CryptBlocks(got, plain)
		}
		if !bytes.Equal(got, want) {
			return fmt.Errorf("SM4 vector %d: encryption mismatch", i+1)
		}
		back := make([]byte, len(want))
		if v[1] == "" {
			for off := 0; off < len(want); off += block.BlockSize() {
				block.Decrypt(back[off:off+block.BlockSize()], want[off:off+block.BlockSize()])
			}
		} else {
			cipher.NewCBCDecrypter(block, mustHexDecodeString(v[1])).CryptBlocks(back, want)
		}
		if !bytes.Equal(back, plain) {
			return fmt.Errorf("SM4 vector %d: decryption mismatch", i+1)
		}
	}
	return nil
}
