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

package encrypt

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"

	"github.com/pingcap/errors"
)

const (
	columnCiphertextVersion    = 1
	columnCiphertextHeaderSize = 1 + 8 // version and table ID
)

// AESEncryptWithGCM seals data with the table key and a fresh nonce.
// The version and table ID are authenticated along with the ciphertext.
func AESEncryptWithGCM(raw, key []byte, tableID int64) ([]byte, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	header := make([]byte, columnCiphertextHeaderSize+gcm.NonceSize())
	header[0] = columnCiphertextVersion
	binary.BigEndian.PutUint64(header[1:columnCiphertextHeaderSize], uint64(tableID))
	if _, err = rand.Read(header[columnCiphertextHeaderSize:]); err != nil {
		return nil, err
	}
	sealed := gcm.Seal(header, header[columnCiphertextHeaderSize:], raw, header[:columnCiphertextHeaderSize])
	return []byte(base64.StdEncoding.EncodeToString(sealed)), nil
}

// DecodeColumnCiphertext extracts the table ID and validates the version and payload length.
func DecodeColumnCiphertext(encoded string) (int64, []byte, error) {
	payload, err := base64.StdEncoding.DecodeString(encoded)
	// AES-GCM uses a 12-byte nonce and a 16-byte authentication tag.
	if err != nil || len(payload) < columnCiphertextHeaderSize+12+16 || payload[0] != columnCiphertextVersion {
		return 0, nil, errors.New("invalid column ciphertext")
	}
	return int64(binary.BigEndian.Uint64(payload[1:columnCiphertextHeaderSize])), payload, nil
}

// AESDecryptWithGCM opens a validated payload returned by DecodeColumnCiphertext.
func AESDecryptWithGCM(payload, key []byte) ([]byte, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	nonceEnd := columnCiphertextHeaderSize + gcm.NonceSize()
	return gcm.Open(nil, payload[columnCiphertextHeaderSize:nonceEnd], payload[nonceEnd:], payload[:columnCiphertextHeaderSize])
}
