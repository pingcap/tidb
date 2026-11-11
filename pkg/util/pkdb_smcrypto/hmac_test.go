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

package smcrypto

import (
	"bytes"
	"encoding/hex"
	"testing"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/stretchr/testify/require"
)

func TestHMACSM3Software(t *testing.T) {
	original := config.GetGlobalConfig().Security.SMCrypto
	config.GetGlobalConfig().Security.SMCrypto.Backend = config.SMCryptoBackendSoftware
	defer func() {
		config.GetGlobalConfig().Security.SMCrypto = original
	}()

	key64 := make([]byte, 64)
	key65 := make([]byte, 65)
	for i := range key64 {
		key64[i] = byte(i)
	}
	for i := range key65 {
		key65[i] = byte(i)
	}

	tests := []struct {
		name string
		key  []byte
		data []byte
		want string
	}{
		{
			name: "empty key and data",
			want: "0d23f72ba15e9c189a879aefc70996b06091de6e64d31b7a84004356dd915261",
		},
		{
			name: "empty key",
			data: []byte("abc"),
			want: "36525058ca466791502435c910517f1a7e86613d5f35ac1f18a94def0eaac81f",
		},
		{
			name: "short key",
			key:  []byte("key"),
			data: []byte("The quick brown fox jumps over the lazy dog"),
			want: "bd4a34077888162b210645b8ebf74b9af357303789357a27c7fc457244ebd398",
		},
		{
			name: "block sized key",
			key:  key64,
			data: []byte{0x00, 0x01, 0x02, 'b', 'i', 'n', 'a', 'r', 'y', 0xff},
			want: "496c7d80567d5e37bb5c95601e8f15900d3e0b2b8d19e1bffa7a8788cd3ec942",
		},
		{
			name: "key longer than block",
			key:  key65,
			data: []byte("test vector"),
			want: "29e79819df1c136e7842eae60acd82987866cfb245ce02064c0d3e0643ded17e",
		},
		{
			name: "repeated byte key",
			key:  bytes.Repeat([]byte{0x0b}, 16),
			data: []byte("Hi There"),
			want: "12d66c84b4a40ad8035c263e419bd43c7e52fb438b930eba0c94e34cdb9b63f3",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := softwareHMACSM3(tt.key, tt.data)
			require.NoError(t, err)
			require.Equal(t, tt.want, hex.EncodeToString(got))
		})
	}
}
