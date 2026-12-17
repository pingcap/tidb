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

package textrow_test

import (
	"bytes"
	"testing"

	"github.com/pingcap/tidb/pkg/format/textrow"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/stretchr/testify/require"
)

func TestResultEncoder(t *testing.T) {
	// Encode bytes to utf-8.
	d := textrow.NewResultEncoder("utf-8")
	src := []byte("test_string")
	result := d.EncodeMeta(src)
	require.Equal(t, src, result)

	// Encode bytes to GBK.
	d = textrow.NewResultEncoder("gbk")
	result = d.EncodeMeta([]byte("一"))
	require.Equal(t, []byte{0xd2, 0xbb}, result)

	// Encode bytes to binary.
	d = textrow.NewResultEncoder("binary")
	result = d.EncodeMeta([]byte("一"))
	require.Equal(t, "一", string(result))
}

func TestIsStringColumnType(t *testing.T) {
	stringTypes := []byte{
		mysql.TypeString,
		mysql.TypeVarString,
		mysql.TypeVarchar,
		mysql.TypeBit,
		mysql.TypeTinyBlob,
		mysql.TypeMediumBlob,
		mysql.TypeLongBlob,
		mysql.TypeBlob,
		mysql.TypeEnum,
		mysql.TypeSet,
		mysql.TypeJSON,
		mysql.TypeTiDBVectorFloat32,
	}
	for _, tp := range stringTypes {
		require.True(t, textrow.IsStringColumnType(tp), "type %d", tp)
	}

	require.False(t, textrow.IsStringColumnType(mysql.TypeLonglong))
}

func TestResultEncoderCleanForReuse(t *testing.T) {
	d := textrow.NewResultEncoder("gbk")
	require.Equal(t, []byte{0xd2, 0xbb}, d.EncodeMeta([]byte("一")))
	d.CleanForReuse()
	require.Equal(t, []byte{0xd2, 0xbb}, d.EncodeMeta([]byte("一")))

	// Oversized (> 4 KiB) transform buffer is replaced cleanly and remains usable without PrepareReuse.
	large := bytes.Repeat([]byte("一"), 4000)
	out := d.EncodeMeta(large)
	require.Len(t, out, 8000)
	d.CleanForReuse()
	require.Equal(t, []byte{0xd2, 0xbb}, d.EncodeMeta([]byte("一")))
}
