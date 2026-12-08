// Copyright 2019 PingCAP, Inc.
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

package types

import (
	"math/rand"
	"testing"

	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/stretchr/testify/require"
)

func BenchmarkDefaultTypeForValue(b *testing.B) {
	lenNums := 1000000
	numsFull := make([]uint64, lenNums)
	nums64k := make([]uint64, lenNums)
	nums512 := make([]uint64, lenNums)

	for i := range numsFull {
		r := rand.Uint64()
		numsFull[i] = r
		nums64k[i] = r % 64000
		nums512[i] = r % 512
	}

	b.Run("LenOfUint64_input full range", func(b *testing.B) {
		b.StartTimer()
		var ft FieldType
		for i := 0; i < b.N; i++ {
			DefaultTypeForValue(numsFull[i%lenNums], &ft, mysql.DefaultCharset, mysql.DefaultCollationName)
		}
	})

	b.Run("LenOfUint64_input 0 to 64K  ", func(b *testing.B) {
		b.StartTimer()
		var ft FieldType
		for i := 0; i < b.N; i++ {
			DefaultTypeForValue(nums64k[i%lenNums], &ft, mysql.DefaultCharset, mysql.DefaultCollationName)
		}
	})

	b.Run("LenOfUint64_input 0 to 512  ", func(b *testing.B) {
		b.StartTimer()
		var ft FieldType
		for i := 0; i < b.N; i++ {
			DefaultTypeForValue(nums512[i%lenNums], &ft, mysql.DefaultCharset, mysql.DefaultCollationName)
		}
	})
}

func TestIsPureASCIIBytesAndConvertToString(t *testing.T) {
	require.True(t, IsPureASCIIBytes(nil))
	require.True(t, IsPureASCIIBytes([]byte("user482910482910482910")))
	require.True(t, IsPureASCIIBytes([]byte("12345678")))
	require.False(t, IsPureASCIIBytes([]byte{0x80}))
	require.False(t, IsPureASCIIBytes([]byte("1234567\x80")))
	require.False(t, IsPureASCIIBytes([]byte("12345678\xff")))

	target := NewFieldType(mysql.TypeVarchar)
	target.SetFlen(64)
	target.SetCharset(charset.CharsetASCII)
	target.SetCollate(charset.CollationASCII)

	d := NewCollationStringDatum("user482910482910482910", charset.CollationUTF8MB4)
	out, err := d.ConvertTo(DefaultStmtNoWarningContext, target)
	require.NoError(t, err)
	require.Equal(t, "user482910482910482910", out.GetString())
	require.Equal(t, charset.CollationASCII, out.Collation())

	// Binary collation must NOT bypass normal conversion.
	binDatum := NewCollationStringDatum("user482910482910482910", charset.CollationBin)
	outBin, err := binDatum.ConvertTo(DefaultStmtNoWarningContext, target)
	require.NoError(t, err)
	require.Equal(t, "user482910482910482910", outBin.GetString())
}

func BenchmarkConvertToStringPureASCII(b *testing.B) {
	target := NewFieldType(mysql.TypeVarchar)
	target.SetFlen(64)
	target.SetCharset(charset.CharsetASCII)
	target.SetCollate(charset.CollationASCII)

	d := NewCollationStringDatum("user482910482910482910", charset.CollationUTF8MB4)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		out, err := d.ConvertTo(DefaultStmtNoWarningContext, target)
		if err != nil {
			b.Fatal(err)
		}
		_ = out.GetBytes()
	}
}
