// Copyright 2015 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package format

import (
	"bytes"
	"io"
	"strings"
	"testing"

	"github.com/pingcap/errors"
	"github.com/stretchr/testify/require"
)

func checkFormat(t *testing.T, f Formatter, buf *bytes.Buffer, str, expect string) {
	_, err := f.Format(str, 3)
	require.NoError(t, err)
	b, err := io.ReadAll(buf)
	require.NoError(t, err)
	require.Equal(t, expect, string(b))
}

func TestFormat(t *testing.T) {
	str := "abc%d%%e%i\nx\ny\n%uz\n"
	buf := &bytes.Buffer{}
	f := IndentFormatter(buf, "\t")
	expect := `abc3%e
	x
	y
z
`
	checkFormat(t, f, buf, str, expect)

	str = "abc%d%%e%i\nx\ny\n%uz\n%i\n"
	buf = &bytes.Buffer{}
	f = FlatFormatter(buf)
	expect = "abc3%e x y z\n "
	checkFormat(t, f, buf, str, expect)
}

func TestQuoteIdent(t *testing.T) {
	require.Equal(t, "`plain`", QuoteIdent("plain"))
	require.Equal(t, "``", QuoteIdent(""))
	require.Equal(t, "```a`", QuoteIdent("`a"))
	require.Equal(t, "`a```", QuoteIdent("a`"))
	require.Equal(t, "`a``b\\c\"d'e`", QuoteIdent("a`b\\c\"d'e"))
	require.Equal(t, "`a``b`", QuoteIdentWithANSIQuotes("a`b", false))
	require.Equal(t, `"a""b`+"`c\\d'e\"", QuoteIdentWithANSIQuotes("a\"b`c\\d'e", true))
}

func TestQuoteString(t *testing.T) {
	require.Equal(t, "''", QuoteString(""))
	require.Equal(t, `'a\0b''c\nd\re`+"\tf\\\\g\\Zh\"'", QuoteString("a\x00b'c\nd\re\tf\\g\x1ah\""))
	require.Equal(t, `'\\N'`, QuoteString(`\N`))
	require.Equal(t, `'a\\''b\\'`, QuoteString(`a\'b\`))
}

func TestAppendQuotedString(t *testing.T) {
	dst := make([]byte, 0, 64)
	got := AppendQuotedString(dst, []byte("a\x00b'c\nd\re\x1af\\g\"h"), true)
	require.Equal(t, `'a\0b''c\nd\re\Zf\\g"h'`, string(got))

	gotNoBS := AppendQuotedString(dst[:0], []byte("a\\b'c\"d\ne"), false)
	require.Equal(t, "'a\\b''c\"d\ne'", string(gotNoBS))

	// Zero-alloc when dst has sufficient capacity.
	allocs := testing.AllocsPerRun(100, func() {
		dst = AppendQuotedString(dst[:0], []byte("a'b\\c\nd"), true)
	})
	require.Zero(t, allocs)
}

func TestRestoreCtx(t *testing.T) {
	testCases := []struct {
		flag   RestoreFlags
		expect string
	}{
		{0, "key`.'\"Word\\ str`.'\"ing\\ na`.'\"Me\\"},
		{RestoreStringSingleQuotes, "key`.'\"Word\\ 'str`.''\"ing\\\\' na`.'\"Me\\"},
		{RestoreStringDoubleQuotes, "key`.'\"Word\\ \"str`.'\"\"ing\\\\\" na`.'\"Me\\"},
		{RestoreKeyWordUppercase, "KEY`.'\"WORD\\ str`.'\"ing\\ na`.'\"Me\\"},
		{RestoreKeyWordLowercase, "key`.'\"word\\ str`.'\"ing\\ na`.'\"Me\\"},
		{RestoreNameUppercase, "key`.'\"Word\\ str`.'\"ing\\ NA`.'\"ME\\"},
		{RestoreNameLowercase, "key`.'\"Word\\ str`.'\"ing\\ na`.'\"me\\"},
		{RestoreNameDoubleQuotes, "key`.'\"Word\\ str`.'\"ing\\ \"na`.'\"\"Me\\\""},
		{RestoreNameBackQuotes, "key`.'\"Word\\ str`.'\"ing\\ `na``.'\"Me\\`"},
		{DefaultRestoreFlags, "KEY`.'\"WORD\\ 'str`.''\"ing\\\\' `na``.'\"Me\\`"},
		{RestoreStringSingleQuotes | RestoreStringDoubleQuotes, "key`.'\"Word\\ 'str`.''\"ing\\\\' na`.'\"Me\\"},
		{RestoreKeyWordUppercase | RestoreKeyWordLowercase, "KEY`.'\"WORD\\ str`.'\"ing\\ na`.'\"Me\\"},
		{RestoreNameUppercase | RestoreNameLowercase, "key`.'\"Word\\ str`.'\"ing\\ NA`.'\"ME\\"},
		{RestoreNameDoubleQuotes | RestoreNameBackQuotes, "key`.'\"Word\\ str`.'\"ing\\ \"na`.'\"\"Me\\\""},
	}
	var sb strings.Builder
	for _, testCase := range testCases {
		sb.Reset()
		ctx := NewRestoreCtx(testCase.flag, &sb)
		ctx.WriteKeyWord("key`.'\"Word\\")
		ctx.WritePlain(" ")
		ctx.WriteString("str`.'\"ing\\")
		ctx.WritePlain(" ")
		ctx.WriteName("na`.'\"Me\\")
		require.Equalf(t, testCase.expect, sb.String(), "case: %#v", testCase)
	}
}

func TestRestoreSpecialComment(t *testing.T) {
	var sb strings.Builder
	sb.Reset()
	ctx := NewRestoreCtx(RestoreTiDBSpecialComment, &sb)
	require.NoError(t, ctx.WriteWithSpecialComments("fea_id", func() error {
		ctx.WritePlain("content")
		return nil
	}))
	require.Equal(t, "/*T![fea_id] content */", sb.String())

	sb.Reset()
	require.NoError(t, ctx.WriteWithSpecialComments("", func() error {
		ctx.WritePlain("shard_row_id_bits")
		return nil
	}))
	require.Equal(t, "/*T! shard_row_id_bits */", sb.String())

	sb.Reset()
	err := errors.New("xxxx")
	got := ctx.WriteWithSpecialComments("", func() error {
		return err
	})
	require.Same(t, err, got)
}
