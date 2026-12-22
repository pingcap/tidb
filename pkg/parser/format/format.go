// Copyright (c) 2014 The sortutil Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSES/STRUTIL-LICENSE file.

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

// Package format provides formatting helpers and the RestoreCtx used by
// ast.Node.Restore.
//
// Choose the SQL formatting entry point by input and purpose:
//   - AST node: call node.Restore(ctx) (see ast.Node.Restore). RestoreCtx.WriteString
//     and RestoreCtx.WriteName are for ast.Node.Restore implementations only.
//   - Raw string or []byte formatted as a single SQL token: use QuoteIdent /
//     QuoteIdentWithANSIQuotes for identifiers and QuoteString / AppendQuotedString
//     for string literals.
//   - Internal SQL built from a template and typed arguments: use package
//     sqlescape (EscapeSQL, MustEscapeSQL, FormatSQL, MustFormatSQL).
package format

import (
	"bytes"
	"fmt"
	"io"
	"slices"
	"strings"
)

const (
	st0 = iota
	stBOL
	stPERC
	stBOLPERC
)

// Formatter is an io.Writer extended formatter by a fmt.Printf like function Format.
type Formatter interface {
	io.Writer
	Format(format string, args ...any) (n int, errno error)
}

type indentFormatter struct {
	io.Writer
	indent      []byte
	indentLevel int
	state       int
}

// QuoteIdent quotes name as a backtick-delimited SQL identifier and doubles
// embedded backticks. Backslashes are left untouched because '\' is an ordinary
// character in SQL identifiers.
//
// Use this for internal SQL, persisted metadata, INFORMATION_SCHEMA, and SQL
// data export (INSERT), where backtick quoting is always expected regardless of
// ANSI_QUOTES. For SHOW CREATE * / SHOW GRANTS output that must honor
// ANSI_QUOTES, use QuoteIdentWithANSIQuotes instead.
func QuoteIdent(name string) string {
	return quoteIdentWithQuote(name, '`', "``")
}

// QuoteIdentWithANSIQuotes quotes name as a SQL identifier using double quotes
// (doubling '"') when ansiQuotes is true, or backticks (doubling '`')
// otherwise. Backslashes are left untouched.
//
// Use this for user-facing SHOW CREATE * / SHOW GRANTS output that must switch
// identifier quoting according to the session's ANSI_QUOTES SQL mode. For
// contexts that always use backticks, use QuoteIdent.
func QuoteIdentWithANSIQuotes(name string, ansiQuotes bool) string {
	if ansiQuotes {
		return quoteIdentWithQuote(name, '"', `""`)
	}
	return quoteIdentWithQuote(name, '`', "``")
}

func quoteIdentWithQuote(name string, quote byte, escaped string) string {
	var b strings.Builder
	b.Grow(len(name) + 2)
	b.WriteByte(quote)
	last := 0
	for i := range len(name) {
		if name[i] == quote {
			b.WriteString(name[last:i])
			b.WriteString(escaped)
			last = i + 1
		}
	}
	b.WriteString(name[last:])
	b.WriteByte(quote)
	return b.String()
}

// QuoteString quotes s as a single-quoted SQL string literal using canonical
// backslash escaping ('\0', '\n', '\r', '\x1a' as '\Z', '\', and doubling
// single quotes).
//
// Use this when formatting a raw Go string as a single SQL literal token, such
// as in SHOW CREATE *, INFORMATION_SCHEMA, persisted metadata, or single-token
// SQL fragments. For multi-argument internal SQL templates use package
// sqlescape; for []byte hot paths or toggleable backslash escaping use
// AppendQuotedString.
func QuoteString(s string) string {
	buf := make([]byte, 0, len(s)+2)
	return string(AppendQuotedString(buf, []byte(s), true))
}

var backslashEscape = [256]byte{
	0:      '0',
	'\n':   'n',
	'\r':   'r',
	'\x1a': 'Z',
	'\\':   '\\',
}

// AppendQuotedString appends s as a single-quoted SQL string literal to dst.
// When escapeBackslash is true, '\0', '\n', '\r', '\x1a' (as '\Z'), and '\'
// are backslash-escaped and single quotes are doubled. When false, only single
// quotes are doubled and backslashes are kept as-is.
//
// Use this on hot paths that append directly to a []byte buffer or when
// backslash escaping must be toggled, specifically data-row SQL export
// (Dumpling sqlfile) and TiDB-backend INSERT encoding (Lightning) under
// NO_BACKSLASH_ESCAPES / --escape-backslash=false. For single Go strings that
// always use canonical backslash escaping, use QuoteString.
func AppendQuotedString(dst, s []byte, escapeBackslash bool) []byte {
	dst = slices.Grow(dst, len(s)+2)
	dst = append(dst, '\'')
	for _, c := range s {
		if c == '\'' {
			dst = append(dst, '\'', '\'')
		} else if escapeBackslash && backslashEscape[c] != 0 {
			dst = append(dst, '\\', backslashEscape[c])
		} else {
			dst = append(dst, c)
		}
	}
	return append(dst, '\'')
}

// IndentFormatter returns a new Formatter which interprets %i and %u in the
// Format() formats string as indent and unindent commands. The commands can
// nest. The Formatter writes to io.Writer 'w' and inserts one 'indent'
// string per current indent level value.
// Behaviour of commands reaching negative indent levels is undefined.
//
//	IndentFormatter(os.Stdout, "\t").Format("abc%d%%e%i\nx\ny\n%uz\n", 3)
//
// output:
//
//	abc3%e
//	    x
//	    y
//	z
//
// The Go quoted string literal form of the above is:
//
//	"abc%%e\n\tx\n\tx\nz\n"
//
// The commands can be scattered between separate invocations of Format(),
// i.e. the formatter keeps track of the indent level and knows if it is
// positioned on start of a line and should emit indentation(s).
// The same output as above can be produced by e.g.:
//
//	f := IndentFormatter(os.Stdout, " ")
//	f.Format("abc%d%%e%i\nx\n", 3)
//	f.Format("y\n%uz\n")
func IndentFormatter(w io.Writer, indent string) Formatter {
	return &indentFormatter{w, []byte(indent), 0, stBOL}
}

func (f *indentFormatter) format(flat bool, format string, args ...any) (n int, errno error) {
	var buf = make([]byte, 0)
	for i := range len(format) {
		c := format[i]
		switch f.state {
		case st0:
			switch c {
			case '\n':
				cc := c
				if flat && f.indentLevel != 0 {
					cc = ' '
				}
				buf = append(buf, cc)
				f.state = stBOL
			case '%':
				f.state = stPERC
			default:
				buf = append(buf, c)
			}
		case stBOL:
			switch c {
			case '\n':
				cc := c
				if flat && f.indentLevel != 0 {
					cc = ' '
				}
				buf = append(buf, cc)
			case '%':
				f.state = stBOLPERC
			default:
				if !flat {
					for range f.indentLevel {
						buf = append(buf, f.indent...)
					}
				}
				buf = append(buf, c)
				f.state = st0
			}
		case stBOLPERC:
			switch c {
			case 'i':
				f.indentLevel++
				f.state = stBOL
			case 'u':
				f.indentLevel--
				f.state = stBOL
			default:
				if !flat {
					for range f.indentLevel {
						buf = append(buf, f.indent...)
					}
				}
				buf = append(buf, '%', c)
				f.state = st0
			}
		case stPERC:
			switch c {
			case 'i':
				f.indentLevel++
				f.state = st0
			case 'u':
				f.indentLevel--
				f.state = st0
			default:
				buf = append(buf, '%', c)
				f.state = st0
			}
		default:
			panic("unexpected state")
		}
	}
	switch f.state {
	case stPERC, stBOLPERC:
		buf = append(buf, '%')
	}
	return fmt.Fprintf(f, string(buf), args...)
}

// Format implements Format interface.
func (f *indentFormatter) Format(format string, args ...any) (n int, errno error) {
	return f.format(false, format, args...)
}

type flatFormatter indentFormatter

// FlatFormatter returns a newly created Formatter with the same functionality as the one returned
// by IndentFormatter except it allows a newline in the 'format' string argument of Format
// to pass through if the indent level is current zero.
//
// If the indent level is non-zero then such new lines are changed to a space character.
// There is no indent string, the %i and %u format verbs are used solely to determine the indent level.
//
// The FlatFormatter is intended for flattening of normally nested structure textual representation to
// a one top level structure per line form.
//
//	FlatFormatter(os.Stdout, " ").Format("abc%d%%e%i\nx\ny\n%uz\n", 3)
//
// output in the form of a Go quoted string literal:
//
//	"abc3%%e x y z\n"
func FlatFormatter(w io.Writer) Formatter {
	return (*flatFormatter)(IndentFormatter(w, "").(*indentFormatter))
}

// Format implements Format interface.
func (f *flatFormatter) Format(format string, args ...any) (n int, errno error) {
	return (*indentFormatter)(f).format(true, format, args...)
}

// RestoreFlags mark the Restore format
type RestoreFlags uint64

// Mutually exclusive group of `RestoreFlags`:
// [RestoreStringSingleQuotes, RestoreStringDoubleQuotes]
// [RestoreKeyWordUppercase, RestoreKeyWordLowercase]
// [RestoreNameUppercase, RestoreNameLowercase]
// [RestoreNameDoubleQuotes, RestoreNameBackQuotes]
// The flag with the left position in each group has a higher priority.
const (
	RestoreStringSingleQuotes RestoreFlags = 1 << iota
	RestoreStringDoubleQuotes
	// Temporary shim removed in final commit of this series.
	RestoreStringEscapeBackslash

	RestoreKeyWordUppercase
	RestoreKeyWordLowercase

	RestoreNameUppercase
	RestoreNameLowercase
	RestoreNameDoubleQuotes
	RestoreNameBackQuotes

	RestoreSpacesAroundBinaryOperation
	RestoreBracketAroundBinaryOperation

	RestoreStringWithoutCharset
	RestoreStringWithoutDefaultCharset

	RestoreTiDBSpecialComment
	SkipPlacementRuleForRestore
	RestoreWithTTLEnableOff
	RestoreWithoutSchemaName
	RestoreWithoutTableName
	RestoreForNonPrepPlanCache

	RestoreBracketAroundBetweenExpr
	// RestoreSkipRedundantParentheses lets expression Restore omit parentheses
	// that do not affect SQL semantics under the current restore context. It is
	// intended for canonicalization paths such as binding normalization; default
	// SQL restore keeps user-written parentheses for stable round-tripping.
	RestoreSkipRedundantParentheses
	// RestoreForExpressionKey preserves literal syntax distinctions for statement-local expression keys.
	RestoreForExpressionKey
)

const (
	// DefaultRestoreFlags is the default value of RestoreFlags.
	DefaultRestoreFlags = RestoreStringSingleQuotes | RestoreKeyWordUppercase | RestoreNameBackQuotes
)

func (rf RestoreFlags) has(flag RestoreFlags) bool {
	return rf&flag != 0
}

// HasWithoutSchemaNameFlag returns a boolean indicating when `rf` has `RestoreWithoutSchemaName` flag.
func (rf RestoreFlags) HasWithoutSchemaNameFlag() bool {
	return rf.has(RestoreWithoutSchemaName)
}

// HasWithoutTableNameFlag returns a boolean indicating when `rf` has `RestoreWithoutTableName` flag.
func (rf RestoreFlags) HasWithoutTableNameFlag() bool {
	return rf.has(RestoreWithoutTableName)
}

// HasStringSingleQuotesFlag returns a boolean indicating when `rf` has `RestoreStringSingleQuotes` flag.
func (rf RestoreFlags) HasStringSingleQuotesFlag() bool {
	return rf.has(RestoreStringSingleQuotes)
}

// HasStringDoubleQuotesFlag returns a boolean indicating whether `rf` has `RestoreStringDoubleQuotes` flag.
func (rf RestoreFlags) HasStringDoubleQuotesFlag() bool {
	return rf.has(RestoreStringDoubleQuotes)
}

// HasKeyWordUppercaseFlag returns a boolean indicating whether `rf` has `RestoreKeyWordUppercase` flag.
func (rf RestoreFlags) HasKeyWordUppercaseFlag() bool {
	return rf.has(RestoreKeyWordUppercase)
}

// HasKeyWordLowercaseFlag returns a boolean indicating whether `rf` has `RestoreKeyWordLowercase` flag.
func (rf RestoreFlags) HasKeyWordLowercaseFlag() bool {
	return rf.has(RestoreKeyWordLowercase)
}

// HasNameUppercaseFlag returns a boolean indicating whether `rf` has `RestoreNameUppercase` flag.
func (rf RestoreFlags) HasNameUppercaseFlag() bool {
	return rf.has(RestoreNameUppercase)
}

// HasNameLowercaseFlag returns a boolean indicating whether `rf` has `RestoreNameLowercase` flag.
func (rf RestoreFlags) HasNameLowercaseFlag() bool {
	return rf.has(RestoreNameLowercase)
}

// HasNameDoubleQuotesFlag returns a boolean indicating whether `rf` has `RestoreNameDoubleQuotes` flag.
func (rf RestoreFlags) HasNameDoubleQuotesFlag() bool {
	return rf.has(RestoreNameDoubleQuotes)
}

// HasNameBackQuotesFlag returns a boolean indicating whether `rf` has `RestoreNameBackQuotes` flag.
func (rf RestoreFlags) HasNameBackQuotesFlag() bool {
	return rf.has(RestoreNameBackQuotes)
}

// HasSpacesAroundBinaryOperationFlag returns a boolean indicating
// whether `rf` has `RestoreSpacesAroundBinaryOperation` flag.
func (rf RestoreFlags) HasSpacesAroundBinaryOperationFlag() bool {
	return rf.has(RestoreSpacesAroundBinaryOperation)
}

// HasRestoreBracketAroundBinaryOperation returns a boolean indicating
// whether `rf` has `RestoreBracketAroundBinaryOperation` flag.
func (rf RestoreFlags) HasRestoreBracketAroundBinaryOperation() bool {
	return rf.has(RestoreBracketAroundBinaryOperation)
}

// HasStringWithoutDefaultCharset returns a boolean indicating
// whether `rf` has `RestoreStringWithoutDefaultCharset` flag.
func (rf RestoreFlags) HasStringWithoutDefaultCharset() bool {
	return rf.has(RestoreStringWithoutDefaultCharset)
}

// HasRestoreBracketAroundBetweenExpr returns a boolean indicating
// whether `rf` has `RestoreBracketAroundBetweenExpr` flag.
func (rf RestoreFlags) HasRestoreBracketAroundBetweenExpr() bool {
	return rf.has(RestoreBracketAroundBetweenExpr)
}

// HasRestoreSkipRedundantParentheses returns a boolean indicating whether
// `rf` has `RestoreSkipRedundantParentheses` flag.
func (rf RestoreFlags) HasRestoreSkipRedundantParentheses() bool {
	return rf.has(RestoreSkipRedundantParentheses)
}

// HasStringWithoutCharset returns a boolean indicating whether `rf` has `RestoreStringWithoutCharset` flag.
func (rf RestoreFlags) HasStringWithoutCharset() bool {
	return rf.has(RestoreStringWithoutCharset)
}

// HasTiDBSpecialCommentFlag returns a boolean indicating whether `rf` has `RestoreTiDBSpecialComment` flag.
func (rf RestoreFlags) HasTiDBSpecialCommentFlag() bool {
	return rf.has(RestoreTiDBSpecialComment)
}

// HasSkipPlacementRuleForRestoreFlag returns a boolean indicating whether `rf` has `SkipPlacementRuleForRestore` flag.
func (rf RestoreFlags) HasSkipPlacementRuleForRestoreFlag() bool {
	return rf.has(SkipPlacementRuleForRestore)
}

// HasRestoreWithTTLEnableOff returns a boolean indicating
// whether to force set TTL_ENABLE='OFF' when restoring a TTL table
func (rf RestoreFlags) HasRestoreWithTTLEnableOff() bool {
	return rf.has(RestoreWithTTLEnableOff)
}

// HasRestoreForNonPrepPlanCache returns a boolean indicating whether `rf` has `RestoreForNonPrepPlanCache` flag.
func (rf RestoreFlags) HasRestoreForNonPrepPlanCache() bool {
	return rf.has(RestoreForNonPrepPlanCache)
}

// HasRestoreForExpressionKey reports whether to preserve syntax for a statement-local expression key.
func (rf RestoreFlags) HasRestoreForExpressionKey() bool {
	return rf.has(RestoreForExpressionKey)
}

// RestoreWriter is the interface for `Restore` to write.
type RestoreWriter interface {
	io.Writer
	io.StringWriter
}

// RestoreCtx holds flags and output state for ast.Node.Restore.
//
// Quoted string literals emitted via RestoreCtx always escape backslashes, so
// callers that re-parse or execute restored SQL must not enable
// NO_BACKSLASH_ESCAPES. WriteString and WriteName are for ast.Node.Restore
// implementations only; general callers should use QuoteIdent /
// QuoteIdentWithANSIQuotes, QuoteString / AppendQuotedString, or package
// sqlescape.
type RestoreCtx struct {
	Flags     RestoreFlags
	In        RestoreWriter
	DefaultDB string
	// ParentBinaryOp stores the parent opcode.Op as an int; 0 means no parent.
	// Expression Restore callers set it while restoring a child so parentheses
	// removal can compare the child expression's precedence with the surrounding
	// operator. Callers must restore the previous value before returning.
	ParentBinaryOp int
	// ParentBinarySide records whether the current child is on the left or right
	// side of ParentBinaryOp. It is interpreted by expression restore using the
	// internal left/right constants in ast/expressions.go and is meaningful only
	// together with ParentBinaryOp.
	//
	// Examples:
	// - In `(a + b) * c`, the `(a + b)` child is the left side of `*`, so `+`
	//   must keep its parentheses.
	// - In `a + (b * c)`, the `(b * c)` child is the right side of `+`, so `*`
	//   can drop its parentheses because it binds tighter.
	// - In `a - (b - c)`, the right-side marker makes the same-precedence `-`
	//   child keep parentheses because subtraction is not associative.
	//
	// Callers must restore the previous value before returning.
	ParentBinarySide int
	// InUnaryOperation marks that a child expression is being restored as a unary
	// operand. Callers must restore the previous value before returning.
	InUnaryOperation bool
	CTERestorer
}

// NewRestoreCtx returns a new `RestoreCtx`.
func NewRestoreCtx(flags RestoreFlags, in RestoreWriter) *RestoreCtx {
	return &RestoreCtx{Flags: flags, In: in, DefaultDB: ""}
}

// WriteKeyWord writes the `keyWord` into writer.
// `keyWord` will be converted format(uppercase and lowercase for now) according to `RestoreFlags`.
func (ctx *RestoreCtx) WriteKeyWord(keyWord string) {
	switch {
	case ctx.Flags.HasKeyWordUppercaseFlag():
		keyWord = strings.ToUpper(keyWord)
	case ctx.Flags.HasKeyWordLowercaseFlag():
		keyWord = strings.ToLower(keyWord)
	}
	ctx.In.WriteString(keyWord)
}

// WriteWithSpecialComments writes a string with a special comment wrapped.
func (ctx *RestoreCtx) WriteWithSpecialComments(featureID string, fn func() error) error {
	if !ctx.Flags.HasTiDBSpecialCommentFlag() {
		return fn()
	}
	ctx.WritePlain("/*T!")
	if len(featureID) != 0 {
		ctx.WritePlainf("[%s]", featureID)
	}
	ctx.WritePlain(" ")
	if err := fn(); err != nil {
		return err
	}
	ctx.WritePlain(" */")
	return nil
}

// WriteKeyWordWithSpecialComments writes a keyword with a special comment wrapped.
func (ctx *RestoreCtx) WriteKeyWordWithSpecialComments(featureID string, keyWord string) {
	_ = ctx.WriteWithSpecialComments(featureID, func() error {
		ctx.WriteKeyWord(keyWord)
		return nil
	})
}

// WriteString writes str into writer, wrapped in quotes and escaped according to RestoreFlags.
// When either RestoreStringSingleQuotes or RestoreStringDoubleQuotes is set, backslashes are
// always escaped. This method is intended for ast.Node.Restore implementations; general callers
// should use QuoteString or AppendQuotedString.
func (ctx *RestoreCtx) WriteString(str string) {
	quotes := ""
	switch {
	case ctx.Flags.HasStringSingleQuotesFlag():
		str = strings.ReplaceAll(str, `\`, `\\`)
		str = strings.ReplaceAll(str, `'`, `''`)
		quotes = `'`
	case ctx.Flags.HasStringDoubleQuotesFlag():
		str = strings.ReplaceAll(str, `\`, `\\`)
		str = strings.ReplaceAll(str, `"`, `""`)
		quotes = `"`
	}
	ctx.In.WriteString(quotes)
	ctx.In.WriteString(str)
	ctx.In.WriteString(quotes)
}

// WriteName writes name into writer, wrapped in quotes and escaped according to RestoreFlags.
// This method is intended for ast.Node.Restore implementations; general callers should use
// QuoteIdent or QuoteIdentWithANSIQuotes.
func (ctx *RestoreCtx) WriteName(name string) {
	switch {
	case ctx.Flags.HasNameUppercaseFlag():
		name = strings.ToUpper(name)
	case ctx.Flags.HasNameLowercaseFlag():
		name = strings.ToLower(name)
	}
	quotes := ""
	switch {
	case ctx.Flags.HasNameDoubleQuotesFlag():
		name = strings.ReplaceAll(name, `"`, `""`)
		quotes = `"`
	case ctx.Flags.HasNameBackQuotesFlag():
		name = strings.ReplaceAll(name, "`", "``")
		quotes = "`"
	}

	// use `WriteString` directly instead of `fmt.Fprint` to get a better performance.
	ctx.In.WriteString(quotes)
	ctx.In.WriteString(name)
	ctx.In.WriteString(quotes)
}

// WritePlain writes the plain text into writer without any handling.
func (ctx *RestoreCtx) WritePlain(plainText string) {
	ctx.In.WriteString(plainText)
}

// WritePlainf write the plain text into writer without any handling.
func (ctx *RestoreCtx) WritePlainf(format string, a ...any) {
	fmt.Fprintf(ctx.In, format, a...)
}

// CTERestorer is used by WithClause related nodes restore.
type CTERestorer struct {
	CTENames []string
}

// IsCTETableName returns true if the given tableName comes from CTE.
func (c *CTERestorer) IsCTETableName(nameL string) bool {
	return slices.Contains(c.CTENames, nameL)
}

// RecordCTEName records the CTE name.
func (c *CTERestorer) RecordCTEName(nameL string) {
	c.CTENames = append(c.CTENames, nameL)
}

// RestoreCTEFunc is used to restore CTE.
func (c *CTERestorer) RestoreCTEFunc() func() {
	l := len(c.CTENames)
	return func() {
		if l == 0 {
			c.CTENames = nil
		} else {
			c.CTENames = c.CTENames[:l]
		}
	}
}

// Temporary compatibility shims removed in the final commit of this series.
var tempReplace = map[rune]string{
	'\000': "\\0",
	'\'':   "''",
	'\n':   "\\n",
	'\r':   "\\r",
}

// OutputFormat is temporarily retained until all callers migrate in subsequent commits.
func OutputFormat(s string) string {
	var buf bytes.Buffer
	for _, old := range s {
		if newVal, ok := tempReplace[old]; ok {
			buf.WriteString(newVal)
			continue
		}
		buf.WriteRune(old)
	}
	return buf.String()
}

// HasStringEscapeBackslashFlag is temporarily retained until all callers migrate in subsequent commits.
func (rf RestoreFlags) HasStringEscapeBackslashFlag() bool {
	return rf.has(RestoreStringEscapeBackslash)
}
