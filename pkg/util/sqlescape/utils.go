// Copyright 2021 PingCAP, Inc.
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

// Package sqlescape formats internal SQL statements from a printf-like template
// and typed arguments (for example, when calling ExecRestrictedSQL or
// ExecuteInternal).
//
// Placeholder %n formats a string identifier with format.QuoteIdent (always
// backticks). Placeholder %? formats values by type, delegating string, JSON,
// and []byte arguments to format.AppendQuotedString(..., true) (canonical
// backslash escaping, matching internal sessions where NO_BACKSLASH_ESCAPES is
// stripped). Do not wrap %n or %? in extra quotes, and do not splice raw SQL
// expressions containing '%' into the template alongside arguments.
//
// For formatting a single raw token (or when ANSI_QUOTES or toggleable
// NO_BACKSLASH_ESCAPES is required), use pkg/parser/format directly. For
// formatting an AST node, use ast.Node.Restore.
package sqlescape

import (
	"encoding/json"
	"io"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/parser/format"
	"github.com/pingcap/tidb/pkg/util/hack"
)

// escapeSQL is the internal impl of EscapeSQL and FormatSQL.
func escapeSQL(sql string, args ...any) ([]byte, error) {
	buf := make([]byte, 0, len(sql))
	argPos := 0
	for i := 0; i < len(sql); i++ {
		q := strings.IndexByte(sql[i:], '%')
		if q == -1 {
			buf = append(buf, sql[i:]...)
			break
		}
		buf = append(buf, sql[i:i+q]...)
		i += q

		ch := byte(0)
		if i+1 < len(sql) {
			ch = sql[i+1] // get the specifier
		}
		switch ch {
		case 'n':
			if argPos >= len(args) {
				return nil, errors.Errorf("missing arguments, need %d-th arg, but only got %d args", argPos+1, len(args))
			}
			arg := args[argPos]
			argPos++

			v, ok := arg.(string)
			if !ok {
				return nil, errors.Errorf("expect a string identifier, got %v", arg)
			}
			buf = append(buf, format.QuoteIdent(v)...)
			i++ // skip specifier
		case '?':
			if argPos >= len(args) {
				return nil, errors.Errorf("missing arguments, need %d-th arg, but only got %d args", argPos+1, len(args))
			}
			arg := args[argPos]
			argPos++

			if arg == nil {
				buf = append(buf, "NULL"...)
			} else {
				switch v := arg.(type) {
				case int:
					buf = strconv.AppendInt(buf, int64(v), 10)
				case int8:
					buf = strconv.AppendInt(buf, int64(v), 10)
				case int16:
					buf = strconv.AppendInt(buf, int64(v), 10)
				case int32:
					buf = strconv.AppendInt(buf, int64(v), 10)
				case int64:
					buf = strconv.AppendInt(buf, v, 10)
				case uint:
					buf = strconv.AppendUint(buf, uint64(v), 10)
				case uint8:
					buf = strconv.AppendUint(buf, uint64(v), 10)
				case uint16:
					buf = strconv.AppendUint(buf, uint64(v), 10)
				case uint32:
					buf = strconv.AppendUint(buf, uint64(v), 10)
				case uint64:
					buf = strconv.AppendUint(buf, v, 10)
				case float32:
					buf = strconv.AppendFloat(buf, float64(v), 'g', -1, 32)
				case float64:
					buf = strconv.AppendFloat(buf, v, 'g', -1, 64)
				case bool:
					buf = appendSQLArgBool(buf, v)
				case time.Time:
					if v.IsZero() {
						buf = append(buf, "'0000-00-00'"...)
					} else {
						buf = append(buf, '\'')
						buf = v.AppendFormat(buf, "2006-01-02 15:04:05.999999")
						buf = append(buf, '\'')
					}
				case json.RawMessage:
					buf = format.AppendQuotedString(buf, v, true)
				case []byte:
					if v == nil {
						buf = append(buf, "NULL"...)
					} else {
						buf = append(buf, "_binary"...)
						buf = format.AppendQuotedString(buf, v, true)
					}
				case string:
					buf = appendSQLArgString(buf, v)
				case []string:
					for i, k := range v {
						if i > 0 {
							buf = append(buf, ',')
						}
						buf = format.AppendQuotedString(buf, hack.Slice(k), true)
					}
				case []float32:
					for i, k := range v {
						if i > 0 {
							buf = append(buf, ',')
						}
						buf = strconv.AppendFloat(buf, float64(k), 'g', -1, 32)
					}
				case []float64:
					for i, k := range v {
						if i > 0 {
							buf = append(buf, ',')
						}
						buf = strconv.AppendFloat(buf, k, 'g', -1, 64)
					}
				default:
					// slow path based on reflection
					reflectTp := reflect.TypeOf(arg)
					kind := reflectTp.Kind()
					switch kind {
					case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
						buf = strconv.AppendInt(buf, reflect.ValueOf(arg).Int(), 10)
					case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
						buf = strconv.AppendUint(buf, reflect.ValueOf(arg).Uint(), 10)
					case reflect.Float32:
						buf = strconv.AppendFloat(buf, reflect.ValueOf(arg).Float(), 'g', -1, 32)
					case reflect.Float64:
						buf = strconv.AppendFloat(buf, reflect.ValueOf(arg).Float(), 'g', -1, 64)
					case reflect.Bool:
						buf = appendSQLArgBool(buf, reflect.ValueOf(arg).Bool())
					case reflect.String:
						buf = appendSQLArgString(buf, reflect.ValueOf(arg).String())
					default:
						return nil, errors.Errorf("unsupported %d-th argument: %v", argPos, arg)
					}
				}
			}
			i++ // skip specifier
		case '%':
			buf = append(buf, '%')
			i++ // skip specifier
		default:
			buf = append(buf, '%')
		}
	}
	return buf, nil
}

func appendSQLArgBool(buf []byte, v bool) []byte {
	if v {
		return append(buf, '1')
	}
	return append(buf, '0')
}

func appendSQLArgString(buf []byte, s string) []byte {
	return format.AppendQuotedString(buf, hack.Slice(s), true)
}

// EscapeSQL formats typed arguments into a SQL template and returns the SQL
// string or a formatting error. Use this for internal SQL when the template or
// argument types are dynamic and formatting errors should be handled rather
// than panicked on.
//
// Supported format specifiers:
//  1. %?: automatic conversion by argument type (e.g. []string -> 's1','s2',
//     string -> single-quoted literal with canonical backslash escaping).
//  2. %%: literal '%'.
//  3. %n: backtick-quoted SQL identifier (e.g. EscapeSQL("USE %n", db)).
//
// Do not wrap specifiers in quotes, and do not splice raw SQL expressions
// containing '%' into the template alongside arguments:
//
//	EscapeSQL("select '%?", ";SQL injection!;") => "select '';SQL injection!;'".
//
// It is still the caller's responsibility to write safe SQL.
func EscapeSQL(sql string, args ...any) (string, error) {
	str, err := escapeSQL(sql, args...)
	return string(str), err
}

// MustEscapeSQL is like EscapeSQL but panics on formatting errors. Use this
// for static internal SQL templates with statically known argument types.
func MustEscapeSQL(sql string, args ...any) string {
	r, err := EscapeSQL(sql, args...)
	if err != nil {
		panic(err)
	}
	return r
}

// FormatSQL is the io.Writer variant of EscapeSQL. Use this when streaming or
// writing a formatted internal SQL statement into an io.Writer and handling
// formatting or write errors.
func FormatSQL(w io.Writer, sql string, args ...any) error {
	buf, err := escapeSQL(sql, args...)
	if err != nil {
		return err
	}
	_, err = w.Write(buf)
	return err
}

// MustFormatSQL is like MustEscapeSQL for writing into a *strings.Builder
// (whose Write never returns an error). Use this for static internal SQL
// templates with statically known argument types when building SQL directly
// into an existing strings.Builder.
func MustFormatSQL(w *strings.Builder, sql string, args ...any) {
	err := FormatSQL(w, sql, args...)
	if err != nil {
		panic(err)
	}
}

// EscapeString is temporarily retained until all callers migrate in subsequent commits.
func EscapeString(s string) string {
	quoted := format.QuoteString(s)
	return quoted[1 : len(quoted)-1]
}
