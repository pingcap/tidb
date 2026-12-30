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

package sqlfile

import (
	"fmt"

	"github.com/pingcap/tidb/pkg/dumpformat"
	"github.com/pingcap/tidb/pkg/parser/format"
)

// nullToken is the SQL NULL literal written for NULL fields.
var nullToken = []byte("NULL")

// AppendValue appends one field's SQL encoding (a numeric literal, a quoted and
// escaped string, an x'..' hex literal, or NULL) to dst and returns the extended
// slice. val is the caller-produced raw value bytes; isNull selects NULL. It is
// the per-value framing used by Writer, exported for callers that format a
// single value rather than a whole INSERT row (e.g. primary-key chunk bounds).
func AppendValue(dst, val []byte, isNull bool, kind dumpformat.FieldKind, escapeBackslash bool) []byte {
	if isNull {
		return append(dst, nullToken...)
	}
	switch kind {
	case dumpformat.KindNumber:
		return append(dst, val...)
	case dumpformat.KindBytes:
		return fmt.Appendf(dst, "x'%x'", val)
	default: // dumpformat.KindString
		return format.AppendQuotedString(dst, val, escapeBackslash)
	}
}
