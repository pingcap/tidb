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

package core

import (
	"bytes"
	"io"

	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/format"
)

// Each keyable ancestor stores its own restored text. Skip large keys to
// bound the cost of retaining repeated literals during planning.
const maxOnDuplicateExprKeyBytes = 4 << 10

// onDuplicateExprKeyBuilder builds normalized expression text without erasing
// literal syntax differences. Its keys are valid within one statement, where
// session charset and collation are fixed.
type onDuplicateExprKeyBuilder struct {
	buf        bytes.Buffer
	overflow   bool
	restoreCtx format.RestoreCtx
}

func (b *onDuplicateExprKeyBuilder) build(node ast.Node) (string, bool) {
	b.buf.Reset()
	b.overflow = false
	b.restoreCtx = format.RestoreCtx{
		Flags: format.DefaultRestoreFlags | format.RestoreSpacesAroundBinaryOperation | format.RestoreForExpressionKey,
		In:    b,
	}
	if err := node.Restore(&b.restoreCtx); err != nil || b.overflow {
		return "", false
	}
	return b.buf.String(), true
}

// RestoreCtx ignores write errors, so remember overflow and never use a truncated key.
func (b *onDuplicateExprKeyBuilder) Write(p []byte) (int, error) {
	if b.overflow || len(p) > maxOnDuplicateExprKeyBytes-b.buf.Len() {
		b.overflow = true
		return 0, io.ErrShortWrite
	}
	return b.buf.Write(p)
}

func (b *onDuplicateExprKeyBuilder) WriteString(s string) (int, error) {
	if b.overflow || len(s) > maxOnDuplicateExprKeyBytes-b.buf.Len() {
		b.overflow = true
		return 0, io.ErrShortWrite
	}
	return b.buf.WriteString(s)
}

// isOnDuplicateFuncCallSafeToRestore checks the argument shapes assumed by
// FuncCallExpr.Restore. Quoted function names can bypass syntax-specific parser
// rules, and memo keys are built before builtin argument validation.
func isOnDuplicateFuncCallSafeToRestore(call *ast.FuncCallExpr) bool {
	switch call.FnName.L {
	case ast.Convert, ast.Extract, ast.Position:
		return len(call.Args) == 2
	case ast.AddDate, ast.SubDate, ast.DateAdd, ast.DateSub:
		return len(call.Args) == 3
	case ast.DateLiteral, ast.TimeLiteral, ast.TimestampLiteral:
		return len(call.Args) == 1
	case ast.Trim:
		return len(call.Args) >= 1 && len(call.Args) <= 3
	case ast.WeightString:
		if len(call.Args) == 1 {
			return true
		}
		if len(call.Args) != 3 {
			return false
		}
		arg, ok := call.Args[1].(ast.ValueExpr)
		if !ok {
			return false
		}
		padding, ok := arg.GetValue().(string)
		return ok && (padding == "CHAR" || padding == "BINARY")
	default:
		return true
	}
}
