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

	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/format"
)

// onDuplicateExprKeyBuilder builds normalized expression text without erasing
// literal syntax differences. Its keys are valid within one statement, where
// session charset and collation are fixed.
type onDuplicateExprKeyBuilder struct {
	buf        bytes.Buffer
	restoreCtx format.RestoreCtx
}

func (b *onDuplicateExprKeyBuilder) build(node ast.Node) (string, bool) {
	b.buf.Reset()
	b.restoreCtx = format.RestoreCtx{
		Flags: format.DefaultRestoreFlags | format.RestoreSpacesAroundBinaryOperation | format.RestoreForExpressionKey,
		In:    &b.buf,
	}
	if err := node.Restore(&b.restoreCtx); err != nil {
		return "", false
	}
	return b.buf.String(), true
}
