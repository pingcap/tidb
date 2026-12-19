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

package util

import (
	"github.com/pingcap/tidb/pkg/errctx"
	"github.com/pingcap/tidb/pkg/expression/exprctx"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/collate"
)

// MViewRowCaster applies target column conversions before a refresh writes records directly.
type MViewRowCaster struct {
	ctx  exprctx.BuildContext
	cols []*table.Column
}

// NewMViewRowCaster uses the MV definition's SQL mode for writes without changing
// the truncation policy of the query producing the refresh rows.
func NewMViewRowCaster(ctx exprctx.BuildContext, cols []*table.Column) MViewRowCaster {
	level := errctx.ResolveErrLevel(false, !ctx.GetEvalCtx().SQLMode().HasStrictMode())
	return MViewRowCaster{ctx: exprctx.CtxWithHandleTruncateErrLevel(ctx, level), cols: cols}
}

// CastInsert converts the whole row to the target table's physical column types.
func (c *MViewRowCaster) CastInsert(row []types.Datum) error {
	for i, col := range c.cols {
		val, err := table.CastColumnValue(c.ctx, row[i], col.ToInfo(), false, false)
		if err != nil {
			return err
		}
		row[i] = val
	}
	return nil
}

// CastUpdate converts changed columns and reports whether the stored row will change.
// Rounding or clipping can turn a difference in the raw results into a no-op.
func (c *MViewRowCaster) CastUpdate(oldRow, newRow []types.Datum, touched []bool) (bool, error) {
	changed := false
	for i, dirty := range touched {
		if !dirty {
			continue
		}
		val, err := table.CastColumnValue(c.ctx, newRow[i], c.cols[i].ToInfo(), false, false)
		if err != nil {
			return false, err
		}
		cmp, err := val.Compare(c.ctx.GetEvalCtx().TypeCtx(), &oldRow[i], collate.GetBinaryCollator())
		if err != nil {
			return false, err
		}
		newRow[i] = val
		touched[i] = cmp != 0
		changed = changed || touched[i]
	}
	return changed, nil
}
