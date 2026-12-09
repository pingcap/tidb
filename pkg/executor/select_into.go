// Copyright 2020 PingCAP, Inc.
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

package executor

import (
	"bufio"
	"bytes"
	"context"
	"math"
	"os"
	"strconv"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
)

// SelectIntoExec represents a SelectInto executor.
type SelectIntoExec struct {
	exec.BaseExecutor
	intoOpt *ast.SelectIntoOption
	core.LineFieldsInfo

	lineBuf   []byte
	realBuf   []byte
	fieldBuf  []byte
	escapeBuf []byte
	enclosed  bool
	writer    *bufio.Writer
	dstFile   *os.File
	chk       *chunk.Chunk
	started   bool
}

// Open implements the Executor Open interface.
func (s *SelectIntoExec) Open(ctx context.Context) error {
	// only 'select ... into outfile' is supported now
	if s.intoOpt.Tp != ast.SelectIntoOutfile {
		return errors.New("unsupported SelectInto type")
	}

	// MySQL-compatible behavior: allow files to be group-readable
	f, err := os.OpenFile(s.intoOpt.FileName, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0640) // #nosec G302
	if err != nil {
		return errors.Trace(err)
	}
	s.started = true
	s.dstFile = f
	s.writer = bufio.NewWriter(s.dstFile)
	s.chk = exec.TryNewCacheChunk(s.Children(0))
	s.lineBuf = make([]byte, 0, 1024)
	s.fieldBuf = make([]byte, 0, 64)
	s.escapeBuf = make([]byte, 0, 64)
	return s.BaseExecutor.Open(ctx)
}

// Next implements the Executor Next interface.
func (s *SelectIntoExec) Next(ctx context.Context, _ *chunk.Chunk) error {
	for {
		if err := exec.Next(ctx, s.Children(0), s.chk); err != nil {
			return err
		}
		if s.chk.NumRows() == 0 {
			break
		}
		if err := s.dumpToOutfile(); err != nil {
			return err
		}
	}
	return nil
}

func (*SelectIntoExec) considerEncloseOpt(et types.EvalType) bool {
	return et == types.ETString || et == types.ETDuration ||
		et == types.ETTimestamp || et == types.ETDatetime ||
		et == types.ETJson || et == types.ETVectorFloat32
}

func startsOutfileTerminator(b byte, suffix []byte, terminator string) bool {
	return len(terminator) > 0 && b == terminator[0] && bytes.HasPrefix(suffix, []byte(terminator[1:]))
}

// outfileTerminatorEscapeOffset finds a byte that can be escaped without
// invoking a LOAD DATA control escape or the NULL marker.
func outfileTerminatorEscapeOffset(terminator string, escapeByte byte) int {
	for i := range len(terminator) {
		switch terminator[i] {
		case 0, '0', 'b', 'n', 'r', 't', 'Z', 'N', escapeByte:
			continue
		}
		return i
	}
	return -1
}

func needsOutfileTerminatorEscape(f []byte, i int, suffix []byte, terminator string, offset int) bool {
	return offset >= 0 && i >= offset && f[i] == terminator[offset] &&
		bytes.Equal(f[i-offset:i], []byte(terminator[:offset])) &&
		bytes.HasPrefix(suffix, []byte(terminator[offset+1:]))
}

// escapeUnquotedVectorOrBit checks each position against the escaped suffix
// and the separator that follows this field.
func (s *SelectIntoExec) escapeUnquotedVectorOrBit(f []byte, followingSeparator string) ([]byte, error) {
	end := 2 * len(f)
	size := end + len(followingSeparator)
	if cap(s.escapeBuf) < size {
		s.escapeBuf = make([]byte, size)
	}
	buf := s.escapeBuf[:size]
	copy(buf[end:], followingSeparator)
	pos := end
	escapeByte := s.FieldsEscapedBy[0]
	fieldTerminator, lineTerminator := s.FieldsTerminatedBy, s.LinesTerminatedBy
	fieldOffset := outfileTerminatorEscapeOffset(fieldTerminator, escapeByte)
	lineOffset := outfileTerminatorEscapeOffset(lineTerminator, escapeByte)
	for i := len(f) - 1; i >= 0; i-- {
		b := f[i]
		suffix := buf[pos:]
		escape := true
		switch {
		case b == 0:
			b = '0'
		case b == escapeByte || (len(s.FieldsEnclosedBy) > 0 && b == s.FieldsEnclosedBy[0]):
		case needsOutfileTerminatorEscape(f, i, suffix, fieldTerminator, fieldOffset) ||
			needsOutfileTerminatorEscape(f, i, suffix, lineTerminator, lineOffset):
		default:
			escape = false
		}
		pos--
		buf[pos] = b
		if escape {
			pos--
			buf[pos] = escapeByte
		}
		if startsOutfileTerminator(buf[pos], buf[pos+1:], fieldTerminator) ||
			startsOutfileTerminator(buf[pos], buf[pos+1:], lineTerminator) {
			return nil, errors.New("cannot escape an unquoted VECTOR or BIT value with the configured terminators")
		}
	}
	return buf[pos:end], nil
}

func (s *SelectIntoExec) escapeField(f []byte, isVectorOrBit bool) []byte {
	if len(s.FieldsEscapedBy) == 0 {
		return f
	}
	s.escapeBuf = s.escapeBuf[:0]
	quotedVectorOrBit := isVectorOrBit && s.enclosed
	for _, b := range f {
		escape := false
		switch {
		case b == 0:
			// we always escape 0
			escape = true
			b = '0'
		case quotedVectorOrBit && b == s.FieldsEnclosedBy[0]:
			// Doubling preserves enclosure bytes such as '0', which would
			// become control bytes if prefixed by the escape character.
			s.escapeBuf = append(s.escapeBuf, b)
		case b == s.FieldsEscapedBy[0] || (len(s.FieldsEnclosedBy) > 0 && b == s.FieldsEnclosedBy[0]):
			escape = true
		case !s.enclosed && len(s.FieldsTerminatedBy) > 0 && b == s.FieldsTerminatedBy[0]:
			// Field terminators only separate unquoted fields.
			escape = true
		case !quotedVectorOrBit && len(s.LinesTerminatedBy) > 0 && b == s.LinesTerminatedBy[0]:
			escape = true
		}
		if escape {
			s.escapeBuf = append(s.escapeBuf, s.FieldsEscapedBy[0])
		}
		s.escapeBuf = append(s.escapeBuf, b)
	}
	return s.escapeBuf
}

// dumpToOutfile writes the current chunk using the configured OUTFILE format.
// Line prefixes are written literally, outside field escaping and enclosure.
func (s *SelectIntoExec) dumpToOutfile() error {
	encloseFlag := false
	var encloseByte byte
	encloseOpt := false
	if len(s.FieldsEnclosedBy) > 0 {
		encloseByte = s.FieldsEnclosedBy[0]
		encloseFlag = true
		encloseOpt = s.FieldsOptEnclosed
	}
	nullTerm := []byte("\\N")
	if len(s.FieldsEscapedBy) > 0 {
		nullTerm[0] = s.FieldsEscapedBy[0]
	} else {
		nullTerm = []byte("NULL")
	}

	cols := s.Children(0).Schema().Columns
	s.lineBuf = append(s.lineBuf[:0], s.LinesStartingBy...)
	for i := range s.chk.NumRows() {
		row := s.chk.GetRow(i)
		s.lineBuf = s.lineBuf[:len(s.LinesStartingBy)]
		for j, col := range cols {
			if j != 0 {
				s.lineBuf = append(s.lineBuf, s.FieldsTerminatedBy...)
			}
			if row.IsNull(j) {
				s.lineBuf = append(s.lineBuf, nullTerm...)
				continue
			}
			typeInfo := col.GetType(s.Ctx().GetExprCtx().GetEvalCtx())
			et := typeInfo.EvalType()
			if (encloseFlag && !encloseOpt) ||
				(encloseFlag && encloseOpt && (s.considerEncloseOpt(et) ||
					typeInfo.GetType() == mysql.TypeBit)) {
				s.lineBuf = append(s.lineBuf, encloseByte)
				s.enclosed = true
			} else {
				s.enclosed = false
			}
			s.fieldBuf = s.fieldBuf[:0]
			switch col.GetType(s.Ctx().GetExprCtx().GetEvalCtx()).GetType() {
			case mysql.TypeTiny, mysql.TypeShort, mysql.TypeInt24, mysql.TypeLong, mysql.TypeYear:
				s.fieldBuf = strconv.AppendInt(s.fieldBuf, row.GetInt64(j), 10)
			case mysql.TypeLonglong:
				if mysql.HasUnsignedFlag(col.GetType(s.Ctx().GetExprCtx().GetEvalCtx()).GetFlag()) {
					s.fieldBuf = strconv.AppendUint(s.fieldBuf, row.GetUint64(j), 10)
				} else {
					s.fieldBuf = strconv.AppendInt(s.fieldBuf, row.GetInt64(j), 10)
				}
			case mysql.TypeFloat:
				s.realBuf, s.fieldBuf = DumpRealOutfile(s.realBuf, s.fieldBuf, float64(row.GetFloat32(j)), col.RetType)
			case mysql.TypeDouble:
				s.realBuf, s.fieldBuf = DumpRealOutfile(s.realBuf, s.fieldBuf, row.GetFloat64(j), col.RetType)
			case mysql.TypeNewDecimal:
				s.fieldBuf = append(s.fieldBuf, row.GetMyDecimal(j).String()...)
			case mysql.TypeString, mysql.TypeVarString, mysql.TypeVarchar,
				mysql.TypeTinyBlob, mysql.TypeMediumBlob, mysql.TypeLongBlob, mysql.TypeBlob:
				s.fieldBuf = append(s.fieldBuf, row.GetBytes(j)...)
			case mysql.TypeBit:
				s.fieldBuf = append(s.fieldBuf, row.GetBytes(j)...)
			case mysql.TypeDate, mysql.TypeDatetime, mysql.TypeTimestamp:
				s.fieldBuf = append(s.fieldBuf, row.GetTime(j).String()...)
			case mysql.TypeDuration:
				s.fieldBuf = append(s.fieldBuf, row.GetDuration(j, col.GetType(s.Ctx().GetExprCtx().GetEvalCtx()).GetDecimal()).String()...)
			case mysql.TypeEnum:
				s.fieldBuf = append(s.fieldBuf, row.GetEnum(j).String()...)
			case mysql.TypeSet:
				s.fieldBuf = append(s.fieldBuf, row.GetSet(j).String()...)
			case mysql.TypeJSON:
				s.fieldBuf = append(s.fieldBuf, row.GetJSON(j).String()...)
			case mysql.TypeTiDBVectorFloat32:
				s.fieldBuf = append(s.fieldBuf, row.GetVectorFloat32(j).String()...)
			}

			isVectorOrBit := et == types.ETVectorFloat32 || typeInfo.GetType() == mysql.TypeBit
			quotedVectorOrBit := isVectorOrBit && s.enclosed
			if quotedVectorOrBit && len(s.FieldsEscapedBy) == 0 {
				// LOAD DATA decodes doubled enclosure bytes inside quoted fields.
				for _, b := range s.fieldBuf {
					if b == encloseByte {
						s.lineBuf = append(s.lineBuf, b)
					}
					s.lineBuf = append(s.lineBuf, b)
				}
			} else if isVectorOrBit && !s.enclosed && len(s.FieldsEscapedBy) > 0 &&
				(len(s.FieldsTerminatedBy) > 1 || len(s.LinesTerminatedBy) > 1) {
				followingSeparator := s.FieldsTerminatedBy
				if j == len(cols)-1 {
					followingSeparator = s.LinesTerminatedBy
				}
				field, err := s.escapeUnquotedVectorOrBit(s.fieldBuf, followingSeparator)
				if err != nil {
					return err
				}
				s.lineBuf = append(s.lineBuf, field...)
			} else if et == types.ETString || et == types.ETJson || isVectorOrBit {
				s.lineBuf = append(s.lineBuf, s.escapeField(s.fieldBuf, isVectorOrBit)...)
			} else {
				s.lineBuf = append(s.lineBuf, s.fieldBuf...)
			}
			if (encloseFlag && !encloseOpt) ||
				(encloseFlag && encloseOpt && (s.considerEncloseOpt(et) ||
					typeInfo.GetType() == mysql.TypeBit)) {
				s.lineBuf = append(s.lineBuf, encloseByte)
			}
		}
		s.lineBuf = append(s.lineBuf, s.LinesTerminatedBy...)
		if _, err := s.writer.Write(s.lineBuf); err != nil {
			return errors.Trace(err)
		}
	}
	s.Ctx().GetSessionVars().StmtCtx.AddAffectedRows(uint64(s.chk.NumRows()))
	return nil
}

// Close implements the Executor Close interface.
func (s *SelectIntoExec) Close() error {
	if !s.started {
		return nil
	}
	err1 := s.writer.Flush()
	err2 := s.dstFile.Close()
	err3 := s.BaseExecutor.Close()
	if err1 != nil {
		return errors.Trace(err1)
	} else if err2 != nil {
		return errors.Trace(err2)
	}
	return err3
}

const (
	expFormatBig   = 1e15
	expFormatSmall = 1e-15
)

// DumpRealOutfile dumps a real number to lineBuf.
func DumpRealOutfile(realBuf, lineBuf []byte, v float64, tp *types.FieldType) (_, _ []byte) {
	prec := types.UnspecifiedLength
	if tp.GetDecimal() > 0 && tp.GetDecimal() != mysql.NotFixedDec {
		prec = tp.GetDecimal()
	}
	absV := math.Abs(v)
	if prec == types.UnspecifiedLength && (absV >= expFormatBig || (absV != 0 && absV < expFormatSmall)) {
		realBuf = strconv.AppendFloat(realBuf[:0], v, 'e', prec, 64)
		if idx := bytes.IndexByte(realBuf, '+'); idx != -1 {
			lineBuf = append(lineBuf, realBuf[:idx]...)
			lineBuf = append(lineBuf, realBuf[idx+1:]...)
		} else {
			lineBuf = append(lineBuf, realBuf...)
		}
	} else {
		lineBuf = strconv.AppendFloat(lineBuf, v, 'f', prec, 64)
	}
	return realBuf, lineBuf
}
