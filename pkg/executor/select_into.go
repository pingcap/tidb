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
	"github.com/pingcap/tidb/pkg/lightning/importdef"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/hack"
)

// SelectIntoExec represents a SelectInto executor.
type SelectIntoExec struct {
	exec.BaseExecutor
	intoOpt *ast.SelectIntoOption
	importdef.LineFieldsInfo

	lineBuf   []byte
	realBuf   []byte
	fieldBuf  []byte
	escapeBuf []byte
	enclosed  bool
	writer    *bufio.Writer
	dstFile   *os.File
	chk       *chunk.Chunk
	started   bool
	// Binary values need the client charset's multibyte escape rules on export.
	binaryEscapeEncoding charset.Encoding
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
	s.binaryEscapeEncoding = nil
	if s.FieldsEscapedBy == `\` {
		clientCharset, _ := s.Ctx().GetSessionVars().GetSystemVar(vardef.CharacterSetClient)
		if clientCharset == charset.CharsetGBK || clientCharset == charset.CharsetGB18030 {
			s.binaryEscapeEncoding = charset.FindEncoding(clientCharset)
		}
	}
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

func (s *SelectIntoExec) escapeField(f []byte, enclosure, terminator string, escapeLineTerminator, doubleEnclosure bool, binaryEncoding charset.Encoding) []byte {
	hasEscape := len(s.FieldsEscapedBy) > 0
	if !hasEscape && !doubleEnclosure {
		return f
	}
	s.escapeBuf = s.escapeBuf[:0]
	input := string(hack.String(f))
	nextCharacter := 0
	for i, b := range f {
		escape := false
		if binaryEncoding != nil && i == nextCharacter {
			enc := binaryEncoding
			if len(f)-i < 4 {
				// GB18030's four-byte length check needs a complete prefix.
				enc = charset.EncodingGBKImpl
			}
			size := enc.MbLen(input[i:])
			nextCharacter = i + max(1, size)
			// LOAD DATA recognizes complete multibyte characters before escapes.
			// Escape the lead as well as a trailing backslash so the escaped tail
			// cannot be mistaken for part of an unescaped character. Invalid leads
			// also need protection from an escape inserted before the next byte.
			escape = (size == 2 && f[i+1] == '\\') || (size == 0 && b >= 0x81 && b <= 0xfe)
		}
		switch {
		case doubleEnclosure && b == enclosure[0]:
			// LOAD DATA reads a doubled enclosure as one literal byte.
			s.escapeBuf = append(s.escapeBuf, b)
		case !hasEscape:
			// Copy bytes other than the enclosure verbatim when escaping is disabled.
		case b == 0:
			// we always escape 0
			escape = true
			b = '0'
		case b == s.FieldsEscapedBy[0] || (len(enclosure) > 0 && b == enclosure[0]):
			escape = true
		case !s.enclosed && len(s.FieldsTerminatedBy) > 0 && b == s.FieldsTerminatedBy[0]:
			// if field is enclosed, we only escape line terminator, otherwise both field and line terminator will be escaped
			escape = true
		case escapeLineTerminator && len(s.LinesTerminatedBy) > 0 && b == s.LinesTerminatedBy[0]:
			escape = true
		}
		if escape {
			s.escapeBuf = append(s.escapeBuf, s.FieldsEscapedBy[0])
		}
		s.escapeBuf = append(s.escapeBuf, b)
	}
	if binaryEncoding != nil && !s.enclosed &&
		((len(s.FieldsTerminatedBy) > 1 && s.FieldsTerminatedBy[0] == s.FieldsEscapedBy[0]) ||
			(len(s.LinesTerminatedBy) > 1 && s.LinesTerminatedBy[0] == s.FieldsEscapedBy[0])) {
		// An added lead escape can form a terminator, which LOAD DATA recognizes
		// before escapes. Include the following separator when checking boundaries.
		fieldEnd := len(s.escapeBuf)
		s.escapeBuf = append(s.escapeBuf, terminator...)
		for i := 0; i < fieldEnd; i++ {
			for _, delim := range []string{s.FieldsTerminatedBy, s.LinesTerminatedBy} {
				size := min(len(delim), len(s.escapeBuf)-i)
				if size > 0 && bytes.Equal(s.escapeBuf[i:i+size], []byte(delim)[:size]) {
					// A partial match can continue in the next field or row. Keep
					// legacy escaping to avoid creating a field or row boundary.
					return s.escapeField(f, enclosure, terminator, escapeLineTerminator, doubleEnclosure, nil)
				}
			}
			if s.escapeBuf[i] == s.FieldsEscapedBy[0] {
				i++
			}
		}
		s.escapeBuf = s.escapeBuf[:fieldEnd]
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
	// A matching line prefix can swallow the opening enclosure or look like
	// a doubled closing enclosure to LOAD DATA.
	optionalEnclosureStartsLineTerminator := encloseOpt && len(s.LinesTerminatedBy) > 0 &&
		s.LinesTerminatedBy[0] == encloseByte
	// LOAD DATA decodes these bytes as control characters after an escape.
	bitEnclosureNeedsLiteral := false
	if len(s.FieldsEscapedBy) > 0 && encloseByte != s.FieldsEscapedBy[0] {
		switch encloseByte {
		case '0', 'b', 'n', 'r', 't', 'Z':
			bitEnclosureNeedsLiteral = true
		}
	}
	// LOAD DATA recognizes unquoted terminators before escapes.
	escapeIsTerminator := len(s.FieldsEscapedBy) > 0 &&
		(s.FieldsEscapedBy == s.FieldsTerminatedBy || s.FieldsEscapedBy == s.LinesTerminatedBy)
	escapeUnquoted := !escapeIsTerminator && len(s.FieldsTerminatedBy) <= 1 && len(s.LinesTerminatedBy) <= 1
	// LOAD DATA recognizes enclosure before escaping, including inside quoted
	// fields. Preserve legacy BIT bytes when both use the same character.
	keepBitLiteral := encloseFlag && s.FieldsEscapedBy == s.FieldsEnclosedBy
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
			isBit := typeInfo.GetType() == mysql.TypeBit
			keepVectorLiteral := et == types.ETVectorFloat32 && optionalEnclosureStartsLineTerminator
			// LOAD DATA treats an escaped N alone or an unquoted NULL as SQL NULL.
			encloseBitNullMarker := false
			if isBit && encloseOpt && encloseByte == 'N' &&
				len(s.FieldsEscapedBy) > 0 && !keepBitLiteral && escapeUnquoted && !optionalEnclosureStartsLineTerminator {
				switch string(row.GetBytes(j)) {
				case "N", "NULL":
					encloseBitNullMarker = true
				}
			}
			s.enclosed = encloseFlag && (!encloseOpt || encloseBitNullMarker || (!keepVectorLiteral && s.considerEncloseOpt(et)))
			if s.enclosed {
				s.lineBuf = append(s.lineBuf, encloseByte)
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

			isVectorOrBit := et == types.ETVectorFloat32 || isBit
			useVectorOrBitEscaping := isVectorOrBit && (s.enclosed || escapeUnquoted) &&
				!(isBit && keepBitLiteral) && !keepVectorLiteral
			if et == types.ETString || et == types.ETJson || useVectorOrBitEscaping {
				// LOAD DATA treats line terminators inside enclosed fields as data.
				escapeLineTerminator := !isVectorOrBit || !s.enclosed
				// Doubling an enclosed BIT 'N' avoids the LOAD DATA NULL marker.
				doubleEnclosure := s.enclosed && (et == types.ETVectorFloat32 || (isBit && encloseByte == 'N'))
				enclosure := s.FieldsEnclosedBy
				if isBit && bitEnclosureNeedsLiteral {
					doubleEnclosure = s.enclosed
					if !s.enclosed {
						enclosure = ""
					}
				}
				var binaryEncoding charset.Encoding
				if (types.IsBinaryStr(typeInfo) || isBit) &&
					!(s.enclosed && enclosure == s.FieldsEscapedBy) && !(!s.enclosed && escapeIsTerminator) {
					binaryEncoding = s.binaryEscapeEncoding
				}
				terminator := s.FieldsTerminatedBy
				if j == len(cols)-1 {
					terminator = s.LinesTerminatedBy
				}
				s.lineBuf = append(s.lineBuf, s.escapeField(s.fieldBuf, enclosure, terminator, escapeLineTerminator, doubleEnclosure, binaryEncoding)...)
			} else {
				s.lineBuf = append(s.lineBuf, s.fieldBuf...)
			}
			if s.enclosed {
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
