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

package importer

import (
	"context"
	"encoding/binary"
	"math"
	"strconv"
	"time"
	"unicode/utf8"
	"unsafe"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/errctx"
	tidbkv "github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/lightning/backend/kv"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/pingcap/tidb/pkg/meta/autoid"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/pingcap/tidb/pkg/util/rowcodec"
	"github.com/pingcap/tidb/pkg/util/stringutil"
)

var (
	nonUniqueIndexVal          = []byte{'0'}
	nonUniqueCommonHandleV1Val = []byte{0, tablecodec.IndexVersionFlag, 1}
	zeroPad10                  [10]byte
)

type fastIndexMeta struct {
	info             *model.IndexInfo
	indexID          int64
	indexPrefix      []byte
	colOffsets       []int
	colIDs           []int64
	needRestoredData bool
	valBuf           []types.Datum
	singleBuf        [1]types.Datum
	restoredEnc      rowcodec.Encoder

	// CommonHandle v1 restored-data metadata (precomputed once to avoid per-row allocations).
	// Each entry records a non-PK index column that needs restored data in the index value.
	chIdxRestoredPos   []int   // index into colOffsets / valBuf
	chIdxRestoredIsBin []bool  // true if bin collation -> store tail space count
	chRestoredColIDs   []int64 // non-PK restored index col IDs followed by PK restored col IDs
	chRestoredBuf      []types.Datum
}

// fastRowEncoder encodes standard non-partitioned public-column rows directly
// into RowV2 and Index KVs without per-row TableCommon.AddRecord / index.Create overhead.
type fastRowEncoder struct {
	en           *TableKVEncoder
	tblInfo      *model.TableInfo
	pkOffset     int // >= 0 if PKIsHandle, -1 if implicit _tidb_rowid or CommonHandle
	useNewCollat bool
	recordPrefix tidbkv.Key
	colIDs       []int64
	colTypes     []*types.FieldType
	colNotNull   []bool
	skipCol      []bool // true for PK handle columns skipped in RowV2 value (matches TableCommon.canSkip)
	skipNull     []bool // true when NULL value should be skipped in RowV2 (matches TableCommon.canSkip)
	indices      []fastIndexMeta
	indexIDs     []int64

	// CommonHandle (clustered composite / non-int PK, CommonHandleVersion == 1) metadata.
	isCommonHandle      bool
	pkColOffsets        []int
	pkRestoredOffsets   []int
	pkRestoredIsBin     []bool
	pkRestoredColIDs    []int64
	pkEncodedBuf        []byte
	pkSingleBuf         [1]types.Datum

	// Deferred allocator rebase tracking for AUTO_INCREMENT / AUTO_RANDOM columns.
	autoIncColOffset  int
	autoRandColOffset int
	autoRandMask      int64
	maxAutoIncID      int64
	hasAutoIncID      bool
	maxAutoRandID     int64
	hasAutoRandID     bool

	rowEncoder  rowcodec.Encoder
	idxEncoder  codec.Encoder
	rowValColID []int64
	rowValDatum []types.Datum
	keyBuf      []byte
	valBuf      []byte
	loc         *time.Location
	ec          errctx.Context
}

func tryNewFastRowEncoder(en *TableKVEncoder) *fastRowEncoder {
	tblInfo := en.TableMeta()
	if tblInfo == nil {
		return nil
	}
	// Restrict to standard non-partitioned, non-temporary tables
	// without generated columns, constraints, SET assignments, or user vars.
	if tblInfo.Partition != nil ||
		tblInfo.TempTableType != model.TempTableNone ||
		len(en.GenCols) > 0 ||
		len(en.columnAssignments) > 0 ||
		len(tblInfo.Constraints) > 0 ||
		len(en.insertColumns) != len(en.Columns) ||
		len(en.fieldMappings) != len(en.Columns) {
		return nil
	}
	if tblInfo.IsCommonHandle && tblInfo.CommonHandleVersion != 1 {
		return nil
	}
	tctx := en.SessionCtx.GetTableCtx()
	if tctx == nil || tctx.EnableMutationChecker() {
		return nil
	}
	rowCfg := tctx.GetRowEncodingConfig()
	if rowCfg.IsRowLevelChecksumEnabled || rowCfg.RowEncoder == nil || !rowCfg.RowEncoder.Enable {
		return nil
	}

	useNewCollate := en.TableUseNewCollate()

	pkOffset := -1
	var (
		isCommonHandle    bool
		pkColOffsets      []int
		pkRestoredOffsets []int
		pkRestoredIsBin   []bool
		pkRestoredColIDs  []int64
		pkSkipSet         map[int]bool
	)
	if tblInfo.PKIsHandle {
		pkCol := tblInfo.GetPkColInfo()
		if pkCol == nil {
			return nil
		}
		pkOffset = pkCol.Offset
	} else if tblInfo.IsCommonHandle {
		isCommonHandle = true
		pkIdx := tables.FindPrimaryIndex(tblInfo)
		if pkIdx == nil || pkIdx.State != model.StatePublic || len(pkIdx.Columns) == 0 {
			return nil
		}
		pkColOffsets = make([]int, len(pkIdx.Columns))
		pkSkipSet = make(map[int]bool, len(pkIdx.Columns))
		for j, ic := range pkIdx.Columns {
			// Skip prefix primary keys (rare; fall back to TableCommon.AddRecord).
			if ic.Length != types.UnspecifiedLength || ic.Offset < 0 || ic.Offset >= len(en.Columns) {
				return nil
			}
			pkCol := tblInfo.Columns[ic.Offset]
			if pkCol.Hidden {
				return nil
			}
			pkColOffsets[j] = ic.Offset
			needRestore := types.NeedRestoredDataWithCollate(&pkCol.FieldType, useNewCollate)
			if !needRestore {
				pkSkipSet[ic.Offset] = true
			} else {
				pkRestoredOffsets = append(pkRestoredOffsets, ic.Offset)
				pkRestoredIsBin = append(pkRestoredIsBin, collate.IsBinCollation(pkCol.GetCollate()))
				pkRestoredColIDs = append(pkRestoredColIDs, pkCol.ID)
			}
		}
	} else if !common.TableHasAutoRowID(tblInfo) {
		return nil
	}

	nCols := len(en.Columns)
	colIDs := make([]int64, nCols)
	colTypes := make([]*types.FieldType, nCols)
	colNotNull := make([]bool, nCols)
	skipCol := make([]bool, nCols)
	skipNull := make([]bool, nCols)
	autoIncColOffset := -1
	autoRandColOffset := -1
	var autoRandMask int64
	for i, col := range en.Columns {
		if col.State != model.StatePublic ||
			col.ChangeStateInfo != nil ||
			col.IsGenerated() ||
			en.fieldMappings[i].Column == nil ||
			en.fieldMappings[i].Column.Offset != i ||
			en.insertColumns[i].Offset != i {
			return nil
		}
		if kv.IsAutoIncCol(col.ToInfo()) {
			if autoIncColOffset >= 0 {
				return nil
			}
			autoIncColOffset = i
		}
		if en.IsAutoRandomCol(col.ToInfo()) {
			if autoRandColOffset >= 0 {
				return nil
			}
			autoRandColOffset = i
			shardFmt := autoid.NewShardIDFormat(&col.FieldType, tblInfo.AutoRandomBits, tblInfo.AutoRandomRangeBits)
			autoRandMask = shardFmt.IncrementalMask()
		}
		colIDs[i] = col.ID
		colTypes[i] = &col.FieldType
		colNotNull[i] = mysql.HasNotNullFlag(col.GetFlag())
		if tblInfo.PKIsHandle {
			skipCol[i] = mysql.HasPriKeyFlag(col.GetFlag())
		} else if isCommonHandle {
			skipCol[i] = pkSkipSet[i]
		}
		skipNull[i] = col.GetDefaultValue() == nil && col.GetOriginDefaultValue() == nil
	}

	idxEncoder := codec.NewEncoder(useNewCollate)

	indices := make([]fastIndexMeta, 0, len(tblInfo.Indices))
	indexIDs := make([]int64, 0, len(tblInfo.Indices))
	for _, idxInfo := range tblInfo.Indices {
		if idxInfo.State != model.StatePublic {
			return nil
		}
		if idxInfo.Primary && tblInfo.HasClusteredIndex() {
			continue
		}
		if idxInfo.Global || idxInfo.MVIndex || idxInfo.VectorInfo != nil ||
			idxInfo.InvertedInfo != nil || idxInfo.FullTextInfo != nil ||
			idxInfo.HasCondition() || idxInfo.HasPrefixIndex() ||
			idxInfo.IsColumnarIndex() {
			return nil
		}
		offsets := make([]int, len(idxInfo.Columns))
		idxColIDs := make([]int64, len(idxInfo.Columns))
		for j, ic := range idxInfo.Columns {
			if ic.Offset < 0 || ic.Offset >= nCols || tblInfo.Columns[ic.Offset].Hidden {
				return nil
			}
			offsets[j] = ic.Offset
			idxColIDs[j] = tblInfo.Columns[ic.Offset].ID
		}
		idxPrefix := codec.EncodeInt(tablecodec.GenTableIndexPrefix(tblInfo.ID), idxInfo.ID)
		needRestore := tables.NeedRestoredData(useNewCollate, idxInfo.Columns, tblInfo.Columns)
		meta := fastIndexMeta{
			info:             idxInfo,
			indexID:          idxInfo.ID,
			indexPrefix:      idxPrefix,
			colOffsets:       offsets,
			colIDs:           idxColIDs,
			needRestoredData: needRestore,
			valBuf:           make([]types.Datum, len(offsets)),
			restoredEnc:      rowcodec.Encoder{Enable: true},
		}
		if isCommonHandle && (needRestore || len(pkRestoredColIDs) > 0) {
			for j, ic := range idxInfo.Columns {
				col := tblInfo.Columns[ic.Offset]
				if mysql.HasPriKeyFlag(col.GetFlag()) {
					continue
				}
				ft := model.GetIdxChangingFieldType(ic, col)
				if types.NeedRestoredDataWithCollate(ft, useNewCollate) {
					meta.chIdxRestoredPos = append(meta.chIdxRestoredPos, j)
					meta.chIdxRestoredIsBin = append(meta.chIdxRestoredIsBin, collate.IsBinCollation(ft.GetCollate()))
					meta.chRestoredColIDs = append(meta.chRestoredColIDs, col.ID)
				}
			}
			meta.chRestoredColIDs = append(meta.chRestoredColIDs, pkRestoredColIDs...)
			meta.chRestoredBuf = make([]types.Datum, len(meta.chRestoredColIDs))
		}
		indices = append(indices, meta)
		indexIDs = append(indexIDs, idxInfo.ID)
	}

	evalCtx := en.SessionCtx.GetExprCtx().GetEvalCtx()
	return &fastRowEncoder{
		en:                en,
		tblInfo:           tblInfo,
		pkOffset:          pkOffset,
		useNewCollat:      useNewCollate,
		recordPrefix:      tablecodec.GenTableRecordPrefix(tblInfo.ID),
		colIDs:            colIDs,
		colTypes:          colTypes,
		colNotNull:        colNotNull,
		skipCol:           skipCol,
		skipNull:          skipNull,
		indices:           indices,
		indexIDs:          indexIDs,
		isCommonHandle:    isCommonHandle,
		pkColOffsets:      pkColOffsets,
		pkRestoredOffsets: pkRestoredOffsets,
		pkRestoredIsBin:   pkRestoredIsBin,
		pkRestoredColIDs:  pkRestoredColIDs,
		pkEncodedBuf:      make([]byte, 0, 64),
		autoIncColOffset:  autoIncColOffset,
		autoRandColOffset: autoRandColOffset,
		autoRandMask:      autoRandMask,
		rowEncoder:        rowcodec.Encoder{Enable: true},
		idxEncoder:        idxEncoder,
		rowValColID:       make([]int64, 0, nCols),
		rowValDatum:       make([]types.Datum, 0, nCols),
		keyBuf:            make([]byte, 0, 128),
		valBuf:            make([]byte, 0, 512),
		loc:               evalCtx.Location(),
		ec:                evalCtx.ErrCtx(),
	}
}

func isPureASCII(s string) bool {
	n := len(s)
	i := 0
	if n >= 8 {
		b := unsafe.Slice(unsafe.StringData(s), n)
		for ; i+8 <= n; i += 8 {
			if binary.LittleEndian.Uint64(b[i:])&0x8080808080808080 != 0 {
				return false
			}
		}
	}
	for ; i < n; i++ {
		if s[i] >= utf8.RuneSelf {
			return false
		}
	}
	return true
}

func parseFastPosInt(s string) (uint64, bool) {
	n := len(s)
	if n == 0 || n > 18 {
		return 0, false
	}
	var v uint64
	for i := range n {
		d := s[i] - '0'
		if d > 9 {
			return 0, false
		}
		v = v*10 + uint64(d)
	}
	return v, true
}

// fastCastStringDatum handles the hot path for clean CSV string inputs into common SQL types.
// Returns (datum, true) on fast-path hit, or (_, false) to fall back to table.CastColumnValue.
func fastCastStringDatum(d types.Datum, ft *types.FieldType, loc *time.Location) (types.Datum, bool) {
	if d.Kind() != types.KindString {
		return types.Datum{}, false
	}
	s := d.GetString()
	if len(s) == 0 {
		// Empty string for VARCHAR is valid as empty string (exclude VARBINARY/CHAR).
		if ft.GetType() == mysql.TypeVarchar && ft.GetFlen() >= 0 && (ft.GetCharset() == "utf8mb4" || ft.GetCharset() == "utf8") {
			return types.NewCollationStringDatum("", ft.GetCollate()), true
		}
		return types.Datum{}, false
	}
	switch ft.GetType() {
	case mysql.TypeLonglong, mysql.TypeLong, mysql.TypeInt24, mysql.TypeShort, mysql.TypeTiny:
		if mysql.HasUnsignedFlag(ft.GetFlag()) {
			v, ok := parseFastPosInt(s)
			if !ok {
				var err error
				v, err = strconv.ParseUint(s, 10, 64)
				if err != nil {
					return types.Datum{}, false
				}
			}
			var maxU uint64
			switch ft.GetType() {
			case mysql.TypeTiny:
				maxU = math.MaxUint8
			case mysql.TypeShort:
				maxU = math.MaxUint16
			case mysql.TypeInt24:
				maxU = (1 << 24) - 1
			case mysql.TypeLong:
				maxU = math.MaxUint32
			case mysql.TypeLonglong:
				maxU = math.MaxUint64
			}
			if v > maxU {
				return types.Datum{}, false
			}
			return types.NewUintDatum(v), true
		}
		var v int64
		if pv, ok := parseFastPosInt(s); ok {
			v = int64(pv)
		} else {
			var err error
			v, err = strconv.ParseInt(s, 10, 64)
			if err != nil {
				return types.Datum{}, false
			}
		}
		var minI, maxI int64
		switch ft.GetType() {
		case mysql.TypeTiny:
			minI, maxI = math.MinInt8, math.MaxInt8
		case mysql.TypeShort:
			minI, maxI = math.MinInt16, math.MaxInt16
		case mysql.TypeInt24:
			minI, maxI = -(1 << 23), (1<<23)-1
		case mysql.TypeLong:
			minI, maxI = math.MinInt32, math.MaxInt32
		case mysql.TypeLonglong:
			minI, maxI = math.MinInt64, math.MaxInt64
		}
		if v < minI || v > maxI {
			return types.Datum{}, false
		}
		return types.NewIntDatum(v), true

	case mysql.TypeDouble:
		if ft.GetFlen() != types.UnspecifiedLength || ft.GetDecimal() != types.UnspecifiedLength || mysql.HasUnsignedFlag(ft.GetFlag()) {
			return types.Datum{}, false
		}
		// Reject Go-only float syntax ('_' separators, hex floats) accepted by strconv.ParseFloat.
		for i := range len(s) {
			c := s[i]
			if (c < '0' || c > '9') && c != '.' && c != '-' && c != '+' && c != 'e' && c != 'E' {
				return types.Datum{}, false
			}
		}
		v, err := strconv.ParseFloat(s, 64)
		if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
			return types.Datum{}, false
		}
		return types.NewFloat64Datum(v), true

	case mysql.TypeVarchar, mysql.TypeString:
		cs := ft.GetCharset()
		if cs != "utf8mb4" && cs != "utf8" {
			return types.Datum{}, false
		}
		flen := ft.GetFlen()
		if flen != types.UnspecifiedLength && len(s) > flen {
			return types.Datum{}, false
		}
		if s[len(s)-1] == ' ' {
			return types.Datum{}, false
		}
		// 8-byte SWAR ASCII check: if pure ASCII, len(s) == rune count and always valid UTF-8.
		if !isPureASCII(s) {
			return types.Datum{}, false
		}
		return types.NewCollationStringDatum(s, ft.GetCollate()), true

	case mysql.TypeNewDecimal:
		return fastCastDecimal(s, ft)

	case mysql.TypeDate:
		return fastCastDate(s)

	case mysql.TypeDatetime:
		return fastCastDateTime(s, ft, mysql.TypeDatetime, false)

	case mysql.TypeTimestamp:
		if loc == time.UTC {
			return fastCastDateTime(s, ft, mysql.TypeTimestamp, true)
		}
		return types.Datum{}, false
	}
	return types.Datum{}, false
}

func fastCastDecimal(s string, ft *types.FieldType) (types.Datum, bool) {
	flen, frac := ft.GetFlen(), ft.GetDecimal()
	if flen <= 0 || frac < 0 || flen < frac || len(s) > 65 {
		return types.Datum{}, false
	}
	// Accept only clean canonical ASCII decimals: optional sign + digits + optional '.' + digits.
	i := 0
	neg := false
	if s[0] == '-' {
		if mysql.HasUnsignedFlag(ft.GetFlag()) {
			return types.Datum{}, false
		}
		neg = true
		i = 1
	} else if s[0] == '+' {
		i = 1
	}
	if i >= len(s) {
		return types.Datum{}, false
	}
	intDigits := 0
	fracDigits := 0
	seenDot := false
	leadingNonZero := false
	anyNonZero := false
	for ; i < len(s); i++ {
		c := s[i]
		if c >= '0' && c <= '9' {
			if c != '0' {
				anyNonZero = true
			}
			if seenDot {
				fracDigits++
			} else {
				if c != '0' {
					leadingNonZero = true
				}
				if leadingNonZero {
					intDigits++
				}
			}
		} else if c == '.' && !seenDot {
			seenDot = true
		} else {
			return types.Datum{}, false
		}
	}
	// Reject rounding or overflow cases so exact MySQL warnings/rounding stay on slow path.
	if fracDigits > frac || intDigits > flen-frac {
		return types.Datum{}, false
	}
	// Reject "-0" / "-0.00" so sign normalization stays on slow path.
	if neg && !anyNonZero {
		return types.Datum{}, false
	}
	var dec types.MyDecimal
	if err := dec.FromString(unsafe.Slice(unsafe.StringData(s), len(s))); err != nil {
		return types.Datum{}, false
	}
	if dec.IsNegative() && mysql.HasUnsignedFlag(ft.GetFlag()) {
		return types.Datum{}, false
	}
	if int(dec.GetDigitsFrac()) < frac {
		if err := dec.Round(&dec, frac, types.ModeHalfUp); err != nil {
			return types.Datum{}, false
		}
	}
	var out types.Datum
	out.SetMysqlDecimal(&dec)
	out.SetFrac(frac)
	out.SetLength(flen)
	return out, true
}

func parse2Digits(s string) (int, bool) {
	d0, d1 := s[0]-'0', s[1]-'0'
	if d0 > 9 || d1 > 9 {
		return 0, false
	}
	return int(d0)*10 + int(d1), true
}

func parse4Digits(s string) (int, bool) {
	hi, ok1 := parse2Digits(s[0:2])
	lo, ok2 := parse2Digits(s[2:4])
	if !ok1 || !ok2 {
		return 0, false
	}
	return hi*100 + lo, true
}

func isValidCalendarDate(y, m, d int) bool {
	if y < 1 || y > 9999 || m < 1 || m > 12 || d < 1 {
		return false
	}
	maxDay := 31
	switch m {
	case 4, 6, 9, 11:
		maxDay = 30
	case 2:
		if (y%4 == 0 && y%100 != 0) || y%400 == 0 {
			maxDay = 29
		} else {
			maxDay = 28
		}
	}
	return d <= maxDay
}

func fastCastDate(s string) (types.Datum, bool) {
	if len(s) != 10 || s[4] != '-' || s[7] != '-' {
		return types.Datum{}, false
	}
	y, ok1 := parse4Digits(s[0:4])
	m, ok2 := parse2Digits(s[5:7])
	d, ok3 := parse2Digits(s[8:10])
	if !ok1 || !ok2 || !ok3 || !isValidCalendarDate(y, m, d) {
		return types.Datum{}, false
	}
	t := types.NewTime(types.FromDate(y, m, d, 0, 0, 0, 0), mysql.TypeDate, 0)
	return types.NewTimeDatum(t), true
}

func fastCastDateTime(s string, ft *types.FieldType, tp uint8, isTimestamp bool) (types.Datum, bool) {
	fsp := ft.GetDecimal()
	if fsp == types.UnspecifiedFsp {
		fsp = 0
	}
	if fsp < 0 || fsp > 6 {
		return types.Datum{}, false
	}
	n := len(s)
	if n < 19 || s[4] != '-' || s[7] != '-' || s[10] != ' ' || s[13] != ':' || s[16] != ':' {
		return types.Datum{}, false
	}
	y, ok1 := parse4Digits(s[0:4])
	m, ok2 := parse2Digits(s[5:7])
	d, ok3 := parse2Digits(s[8:10])
	hh, ok4 := parse2Digits(s[11:13])
	mm, ok5 := parse2Digits(s[14:16])
	ss, ok6 := parse2Digits(s[17:19])
	if !ok1 || !ok2 || !ok3 || !ok4 || !ok5 || !ok6 ||
		!isValidCalendarDate(y, m, d) || hh > 23 || mm > 59 || ss > 59 {
		return types.Datum{}, false
	}
	if isTimestamp && (y < 1971 || y > 2037) {
		return types.Datum{}, false
	}
	var micro int
	if n > 19 {
		if s[19] != '.' {
			return types.Datum{}, false
		}
		fracLen := n - 20
		if fracLen == 0 || fracLen > fsp {
			return types.Datum{}, false
		}
		for i := range fracLen {
			dig := s[20+i] - '0'
			if dig > 9 {
				return types.Datum{}, false
			}
			micro = micro*10 + int(dig)
		}
		for i := fracLen; i < 6; i++ {
			micro *= 10
		}
	}
	t := types.NewTime(types.FromDate(y, m, d, hh, mm, ss, micro), tp, fsp)
	return types.NewTimeDatum(t), true
}

func (f *fastRowEncoder) prepareRow(parserData []types.Datum, rowID int64) (row []types.Datum, handleID int64, usedSlowCast bool, ok bool, err error) {
	nCols := len(f.colIDs)
	if len(parserData) != nCols {
		return nil, 0, false, false, nil
	}
	if cap(f.en.rowCache) < nCols {
		f.en.rowCache = make([]types.Datum, nCols)
	}
	row = f.en.rowCache[:nCols]
	exprCtx := f.en.SessionCtx.GetExprCtx()
	for i := range nCols {
		d := parserData[i]
		if d.IsNull() {
			if f.colNotNull[i] || i == f.autoIncColOffset || i == f.autoRandColOffset {
				return nil, 0, usedSlowCast, false, nil
			}
			row[i] = d
			continue
		}
		if casted, fastOK := fastCastStringDatum(d, f.colTypes[i], f.loc); fastOK {
			row[i] = casted
		} else {
			usedSlowCast = true
			casted, castErr := table.CastColumnValue(exprCtx, d, f.en.Columns[i].ToInfo(), false, false)
			if castErr != nil {
				return nil, 0, usedSlowCast, false, f.en.LogKVConvertFailed(parserData, i, f.en.Columns[i].ToInfo(), castErr)
			}
			if casted.IsNull() && (f.colNotNull[i] || i == f.autoIncColOffset || i == f.autoRandColOffset) {
				return nil, 0, usedSlowCast, false, nil
			}
			row[i] = casted
		}
	}

	if f.autoIncColOffset >= 0 {
		recID := kv.GetAutoRecordID(row[f.autoIncColOffset], f.colTypes[f.autoIncColOffset])
		if !f.hasAutoIncID || recID > f.maxAutoIncID {
			f.maxAutoIncID = recID
			f.hasAutoIncID = true
		}
	}
	if f.autoRandColOffset >= 0 {
		incVal := row[f.autoRandColOffset].GetInt64() & f.autoRandMask
		if !f.hasAutoRandID || incVal > f.maxAutoRandID {
			f.maxAutoRandID = incVal
			f.hasAutoRandID = true
		}
	}

	if f.isCommonHandle {
		f.pkEncodedBuf = f.pkEncodedBuf[:0]
		for _, off := range f.pkColOffsets {
			d := row[off]
			if d.Kind() == types.KindInt64 {
				f.pkEncodedBuf = codec.EncodeInt(append(f.pkEncodedBuf, codec.IntHandleFlag), d.GetInt64())
			} else {
				f.pkSingleBuf[0] = d
				var encErr error
				f.pkEncodedBuf, encErr = f.idxEncoder.EncodeKey(f.loc, f.pkEncodedBuf, f.pkSingleBuf[:]...)
				if encErr != nil {
					if encErr = f.ec.HandleError(encErr); encErr != nil {
						return nil, 0, usedSlowCast, false, encErr
					}
				}
			}
		}
	} else if f.pkOffset >= 0 {
		handleID = row[f.pkOffset].GetInt64()
	} else {
		handleID = f.en.AutoIDFn(rowID)
		if rowID > f.en.maxRowID {
			f.en.maxRowID = rowID
		}
	}
	return row, handleID, usedSlowCast, true, nil
}

// rebaseAutoIDs flushes deferred AUTO_INCREMENT / AUTO_RANDOM max IDs to table allocators once on close.
func (f *fastRowEncoder) rebaseAutoIDs() error {
	if f.hasAutoIncID {
		alloc := f.en.TableAllocators().Get(autoid.AutoIncrementType)
		if err := alloc.Rebase(context.Background(), f.maxAutoIncID, false); err != nil {
			return errors.Trace(err)
		}
		f.hasAutoIncID = false
	}
	if f.hasAutoRandID {
		alloc := f.en.TableAllocators().Get(autoid.AutoRandomType)
		if err := alloc.Rebase(context.Background(), f.maxAutoRandID, false); err != nil {
			return errors.Trace(err)
		}
		f.hasAutoRandID = false
	}
	return nil
}

func (f *fastRowEncoder) encodeRecordKV(row []types.Datum, handleID int64) (key, val []byte, err error) {
	f.rowValColID = f.rowValColID[:0]
	f.rowValDatum = f.rowValDatum[:0]
	for i := range f.colIDs {
		if f.skipCol[i] || (row[i].IsNull() && f.skipNull[i]) {
			continue
		}
		f.rowValColID = append(f.rowValColID, f.colIDs[i])
		f.rowValDatum = append(f.rowValDatum, row[i])
	}
	if f.isCommonHandle {
		f.keyBuf = append(append(f.keyBuf[:0], f.recordPrefix...), f.pkEncodedBuf...)
	} else {
		f.keyBuf = codec.EncodeInt(append(f.keyBuf[:0], f.recordPrefix...), handleID)
	}
	f.valBuf, err = f.rowEncoder.Encode(f.loc, f.rowValColID, f.rowValDatum, nil, f.valBuf[:0])
	if err != nil {
		return nil, nil, err
	}
	return f.keyBuf, f.valBuf, nil
}

func (f *fastRowEncoder) encodeIndexKV(idx *fastIndexMeta, row []types.Datum, handleID int64) (key, val []byte, err error) {
	distinct := idx.info.Unique
	f.keyBuf = append(f.keyBuf[:0], idx.indexPrefix...)
	for j, off := range idx.colOffsets {
		d := row[off]
		idx.valBuf[j] = d
		if distinct && d.IsNull() {
			distinct = false
		}
		if d.Kind() == types.KindInt64 {
			f.keyBuf = codec.EncodeInt(append(f.keyBuf, codec.IntHandleFlag), d.GetInt64())
		} else {
			idx.singleBuf[0] = d
			f.keyBuf, err = f.idxEncoder.EncodeKey(f.loc, f.keyBuf, idx.singleBuf[:]...)
			if err != nil {
				if err = f.ec.HandleError(err); err != nil {
					return nil, nil, err
				}
			}
		}
	}
	if !distinct {
		if f.isCommonHandle {
			f.keyBuf = append(f.keyBuf, f.pkEncodedBuf...)
		} else {
			f.keyBuf = codec.EncodeInt(append(f.keyBuf, codec.IntHandleFlag), handleID)
		}
	}

	if f.isCommonHandle {
		// Matches tablecodec.GenIndexValueForClusteredIndexVersion1 for non-global, untouched=false.
		if len(idx.chRestoredColIDs) == 0 {
			if !distinct {
				return f.keyBuf, nonUniqueCommonHandleV1Val, nil
			}
			hLen := uint16(len(f.pkEncodedBuf))
			f.valBuf = append(f.valBuf[:0], 0, tablecodec.IndexVersionFlag, 1, tablecodec.CommonHandleFlag, byte(hLen>>8), byte(hLen))
			f.valBuf = append(f.valBuf, f.pkEncodedBuf...)
			return f.keyBuf, f.valBuf, nil
		}
		f.valBuf = append(f.valBuf[:0], 0, tablecodec.IndexVersionFlag, 1)
		if distinct {
			hLen := uint16(len(f.pkEncodedBuf))
			f.valBuf = append(f.valBuf, tablecodec.CommonHandleFlag, byte(hLen>>8), byte(hLen))
			f.valBuf = append(f.valBuf, f.pkEncodedBuf...)
		}
		k := 0
		for j, pos := range idx.chIdxRestoredPos {
			d := idx.valBuf[pos]
			if idx.chIdxRestoredIsBin[j] {
				idx.chRestoredBuf[k] = types.NewUintDatum(uint64(stringutil.GetTailSpaceCount(d.GetString())))
			} else {
				idx.chRestoredBuf[k] = d
			}
			k++
		}
		for j, pkOff := range f.pkRestoredOffsets {
			d := row[pkOff]
			if f.pkRestoredIsBin[j] {
				idx.chRestoredBuf[k] = types.NewUintDatum(uint64(stringutil.GetTailSpaceCount(d.GetString())))
			} else {
				idx.chRestoredBuf[k] = d
			}
			k++
		}
		f.valBuf, err = idx.restoredEnc.Encode(f.loc, idx.chRestoredColIDs, idx.chRestoredBuf, nil, f.valBuf)
		if err != nil {
			if err = f.ec.HandleError(err); err != nil {
				return nil, nil, err
			}
		}
		return f.keyBuf, f.valBuf, nil
	}

	if !idx.needRestoredData {
		if distinct {
			f.valBuf = binary.BigEndian.AppendUint64(f.valBuf[:0], uint64(handleID))
			return f.keyBuf, f.valBuf, nil
		}
		return f.keyBuf, nonUniqueIndexVal, nil
	}

	// Restored-data index value encoding (matches tablecodec.genIndexValueVersion0 for non-global IntHandle).
	f.valBuf = append(f.valBuf[:0], 0)
	f.valBuf, err = idx.restoredEnc.Encode(f.loc, idx.colIDs, idx.valBuf, nil, f.valBuf)
	if err != nil {
		if err = f.ec.HandleError(err); err != nil {
			return nil, nil, err
		}
	}
	tailLen := 0
	if distinct {
		tailLen = 8
		f.valBuf = binary.BigEndian.AppendUint64(f.valBuf, uint64(handleID))
	} else if len(f.valBuf) < 10 {
		pad := 10 - len(f.valBuf)
		tailLen = pad
		f.valBuf = append(f.valBuf, zeroPad10[:pad]...)
	}
	f.valBuf[0] = byte(tailLen)
	return f.keyBuf, f.valBuf, nil
}

// encodeFast encodes a single row directly into en.SessionCtx's MemBuf without AddRecord overhead.
func (f *fastRowEncoder) encodeFast(parserData []types.Datum, rowID int64) (*kv.Pairs, error) {
	row, handleID, _, ok, err := f.prepareRow(parserData, rowID)
	if err != nil || !ok {
		return nil, err
	}

	recKey, recVal, err := f.encodeRecordKV(row, handleID)
	if err != nil {
		return nil, err
	}
	memBuf := f.en.SessionCtx.Txn().GetMemBuffer()
	if err = memBuf.Set(recKey, recVal); err != nil {
		return nil, err
	}

	for i := range f.indices {
		idxKey, idxVal, idxErr := f.encodeIndexKV(&f.indices[i], row, handleID)
		if idxErr != nil {
			return nil, idxErr
		}
		if err = memBuf.Set(idxKey, idxVal); err != nil {
			return nil, err
		}
	}

	return f.en.SessionCtx.TakeKvPairs(), nil
}

// encodeIntoBatch encodes a single row directly into batch's data/index slices and
// checksums without allocating per-row *kv.Pairs or re-parsing keys via IsRecordKey/DecodeIndexID.
// Returns (kvBytes, true, nil) on fast-path hit, or (0, false, nil) to fall back to slow path.
func (f *fastRowEncoder) encodeIntoBatch(
	parserData []types.Datum,
	rowID int64,
	batch *encodedKVGroupBatch,
) (kvBytes int64, ok bool, err error) {
	row, handleID, usedSlowCast, prepOK, err := f.prepareRow(parserData, rowID)
	if usedSlowCast {
		f.en.TruncateWarns()
	}
	if err != nil || !prepOK {
		return 0, false, err
	}

	memBuf, isFastMemBuf := f.en.SessionCtx.Txn().GetMemBuffer().(*kv.MemBuf)
	if !isFastMemBuf {
		return 0, false, nil
	}

	batch.initFastIndices(f.indexIDs)

	recKey, recVal, err := f.encodeRecordKV(row, handleID)
	if err != nil {
		return 0, false, err
	}
	pair, ovf := memBuf.AppendKV(recKey, recVal)
	if ovf != nil {
		batch.addOverflowBuf(ovf, memBuf)
	}
	batch.dataKVs = append(batch.dataKVs, pair)
	batch.fastDataChk.UpdateOne(pair)
	kvBytes = int64(len(pair.Key) + len(pair.Val))

	for i := range f.indices {
		idxKey, idxVal, idxErr := f.encodeIndexKV(&f.indices[i], row, handleID)
		if idxErr != nil {
			return 0, false, idxErr
		}
		idxPair, idxOvf := memBuf.AppendKV(idxKey, idxVal)
		if idxOvf != nil {
			batch.addOverflowBuf(idxOvf, memBuf)
		}
		batch.fastIdxSlices[i] = append(batch.fastIdxSlices[i], idxPair)
		batch.fastIdxChks[i].UpdateOne(idxPair)
		kvBytes += int64(len(idxPair.Key) + len(idxPair.Val))
	}

	return kvBytes, true, nil
}
