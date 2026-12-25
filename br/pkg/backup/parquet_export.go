// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package backup

import (
	"bytes"
	"context"
	"database/sql"
	"io"
	"os"
	"strings"
	"time"

	"github.com/cockroachdb/pebble/sstable"
	"github.com/pingcap/errors"

	"github.com/pingcap/tidb/pkg/dumpformat/parquetfile"
	"github.com/pingcap/tidb/pkg/expression/exprstatic"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/objstore/storeapi"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/codec"
)

// OutputFormat selects the data format produced by a backup. Snapshot data is
// normally written by TiKV as SST files; "parquet" additionally converts those
// SSTs into open-format files that BR writes itself.
type OutputFormat string

const (
	FormatSST     OutputFormat = "sst"
	FormatParquet OutputFormat = "parquet"
)

// ParseOutputFormat validates a --format value. An empty value means SST.
func ParseOutputFormat(value string) (OutputFormat, error) {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "", string(FormatSST):
		return FormatSST, nil
	case string(FormatParquet):
		return FormatParquet, nil
	default:
		return "", errors.Errorf("unsupported backup format %q (want sst or parquet)", value)
	}
}

// DatabaseTypeName maps a TiDB field type to the canonical database/sql name
// expected by parquetfile.ColumnInfo.
func DatabaseTypeName(ft *types.FieldType) string {
	switch ft.GetType() {
	case mysql.TypeTiny:
		return "TINYINT"
	case mysql.TypeShort:
		return "SMALLINT"
	case mysql.TypeInt24:
		return "MEDIUMINT"
	case mysql.TypeLong:
		if mysql.HasUnsignedFlag(ft.GetFlag()) {
			return "UNSIGNED INT"
		}
		return "INT"
	case mysql.TypeLonglong:
		if mysql.HasUnsignedFlag(ft.GetFlag()) {
			return "UNSIGNED BIGINT"
		}
		return "BIGINT"
	case mysql.TypeFloat:
		return "FLOAT"
	case mysql.TypeDouble:
		return "DOUBLE"
	case mysql.TypeNewDecimal:
		return "DECIMAL"
	case mysql.TypeVarchar, mysql.TypeString, mysql.TypeVarString:
		if ft.GetCharset() == charset.CharsetBin {
			return "VARBINARY"
		}
		return "VARCHAR"
	case mysql.TypeTinyBlob, mysql.TypeBlob, mysql.TypeMediumBlob, mysql.TypeLongBlob:
		if ft.GetCharset() != "" && ft.GetCharset() != charset.CharsetBin {
			return "TEXT"
		}
		return "BLOB"
	case mysql.TypeDate:
		return "DATE"
	case mysql.TypeDatetime:
		return "DATETIME"
	case mysql.TypeTimestamp:
		return "TIMESTAMP"
	case mysql.TypeYear:
		return "YEAR"
	case mysql.TypeEnum:
		return "ENUM"
	case mysql.TypeSet:
		return "SET"
	case mysql.TypeJSON:
		return "JSON"
	case mysql.TypeBit:
		return "BIT"
	default:
		return "VARCHAR"
	}
}

// ColumnsFromTable converts a table schema into parquet column metadata,
// preserving column order so row values line up.
func ColumnsFromTable(tbl *model.TableInfo) []*parquetfile.ColumnInfo {
	cols := make([]*parquetfile.ColumnInfo, 0, len(tbl.Columns))
	for _, col := range tbl.Columns {
		ft := &col.FieldType
		cols = append(cols, &parquetfile.ColumnInfo{
			Name:             col.Name.O,
			DatabaseTypeName: DatabaseTypeName(ft),
			Nullable:         !mysql.HasNotNullFlag(ft.GetFlag()),
			Precision:        int64(ft.GetFlen()),
			Scale:            int64(ft.GetDecimal()),
		})
	}
	return cols
}

// ExportSSTToParquet converts an unencrypted write/default SST pair from a
// transactional API V1 full snapshot. defaultSST may be empty for a write-only pair.
// newCollationsEnabled must come from the source backup metadata.
func ExportSSTToParquet(
	ctx context.Context,
	store storeapi.Storage,
	writeSST, defaultSST string,
	out io.Writer,
	tbl *model.TableInfo,
	loc *time.Location,
	newCollationsEnabled bool,
) error {
	if tbl == nil {
		return errors.New("parquet export requires a table schema")
	}
	if loc == nil {
		loc = time.UTC
	}
	fieldTypes := make(map[int64]*types.FieldType, len(tbl.Columns))
	for _, col := range tbl.Columns {
		if col.IsGenerated() && !col.GeneratedStored {
			return errors.Errorf("parquet export cannot reconstruct virtual column %s from a physical backup", col.Name.O)
		}
		fieldTypes[col.ID] = &col.FieldType
	}
	handleColumns := tables.TryGetCommonPkColumnIds(tbl)
	if col := tbl.GetPkColInfo(); tbl.PKIsHandle && col != nil {
		handleColumns = []int64{col.ID}
	}
	physicalIDs := map[int64]struct{}{tbl.ID: {}}
	if partition := tbl.GetPartitionInfo(); partition != nil {
		for _, def := range partition.Definitions {
			physicalIDs[def.ID] = struct{}{}
		}
	}
	exprCtx := exprstatic.NewExprContext(exprstatic.WithEvalCtx(exprstatic.NewEvalContext(exprstatic.WithLocation(loc))))

	dir, err := os.MkdirTemp("", "br-parquet-sst-*")
	if err != nil {
		return errors.Trace(err)
	}
	defer os.RemoveAll(dir)
	write, err := openParquetBackupSST(ctx, store, dir, writeSST)
	if err != nil {
		return err
	}
	defer write.Close()
	var defaults sstable.Iterator
	if defaultSST != "" {
		r, err := openParquetBackupSST(ctx, store, dir, defaultSST)
		if err != nil {
			return err
		}
		defer r.Close()
		defaults, err = r.NewIter(nil, nil)
		if err != nil {
			return errors.Trace(err)
		}
		defer defaults.Close()
	}
	rows, err := write.NewIter(nil, nil)
	if err != nil {
		return errors.Trace(err)
	}
	defer rows.Close()

	writer, err := parquetfile.NewWriter(out, ColumnsFromTable(tbl))
	if err != nil {
		return errors.Trace(err)
	}
	defer writer.Close()
	var lastRecord []byte
	for key, value := rows.First(); key != nil; key, value = rows.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if key.Kind() != sstable.InternalKeyKindSet || len(key.UserKey) == 0 || key.UserKey[0] != 'z' {
			return errors.New("invalid transactional backup SST entry")
		}
		suffix, record, err := codec.DecodeBytes(key.UserKey[1:], nil)
		if err != nil || len(suffix) != 8 {
			return errors.New("invalid transactional backup MVCC key")
		}
		if tablecodec.IsIndexKey(record) {
			continue
		}
		if !tablecodec.IsRecordKey(record) {
			return errors.New("parquet export expected an API V1 table key")
		}
		tableID, handle, err := tablecodec.DecodeRecordKey(record)
		if err != nil {
			return errors.Trace(err)
		}
		if _, ok := physicalIDs[tableID]; !ok {
			continue
		}
		if bytes.Equal(lastRecord, record) {
			return errors.New("parquet export requires a full snapshot with one write per record")
		}
		lastRecord = record

		entry, _, err := value.Value(nil)
		if err != nil {
			return errors.Trace(err)
		}
		if len(entry) == 0 || entry[0] != 'P' {
			return errors.New("parquet export expected a committed Put in a full snapshot")
		}
		short, startTS, err := codec.DecodeUvarint(entry[1:])
		if err != nil {
			return errors.Trace(err)
		}
		var rowValue []byte
		switch {
		case len(short) == 0:
			if defaults == nil {
				return errors.New("backup write has no short value and its default SST is missing")
			}
			defaultKey := codec.EncodeUintDesc(bytes.Clone(key.UserKey[:len(key.UserKey)-8]), startTS)
			k, v := defaults.SeekGE(defaultKey, 0)
			if err := defaults.Error(); err != nil {
				return errors.Trace(err)
			}
			if k == nil || !bytes.Equal(k.UserKey, defaultKey) || k.Kind() != sstable.InternalKeyKindSet {
				return errors.New("backup write has no matching default SST value")
			}
			rowValue, _, err = v.Value(nil)
			if err != nil {
				return errors.Trace(err)
			}
		case len(short) >= 2 && short[0] == 'v' && len(short) == 2+int(short[1]):
			rowValue = short[2:]
		default:
			return errors.New("unsupported MVCC write metadata in backup SST")
		}

		row, err := tablecodec.DecodeRowToDatumMap(rowValue, fieldTypes, loc)
		if err != nil {
			return errors.Annotatef(err, "decode row for table %d", tableID)
		}
		row, err = tablecodec.DecodeHandleToDatumMapWithCollate(handle, handleColumns, fieldTypes, loc, row, newCollationsEnabled)
		if err != nil {
			return errors.Annotatef(err, "decode row handle for table %d", tableID)
		}
		values := make([]sql.RawBytes, len(tbl.Columns))
		for i, col := range tbl.Columns {
			datum, ok := row[col.ID]
			if !ok {
				datum, err = table.GetColOriginDefaultValue(exprCtx, col)
				if err != nil {
					return errors.Trace(err)
				}
			}
			if datum.IsNull() {
				continue
			}
			raw, err := datum.ToBytes()
			if err != nil {
				return errors.Trace(err)
			}
			if raw == nil {
				raw = []byte{}
			}
			values[i] = raw
		}
		if err := writer.Write(values); err != nil {
			return errors.Trace(err)
		}
	}
	if err := rows.Error(); err != nil {
		return errors.Trace(err)
	}
	return errors.Trace(writer.Close())
}

func openParquetBackupSST(ctx context.Context, store storeapi.Storage, dir, name string) (*sstable.Reader, error) {
	src, err := store.Open(ctx, name, nil)
	if err != nil {
		return nil, errors.Trace(err)
	}
	defer src.Close()

	file, err := os.CreateTemp(dir, "sst-*")
	if err != nil {
		return nil, errors.Trace(err)
	}
	if _, err := io.Copy(file, src); err != nil {
		file.Close()
		return nil, errors.Trace(err)
	}
	readable, err := sstable.NewSimpleReadable(file)
	if err != nil {
		file.Close()
		return nil, errors.Trace(err)
	}
	reader, err := sstable.NewReader(readable, sstable.ReaderOptions{})
	if err != nil {
		return nil, errors.Annotatef(err, "read physical backup SST %q", name)
	}
	return reader, nil
}
