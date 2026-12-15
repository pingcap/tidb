// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package backup

import (
	"context"
	"database/sql"
	goerrors "errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/pingcap/errors"

	"github.com/pingcap/tidb/pkg/dumpformat/parquetfile"
	"github.com/pingcap/tidb/pkg/ingestor/simplesst"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/objstore/storeapi"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/types"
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
		return "VARCHAR"
	case mysql.TypeTinyBlob, mysql.TypeBlob, mysql.TypeMediumBlob, mysql.TypeLongBlob:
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

// ExportSSTToParquet streams row KVs from one backup SST into a parquet file.
// TiKV writes the snapshot SST directly to the backup storage, so BR must read
// it back and decode the rows itself to offer an open-format export.
func ExportSSTToParquet(
	ctx context.Context,
	store storeapi.Storage,
	sstName string,
	out io.Writer,
	tbl *model.TableInfo,
	loc *time.Location,
) error {
	if tbl == nil {
		return errors.New("parquet export requires a table schema")
	}
	if loc == nil {
		loc = time.UTC
	}

	reader, err := simplesst.NewKVReader(ctx, sstName, store, 0, 1<<20)
	if err != nil {
		return errors.Trace(err)
	}
	defer reader.Close()

	columns := ColumnsFromTable(tbl)
	writer, err := parquetfile.NewWriter(out, columns)
	if err != nil {
		return errors.Trace(err)
	}

	fieldTypes := make(map[int64]*types.FieldType, len(tbl.Columns))
	for i := range tbl.Columns {
		fieldTypes[tbl.Columns[i].ID] = &tbl.Columns[i].FieldType
	}

	for {
		key, value, err := reader.NextKV()
		if goerrors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return errors.Trace(err)
		}
		// Only row keys carry table rows; index keys are skipped.
		if len(key) == 0 || key[0] != 't' || tablecodec.DecodeTableID(key) != tbl.ID {
			continue
		}

		row := make(map[int64]types.Datum, len(fieldTypes))
		if _, err := tablecodec.DecodeRowWithMap(value, fieldTypes, loc, row); err != nil {
			return errors.Annotatef(err, "decode row for table %d", tbl.ID)
		}

		values := make([]sql.RawBytes, len(tbl.Columns))
		for i, col := range tbl.Columns {
			datum, ok := row[col.ID]
			if !ok || datum.IsNull() {
				continue
			}
			values[i] = sql.RawBytes(fmt.Sprint(datum.GetValue()))
		}
		if err := writer.Write(values); err != nil {
			return errors.Trace(err)
		}
	}
	return errors.Trace(writer.Close())
}
