// Copyright 2023 PingCAP, Inc.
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

package handler

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/parser/terror"
)

//revive:disable
const (
	DBName             = "db"
	HexKey             = "hexKey"
	IndexName          = "index"
	Handle             = "handle"
	RegionID           = "regionID"
	StartTS            = "startTS"
	TableName          = "table"
	TableID            = "tableID"
	ColumnID           = "colID"
	ColumnTp           = "colTp"
	ColumnFlag         = "colFlag"
	ColumnLen          = "colLen"
	RowBin             = "rowBin"
	FileName           = "filename"
	DumpPartitionStats = "dumpPartitionStats"
	Begin              = "begin"
	End                = "end"
)

// For extract task handler
const (
	Type   = "type"
	IsDump = "isDump"

	// For extract plan task handler
	IsSkipStats   = "isSkipStats"
	IsHistoryView = "isHistoryView"
)

// For query string
const (
	TableIDQuery  = "table_id"
	TableIDsQuery = "table_ids"
	IDNameOnly    = "id_name_only"
	Limit         = "limit"
	JobID         = "start_job_id"
	Operation     = "op"
	Seconds       = "seconds"
)

const (
	HeaderContentType = "Content-Type"
	ContentTypeJSON   = "application/json"
)

//revive:enable

// WriteError writes error to response.
func WriteError(w http.ResponseWriter, err error) {
	WriteErrorWithCode(w, http.StatusBadRequest, err)
}

// WriteErrorWithCode writes error with specific status code to response.
func WriteErrorWithCode(w http.ResponseWriter, statusCode int, err error) {
	w.WriteHeader(statusCode)
	_, err = w.Write([]byte(err.Error()))
	terror.Log(errors.Trace(err))
}

// ErrDiagnosticTableAccessDenied reports that diagnostic data cannot be returned for the table.
var ErrDiagnosticTableAccessDenied = errors.New("diagnostic data is unavailable for this table")

// CheckDiagnosticTableAccess checks the masking policy of a resolved logical table.
func CheckDiagnosticTableAccess(ctx context.Context, is infoschema.InfoSchema, tableID int64) error {
	enabled, err := infoschema.HasEnabledMaskingPolicy(ctx, is, tableID)
	if err != nil {
		return errors.Annotate(err, "could not verify diagnostic table access")
	}
	if enabled {
		return ErrDiagnosticTableAccessDenied
	}
	return nil
}

// WriteDiagnosticError reports a diagnostic request error, including table access denials.
func WriteDiagnosticError(w http.ResponseWriter, err error) {
	if errors.Cause(err) == ErrDiagnosticTableAccessDenied {
		WriteErrorWithCode(w, http.StatusForbidden, err)
		return
	}
	WriteError(w, err)
}

// WriteData writes data to response.
func WriteData(w http.ResponseWriter, data any) {
	js, err := json.MarshalIndent(data, "", " ")
	if err != nil {
		WriteError(w, err)
		return
	}
	// write response
	w.Header().Set(HeaderContentType, ContentTypeJSON)
	w.WriteHeader(http.StatusOK)
	_, err = w.Write(js)
	terror.Log(errors.Trace(err))
}

// ExtractTableAndPartitionName extracts table name and partition name from this "table(partition)":
func ExtractTableAndPartitionName(str string) (table, partition string) {
	// extract table name and partition name from this "table(partition)":
	// A sane person would not let the the table name or partition name contain '('.
	start := strings.IndexByte(str, '(')
	if start == -1 {
		return str, ""
	}
	end := strings.IndexByte(str, ')')
	if end == -1 {
		return str, ""
	}
	return str[:start], str[start+1 : end]
}
