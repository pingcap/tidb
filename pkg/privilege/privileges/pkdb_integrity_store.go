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

package privileges

import (
	"context"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
)

const integrityMetadataSQL = "SELECT record_type, record_key, digest, key_version FROM mysql.tidb_privilege_integrity"

// integrityRecordMapKey identifies a signature by its privilege table name and
// encoded PrivilegeRecordKey, matching record_type and record_key in
// mysql.tidb_privilege_integrity. The binary key is stored as a string so the
// pair can be used as a Go map key without delimiters or escaping. Go strings
// hold arbitrary bytes; the encoded key need not be valid UTF-8.
type integrityRecordMapKey struct {
	recordType string
	recordKey  string
}

// privilegeSignature holds the digest and key_version columns from
// mysql.tidb_privilege_integrity. digest is the HMAC-SM3 of a privilegeRow's encoded
// payload; keyVersion is the signing key version or hardware key index.
type privilegeSignature struct {
	digest     []byte
	keyVersion uint32
}

// signAndWritePrivilegeRow signs a privilege row and persists its verification metadata.
func signAndWritePrivilegeRow(ctx context.Context, executor sqlexec.RestrictedSQLExecutor, row *privilegeRow) error {
	digest, version, err := signPrivilegeRecord(ctx, row.recordType(), row.fields...)
	if err != nil {
		return errors.Annotate(err, "sign privilege integrity record")
	}
	_, _, err = executor.ExecRestrictedSQL(ctx, []sqlexec.OptionFuncAlias{sqlexec.ExecOptionUseCurSession},
		"REPLACE INTO mysql.tidb_privilege_integrity "+
			"(record_type, record_key, digest, key_version) VALUES (%?, %?, %?, %?)",
		string(row.key.table), row.key.encoded(), digest, version)
	return errors.Annotate(err, "write privilege integrity record")
}

func readAllIntegrityRecords(
	ctx context.Context,
	executor sqlexec.RestrictedSQLExecutor,
) (map[integrityRecordMapKey]privilegeSignature, error) {
	return readIntegrityRecords(ctx, executor, integrityMetadataSQL)
}

func readIntegrityRecords(
	ctx context.Context,
	executor sqlexec.RestrictedSQLExecutor,
	sql string,
	args ...any,
) (map[integrityRecordMapKey]privilegeSignature, error) {
	rows, _, err := executor.ExecRestrictedSQL(ctx, []sqlexec.OptionFuncAlias{sqlexec.ExecOptionUseCurSession}, sql, args...)
	if err != nil {
		return nil, errors.Annotate(err, "read privilege integrity metadata")
	}
	ret := make(map[integrityRecordMapKey]privilegeSignature, len(rows))
	for _, row := range rows {
		// The metadata columns are NOT NULL by DDL; only schema drift can
		// change the row shape. A corrupt digest or version simply fails
		// verification later.
		if row.Len() != 4 {
			return nil, errors.New("invalid privilege integrity metadata")
		}
		key := integrityRecordMapKey{recordType: row.GetString(0), recordKey: row.GetString(1)}
		// ExecRestrictedSQL materializes independent chunks. The read-only
		// digest slice keeps its backing storage alive, so no copy is needed.
		ret[key] = privilegeSignature{digest: row.GetBytes(2), keyVersion: uint32(row.GetUint64(3))}
	}
	return ret, nil
}
