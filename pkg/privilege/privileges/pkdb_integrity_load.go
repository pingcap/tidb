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
	"strings"

	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
)

func (p *MySQLPrivilege) loadAllWithIntegrity(executor sqlexec.RestrictedSQLExecutor) error {
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnPrivilege)
	opts := []sqlexec.OptionFuncAlias{sqlexec.ExecOptionUseCurSession}
	if _, _, err := executor.ExecRestrictedSQL(ctx, opts, "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"); err != nil {
		return err
	}
	if _, _, err := executor.ExecRestrictedSQL(ctx, opts, "BEGIN"); err != nil {
		return err
	}
	defer func() { _, _, _ = executor.ExecRestrictedSQL(ctx, opts, "ROLLBACK") }()
	p.inIntegritySnapshot = true
	p.integrityDenied = make(map[auth.RoleIdentity]bool)
	metadata, err := readAllIntegrityRecords(ctx, executor)
	if err != nil {
		p.integrityUnavailable = true
	} else {
	verifyRows:
		for table := range privilegeRecordSchemas {
			rows, err := readPrivilegeRows(ctx, executor, table, "", false)
			if err != nil {
				return err
			}
			for _, row := range rows {
				record, ok := metadata[row.key.mapKey()]
				delete(metadata, row.key.mapKey())
				valid := false
				if ok {
					valid, err = verifyPrivilegeRecord(ctx, record.digest, record.keyVersion, row.recordType(), row.fields...)
					if err != nil {
						p.integrityUnavailable = true
						break verifyRows
					}
				}
				if !valid && !p.denyIntegrityKey(string(table)+privilegeKeyRecordTypeSuffix, row.key.values) {
					break verifyRows
				}
			}
		}
		if !p.integrityUnavailable {
			for key := range metadata {
				recordType, fields, err := decodeCanonicalPrivilegeRecord([]byte(key.recordKey))
				if err != nil || recordType != key.recordType+privilegeKeyRecordTypeSuffix {
					p.integrityUnavailable = true
					break
				}
				if !p.denyIntegrityKey(recordType, fields) {
					break
				}
			}
		}
	}
	// Even when verification is unavailable, keep loading authentication data.
	return p.loadAllWithoutIntegrity(executor)
}

func (p *immutable) integrityBlocked(user, host string) bool {
	return p.integrityUnavailable || p.integrityDenied[auth.RoleIdentity{Username: user, Hostname: host}]
}

// denyIntegrityKey denies the account identified by a signed record's type and
// primary-key fields. It returns false when the whole snapshot is unavailable,
// so callers stop verification; true means only this account is denied.
func (p *immutable) denyIntegrityKey(recordType string, fields []string) bool {
	if p.integrityUnavailable {
		return false
	}
	// recordType can come from persisted metadata, so an unknown table is corruption.
	table, ok := strings.CutSuffix(recordType, privilegeKeyRecordTypeSuffix)
	spec, knownSchema := privilegeRecordSchemas[PrivilegeTable(table)]
	if !ok || !knownSchema || len(fields) != len(spec.keys) {
		p.integrityUnavailable = true
		return false
	}
	values := make(map[string]string, len(spec.keys))
	for i, name := range spec.keys {
		values[name] = fields[i]
	}
	user, host := values["user"], values["host"]
	if PrivilegeTable(table) == RoleEdgePrivilegeTable {
		user, host = values["to_user"], values["to_host"]
	}
	p.integrityDenied[auth.RoleIdentity{Username: user, Hostname: host}] = true
	return true
}
