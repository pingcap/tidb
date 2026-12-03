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

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/util/sqlescape"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
)

// PrivilegeTable identifies a table whose writes and signatures are atomic.
type PrivilegeTable string

const (
	// UserPrivilegeTable stores account credentials, policy and global grants.
	UserPrivilegeTable PrivilegeTable = "user"
	// GlobalPrivilegeTable stores account TLS requirements.
	GlobalPrivilegeTable PrivilegeTable = "global_priv"
	// DynamicPrivilegeTable stores named dynamic privilege grants.
	DynamicPrivilegeTable PrivilegeTable = "global_grants"
	// DBPrivilegeTable stores database-level grants.
	DBPrivilegeTable PrivilegeTable = "db"
	// RoleEdgePrivilegeTable stores role memberships.
	RoleEdgePrivilegeTable PrivilegeTable = "role_edges"
)

// privilegeRecordSchema defines the signed columns and primary key of one
// protected mysql privilege table. columns fixes the field sequence in the
// signed payload; keys fixes the value positions in PrivilegeRecordKey.
// Both use lowercase column names, as do the PrivilegeWriter callers.
// These definitions are independent of the privilege cache's SELECT lists.
// Changing a column, encoding or ordering requires a schema version/migration.
type privilegeRecordSchema struct {
	columns []string
	keys    []string
}

var privilegeRecordSchemas = map[PrivilegeTable]*privilegeRecordSchema{
	UserPrivilegeTable: {
		columns: strings.Fields(`host user authentication_string
		create_priv select_priv insert_priv update_priv delete_priv show_db_priv super_priv
		create_user_priv create_tablespace_priv trigger_priv drop_priv process_priv grant_priv
		references_priv alter_priv execute_priv index_priv create_view_priv show_view_priv
		create_role_priv drop_role_priv create_tmp_table_priv lock_tables_priv create_routine_priv
		alter_routine_priv event_priv shutdown_priv reload_priv file_priv config_priv repl_client_priv repl_slave_priv
		account_locked plugin token_issuer user_attributes password_expired password_last_changed
		password_lifetime max_user_connections password_reuse_history password_reuse_time`),
		keys: []string{"host", "user"},
	},
	GlobalPrivilegeTable: {
		columns: []string{"host", "user", "priv"},
		keys:    []string{"host", "user"},
	},
	DynamicPrivilegeTable: {
		columns: []string{"host", "user", "priv", "with_grant_option"},
		keys:    []string{"user", "host", "priv"},
	},
	DBPrivilegeTable: {
		columns: strings.Fields(`host db user select_priv insert_priv update_priv delete_priv create_priv drop_priv
		grant_priv index_priv references_priv lock_tables_priv create_tmp_table_priv event_priv
		create_routine_priv alter_routine_priv alter_priv execute_priv create_view_priv show_view_priv trigger_priv`),
		keys: []string{"host", "db", "user"},
	},
	RoleEdgePrivilegeTable: {
		columns: []string{"from_user", "from_host", "to_user", "to_host", "with_admin_option"},
		keys:    []string{"from_host", "from_user", "to_host", "to_user"},
	},
}

// PrivilegeRecordKey identifies exactly one row in a protected mysql privilege
// table. values holds raw primary-key values in the matching schema.keys order;
// for example, a mysql.user key contains [host, user]. It supplies both SQL
// predicates and the encoded record_key in mysql.tidb_privilege_integrity.
// Unlike privilegeRow.fields, values contains neither non-key columns nor
// column names or NULL markers.
// Use the constructors below to preserve the table-specific value positions.
type PrivilegeRecordKey struct {
	table  PrivilegeTable
	values []string
}

// UserPrivilegeKey identifies one mysql.user account.
func UserPrivilegeKey(user, host string) PrivilegeRecordKey {
	return PrivilegeRecordKey{UserPrivilegeTable, []string{host, user}}
}

// GlobalPrivilegeKey identifies one account TLS configuration.
func GlobalPrivilegeKey(user, host string) PrivilegeRecordKey {
	return PrivilegeRecordKey{GlobalPrivilegeTable, []string{host, user}}
}

// DynamicPrivilegeKey identifies one dynamic privilege grant.
func DynamicPrivilegeKey(user, host, priv string) PrivilegeRecordKey {
	return PrivilegeRecordKey{DynamicPrivilegeTable, []string{user, host, priv}}
}

// DBPrivilegeKey identifies one database privilege record.
func DBPrivilegeKey(user, host, db string) PrivilegeRecordKey {
	return PrivilegeRecordKey{DBPrivilegeTable, []string{host, db, user}}
}

// RoleEdgePrivilegeKey identifies one role membership edge.
func RoleEdgePrivilegeKey(fromUser, fromHost, toUser, toHost string) PrivilegeRecordKey {
	return PrivilegeRecordKey{RoleEdgePrivilegeTable, []string{fromHost, fromUser, toHost, toUser}}
}

// privilegeKeyRecordTypeSuffix appends to a table name to form the record type
// of an encoded PrivilegeRecordKey.
const privilegeKeyRecordTypeSuffix = "/key/v1"

func (k PrivilegeRecordKey) encoded() []byte {
	return encodeCanonicalPrivilegeRecord(string(k.table)+privilegeKeyRecordTypeSuffix, k.values...)
}

func (k PrivilegeRecordKey) mapKey() integrityRecordMapKey {
	return integrityRecordMapKey{recordType: string(k.table), recordKey: string(k.encoded())}
}

// String renders the table and key columns for logs and admin output.
func (k PrivilegeRecordKey) String() string {
	spec := privilegeRecordSchemas[k.table]
	if spec == nil || len(k.values) != len(spec.keys) {
		return "mysql." + string(k.table)
	}
	parts := make([]string, len(k.values))
	for i, col := range spec.keys {
		parts[i] = col + "=" + k.values[i]
	}
	return "mysql." + string(k.table) + "{" + strings.Join(parts, ", ") + "}"
}

func (k PrivilegeRecordKey) predicate() (string, []any, error) {
	spec := privilegeRecordSchemas[k.table]
	if len(k.values) != len(spec.keys) {
		return "", nil, errors.New("invalid privilege record key")
	}
	var sql strings.Builder
	args := make([]any, len(k.values))
	for i, col := range spec.keys {
		if i != 0 {
			sql.WriteString(" AND ")
		}
		sqlescape.MustFormatSQL(&sql, "%n", col)
		sql.WriteString("=%?")
		args[i] = k.values[i]
	}
	return sql.String(), args, nil
}

// privilegeRow represents a row read from a protected mysql privilege table.
type privilegeRow struct {
	// key identifies the source row using only raw primary-key values.
	// For example, a mysql.user key holds values ["%", "alice"].
	key PrivilegeRecordKey
	// fields is the signature payload: all columns (including the key),
	// represented as "name=value:<text>" or "name=null" in schema.columns order.
	// For example, mysql.user fields includes "host=value:%", "user=value:alice"
	// and the account's credentials and grants. Signing and verification encode
	// fields together with the versioned record type.
	fields []string
}

func (r privilegeRow) recordType() string { return string(r.key.table) + "/v1" }

// SELECT every signed value as SQL text, with NULL represented separately.
// mysql.user.password_last_changed is the only TIMESTAMP column in these
// schemas; encode it as Unix time so signatures do not depend on session TZ.
// This is a schema-specific rule, not runtime type detection. The schema test
// checks column types and that every TIMESTAMP receives this conversion.
// No Datum.String diagnostic formatting or cache projection enters the format.
func (s *privilegeRecordSchema) selectSQL(table PrivilegeTable) string {
	var sql strings.Builder
	sql.WriteString("SELECT HIGH_PRIORITY ")
	for i, col := range s.columns {
		if i != 0 {
			sql.WriteString(",")
		}
		if table == UserPrivilegeTable && col == "password_last_changed" {
			sqlescape.MustFormatSQL(&sql, "CAST(UNIX_TIMESTAMP(%n) AS CHAR)", col)
		} else {
			sqlescape.MustFormatSQL(&sql, "CAST(%n AS CHAR)", col)
		}
	}
	sqlescape.MustFormatSQL(&sql, " FROM mysql.%n", string(table))
	return sql.String()
}

func readPrivilegeRows(ctx context.Context, exec sqlexec.RestrictedSQLExecutor, table PrivilegeTable, where string, lock bool, args ...any) ([]privilegeRow, error) {
	spec := privilegeRecordSchemas[table]
	sql := spec.selectSQL(table)
	if where != "" {
		sql += " WHERE " + where
	}
	if lock {
		sql += " FOR UPDATE"
	}
	rows, _, err := exec.ExecRestrictedSQL(ctx, []sqlexec.OptionFuncAlias{sqlexec.ExecOptionUseCurSession}, sql, args...)
	if err != nil {
		return nil, err
	}
	result := make([]privilegeRow, 0, len(rows))
	for _, row := range rows {
		fields := make([]string, len(spec.columns))
		values := make(map[string]string, len(spec.columns))
		for i, col := range spec.columns {
			if row.IsNull(i) {
				fields[i] = col + "=null"
			} else {
				values[col] = row.GetString(i)
				fields[i] = col + "=value:" + row.GetString(i)
			}
		}
		key := PrivilegeRecordKey{table: table, values: make([]string, len(spec.keys))}
		for i, col := range spec.keys {
			key.values[i] = values[col]
		}
		result = append(result, privilegeRow{key: key, fields: fields})
	}
	return result, nil
}
