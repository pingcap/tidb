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
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/util/sqlescape"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/stretchr/testify/require"
)

// CheckPrivilegeIntegritySchema is called by the external test package after
// bootstrapping real system tables. Keeping this helper in a _test.go file lets
// it inspect private schema definitions without a production API or an import
// cycle through testkit/session.
func CheckPrivilegeIntegritySchema(t *testing.T, executor sqlexec.RestrictedSQLExecutor) {
	t.Helper()
	// Group columns by their complete COLUMN_TYPE, including length, enum
	// members, unsignedness and timestamp precision. A type change can alter
	// CAST AS CHAR and thus the signed bytes; it needs an explicit format review.
	expectedColumnTypes := map[PrivilegeTable]map[string]string{
		UserPrivilegeTable: {
			"char(255)":    "host",
			"char(32)":     "user",
			"text":         "authentication_string",
			"char(64)":     "plugin",
			"varchar(255)": "token_issuer",
			"json":         "user_attributes",
			"timestamp":    "password_last_changed",
			"smallint(5) unsigned": `password_lifetime max_user_connections
				password_reuse_history password_reuse_time`,
			"enum('N','Y')": `select_priv insert_priv update_priv delete_priv create_priv
				drop_priv process_priv grant_priv references_priv alter_priv show_db_priv super_priv
				create_tmp_table_priv lock_tables_priv execute_priv create_view_priv show_view_priv
				create_routine_priv alter_routine_priv index_priv create_user_priv event_priv
				repl_slave_priv repl_client_priv trigger_priv create_role_priv drop_role_priv
				account_locked shutdown_priv reload_priv file_priv config_priv create_tablespace_priv
				password_expired`,
		},
		GlobalPrivilegeTable: {
			"char(255)": "host",
			"char(80)":  "user",
			"longtext":  "priv",
		},
		DynamicPrivilegeTable: {
			"char(32)":      "user priv",
			"char(255)":     "host",
			"enum('N','Y')": "with_grant_option",
		},
		DBPrivilegeTable: {
			"char(255)": "host",
			"char(64)":  "db",
			"char(32)":  "user",
			"enum('N','Y')": `select_priv insert_priv update_priv delete_priv create_priv
				drop_priv grant_priv references_priv index_priv alter_priv create_tmp_table_priv
				lock_tables_priv create_view_priv show_view_priv create_routine_priv alter_routine_priv
				execute_priv event_priv trigger_priv`,
		},
		RoleEdgePrivilegeTable: {
			"char(60)":      "from_host to_host",
			"char(32)":      "from_user to_user",
			"enum('N','Y')": "with_admin_option",
		},
	}
	require.ElementsMatch(t, slices.Collect(maps.Keys(expectedColumnTypes)), slices.Collect(maps.Keys(privilegeRecordSchemas)))
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnPrivilege)
	for _, table := range slices.Sorted(maps.Keys(privilegeRecordSchemas)) {
		t.Run(string(table), func(t *testing.T) {
			spec := privilegeRecordSchemas[table]
			rows, _, err := executor.ExecRestrictedSQL(ctx, nil,
				"SELECT LOWER(COLUMN_NAME), COLUMN_TYPE, DATA_TYPE, COLLATION_NAME FROM information_schema.columns "+
					"WHERE TABLE_SCHEMA='mysql' AND TABLE_NAME=%? ORDER BY ORDINAL_POSITION", string(table))
			require.NoError(t, err)
			require.NotEmpty(t, rows)
			columns := make([]string, 0, len(rows))
			actualTypes := make(map[string]string, len(rows))
			for _, row := range rows {
				column := row.GetString(0)
				columns = append(columns, column)
				actualTypes[column] = row.GetString(1)
				switch column {
				case "user", "host", "from_user", "from_host", "to_user", "to_host":
					// Account orphan cleanup matches binary PAD SPACE equality.
					require.Contains(t, []string{"utf8_bin", "utf8mb4_bin"}, row.GetString(3),
						"review account-key matching when mysql.%s.%s collation changes", table, column)
				}
				// The name-based conversion must cover every actual TIMESTAMP
				// column, and must not be applied to any other column type.
				conversion := sqlescape.MustEscapeSQL("UNIX_TIMESTAMP(%n)", column)
				require.Equal(t, row.GetString(2) == "timestamp", strings.Contains(spec.selectSQL(table), conversion),
					"timestamp encoding for mysql.%s.%s", table, column)
			}
			// The signed sequence is deliberately independent of DDL column
			// order, but must cover exactly the actual columns, without duplicates.
			require.ElementsMatch(t, columns, spec.columns, "signed columns must match mysql.%s", table)
			wantTypes := make(map[string]string, len(columns))
			for columnType, names := range expectedColumnTypes[table] {
				for _, column := range strings.Fields(names) {
					wantTypes[column] = columnType
				}
			}
			require.Equal(t, wantTypes, actualTypes, "review signature encoding when column types change")

			rows, _, err = executor.ExecRestrictedSQL(ctx, nil,
				"SELECT LOWER(COLUMN_NAME) FROM information_schema.statistics "+
					"WHERE TABLE_SCHEMA='mysql' AND TABLE_NAME=%? AND INDEX_NAME='PRIMARY' ORDER BY SEQ_IN_INDEX", string(table))
			require.NoError(t, err)
			keys := make([]string, 0, len(rows))
			for _, row := range rows {
				keys = append(keys, row.GetString(0))
			}
			require.Equal(t, keys, spec.keys, "primary-key columns and order must match mysql.%s", table)
		})
	}
}
