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

package executor

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/util/logcrypt"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

func TestAuditLogRetrieverCleansLogPath(t *testing.T) {
	dir := t.TempDir()
	logDir := filepath.Join(dir, "audit")
	if err := os.MkdirAll(logDir, 0o755); err != nil {
		t.Fatal(err)
	}
	line := []byte("[2026/09/18 19:17:37.321 +08:00] [INFO] [USER=test]\n")
	base := filepath.Join(logDir, "tidb-audit.log")
	if err := os.WriteFile(base, line, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(logDir, "tidb-audit-2026-09-18.log"), line, 0o600); err != nil {
		t.Fatal(err)
	}

	uncleanPath := dir + "/audit/../audit/tidb-audit.log"
	files, err := (&auditLogRetriever{checker: &auditLogChecker{}}).getAllFiles(context.Background(), mock.NewContext(), uncleanPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		for _, file := range files {
			_ = file.file.Close()
		}
	}()
	if len(files) != 2 {
		t.Fatalf("expected both current and rotated audit files, got %d", len(files))
	}
}

func TestAuditLogTextRoundTrip(t *testing.T) {
	tests := []struct {
		name   string
		user   string
		events []string
		sql    string
		alias  string
	}{
		{name: "before_authentication", events: []string{"CONNECTION"}},
		{name: "authenticated_connection", user: "audit_user", events: []string{"CONNECTION", "CONNECT"}},
		{name: "field_like_sql", user: "audit_user", events: []string{"QUERY", "SELECT"}, sql: "SELECT '] [USER=spoof] [EVENT=spoof]' AS delimiter_probe"},
		{name: "quoted_username", user: "audit user", events: []string{"QUERY", "SELECT"}, sql: `SELECT '[USER=literal_only] [EVENT="LITERAL,NOT_EVENT"]'`},
		{name: "equals_username", user: "audit=user", events: []string{"QUERY", "SELECT"}, sql: "SELECT 'a=b=c'"},
		{name: "escaped_sql", user: "审计用户", events: []string{"QUERY", "SELECT"}, sql: "SELECT 'quote\" slash\\ tab\t newline\n return\r control\x01'"},
		{name: "unknown_field", user: "audit_user", events: []string{"QUERY", "SELECT"}, sql: "SELECT 1", alias: "unknown field ] [USER=spoof"},
		{name: "trailing_backslash", user: "audit_user", events: []string{"QUERY", "SELECT"}, sql: "SELECT 1 -- \\"},
		{name: "bracket_in_string_literal", user: "root", events: []string{"QUERY", "SELECT"}, sql: "select 'x] [' as y"},
		{name: "json_filter", user: "root", events: []string{"QUERY", "SELECT"}, sql: `select audit_log_create_filter('dml', '{"filter":[{"class":["QUERY_DML"]}]}')`},
		{name: "array_subscripts", user: "root", events: []string{"QUERY", "SELECT"}, sql: "select a from t where a in [1,2] or b in [3]"},
		{name: "adjacent_subscripts", user: "root", events: []string{"QUERY", "SELECT"}, sql: "select a[1] [2] from t"},
		{name: "quoting_bracket", user: "root", events: []string{"QUERY", "SELECT"}, sql: `select "] [" as c`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			line := encodeAuditLogText(t, []zap.Field{
				zap.String(auditLogID, "record-id"),
				zap.Strings(auditLogEvent, tt.events),
				zap.String(auditLogUser, tt.user),
				zap.Strings(auditLogRoles, []string{"`role`@`%`"}),
				zap.String(auditLogConnectionID, "123"),
				zap.String("SESSION_ALIAS", tt.alias),
				zap.Strings(auditLogTables, []string{"`db`.`table`"}),
				zap.Int(auditLogStatusCode, 1),
				zap.String(auditLogSQLText, tt.sql),
			})
			var got auditLog
			if err := (&auditLogRetriever{}).getRowText(line, &got); err != nil {
				t.Fatalf("getRowText(%s): %v", line, err)
			}
			want := auditLog{
				Time: "2026/10/13 23:56:27.620 +08:00", ID: "record-id",
				Event: strings.Join(tt.events, ","), User: tt.user, Roles: "`role`@`%`",
				ConnectionID: "123", Tables: "`db`.`table`", StatusCode: "1", SQLTest: tt.sql,
			}
			if got != want {
				t.Errorf("getRowText(%s) = %+v, want %+v", line, got, want)
			}
		})
	}
}

func TestAuditLogTextFields(t *testing.T) {
	line := encodeAuditLogText(t, []zap.Field{
		zap.String(auditLogReason, "reason \"quoted\"\nnext line"),
		zap.String(auditLogCurrentDB, "audit db"),
		zap.Strings(auditLogExecuteParams, []string{"plain", "a=b", "quoted\"\\\n"}),
		zap.Uint64(auditLogAffectRows, 2),
		zap.String(auditLogConnectionType, "SSL/TLS"),
		zap.Int(auditLogPid, 123),
		zap.String(auditLogServerVersion, "v9.1.1-0.3-pre"),
		zap.String(auditLogSSLVersion, "TLSv1.2"),
		zap.String(auditLogHostIP, "127.0.0.1"),
		zap.String(auditLogHostPort, "4000"),
		zap.String(auditLogClientIP, "::1"),
		zap.String(auditLogClientPort, "12345"),
		zap.String(auditLogAuthMethod, "caching_sha2_password"),
		zap.String(auditLogConnAttrs, `{"program_name":"audit ] [USER=spoof"}`),
		zap.String(auditLogAuditOPTarget, "audit target"),
		zap.Strings(auditLogAuditOPArgs, []string{"%@%", "filter name"}),
		zap.String(auditLogInfo, "info ] [USER=spoof"),
	})
	var got auditLog
	if err := (&auditLogRetriever{}).getRowText(line, &got); err != nil {
		t.Fatalf("getRowText(%s): %v", line, err)
	}
	want := auditLog{
		Time: "2026/10/13 23:56:27.620 +08:00", Reason: "reason \"quoted\"\nnext line", CurrentDB: "audit db",
		// List columns retain the encoder's comma-separated element representation.
		ExecuteParams: `plain,"a=b","quoted\"\\\n"`, AffectedRows: "2", ConnectionType: "SSL/TLS",
		Pid: "123", ServerVersion: "v9.1.1-0.3-pre", SslVersion: "TLSv1.2", HostIP: "127.0.0.1", HostPort: "4000",
		ClientIP: "::1", ClientPort: "12345", AuthMethod: "caching_sha2_password", ConnAttrs: `{"program_name":"audit ] [USER=spoof"}`,
		AuditOPTarget: "audit target", AuditOPArgs: `%@%,"filter name"`, Info: "info ] [USER=spoof",
	}
	if got != want {
		t.Errorf("getRowText(%s) = %+v, want %+v", line, got, want)
	}
}

func TestAuditLogTextCapturedRecord(t *testing.T) {
	// Captured from an ARM64 Ultra server executing the SQL in SQL_TEXT.
	line := `[2026/10/13 23:56:27.620 +08:00] [INFO] [ID=10ad5eb2-201f-495f-9277-f659b6896797-0007] [EVENT="[QUERY,SELECT]"] [USER=audit_admin_user] [ROLES="[` + "`auditparserrole1013`@`%`" + `]"] [CONNECTION_ID=2346713146] [SESSION_ALIAS=] [TABLES="[]"] [STATUS_CODE=1] [CURRENT_DB=] [SQL_TEXT="SELECT '] [USER=spoof] [EVENT=spoof]' AS delimiter_probe"]`
	var got auditLog
	if err := (&auditLogRetriever{}).getRowText(line, &got); err != nil {
		t.Fatalf("getRowText(%s): %v", line, err)
	}
	want := auditLog{
		Time: "2026/10/13 23:56:27.620 +08:00", ID: "10ad5eb2-201f-495f-9277-f659b6896797-0007",
		Event: "QUERY,SELECT", User: "audit_admin_user", Roles: "`auditparserrole1013`@`%`",
		ConnectionID: "2346713146", StatusCode: "1", SQLTest: "SELECT '] [USER=spoof] [EVENT=spoof]' AS delimiter_probe",
	}
	if got != want {
		t.Errorf("getRowText(%s) = %+v, want %+v", line, got, want)
	}
}

func encodeAuditLogText(t *testing.T, fields []zap.Field) string {
	t.Helper()
	encoder, err := log.NewTextEncoder(&log.Config{})
	if err != nil {
		t.Fatal(err)
	}
	entryTime := time.Date(2026, 10, 13, 23, 56, 27, 620000000, time.FixedZone("UTC+8", 8*60*60))
	buf, err := encoder.EncodeEntry(zapcore.Entry{Time: entryTime, Level: zapcore.InfoLevel}, fields)
	if err != nil {
		t.Fatal(err)
	}
	defer buf.Free()
	return strings.TrimSuffix(buf.String(), "\n")
}

func TestAuditLogTextMalformed(t *testing.T) {
	line := encodeAuditLogText(t, []zap.Field{
		zap.String(auditLogID, "record-id"),
		zap.String(auditLogUser, "audit_user"),
		zap.String(auditLogSQLText, "SELECT 'first\nsecond'"),
	})
	tests := []struct {
		name string
		line string
	}{
		{name: "empty"},
		{name: "truncated_timestamp", line: line[:12]},
		{name: "missing_start", line: line[1:]},
		{name: "truncated_field", line: line[:len(line)-1]},
		{name: "unterminated_quote", line: line[:len(line)-2]},
		{name: "invalid_escape", line: strings.Replace(line, `\n`, `\q`, 1)},
		{name: "missing_separator", line: strings.Replace(line, "] [USER", "][USER", 1)},
		{name: "missing_equals", line: strings.Replace(line, "[ID=record-id]", "[ID]", 1)},
		{name: "unterminated", line: "[2026/10/13 23:56:27.620 +08:00] [ID=record-id] [SQL_TEXT=unterminated"},
		{name: "missing_start_bracket", line: "2026/10/13 23:56:27.620 +08:00] [ID=record-id]"},
		{name: "unexpected_open_bracket", line: "[2026/10/13 23:56:27.620 +08:00] [ID=a[b]"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got auditLog
			if err := (&auditLogRetriever{}).getRowText(tt.line, &got); err == nil {
				t.Errorf("getRowText(%q) succeeded, want malformed record error", tt.line)
			}
			if got != (auditLog{}) {
				t.Errorf("getRowText(%q) returned partial record %+v", tt.line, got)
			}
		})
	}
}

func TestAuditLogParseLogSkipsMalformed(t *testing.T) {
	first := encodeAuditLogText(t, []zap.Field{zap.String(auditLogID, "first")})
	broken := encodeAuditLogText(t, []zap.Field{zap.String(auditLogID, "broken"), zap.String(auditLogSQLText, "SELECT 1")})
	last := encodeAuditLogText(t, []zap.Field{zap.String(auditLogID, "last")})
	e := &auditLogRetriever{outputCols: []*model.ColumnInfo{{}}}
	factory, err := e.getColumnValueFactoryByNameAuditLog(auditLogID, 0)
	if err != nil {
		t.Fatal(err)
	}
	e.columnValueFactoryMap = map[string]auditLogColumnValueFactory{auditLogID: factory}
	sctx := mock.NewContext()
	rows, err := e.parseLog(context.Background(), sctx, []string{first, broken[:len(broken)-2], last}, offset{})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 {
		t.Fatalf("parseLog returned %d rows, want 2 intact records", len(rows))
	}
	for i, want := range []string{"first", "last"} {
		if got := rows[i][0].GetString(); got != want {
			t.Errorf("parseLog row %d ID = %q, want %q", i, got, want)
		}
	}
	warnings := sctx.GetSessionVars().StmtCtx.GetWarnings()
	if len(warnings) != 1 || !strings.Contains(warnings[0].Err.Error(), "line 2") {
		t.Errorf("parseLog warnings = %+v, want one warning for line 2", warnings)
	}
}

func TestAuditLogEncryptedFileErrors(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(cfg *config.Config) { cfg.Security.SMCrypto.Backend = config.SMCryptoBackendSoftware })
	for _, tt := range []struct {
		name string
		data []byte
		err  string
	}{
		{"truncated_header", []byte(logcrypt.Magic), "read header"},
		{"unavailable_key", append([]byte(logcrypt.Magic), make([]byte, 2*logcrypt.BlockSize)...), "requires"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "audit.log")
			require.NoError(t, os.WriteFile(path, tt.data, 0o600))
			e := &auditLogRetriever{checker: &auditLogChecker{}}
			files, err := e.getAllFiles(t.Context(), mock.NewContext(), path)
			require.ErrorContains(t, err, tt.err)
			require.Empty(t, files)
		})
	}
}

func TestAuditLogReaderSwitchError(t *testing.T) {
	for _, desc := range []bool{false, true} {
		t.Run(fmt.Sprint(desc), func(t *testing.T) {
			first, err := os.CreateTemp(t.TempDir(), "audit")
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, first.Close()) })
			_, err = first.WriteString("first line\n")
			require.NoError(t, err)
			broken, err := os.CreateTemp(t.TempDir(), "audit")
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, broken.Close()) })
			_, err = broken.WriteString(logcrypt.Magic)
			require.NoError(t, err)
			e := &auditLogRetriever{files: []logFile{
				{file: first, path: first.Name()},
				{file: broken, path: broken.Name(), encrypted: true},
			}}
			reader, err := e.getNextReader()
			require.NoError(t, err)
			read := e.getBatchLog
			if desc {
				read = e.getBatchLogForReversedScan
			}
			_, err = read(t.Context(), bufio.NewReader(reader), &offset{}, 10)
			require.ErrorContains(t, err, "read header")
		})
	}
}

func TestAuditLogPaddingLineIsNotReported(t *testing.T) {
	first := encodeAuditLogText(t, []zap.Field{zap.String(auditLogID, "first")})
	last := encodeAuditLogText(t, []zap.Field{zap.String(auditLogID, "last")})
	e := &auditLogRetriever{outputCols: []*model.ColumnInfo{{}}}
	factory, err := e.getColumnValueFactoryByNameAuditLog(auditLogID, 0)
	require.NoError(t, err)
	e.columnValueFactoryMap = map[string]auditLogColumnValueFactory{auditLogID: factory}
	sctx := mock.NewContext()
	// The zero padding of the last block of an encrypted file is a line of
	// its own after the last record.
	rows, err := e.parseLog(context.Background(), sctx, []string{first, "\x00\x00\x00\x00\x00\x00\x00\x00", last}, offset{})
	require.NoError(t, err)
	require.Len(t, rows, 2)
	require.Empty(t, sctx.GetSessionVars().StmtCtx.GetWarnings())
}

// A file that is still being written, and a file that passed integrity
// verification, end with an incomplete line when a crash cut them. The line
// is not a record and is not reported. A file that was not verified keeps the
// line, so that parsing reports it.
func TestAuditLogTornTail(t *testing.T) {
	for _, tt := range []struct {
		name     string
		active   bool
		verified bool
		wantRows int
		wantWarn int
	}{
		{name: "active file", active: true, wantRows: 1},
		{name: "verified rotated file", verified: true, wantRows: 1},
		{name: "unverified rotated file", wantRows: 1, wantWarn: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f, err := os.CreateTemp(t.TempDir(), "audit")
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, f.Close()) })
			_, err = f.WriteString(encodeAuditLogText(t, []zap.Field{zap.String(auditLogID, "whole")}) + "\n[2026/11/20 10:00:00.000 +08:00] [INFO] [ID=tor")
			require.NoError(t, err)
			e := &auditLogRetriever{checker: &auditLogChecker{}, outputCols: []*model.ColumnInfo{{}}}
			factory, err := e.getColumnValueFactoryByNameAuditLog(auditLogID, 0)
			require.NoError(t, err)
			e.columnValueFactoryMap = map[string]auditLogColumnValueFactory{auditLogID: factory}
			e.files = []logFile{{file: f, path: f.Name(), verified: tt.verified}}
			e.activeLogPath = "another-file"
			if tt.active {
				e.activeLogPath = f.Name()
			}
			reader, err := e.getNextReader()
			require.NoError(t, err)
			logs, err := e.getBatchLog(t.Context(), reader, &offset{}, 10)
			require.NoError(t, err)
			sctx := mock.NewContext()
			rows, err := e.parseLog(t.Context(), sctx, logs[0], offset{})
			require.NoError(t, err)
			require.Len(t, rows, tt.wantRows)
			require.Equal(t, "whole", rows[0][0].GetString())
			require.Len(t, sctx.GetSessionVars().StmtCtx.GetWarnings(), tt.wantWarn)
		})
	}
}

// TestAuditLogCompleteLastLine checks that a last line that ends with a
// newline is kept for an active or verified file. The torn-tail check must
// only drop a line the file really ends without a newline (which the old
// strings.HasSuffix check could not tell, because the line returned by the
// reader does not include the newline).
func TestAuditLogCompleteLastLine(t *testing.T) {
	for _, tt := range []struct {
		name     string
		active   bool
		verified bool
	}{
		{name: "active file", active: true},
		{name: "verified rotated file", verified: true},
		{name: "unverified rotated file"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f, err := os.CreateTemp(t.TempDir(), "audit")
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, f.Close()) })
			_, err = f.WriteString(encodeAuditLogText(t, []zap.Field{zap.String(auditLogID, "first")}) + "\n" +
				encodeAuditLogText(t, []zap.Field{zap.String(auditLogID, "last")}) + "\n")
			require.NoError(t, err)
			e := &auditLogRetriever{checker: &auditLogChecker{}, outputCols: []*model.ColumnInfo{{}}}
			factory, err := e.getColumnValueFactoryByNameAuditLog(auditLogID, 0)
			require.NoError(t, err)
			e.columnValueFactoryMap = map[string]auditLogColumnValueFactory{auditLogID: factory}
			e.files = []logFile{{file: f, path: f.Name(), verified: tt.verified}}
			e.activeLogPath = "another-file"
			if tt.active {
				e.activeLogPath = f.Name()
			}
			reader, err := e.getNextReader()
			require.NoError(t, err)
			logs, err := e.getBatchLog(t.Context(), reader, &offset{}, 10)
			require.NoError(t, err)
			sctx := mock.NewContext()
			rows, err := e.parseLog(t.Context(), sctx, logs[0], offset{})
			require.NoError(t, err)
			require.Len(t, rows, 2)
			require.Equal(t, "first", rows[0][0].GetString())
			require.Equal(t, "last", rows[1][0].GetString())
			require.Empty(t, sctx.GetSessionVars().StmtCtx.GetWarnings())
		})
	}
}
