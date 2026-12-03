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
	"github.com/pingcap/tidb/pkg/util/logintegrity"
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

func TestAuditLogSealWindow(t *testing.T) {
	// auditLogRotatedName formats the estimated name with time.Local to match
	// lumberjack's LocalTime=true. Pin time.Local so the expectation does not
	// depend on the time zone of the machine running the test.
	zone := time.FixedZone("UTC+8", 8*60*60)
	origLocal := time.Local
	time.Local = zone
	t.Cleanup(func() { time.Local = origLocal })

	start := time.Date(2026, 11, 11, 16, 0, 0, 0, zone)
	rotate := start.Add(time.Hour)

	got := auditLogSealWindow("/logs/tidb-audit.log", start, rotate, logintegrity.FileVerifyResult{
		FileSize:      100,
		Seq:           7,
		SealedSize:    90,
		SealedAt:      "2026-11-11T08:30:00Z",
		WindowRecords: 3,
	})
	for _, want := range []string{
		"size 100",
		"[first line 2026-11-11T16:00:00+08:00",
		"2026-11-11T17:00:00+08:00",
		"3 seal(s)",
		"selected seal seq 7 sealed at 2026-11-11T08:30:00Z covers 90 bytes",
		"tidb-audit-2026-11-11T17-00-00.000.log",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("window %q does not contain %q", got, want)
		}
	}

	active := auditLogSealWindow("/logs/tidb-audit.log", start, time.Time{}, logintegrity.FileVerifyResult{FileSize: 100})
	for _, want := range []string{"[first line 2026-11-11T16:00:00+08:00, open)", "no seal selected"} {
		if !strings.Contains(active, want) {
			t.Errorf("active window %q does not contain %q", active, want)
		}
	}
	if strings.Contains(active, "estimated rotated name") {
		t.Errorf("active window %q should not guess a rotated name", active)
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
