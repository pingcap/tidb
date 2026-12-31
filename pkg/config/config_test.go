// Copyright 2017 PingCAP, Inc.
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

package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"os/user"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/docker/go-units"
	"github.com/pingcap/errors"
	zaplog "github.com/pingcap/log"
	meter_config "github.com/pingcap/metering_sdk/config"
	"github.com/pingcap/tidb/pkg/config/deploymode"
	"github.com/pingcap/tidb/pkg/config/diagnosticmode"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/resourcegroup/ruv2"
	"github.com/pingcap/tidb/pkg/util/intest"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/stretchr/testify/require"
	tracing "github.com/uber/jaeger-client-go/config"
)

func TestAtomicBoolUnmarshal(t *testing.T) {
	type data struct {
		Ab AtomicBool `toml:"ab"`
	}
	var d data
	var firstBuffer bytes.Buffer
	_, err := toml.Decode("ab=true", &d)
	require.NoError(t, err)
	require.True(t, d.Ab.Load())
	err = toml.NewEncoder(&firstBuffer).Encode(d)
	require.NoError(t, err)
	require.Equal(t, "ab = \"true\"\n", firstBuffer.String())
	firstBuffer.Reset()

	_, err = toml.Decode("ab=false", &d)
	require.NoError(t, err)
	require.False(t, d.Ab.Load())
	err = toml.NewEncoder(&firstBuffer).Encode(d)
	require.NoError(t, err)
	require.Equal(t, "ab = \"false\"\n", firstBuffer.String())

	_, err = toml.Decode("ab = 1", &d)
	require.EqualError(t, err, "toml: line 1 (last key \"ab\"): Invalid value for bool type: 1")
}

func TestNullableBoolUnmarshal(t *testing.T) {
	var nb = nullableBool{false, false}
	data, err := json.Marshal(nb)
	require.NoError(t, err)
	err = json.Unmarshal(data, &nb)
	require.NoError(t, err)
	require.Equal(t, nbUnset, nb)

	nb = nullableBool{true, false}
	data, err = json.Marshal(nb)
	require.NoError(t, err)
	err = json.Unmarshal(data, &nb)
	require.NoError(t, err)
	require.Equal(t, nbFalse, nb)

	nb = nullableBool{true, true}
	data, err = json.Marshal(nb)
	require.NoError(t, err)
	err = json.Unmarshal(data, &nb)
	require.NoError(t, err)
	require.Equal(t, nbTrue, nb)

	// Test for UnmarshalText
	var log Log
	_, err = toml.Decode("enable-error-stack = true", &log)
	require.NoError(t, err)
	require.Equal(t, nbTrue, log.EnableErrorStack)

	_, err = toml.Decode("enable-error-stack = \"\"", &log)
	require.NoError(t, err)
	require.Equal(t, nbUnset, log.EnableErrorStack)

	_, err = toml.Decode("enable-error-stack = 1", &log)
	require.EqualError(t, err, "toml: line 1 (last key \"enable-error-stack\"): Invalid value for bool type: 1")
	require.Equal(t, nbUnset, log.EnableErrorStack)

	// Test for UnmarshalJSON
	err = json.Unmarshal([]byte("{\"enable-timestamp\":false}"), &log)
	require.NoError(t, err)
	require.Equal(t, nbFalse, log.EnableTimestamp)

	err = json.Unmarshal([]byte("{\"disable-timestamp\":null}"), &log)
	require.NoError(t, err)
	require.Equal(t, nbUnset, log.DisableTimestamp)
}

func TestLogConfig(t *testing.T) {
	var conf Config
	configFile := "log_config.toml"
	f, err := os.Create(configFile)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, f.Close())
		require.NoError(t, os.Remove(configFile))
	}()

	var testLoad = func(confStr string, expectedEnableErrorStack, expectedDisableErrorStack, expectedEnableTimestamp, expectedDisableTimestamp nullableBool, resultedDisableTimestamp, resultedDisableErrorVerbose bool) {
		conf = defaultConf
		_, err = f.WriteString(confStr)
		require.NoError(t, err)
		require.NoError(t, conf.Load(configFile))
		require.NoError(t, conf.Valid())
		require.Equal(t, expectedEnableErrorStack, conf.Log.EnableErrorStack)
		require.Equal(t, expectedDisableErrorStack, conf.Log.DisableErrorStack)
		require.Equal(t, expectedEnableTimestamp, conf.Log.EnableTimestamp)
		require.Equal(t, expectedDisableTimestamp, conf.Log.DisableTimestamp)
		require.Equal(t, logutil.NewLogConfig("info", "text", "tidb-slow.log", "", conf.Log.File, resultedDisableTimestamp,
			func(config *zaplog.Config) { config.DisableErrorVerbose = resultedDisableErrorVerbose },
			func(config *zaplog.Config) { config.TimeoutAction = conf.Log.TimeoutAction },
		), conf.Log.ToLogConfig())
		err := f.Truncate(0)
		require.NoError(t, err)
		_, err = f.Seek(0, 0)
		require.NoError(t, err)
	}

	testLoad(`
[Log]
`, nbUnset, nbUnset, nbUnset, nbUnset, false, true)

	testLoad(`
[Log]
enable-timestamp = false
`, nbUnset, nbUnset, nbFalse, nbUnset, true, true)

	testLoad(`
[Log]
enable-timestamp = true
disable-timestamp = false
`, nbUnset, nbUnset, nbTrue, nbFalse, false, true)

	testLoad(`
[Log]
enable-timestamp = false
disable-timestamp = true
`, nbUnset, nbUnset, nbFalse, nbTrue, true, true)

	testLoad(`
[Log]
enable-timestamp = true
disable-timestamp = true
`, nbUnset, nbUnset, nbTrue, nbUnset, false, true)

	testLoad(`
[Log]
enable-error-stack = false
disable-error-stack = false
`, nbFalse, nbUnset, nbUnset, nbUnset, false, true)
}

func TestLogTimeoutAction(t *testing.T) {
	conf := NewConfig()
	require.Equal(t, zaplog.LogTimeoutActionPanic, conf.Log.TimeoutAction)
	require.NoError(t, conf.Valid())
	require.Equal(t, zaplog.LogTimeoutActionPanic, conf.Log.ToLogConfig().TimeoutAction)

	conf.Log.TimeoutAction = zaplog.LogTimeoutActionDiscard
	require.NoError(t, conf.Valid())
	require.Equal(t, zaplog.LogTimeoutActionDiscard, conf.Log.ToLogConfig().TimeoutAction)

	conf.Log.TimeoutAction = "DISCARD"
	require.NoError(t, conf.Valid())
	require.Equal(t, zaplog.LogTimeoutActionDiscard, conf.Log.TimeoutAction)

	conf.Log.TimeoutAction = "invalid"
	require.EqualError(t, conf.Valid(), "log.timeout-action should be one of [panic, discard]")
}

func TestErrorMessageExtensionConfig(t *testing.T) {
	configFile := filepath.Join(t.TempDir(), "config.toml")
	require.NoError(t, os.WriteFile(configFile, []byte(`
error-msg-extension = [
  { pattern = "^Access denied for user '.+'@'.+' \\(using password: (YES|NO)\\)$", suffix = "see https://docs.pingcap.com/tidbcloud/select-cluster-tier#user-name-prefix for more details" },
  { pattern = "^require_secure_transport can not be set to ON with SEM\\(security enhanced mode\\) enabled$", suffix = "see https://docs.pingcap.com/tidbcloud/secure-connections-to-serverless-tier-clusters for more details" },
  { pattern = "^sleep\\(\\) argument is greater than [0-9]+$", suffix = "see https://docs.pingcap.com/tidbcloud/serverless-tier-limitations#sql for more details" },
  { pattern = "^[A-Z ]+ command denied to user '[^']+'@'[^']+' for table '[^']+'$", suffix = "see https://docs.pingcap.com/tidbcloud/limited-sql-features#system-tables for more details" },
  { pattern = "^Access denied; you need \\(at least one of\\) the RESTRICTED_VARIABLES_ADMIN privilege\\(s\\) for this operation$", suffix = "see https://docs.pingcap.com/tidbcloud/limited-sql-features#system-variables for more details" },
  { pattern = "^Feature '.+' is not supported when security enhanced mode is enabled$", suffix = "see https://docs.pingcap.com/tidbcloud/limited-sql-features#statements for more details" },
]
`), 0644))

	conf := NewConfig()
	conf.DeployMode = deploymode.Starter
	require.NoError(t, conf.Load(configFile))
	require.Equal(t, []ErrorMessageExtension{
		{Pattern: `^Access denied for user '.+'@'.+' \(using password: (YES|NO)\)$`, Suffix: "see https://docs.pingcap.com/tidbcloud/select-cluster-tier#user-name-prefix for more details"},
		{Pattern: `^require_secure_transport can not be set to ON with SEM\(security enhanced mode\) enabled$`, Suffix: "see https://docs.pingcap.com/tidbcloud/secure-connections-to-serverless-tier-clusters for more details"},
		{Pattern: `^sleep\(\) argument is greater than [0-9]+$`, Suffix: "see https://docs.pingcap.com/tidbcloud/serverless-tier-limitations#sql for more details"},
		{Pattern: `^[A-Z ]+ command denied to user '[^']+'@'[^']+' for table '[^']+'$`, Suffix: "see https://docs.pingcap.com/tidbcloud/limited-sql-features#system-tables for more details"},
		{Pattern: `^Access denied; you need \(at least one of\) the RESTRICTED_VARIABLES_ADMIN privilege\(s\) for this operation$`, Suffix: "see https://docs.pingcap.com/tidbcloud/limited-sql-features#system-variables for more details"},
		{Pattern: `^Feature '.+' is not supported when security enhanced mode is enabled$`, Suffix: "see https://docs.pingcap.com/tidbcloud/limited-sql-features#statements for more details"},
	}, conf.ErrorMessageExtensions)

	require.Empty(t, NewConfig().ErrorMessageExtensions)

	originGlobalConfig := GetGlobalConfig()
	StoreGlobalConfig(conf)
	t.Cleanup(func() {
		StoreGlobalConfig(originGlobalConfig)
	})
	preparedExtensions := GetErrorMessageExtensions()
	require.NotEmpty(t, preparedExtensions)
	preparedExtensions[0].Suffix = ""
	require.NotEmpty(t, GetErrorMessageExtensions()[0].Suffix)
}

func TestErrorMessageExtensionInvalidRegexp(t *testing.T) {
	conf := NewConfig()
	conf.DeployMode = deploymode.Starter
	conf.ErrorMessageExtensions = []ErrorMessageExtension{
		{Pattern: "[", Suffix: "invalid regexp"},
	}
	require.ErrorContains(t, conf.Valid(), "invalid error-msg-extension regexp")

	conf = NewConfig()
	conf.DeployMode = deploymode.Starter
	conf.ErrorMessageExtensions = []ErrorMessageExtension{
		{Pattern: " \t", Suffix: "missing pattern"},
	}
	require.ErrorContains(t, conf.Valid(), "empty error-msg-extension pattern")

	conf = NewConfig()
	conf.ErrorMessageExtensions = []ErrorMessageExtension{
		{Pattern: ".*", Suffix: "not allowed"},
	}
	require.ErrorContains(t, conf.Valid(), "error-msg-extension can only be configured when deploy-mode is starter")

	configFile := filepath.Join(t.TempDir(), "config.toml")
	require.NoError(t, os.WriteFile(configFile, []byte(`
error-msg-extension = [
  { pattern = ".*", suffix = "not allowed" },
]
`), 0644))
	conf = NewConfig()
	require.ErrorContains(t, conf.Load(configFile), "error-msg-extension can only be configured when deploy-mode is starter")

	require.NoError(t, os.WriteFile(configFile, []byte(`
error-msg-extension = [
  { suffix = "missing pattern" },
]
`), 0644))
	conf = NewConfig()
	conf.DeployMode = deploymode.Starter
	require.NoError(t, conf.Load(configFile))
	require.ErrorContains(t, conf.Valid(), "empty error-msg-extension pattern")

	require.NoError(t, os.WriteFile(configFile, []byte(`
error-msg-extension = [
  { pattern = "", suffix = "empty pattern" },
]
`), 0644))
	conf = NewConfig()
	conf.DeployMode = deploymode.Starter
	require.NoError(t, conf.Load(configFile))
	require.ErrorContains(t, conf.Valid(), "empty error-msg-extension pattern")
}

func TestKeyspaceObservability(t *testing.T) {
	conf := NewConfig()
	content := `
[[keyspace-observability.fields]]
source = "meta_a"
metric-label = "keyspace_meta_label_a"
slow-log-field = "Keyspace_meta_slow_a"
stmt-log-field = "stmt_meta_a"
required = true

[[keyspace-observability.fields]]
source = "meta_b"
metric-label = "keyspace_meta_label_b"
slow-log-field = "Keyspace_meta_slow_b"
`
	_, err := toml.Decode(content, conf)
	require.NoError(t, err)
	require.NoError(t, conf.KeyspaceObservability.Valid())
	require.NoError(t, conf.ResolveKeyspaceObservability(map[string]string{
		"meta_a": "value_a",
		"meta_b": "value_b",
	}))
	require.Equal(t, map[string]string{"keyspace_meta_label_a": "value_a", "keyspace_meta_label_b": "value_b"}, conf.GetKeyspaceObservabilityMetricLabels())
	require.Equal(t, []KeyspaceObservabilityLogField{
		{Name: "Keyspace_meta_slow_a", Value: "value_a"},
		{Name: "Keyspace_meta_slow_b", Value: "value_b"},
	}, conf.GetKeyspaceObservabilitySlowLogFields())
	require.Equal(t, map[string]string{"stmt_meta_a": "value_a"}, conf.GetKeyspaceObservabilityStmtLogFields())

	require.ErrorContains(t, conf.ResolveKeyspaceObservability(map[string]string{"meta_b": "value_b"}), `missing required keyspace metadata entry "meta_a"`)
}

func TestKeyspaceObservabilityInvalid(t *testing.T) {
	tests := []struct {
		name    string
		content string
		err     string
	}{
		{
			name: "empty source",
			content: `
[[keyspace-observability.fields]]
source = ""
metric-label = "keyspace_meta_label_a"
`,
			err: "source cannot be empty",
		},
		{
			name: "empty output",
			content: `
[[keyspace-observability.fields]]
source = "meta_a"
`,
			err: "at least one output must be set",
		},
		{
			name: "invalid label",
			content: `
[[keyspace-observability.fields]]
source = "meta_a"
metric-label = "1_label"
`,
			err: `invalid metric-label "1_label"`,
		},
		{
			name: "duplicate label",
			content: `
[[keyspace-observability.fields]]
source = "meta_a"
metric-label = "keyspace_meta_label_a"

[[keyspace-observability.fields]]
source = "meta_b"
metric-label = "KEYSPACE_META_LABEL_A"
`,
			err: `duplicated metric-label "KEYSPACE_META_LABEL_A"`,
		},
		{
			name: "reserved label without prefix",
			content: `
[[keyspace-observability.fields]]
source = "meta_a"
metric-label = "KEYSPACE_ID"
`,
			err: `metric-label "KEYSPACE_ID" must start with "keyspace_meta_"`,
		},
		{
			name: "metric variable label without prefix",
			content: `
[[keyspace-observability.fields]]
source = "meta_a"
metric-label = "TYPE"
`,
			err: `metric-label "TYPE" must start with "keyspace_meta_"`,
		},
		{
			name: "api label without prefix",
			content: `
[[keyspace-observability.fields]]
source = "meta_a"
metric-label = "api"
`,
			err: `metric-label "api" must start with "keyspace_meta_"`,
		},
		{
			name: "service scope label without prefix",
			content: `
[[keyspace-observability.fields]]
source = "meta_a"
metric-label = "service_scope"
`,
			err: `metric-label "service_scope" must start with "keyspace_meta_"`,
		},
		{
			name: "task id label without prefix",
			content: `
[[keyspace-observability.fields]]
source = "meta_a"
metric-label = "task_id"
`,
			err: `metric-label "task_id" must start with "keyspace_meta_"`,
		},
		{
			name: "slow log field without prefix",
			content: `
	[[keyspace-observability.fields]]
	source = "meta_a"
	slow-log-field = "Digest"
	`,
			err: `slow-log-field "Digest" must start with "Keyspace_meta_"`,
		},
		{
			name: "slow log field with lowercase prefix",
			content: `
	[[keyspace-observability.fields]]
	source = "meta_a"
	slow-log-field = "keyspace_meta_slow"
	`,
			err: `slow-log-field "keyspace_meta_slow" must start with "Keyspace_meta_"`,
		},
		{
			name: "invalid slow log field",
			content: `
[[keyspace-observability.fields]]
source = "meta_a"
slow-log-field = "Bad Field"
`,
			err: `invalid slow-log-field "Bad Field"`,
		},
		{
			name: "duplicate slow log field",
			content: `
	[[keyspace-observability.fields]]
	source = "meta_a"
	slow-log-field = "Keyspace_meta_slow"

	[[keyspace-observability.fields]]
	source = "meta_b"
	slow-log-field = "Keyspace_meta_SLOW"
	`,
			err: `duplicated slow-log-field "Keyspace_meta_SLOW"`,
		},
		{
			name: "duplicate stmt log field",
			content: `
[[keyspace-observability.fields]]
source = "meta_a"
stmt-log-field = "stmt_meta"

[[keyspace-observability.fields]]
source = "meta_b"
stmt-log-field = "stmt_meta"
`,
			err: `duplicated stmt-log-field "stmt_meta"`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conf := NewConfig()
			_, err := toml.Decode(tt.content, conf)
			require.NoError(t, err)
			require.ErrorContains(t, conf.KeyspaceObservability.Valid(), tt.err)
		})
	}

	conf := NewConfig()
	_, err := toml.Decode(`
[[keyspace-observability.fields]]
source = "meta_a"
metric-label = "keyspace_meta_label_a"
`, conf)
	require.NoError(t, err)
	require.ErrorContains(t, conf.Valid(), "keyspace-observability.fields can only be configured when deploy-mode is starter")
}

func TestRemovedVariableCheck(t *testing.T) {
	configTest := []struct {
		options string
		err     error
	}{
		// Invalid is not removed = no error
		{`
		unrecognized-option-test = true
		`, nil},
		// The config file from TiDB 6.0
		{`# TiDB Configuration.
# TiDB server host.
host = "0.0.0.0"

# tidb server advertise IP.
advertise-address = ""

# TiDB server port.
port = 4000

# Registered store name, [tikv, mocktikv, unistore]
store = "unistore"

# TiDB storage path.
path = "/tmp/tidb"

# The socket file to use for connection.
socket = "/tmp/tidb-{Port}.sock"

# Schema lease duration, very dangerous to change only if you know what you do.
lease = "45s"

# When create table, split a separated region for it. It is recommended to
# turn off this option if there will be a large number of tables created.
split-table = true

# The limit of concurrent executed sessions.
token-limit = 1000

# The maximum memory available for a single SQL statement. Default: 1GB
mem-quota-query = 1073741824

# Specifies the temporary storage path for some operators when a single SQL statement exceeds the memory quota specified by mem-quota-query.
# <snip>
# tmp-storage-path = "/tmp/<os/user.Current().Uid>_tidb/MC4wLjAuMDo0MDAwLzAuMC4wLjA6MTAwODA=/tmp-storage"

# Specifies the maximum use of temporary storage (bytes) for all active queries when tidb_enable_tmp_storage_on_oom is enabled.
# If the tmp-storage-quota exceeds the capacity of the temporary storage directory, tidb-server would return an error and exit.
# The default value of tmp-storage-quota is under 0 which means tidb-server wouldn't check the capacity.
tmp-storage-quota = -1

# Specifies what operation TiDB performs when a single SQL statement exceeds the memory quota specified by mem-quota-query and cannot be spilled over to disk.
# Valid options: ["log", "cancel"]
oom-action = "cancel"

# Enable batch commit for the DMLs.
enable-batch-dml = false

# Set system variable 'lower_case_table_names'
lower-case-table-names = 2

# Make "kill query" behavior compatible with MySQL. It's not recommend to
# turn on this option when TiDB server is behind a proxy.
compatible-kill-query = false

# Make SIGTERM wait N seconds before starting the shutdown procedure. This is designed for when TiDB is behind a proxy/load balancer.
# The health check will fail immediately but the server will not start shutting down until the time has elapsed.
graceful-wait-before-shutdown = 0

# check mb4 value in utf8 is used to control whether to check the mb4 characters when the charset is utf8.
check-mb4-value-in-utf8 = true

# treat-old-version-utf8-as-utf8mb4 use for upgrade compatibility. Set to true will treat old version table/column UTF8 charset as UTF8MB4.
treat-old-version-utf8-as-utf8mb4 = true

# max-index-length is used to deal with compatibility issues from v3.0.7 and previous version upgrades. It can only be in [3072, 3072*4].
max-index-length = 3072

# index-limit is used to deal with compatibility issues. It can only be in [64, 64*8].
index-limit = 64

# enable-table-lock is used to control table lock feature. Default is false, indicate the table lock feature is disabled.
enable-table-lock = false

# delay-clean-table-lock is used to control the time (Milliseconds) of delay before unlock the table in the abnormal situation.
delay-clean-table-lock = 0

# Maximum number of the splitting region, which is used by the split region statement.
split-region-max-num = 1000

# alter-primary-key is used to control whether the primary keys are clustered.
# Note that this config is deprecated. Only valid when @@global.tidb_enable_clustered_index = 'int_only'.
# Default is false, only the integer primary keys are clustered.
# If it is true, all types of primary keys are nonclustered.
alter-primary-key = false

# server-version is used to change the version string of TiDB in the following scenarios:
# 1. the server version returned by builtin-function VERSION().
# 2. the server version filled in handshake packets of MySQL Connection Protocol, see https://dev.mysql.com/doc/internals/en/connection-phase-packets.html#packet-Protocol::Handshake for more details.
# if server-version = "", the default value(original TiDB version string) is used.
server-version = ""

# repair mode is used to repair the broken table meta in TiKV in extreme cases.
repair-mode = false

# Repair table list is used to list the tables in repair mode with the format like ["db.table",].
# In repair mode, repairing table which is not in repair list will get wrong database or wrong table error.
repair-table-list = []

# Whether new collations are enabled, as indicated by its name, this configuration entry take effect ONLY when a TiDB cluster bootstraps for the first time.
new_collations_enabled_on_first_bootstrap = true

# Don't register information of this TiDB to etcd, so this instance of TiDB won't appear in the services like dashboard.
# This option is useful when you want to embed TiDB into your service(i.e. use TiDB as a library).
# *If you want to start a TiDB service, NEVER enable this.*
skip-register-to-dashboard = false

# When enabled, usage data (for example, instance versions) will be reported to PingCAP periodically for user experience analytics.
# If this config is set to false on all TiDB servers, telemetry will be always disabled regardless of the value of the global variable tidb_enable_telemetry.
# See PingCAP privacy policy for details: https://pingcap.com/en/privacy-policy/
enable-telemetry = true

# deprecate-integer-display-length is used to be compatible with MySQL 8.0 in which the integer declared with display length will be returned with
# <snip>
deprecate-integer-display-length = true

# enable-enum-length-limit is used to deal with compatibility issues. When true, the enum/set element length is limited.
# According to MySQL 8.0 Refman:
# The maximum supported length of an individual SET element is M <= 255 and (M x w) <= 1020,
# where M is the element literal length and w is the number of bytes required for the maximum-length character in the character set.
# See https://dev.mysql.com/doc/refman/8.0/en/string-type-syntax.html for more details.
enable-enum-length-limit = true

[instance]
tidb_memory_usage_alarm_ratio = 0.7

# The maximum permitted number of simultaneous client connections. When the value is 0, the number of connections is unlimited.
max_connections = 0

# Run ddl worker on this tidb-server.
tidb_enable_ddl = true

[log]
# Log level: debug, info, warn, error, fatal.
level = "info"

# Log format, one of json or text.
format = "text"

# Enable automatic timestamps in log output, if not set, it will be defaulted to true.
# enable-timestamp = true

# Enable annotating logs with the full stack error message, if not set, it will be defaulted to false.
# enable-error-stack = false

# Whether to enable slow query log.
enable-slow-log = true

# Stores slow query log into separated files.
slow-query-file = "tidb-slow.log"

# Queries with execution time greater than this value will be logged. (Milliseconds)
slow-threshold = 300

# record-plan-in-slow-log is used to enable record query plan in slow log.
# 0 is disable. 1 is enable.
record-plan-in-slow-log = 1

# Queries with internal result greater than this value will be logged.
expensive-threshold = 10000

# Maximum query length recorded in log.
query-log-max-len = 4096

# File logging.
[log.file]
# Log file name.
filename = ""

# Max log file size in MB (upper limit to 4096MB).
max-size = 300

# Max log file keep days. No clean up by default.
max-days = 0

# Maximum number of old log files to retain. No clean up by default.
max-backups = 0

[security]
# Path of file that contains list of trusted SSL CAs for connection with mysql client.
ssl-ca = ""

# Path of file that contains X509 certificate in PEM format for connection with mysql client.
ssl-cert = ""

# Path of file that contains X509 key in PEM format for connection with mysql client.
ssl-key = ""

# Path of file that contains list of trusted SSL CAs for connection with cluster components.
cluster-ssl-ca = ""

# Path of file that contains X509 certificate in PEM format for connection with cluster components.
cluster-ssl-cert = ""

# Path of file that contains X509 key in PEM format for connection with cluster components.
cluster-ssl-key = ""

# Configurations of the encryption method to use for encrypting the spilled data files.
# Possible values are "plaintext", "aes128-ctr", if not set, it will be "plaintext" by default.
# "plaintext" means encryption is disabled.
spilled-file-encryption-method = "plaintext"

# Security Enhanced Mode (SEM) restricts the "SUPER" privilege and requires fine-grained privileges instead.
enable-sem = false

# Automatic creation of TLS certificates.
# Setting it to 'true' is recommended because it is safer and tie with the default configuration of MySQL.
# If this config is commented/missed, the value would be 'false' for the compatibility with TiDB versions that does not support it.
auto-tls = true

# Minium TLS version to use, e.g. "TLSv1.2"
tls-version = ""

# The RSA Key size for automatic generated RSA keys
rsa-key-size = 4096

[status]
# If enable status report HTTP service.
report-status = true

# TiDB status host.
status-host = "0.0.0.0"

## status-host is the HTTP address for reporting the internal status of a TiDB server, for example:
## API for prometheus: http://${status-host}:${status_port}/metrics
## API for pprof:      http://${status-host}:${status_port}/debug/pprof
# TiDB status port.
status-port = 10080

# Prometheus pushgateway address, leaves it empty will disable push to pushgateway.
metrics-addr = ""

# Prometheus client push interval in second, set \"0\" to disable push to pushgateway.
metrics-interval = 15

# Record statements qps by database name if it is enabled.
record-db-qps = false

# Record database name label if it is enabled.
record-db-label = false

[performance]
# Max CPUs to use, 0 use number of CPUs in the machine.
max-procs = 0

# Memory size quota for tidb server, 0 means unlimited
server-memory-quota = 0

# The alarm threshold when memory usage of the tidb-server exceeds. The valid value range is greater than or equal to 0
# and less than or equal to 1. The default value is 0.7.
# If this configuration is set to 0 or 1, it'll disable the alarm.
# <snip>
memory-usage-alarm-ratio = 0.7

# StmtCountLimit limits the max count of statement inside a transaction.
stmt-count-limit = 5000

# Set keep alive option for tcp connection.
tcp-keep-alive = true

# Whether support cartesian product.
cross-join = true

# Stats lease duration, which influences the time of analyze and stats load.
stats-lease = "3s"

# Run auto analyze worker on this tidb-server.
run-auto-analyze = true

# Probability to use the query feedback to update stats, 0.0 or 1.0 for always false/true.
feedback-probability = 0.0

# The max number of query feedback that cache in memory.
query-feedback-limit = 512

# Pseudo stats will be used if the ratio between the modify count and
# row count in statistics of a table is greater than it.
pseudo-estimate-ratio = 0.8

# Force the priority of all statements in a specified priority.
# The value could be "NO_PRIORITY", "LOW_PRIORITY", "HIGH_PRIORITY" or "DELAYED".
force-priority = "NO_PRIORITY"

# Bind info lease duration, which influences the duration of loading bind info and handling invalid bind.
bind-info-lease = "3s"

# Whether support pushing down aggregation with distinct to cop task
distinct-agg-push-down = false

# The limitation of the size in byte for the entries in one transaction.
# If using TiKV as the storage, the entry represents a key/value pair.
# NOTE: If binlog is enabled with Kafka (e.g. arbiter cluster),
# this value should be less than 1073741824(1G) because this is the maximum size that can be handled by Kafka.
# If binlog is disabled or binlog is enabled without Kafka, this value should be less than 1099511627776(1T).
txn-total-size-limit = 104857600

# The limitation of the size in byte for each entry in one transaction.
# NOTE: Increasing this limit may cause performance problems.
txn-entry-size-limit = 6291456

# The max number of running concurrency two phase committer request for an SQL.
committer-concurrency = 128

# max lifetime of transaction ttl manager.
max-txn-ttl = 3600000

# The Go GC trigger factor, you can get more information about it at https://golang.org/pkg/runtime.
# If you encounter OOM when executing large query, you can decrease this value to trigger GC earlier.
# If you find the CPU used by GC is too high or GC is too frequent and impact your business you can increase this value.
gogc = 100

[proxy-protocol]
# PROXY protocol acceptable client networks.
# Empty string means disable PROXY protocol, * means all networks.
networks = ""

# PROXY protocol header read timeout, unit is second
header-timeout = 5

[prepared-plan-cache]
enabled = false
capacity = 1000
memory-guard-ratio = 0.1

[opentracing]
# Enable opentracing.
enable = false

# Whether to enable the rpc metrics.
rpc-metrics = false

[opentracing.sampler]
# Type specifies the type of the sampler: const, probabilistic, rateLimiting, or remote
type = "const"

# Param is a value passed to the sampler.
# Valid values for Param field are:
# - for "const" sampler, 0 or 1 for always false/true respectively
# - for "probabilistic" sampler, a probability between 0 and 1
# - for "rateLimiting" sampler, the number of spans per second
# - for "remote" sampler, param is the same as for "probabilistic"
# and indicates the initial sampling rate before the actual one
# is received from the mothership
param = 1.0

# SamplingServerURL is the address of jaeger-agent's HTTP sampling server
sampling-server-url = ""

# MaxOperations is the maximum number of operations that the sampler
# will keep track of. If an operation is not tracked, a default probabilistic
# sampler will be used rather than the per operation specific sampler.
max-operations = 0

# SamplingRefreshInterval controls how often the remotely controlled sampler will poll
# jaeger-agent for the appropriate sampling strategy.
sampling-refresh-interval = 0

[opentracing.reporter]
# QueueSize controls how many spans the reporter can keep in memory before it starts dropping
# new spans. The queue is continuously drained by a background go-routine, as fast as spans
# can be sent out of process.
queue-size = 0

# BufferFlushInterval controls how often the buffer is force-flushed, even if it's not full.
# It is generally not useful, as it only matters for very low traffic services.
buffer-flush-interval = 0

# LogSpans, when true, enables LoggingReporter that runs in parallel with the main reporter
# and logs all submitted spans. Main Configuration.Logger must be initialized in the code
# for this option to have any effect.
log-spans = false

#  LocalAgentHostPort instructs reporter to send spans to jaeger-agent at this address
local-agent-host-port = ""

[pd-client]
# Max time which PD client will wait for the PD server in seconds.
pd-server-timeout = 3

[tikv-client]
# Max gRPC connections that will be established with each tikv-server.
grpc-connection-count = 4

# After a duration of this time in seconds if the client doesn't see any activity it pings
# the server to see if the transport is still alive.
grpc-keepalive-time = 10

# After having pinged for keepalive check, the client waits for a duration of Timeout in seconds
# and if no activity is seen even after that the connection is closed.
grpc-keepalive-timeout = 3

# The compression type for gRPC channel: none or gzip.
grpc-compression-type = "none"

# Max time for commit command, must be twice bigger than raft election timeout.
commit-timeout = "41s"

# Max batch size in gRPC.
max-batch-size = 128
# Overload threshold of TiKV.
overload-threshold = 200
# Max batch wait time in nanosecond to avoid waiting too long. 0 means disable this feature.
max-batch-wait-time = 0
# Batch wait size, to avoid waiting too long.
batch-wait-size = 8

# Enable chunk encoded data for coprocessor requests.
enable-chunk-rpc = true

# If a Region has not been accessed for more than the given duration (in seconds), it
# will be reloaded from the PD.
region-cache-ttl = 600

# store-limit is used to restrain TiDB from sending request to some stores which is up to the limit.
# If a store has been up to the limit, it will return error for the successive request in same store.
# default 0 means shutting off store limit.
store-limit = 0

# store-liveness-timeout is used to control timeout for store liveness after sending request failed.
store-liveness-timeout = "1s"

# ttl-refreshed-txn-size decides whether a transaction should update its lock TTL.
# If the size(in byte) of a transaction is large than ttl-refreshed-txn-size, it update the lock TTL during the 2PC.
ttl-refreshed-txn-size = 33554432

# If the number of keys that one prewrite request of one region involves exceed this threshold, it will use ResolveLock instead of ResolveLockLite.
resolve-lock-lite-threshold = 16

[tikv-client.copr-cache]
# The capacity in MB of the cache. Zero means disable coprocessor cache.
capacity-mb = 1000.0

# If IgnoreError is true, when writing binlog meets error, TiDB would stop writing binlog,
# but still provide service.
ignore-error = false

# use socket file to write binlog, for compatible with kafka version tidb-binlog.
binlog-socket = ""

[pessimistic-txn]
# max retry count for a statement in a pessimistic transaction.
max-retry-count = 256

# The max count of deadlock events that will be recorded in the information_schema.deadlocks table.
deadlock-history-capacity = 10

# Whether retryable deadlocks (in-statement deadlocks) are collected to the information_schema.deadlocks table.
deadlock-history-collect-retryable = false

# If true it means the auto-commit transactions will be in pessimistic mode.
pessimistic-auto-commit = false

# experimental section controls the features that are still experimental: their semantics,
# interfaces are subject to change, using these features in the production environment is not recommended.
[experimental]
# enable creating expression index.
allow-expression-index = false

# server level isolation read by engines and labels
[isolation-read]
# engines means allow the tidb server read data from which types of engines. options: "tikv", "tiflash", "tidb".
engines = ["tikv", "tiflash", "tidb"]
		`, errors.New("The following configuration options are no longer supported in this version of TiDB. Check the release notes for more information: check-mb4-value-in-utf8, enable-batch-dml, instance.tidb_memory_usage_alarm_ratio, log.enable-slow-log, log.expensive-threshold, log.query-log-max-len, log.record-plan-in-slow-log, log.slow-threshold, lower-case-table-names, mem-quota-query, oom-action, performance.committer-concurrency, performance.feedback-probability, performance.force-priority, performance.memory-usage-alarm-ratio, performance.query-feedback-limit, performance.run-auto-analyze, prepared-plan-cache.capacity, prepared-plan-cache.enabled, prepared-plan-cache.memory-guard-ratio")},
	}

	for _, test := range configTest {
		conf := new(Config)
		storeDir := t.TempDir()
		configFile := filepath.Join(storeDir, "config.toml")
		f, err := os.Create(configFile)
		require.NoError(t, err)
		// Write the sample config file
		_, err = f.WriteString(test.options)
		require.NoError(t, err)
		require.NoError(t, f.Sync())
		// Check the error matches our expectations.
		err = conf.RemovedVariableCheck(configFile)
		if test.err != nil {
			require.Equal(t, test.err.Error(), err.Error())
		} else {
			require.NoError(t, err)
		}
		// Delete the file so we can start again
		require.NoError(t, os.Remove(configFile))
	}
	// Make sure the current config file has no removed items
	// since this is a bad user experience.
	conf := new(Config)
	configFile := "config.toml.example"
	err := conf.RemovedVariableCheck(configFile)
	require.NoError(t, err)
}

func TestEnableStorageClassConfig(t *testing.T) {
	require.False(t, NewConfig().EnableStorageClass)
	for _, tt := range []struct {
		name    string
		content string
		initial bool
		want    bool
	}{
		{name: "missing"},
		{name: "enabled", content: "enable-storage-class = true", want: true},
		{name: "disabled", content: "enable-storage-class = false", initial: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			configFile := filepath.Join(t.TempDir(), "config.toml")
			require.NoError(t, os.WriteFile(configFile, []byte(tt.content), 0600))
			conf := NewConfig()
			conf.EnableStorageClass = tt.initial
			require.NoError(t, conf.Load(configFile))
			require.Equal(t, tt.want, conf.EnableStorageClass)

			data, err := json.Marshal(conf)
			require.NoError(t, err)
			var settings map[string]any
			require.NoError(t, json.Unmarshal(data, &settings))
			require.Equal(t, tt.want, settings["enable-storage-class"])
		})
	}
}

func TestDisableGCConfig(t *testing.T) {
	require.False(t, NewConfig().DisableGC)
	for _, tt := range []struct {
		name    string
		content string
		initial bool
		want    bool
	}{
		{name: "missing"},
		{name: "enabled", content: "disable-gc = true", want: true},
		{name: "disabled", content: "disable-gc = false", initial: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			configFile := filepath.Join(t.TempDir(), "config.toml")
			require.NoError(t, os.WriteFile(configFile, []byte(tt.content), 0600))
			conf := NewConfig()
			conf.DisableGC = tt.initial
			require.NoError(t, conf.Load(configFile))
			require.Equal(t, tt.want, conf.DisableGC)

			data, err := json.Marshal(conf)
			require.NoError(t, err)
			var settings map[string]any
			require.NoError(t, json.Unmarshal(data, &settings))
			require.Equal(t, tt.want, settings["disable-gc"])
		})
	}
}

func TestConfig(t *testing.T) {
	t.Run("RU formula defaults and config file", func(t *testing.T) {
		conf := NewConfig()
		require.Equal(t, RUFormula{TotalRU: "0", TiDBRU: "0", TiKVRU: "0", TiFlashRU: "0"}, conf.RUV2.RUFormula)
		_, err := toml.Decode(`[ru-v2.ru_formula]
total_ru = "cpuwork * 1.5 + scanbyte * 0.15"
tidb_ru = "cpuwork * 2"
tikv_ru = "scanbyte * 3"
tiflash_ru = "cpuwork * 10"
`, conf)
		require.NoError(t, err)
		require.Equal(t, RUFormula{
			TotalRU: "cpuwork * 1.5 + scanbyte * 0.15", TiDBRU: "cpuwork * 2",
			TiKVRU: "scanbyte * 3", TiFlashRU: "cpuwork * 10",
		}, conf.RUV2.RUFormula)
		data, err := json.Marshal(conf)
		require.NoError(t, err)
		require.NotContains(t, string(data), "ru_formula")
		require.NotContains(t, string(data), "cpuwork * 1.5")

		partial := NewConfig()
		_, err = toml.Decode("[ru-v2.ru_formula]\ntidb_ru = \"cpuwork\"\n", partial)
		require.NoError(t, err)
		require.Equal(t, RUFormula{TotalRU: "0", TiDBRU: "cpuwork", TiKVRU: "0", TiFlashRU: "0"}, partial.RUV2.RUFormula)
	})

	t.Run("cross AZ weight is not configurable", func(t *testing.T) {
		conf := NewConfig()
		_, err := toml.Decode("[ru-v2.stmt-weights]\nCrossAZNetByte = 2\ncross-az-net-byte = 2\n", conf)
		require.NoError(t, err)
		require.Zero(t, conf.RUV2.StmtWeights.CrossAZNetByte)
		require.NoError(t, json.Unmarshal([]byte(`{"ru-v2":{"stmt-weights":{"CrossAZNetByte":2,"cross-az-net-byte":2}}}`), conf))
		require.Zero(t, conf.RUV2.StmtWeights.CrossAZNetByte)
		conf.RUV2.StmtWeights.CrossAZNetByte = 2
		data, err := json.Marshal(conf.RUV2.StmtWeights)
		require.NoError(t, err)
		require.NotContains(t, string(data), "CrossAZ")
		require.NotContains(t, string(data), "cross-az")
		var encoded bytes.Buffer
		require.NoError(t, toml.NewEncoder(&encoded).Encode(conf.RUV2.StmtWeights))
		require.NotContains(t, encoded.String(), "CrossAZ")
		require.NotContains(t, encoded.String(), "cross-az")
	})

	t.Run("RU v2 statement weights", func(t *testing.T) {
		field, ok := reflect.TypeOf(RUV2Config{}).FieldByName("StmtWeights")
		require.True(t, ok)
		require.True(t, field.Anonymous)
		require.Equal(t, reflect.TypeOf(ruv2.StmtWeights{}), field.Type)
		require.Equal(t, "stmt-weights", field.Tag.Get("toml"))
		require.Equal(t, "stmt-weights", field.Tag.Get("json"))

		require.Equal(t, ruv2.DefaultWeights(), NewConfig().RUV2.StmtWeights)

		want := ruv2.StmtWeights{
			CPUWork: 2, ScanByte: 3, NetByte: 5, FrontendCompileByte: 7,
			HashStateRow: 11, JoinOutputRow: 13, WriteStatement: 17,
			OperatorNum: 19, WriteKey: 23, WriteByte: 29,
		}
		conf := NewConfig()
		meta, err := toml.Decode(`
[ru-v2.stmt-weights]
cpu-work = 2
scan-byte = 3
net-byte = 5
frontend-compile-byte = 7
hash-state-row = 11
join-output-row = 13
write-statement = 17
operator-num = 19
write-key = 23
write-byte = 29
`, conf)
		require.NoError(t, err)
		require.Empty(t, meta.Undecoded())
		require.Equal(t, want, conf.RUV2.StmtWeights)

		conf = NewConfig()
		require.NoError(t, json.Unmarshal([]byte(`{
			"ru-v2": {
				"stmt-weights": {
					"cpu-work": 2,
					"scan-byte": 3,
					"net-byte": 5,
					"frontend-compile-byte": 7,
					"hash-state-row": 11,
					"join-output-row": 13,
					"write-statement": 17,
					"operator-num": 19,
					"write-key": 23,
					"write-byte": 29
				}
			}
		}`), conf))
		require.Equal(t, want, conf.RUV2.StmtWeights)

		conf.RUV2.StmtWeights.CPUWork = -1
		require.EqualError(t, conf.Valid(), "ru-v2.stmt-weights.cpu-work must be finite and non-negative, got -1")
	})

	t.Run("RU report mode", func(t *testing.T) {
		require.Equal(t, RUReportModeResult, NewConfig().RUV2.ReportMode)
		for _, mode := range []string{RUReportModeResult, RUReportModeFull} {
			conf := NewConfig()
			path := filepath.Join(t.TempDir(), "ru.toml")
			require.NoError(t, os.WriteFile(path, []byte("[ru-v2]\nreport-mode = \""+mode+"\"\n"), 0600))
			require.NoError(t, conf.Load(path))
			require.NoError(t, conf.Valid())
			require.Equal(t, mode, conf.RUV2.ReportMode)
		}
		for _, mode := range []string{"", "FULL", "invalid"} {
			conf := NewConfig()
			conf.RUV2.ReportMode = mode
			require.ErrorContains(t, conf.Valid(), "invalid ru-v2.report-mode")
		}
	})
	t.Run("DDL RU weights", func(t *testing.T) {
		conf := NewConfig()
		require.Equal(t, float64(1), conf.RUV2.DDLWeights.TxnKVBytes)
		require.Equal(t, float64(1), conf.RUV2.DDLWeights.IngestKVBytes)

		path := filepath.Join(t.TempDir(), "ru.toml")
		require.NoError(t, os.WriteFile(path, []byte(`[ru-v2.ddl-weights]
txn-kv-bytes = 2
ingest-kv-bytes = 3
`), 0600))
		require.NoError(t, conf.Load(path))
		require.NoError(t, conf.Valid())
		require.Equal(t, float64(2), conf.RUV2.DDLWeights.TxnKVBytes)
		require.Equal(t, float64(3), conf.RUV2.DDLWeights.IngestKVBytes)

		encoded, err := json.Marshal(conf.RUV2.DDLWeights)
		require.NoError(t, err)
		require.JSONEq(t, `{"txn-kv-bytes":2,"ingest-kv-bytes":3}`, string(encoded))

		for _, invalid := range []float64{-1, math.NaN(), math.Inf(1)} {
			conf := NewConfig()
			conf.RUV2.DDLWeights.TxnKVBytes = invalid
			require.ErrorContains(t, conf.Valid(), "ru-v2.ddl-weights.txn-kv-bytes")

			conf = NewConfig()
			conf.RUV2.DDLWeights.IngestKVBytes = invalid
			require.ErrorContains(t, conf.Valid(), "ru-v2.ddl-weights.ingest-kv-bytes")
		}
	})
	require.Equal(t, 15, NewConfig().GracefulCloseConnectionsTimeout)
	conf := NewConfig()
	conf.GracefulCloseConnectionsTimeout = 0
	require.NoError(t, conf.Valid())
	conf.GracefulCloseConnectionsTimeout = -1
	require.ErrorContains(t, conf.Valid(), "graceful-close-connections-timeout")

	conf = new(Config)
	conf.TempStoragePath = tempStorageDirName
	conf.Performance.TxnTotalSizeLimit = 1000
	conf.TiKVClient.CommitTimeout = "10s"
	conf.TiKVClient.RegionCacheTTL = 600
	conf.Instance.EnableSlowLog.Store(logutil.DefaultTiDBEnableSlowLog)
	storeDir := t.TempDir()
	configFile := filepath.Join(storeDir, "config.toml")
	hostedEmbeddingErr := "hosted-embedding can only be configured for starter deploy mode"

	require.NoError(t, os.WriteFile(configFile, []byte(`[hosted-embedding]`), 0644))
	conf = NewConfig()
	require.ErrorContains(t, conf.Load(configFile), hostedEmbeddingErr)

	conf = NewConfig()
	conf.HostedEmbedding.Enabled = true
	require.ErrorContains(t, conf.Valid(), hostedEmbeddingErr)

	conf = NewConfig()
	conf.HostedEmbedding.APIEndpoint = "https://example.com/v1"
	require.ErrorContains(t, conf.Valid(), hostedEmbeddingErr)

	if kerneltype.IsNextGen() {
		conf = NewConfig()
		conf.DeployMode = deploymode.Starter
		conf.HostedEmbedding.Enabled = true
		require.NoError(t, conf.Valid())
	}
	f, err := os.Create(configFile)
	require.NoError(t, err)
	defer func(configFile string) {
		require.NoError(t, os.Remove(configFile))
	}(configFile)

	// Make sure the server refuses to start if there's an unrecognized configuration option
	_, err = f.WriteString(`
unrecognized-option-test = true
`)
	require.NoError(t, err)
	require.NoError(t, f.Sync())

	err = conf.Load(configFile)
	require.Error(t, err)
	match, err := regexp.Match("(?:.|\n)*invalid configuration option(?:.|\n)*", []byte(err.Error()))
	require.NoError(t, err)
	require.True(t, match)
	require.Equal(t, uint32(0), conf.Instance.MaxConnections)

	err = f.Truncate(0)
	require.NoError(t, err)
	_, err = f.Seek(0, 0)
	require.NoError(t, err)

	_, err = f.WriteString(`
token-limit = 0
enable-table-lock = true
alter-primary-key = true
delay-clean-table-lock = 5
split-region-max-num=10000
server-version = "test_version"
repair-mode = true
max-index-length = 3080
index-limit = 70
table-column-count-limit = 4000
graceful-close-connections-timeout = 120
skip-register-to-dashboard = true
deprecate-integer-display-length = true
enable-enum-length-limit = false
stores-refresh-interval = 30
enable-forwarding = true
enable-global-kill = true
tidb-max-reuse-chunk = 10
tidb-max-reuse-column = 20
tidb-enable-exit-check = false
[performance]
txn-total-size-limit=2000
tcp-no-delay = false
enable-load-fmsketch = true
plan-replayer-dump-worker-concurrency = 1
skip-init-stats = false
lite-init-stats = true
force-init-stats = false
[tikv-client]
commit-timeout="41s"
max-batch-size=128
region-cache-ttl=6000
store-limit=0
ttl-refreshed-txn-size=8192
resolve-lock-lite-threshold = 16
copr-req-timeout = "120s"
grpc-keepalive-timeout = 0.2
[tikv-client.async-commit]
keys-limit=123
total-key-size-limit=1024
[experimental]
allow-expression-index = true
allow-enable-foreign-key-check-in-shared-lock = true
[isolation-read]
engines = ["tiflash"]
[labels]
foo= "bar"
group= "abc"
zone= "dc-1"
[security]
spilled-file-encryption-method = "plaintext"
[pessimistic-txn]
deadlock-history-capacity = 123
deadlock-history-collect-retryable = true
pessimistic-auto-commit = true
[top-sql]
receiver-address = "127.0.0.1:10100"
[status]
grpc-keepalive-time = 20
grpc-keepalive-timeout = 10
grpc-concurrent-streams = 2048
grpc-initial-window-size = 10240
grpc-max-send-msg-size = 40960
[instance]
max_connections = 200
`)

	require.NoError(t, err)
	require.NoError(t, f.Sync())

	require.NoError(t, conf.Load(configFile))

	// Test that the value will be overwritten by the config file.
	require.Equal(t, uint64(2000), conf.Performance.TxnTotalSizeLimit)
	require.True(t, conf.AlterPrimaryKey)
	require.False(t, conf.Performance.TCPNoDelay)

	require.Equal(t, "41s", conf.TiKVClient.CommitTimeout)
	require.Equal(t, uint(123), conf.TiKVClient.AsyncCommit.KeysLimit)
	require.Equal(t, uint64(1024), conf.TiKVClient.AsyncCommit.TotalKeySizeLimit)
	require.Equal(t, uint(128), conf.TiKVClient.MaxBatchSize)
	require.Equal(t, uint(6000), conf.TiKVClient.RegionCacheTTL)
	require.Equal(t, int64(0), conf.TiKVClient.StoreLimit)
	require.Equal(t, int64(8192), conf.TiKVClient.TTLRefreshedTxnSize)
	require.Equal(t, time.Millisecond*200, conf.TiKVClient.GetGrpcKeepAliveTimeout())
	require.Equal(t, uint(1000), conf.TokenLimit)
	require.True(t, conf.EnableTableLock)
	require.Equal(t, uint64(5), conf.DelayCleanTableLock)
	require.Equal(t, uint64(10000), conf.SplitRegionMaxNum)
	require.True(t, conf.RepairMode)
	require.Equal(t, uint64(16), conf.TiKVClient.ResolveLockLiteThreshold)
	require.Equal(t, 120*time.Second, conf.TiKVClient.CoprReqTimeout)
	require.Equal(t, uint32(200), conf.Instance.MaxConnections)
	require.Equal(t, uint32(10), conf.TiDBMaxReuseChunk)
	require.Equal(t, uint32(20), conf.TiDBMaxReuseColumn)
	require.Equal(t, []string{"tiflash"}, conf.IsolationRead.Engines)
	require.Equal(t, 3080, conf.MaxIndexLength)
	require.Equal(t, 70, conf.IndexLimit)
	require.Equal(t, uint32(4000), conf.TableColumnCountLimit)
	require.Equal(t, 120, conf.GracefulCloseConnectionsTimeout)
	require.True(t, conf.SkipRegisterToDashboard)
	require.Equal(t, 3, len(conf.Labels))
	require.Equal(t, "bar", conf.Labels["foo"])
	require.Equal(t, "abc", conf.Labels["group"])
	require.Equal(t, "dc-1", conf.Labels["zone"])
	require.Equal(t, SpilledFileEncryptionMethodPlaintext, conf.Security.SpilledFileEncryptionMethod)
	require.True(t, conf.DeprecateIntegerDisplayWidth)
	require.False(t, conf.EnableEnumLengthLimit)
	require.True(t, conf.EnableForwarding)
	require.Equal(t, uint64(30), conf.StoresRefreshInterval)
	require.Equal(t, uint(123), conf.PessimisticTxn.DeadlockHistoryCapacity)
	require.True(t, conf.PessimisticTxn.DeadlockHistoryCollectRetryable)
	require.True(t, conf.PessimisticTxn.PessimisticAutoCommit.Load())
	require.Equal(t, "127.0.0.1:10100", conf.TopSQL.ReceiverAddress)
	require.True(t, conf.Experimental.AllowsExpressionIndex)
	require.True(t, conf.Experimental.AllowEnableForeignKeyCheckInSharedLock)
	require.Equal(t, uint(20), conf.Status.GRPCKeepAliveTime)
	require.Equal(t, uint(10), conf.Status.GRPCKeepAliveTimeout)
	require.Equal(t, uint(2048), conf.Status.GRPCConcurrentStreams)
	require.Equal(t, 10240, conf.Status.GRPCInitialWindowSize)
	require.Equal(t, 40960, conf.Status.GRPCMaxSendMsgSize)
	require.True(t, conf.Performance.EnableLoadFMSketch)
	require.False(t, conf.Performance.SkipInitStats)
	require.True(t, conf.Performance.LiteInitStats)
	require.False(t, conf.Performance.ForceInitStats)

	err = f.Truncate(0)
	require.NoError(t, err)
	_, err = f.Seek(0, 0)
	require.NoError(t, err)
	require.NoError(t, f.Sync())
	_, err = f.WriteString(`
[log.file]
log-rotate = true
[performance]
mem-profile-interval="1m"
[stmt-summary]
enable=false
enable-internal-query=true
max-stmt-count=1000
max-sql-length=1024
refresh-interval=100
history-size=100`)
	require.NoError(t, err)
	err = conf.Load(configFile)
	tmp := err.(*ErrConfigValidationFailed)
	require.True(t, isAllRemovedConfigItems(tmp.UndecodedItems), fmt.Sprintf("some config items were not in the removed list: %#v", tmp.UndecodedItems))

	// Test telemetry config default value and whether it will be overwritten.
	conf = NewConfig()
	err = f.Truncate(0)
	require.NoError(t, err)
	_, err = f.Seek(0, 0)
	require.NoError(t, err)
	require.NoError(t, f.Sync())
	require.NoError(t, conf.Load(configFile))
	require.False(t, conf.EnableTelemetry)

	_, err = f.WriteString(`
enable-table-lock = true
`)
	require.NoError(t, err)
	require.NoError(t, f.Sync())
	require.NoError(t, conf.Load(configFile))
	require.False(t, conf.EnableTelemetry)

	_, err = f.WriteString(`
enable-telemetry = true
`)
	require.NoError(t, err)
	require.NoError(t, f.Sync())
	require.NoError(t, conf.Load(configFile))
	require.True(t, conf.EnableTelemetry)

	_, err = f.WriteString(`
[security]
spilled-file-encryption-method = "aes128-ctr"
`)
	require.NoError(t, err)
	require.NoError(t, f.Sync())
	require.NoError(t, conf.Load(configFile))
	require.Equal(t, SpilledFileEncryptionMethodAES128CTR, conf.Security.SpilledFileEncryptionMethod)

	require.NoError(t, f.Sync())
	require.NoError(t, conf.Load(configFile))

	conf = NewConfig()
	require.Equal(t, time.Second*3, conf.TiKVClient.GetGrpcKeepAliveTimeout())
	err = f.Truncate(0)
	require.NoError(t, err)
	_, err = f.Seek(0, 0)
	require.NoError(t, err)
	_, err = f.WriteString(`
[tikv-client]
grpc-keepalive-timeout = 3
`)
	require.NoError(t, err)
	require.NoError(t, f.Sync())
	require.NoError(t, conf.Load(configFile))
	require.Equal(t, time.Second*3, conf.TiKVClient.GetGrpcKeepAliveTimeout())

	err = f.Truncate(0)
	require.NoError(t, err)
	_, err = f.Seek(0, 0)
	require.NoError(t, err)
	_, err = f.WriteString(`
[tikv-client]
grpc-keepalive-timeout = 0.01
`)
	require.NoError(t, err)
	require.NoError(t, f.Sync())
	require.NoError(t, conf.Load(configFile))
	require.NotNil(t, conf.Valid())
	require.Equal(t, "grpc-keepalive-timeout should be at least 0.05, but got 0.010000", conf.Valid().Error())

	configFile = "config.toml.example"
	if kerneltype.IsNextGen() {
		configFile = "config.toml.nextgen.example"
	}
	require.NoError(t, conf.Load(configFile))

	require.Equal(t, RUReportModeResult, conf.RUV2.ReportMode)

	// Make sure the example config is the same as default config except `auto_tls`.
	conf.Security.AutoTLS = false
	if kerneltype.IsNextGen() {
		conf.PessimisticTxn.PessimisticAutoCommit.Store(true)
	}
	require.Equal(t, GetGlobalConfig(), conf)

	// Test for log config.
	require.Equal(t, logutil.NewLogConfig("info", "text", "tidb-slow.log", "", conf.Log.File, false,
		func(config *zaplog.Config) { config.DisableErrorVerbose = conf.Log.getDisableErrorStack() },
		func(config *zaplog.Config) { config.TimeoutAction = conf.Log.TimeoutAction },
	), conf.Log.ToLogConfig())

	// Test for tracing config.
	tracingConf := &tracing.Configuration{
		Disabled: true,
		Reporter: &tracing.ReporterConfig{},
		Sampler:  &tracing.SamplerConfig{Type: "const", Param: 1.0},
	}
	require.Equal(t, conf.OpenTracing.ToTracingConfig(), tracingConf)

	// Test for TLS config.
	certFile := "cert.pem"
	f, err = os.Create(certFile)
	require.NoError(t, err)
	_, err = f.WriteString(`-----BEGIN CERTIFICATE-----
MIIC+jCCAeKgAwIBAgIRALsvlisKJzXtiwKcv7toreswDQYJKoZIhvcNAQELBQAw
EjEQMA4GA1UEChMHQWNtZSBDbzAeFw0xOTAzMTMwNzExNDhaFw0yMDAzMTIwNzEx
NDhaMBIxEDAOBgNVBAoTB0FjbWUgQ28wggEiMA0GCSqGSIb3DQEBAQUAA4IBDwAw
ggEKAoIBAQDECyY5cZ4SccQdk4XCgENwOLsE92uZvutBcYHk8ndIpxuxQnmS/2af
JxWlduKgauuLlwRYrzwvmUQumzB0LIJIwZN37KMeepTv+cf1Iv0U1Tw2PyXa7jD1
VxccI7lHxqObYrnLdZ1AOG2SyWoJp/g6jZqbdGnYAbBxbZXYv9FyA6h0FksDysEP
62zu5YwtRcmhob7L5Wezq0/eV/2U1WdbGGWMCUs2LKQav4TP7Kaopk+MAl9UpSoc
arl+NGxs39TsvrxQvT7k/W6g7mo0rOc5PEc6Zho2+E8JjnEYCdGKmMW/Bea6V1yc
ShMe79lwN7ISCw3e7GZhZGM2XFTjvhH/AgMBAAGjSzBJMA4GA1UdDwEB/wQEAwIF
oDATBgNVHSUEDDAKBggrBgEFBQcDATAMBgNVHRMBAf8EAjAAMBQGA1UdEQQNMAuC
CWxvY2FsaG9zdDANBgkqhkiG9w0BAQsFAAOCAQEAK+pS76DxAbQBdbpyqt0Xi1QY
SnWxFEFepP3pHC28oy8fzHiys9fwMvJwgMgLcwyB9GUhMZ/xsO2ehutWbzYCCRmV
4einEx9Ipr26i2txzZPphqXNkV+ZhPeQK54fWrzAkRq4qKNyoYfvhldZ+uTuKNiS
If0KbvbS6qDfimA+m0m6n5yDzc5tPl+kgKyeivSyqeG7T9m40gvCLAMgI7iTFhIZ
BvUPi88z3wGa8rmhn9dOvkwauLFU5i5dqoz6m9HXmaEKzAAigGzgU8vPDt/Dxxgu
c933WW1E0hCtvuGxWFIFtoJMQoyH0Pl4ACmY/6CokCCZKDInrPdhhf3MGRjkkw==
-----END CERTIFICATE-----
`)
	require.NoError(t, err)
	require.NoError(t, f.Close())

	keyFile := "key.pem"
	f, err = os.Create(keyFile)
	require.NoError(t, err)
	_, err = f.WriteString(`-----BEGIN RSA PRIVATE KEY-----
MIIEowIBAAKCAQEAxAsmOXGeEnHEHZOFwoBDcDi7BPdrmb7rQXGB5PJ3SKcbsUJ5
kv9mnycVpXbioGrri5cEWK88L5lELpswdCyCSMGTd+yjHnqU7/nH9SL9FNU8Nj8l
2u4w9VcXHCO5R8ajm2K5y3WdQDhtkslqCaf4Oo2am3Rp2AGwcW2V2L/RcgOodBZL
A8rBD+ts7uWMLUXJoaG+y+Vns6tP3lf9lNVnWxhljAlLNiykGr+Ez+ymqKZPjAJf
VKUqHGq5fjRsbN/U7L68UL0+5P1uoO5qNKznOTxHOmYaNvhPCY5xGAnRipjFvwXm
uldcnEoTHu/ZcDeyEgsN3uxmYWRjNlxU474R/wIDAQABAoIBAGyZAIOxvK7a9pir
r90e0DzKME9//8sbR5bpGduJtSo558051b7oXCCttgAC62eR0wlwjqfR6rUzYeGv
dhfk0AcdtGMqYvHvVbHZ3DqfNzLjLIegU4gDintd0x9zap+oGdlpxyI99O4uVASM
LoFK2ucUqiCTTE6sIOG0ot1+5LcS9xlygmmBfl8Q+6dG1D+vtPlU4J1kQ1MZV/JI
01Mbea4iiUKD9qrbxfsMiu52u/J3MMoWJHsvAA/LpOp2Ua6pUECluZECslxYSnJJ
IyjeGYxAIfXj81bqBk3RpemlX7YAxMbn6noZPQ6KUzS4IT2clrG10boCBdUNK1pN
WjVOEoECgYEA0/aP1wvrC3sZtHmURHv1El0vmaZocmH3sdwUfrW5cMqqhOosax6d
5iKAJQ1cAL6ZivIB4WJ3X8mlfMOaHPOQxqdudPui0sMHQehT2NBl/gwX9wXMwxXl
t+ebqK5DSSbVuJQS45sSdYPQvrMVDB/owHHjfdeOk1EwmqxHv1r338UCgYEA7MXk
IIF+LETxkw4QqbEPzwJ8kVRjkU3jmlEClOatTe+RQJxanErgMiGi9NZMM+Vm5GjC
5kzAuNgMDuD/NAWyzPzWd+mbeG/2IHYf44OiK1TmnFHkTc0JW7s4tUQgDMQccheR
EgA3UDGU9aevUoUDUhpeXxBdtnf66qw0e1cSovMCgYBLJdg7UsNjT6J+ZLhXS2dI
unb8z42qN+d8TF2LytvTDFdGRku3MqSiicrK2CCtNuXy5/gYszNFZ5VfVW3XI9dJ
RuUXXnuMo454JGlNrhzq49i/QHQnGiVWfSunsxix363YAc9smHcD6NbiNVWZ9dos
GHSiEgE/Y4KK49eQFS1aTQKBgQC+xzznTC+j7/FOcjjO4hJA1FoWp46Kl93ai4eu
/qeJcozxKIqCAHrhKeUprjo8Xo0nYZoZAqMOzVX57yTyf9zv+pG8kQhqZJxGz6cm
JPxYOdKPBhUU8y6lMReiRsAkSSg6be7AOFhZT3oc7f4AWZixYPnFU2SPD+GnkRXA
hApKLQKBgHUG+SjrxQjiFipE52YNGFLzbMR6Uga4baACW05uGPpao/+MkCGRAidL
d/8eU66iPNt/23iVAbqkF8mRpCxC0+O5HRqTEzgrlWKabXfmhYqIVjq+tkonJ0NU
xkNuJ2BlEGkwWLiRbKy1lNBBFUXKuhh3L/EIY10WTnr3TQzeL6H1
-----END RSA PRIVATE KEY-----
`)
	require.NoError(t, err)
	require.NoError(t, f.Close())

	conf.Security.ClusterSSLCA = certFile
	conf.Security.ClusterSSLCert = certFile
	conf.Security.ClusterSSLKey = keyFile
	clusterSecurity := conf.Security.ClusterSecurity()
	tlsConfig, err := clusterSecurity.ToTLSConfig()
	require.NoError(t, err)
	require.NotNil(t, tlsConfig)

	// Note that on windows, we can't Remove a file if the file is not closed.
	// The behavior is different on linux, we can always Remove a file even
	// if it's open. The OS maintains a reference count for open/close, the file
	// is recycled when the reference count drops to 0.
	require.NoError(t, os.Remove(certFile))
	require.NoError(t, os.Remove(keyFile))

	// test for config `toml` and `json` tag names
	c1 := Config{}
	st := reflect.TypeOf(c1)
	for i := range st.NumField() {
		field := st.Field(i)
		require.Equal(t, field.Tag.Get("json"), field.Tag.Get("toml"))
	}
}

func TestTxnTotalSizeLimitValid(t *testing.T) {
	conf := NewConfig()
	tests := []struct {
		limit uint64
		valid bool
	}{
		{4 << 10, true},
		{10 << 30, true},
		{10<<30 + 1, true},
		{1 << 40, true},
		{1<<40 + 1, false},
	}

	for _, tt := range tests {
		conf.Performance.TxnTotalSizeLimit = tt.limit
		require.Equal(t, tt.valid, conf.Valid() == nil)
	}
}

func TestMaintenanceModeConfig(t *testing.T) {
	require.False(t, NewConfig().MaintenanceMode)
	encoded, err := json.Marshal(NewConfig())
	require.NoError(t, err)
	require.Contains(t, string(encoded), `"maintenance-mode":false`)

	modes := []string{""}
	if kerneltype.IsNextGen() {
		modes = append(modes, "premium", "premium_reserved", "starter")
	}
	for _, mode := range modes {
		for _, enabled := range []bool{false, true} {
			t.Run(fmt.Sprintf("mode=%s/enabled=%t", mode, enabled), func(t *testing.T) {
				content := fmt.Sprintf("maintenance-mode = %t\n", enabled)
				if mode != "" {
					content += fmt.Sprintf("deploy-mode = %q\n", mode)
				}
				configFile := filepath.Join(t.TempDir(), "config.toml")
				require.NoError(t, os.WriteFile(configFile, []byte(content), 0644))
				conf := NewConfig()
				if kerneltype.IsClassic() {
					require.ErrorContains(t, conf.Load(configFile), "maintenance-mode can only be configured for nextgen TiDB")
					conf = NewConfig()
					conf.MaintenanceMode = enabled
					if enabled {
						require.ErrorContains(t, conf.Valid(), "maintenance-mode can only be configured for nextgen TiDB")
					} else {
						require.NoError(t, conf.Valid())
					}
					return
				}
				require.NoError(t, conf.Load(configFile))
				require.NoError(t, conf.Valid())
				require.Equal(t, enabled, conf.MaintenanceMode)
				encoded, err := json.Marshal(conf)
				require.NoError(t, err)
				require.Contains(t, string(encoded), fmt.Sprintf(`"maintenance-mode":%t`, enabled))
			})
		}
	}
}

func TestDeployModeConfig(t *testing.T) {
	conf := NewConfig()
	require.Equal(t, deploymode.Premium, conf.DeployMode)
	require.Equal(t, DefDXFResourceLimit, conf.DXFResourceLimit)
	require.Zero(t, conf.StarterParams.MaxImportDataSize)
	require.NoError(t, conf.Valid())
	conf.DeployMode = deploymode.Mode(100)
	require.ErrorContains(t, conf.Valid(), "invalid deploy-mode")
	conf.DeployMode = deploymode.Premium
	conf.MaxAllowedPacket = 0
	require.NoError(t, conf.Valid())
	conf.MaxAllowedPacket = DefMaxAllowedPacket

	storeDir := t.TempDir()
	configFile := filepath.Join(storeDir, "config.toml")

	if kerneltype.IsClassic() {
		require.NoError(t, os.WriteFile(configFile, []byte(`dxf-resource-limit = 30`), 0644))
		conf = NewConfig()
		require.ErrorContains(t, conf.Load(configFile), "dxf-resource-limit can only be configured when deploy-mode is premium_reserved")

		require.NoError(t, os.WriteFile(configFile, []byte(`deploy-mode = "premium"`), 0644))
		conf = NewConfig()
		require.ErrorContains(t, conf.Load(configFile), "deploy-mode can only be configured for nextgen TiDB")

		conf = NewConfig()
		conf.DeployMode = deploymode.PremiumReserved
		require.ErrorContains(t, conf.Valid(), "deploy-mode can only be configured for nextgen TiDB")
		return
	}

	require.NoError(t, os.WriteFile(configFile, []byte(`deploy-mode = "premium_reserved"`), 0644))

	conf = NewConfig()
	require.NoError(t, conf.Load(configFile))
	require.Equal(t, deploymode.PremiumReserved, conf.DeployMode)
	require.Equal(t, DefDXFResourceLimit, conf.DXFResourceLimit)
	require.Zero(t, conf.StarterParams.MaxImportDataSize)
	require.NoError(t, conf.Valid())

	require.NoError(t, os.WriteFile(configFile, []byte(`deploy-mode = "premium_reserved"
dxf-resource-limit = 30`), 0644))
	conf = NewConfig()
	require.NoError(t, conf.Load(configFile))
	require.Equal(t, deploymode.PremiumReserved, conf.DeployMode)
	require.Equal(t, 30, conf.DXFResourceLimit)
	require.NoError(t, conf.Valid())

	require.NoError(t, os.WriteFile(configFile, []byte(`deploy-mode = "premium"
dxf-resource-limit = 100`), 0644))
	conf = NewConfig()
	require.ErrorContains(t, conf.Load(configFile), "dxf-resource-limit can only be configured when deploy-mode is premium_reserved")

	require.NoError(t, os.WriteFile(configFile, []byte(`deploy-mode = "premium_reserved"
dxf-resource-limit = 9`), 0644))
	conf = NewConfig()
	require.NoError(t, conf.Load(configFile))
	require.ErrorContains(t, conf.Valid(), "dxf-resource-limit should be between 10 and 100")

	require.NoError(t, os.WriteFile(configFile, []byte(`deploy-mode = "premium_reserved"
dxf-resource-limit = 101`), 0644))
	conf = NewConfig()
	require.NoError(t, conf.Load(configFile))
	require.ErrorContains(t, conf.Valid(), "dxf-resource-limit should be between 10 and 100")

	require.NoError(t, os.WriteFile(configFile, []byte(`deploy-mode = "starter"`), 0644))
	conf = NewConfig()
	require.NoError(t, conf.Load(configFile))
	require.Equal(t, deploymode.Starter, conf.DeployMode)
	require.True(t, conf.Standby.EnableZeroBackend)
	require.EqualValues(t, 25*units.GiB, conf.StarterParams.MaxImportDataSize)
	require.NoError(t, conf.Valid())

	require.NoError(t, os.WriteFile(configFile, []byte(`deploy-mode = "starter"
[hosted-embedding]
enabled = true
api-endpoint = "https://example.com/v1"
api-key-path = "/tmp/embedding-api-key"`), 0644))
	conf = NewConfig()
	require.NoError(t, conf.Load(configFile))
	require.True(t, conf.HostedEmbedding.Enabled)
	require.Equal(t, "https://example.com/v1", conf.HostedEmbedding.APIEndpoint)
	require.Equal(t, "/tmp/embedding-api-key", conf.HostedEmbedding.APIKeyPath)
	require.NoError(t, conf.Valid())

	require.NoError(t, os.WriteFile(configFile, []byte(`deploy-mode = "starter"
[starter-params]
max-import-data-size = "1MiB"`), 0644))
	conf = NewConfig()
	require.NoError(t, conf.Load(configFile))
	require.EqualValues(t, 1024*1024, conf.StarterParams.MaxImportDataSize)
	require.NoError(t, conf.Valid())

	require.NoError(t, os.WriteFile(configFile, []byte(`deploy-mode = "starter"
[starter-params]
max-import-data-size = "0B"`), 0644))
	conf = NewConfig()
	require.NoError(t, conf.Load(configFile))
	require.Zero(t, conf.StarterParams.MaxImportDataSize)
	require.NoError(t, conf.Valid())

	require.NoError(t, os.WriteFile(configFile, []byte(`deploy-mode = "starter"
[starter-params]
bootstrap-file = "/etc/tidb/starter-bootstrap.json"`), 0644))
	conf = NewConfig()
	require.NoError(t, conf.Load(configFile))
	require.Equal(t, "/etc/tidb/starter-bootstrap.json", conf.StarterParams.BootstrapFile)
	require.NoError(t, conf.Valid())

	conf = NewConfig()
	conf.StarterParams.EnableManagerNotifier = true
	require.ErrorContains(t, conf.Valid(), "starter-params.enable-manager-notifier can only be configured for starter deploy mode")
	conf = NewConfig()
	conf.StarterParams.BootstrapFile = "/etc/tidb/starter-bootstrap.json"
	require.ErrorContains(t, conf.Valid(), "starter-params.bootstrap-file can only be configured for starter deploy mode")
	require.NoError(t, os.WriteFile(configFile, []byte(`[starter-params]
bootstrap-file = ""`), 0644))
	conf = NewConfig()
	require.NoError(t, conf.Load(configFile))
	require.NoError(t, os.WriteFile(configFile, []byte(`[starter-params]
bootstrap-file = "/etc/tidb/starter-bootstrap.json"`), 0644))
	conf = NewConfig()
	require.ErrorContains(t, conf.Load(configFile), "starter-params.bootstrap-file can only be configured for starter deploy mode")
	conf = NewConfig()
	conf.StarterParams.MaxImportDataSize = 1
	require.ErrorContains(t, conf.Valid(), "starter-params.max-import-data-size can only be configured for starter deploy mode")

	require.NoError(t, os.WriteFile(configFile, []byte(`
[standby]
standby-mode = true
activation-timeout = 30
max-idle-seconds = 60
`), 0644))
	conf = NewConfig()
	require.NoError(t, conf.Load(configFile))
	require.True(t, conf.Standby.StandByMode)
	require.Equal(t, uint(30), conf.Standby.ActivationTimeout)
	require.Equal(t, uint(60), conf.Standby.MaxIdleSeconds)
	require.NoError(t, conf.Valid())

	require.NoError(t, os.WriteFile(configFile, []byte(`
deploy-mode = "starter"
[standby]
enable-zero-backend = false
`), 0644))
	conf = NewConfig()
	require.NoError(t, conf.Load(configFile))
	require.Equal(t, deploymode.Starter, conf.DeployMode)
	require.False(t, conf.Standby.EnableZeroBackend)
	require.NoError(t, conf.Valid())

	require.NoError(t, os.WriteFile(configFile, []byte(`deploy-mode = "starter"

[[keyspace-observability.fields]]
source = "meta_a"
metric-label = "keyspace_meta_label_a"
`), 0644))
	conf = NewConfig()
	require.NoError(t, conf.Load(configFile))
	require.Equal(t, deploymode.Starter, conf.DeployMode)
	require.NoError(t, conf.Valid())

	require.NoError(t, os.WriteFile(configFile, []byte(fmt.Sprintf(`deploy-mode = "starter"
max-allowed-packet = %d`, minMaxAllowedPacket)), 0644))
	conf = NewConfig()
	require.NoError(t, conf.Load(configFile))
	require.Equal(t, deploymode.Starter, conf.DeployMode)
	require.Equal(t, uint64(minMaxAllowedPacket), conf.MaxAllowedPacket)
	require.NoError(t, conf.Valid())

	maxAllowedPacketErr := fmt.Sprintf("max-allowed-packet should be [%d, %d] and a multiple of %d", minMaxAllowedPacket, maxOfMaxAllowedPacket, maxAllowedPacketUnit)
	for _, packetSize := range []uint64{0, minMaxAllowedPacket - 1, minMaxAllowedPacket + 1, maxOfMaxAllowedPacket + 1} {
		require.NoError(t, os.WriteFile(configFile, []byte(fmt.Sprintf(`deploy-mode = "starter"
max-allowed-packet = %d`, packetSize)), 0644))
		conf = NewConfig()
		require.NoError(t, conf.Load(configFile))
		require.ErrorContains(t, conf.Valid(), maxAllowedPacketErr)
	}

	originDeployMode := deploymode.Get()
	originGlobalConfig := GetGlobalConfig()
	t.Cleanup(func() {
		StoreGlobalConfig(originGlobalConfig)
		require.NoError(t, deploymode.Set(originDeployMode))
	})
	require.NoError(t, deploymode.Set(deploymode.Starter))
	conf = NewConfig()
	conf.MaxAllowedPacket = minMaxAllowedPacket
	StoreGlobalConfig(conf)
	require.Equal(t, uint64(minMaxAllowedPacket), GetMaxAllowedPacket())
	conf.MaxAllowedPacket = 0
	StoreGlobalConfig(conf)
	require.Equal(t, uint64(DefMaxAllowedPacket), GetMaxAllowedPacket())

	t.Run("adjust starter config with full TLS env", func(t *testing.T) {
		conf := NewConfig()
		t.Setenv(EnvClusterCA, "/tmp/cluster-ca.pem")
		t.Setenv(EnvClusterCert, "/tmp/cluster-cert.pem")
		t.Setenv(EnvClusterKey, "/tmp/cluster-key.pem")
		t.Setenv(EnvSQLCA, "/tmp/sql-ca.pem")
		t.Setenv(EnvSQLCert, "/tmp/sql-cert.pem")
		t.Setenv(EnvSQLKey, "/tmp/sql-key.pem")
		require.NoError(t, conf.AdjustStarterConfig(true))
		require.Equal(t, "/tmp/cluster-ca.pem", conf.Security.ClusterSSLCA)
		require.Equal(t, "/tmp/cluster-cert.pem", conf.Security.ClusterSSLCert)
		require.Equal(t, "/tmp/cluster-key.pem", conf.Security.ClusterSSLKey)
		require.Equal(t, "/tmp/sql-ca.pem", conf.Security.SSLCA)
		require.Equal(t, "/tmp/sql-cert.pem", conf.Security.SSLCert)
		require.Equal(t, "/tmp/sql-key.pem", conf.Security.SSLKey)
	})

	t.Run("adjust starter config keeps CA when env overrides cert and key", func(t *testing.T) {
		conf := NewConfig()
		conf.Security.ClusterSSLCA = "/tmp/config-cluster-ca.pem"
		conf.Security.ClusterSSLCert = "/tmp/config-cluster-cert.pem"
		conf.Security.ClusterSSLKey = "/tmp/config-cluster-key.pem"
		conf.Security.SSLCA = "/tmp/config-sql-ca.pem"
		conf.Security.SSLCert = "/tmp/config-sql-cert.pem"
		conf.Security.SSLKey = "/tmp/config-sql-key.pem"
		t.Setenv(EnvClusterCert, "/tmp/env-cluster-cert.pem")
		t.Setenv(EnvClusterKey, "/tmp/env-cluster-key.pem")
		t.Setenv(EnvSQLCert, "/tmp/env-sql-cert.pem")
		t.Setenv(EnvSQLKey, "/tmp/env-sql-key.pem")
		require.NoError(t, conf.AdjustStarterConfig(true))
		require.Equal(t, "/tmp/config-cluster-ca.pem", conf.Security.ClusterSSLCA)
		require.Equal(t, "/tmp/env-cluster-cert.pem", conf.Security.ClusterSSLCert)
		require.Equal(t, "/tmp/env-cluster-key.pem", conf.Security.ClusterSSLKey)
		require.Equal(t, "/tmp/config-sql-ca.pem", conf.Security.SSLCA)
		require.Equal(t, "/tmp/env-sql-cert.pem", conf.Security.SSLCert)
		require.Equal(t, "/tmp/env-sql-key.pem", conf.Security.SSLKey)
	})

	t.Run("adjust starter config rejects incomplete TLS env", func(t *testing.T) {
		conf := NewConfig()
		t.Setenv(EnvClusterCert, "/tmp/env-cluster-cert.pem")
		require.ErrorContains(t, conf.AdjustStarterConfig(true), "CLUSTER_CERT and CLUSTER_KEY must be set together")
	})

	require.NoError(t, os.WriteFile(configFile, []byte(`deploy-mode = "unknown"`), 0644))
	conf = NewConfig()
	require.ErrorContains(t, conf.Load(configFile), `invalid deploy mode "unknown"`)
}

func TestDiagnosticSkipGrantTableConfig(t *testing.T) {
	if !intest.InTest {
		t.Skip("diagnosticmode.SetForTest requires the intest build tag")
	}

	tests := []struct {
		name       string
		diagnostic bool
		skipGrant  bool
		host       string
		port       uint
		socket     string
		wantError  string
	}{
		{name: "diagnostic socket only", diagnostic: true, skipGrant: true, host: "127.0.0.1", socket: "/tmp/tidb.sock"},
		{name: "diagnostic empty host", diagnostic: true, skipGrant: true, port: 4000, socket: "/tmp/tidb.sock"},
		{name: "diagnostic TCP", diagnostic: true, skipGrant: true, host: "127.0.0.1", port: 4000, socket: "/tmp/tidb.sock", wantError: "requires a Unix socket and no MySQL TCP listener"},
		{name: "diagnostic no socket", diagnostic: true, skipGrant: true, host: "127.0.0.1", wantError: "requires a Unix socket and no MySQL TCP listener"},
		{name: "diagnostic grants enabled", diagnostic: true, host: "127.0.0.1", port: 4000},
		{name: "normal mode", skipGrant: true, host: "127.0.0.1", port: 4000},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Cleanup(diagnosticmode.SetForTest(tt.diagnostic))
			cfg := NewConfig()
			cfg.Security.SkipGrantTable = tt.skipGrant
			cfg.Host, cfg.Port, cfg.Socket = tt.host, tt.port, tt.socket
			err := cfg.Valid()
			if !tt.diagnostic && tt.skipGrant && !hasRootPrivilege() {
				require.ErrorContains(t, err, "skip-grant-table need root privilege")
			} else if tt.wantError != "" {
				require.ErrorContains(t, err, tt.wantError)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestKeyspaceActivateModeConfig(t *testing.T) {
	if kerneltype.IsClassic() {
		t.Skip("only for nextgen kernel")
	}

	conf := NewConfig()
	conf.DeployMode = deploymode.Starter
	conf.KeyspaceActivateMode = true
	require.NoError(t, conf.Valid())

	conf.Standby.StandByMode = true
	require.ErrorContains(t, conf.Valid(), "can't set standby and keyspace-activate mode at the same time")

	conf.Standby.StandByMode = false
	conf.DeployMode = deploymode.Premium
	require.ErrorContains(t, conf.Valid(), "keyspace-activate can only be configured for starter deploy mode")
}

func TestBootstrapOnlyModeConfig(t *testing.T) {
	if kerneltype.IsClassic() {
		t.Skip("only for nextgen kernel")
	}

	conf := NewConfig()
	conf.BootstrapOnlyMode = true
	require.ErrorContains(t, conf.Valid(), "enable-only-run-bootstrap can only be configured for starter deploy mode")

	conf.DeployMode = deploymode.Starter
	conf.KeyspaceName = "SYSTEM"
	require.NoError(t, conf.Valid())

	t.Run("standby", func(t *testing.T) {
		conf := *conf
		conf.Standby.StandByMode = true
		require.ErrorContains(t, conf.Valid(), "enable-only-run-bootstrap cannot be combined with standby-mode")
	})
	t.Run("diagnostic", func(t *testing.T) {
		t.Cleanup(diagnosticmode.SetForTest(true))
		require.ErrorContains(t, conf.Valid(), "enable-only-run-bootstrap cannot be combined with diagnostic-mode")
	})

	configFile := filepath.Join(t.TempDir(), "config.toml")
	require.NoError(t, os.WriteFile(configFile, []byte(`deploy-mode = "starter"
keyspace-name = "SYSTEM"
enable-only-run-bootstrap = true`), 0644))
	conf = NewConfig()
	require.NoError(t, conf.Load(configFile))
	require.True(t, conf.BootstrapOnlyMode)
	require.Equal(t, "SYSTEM", conf.KeyspaceName)
	require.NoError(t, conf.Valid())
}

func TestConflictInstanceConfig(t *testing.T) {
	t.Cleanup(func() {
		ConflictOptions = nil
		DeprecatedOptions = nil
	})

	var expectedNewName string
	conf := new(Config)
	storeDir := t.TempDir()
	configFile := filepath.Join(storeDir, "config.toml")

	f, err := os.Create(configFile)
	require.NoError(t, err)
	defer func(configFile string) {
		require.NoError(t, os.Remove(configFile))
	}(configFile)

	// ConflictOptions indicates the options existing in both [instance] and some other sessions.
	// Just receive a warning and keep their respective values.
	expectedConflictOptions := map[string]InstanceConfigSection{
		"": {
			"", map[string]string{
				"check-mb4-value-in-utf8": "tidb_check_mb4_value_in_utf8",
				"run-ddl":                 "tidb_enable_ddl",
			},
		},
		"log": {
			"log", map[string]string{"enable-slow-log": "tidb_enable_slow_log"},
		},
		"performance": {
			"performance", map[string]string{"force-priority": "tidb_force_priority"},
		},
	}
	_, err = f.WriteString("check-mb4-value-in-utf8 = true \nrun-ddl = true \n" +
		"[log] \nenable-slow-log = true \n" +
		"[performance] \nforce-priority = \"NO_PRIORITY\"\n" +
		"[instance] \ntidb_check_mb4_value_in_utf8 = false \ntidb_enable_slow_log = false \ntidb_force_priority = \"LOW_PRIORITY\"\ntidb_enable_ddl = false\ntidb_enable_stats_owner = false")
	require.NoError(t, err)
	require.NoError(t, f.Sync())
	err = conf.Load(configFile)
	require.Error(t, err)
	require.True(t, strings.Contains(err.Error(), "Conflict configuration options exists on both [instance] section and some other sections."))
	require.False(t, conf.Instance.CheckMb4ValueInUTF8.Load())
	require.True(t, conf.CheckMb4ValueInUTF8.Load())
	require.Equal(t, true, conf.Log.EnableSlowLog.Load())
	require.Equal(t, false, conf.Instance.EnableSlowLog.Load())
	require.Equal(t, "NO_PRIORITY", conf.Performance.ForcePriority)
	require.Equal(t, "LOW_PRIORITY", conf.Instance.ForcePriority)
	require.Equal(t, true, conf.RunDDL)
	require.Equal(t, false, conf.Instance.TiDBEnableDDL.Load())
	require.Equal(t, false, conf.Instance.TiDBEnableStatsOwner.Load())
	require.Equal(t, 0, len(DeprecatedOptions))
	for _, conflictOption := range ConflictOptions {
		expectedConflictOption, ok := expectedConflictOptions[conflictOption.SectionName]
		require.True(t, ok)
		for oldName, newName := range conflictOption.NameMappings {
			expectedNewName, ok = expectedConflictOption.NameMappings[oldName]
			require.True(t, ok)
			require.Equal(t, expectedNewName, newName)
		}
	}
}

func TestDeprecatedConfig(t *testing.T) {
	t.Cleanup(func() {
		ConflictOptions = nil
		DeprecatedOptions = nil
	})

	var expectedNewName string
	conf := new(Config)
	storeDir := t.TempDir()
	configFile := filepath.Join(storeDir, "config.toml")

	f, err := os.Create(configFile)
	require.NoError(t, err)
	defer func(configFile string) {
		require.NoError(t, os.Remove(configFile))
	}(configFile)

	// DeprecatedOptions indicates the options that should be moved to [instance] section.
	// The value in conf.Instance.* would be overwritten by the other sections.
	expectedDeprecatedOptions := map[string]InstanceConfigSection{
		"": {
			"", map[string]string{
				"enable-collect-execution-info": "tidb_enable_collect_execution_info",
				"run-ddl":                       "tidb_enable_ddl",
			},
		},
		"log": {
			"log", map[string]string{"slow-threshold": "tidb_slow_log_threshold"},
		},
		"performance": {
			"performance", map[string]string{"memory-usage-alarm-ratio": "tidb_memory_usage_alarm_ratio"},
		},
		"plugin": {
			"plugin", map[string]string{
				"load": "plugin_load",
				"dir":  "plugin_dir",
			},
		},
	}
	_, err = f.WriteString("enable-collect-execution-info = false \nrun-ddl = false \n" +
		"[plugin] \ndir=\"/plugin-path\" \nload=\"audit-1,whitelist-1\" \n" +
		"[log] \nslow-threshold = 100 \n" +
		"[performance] \nmemory-usage-alarm-ratio = 0.5")
	require.NoError(t, err)
	require.NoError(t, f.Sync())
	err = conf.Load(configFile)
	require.Error(t, err)
	require.True(t, strings.Contains(err.Error(), "Some configuration options should be moved to [instance] section."))
	for _, deprecatedOption := range DeprecatedOptions {
		expectedDeprecatedOption, ok := expectedDeprecatedOptions[deprecatedOption.SectionName]
		require.True(t, ok)
		for oldName, newName := range deprecatedOption.NameMappings {
			expectedNewName, ok = expectedDeprecatedOption.NameMappings[oldName]
			require.True(t, ok, fmt.Sprintf("Get unexpected %s.", oldName))
			require.Equal(t, expectedNewName, newName)
		}
	}
}

func TestMaxIndexLength(t *testing.T) {
	conf := NewConfig()
	checkValid := func(indexLen int, shouldBeValid bool) {
		conf.MaxIndexLength = indexLen
		require.Equal(t, shouldBeValid, conf.Valid() == nil)
	}
	checkValid(DefMaxIndexLength, true)
	checkValid(DefMaxIndexLength-1, false)
	checkValid(DefMaxOfMaxIndexLength, true)
	checkValid(DefMaxOfMaxIndexLength+1, false)
}

func TestIndexLimit(t *testing.T) {
	conf := NewConfig()
	checkValid := func(indexLimit int, shouldBeValid bool) {
		conf.IndexLimit = indexLimit
		require.Equal(t, shouldBeValid, conf.Valid() == nil)
	}
	checkValid(DefIndexLimit, true)
	checkValid(DefIndexLimit-1, false)
	checkValid(DefMaxOfIndexLimit, true)
	checkValid(DefMaxOfIndexLimit+1, false)
}

func TestTableColumnCountLimit(t *testing.T) {
	conf := NewConfig()
	checkValid := func(tableColumnLimit int, shouldBeValid bool) {
		conf.TableColumnCountLimit = uint32(tableColumnLimit)
		require.Equal(t, shouldBeValid, conf.Valid() == nil)
	}
	checkValid(DefTableColumnCountLimit, true)
	checkValid(DefTableColumnCountLimit-1, false)
	checkValid(DefMaxOfTableColumnCountLimit, true)
	checkValid(DefMaxOfTableColumnCountLimit+1, false)
}
func TestPluginAuditLog(t *testing.T) {
	conf := NewConfig()
	checkValid := func(bufferSize int, shouldBeValid bool) {
		conf.Instance.PluginAuditLogBufferSize = bufferSize
		require.Equal(t, shouldBeValid, conf.Valid() == nil)
	}
	checkValid(-1, false)
	checkValid(MaxPluginAuditLogBufferSize, true)
	checkValid(MaxPluginAuditLogBufferSize+1, false)

	conf = NewConfig()
	checkValid = func(flushInterval int, shouldBeValid bool) {
		conf.Instance.PluginAuditLogFlushInterval = flushInterval
		require.Equal(t, shouldBeValid, conf.Valid() == nil)
	}
	checkValid(-1, false)
	checkValid(MaxPluginAuditLogFlushInterval, true)
	checkValid(MaxPluginAuditLogFlushInterval+1, false)
}

func TestTokenLimit(t *testing.T) {
	storeDir := t.TempDir()
	configFile := filepath.Join(storeDir, "config.toml")
	f, err := os.Create(configFile)
	require.NoError(t, err)
	defer func(configFile string) {
		require.NoError(t, os.Remove(configFile))
	}(configFile)

	tests := []struct {
		tokenLimit         uint
		expectedTokenLimit uint
	}{
		{
			0,
			1000,
		},
		{
			99999999999,
			MaxTokenLimit,
		},
	}

	for _, test := range tests {
		require.NoError(t, f.Truncate(0))
		_, err = f.Seek(0, 0)
		require.NoError(t, err)
		_, err = f.WriteString(fmt.Sprintf(`
token-limit = %d
`, test.tokenLimit))
		require.NoError(t, err)
		require.NoError(t, f.Sync())
		conf := NewConfig()
		require.NoError(t, conf.Load(configFile))
		require.Equal(t, test.expectedTokenLimit, conf.TokenLimit)
	}
}

func TestEncodeDefTempStorageDir(t *testing.T) {
	tests := []struct {
		host       string
		statusHost string
		port       uint
		statusPort uint
		expect     string
	}{
		{"0.0.0.0", "0.0.0.0", 4000, 10080, "MC4wLjAuMDo0MDAwLzAuMC4wLjA6MTAwODA="},
		{"127.0.0.1", "127.16.5.1", 4000, 10080, "MTI3LjAuMC4xOjQwMDAvMTI3LjE2LjUuMToxMDA4MA=="},
		{"127.0.0.1", "127.16.5.1", 4000, 15532, "MTI3LjAuMC4xOjQwMDAvMTI3LjE2LjUuMToxNTUzMg=="},
	}

	var osUID string
	currentUser, err := user.Current()
	if err != nil {
		osUID = ""
	} else {
		osUID = currentUser.Uid
	}

	dirPrefix := filepath.Join(os.TempDir(), osUID+"_tidb")
	for _, test := range tests {
		tempStorageDir := encodeDefTempStorageDir(os.TempDir(), test.host, test.statusHost, test.port, test.statusPort)
		require.Equal(t, filepath.Join(dirPrefix, test.expect, "tmp-storage"), tempStorageDir)
	}
}

func TestModifyThroughLDFlags(t *testing.T) {
	tests := []struct {
		Edition               string
		CheckBeforeDropLDFlag string
		EnableTelemetry       bool
		CheckTableBeforeDrop  bool
	}{
		{"Community", "None", false, false},
		{"Community", "1", false, true},
		{"Enterprise", "None", false, false},
		{"Enterprise", "1", false, true},
	}

	originalEnableTelemetry := defaultConf.EnableTelemetry
	originalCheckTableBeforeDrop := CheckTableBeforeDrop
	originalGlobalConfig := GetGlobalConfig()

	for _, test := range tests {
		defaultConf.EnableTelemetry = false
		CheckTableBeforeDrop = false

		initByLDFlags(test.Edition, test.CheckBeforeDropLDFlag)

		conf := GetGlobalConfig()
		require.Equal(t, test.EnableTelemetry, conf.EnableTelemetry)
		require.Equal(t, test.EnableTelemetry, defaultConf.EnableTelemetry)
		require.Equal(t, test.CheckTableBeforeDrop, CheckTableBeforeDrop)
	}

	defaultConf.EnableTelemetry = originalEnableTelemetry
	CheckTableBeforeDrop = originalCheckTableBeforeDrop
	StoreGlobalConfig(originalGlobalConfig)
}

func TestSecurityValid(t *testing.T) {
	c1 := NewConfig()
	tests := []struct {
		spilledFileEncryptionMethod string
		valid                       bool
	}{
		{"", false},
		{"Plaintext", true},
		{"plaintext123", false},
		{"aes256-ctr", false},
		{"aes128-ctr", true},
	}
	for _, tt := range tests {
		c1.Security.SpilledFileEncryptionMethod = tt.spilledFileEncryptionMethod
		require.Equal(t, tt.valid, c1.Valid() == nil)
	}
}

func TestTcpNoDelay(t *testing.T) {
	c1 := NewConfig()
	// check default value
	require.True(t, c1.Performance.TCPNoDelay)
}

func TestGetJSONConfig(t *testing.T) {
	conf, err := GetJSONConfig()
	require.NoError(t, err)

	// Make sure that hidden and deprecated items are not listed in the conf
	require.NotContains(t, conf, "index-usage-sync-lease")
	require.NotContains(t, conf, "enable-batch-dml")
	require.NotContains(t, conf, "mem-quota-query")
	require.NotContains(t, conf, "query-log-max-len")
	require.NotContains(t, conf, "oom-action")

	require.Contains(t, conf, "stmt-count-limit")
	require.Contains(t, conf, "rpc-metrics")
}

func TestConfigExample(t *testing.T) {
	conf := NewConfig()
	configFile := "config.toml.example"
	metaData, err := toml.DecodeFile(configFile, conf)
	require.NoError(t, err)
	keys := metaData.Keys()
	for _, key := range keys {
		for _, s := range key {
			require.False(t, ContainHiddenConfig(s), fmt.Sprintf("%s should be hidden", s))
		}
	}
}

func TestStatsLoadLimit(t *testing.T) {
	conf := NewConfig()
	checkConcurrencyValid := func(concurrency int, shouldBeValid bool) {
		conf.Performance.StatsLoadConcurrency = concurrency
		require.Equal(t, shouldBeValid, conf.Valid() == nil)
	}
	checkConcurrencyValid(DefStatsLoadConcurrencyLimit, true)
	checkConcurrencyValid(DefStatsLoadConcurrencyLimit-1, false)
	checkConcurrencyValid(DefMaxOfStatsLoadConcurrencyLimit, true)
	checkConcurrencyValid(DefMaxOfStatsLoadConcurrencyLimit+1, false)
	conf = NewConfig()
	checkQueueSizeValid := func(queueSize int, shouldBeValid bool) {
		conf.Performance.StatsLoadQueueSize = uint(queueSize)
		require.Equal(t, shouldBeValid, conf.Valid() == nil)
	}
	checkQueueSizeValid(DefStatsLoadQueueSizeLimit, true)
	checkQueueSizeValid(DefStatsLoadQueueSizeLimit-1, false)
	checkQueueSizeValid(DefMaxOfStatsLoadQueueSizeLimit, true)
	checkQueueSizeValid(DefMaxOfStatsLoadQueueSizeLimit+1, false)
}

func TestExternalWorkloadValid(t *testing.T) {
	conf := NewConfig()
	require.NoError(t, conf.Valid())

	conf.ExternalWorkload.Enable = true
	require.ErrorContains(t, conf.Valid(), "external-workload can only be configured when deploy-mode is starter")

	conf = NewConfig()
	confFile := filepath.Join(t.TempDir(), "tidb.toml")
	require.NoError(t, os.WriteFile(confFile, []byte("[external-workload]\nenable = false\n"), 0644))
	require.ErrorContains(t, conf.Load(confFile), "external-workload can only be configured when deploy-mode is starter")

	if kerneltype.IsClassic() {
		t.Skip("only for nextgen kernel")
	}

	conf = NewConfig()
	conf.DeployMode = deploymode.Starter
	conf.ExternalWorkload.Enable = true
	require.ErrorContains(t, conf.Valid(), "external-workload controller-addr must not be empty")

	conf.ExternalWorkload.ControllerAddr = "http://127.0.0.1:1234"
	conf.ExternalWorkload.TidbPool = ""
	require.ErrorContains(t, conf.Valid(), "external-workload tidb-pool must not be empty")

	conf.ExternalWorkload.TidbPool = "pool-a"
	conf.ExternalWorkload.Role = "unknown"
	require.ErrorContains(t, conf.Valid(), `invalid external-workload role "unknown"`)

	conf.ExternalWorkload.Role = " GCV2 "
	require.NoError(t, conf.Valid())
	require.Equal(t, RoleGCV2Worker, conf.ExternalWorkload.Role)
}

func TestGetGlobalKeyspaceName(t *testing.T) {
	conf := NewConfig()
	require.Empty(t, conf.KeyspaceName)

	UpdateGlobal(func(conf *Config) {
		conf.KeyspaceName = "test"
	})

	require.Equal(t, "test", GetGlobalKeyspaceName())

	UpdateGlobal(func(conf *Config) {
		conf.KeyspaceName = ""
	})
}

func TestGetGlobalTiKVWorkerURL(t *testing.T) {
	conf := NewConfig()
	require.Empty(t, conf.TiKVWorkerURL)

	UpdateGlobal(func(conf *Config) {
		conf.TiKVWorkerURL = "tikv-worker-0:10080"
	})

	require.Equal(t, "tikv-worker-0:10080", GetGlobalConfig().TiKVWorkerURL)

	UpdateGlobal(func(conf *Config) {
		conf.TiKVWorkerURL = ""
	})
}

func TestAutoScalerConfig(t *testing.T) {
	conf := NewConfig()
	require.False(t, conf.UseAutoScaler)

	conf = GetGlobalConfig()
	require.False(t, conf.UseAutoScaler)

	UpdateGlobal(func(conf *Config) {
		conf.UseAutoScaler = true
	})
	require.True(t, GetGlobalConfig().UseAutoScaler)

	UpdateGlobal(func(conf *Config) {
		conf.UseAutoScaler = false
	})
}

func TestInvalidConfigWithDeprecatedConfig(t *testing.T) {
	tmpDir := t.TempDir()
	configFile := filepath.Join(tmpDir, "config.toml")

	f, err := os.Create(configFile)
	require.NoError(t, err)

	_, err = f.WriteString(`
[log]
slow-threshold = 1000
[performance]
enforce-mpp = 1
	`)
	require.NoError(t, err)
	require.NoError(t, f.Sync())

	var conf Config
	err = conf.Load(configFile)
	require.Error(t, err)
	require.Equal(t, err.Error(), "toml: line 5 (last key \"performance.enforce-mpp\"): incompatible types: TOML value has type int64; destination has type boolean")
}

func TestKeyspaceName(t *testing.T) {
	conf := NewConfig()
	conf.KeyspaceName = "#!"
	require.ErrorContains(t, conf.Valid(), "is invalid")
	conf.KeyspaceName = "abc"
	require.NoError(t, conf.Valid())
	conf.KeyspaceName = "18446744073709551615" // max uint64
	require.NoError(t, conf.Valid())
	conf.KeyspaceName = "a18446744073709551615"
	require.ErrorContains(t, conf.Valid(), "invalid keyspace name")
}

func TestMetering(t *testing.T) {
	if kerneltype.IsClassic() {
		t.Skip("skip metering test in classic kernel")
	}
	testCases := []struct {
		name      string
		uri       string
		checkFunc func(*testing.T, *meter_config.MeteringConfig)
	}{
		{
			name: "s3",
			uri:  "s3://test-bucket/test-prefix?region-id=test-region",
			checkFunc: func(t *testing.T, mcfg *meter_config.MeteringConfig) {
				require.Equal(t, "s3", string(mcfg.Type))
				require.Equal(t, "test-bucket", mcfg.Bucket)
				require.Equal(t, "test-prefix", mcfg.Prefix)
				require.Equal(t, "test-region", mcfg.Region)
			},
		},
		{
			name: "tos",
			uri:  "tos://test-bucket/test-prefix?region-id=test-region",
			checkFunc: func(t *testing.T, mcfg *meter_config.MeteringConfig) {
				require.Equal(t, "tos", string(mcfg.Type))
				require.Equal(t, "test-bucket", mcfg.Bucket)
				require.Equal(t, "test-prefix", mcfg.Prefix)
				require.Equal(t, "test-region", mcfg.Region)
			},
		},
		{
			name: "azure",
			uri:  "azure://metering-data/test-prefix?account-name=test-account&account-key=test-key",
			checkFunc: func(t *testing.T, mcfg *meter_config.MeteringConfig) {
				require.Equal(t, "azure", string(mcfg.Type))
				require.Equal(t, "metering-data", mcfg.Bucket)
				require.Equal(t, "test-prefix", mcfg.Prefix)
				require.NotNil(t, mcfg.Azure)
				require.Equal(t, "test-account", mcfg.Azure.AccountName)
				require.Equal(t, "test-key", mcfg.Azure.AccountKey)
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			conf := NewConfig()
			conf.MeteringStorageURI = tc.uri
			require.NoError(t, conf.Valid())
			mcfg, err := meter_config.NewFromURI(conf.MeteringStorageURI)
			require.NoError(t, err)
			tc.checkFunc(t, mcfg)
		})
	}
}
