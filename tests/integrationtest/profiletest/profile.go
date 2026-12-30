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

package main

import (
	"database/sql"
	"fmt"
	"math/big"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/BurntSushi/toml"
	_ "github.com/go-sql-driver/mysql"
)

// profile is a set of global system variable settings to run the tests under.
type profile struct {
	name string
	// vars maps a lower-case variable name to its SQL literal.
	vars map[string]string
	// raw maps a lower-case variable name to its unquoted value.
	raw map[string]string
}

// resultChanging lists variables that change query results by design, or make
// most tests meaningless. Differential comparison against the default results
// is not valid for them.
var resultChanging = map[string]string{
	"sql_mode":                        "changes results by design",
	"time_zone":                       "changes results by design",
	"div_precision_increment":         "changes results by design",
	"collation_connection":            "changes results by design",
	"collation_server":                "changes results by design",
	"collation_database":              "changes results by design",
	"character_set_connection":        "changes results by design",
	"character_set_results":           "changes results by design",
	"group_concat_max_len":            "changes results by design",
	"explicit_defaults_for_timestamp": "changes results by design",
	"tidb_enable_noop_functions":      "changes results by design",
	"sql_select_limit":                "changes results by design",
	"max_execution_time":              "can make any statement fail",
	"tidb_mem_quota_query":            "can make any statement fail",
	"autocommit":                      "changes transaction behavior of every test",
}

// secretVars hold credentials. The server hides them when it shows the
// value, so a profile value can neither be checked against the server nor
// shown in a report. They describe a deployment, not how SQL behaves, and a
// profile must not set them.
var secretVars = map[string]bool{
	// These are the variables that sysvar.go marks IsSensitive.
	"tidb_cloud_storage_uri":                   true,
	"init_connect":                             true,
	"tidb_config":                              true,
	"tidb_trace_event":                         true,
	"validate_password.dictionary":             true,
	"authentication_ldap_sasl_bind_root_pwd":   true,
	"authentication_ldap_simple_bind_root_pwd": true,
}

// testerOverrides lists variables that mysql-tester sets on every session, so
// a global value from the profile never takes effect.
var testerOverrides = []string{
	"tidb_init_chunk_size",
	"tidb_max_chunk_size",
	"tidb_multi_statement_mode",
	"tidb_hash_join_concurrency",
	"tidb_enable_pseudo_for_outdated_stats",
	"tidb_enable_analyze_snapshot",
	"tidb_enable_clustered_index",
}

func loadProfile(path string) (*profile, error) {
	if path == "" {
		return nil, fmt.Errorf("-profile is required")
	}
	var file struct {
		Sysvars map[string]any `toml:"sysvars"`
	}
	if _, err := toml.DecodeFile(path, &file); err != nil {
		return nil, fmt.Errorf("read profile %s: %w", path, err)
	}
	if len(file.Sysvars) == 0 {
		return nil, fmt.Errorf("profile %s has no [sysvars] settings", path)
	}
	p := &profile{
		name: strings.TrimSuffix(filepath.Base(path), filepath.Ext(path)),
		vars: make(map[string]string, len(file.Sysvars)),
		raw:  make(map[string]string, len(file.Sysvars)),
	}
	for name, v := range file.Sysvars {
		name = strings.ToLower(name)
		for _, c := range name {
			if !(c == '_' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9') {
				return nil, fmt.Errorf("profile %s: invalid variable name %q", path, name)
			}
		}
		if secretVars[name] {
			// The value stays out of the message.
			return nil, fmt.Errorf("profile %s: %s holds credentials and cannot be set by a profile", path, name)
		}
		switch x := v.(type) {
		case string:
			p.raw[name] = x
			p.vars[name] = "'" + strings.NewReplacer(`\`, `\\`, `'`, `''`).Replace(x) + "'"
		case bool:
			p.raw[name] = map[bool]string{true: "ON", false: "OFF"}[x]
			p.vars[name] = p.raw[name]
		case int64:
			p.raw[name] = strconv.FormatInt(x, 10)
			p.vars[name] = p.raw[name]
		case float64:
			p.raw[name] = strconv.FormatFloat(x, 'g', -1, 64)
			p.vars[name] = p.raw[name]
		default:
			return nil, fmt.Errorf("profile %s: unsupported value type %T for %s", path, v, name)
		}
	}
	return p, nil
}

func (p *profile) names() []string {
	names := make([]string, 0, len(p.vars))
	for n := range p.vars {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

func (p *profile) warnings() []string {
	var ws []string
	for _, n := range p.names() {
		if why, ok := resultChanging[n]; ok {
			ws = append(ws, fmt.Sprintf("%s %s; differences from the default results are expected", n, why))
		}
	}
	for _, n := range testerOverrides {
		if _, ok := p.vars[n]; ok {
			ws = append(ws, fmt.Sprintf("%s is set on every session by mysql-tester; the profile value has no effect", n))
		}
	}
	return ws
}

// setStatement is the statement that gives one variable its profile value.
func (p *profile) setStatement(name string) string {
	return "SET GLOBAL `" + name + "` = " + p.vars[name]
}

func (p *profile) initSQL() string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "-- System variable profile: %s\n", p.name)
	for _, n := range p.names() {
		sb.WriteString(p.setStatement(n) + ";\n")
	}
	return sb.String()
}

// drifted lists the profile's variables whose global value on the server is
// no longer the profile's, with a description of each for a person.
func (p *profile) drifted(db *sql.DB) (names, descriptions []string) {
	for _, n := range p.names() {
		var name string
		var got sql.NullString
		if err := db.QueryRow("SHOW GLOBAL VARIABLES WHERE Variable_name = ?", n).Scan(&name, &got); err != nil {
			names = append(names, n)
			descriptions = append(descriptions, fmt.Sprintf("%s: %v", n, err))
			continue
		}
		if !sameValue(got.String, p.raw[n]) {
			// The profile's value is left out: the server hides the secret in
			// some values, such as a storage URI, and this text goes to logs.
			names = append(names, n)
			descriptions = append(descriptions, fmt.Sprintf("%s: the server has %s, which is not the profile's value", n, got.String))
		}
	}
	return names, descriptions
}

// restore puts back the profile's global values that the test that just ran
// changed. A test that sets a global variable resets it to the default when
// it is done, which is not the profile's value, so without this every later
// test would run without that setting.
func (p *profile) restore(port, after string) error {
	db, err := sql.Open("mysql", "root@tcp(127.0.0.1:"+port+")/")
	if err != nil {
		return err
	}
	defer db.Close()
	names, descriptions := p.drifted(db)
	if len(names) == 0 {
		return nil
	}
	for i, n := range names {
		if _, err := db.Exec(p.setStatement(n)); err != nil {
			return fmt.Errorf("restore %s of profile %s: %w", n, p.name, err)
		}
		if after != "" {
			fmt.Printf("profile: restored after %s: %s\n", after, descriptions[i])
		}
	}
	if _, descriptions = p.drifted(db); len(descriptions) > 0 {
		return fmt.Errorf("profile %s could not be restored:\n  %s", p.name, strings.Join(descriptions, "\n  "))
	}
	return nil
}

// verify checks that the server took every setting. A statement that fails in
// -initialize-sql-file only logs a warning, so a typo would otherwise run the
// whole suite under the defaults.
func (p *profile) verify(port string) error {
	db, err := sql.Open("mysql", "root@tcp(127.0.0.1:"+port+")/")
	if err != nil {
		return err
	}
	defer db.Close()
	if _, bad := p.drifted(db); len(bad) > 0 {
		return fmt.Errorf("profile %s was not applied:\n  %s", p.name, strings.Join(bad, "\n  "))
	}
	for _, n := range p.names() {
		fmt.Printf("profile: %s = %s\n", n, p.raw[n])
	}
	return nil
}

func sameValue(a, b string) bool {
	norm := func(s string) string {
		s = strings.ToUpper(strings.TrimSpace(s))
		switch s {
		case "ON", "TRUE":
			return "1"
		case "OFF", "FALSE":
			return "0"
		}
		// Numbers are compared exactly, in any notation ("1e+06" and
		// "1000000"): float64 cannot tell apart large integers, such as a
		// value that the server clamped to the maximum.
		if r, ok := new(big.Rat).SetString(s); ok {
			return r.RatString()
		}
		return s
	}
	return norm(a) == norm(b)
}
