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

// testerOverrides lists variables that mysql-tester sets on every session, so
// a global value from the profile never takes effect.
var testerOverrides = []string{
	"tidb_init_chunk_size",
	"tidb_max_chunk_size",
	"tidb_multi_statement_mode",
	"tidb_hash_join_concurrency",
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

func (p *profile) initSQL() string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "-- System variable profile: %s\n", p.name)
	for _, n := range p.names() {
		fmt.Fprintf(&sb, "SET GLOBAL `%s` = %s;\n", n, p.vars[n])
	}
	return sb.String()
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
	var bad []string
	for _, n := range p.names() {
		var name string
		var got sql.NullString
		if err := db.QueryRow("SHOW GLOBAL VARIABLES WHERE Variable_name = ?", n).Scan(&name, &got); err != nil {
			bad = append(bad, fmt.Sprintf("%s: %v", n, err))
			continue
		}
		if !sameValue(got.String, p.raw[n]) {
			bad = append(bad, fmt.Sprintf("%s: profile wants %s, server has %s", n, p.raw[n], got.String))
			continue
		}
		fmt.Printf("profile: %s = %s\n", n, got.String)
	}
	if len(bad) > 0 {
		return fmt.Errorf("profile %s was not applied:\n  %s", p.name, strings.Join(bad, "\n  "))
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
		// Integers are compared exactly: float64 cannot tell apart large
		// values, such as one that the server clamped to the maximum.
		if _, err := strconv.ParseInt(s, 10, 64); err == nil {
			return s
		}
		if _, err := strconv.ParseUint(s, 10, 64); err == nil {
			return s
		}
		if f, err := strconv.ParseFloat(s, 64); err == nil {
			return strconv.FormatFloat(f, 'g', -1, 64)
		}
		return s
	}
	return norm(a) == norm(b)
}
