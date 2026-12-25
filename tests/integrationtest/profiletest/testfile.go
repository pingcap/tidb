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
	"fmt"
	"os"
	"strings"
)

// stmt is one entry of a .test file that mysql-tester echoes into the result
// file: a query, or the text of an --echo command.
type stmt struct {
	// echo is the exact text written to the result file before the output.
	echo string
	// query is the text without the delimiter that ends it.
	query string
	// line is the line of the .test file where the statement ends.
	line int
	// isEcho marks an --echo command, which has no output of its own.
	isEcho bool
	// sorted is set when --sorted_result precedes the query.
	sorted bool
	// hasUnechoed is set when queries that are not echoed (query log disabled,
	// or inside a concurrent block) follow this statement. Their output cannot
	// be told apart from this statement's own.
	hasUnechoed bool
}

// testerCommands are the mysql-tester command names. A statement whose first
// word is one of these is a command, not a query, even without a "--" prefix.
var testerCommands = map[string]bool{}

// queryCommands are the mysql-tester commands that run SQL themselves.
var queryCommands = map[string]bool{
	"query": true, "eval": true, "query_vertical": true, "query_horizontal": true,
	"send": true, "reap": true, "send_eval": true, "single_query": true,
}

func init() {
	for _, c := range strings.Fields(`connection query connect sleep real_sleep inc dec source
		disconnect let echo while end system result require save_master_pos sync_with_master
		sync_slave_with_master error send reap dirty_close replace_result replace_column ping
		eval eval_result enable_query_log disable_query_log enable_result_log disable_result_log
		enable_connect_log disable_connect_log wait_for_slave_to_stop enable_warnings
		disable_warnings enable_info disable_info enable_session_track_info
		disable_session_track_info enable_metadata disable_metadata exec execw delimiter
		disable_abort_on_error enable_abort_on_error vertical_results horizontal_results
		query_vertical query_horizontal sorted_result lowercase_result start_timer end_timer
		character_set disable_ps_protocol enable_ps_protocol disable_reconnect enable_reconnect
		if disable_parsing enable_parsing replace_regex replace_numeric_round remove_file
		file_exists write_file copy_file perl die exit skip chmod append_file cat_file diff_files
		send_quit change_user mkdir rmdir list_files list_files_write_file list_files_append_file
		send_shutdown shutdown_server result_format move_file remove_files_wildcard send_eval
		output reset_connection single_query begin_concurrent end_concurrent
		wait_tiflash_replica_ready`) {
		testerCommands[c] = true
	}
}

// loadStmts returns the statements of a .test file that are echoed into its
// result file, in order. It follows mysql-tester's own loader so that the
// echoed text matches byte for byte.
func loadStmts(path string) ([]stmt, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var (
		stmts      []stmt
		delimiter  = ";"
		buffer     string
		queryLog   = true
		concurrent bool
		sorted     bool
	)
	add := func(text string, line int) {
		cmd, arg := splitCommand(text, delimiter)
		switch {
		case len(text) < 3:
		case !testerCommands[cmd]:
			if queryLog && !concurrent {
				stmts = append(stmts, stmt{echo: text + "\n", query: strings.TrimSuffix(text, delimiter), line: line, sorted: sorted})
			} else if len(stmts) > 0 {
				stmts[len(stmts)-1].hasUnechoed = true
			}
			sorted = false
		case cmd == "echo":
			if !concurrent {
				stmts = append(stmts, stmt{echo: strings.TrimSpace(arg) + "\n", line: line, isEcho: true})
			}
		case queryCommands[cmd]:
			// These run SQL whose output is recorded; treat it like an
			// unechoed query so that it is compared strictly.
			if len(stmts) > 0 {
				stmts[len(stmts)-1].hasUnechoed = true
			}
		case cmd == "sorted_result":
			sorted = true
		case cmd == "enable_query_log":
			queryLog = true
		case cmd == "disable_query_log":
			queryLog = false
		case cmd == "begin_concurrent":
			concurrent = true
		case cmd == "end_concurrent":
			concurrent = false
		}
	}
	for i, raw := range strings.Split(string(data), "\n") {
		s := strings.TrimSpace(raw)
		switch {
		case strings.HasPrefix(s, "#"), s == "":
			continue
		case strings.HasPrefix(s, "--"):
			body := s[2:]
			if strings.HasPrefix(body, " ") {
				body = strings.TrimPrefix(s, "-- ")
			}
			cmd, arg := splitCommand(body, delimiter)
			if cmd == "delimiter" {
				if f := strings.Fields(arg); len(f) > 0 {
					delimiter = f[0]
				}
				continue
			}
			if len(s) >= 3 {
				add(body, i+1)
			}
			continue
		case strings.HasPrefix(strings.ToLower(s), "delimiter "):
			if f := strings.Fields(s); len(f) > 1 {
				delimiter = f[1]
			}
			continue
		}
		if buffer != "" {
			buffer += "\n"
		}
		buffer += s
		if idx := strings.LastIndex(buffer, delimiter); idx != -1 {
			add(strings.TrimSpace(buffer[:idx+len(delimiter)]), i+1)
			buffer = buffer[idx+len(delimiter):]
		}
		if strings.HasPrefix(strings.TrimSpace(buffer), "#") {
			buffer = ""
		}
	}
	if buffer != "" {
		return nil, fmt.Errorf("%s: unterminated statement %q", path, buffer)
	}
	return stmts, nil
}

// splitCommand returns the lower-cased first word of s, as mysql-tester
// delimits it, and the rest of s.
func splitCommand(s, delimiter string) (cmd, arg string) {
	i := 0
	for ; i < len(s); i++ {
		if s[i] == '(' || s[i] == ' ' || s[i] == '\n' || strings.HasPrefix(s[i:], delimiter) {
			break
		}
	}
	return strings.ToLower(s[:i]), s[i:]
}

// segments is a result file split by statement.
type segments struct {
	// prefix is the output before the first echoed statement. Queries that run
	// with the query log disabled at the top of a test write here.
	prefix string
	// outputs holds the output of each statement.
	outputs []string
	// ambiguous marks statements whose boundary is uncertain: the statement's
	// text appears again, at the start of a line, inside its own output. A
	// result row that equals the statement's text was then taken for its echo,
	// or the reverse.
	ambiguous []bool
}

// segment splits a result file into the output of each statement. ok is false
// if a statement's echo cannot be found in order.
func segment(result string, stmts []stmt) (seg segments, ok bool) {
	seg.outputs = make([]string, len(stmts))
	seg.ambiguous = make([]bool, len(stmts))
	starts := make([]int, len(stmts))
	pos := 0
	for i, s := range stmts {
		at := findAtLineStart(result, s.echo, pos)
		if at < 0 {
			return segments{}, false
		}
		starts[i] = at
		pos = at + len(s.echo)
	}
	if len(stmts) == 0 {
		seg.prefix = result
		return seg, true
	}
	seg.prefix = result[:starts[0]]
	// When a statement's text is at the start of more lines than there are
	// statements with that text, some of those lines are output, and any of
	// them may have been taken for an echo. The search in a statement's own
	// output below does not see that when the same statement follows again.
	extra := map[string]bool{}
	wanted := map[string]int{}
	for _, s := range stmts {
		wanted[s.echo]++
	}
	for echo, n := range wanted {
		extra[echo] = countAtLineStart(result, echo) > n
	}
	for i, s := range stmts {
		end := len(result)
		if i+1 < len(stmts) {
			end = starts[i+1]
		}
		begin := starts[i] + len(s.echo)
		seg.outputs[i] = result[begin:end]
		// Search from the end of the echo's last line so that a match right
		// after the echo counts as being at a line start.
		seg.ambiguous[i] = extra[s.echo] || findAtLineStart(result[:end], s.echo, begin) >= 0
	}
	return seg, true
}

func countAtLineStart(text, needle string) int {
	n := 0
	for at := findAtLineStart(text, needle, 0); at >= 0; at = findAtLineStart(text, needle, at+len(needle)) {
		n++
	}
	return n
}

func findAtLineStart(text, needle string, from int) int {
	for from <= len(text) {
		i := strings.Index(text[from:], needle)
		if i < 0 {
			return -1
		}
		at := from + i
		if at == 0 || text[at-1] == '\n' {
			return at
		}
		from = at + 1
	}
	return -1
}
