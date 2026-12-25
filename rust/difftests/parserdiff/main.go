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

// Command parserdiff answers for Go's parser. Each input line is one SQL text
// in hex; each output line is `A` and the restored statements, `E` and the
// error, `R` and the restore error, or `X` and the panic, then the warnings,
// all in hex.
package main

import (
	"bufio"
	"encoding/hex"
	"fmt"
	"os"
	"runtime"
	"strings"
	"sync"

	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/format"
	_ "github.com/pingcap/tidb/pkg/types/parser_driver"
)

func answer(p *parser.Parser, sql string) (kind, text string, warns []error) {
	defer func() {
		if r := recover(); r != nil {
			kind, text = "X", fmt.Sprint(r)
		}
	}()
	stmts, warns, err := p.ParseSQL(sql)
	if err != nil {
		return "E", err.Error(), nil
	}
	restored := make([]string, 0, len(stmts))
	for _, stmt := range stmts {
		var sb strings.Builder
		if err := stmt.Restore(format.NewRestoreCtx(format.DefaultRestoreFlags, &sb)); err != nil {
			return "R", err.Error(), warns
		}
		restored = append(restored, sb.String())
	}
	return "A", strings.Join(restored, ";;"), warns
}

func main() {
	var lines []string
	in := bufio.NewScanner(os.Stdin)
	in.Buffer(nil, 1<<26)
	for in.Scan() {
		sql, err := hex.DecodeString(in.Text())
		if err != nil {
			panic(err)
		}
		lines = append(lines, string(sql))
	}
	answers := make([]string, len(lines))
	workers := runtime.GOMAXPROCS(0)
	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p := parser.New()
			for i := w; i < len(lines); i += workers {
				kind, text, warns := answer(p, lines[i])
				if kind == "X" {
					p = parser.New()
				}
				line := kind + " " + hex.EncodeToString([]byte(text))
				for _, warn := range warns {
					line += " " + hex.EncodeToString([]byte(warn.Error()))
				}
				answers[i] = line
			}
		}()
	}
	wg.Wait()
	out := bufio.NewWriter(os.Stdout)
	defer out.Flush()
	for _, line := range answers {
		fmt.Fprintln(out, line)
	}
}
