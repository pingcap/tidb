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

// profiletest supports running the integration tests under a user-supplied
// profile of global system variables (run-tests.sh -p <profile>).
//
// Subcommands:
//
//	from-vars write a profile from SHOW GLOBAL VARIABLES output
//	init-sql  write an -initialize-sql-file that applies the profile
//	verify    check that a running server has the profile's values
//	restore   put back the profile's values that a test changed
//	list      name the tests of a directory, one per line
//	diff      compare results recorded under the profile with the default results
package main

import (
	"flag"
	"fmt"
	"os"
	"sort"
)

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	var err error
	switch os.Args[1] {
	case "from-vars":
		err = runFromVars(os.Args[2:])
	case "init-sql":
		err = runInitSQL(os.Args[2:])
	case "verify":
		err = runVerify(os.Args[2:])
	case "diff":
		err = runDiff(os.Args[2:])
	case "pin":
		err = runPin(os.Args[2:])
	case "restore":
		err = runRestore(os.Args[2:])
	case "list":
		err = runList(os.Args[2:])
	default:
		usage()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "profiletest:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: profiletest <from-vars|init-sql|verify|restore|list|diff|pin> [flags]")
	os.Exit(2)
}

func runFromVars(args []string) error {
	fs := flag.NewFlagSet("from-vars", flag.ExitOnError)
	inPath := fs.String("in", "", "file holding SHOW GLOBAL VARIABLES output")
	outPath := fs.String("out", "", "profile TOML file to write")
	_ = fs.Parse(args)
	if *inPath == "" || *outPath == "" {
		return fmt.Errorf("from-vars needs -in and -out")
	}
	data, err := os.ReadFile(*inPath)
	if err != nil {
		return err
	}
	vars := parseShowVariables(string(data))
	if len(vars) == 0 {
		return fmt.Errorf("%s holds no variables; expected SHOW GLOBAL VARIABLES output", *inPath)
	}
	toml, kept := profileFromVariables(vars)
	if err := os.WriteFile(*outPath, []byte(toml), 0o644); err != nil {
		return err
	}
	fmt.Printf("read %d variables, wrote %d settings to %s\n", len(vars), kept, *outPath)
	return nil
}

func runInitSQL(args []string) error {
	fs := flag.NewFlagSet("init-sql", flag.ExitOnError)
	profilePath := fs.String("profile", "", "profile TOML file")
	basePath := fs.String("base", "", "existing initialize SQL file to prepend")
	outPath := fs.String("out", "", "output SQL file")
	_ = fs.Parse(args)
	p, err := loadProfile(*profilePath)
	if err != nil {
		return err
	}
	for _, w := range p.warnings() {
		fmt.Fprintln(os.Stderr, "profiletest: warning:", w)
	}
	var base []byte
	if *basePath != "" {
		if base, err = os.ReadFile(*basePath); err != nil {
			return err
		}
	}
	return os.WriteFile(*outPath, append(base, p.initSQL()...), 0o644)
}

func runVerify(args []string) error {
	fs := flag.NewFlagSet("verify", flag.ExitOnError)
	profilePath := fs.String("profile", "", "profile TOML file")
	port := fs.String("port", "4000", "TiDB MySQL protocol port")
	_ = fs.Parse(args)
	p, err := loadProfile(*profilePath)
	if err != nil {
		return err
	}
	return p.verify(*port)
}

func runRestore(args []string) error {
	fs := flag.NewFlagSet("restore", flag.ExitOnError)
	profilePath := fs.String("profile", "", "profile TOML file")
	port := fs.String("port", "4000", "TiDB MySQL protocol port")
	after := fs.String("after", "", "the test that ran last, named when a value had to be restored")
	_ = fs.Parse(args)
	p, err := loadProfile(*profilePath)
	if err != nil {
		return err
	}
	return p.restore(*port, *after)
}

func runList(args []string) error {
	fs := flag.NewFlagSet("list", flag.ExitOnError)
	testDir := fs.String("t", "t", "directory of .test files")
	collationOnly := fs.Bool("collation-only", false, "list only the collation* tests")
	_ = fs.Parse(args)
	tests, err := listTests(*testDir, *collationOnly)
	if err != nil {
		return err
	}
	sort.Strings(tests)
	for _, test := range tests {
		fmt.Println(test)
	}
	return nil
}

func runDiff(args []string) error {
	fs := flag.NewFlagSet("diff", flag.ExitOnError)
	profilePath := fs.String("profile", "", "profile TOML file")
	testDir := fs.String("t", "t", "directory of .test files")
	baseDir := fs.String("baseline", "r", "directory of default .result files")
	actualDir := fs.String("actual", "", "directory of .result files recorded under the profile")
	testerLog := fs.String("tester-log", "", "mysql-tester output of the profile run, used to explain aborted tests")
	reportPath := fs.String("report", "", "markdown report to write")
	collationOnly := fs.Bool("collation-only", false, "with no test named, compare only the collation* tests")
	_ = fs.Parse(args)
	p, err := loadProfile(*profilePath)
	if err != nil {
		return err
	}
	tests := fs.Args()
	if len(tests) == 0 && *collationOnly {
		if tests, err = listTests(*testDir, true); err != nil {
			return err
		}
		if len(tests) == 0 {
			return fmt.Errorf("no collation test in %s to compare", *testDir)
		}
	}
	rep, err := diffSuite(p, *testDir, *baseDir, *actualDir, *testerLog, tests)
	if err != nil {
		return err
	}
	if *reportPath != "" {
		if err := os.WriteFile(*reportPath, []byte(rep.markdown()), 0o644); err != nil {
			return err
		}
	}
	fmt.Print(rep.summary())
	if *reportPath != "" {
		fmt.Println("report:", *reportPath)
	}
	if rep.failed() {
		return fmt.Errorf("results under profile %q differ from the default results", p.name)
	}
	return nil
}

func runPin(args []string) error {
	fs := flag.NewFlagSet("pin", flag.ExitOnError)
	profilePath := fs.String("profile", "", "profile TOML file")
	testDir := fs.String("t", "t", "directory of .test files")
	baseDir := fs.String("baseline", "r", "directory of default .result files; profile result files are written here")
	actualDir := fs.String("actual", "", "directory of .result files recorded under the profile")
	testerLog := fs.String("tester-log", "", "mysql-tester output of the profile run")
	collationOnly := fs.Bool("collation-only", false, "with no test named, expect a result only of the collation* tests")
	_ = fs.Parse(args)
	p, err := loadProfile(*profilePath)
	if err != nil {
		return err
	}
	tests := fs.Args()
	if len(tests) == 0 && *collationOnly {
		if tests, err = listTests(*testDir, true); err != nil {
			return err
		}
	}
	written, same, err := pinResults(p, *testDir, *baseDir, *actualDir, *testerLog, tests)
	if err != nil {
		return err
	}
	fmt.Printf("\nprofile %s: %d tests recorded\n", p.name, len(written)+len(same))
	fmt.Printf("  %7d  no row, error or warning difference from the default result, no file needed\n", len(same))
	fmt.Printf("  %7d  rows, errors or warnings differ from the default result, file written\n", len(written))
	for _, test := range written {
		fmt.Println("    " + profileResultPath(*baseDir, test, p.name))
	}
	return nil
}
