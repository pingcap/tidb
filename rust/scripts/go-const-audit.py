#!/usr/bin/env python3
# Copyright 2026 PingCAP, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Constants the Rust tree defines more than once where Go defines them once.

Usage: go-const-audit.py <go-master-tree> [--update]

Two rules, both over non-test code:

  copied  a constant of the same name and the same literal value in several
          files, when at most one Go package defines that name. One crate owns
          it, as one Go package does; the others name the owner's.
  mysql   a constant with a literal value outside tidb-mysql and tidb-errno,
          whose name (folded) is one of theirs. Name theirs.

A constant whose value is another constant (`= tidb_mysql::...`) is no copy.

`docs/parity/go-const.tsv` lists the ones that remain: rule, name, files. The
audit fails on one that is not listed and on a listed one that is gone;
`--update` rewrites the list and refuses to let it grow.
"""

import collections
import os
import re
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LEDGER = os.path.join(ROOT, "docs", "parity", "go-const.tsv")
OWNERS = ("crates/tidb-mysql/", "crates/tidb-errno/")
TEST_FILE = re.compile(r"/(tests?|benches|testdata|examples)/|/tests?_|_tests?(_\w+)?\.rs$|/tests?\.rs$|_test_source|test_util|testkit|/mock|tidb-dxf-testutil|coretestsdk")
TEST_MODULE = re.compile(r"^#\[cfg\((?:test|all\(test[^\n]*)\)\]\n(?:#\[[^\n]*\]\n)*(?:pub(?:\([a-z]+\))? )?mod \w+ \{.*?^\}\n", re.M | re.S)
CONST = re.compile(r"^ *(?:pub(?:\([^)]*\))? )?(?:const|static) ([A-Za-z]\w*): ([^=;]+)=\s*([^;]+);", re.M)
LITERAL = re.compile(r'^(?:b?"[^"]*"|true|false|[-+*/<() \d_.xa-fA-FiuszeE]+|(?:std::time::|core::time::)?Duration::from_\w+\([\d_ *]+\))$')
GO_CONST = re.compile(r"(?m)^(?:\t|const |var )(\w+)(?:\s+[\w.*\[\]]+)?\s*=\s*\S")


def read(path):
    with open(path, encoding="utf-8", errors="replace") as handle:
        return handle.read()


def fold(name):
    return name.replace("_", "").lower()


def value(text):
    """A literal's value, so `1 << 20` and `1048576` are one."""
    text = re.sub(r"\s+", " ", text.strip()).replace("std::time::", "").replace("core::time::", "")
    if text[:1] in 'b"' or not re.search(r"\d", text) or "Duration" in text:
        return text
    plain = re.sub(r"(?<=[\da-fA-F])_?(?:[iu](?:8|16|32|64|128|size)|f64|f32)\b", "", text).replace("_", "")
    if not re.fullmatch(r"[-+*/<() \d.xa-fA-FeE]+", plain):
        return text
    try:
        return repr(eval(plain, {"__builtins__": {}}))  # digits and operators only
    except Exception:
        return text


def go_packages(tree):
    """Folded constant name -> the Go packages that define it."""
    found = collections.defaultdict(set)
    for top in ("pkg", "br/pkg", "dumpling", "lightning", "cmd"):
        for directory, _, files in os.walk(os.path.join(tree, top)):
            for name in files:
                if name.endswith(".go") and not name.endswith("_test.go"):
                    for match in GO_CONST.finditer(read(os.path.join(directory, name))):
                        found[fold(match.group(1))].add(directory)
    return found


def constants():
    listed = subprocess.run(["git", "ls-files", "--cached", "--others", "--exclude-standard", "crates/*.rs"],
                            cwd=ROOT, capture_output=True, text=True, check=True).stdout.split()
    for path in listed:
        full = os.path.join(ROOT, path)
        if TEST_FILE.search(path) or not os.path.exists(full):
            continue
        for match in CONST.finditer(TEST_MODULE.sub("", read(full))):
            text = match.group(3).strip()
            if LITERAL.match(re.sub(r"\s+", " ", text)):
                yield path, match.group(1), value(text)


def findings(tree):
    go = go_packages(tree)
    rust = list(constants())
    owned = {fold(name) for path, name, _ in rust if path.startswith(OWNERS)}
    for owner in OWNERS:
        for directory, _, files in os.walk(os.path.join(ROOT, owner)):
            for name in files:
                if name.endswith(".rs"):
                    owned.update(fold(m) for m in re.findall(r"(?m)^\s*(?:pub const )?((?:Err|Type|Client|Server|Max|Com)[A-Z]\w+)(?:: \w+)? *= *\d", read(os.path.join(directory, name))))
    groups = collections.defaultdict(set)
    result = set()
    for path, name, literal in rust:
        if path.startswith(OWNERS):
            continue
        groups[name, literal].add(path)
        # Go's package may have an error of an error code's name.
        if fold(name) in owned and len(name) > 6 and not (name.startswith("ERR_") and '"' in str(literal)):
            result.add(("mysql", name, path))
    for (name, _), paths in groups.items():
        if len(paths) > 1 and len(go.get(fold(name), ())) <= 1:
            result.add(("copied", name, " ".join(sorted(paths))))
    return result


def main():
    arguments = [a for a in sys.argv[1:] if not a.startswith("--")]
    if len(arguments) != 1:
        sys.exit(__doc__)
    now = findings(arguments[0])
    known = set()
    if os.path.exists(LEDGER):
        known = {tuple(line.split("\t")) for line in read(LEDGER).splitlines() if line and not line.startswith("#")}
    if "--update" in sys.argv:
        if known and len(now) > len(known):
            sys.exit(f"go-const-audit: {len(now)} constants, {len(known)} listed: merge the new ones")
        with open(LEDGER, "w", encoding="utf-8") as handle:
            handle.write("# Constants defined more than once where Go defines them once (scripts/go-const-audit.py).\n")
            handle.writelines("\t".join(row) + "\n" for row in sorted(now))
        print(f"go-const-audit: {len(now)} listed")
        return
    new, gone = sorted(now - known), sorted(known - now)
    for rule, name, where in new:
        print(f"new {rule}: {name} in {where}")
    for rule, name, where in gone:
        print(f"gone (run --update): {rule} {name} {where}")
    if new or gone:
        sys.exit(1)
    print(f"go-const-audit: {len(now)} known, none new")


if __name__ == "__main__":
    main()
