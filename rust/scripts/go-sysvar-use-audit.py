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
"""System variables Go acts on and Rust never reads.

Usage: go-sysvar-use-audit.py <go-master-tree> [--list]

For every entry of Go's `pkg/sessionctx/variable/sysvar.go`: the session fields
its hooks set (`s.Field = ...`) and the `vardef` globals they store. When Go
code outside the variable packages reads one of them, some Rust code outside
tidb-variable and tidb-vardef has to read the setting too: by its SQL name, its
constant, its field or global, or an accessor of `SessionVars` that reads one of
those. A setting nobody reads can be SET and shown and changes nothing.

A `vardef` global has one definition: a second static of its name in another
crate is a copy that SET does not reach.

`docs/parity/go-sysvar-use.tsv` lists the known ones with the reason. The audit
fails on a variable that is not listed, and on a listed one that is read now.
"""

import collections
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LEDGER = os.path.join(ROOT, "docs", "parity", "go-sysvar-use.tsv")
DEFINING = ("tidb-variable", "tidb-vardef", "tidb-sem", "tidb-sem-v2", "tidb-config")
TEST_FILE = re.compile(r"(^|/)(tests?|testdata|benches)/|(^|/)tests?_|_tests?(_source)?\.rs$|/tests\.rs$|upgrade_def|bootstrap")
TEST_MODULE = re.compile(r"^#\[cfg\((?:test|all\(test[^\n]*)\)\]\n(?:#\[[^\n]*\]\n)*(?:pub(?:\([a-z]+\))? )?mod \w+ \{.*?^\}\n", re.M | re.S)


def read(path):
    with open(path, encoding="utf-8", errors="replace") as handle:
        return handle.read()


# Go has both: `kv.TxnEntrySizeLimit` is the config's, `vardef.TxnEntrySizeLimit`
# the variable's.
TWO_IN_GO = {"TXN_ENTRY_SIZE_LIMIT"}


def fold(name):
    return name.replace("_", "").lower()


def go_variables(tree):
    """SQL name -> (constant, the fields and globals its hooks write)."""
    package = os.path.join(tree, "pkg", "sessionctx")
    constants = {}
    for name in ("tidb_vars.go", "sysvar.go"):
        constants.update(re.findall(r'^\s*([A-Z]\w*)\s*=\s*"([a-z_0-9]+)"', read(os.path.join(package, "vardef", name)), re.M))
    found = {}
    entries = re.split(r"\n\t\{(?=\s*Scope:)", read(os.path.join(package, "variable", "sysvar.go")))
    for entry in entries[1:]:
        named = re.search(r'Name:\s*(?:vardef\.(\w+)|"(\w+)")', entry)
        name = named and (constants.get(named.group(1)) if named.group(1) else named.group(2))
        if not name:
            continue
        written = re.findall(r"\bs(?:v|vars)?\.(?:\w+\.)*([A-Z]\w*)\s*=[^=]", entry)
        written += re.findall(r"\bvardef\.(\w+)\.(?:Store|Swap)\(", entry)
        constant, targets = found.setdefault(name, (named.group(1) or name, set()))
        targets.update(written)
    return found


def go_reads(tree):
    reads = collections.Counter()
    for base in ("pkg", "br", "cmd", "lightning"):
        for directory, _, files in os.walk(os.path.join(tree, base)):
            if re.search(r"/sessionctx/(variable|vardef)|testkit", directory):
                continue
            for name in files:
                if name.endswith(".go") and not name.endswith("_test.go"):
                    text = re.sub(r"//.*", "", read(os.path.join(directory, name)))
                    reads.update(re.findall(r"\.([A-Z]\w*)", text))
    return reads


def rust_words(globals_):
    """The words of the code that may read a setting, and the copies of `globals_`."""
    words, copies = set(), []
    for base in ("crates", "third_party"):
        for directory, _, files in os.walk(os.path.join(ROOT, base)):
            for name in files:
                path = os.path.relpath(os.path.join(directory, name), ROOT)
                parts = path.split(os.sep)
                if not name.endswith(".rs") or parts[1] in DEFINING or TEST_FILE.search(path) or "target" in parts:
                    continue
                text = TEST_MODULE.sub("", read(os.path.join(ROOT, path)))
                text = re.sub(r"(?m)//.*$", "", text)
                words.update(fold(word) for word in re.findall(r"\w+", text))
                copies += [
                    f"{path}: static {name} is tidb-vardef's, use that one"
                    for name in re.findall(r"\bstatic (\w+)\s*:", text)
                    if name in globals_ and name not in TWO_IN_GO
                ]
    return words, copies


def accessors():
    """What a tidb-variable or tidb-vardef function's body names -> the function."""
    found = collections.defaultdict(set)
    for crate in ("tidb-variable", "tidb-vardef"):
        for directory, _, files in os.walk(os.path.join(ROOT, "crates", crate, "src")):
            for name in files:
                if not name.endswith(".rs"):
                    continue
                for head, function, body in re.findall(
                    r"^( *)pub (?:const )?fn (\w+)[^{;]*\{\n(.*?)^\1\}", read(os.path.join(directory, name)), re.M | re.S
                ):
                    for word in re.findall(r"\w{5,}", body):
                        found[fold(word)].add(fold(function))
    return found


def main():
    args = sys.argv[1:]
    if not args or args[0].startswith("--"):
        print(__doc__)
        sys.exit(2)
    variables = go_variables(args[0])
    reads, through = go_reads(args[0]), accessors()
    globals_ = set(re.findall(r"^pub static (\w+)", read(os.path.join(ROOT, "crates", "tidb-vardef", "src", "lib.rs")), re.M))
    words, copies = rust_words(globals_)
    unread = {}
    for name, (constant, targets) in sorted(variables.items()):
        used = sorted(target for target in targets if reads[target])
        if not used:
            continue
        keys = {fold(name), fold(constant)} | {fold(target) for target in targets}
        keys |= {function for key in keys for function in through.get(key, ())}
        if not keys & words:
            unread[name] = used
    if "--list" in args:
        for name, used in unread.items():
            print(f"{name}\tGo reads {', '.join(used)}")
        return
    known = dict(line.split("\t", 1) for line in read(LEDGER).splitlines() if line and not line.startswith("#"))
    bad = copies + [f"{name}: Go reads {', '.join(used)}, no Rust code does" for name, used in unread.items() if name not in known]
    bad += [f"{name}: read now, remove it from {os.path.basename(LEDGER)}" for name in sorted(set(known) - set(unread))]
    if bad:
        print("\n".join("go-sysvar-use-audit: " + line for line in bad))
        sys.exit(1)
    print(f"go-sysvar-use-audit: {len(variables)} variables, {len(unread)} known to be read by nobody")


if __name__ == "__main__":
    main()
