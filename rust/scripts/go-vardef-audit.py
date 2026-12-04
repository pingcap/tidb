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
"""Go `pkg/sessionctx/vardef/tidb_vars.go` against `tidb-vardef`.

Usage: go-vardef-audit.py <go-master-tree> [--check | --update]

Two lists, matched without guessing name conversions:
  1. sysvar names: every Go `Xxx = "tidb_..."` string constant whose value
     no `tidb-vardef` string constant carries;
  2. defaults: for each name both sides have, Go `DefXxx` (for the constant
     `Xxx`) against Rust `DEF_YYY` (for the constant `YYY` with the same
     value), when both are plain literals (bool, integer, float, string).
--check fails when either count exceeds go-vardef-audit.baseline (a
ratchet); --update records the current counts.
"""

import json
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
VARDEF = os.path.join(ROOT, "crates", "tidb-vardef", "src")

GO_NAME = re.compile(r'^\s*([A-Z][A-Za-z0-9_]*)\s*=\s*"(tidb_[a-z0-9_]+)"', re.M)
GO_DEF = re.compile(r"^\s*(Def[A-Za-z0-9_]*)\s*=\s*(.+?)\s*(?://.*)?$", re.M)
RS_NAME = re.compile(r'pub const ([A-Z][A-Z0-9_]*): &str =\s*"(tidb_[a-z0-9_]+)";')
RS_DEF = re.compile(r"pub const (DEF_[A-Z0-9_]+): [^=]+=\s*(.+?);", re.S)


def literal(text):
    """A plain literal's normalized value, or None for an expression."""
    text = text.strip()
    if text in ("true", "false"):
        return text
    if re.fullmatch(r"-?\d+", text.replace("_", "")):
        return str(int(text.replace("_", "")))
    if re.fullmatch(r"-?\d+\.\d*(e-?\d+)?", text.replace("_", "")):
        return repr(float(text.replace("_", "")))
    if re.fullmatch(r'"(?:[^"\\]|\\.)*"', text):
        return text
    return None


def main():
    args = sys.argv[1:]
    if not args or args[0].startswith("--"):
        print(__doc__)
        sys.exit(2)
    go = open(os.path.join(args[0], "pkg", "sessionctx", "vardef", "tidb_vars.go"), encoding="utf-8").read()
    rust = "".join(
        open(os.path.join(VARDEF, name), encoding="utf-8").read()
        for name in sorted(os.listdir(VARDEF))
        if name.endswith(".rs")
    )

    go_names = dict(GO_NAME.findall(go))  # Go const -> sysvar name
    go_defs = dict(GO_DEF.findall(go))  # DefXxx -> expression
    rs_names = {value: const for const, value in RS_NAME.findall(rust)}  # name -> RUST_CONST
    rs_defs = dict(RS_DEF.findall(rust))

    missing = sorted(
        f"- `{name}` (Go `{const}`)" for const, name in go_names.items() if name not in rs_names
    )
    mismatched = []
    compared = 0
    for const, name in sorted(go_names.items()):
        go_def = go_defs.get("Def" + const)
        rust_const = rs_names.get(name)
        if go_def is None or rust_const is None:
            continue
        rust_def = rs_defs.get("DEF_" + rust_const)
        if rust_def is None:
            continue
        go_value, rust_value = literal(go_def), literal(rust_def)
        if go_value is None or rust_value is None:
            continue
        compared += 1
        if go_value != rust_value:
            mismatched.append(f"- `{name}`: Go `Def{const}` = {go_value}, Rust `DEF_{rust_const}` = {rust_value}")

    counts = {"missing_names": len(missing), "default_mismatches": len(mismatched)}
    baseline_path = os.path.join(ROOT, "scripts", "go-vardef-audit.baseline")
    if "--update" in args:
        with open(baseline_path, "w") as handle:
            json.dump(counts, handle, indent=1, sort_keys=True)
            handle.write("\n")
        print(f"go-vardef-audit: baseline {counts}")
        return
    if "--check" in args:
        baseline = json.load(open(baseline_path))
        grown = {k: (baseline.get(k, 0), v) for k, v in counts.items() if v > baseline.get(k, 0)}
        if grown:
            for k, (was, now) in sorted(grown.items()):
                print(f"go-vardef-audit: {k} grew {was} -> {now}")
            sys.exit(1)
        print(f"go-vardef-audit: {counts}, none above baseline")
        return
    print(f"## 1. Go sysvar names tidb-vardef lacks ({len(missing)})\n")
    print("\n".join(missing))
    print(f"\n## 2. Literal defaults that differ ({len(mismatched)} of {compared} compared)\n")
    print("\n".join(mismatched))


if __name__ == "__main__":
    main()
