#!/usr/bin/env python3
"""Go failpoint audit: every failpoint a ported Go package declares has a
`tidb_failpoint` site under Go's full path.

A crate ports the Go packages its modules claim (the first Go file or
package their `//!` docs name, as go-port-census.py reads them). For each
such package, every `failpoint.Inject` / `InjectCall` / `InjectContext` /
`Eval` / `EvalContext` / `Enabled` name in its non-test Go files is
expected, as the string `github.com/pingcap/tidb/<pkg>/<name>` (the name as
written for the runtime `Eval` / `EvalContext`), somewhere in
the workspace's non-test Rust sources (the port may live in a sibling
crate). A missing one is a Go test hook the port cannot be driven through.

Usage: go-failpoint-audit.py [--go-root DIR] [--list] [--check | --update]

--check fails when the missing count exceeds go-failpoint-audit.baseline
(a ratchet: a newly ported package must bring its failpoints); --update
records the current count.
"""
import collections
import importlib.util
import json
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BASELINE = os.path.join(ROOT, "scripts", "go-failpoint-audit.baseline")

spec = importlib.util.spec_from_file_location(
    "census", os.path.join(ROOT, "scripts", "go-port-census.py")
)
census = importlib.util.module_from_spec(spec)
spec.loader.exec_module(census)

FAILPOINT = re.compile(
    r'failpoint\.(Inject|InjectCall|InjectContext|Eval|EvalContext|Enabled)\(\s*(?:ctx\s*,\s*)?"([^"]+)"'
)
# failpoint-ctl rewrites only the marker functions, prefixing the name with
# the package path (`_curpkg_`); the runtime `Eval` / `EvalContext` take the
# name as written.
MARKERS = {"Inject", "InjectCall", "InjectContext"}


def claimed_packages():
    """Go package dirs the crates' modules claim."""
    packages = set()
    for _crate, path in census.rust_files():
        if census.is_test_path(path):
            continue
        try:
            lines = open(path, encoding="utf-8").read().splitlines()
        except UnicodeDecodeError:
            continue
        first = []
        for l in lines[:80]:
            t = l.lstrip()
            if not t.startswith("//!"):
                if first:
                    break
                continue
            if t.rstrip() == "//!" and first:
                break
            first.append(t)
        doc = "\n".join(first)
        f = census.GO_FILE.search(doc)
        p = census.GO_PKG.search(doc)
        if f:
            packages.add(os.path.dirname(f.group(1)))
        elif p:
            packages.add(p.group(1))
    return packages


def go_failpoints(go_root, package):
    names = set()
    directory = os.path.join(go_root, package)
    if not os.path.isdir(directory):
        return names
    for name in os.listdir(directory):
        if not name.endswith(".go") or name.endswith("_test.go"):
            continue
        try:
            text = open(os.path.join(directory, name), encoding="utf-8").read()
        except UnicodeDecodeError:
            continue
        names.update((function in MARKERS, name) for function, name in FAILPOINT.findall(text))
    return names


def rust_text():
    parts = []
    for _crate, path in census.rust_files():
        if census.is_test_path(path):
            continue
        try:
            parts.append(census.strip_cfg_test(open(path, encoding="utf-8").read()))
        except UnicodeDecodeError:
            continue
    return "\n".join(parts)


def main():
    args = sys.argv[1:]
    go_root = os.path.dirname(ROOT)
    if "--go-root" in args:
        go_root = args[args.index("--go-root") + 1]
    text = rust_text()
    missing = collections.defaultdict(list)
    total = 0
    for package in sorted(claimed_packages()):
        for marker, name in sorted(go_failpoints(go_root, package), key=lambda entry: entry[1]):
            total += 1
            path = f"github.com/pingcap/tidb/{package}/{name}" if marker else name
            if path not in text:
                missing[package].append(name)
    count = sum(len(v) for v in missing.values())
    if "--list" in args:
        for package, names in sorted(missing.items(), key=lambda kv: -len(kv[1])):
            print(f"{package} ({len(names)}): {', '.join(names)}")
    if "--update" in args:
        with open(BASELINE, "w") as handle:
            json.dump({"missing": count}, handle)
            handle.write("\n")
        print(f"go-failpoint-audit: baseline {count} missing of {total}")
        return 0
    if "--check" in args:
        baseline = json.load(open(BASELINE))["missing"]
        if count > baseline:
            print(f"go-failpoint-audit: missing grew {baseline} -> {count}", file=sys.stderr)
            return 1
        print(f"go-failpoint-audit: {count} missing of {total}, none above baseline")
        return 0
    print(f"go-failpoint-audit: {count} missing of {total} failpoints in claimed packages")
    return 0


if __name__ == "__main__":
    sys.exit(main())
