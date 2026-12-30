#!/usr/bin/env python3
"""Rust ports no program in Rust reaches, beside the places Go calls them.

    go-idle-ports.py GO_MASTER_TREE [CRATE_REGEX] [--all]

Prints code lines, function, place and the first Go product callers. The rows
are `go-copy-audit.py`'s `idle` kind; its list says that a port is idle, this
one says where Go uses it, which is where Rust may miss a step. Without `--all`
a port whose Go function another live Rust function cites is left out.
"""
import collections
import importlib.util
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
CALL = re.compile(r"\b([A-Za-z]\w*)\(")


def copy_audit():
    spec = importlib.util.spec_from_file_location("go_copy_audit", os.path.join(HERE, "go-copy-audit.py"))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def go_callers(root, wanted):
    """{flat name: [file:line]} of the calls in Go product code."""
    calls = collections.defaultdict(list)
    for d, _, names in os.walk(os.path.join(root, "pkg")):
        if "/mock" in d or "testkit" in d:
            continue
        for name in names:
            if not name.endswith(".go") or name.endswith("_test.go"):
                continue
            path = os.path.join(d, name)
            with open(path, errors="replace") as file:
                for number, line in enumerate(file, 1):
                    if line.startswith("func ") or line.lstrip().startswith("//"):
                        continue
                    for called in CALL.findall(line):
                        if called.lower() in wanted:
                            calls[called.lower()].append(f"{path[len(root) + 5:]}:{number}")
    return calls


def main():
    arguments = [a for a in sys.argv[1:] if not a.startswith("--")]
    if not arguments:
        sys.exit(__doc__)
    root = os.path.abspath(arguments[0])
    crates = re.compile(arguments[1] if len(arguments) > 1 else ".")
    rows = [(name, place, lines, live) for name, place, lines, live in copy_audit().idle_ports(root)
            if crates.search(name) and ("--all" in sys.argv or not live)]
    flat = lambda name: name.split("::")[1].replace("_", "").lower()
    calls = go_callers(root, {flat(name) for name, *_ in rows})
    for name, place, lines, live in sorted(rows):
        go = calls[flat(name)]
        print(f"{lines:4} {name} {place} <- {' '.join(go[:3])} ({len(go)})" + (f" live: {live[0]}" if live else ""))
    print(f"{len(rows)} idle ports")


if __name__ == "__main__":
    main()
