#!/usr/bin/env python3
"""Blocking ratchet: thread-blocking waits in code that runs on goroutines.

A goroutine shares its worker thread with the goroutines placed beside it.
A wait that blocks the thread (a std or crossbeam channel, a std condvar,
thread::sleep, joining a scoped thread) stalls all of them, and deadlocks
when one of them holds what the waiter needs (the read_only sysbench hang,
rust/docs/goroutine-runtime-execplan.md). Go's waits park the goroutine;
the port's are tidb_goruntime::{chan, select!, sync, sleep}.

Counts each primitive in production code (test files and test modules
excluded) outside tidb-goruntime and the crates it depends on.

Usage: go-blocking-audit.py [--list KIND] [--check | --update]
--check fails when a kind's count exceeds go-blocking-audit.baseline;
--update records the current counts after conversions.
"""
import json
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CRATES = os.path.join(ROOT, "crates")
BASELINE = os.path.join(ROOT, "scripts", "go-blocking-audit.baseline")
# tidb-goruntime implements the goroutine-aware waits on these; the crates
# it depends on cannot use it.
EXEMPT = {"tidb-goruntime", "tidb-hack", "tidb-dev-unify"}

KINDS = {
    "crossbeam_channel": re.compile(r"\bcrossbeam_channel::"),
    "std_mpsc": re.compile(r"\bstd::sync::mpsc\b|\bstd::sync::\{[^}]*\bmpsc\b"),
    "std_condvar": re.compile(r"\bstd::sync::(?:Condvar|Barrier)\b|\bstd::sync::\{[^}]*\b(?:Condvar|Barrier)\b"),
    "thread_sleep": re.compile(r"\bthread::sleep\("),
    "thread_scope": re.compile(r"(?<!tidb_goruntime::)\bthread::scope\("),
    "futures_block_on": re.compile(r"\bfutures(?:_executor)?::executor::block_on\b|\bexecutor::block_on\("),
}


MULTILINE_IMPORTS = {
    "std_mpsc": re.compile(r"\bstd::sync::\{(?:[^{}]|\{[^{}]*\})*?\bmpsc\b"),
    "std_condvar": re.compile(r"\bstd::sync::\{(?:[^{}]|\{[^{}]*\})*?\b(?:Condvar|Barrier)\b"),
}


def is_test_path(path):
    parts = path.split(os.sep)
    name = parts[-1]
    return (
        "tests" in parts
        or "benches" in parts
        or "examples" in parts
        or name.startswith("test")
        or name == "benchmarks.rs"
        or name.endswith("_test.rs")
        or name.endswith("_tests.rs")
    )


def production_lines(text):
    """The file's lines outside `#[cfg(test)]` items and comments."""
    lines = text.split("\n")
    out = []
    skip_depth = None
    depth = 0
    pending_test = False
    for line in lines:
        stripped = line.strip()
        if skip_depth is None and stripped.startswith("#[cfg(test)]"):
            pending_test = True
            continue
        opens, closes = line.count("{"), line.count("}")
        if pending_test and skip_depth is None:
            if opens:
                skip_depth = depth
                pending_test = False
            elif stripped.endswith(";"):
                pending_test = False
                depth += opens - closes
                continue
        depth += opens - closes
        if skip_depth is not None:
            if depth <= skip_depth:
                skip_depth = None
            continue
        if stripped.startswith("//"):
            continue
        out.append(line)
    return out


def scan():
    hits = {kind: [] for kind in KINDS}
    for crate in sorted(os.listdir(CRATES)):
        if crate in EXEMPT:
            continue
        base = os.path.join(CRATES, crate)
        for dirpath, _, files in os.walk(base):
            if "/target" in dirpath:
                continue
            for name in files:
                if not name.endswith(".rs"):
                    continue
                path = os.path.join(dirpath, name)
                rel = os.path.relpath(path, CRATES)
                if is_test_path(rel):
                    continue
                text = open(path, encoding="utf-8").read()
                lines = production_lines(text)
                for number, line in enumerate(lines, 1):
                    for kind, pattern in KINDS.items():
                        if pattern.search(line):
                            hits[kind].append(rel)
                # An import spread over lines (`use std::sync::{\n mpsc, ...}`)
                # escapes the per-line patterns; it hid a std channel that a
                # goroutine then blocked its worker on.
                joined = "\n".join(lines)
                for kind, pattern in MULTILINE_IMPORTS.items():
                    for found in pattern.finditer(joined):
                        if "\n" in found.group(0):
                            hits[kind].append(rel)
    return hits


def main():
    args = sys.argv[1:]
    hits = scan()
    counts = {kind: len(found) for kind, found in hits.items()}
    if "--list" in args:
        kind = args[args.index("--list") + 1]
        for rel in sorted(set(hits[kind])):
            print(f"{hits[kind].count(rel):4} {rel}")
        return 0
    if "--update" in args:
        with open(BASELINE, "w") as handle:
            json.dump(counts, handle, indent=1, sort_keys=True)
            handle.write("\n")
        print(f"go-blocking-audit: baseline {counts}")
        return 0
    if "--check" in args:
        baseline = json.load(open(BASELINE))
        grown = [f"{kind} {baseline.get(kind, 0)} -> {count}" for kind, count in counts.items() if count > baseline.get(kind, 0)]
        for line in grown:
            print(f"go-blocking-audit: {line} (use tidb_goruntime::chan / select! / sync / sleep)")
        if grown:
            return 1
        print(f"go-blocking-audit: {counts}, none above baseline")
        return 0
    for kind, count in counts.items():
        print(f"{count:6} {kind}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
