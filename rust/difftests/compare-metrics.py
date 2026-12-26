#!/usr/bin/env python3
"""Compares what each SQL statement does to the metrics of two servers.

    compare-metrics.py GO_PORT GO_STATUS_PORT RUST_PORT RUST_STATUS_PORT FILE.sql
    compare-metrics.py GO_PORT GO_STATUS_PORT RUST_PORT RUST_STATUS_PORT --present

Runs every line of FILE.sql on both servers, reads `/metrics` before and after
it, and prints the series whose change differs. A series counts by its value,
a histogram by its number of observations. Background work also moves metrics,
so the whole file runs several times and the smallest change of a series is the
statement's. Exits 1 when a statement differs. Needs pymysql.

    --runs N        run the file N times (default 3)
    --only REGEX    compare only the series that match
    --present       compare what `/metrics` shows now: the families only one server
                    has, and the label values only one of them has. Run the same
                    statements on both first (`corpus/metrics/`).
    --all           also print the series that change alike, after "="
"""
import argparse
import re
import sys
import time
import urllib.request

import pymysql

DATABASE = "zz_compare_metrics"


class Server:
    def __init__(self, port, status_port):
        self.connection = pymysql.connect(host="127.0.0.1", port=port, user="root", autocommit=None, read_timeout=60)
        self.url = f"http://127.0.0.1:{status_port}/metrics"

    def run(self, sql):
        """The error of `sql`, or an empty text."""
        cursor = self.connection.cursor()
        try:
            cursor.execute(sql)
            cursor.fetchall()
        except pymysql.MySQLError as error:
            return str(error)
        return ""

    def metrics(self, only):
        values = {}
        with urllib.request.urlopen(self.url) as answer:
            for line in answer.read().decode().splitlines():
                series, _, value = line.rpartition(" ")
                name = series.split("{")[0]
                if not name.startswith("tidb_") or name.endswith("_bucket"):
                    continue
                # The sum of a duration never repeats; that of a count does.
                if name.endswith("_sum") and not re.search("num|keys", name):
                    continue
                if not only or re.search(only, series):
                    values[series] = float(value)
        return values

    def changes(self, sql, only):
        before = self.metrics(only)
        error = self.run(sql)
        time.sleep(0.05)
        after = self.metrics(only)
        return {k: v - before.get(k, 0) for k, v in after.items() if v != before.get(k, 0)}, error


def families(url):
    """{family: {label set}}, the `le` of a bucket left out."""
    found = {}
    with urllib.request.urlopen(url) as answer:
        for line in answer.read().decode().splitlines():
            series = re.match(r"(tidb_\w+?)(?:_bucket|_sum|_count)?(?:\{(.*)\})? \S+$", line)
            if series:
                labels = re.findall(r'(\w+)="((?:[^"\\]|\\.)*)"', series[2] or "")
                found.setdefault(series[1], set()).add(tuple((k, v) for k, v in labels if k != "le"))
    return found


def compare_present(go, rust):
    """Prints the families and label sets one server lacks."""
    for name in sorted(set(go) | set(rust)):
        if name not in rust or name not in go:
            print(f"only {'Go' if name in go else 'Rust'}: {name} ({len(go.get(name) or rust[name])} series)")
            continue
        for side, extra in (("Go", go[name] - rust[name]), ("Rust", rust[name] - go[name])):
            if extra:
                shown = "; ".join(",".join(f"{k}={v}" for k, v in labels) or "no labels" for labels in sorted(extra)[:6])
                print(f"{name}: only {side} ({len(extra)}): {shown}")
    return go != rust


def smallest(runs):
    """The change of each series that every run saw."""
    names = set(runs[0]).intersection(*runs[1:])
    return {name: min((run[name] for run in runs), key=abs) for name in names}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    for name in ("go_port", "go_status_port", "rust_port", "rust_status_port"):
        parser.add_argument(name, type=int)
    parser.add_argument("file", nargs="?")
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--only")
    parser.add_argument("--present", action="store_true")
    parser.add_argument("--all", action="store_true")
    args = parser.parse_args()
    if args.present:
        ports = (args.go_status_port, args.rust_status_port)
        sys.exit(compare_present(*(families(f"http://127.0.0.1:{port}/metrics") for port in ports)))
    if not args.file:
        parser.error("name a FILE.sql, or --present")
    with open(args.file) as file:
        lines = [line.strip().rstrip(";") for line in file]
    statements = [line for line in lines if line and not line.startswith("--")]
    servers = [Server(args.go_port, args.go_status_port), Server(args.rust_port, args.rust_status_port)]
    seen = [[[] for _ in servers] for _ in statements]
    errors = [["", ""] for _ in statements]
    for _ in range(args.runs):
        for server in servers:
            server.run(f"drop database if exists {DATABASE}")
            server.run(f"create database {DATABASE}")
            server.run(f"use {DATABASE}")
        for at, sql in enumerate(statements):
            for side, server in enumerate(servers):
                change, errors[at][side] = server.changes(sql, args.only)
                seen[at][side].append(change)
    differs = False
    for sql, runs, texts in zip(statements, seen, errors):
        go, rust = map(smallest, runs)
        names = sorted(name for name in set(go) | set(rust) if go.get(name) != rust.get(name))
        if not names and texts[0] == texts[1] and not args.all:
            continue
        print(f"## {sql}")
        if texts[0] != texts[1]:
            print(f"    error: go {texts[0]!r} rust {texts[1]!r}")
        for name in names:
            print(f"    {name} go {go.get(name, 0):g} rust {rust.get(name, 0):g}")
        if args.all:
            for name in sorted(set(go) - set(names)):
                print(f"    = {name} {go[name]:g}")
        differs = differs or bool(names) or texts[0] != texts[1]
    sys.exit(differs)


if __name__ == "__main__":
    main()
