#!/usr/bin/env python3
"""The same statements on two running servers: rows, plans, errors, warnings.

    compare-statements.py GO_PORT RUST_PORT [FILE.sql...]

Runs every line of each file on both servers, in order, on one connection in a
fresh database, and prints the statements whose rows (or plan lines), error or
warnings differ: "-" is Go, "+" is Rust. Without files it takes the corpus,
`corpus/statements/`, and prints one count per file that differs. Exits 1 when a
statement differs. Needs pymysql.

    --ids       compare plan and column ids too (default: ignored)
    --ru        compare the request units of each statement too
    -v          print every statement with Go's answer

A line that starts with `--` is a comment; `~` before a statement ignores the
order of its rows. `scripts/go-sql-diff.py` compares with Go's stored answers and
needs no Go server, but sees no warnings.

A fresh Go server on Go master: `tidb-server --store unistore --path DIR -P PORT
--status PORT --host 127.0.0.1 --socket ''`; the Rust one takes the same flags.
"""
import argparse
import difflib
import json
import re
import sys
import time
from pathlib import Path

import pymysql

CORPUS = Path(__file__).resolve().parent / "corpus" / "statements"
DATABASE = "zz_compare_statements"
GONE = (0, 2006, 2013)
WIDEST = 260


def connect(port, **extra):
    connection = pymysql.connect(host="127.0.0.1", port=port, user="root", autocommit=True, charset="utf8mb4", read_timeout=60, **extra)
    return connection.cursor()


def prepare(port):
    """The settings Go's test kit runs with and a server does not."""
    cursor = connect(port)
    for name, value in (("tidb_redact_log", "OFF"), ("tidb_enable_check_constraint", 1), ("tidb_mview_enable", 1)):
        try:
            cursor.execute(f"set global {name} = {value}")
        except pymysql.MySQLError as error:
            print(f"port {port}: {name}: {error}")


def lines_of(cursor, prefix=""):
    return [prefix + "\t".join("NULL" if v is None else str(v) for v in row) for row in cursor.fetchall()]


def answers(port, statements, args):
    """[(result lines, warning lines)] of the statements on one server."""
    cursor, out = connect(port), []
    for sql in (f"drop database if exists {DATABASE}", f"create database {DATABASE}", f"use {DATABASE}"):
        cursor.execute(sql)
    for statement in statements:
        try:
            cursor.execute(statement.lstrip("~"))
            result = lines_of(cursor)
            if statement.startswith("~"):
                result.sort()
        except Exception as error:  # a value pymysql cannot decode is an answer too
            result = [f"ERR {error.args!r}"]
            if error.args and error.args[0] in GONE:
                try:
                    cursor = connect(port, database=DATABASE)
                except pymysql.MySQLError as lost:
                    sys.exit(f"port {port} is gone after {statement!r}: {lost}")
                out.append((result, []))
                continue
        try:
            cursor.execute("show warnings")
            warnings = lines_of(cursor, "W ")
            if args.ru:
                cursor.execute("select @@tidb_last_query_info")
                units = json.loads(cursor.fetchone()[0]).get("ru_consumption", 0)
                warnings.append(f"RU {units:.2f}")
        except Exception as error:
            warnings = [f"W ERR {error.args!r}"]
        out.append((result, warnings))
    cursor.execute(f"drop database if exists {DATABASE}")
    return out


def normal(line, ids):
    line = line.replace(DATABASE, "test")
    line = re.sub(r"\[conn=\d+\]", "[conn=N]", line)
    line = re.sub(time.strftime("%Y-%m-%d") + r" \d\d:\d\d:\d\d(\.\d+)?", "NOW", line)
    line = re.sub(r"replayer_[\w=-]+\.zip", "replayer_N.zip", line)
    if "execution info" in line:  # a plan's columns are as wide as its times
        line = re.sub(r" +", " ", line)
    if "loops:" in line:  # EXPLAIN ANALYZE
        line = re.sub(r"\b[\d.]+(?:ns|µs|ms|s)\b", "D", line)
    if ids:
        return line
    return re.sub(r"(?<=[A-Za-z])_\d+\b", "_N", re.sub(r"Column#\d+", "Column#N", line))


def compare(path, args, quiet):
    text = path.read_text(encoding="utf-8").split("\n")
    statements = [line for line in text if line.strip() and not line.startswith("--")]
    sides = [answers(port, statements, args) for port in (args.go_port, args.rust_port)]
    differ = 0
    for statement, *both in zip(statements, *sides):
        go, rust = ([normal(line, args.ids) for part in side for line in part] for side in both)
        if args.verbose:
            print(">>", statement, *("\n     " + line[:WIDEST] for line in go), sep="")
        if go == rust:
            continue
        differ += 1
        if quiet:
            continue
        print("##", statement)
        for line in difflib.unified_diff(go, rust, lineterm="", n=0 if len(go) > 12 else 1):
            if not line.startswith(("---", "+++", "@@")):
                print("  ", line[:WIDEST])
    if differ or not quiet:
        print(f"{path.name}: {len(statements)} statements, {differ} differ", flush=True)
    return len(statements), differ


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("go_port", type=int)
    parser.add_argument("rust_port", type=int)
    parser.add_argument("files", nargs="*", type=Path)
    parser.add_argument("--ids", action="store_true")
    parser.add_argument("--ru", action="store_true")
    parser.add_argument("-v", dest="verbose", action="store_true")
    args = parser.parse_args()
    for port in (args.go_port, args.rust_port):
        prepare(port)
    files = args.files or sorted(CORPUS.glob("*.sql"))
    counts = [compare(path, args, quiet=not args.files) for path in files]
    if len(files) > 1:
        print(f"{sum(n for n, _ in counts)} statements of {len(files)} files, {sum(d for _, d in counts)} differ")
    sys.exit(any(d for _, d in counts))


if __name__ == "__main__":
    main()
