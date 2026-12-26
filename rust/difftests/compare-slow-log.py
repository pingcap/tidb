#!/usr/bin/env python3
"""Compares what each SQL statement writes to the slow logs of two servers.

    compare-slow-log.py GO_PORT GO_SLOW_LOG RUST_PORT RUST_SLOW_LOG FILE.sql...

Runs every line of the files on both servers with the threshold at 0 and
prints, for each statement, the fields only one server writes and the values
that differ; then the internal statements one server logs and the other does
not. Durations, timestamps, identifiers and memory are compared by presence
and by whether they are zero.
Both servers must run in their own directories: they write `tidb-slow.log`
where they run. Exits 1 when a statement differs. Needs pymysql.

    -v    print every difference, not one example of each kind
"""
import collections
import os
import re
import sys
import time

import pymysql

DATABASE = "zz_compare_slow_log"
# Fields whose value no two runs share.
BY_PRESENCE = re.compile(
    r"time|_ts$|_detail|_total$|^Opt_|^(Time|Conn_ID|Session_alias|Cop_\w+_(avg|p90|max|addr)|Process_\w+|Wait_\w+|Mem_\w+|"
    r"Disk_max|Plan|Binary_plan|Session_connect_attrs|User@Host|User|Host|Tidb_cpu\w*|Tikv_cpu\w*|Max_\w+|"
    r"Unpacked_\w+|Request_unit_\w+|Resource_group)$",
    re.I,
)


def entries(text):
    """Every entry of a slow log: its fields, and its statement as `sql`."""
    found = []
    for line in text.splitlines():
        if line.startswith("# Time: "):
            found.append({"sql": ""})
        if not found:
            continue
        if not line.startswith("# "):
            found[-1]["sql"] += line + "\n"
            continue
        if line.startswith("# Warnings: "):
            # JSON, whose texts hold what looks like fields.
            found[-1]["Warnings"] = line[len("# Warnings: "):]
            continue
        for name, value in re.findall(r"([A-Z][\w@]*): (.*?)(?= [A-Z][\w@]*: |$)", line[2:]):
            # A statistics version is a timestamp.
            found[-1][name] = re.sub(r"(?<=[:=])\d{17,}", "TS", value) if name == "Stats" else value
    return found


class Server:
    def __init__(self, port, log):
        self.connection = pymysql.connect(host="127.0.0.1", port=int(port), user="root", autocommit=None, read_timeout=60)
        # The server creates its log with the first entry.
        self.path, self.log = log, None

    def run(self, sql):
        cursor = self.connection.cursor()
        try:
            cursor.execute(sql)
            cursor.fetchall()
        except pymysql.MySQLError as error:
            return str(error)
        return ""

    def new_entries(self):
        if self.log is None:
            if not os.path.exists(self.path):
                return []
            self.log = open(self.path, errors="replace")
        return entries(self.log.read())


def shape(entry):
    """An internal statement without its literals."""
    return re.sub(r"\d+", "N", re.sub(r"'[^']*'", "'S'", entry["sql"].strip()))[:160]


def differences(go, rust):
    for name in sorted(set(go) | set(rust)):
        if name not in rust:
            yield f"{name}: only Go", go[name]
        elif name not in go:
            yield f"{name}: only Rust", rust[name]
        elif BY_PRESENCE.search(name):
            if (go[name] == "0") != (rust[name] == "0"):
                yield f"{name}: zero", f"Go {go[name][:60]}, Rust {rust[name][:60]}"
        elif go[name] != rust[name]:
            yield f"{name}: values", f"Go {go[name][:120]!r}, Rust {rust[name][:120]!r}"


def main():
    verbose = "-v" in sys.argv
    arguments = [argument for argument in sys.argv[1:] if argument != "-v"]
    if len(arguments) < 5:
        sys.exit(__doc__)
    servers = [Server(*arguments[0:2]), Server(*arguments[2:4])]
    statements = [line for file in arguments[4:] for line in open(file).read().splitlines() if line.strip()]
    kinds = collections.OrderedDict()
    internal = [collections.Counter(), collections.Counter()]
    for server in servers:
        for sql in (f"drop database if exists {DATABASE}", f"create database {DATABASE}", f"use {DATABASE}"):
            server.run(sql)
        server.run("set global tidb_slow_log_threshold = 0")
        server.new_entries()
    try:
        for sql in statements:
            answers = []
            for index, server in enumerate(servers):
                server.run(sql)
                time.sleep(0.02)
                logged = server.new_entries()
                internal[index].update(shape(entry) for entry in logged if entry.get("Is_internal") == "true")
                answers.append([entry for entry in logged if entry.get("Is_internal") != "true"])
            if len(answers[0]) != len(answers[1]):
                kinds.setdefault(f"entries: Go {len(answers[0])}, Rust {len(answers[1])}", []).append((sql, ""))
            for go, rust in zip(*answers):
                for kind, value in differences(go, rust):
                    kinds.setdefault(kind, []).append((sql, value))
    finally:
        for server in servers:
            server.run("set global tidb_slow_log_threshold = 300")
            server.run(f"drop database {DATABASE}")
    for kind, found in kinds.items():
        print(f"{len(found):4} {kind}")
        for sql, value in found if verbose else found[:3]:
            print(f"       {sql[:100]}   [{value[:200]}]")
    print("internal statements (Go, Rust):")
    for text in sorted(set(internal[0]) | set(internal[1])):
        if internal[0][text] != internal[1][text]:
            print(f"  {internal[0][text]:4} {internal[1][text]:4}  {text}")
    print(f"{len(statements)} statements, {len(kinds)} kinds of difference")
    sys.exit(bool(kinds))


main()
