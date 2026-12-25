#!/usr/bin/env python3
"""Compares the plans, warnings and rows of random queries on two servers.

Each round creates random tables (integer, clustered and no primary key;
partitions; prefix, global, expression and multi-valued indexes), fills them
with the same rows, analyzes some of them, and asks both servers the same
random queries. A query differs when its `EXPLAIN FORMAT='brief'` rows, the
warnings of the EXPLAIN, or its own rows differ.

    compare-plans.py GO_PORT RUST_PORT [--seed N] [--rounds N] [--queries N]

Prints every differing query once per shape of its difference, after the
statements that build its tables. Exits 1 when anything differs. Needs
pymysql.
"""
import argparse
import random
import re
import sys
import time

import pymysql

DATABASE = "zz_compare_plans"


class Server:
    def __init__(self, port):
        self.connection = pymysql.connect(host="127.0.0.1", port=port, user="root", autocommit=True, read_timeout=60)
        self.run(f"drop database if exists {DATABASE}")
        self.run(f"create database {DATABASE}")
        self.run(f"use {DATABASE}")

    def explain(self, sql):
        """The plan of `sql` without the partition ids, which differ."""
        rows = self.run(f"explain format = 'brief' {sql}")
        return [tuple(re.sub(r"in\(_tidb_tid[^)]*\)", "in(_tidb_tid)", cell) for cell in row) for row in rows]

    def run(self, sql):
        """The rows of `sql`, or its error."""
        with self.connection.cursor() as cursor:
            try:
                cursor.execute(sql)
                return [tuple(map(str, row)) for row in cursor.fetchall()]
            except pymysql.err.MySQLError as error:
                return [("error",) + tuple(map(str, error.args))]


class Table:
    """One random table, with the columns `a`..`e` (`j` is JSON)."""

    def __init__(self, rng, name):
        self.rng = rng
        self.name = name
        self.columns = ["a", "b", "c", "d"]
        handle = rng.choice(["int", "int", "common", "none"])
        self.partition = rng.choice([None, None, None, "hash", "range"])
        self.has_json = rng.random() < 0.35
        notnull = rng.choice(["", " not null"])
        columns = ["a int not null", f"b int{notnull}", "c int", "d varchar(20)"]
        if self.has_json:
            columns.append("j json")
        self.primary = {"int": ["a"], "common": rng.choice([["a", "b"], ["d", "a"]]), "none": []}[handle]
        if handle == "int":
            columns.append("primary key (a) clustered")
        elif handle == "common":
            columns.append(f"primary key ({', '.join(self.primary)}) clustered")
        candidates = ["(b)", "(c)", "(b, c)", "(c, b)", "(d)", "(d(2))", "(d(2), b)", "(c, d)", "(b, d, c)", "((b + c))", "(a, c)"]
        self.indexes = []
        for number, key in enumerate(rng.sample(candidates, rng.randint(1, 4))):
            self.indexes.append(f"i{number}")
            is_global = " global" if self.partition and rng.random() < 0.3 else ""
            columns.append(f"key i{number} {key}{is_global}")
        if rng.random() < 0.3:
            self.indexes.append("u")
            is_global = " global" if self.partition else ""
            columns.append(f"unique key u (a, {rng.choice(['b', 'c'])}){is_global}")
        if self.has_json:
            self.indexes.append("m")
            key = rng.choice(["((cast(j as signed array)))", "(b, (cast(j as signed array)))", "((cast(j as signed array)), c)"])
            columns.append(f"key m {key}")
        suffix = ""
        if self.partition and "a" not in self.primary and self.primary:
            self.partition = None
        if self.partition == "hash":
            suffix = " partition by hash (a) partitions 4"
        elif self.partition == "range":
            suffix = (" partition by range (a) (partition p0 values less than (50), partition p1 values less than (150),"
                      " partition p2 values less than maxvalue)")
        self.ddl = [f"create table {name} ({', '.join(columns)}){suffix}"]
        rows = rng.choice([0, 20, 300, 300])
        distinct = rng.choice([5, 30, 300])
        values = []
        for number in range(rows):
            row = [str(number), self.integer(distinct, not notnull and "b" not in self.primary), self.integer(distinct, True)]
            row.append("null" if "d" not in self.primary and rng.random() < 0.05 else f"'{rng.choice('abcxyz')}{rng.choice('abc')}{rng.randrange(distinct)}'")
            if self.has_json:
                row.append(f"'{[rng.randrange(20) for _ in range(rng.randint(0, 4))]}'")
            values.append(f"({', '.join(row)})")
        for start in range(0, rows, 100):
            self.ddl.append(f"insert into {name} values {', '.join(values[start:start + 100])}")
        if rng.random() < 0.8:
            self.ddl.append(f"analyze table {name} all columns")

    def integer(self, distinct, nullable):
        return "null" if nullable and self.rng.random() < 0.05 else str(self.rng.randrange(distinct))

    def predicate(self, alias, depth=0):
        rng = self.rng
        kind = rng.random()
        if depth < 2 and kind < 0.18:
            return "(" + " or ".join(self.predicate(alias, depth + 1) for _ in range(rng.randint(2, 3))) + ")"
        if depth < 2 and kind < 0.26:
            return "(" + " and ".join(self.predicate(alias, depth + 1) for _ in range(2)) + ")"
        if self.has_json and kind < 0.45:
            return rng.choice([
                f"{rng.randrange(20)} member of ({alias}.j)",
                f"json_contains({alias}.j, '[{rng.randrange(20)}, {rng.randrange(20)}]')",
                f"json_overlaps({alias}.j, '[{rng.randrange(20)}, {rng.randrange(20)}]')",
            ])
        column = rng.choice(self.columns)
        if column == "d":
            return rng.choice([
                f"{alias}.d = '{rng.choice('abcxyz')}{rng.choice('abc')}{rng.randrange(30)}'",
                f"{alias}.d like '{rng.choice('abcxyz')}{rng.choice(['', 'a'])}%'",
                f"{alias}.d > '{rng.choice('abcxyz')}'",
                f"{alias}.d in ('aa1', 'xb2', 'zc3')",
                f"{alias}.d is null",
            ])
        name = f"{alias}.{column}"
        value = lambda: rng.randrange(rng.choice([5, 30, 300]))
        low = value()
        return rng.choice([
            f"{name} = {value()}", f"{name} = {value()}", f"{name} > {value()}", f"{name} <= {value()}",
            f"{name} between {low} and {low + rng.randrange(20)}",
            f"{name} in ({', '.join(str(value()) for _ in range(rng.randint(2, 5)))})",
            f"{name} is null", f"{name} <> {value()}", f"{alias}.b + {alias}.c = {value()}", f"{alias}.b < {alias}.c",
        ])

    def hint(self, alias):
        rng = self.rng
        index = lambda: rng.choice(self.indexes)
        return rng.choice([
            f"use_index({alias}, {index()})", f"use_index({alias})", f"ignore_index({alias}, {index()})",
            f"force_index({alias}, {index()})", f"use_index_merge({alias})", f"use_index_merge({alias}, {index()}, {index()})",
            f"order_index({alias}, {index()})", f"no_order_index({alias}, {index()})", "no_index_merge()",
        ])


def query(rng, tables):
    first = rng.choice(tables)
    second = rng.choice(tables)
    joined = rng.random() < 0.25
    aliases = [("x", first)] + ([("y", second)] if joined else [])
    hints = [table.hint(alias) for alias, table in aliases if rng.random() < 0.35]
    if joined and rng.random() < 0.6:
        hints.append(rng.choice(["inl_join(y)", "inl_join(x)", "hash_join(x, y)", "merge_join(x, y)", "inl_hash_join(y)"]))
    if rng.random() < 0.15:
        hints.append(rng.choice(["stream_agg()", "hash_agg()", "limit_to_cop()", "agg_to_cop()"]))
    conditions = [table.predicate(alias) for alias, table in aliases for _ in range(rng.choice([0, 1, 1, 2, 3]))]
    alias, table = rng.choice(aliases)
    columns = [f"{name}.{column}" for name, owner in aliases for column in owner.columns]
    order = ""
    limit = ""
    if rng.random() < 0.2:
        group = rng.sample(columns, rng.randint(0, 2))
        fields = group + [f"{rng.choice(['count', 'sum', 'min', 'max'])}({rng.choice(columns)})", "count(*)"]
        tail = f" group by {', '.join(group)}" if group else ""
    else:
        fields = rng.sample(columns, rng.randint(1, min(4, len(columns)))) if rng.random() < 0.7 else ["*"]
        tail = ""
        if rng.random() < 0.45:
            keys = rng.sample(columns, rng.randint(1, 2))
            direction = rng.choice(["", " desc"])
            order = " order by " + ", ".join(key + direction for key in keys)
        if rng.random() < 0.35:
            limit = f" limit {rng.choice([1, 5, 10, 1000])}"
    source = f"{first.name} x"
    if first.partition == "range" and rng.random() < 0.1:
        source = f"{first.name} partition ({rng.choice(['p0', 'p1', 'p0, p2'])}) x"
    if joined:
        on = f"x.{rng.choice('abcd')} = y.{rng.choice('abcd')}"
        source += f" {rng.choice(['join', 'left join', 'right join'])} {second.name} y on {on}"
    sql = "select "
    if hints:
        sql += f"/*+ {', '.join(hints)} */ "
    sql += f"{', '.join(fields)} from {source}"
    if conditions:
        sql += " where " + " and ".join(conditions)
    sql += tail + order + limit
    if not joined and not tail and rng.random() < 0.08:
        sql += " for update"
    # Rows are only comparable when the query determines them.
    return sql, not limit


SETTINGS = [
    "set tidb_partition_prune_mode = 'static'",
    "set tidb_opt_ordering_index_selectivity_ratio = 0.1",
    "set tidb_opt_ordering_index_selectivity_threshold = 0.5",
    "set tidb_opt_prefer_range_scan = off",
    "set tidb_opt_limit_push_down_threshold = 1",
    "set tidb_enable_index_merge = off",
    "set tidb_opt_correlation_threshold = 0",
]


def shape(go, rust):
    """The operators the two plans do not share, which names a difference."""
    def operators(rows):
        return {re.sub(r"[^A-Za-z(),.:]", "", " ".join(row[:1] + row[2:])) for row in rows}
    return tuple(sorted(operators(go) ^ operators(rust)))


def settles(go, rust, sql):
    """Whether the servers do agree on the plan of `sql`.

    Go estimates an OR's alternatives in map order, so a tie between two plans
    can go either way: any plan Go gives will do. A plan also changes when the
    background loader brings the statistics the first estimate missed.
    """
    for wait in (0, STATS_LOAD_SECONDS):
        time.sleep(wait)
        plan = rust.explain(sql)
        if any(plan == go.explain(sql) for _ in range(GO_PLAN_RETRIES)):
            return True
    return False


# Go's default statistics lease is 3 s.
STATS_LOAD_SECONDS = 7
GO_PLAN_RETRIES = 40


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("go_port", type=int)
    parser.add_argument("rust_port", type=int)
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--rounds", type=int, default=20)
    parser.add_argument("--round", type=int, help="run only this round")
    parser.add_argument("--keep", action="store_true", help="leave the last round's tables")
    parser.add_argument("--queries", type=int, default=150)
    parser.add_argument("--show", type=int, default=10, help="differences to print in full")
    arguments = parser.parse_args()
    go, rust = Server(arguments.go_port), Server(arguments.rust_port)
    asked, seen = 0, {}
    rounds = range(arguments.rounds) if arguments.round is None else [arguments.round]
    for round_number in rounds:
        rng = random.Random(f"{arguments.seed}/{round_number}")
        tables = [Table(rng, f"t{round_number}_{number}") for number in range(2)]
        setup = [statement for table in tables for statement in table.ddl]
        setting = rng.choice(SETTINGS + [None] * len(SETTINGS))
        for server in (go, rust):
            server.connection.ping()
            if setting:
                server.run(setting)
        for statement in setup:
            answers = [server.run(statement) for server in (go, rust)]
            if answers[0] != answers[1] or answers[0][:1] and answers[0][0][0] == "error":
                sys.exit(f"setup failed: {statement[:300]}\n  Go   {answers[0]}\n  Rust {answers[1]}")
        for _ in range(arguments.queries):
            sql, rows_are_determined = query(rng, tables)
            if setting and "static" in setting:
                # Go loses the hints that name an alias under static pruning.
                sql = re.sub(r"/\*\+.*?\*/ ", "", sql)
            asked += 1
            answers = []
            for server in (go, rust):
                plan = server.explain(sql)
                warnings = server.run("show warnings")
                rows = sorted(server.run(sql)) if rows_are_determined else []
                answers.append((plan, warnings, rows))
            for part, left, right in zip(("plan", "warnings", "rows"), *answers):
                if left == right:
                    continue
                if part == "plan" and settles(go, rust, sql):
                    break
                key = (part, shape(left, right) if part != "rows" else ())
                seen.setdefault(key, []).append((round_number, setting, [s for s in setup if not s.startswith("insert")], sql, left, right))
                break
        if setting:
            name = setting.split()[1]
            for server in (go, rust):
                server.run(f"set {name} = default")
        for server in (go, rust) if not arguments.keep else ():
            server.run(f"drop table {', '.join(table.name for table in tables)}")
    total = sum(map(len, seen.values()))
    ordered = sorted(seen.items(), key=lambda item: (item[0][0] != "rows", -len(item[1])))
    for (part, _), cases in ordered[:arguments.show]:
        round_number, setting, setup, sql, left, right = min(cases, key=lambda case: len(case[3]))
        print(f"=== {part}: {len(cases)} queries, round {round_number}, setting {setting}")
        for statement in setup:
            print(f"    {statement};")
        print(f"  {sql};")
        for sign, rows, others in (("Go  ", left, right), ("Rust", right, left)):
            for row in rows[:40]:
                print(f"  {sign} {' ' if row in others else '!'} {' | '.join(row)}")
    print(f"{asked} queries, {total} differ in {len(seen)} ways (seed {arguments.seed})")
    sys.exit(1 if seen else 0)


if __name__ == "__main__":
    main()
