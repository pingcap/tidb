#!/usr/bin/env python3
"""Every system variable set on two running servers: answers and warnings.

    compare-sysvars.py GO_PORT RUST_PORT [VALUE...]

Names the variables only one server has, then sets each one, in both scopes, to
its own value and to each VALUE, and prints where the answers differ. A value is
put back after each variable. Exits 1 on a difference. Needs pymysql.

Useful values: '' 0 -1 1 99999999999999999999 1.5 on abc default
"""
import sys

import pymysql

# Setting these changes how every later statement answers, or ends the session.
SKIP = {
    "autocommit", "default_authentication_plugin", "max_connections", "offline_mode", "read_only", "super_read_only",
    "tidb_enable_check_constraint", "tidb_redact_log", "tidb_restricted_read_only", "tidb_server_memory_limit",
    "tidb_snapshot", "tidb_super_read_only", "tidb_txn_mode",
}


def run(cursor, sql):
    try:
        cursor.execute(sql)
        answer = "ok"
    except pymysql.MySQLError as error:
        answer = f"ERR {error.args!r}"
    try:
        cursor.execute("show warnings")
        return answer, cursor.fetchall()
    except pymysql.MySQLError as error:
        return answer, str(error)


def assignment(scope, name, value):
    if value.lower() == "default":
        return f"set {scope} {name} = default"
    quoted = value.replace("\\", "\\\\").replace("'", "''")
    return f"set {scope} {name} = '{quoted}'"


def main():
    if len(sys.argv) < 3:
        sys.exit(__doc__)
    ports, values = [int(port) for port in sys.argv[1:3]], sys.argv[3:]
    servers = [pymysql.connect(host="127.0.0.1", port=p, user="root", autocommit=True, read_timeout=60).cursor() for p in ports]
    variables = []
    for cursor in servers:
        cursor.execute("show variables")
        variables.append(dict(cursor.fetchall()))
    go, rust = variables
    print("missing in Rust:", *sorted(set(go) - set(rust)))
    print("only in Rust:", *sorted(set(rust) - set(go)))
    count = differ = 0
    for name, own in sorted(go.items()):
        if name in SKIP or name not in rust:
            continue
        for scope in ("session", "global"):
            for value in [own, *values]:
                sql = assignment(scope, name, value)
                count += 1
                answers = [run(cursor, sql) for cursor in servers]
                if answers[0] != answers[1]:
                    differ += 1
                    print(sql[:150], *(f"   {who} {str(a)[:330]}" for who, a in zip(("go  ", "rust"), answers)), sep="\n")
            for cursor in servers:
                run(cursor, assignment(scope, name, own))
    print(f"{count} statements, {differ} differ")
    sys.exit(differ > 0 or set(go) != set(rust))


if __name__ == "__main__":
    main()
