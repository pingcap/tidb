#!/usr/bin/env python3
"""The status routes of two running servers, answer by answer.

    compare-routes.py GO_PORT GO_STATUS RUST_PORT RUST_STATUS [ROUTES_FILE]

Creates two small tables on both servers, then sends each route (one per line,
default corpus/routes.txt) as GET, POST and PUT and compares the status, the
Content-Type and the body: JSON by value, other text by line, both with long
numbers masked. `layout` marks a body with equal JSON but other text. Routes that
change the server are only read. Run it on freshly started servers. Exits 1 on a
difference; differences that come from ids and time need a look. Needs pymysql.
"""
import http.client
import json
import pathlib
import re
import sys

import pymysql

SETUP = [
    "create database if not exists test",
    "use test",
    "drop table if exists ht, hp",
    "create table ht (a int primary key, b int, c varchar(10), key ib(b))",
    "insert into ht values (1,2,'x'),(2,3,'y')",
    "create table hp (a int primary key, b int) partition by range(a) "
    "(partition p0 values less than (10), partition p1 values less than (20))",
    "insert into hp values (1,1),(12,2)",
    "analyze table ht",
    "analyze table hp",
]
READ_ONLY = re.compile("upgrade|resign|scatter|activate|gc/gc|standby|ddl/hook")


def ask(port, method, path):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    try:
        connection.request(method, path.replace("(", "%28").replace(")", "%29"))
        answer = connection.getresponse()
        return answer.status, answer.getheader("Content-Type"), answer.read().decode("utf8", "replace")
    except (OSError, http.client.HTTPException) as error:
        return None, type(error).__name__, ""
    finally:
        connection.close()


def masked(text):
    return re.sub(r"\d{5,}", "0", re.sub(r'("trace_id": *)"[^"]*"', r'\1""', text))


def differences(path, go, rust):
    if isinstance(go, dict) and isinstance(rust, dict):
        for key in list(go) + [key for key in rust if key not in go]:
            yield from differences(f"{path}.{key}", go.get(key, "ABSENT"), rust.get(key, "ABSENT"))
    elif isinstance(go, list) and isinstance(rust, list) and len(go) == len(rust):
        # Many of Go's lists come from a map.
        if sorted(map(repr, go)) == sorted(map(repr, rust)):
            return
        for index, (one, other) in enumerate(zip(go, rust)):
            yield from differences(f"{path}[{index}]", one, other)
    elif go != rust:
        yield f"{path}: Go {str(go)[:150]!r}  Rust {str(rust)[:150]!r}"


def compare(go, rust):
    for name, one, other in zip(("status", "type"), go, rust):
        if one != other:
            yield f"{name}: Go {one}  Rust {other}"
    one, other = masked(go[2]), masked(rust[2])
    if one == other:
        return
    try:
        lines = list(differences("body", json.loads(one), json.loads(other)))
    except ValueError:
        lines = list(differences("body", one.splitlines(), other.splitlines()))
        yield from lines or ["body: line ends differ"]
        return
    yield from lines or ["layout"]


def main():
    if len(sys.argv) not in (5, 6):
        sys.exit(__doc__)
    go_port, go_status, rust_port, rust_status = map(int, sys.argv[1:5])
    default = pathlib.Path(__file__).parent / "corpus" / "routes.txt"
    routes = (pathlib.Path(sys.argv[5]) if len(sys.argv) == 6 else default).read_text().split()
    for port in (go_port, rust_port):
        cursor = pymysql.connect(host="127.0.0.1", port=port, user="root", autocommit=True).cursor()
        for statement in SETUP:
            cursor.execute(statement)
    asked = found = 0
    for method in ("GET", "POST", "PUT"):
        for route in routes:
            if method != "GET" and READ_ONLY.search(route):
                continue
            asked += 1
            lines = list(compare(ask(go_status, method, route), ask(rust_status, method, route)))
            found += bool(lines)
            if lines:
                print(f"{method} {route}", *lines[:8], sep="\n    ")
    print(f"{asked} requests, {found} differ")
    sys.exit(bool(found))


if __name__ == "__main__":
    main()
