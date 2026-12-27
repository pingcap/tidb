#!/usr/bin/env python3
"""The jobs of one DDL script in the DDL histories of two running servers.

    compare-ddl-history.py GO_PORT GO_STATUS RUST_PORT RUST_STATUS [FILE.sql]

Runs the script (one statement per line, default corpus/ddl/history.sql) on
both servers and compares the finished jobs /ddl/history shows, field by field:
the stored arguments, the table a job left, session variables, versions. Run
it on freshly started servers, so both draw the same ids. Exits 1 on a
difference. Needs pymysql.
"""
import json
import pathlib
import re
import sys
import urllib.request

import pymysql

# These differ between two runs of the same server.
SKIP = {"trace_info", "start_ts", "real_start_ts", "reorg_start_ts"}


def history(status):
    with urllib.request.urlopen(f"http://127.0.0.1:{status}/ddl/history") as answer:
        return json.load(answer)


def run(port, status, statements):
    cursor = pymysql.connect(host="127.0.0.1", port=port, user="root", autocommit=True).cursor()
    before = max(job["id"] for job in history(status))
    errors = {}
    for number, statement in enumerate(statements):
        try:
            cursor.execute(statement)
        except pymysql.MySQLError as error:
            errors[number] = error.args
    return sorted((job for job in history(status) if job["id"] > before), key=lambda job: job["id"]), errors


def text(value):
    return re.sub(r"\b\d{17,}\b", "TS", json.dumps(value, sort_keys=True))


def differences(path, go, rust):
    if isinstance(go, dict) and isinstance(rust, dict):
        for key in sorted(go.keys() | rust.keys()):
            if not (path == "" and key in SKIP):
                yield from differences(f"{path}.{key}", go.get(key, "ABSENT"), rust.get(key, "ABSENT"))
    elif isinstance(go, list) and isinstance(rust, list) and len(go) == len(rust):
        for index, (one, other) in enumerate(zip(go, rust)):
            yield from differences(f"{path}[{index}]", one, other)
    elif text(go) != text(rust):
        yield f"{path[1:]}: Go {text(go)[:200]}  Rust {text(rust)[:200]}"


def main():
    if len(sys.argv) not in (5, 6):
        sys.exit(__doc__)
    go_port, go_status, rust_port, rust_status = map(int, sys.argv[1:5])
    default = pathlib.Path(__file__).parent / "corpus" / "ddl" / "history.sql"
    source = pathlib.Path(sys.argv[5]) if len(sys.argv) == 6 else default
    statements = [line.rstrip("; \n") for line in source.read_text().splitlines() if line.strip() and not line.startswith("--")]
    go, go_errors = run(go_port, go_status, statements)
    rust, rust_errors = run(rust_port, rust_status, statements)
    found = 0
    for number, statement in enumerate(statements):
        if go_errors.get(number) != rust_errors.get(number):
            found += 1
            print(f"{statement}\n    error: Go {go_errors.get(number)}  Rust {rust_errors.get(number)}")
    if len(go) != len(rust):
        found += 1
        print(f"jobs: Go {len(go)}  Rust {len(rust)}")
    for one, other in zip(go, rust):
        lines = list(differences("", one, other))
        found += bool(lines)
        if lines:
            print(one["query"], *lines, sep="\n    ")
    print(f"{len(go)} jobs, {found} differ")
    sys.exit(bool(found))


if __name__ == "__main__":
    main()
