#!/usr/bin/env python3
"""The same SQL on Go and on Rust, and the statements they answer differently.

    go-sql-diff.py diff FILE.sql...        run both now, print the differences
    go-sql-diff.py record FILE.sql...      store Go's answers beside each file
    go-sql-diff.py check [FILE.sql...]     run Rust only, against stored answers

A file holds one statement per line (`--` starts a comment) and runs in a fresh
database, in order, on one connection. Files run in parallel. `check` without
files takes the corpus, rust/difftests/corpus/audit/*.sql; Go's answers are
FILE.go, with the Go commit in their first line, so Go runs once per file and
Go version. Add the probes of an audit there: a divergence found once stays
found.

Go answers through gorun ($GORUN, default ./gorun-master at the repository
root). Rust answers through a private server this script starts from
$TIDB_RUST (default: the newest target/*/tidb-server) on a free port with an
empty unistore, and stops at the end; it is killed above 8 GB, so a statement
that runs away fails the run instead of the machine. $TIDB_RUST_PORT names a
running server instead.

Not compared: row order, error class names, integer display width. A line
`-- expect-diff: <reason>` above a statement accepts its difference (a known
gap): `check` reports it when it is gone.
"""

import concurrent.futures
import os
import re
import socket
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from pathlib import Path

import pymysql

RUST = Path(__file__).resolve().parents[1]
CORPUS = RUST / "difftests/corpus/audit"
GORUN = Path(os.environ.get("GORUN", RUST.parent / "gorun-master"))
MAX_RSS_KB = 8_000_000
JOBS = 8
TIMEOUT = 60  # seconds for one statement on Rust
ESCAPES = {"\\": "\\\\", "\n": "\\n", "\r": "\\r"}


def read_sql(path):
    """[(statement, reason its difference is expected or None)]"""
    out, reason = [], None
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if m := re.match(r"--\s*expect-diff:\s*(.+)", line):
            reason = m.group(1)
        elif line and not line.startswith("--"):
            out.append((line, reason))
            reason = None
    return out


def cells(rows):
    return "RS:" + ";".join(sorted("|".join(r) for r in rows))


def one_line(text):
    return "".join(ESCAPES.get(c, c) for c in text)


def normal_go(answer):
    answer = re.sub(r"^ERR: \[[\w-]+:(\d+)\]", r"ERR: \1 ", answer.strip())
    answer = re.sub(r"^ERR: (?!\d+ )", "ERR: 1105 ", answer)  # the protocol's code of an error without one
    answer = re.sub(r"BYTES_HEX:([0-9A-Fa-f]+)", lambda m: one_line(bytes.fromhex(m[1]).decode("utf-8", "replace")), answer)
    answer = re.sub(r"\b(int|bigint|smallint|mediumint|tinyint)\((?!1\))\d+\)(?! unsigned zerofill)", r"\1", answer)
    return "RS:" + ";".join(sorted(answer[3:].strip().split(";"))) if answer.startswith("RS:") else answer


def run_go(statements):
    """Go's answers. The session prints one RS:/OK/ERR line per statement."""
    done = subprocess.run(
        [str(GORUN)], input="\n".join(s for s, _ in statements) + "\n", capture_output=True, text=True, errors="replace",
        timeout=90, cwd=tempfile.gettempdir(), env=dict(os.environ, GORUN_ERRTEXT="1"),
    )
    # Go's log goes to stdout too, in the middle of a line if need be.
    out = re.sub(r"\[20\d\d/\d\d/\d\d [^\n]*\n", "", done.stdout)
    answers = [normal_go(l) for l in out.splitlines() if l.startswith(("RS:", "OK", "ERR"))]
    if len(answers) != len(statements):
        raise RuntimeError(f"gorun answered {len(answers)} of {len(statements)} statements:\n{done.stderr[-2000:]}")
    return answers


def try_go(path, statements):
    """run_go, or None for a file the Go session cannot run to its end."""
    try:
        return run_go(statements)
    except (RuntimeError, subprocess.TimeoutExpired) as e:
        print(f"{path.name}: skipped, Go did not finish it: {str(e)[:300]}", flush=True)


class Rust:
    """The Rust server: a private one, or the running one on $TIDB_RUST_PORT."""

    def __enter__(self):
        self.process = None
        if port := os.environ.get("TIDB_RUST_PORT"):
            self.port = int(port)
            return self
        binary = os.environ.get("TIDB_RUST")
        if not binary:
            built = sorted(RUST.glob("target/*/tidb-server"), key=lambda p: p.stat().st_mtime)
            if not built:
                sys.exit("go-sql-diff: no target/*/tidb-server; build one or set TIDB_RUST")
            binary = built[-1]
        self.dir = tempfile.TemporaryDirectory(prefix="go-sql-diff-")
        self.port, status = free_port(), free_port()
        self.log = Path(self.dir.name) / "server.log"
        self.process = subprocess.Popen(
            [str(Path(binary).resolve()), "--store", "unistore", "--path", f"{self.dir.name}/data", "-P", str(self.port),
             "--status", str(status), "--host", "127.0.0.1", "--socket", ""],
            stdout=self.log.open("w"), stderr=subprocess.STDOUT, cwd=self.dir.name,
        )
        threading.Thread(target=self.watch, daemon=True).start()
        for _ in range(240):
            try:
                self.connect().close()
                return self
            except pymysql.err.OperationalError:
                if self.process.poll() is not None:
                    break
                time.sleep(0.25)
        tail = self.log.read_text(errors="replace")[-2000:]
        self.__exit__()
        sys.exit(f"go-sql-diff: the Rust server did not start:\n{tail}")

    def watch(self):
        while self.process.poll() is None:
            rss = subprocess.run(["ps", "-o", "rss=", "-p", str(self.process.pid)], capture_output=True, text=True).stdout
            if rss.strip() and int(rss) > MAX_RSS_KB:
                print(f"go-sql-diff: a statement ran away: the Rust server took {int(rss) >> 10} MB and was killed", flush=True)
                self.process.kill()
            time.sleep(1)

    def __exit__(self, *_):
        if self.process:
            self.process.kill()
            self.process.wait()
            self.dir.cleanup()

    def connect(self, db=None):
        connection = pymysql.connect(
            host="127.0.0.1", port=self.port, user="root", database=db, conv={}, use_unicode=False,
            autocommit=None, read_timeout=TIMEOUT,
        )
        # A column name need not be UTF-8; statements are sent as bytes.
        connection.encoding = "latin-1"
        return connection

    def run(self, statements):
        db = "d_" + uuid.uuid4().hex[:10]
        text = lambda v: "<nil>" if v is None else one_line(v.decode("utf-8", "replace"))
        admin = self.connect()
        admin.cursor().execute(f"create database {db}")
        # gorun is a testkit, which runs with redaction off; the default is on.
        admin.cursor().execute("set global tidb_redact_log = off")
        connection, out = self.connect(db), []
        for statement, _ in statements:
            try:
                cursor = connection.cursor()
                cursor.execute(statement.encode())
                out.append("OK" if cursor.description is None else cells([map(text, r) for r in cursor.fetchall()]))
            except pymysql.err.MySQLError as e:
                out.append("ERR: " + one_line(" ".join(map(str, e.args))).strip())
                if e.args and e.args[0] in (2006, 2013):  # the connection is gone: a hang or a crash
                    try:
                        connection = self.connect(db)
                    except pymysql.err.MySQLError:
                        out += ["ERR: the server is gone"] * (len(statements) - len(out))
                        break
        try:
            admin.cursor().execute(f"drop database {db}")
        except pymysql.err.MySQLError:
            pass
        # A value's own `;` splits as Go's does.
        return ["RS:" + ";".join(sorted(a[3:].strip().split(";"))) if a.startswith("RS:") else a.replace(db, "test")
                for a in (x.replace(db, "test") for x in out)]


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def go_version():
    # The oracle's identity: rebuilt from another Go tree, its bytes differ.
    out = subprocess.run(["shasum", str(GORUN.resolve())], capture_output=True, text=True, check=True).stdout
    return out[:12]


def compare(path, statements, go, rust):
    bad = 0
    for (statement, reason), g, r in zip(statements, go, rust):
        if (g != r) == bool(reason):
            continue
        bad += 1
        if reason:
            print(f"{path.name}: {statement}\n  no longer differs; drop its expect-diff ({reason})", flush=True)
        else:
            print(f"{path.name}: {statement}\n  go   {g[:600]}\n  rust {r[:600]}", flush=True)
    return bad


def main():
    args = sys.argv[1:]
    if not args or args[0] not in ("diff", "record", "check") or (len(args) < 2 and args[0] != "check"):
        print(__doc__)
        sys.exit(2)
    command = args[0]
    files = [Path(a) for a in args[1:]] or sorted(CORPUS.glob("*.sql"))
    sql = {f: read_sql(f) for f in files}
    started = time.time()
    with concurrent.futures.ThreadPoolExecutor(JOBS) as pool:
        if command == "record":
            version = go_version()
            for f, answers in zip(files, pool.map(lambda f: run_go(sql[f]), files)):
                f.with_suffix(".go").write_text(f"-- gorun {version}\n" + "".join(a + "\n" for a in answers), encoding="utf-8")
            print(f"go-sql-diff: recorded {sum(map(len, sql.values()))} answers of {len(files)} files in {time.time() - started:.0f}s")
            return
        if command == "diff":
            go = list(pool.map(lambda f: try_go(f, sql[f]), files))
            files, go = [f for f, g in zip(files, go) if g], [g for g in go if g]
        else:
            go = [f.with_suffix(".go").read_text(encoding="utf-8").split("\n")[1:-1] for f in files]
            for f, answers in zip(files, go):
                if len(answers) != len(sql[f]):
                    sys.exit(f"go-sql-diff: {f} changed after its answers were recorded; run record")
        with Rust() as rust:
            bad = sum(compare(f, sql[f], g, r) for f, g, r in zip(files, go, pool.map(lambda f: rust.run(sql[f]), files)))
    print(f"go-sql-diff: {sum(map(len, sql.values()))} statements of {len(files)} files, {bad} unexpected, {time.time() - started:.0f}s")
    sys.exit(bad > 0)


if __name__ == "__main__":
    main()
