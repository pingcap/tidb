#!/usr/bin/env python3
"""The SQL of the tests behind each Go commit nobody recorded as ported.

    go-commit-sql.py <go-tree> OUT [--base COMMIT] [--held] [--files REGEX]

Lists the Go commits after COMMIT (default: the branch's merge base with Go
master, as rust/docs/parity/go-master-drift.md names it) that change Go code
the server runs and that no commit to Rust code and no file under
rust/docs/parity cites, by hash or by PR number, and writes the SQL of the tests they changed as
OUT/<commit>-<test>.sql, one statement per line:

    go-commit-sql.py ../gomaster /tmp/c && go-sql-diff.py diff /tmp/c/*.sql

A test function is taken whole, as it was at the commit, so its tables exist;
of a tests/integrationtest file only the added lines are taken. Statements that
Go builds at run time, and those that change the server or need TiKV, TiFlash
or a user, are left out. OUT/commits.tsv lists every commit with its number of
statements: a commit with 0 has to be read. An uncited commit is a lead, not a
proof; cite its SHA in the commit that ports it, or in the register. --held
rechecks what the register set aside: a title such as "test: stabilize ..." can
hide a change to the server, so judge the diff.
"""

import argparse
import concurrent.futures
import json
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PARITY = ROOT / "rust/docs/parity"
SERVER = ("pkg/", "br/pkg/", "cmd/tidb-server/")
CALL = re.compile(
    r"\b(?:Must(?:Exec|Query|GetErrMsg|GetErrCode|ContainErrMsg|GetDBError|HavePlan|NotHavePlan|UseIndex|NoIndexUsed|"
    r"PointGet|Partition|ExecToErr)\w*|ExecToErr|QueryToErr|EventuallyMustQuery\w*|Exec|ExecuteInternal)"
    r"\(\s*(?:(?:ctx|context\.Background\(\)),\s*)?(\"(?:[^\"\\\n]|\\.)*\"|`[^`]*`)\s*([,)+])", re.S)
SKIP = re.compile(
    r"%[-+0-9.]*[sdvtqfxTc?]|tiflash|sleep\s*\(|^\s*(?:use|kill|shutdown|restart|backup|restore|import|load|br)\b|"
    r"\bglobal\b|(?:create|drop|alter|rename)\s+(?:user|role|database|schema|resource)|^\s*(?:grant|revoke)\b|"
    r"set\s+password|into\s+outfile|benchmark\s*\(", re.I)


def git(tree, *args):
    return subprocess.run(["git", "-C", str(tree), *args], capture_output=True, text=True, errors="replace", check=False).stdout


def cited(held):
    """What a commit to Rust code or a parity file names: the first 9 digits of a commit, a PR as #N."""
    parity = (p.read_text(errors="replace") for p in PARITY.rglob("*") if p.suffix in (".md", ".tsv") and p.name != "go-audit.tsv")
    if held:
        parity = (re.sub(r"^## Held\n.*?(?=^## |\Z)", "", text, flags=re.S | re.M) for text in parity)
    text = git(ROOT, "log", "--format=%B", "--", "rust/crates", "rust/third_party") + "".join(parity)
    return {h[:9] for h in re.findall(r"\b[0-9a-f]{9,40}\b", text)} | set(re.findall(r"#\d{4,}", text))


def clean(sql):
    sql = " ".join(sql.split()) if "'" not in sql and '"' not in sql else sql.replace("\n", " ").replace("\t", " ").strip()
    sql = sql.rstrip("; ")
    return "" if not sql or sql.startswith("--") or SKIP.search(sql) else sql


def go_sql(source):
    for literal, after in CALL.findall(source):
        if after == "+":
            continue
        try:
            text = json.loads(literal) if literal[0] == '"' else literal[1:-1]
        except ValueError:
            continue
        if sql := clean(text):
            yield sql


def functions(source):
    """[(name, first line, last line, text)] of a Go file's top-level functions."""
    lines = source.split("\n")
    start = None
    for i, line in enumerate(lines, 1):
        if m := re.match(r"func (?:\([^)]*\) )?(\w+)", line):
            start = (m.group(1), i)
        elif line == "}" and start:
            yield start[0], start[1], i, "\n".join(lines[start[1] - 1:i])
            start = None


def added(tree, commit, path):
    """The line numbers and the text of the lines the commit added to a file."""
    numbers, text, at = set(), [], 0
    for line in git(tree, "show", "--format=", "-U0", commit, "--", path).split("\n"):
        if m := re.match(r"@@ -\S+ \+(\d+)", line):
            at = int(m.group(1))
        elif line.startswith("+") and not line.startswith("+++"):
            numbers.add(at)
            text.append(line[1:])
            at += 1
    return numbers, text


def tests(tree, commit, files):
    for path in files:
        if path.endswith("_test.go"):
            numbers, _ = added(tree, commit, path)
            for name, first, last, text in functions(git(tree, "show", f"{commit}:{path}")):
                if any(first <= n <= last for n in numbers) and (sql := list(go_sql(text))):
                    yield name, sql
        elif path.startswith("tests/integrationtest/t/"):
            statements, part = [], ""
            for line in added(tree, commit, path)[1]:
                if re.match(r"\s*(--|#|$)", line):
                    continue
                part += line + " "
                if line.rstrip().endswith(";"):
                    statements.append(clean(part))
                    part = ""
            if statements := [s for s in statements if s]:
                yield Path(path).stem, statements


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("go_tree", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("--base")
    parser.add_argument("--held", action="store_true", help="also the commits the register holds as ported or not applicable")
    parser.add_argument("--files", default="", help="only commits that change a Go file matching this")
    args = parser.parse_args()
    register = (PARITY / "go-master-drift.md").read_text(encoding="utf-8")
    base = args.base or re.search(r"merge-base \(([0-9a-f]{9,40})", register).group(1)
    if not git(args.go_tree, "rev-parse", "--verify", "-q", base + "^{commit}"):
        sys.exit(f"{args.go_tree} has no commit {base}")
    known, total, wanted = cited(args.held), 0, []
    for line in git(args.go_tree, "log", "--no-merges", "--format=%H\t%cs\t%s", f"{base}..HEAD", "--", *SERVER).splitlines():
        commit, date, title = line.split("\t", 2)
        total += 1
        pr = re.search(r"\((#\d+)\)$", title)
        if commit[:9] in known or (pr and pr[1] in known):
            continue
        files = git(args.go_tree, "show", "--format=", "--name-only", commit).split()
        code = [f for f in files if f.startswith(SERVER) and f.endswith(".go") and not f.endswith("_test.go")]
        if any(re.search(args.files, f) for f in code):
            wanted.append((commit[:10], date, title, files))
    args.out.mkdir(parents=True, exist_ok=True)
    rows = []

    def write(item):
        commit, date, title, files = item
        count = 0
        for name, sql in tests(args.go_tree, commit, files):
            (args.out / f"{commit}-{name}.sql").write_text("\n".join(sql) + "\n", encoding="utf-8")
            count += len(sql)
        return f"{commit}\t{date}\t{count}\t{title}"

    with concurrent.futures.ThreadPoolExecutor(8) as pool:
        rows = list(pool.map(write, wanted))
    (args.out / "commits.tsv").write_text("\n".join(rows) + "\n", encoding="utf-8")
    silent = sum(1 for row in rows if row.split("\t")[2] == "0")
    print(f"{total} Go commits since {base}, {len(rows)} not cited; {len(rows) - silent} have SQL, {silent} have to be read")


if __name__ == "__main__":
    main()
