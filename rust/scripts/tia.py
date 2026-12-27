#!/usr/bin/env python3
"""Test-impact selection.

record  Builds the test binaries with coverage counters in the repository's
        own crates, runs every test in its own process under both kernels, and
        stores which functions each test executed (the map, stamped with HEAD).
select  Lists the tests that a change can affect.

    python3 -I scripts/tia.py record [--map PATH] [--target DIR] [--jobs N]
    python3 -I scripts/tia.py select --base COMMIT [--map PATH] [-v]

A test is affected when it executed a function the change touches. A change
outside every function (a type, a constant, an import, a new function) is
followed by name: it affects the functions that mention the changed item, and
the items that mention it in turn. A change of a manifest or of the build
configuration affects everything; a change of any other file affects the tests
of its crate. Comments affect nothing.

What this cannot see: a new trait method that callers reach without naming it
or its type. Every test is run from time to time for that reason.
"""

import argparse
import array
import collections
import concurrent.futures
import glob
import hashlib
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import zlib

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))  # rust/
LLVM = os.environ.get("TIA_LLVM_BIN", "/opt/homebrew/opt/llvm/bin")
STATE = os.path.join(os.path.expanduser("~"), ".cargo", "tidb-tia")
DEFAULT_MAP = os.path.join(STATE, "map.sqlite")
NEXTGEN = ("tidb-session", "tidb-ddl", "tidb-model")  # the gate's NextGen scope
SOURCES = ("crates/", "third_party/", "difftests/")


def git(*args, cwd=ROOT, ok=(0,)):
    out = subprocess.run(["git", *args], cwd=cwd, capture_output=True, text=True, errors="replace")
    if out.returncode not in ok:
        raise RuntimeError(f"git {' '.join(args[:4])}: {out.stderr.strip()}")
    return out.stdout


# --- record ---------------------------------------------------------------

WRAPPER = """#!/bin/bash
# RUSTC_WRAPPER of tia.py: coverage counters in the repository's crates only.
rustc=$1; shift
case "$CARGO_MANIFEST_DIR" in
  */rust/crates/*|*/rust/third_party/tikv-client-rs*|*/rust/difftests*) exec "$rustc" "$@" -C instrument-coverage ;;
  *) exec "$rustc" "$@" ;;
esac
"""


def function_spans(binary_id, executable, scratch):
    """[(function name hash, file, first line, last line)] of a test binary,
    streamed from `llvm-cov export` so that its gigabyte of JSON is never held
    whole."""
    exported = subprocess.Popen(
        [os.path.join(LLVM, "llvm-cov"), "export", "-format=text", "-skip-expansions", "-ignore-filename-regex=^/",
         "--empty-profile", executable], cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
    source, decoder, spans, buf = exported.stdout, json.JSONDecoder(), [], ""
    start = '"functions":['
    while start not in buf:
        chunk = source.read(1 << 20)
        if not chunk:
            return binary_id, spans
        buf = buf[-len(start):] + chunk
    buf = buf[buf.index(start) + len(start):]
    at = 0
    while True:
        while at < len(buf) and buf[at] in ", \n":
            at += 1
        if buf.startswith("]", at):
            break
        try:
            function, at = decoder.raw_decode(buf, at)
        except ValueError:
            chunk = source.read(1 << 23)
            if not chunk:
                break
            buf, at = buf[at:] + chunk, 0
            continue
        per_file = {}
        for region in function["regions"]:
            if region[7] != 0:  # code regions only
                continue
            path = function["filenames"][region[5]]
            if path.startswith(ROOT + "/"):
                path = path[len(ROOT) + 1:]
            if path.startswith(SOURCES):
                lo, hi = per_file.get(path, (region[0], region[2]))
                per_file[path] = (min(lo, region[0]), max(hi, region[2]))
        name = int.from_bytes(hashlib.md5(function["name"].encode()).digest()[:8], "little")
        spans += [(name, path, lo, hi) for path, (lo, hi) in per_file.items()]
    source.close()
    exported.wait()
    return binary_id, spans


def record(args):
    if git("status", "--porcelain", "--untracked-files=no", "--", *SOURCES, "Cargo.toml", "Cargo.lock").strip():
        sys.exit("tia record: commit first; the map is stamped with HEAD")
    head = git("rev-parse", "HEAD").strip()
    os.makedirs(STATE, exist_ok=True)
    scratch = tempfile.mkdtemp(prefix="tia-")
    wrapper, runner = os.path.join(STATE, "rustc-wrapper.sh"), os.path.join(STATE, "tia-runner")
    if not os.path.exists(wrapper) or open(wrapper).read() != WRAPPER:
        with open(wrapper, "w") as f:
            f.write(WRAPPER)
        os.chmod(wrapper, 0o755)
    subprocess.run(["cc", "-O2", "-o", runner, os.path.join(ROOT, "scripts", "tia-runner.c")], check=True)
    # No incremental caches: this is a second variant of every crate.
    env = dict(os.environ, CARGO_INCREMENTAL="0", CARGO_PROFILE_DEV_DEBUG="0", CARGO_PROFILE_TEST_DEBUG="0",
               RUSTC_WRAPPER=wrapper, CARGO_TARGET_DIR=args.target,
               # What runs outside tia-runner (build scripts, the listing of the tests).
               LLVM_PROFILE_FILE="/dev/null")
    env.pop("TIDB_TEST_KERNEL", None)
    base = ["--cargo-profile", "gate", "--workspace"]
    listed = subprocess.run(["cargo", "nextest", "list", *base, "--list-type", "binaries-only", "--message-format", "json"],
                            cwd=ROOT, env=env, stdin=subprocess.DEVNULL, capture_output=True, text=True)
    if listed.returncode:
        sys.exit(f"tia record: the instrumented build failed\n{listed.stderr[-4000:]}")
    binaries = {b["binary-id"]: b["binary-path"] for b in json.loads(listed.stdout)["rust-binaries"].values()}
    print(f"tia record: {len(binaries)} binaries", flush=True)

    env["TIA_OUT"] = scratch
    env["CARGO_TARGET_AARCH64_APPLE_DARWIN_RUNNER"] = runner
    env.setdefault("GOMAXPROCS", "8")
    # One small crate first: a recorder that reads nothing shows at once.
    subprocess.run(["cargo", "nextest", "run", *base, "-E", "package(tidb-autoid)", "--no-fail-fast"],
                   cwd=ROOT, env=env, stdin=subprocess.DEVNULL, capture_output=True)
    tried = glob.glob(os.path.join(scratch, "*.hits"))
    if not tried or any(open(p, "rb").readline().endswith(b"\t-1\n") for p in tried):
        sys.exit(f"tia record: the profiles are unreadable; see {scratch}")
    for path in tried:
        os.remove(path)
    for kernel in ("classic", "nextgen"):
        run_env = dict(env, TIDB_TEST_KERNEL="nextgen") if kernel == "nextgen" else env
        only = ["-E", " | ".join(f"package({p})" for p in NEXTGEN)] if kernel == "nextgen" else []
        done = subprocess.run(["cargo", "nextest", "run", *base, *only, f"-j{args.jobs}", "--no-fail-fast"],
                              cwd=ROOT, env=run_env, stdin=subprocess.DEVNULL, capture_output=True, text=True, errors="replace")
        print(f"tia record: {kernel}: " + "; ".join(l.strip() for l in done.stderr.splitlines() if "Summary" in l), flush=True)

    executed, lost = {}, 0
    for path in glob.glob(os.path.join(scratch, "*.hits")):
        with open(path, "rb") as f:
            while line := f.readline():
                kernel, binary, test, count = line.decode().rstrip("\n").split("\t")
                hashes = array.array("Q")
                if int(count) > 0:
                    hashes.frombytes(f.read(8 * int(count)))
                    executed[(kernel, binary, test)] = hashes
                else:
                    lost += 1
    tests = sorted(executed)
    # A test whose profile was lost is left out of the map: it always runs.
    print(f"tia record: {len(tests)} tests with a profile, {lost} without", flush=True)
    if lost > len(tests) // 50:
        sys.exit(f"tia record: too many profiles are unreadable; see {scratch}")

    spans, of_function = {}, collections.defaultdict(set)
    with concurrent.futures.ProcessPoolExecutor(10) as pool:
        for _, found in pool.map(function_spans, binaries, binaries.values(), [scratch] * len(binaries)):
            for name, path, lo, hi in found:
                of_function[name].add(spans.setdefault((path, lo, hi), len(spans)))
    print(f"tia record: {len(spans)} functions", flush=True)
    shutil.rmtree(scratch, ignore_errors=True)

    ran = [bytearray((len(tests) + 7) // 8) for _ in spans]
    for i, test in enumerate(tests):
        byte, bit = i >> 3, 1 << (i & 7)
        for name in executed[test]:
            for span in of_function.get(name, ()):
                ran[span][byte] |= bit
    fresh = args.map + ".new"
    if os.path.exists(fresh):
        os.remove(fresh)
    db = sqlite3.connect(fresh)
    db.executescript("create table meta(commit_id text); create table test(id integer primary key, kernel text, binary text, name text);"
                     "create table span(path text, lo int, hi int, tests blob); create index of_path on span(path);")
    db.execute("insert into meta values (?)", (head,))
    db.executemany("insert into test values (?,?,?,?)", [(i, *t) for i, t in enumerate(tests)])
    db.executemany("insert into span values (?,?,?,?)",
                   ((p, lo, hi, zlib.compress(bytes(ran[i]), 1)) for (p, lo, hi), i in spans.items()))
    db.commit()
    db.close()
    os.replace(fresh, args.map)
    print(f"tia record: {args.map} @ {head[:12]}, {os.path.getsize(args.map) >> 20} MB")


# --- select ---------------------------------------------------------------

HUNK = re.compile(r"^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@", re.M)
ITEM = re.compile(r"^(\s*)(?:pub(?:\([^)]*\))?\s+)?(?:default\s+|async\s+|const\s+(?=fn|unsafe|extern)|unsafe\s+|extern\s+\"[^\"]*\"\s+)*"
                  r"(fn|struct|enum|trait|type|const|static|union|macro_rules!|mod)\s+(?:mut\s+)?(\w+)")
IMPL = re.compile(r"^(\s*)(?:unsafe\s+)?impl\b(.*)")
SILENT = re.compile(r"^\s*(//.*)?$")
# Names too common to follow; the type they belong to is followed instead.
COMMON = 400


class Selection:
    def __init__(self, path):
        self.db = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        self.commit, = self.db.execute("select commit_id from meta").fetchone()
        self.tests = [t for _, *t in self.db.execute("select * from test order by id")]
        self.hit = 0
        self.everything = None
        self.crates, self.why = set(), []
        self.spans, self.text, self.counts = {}, {}, {}
        self.names, self.seen, self.done = [], set(), set()

    def spans_of(self, path):
        if path not in self.spans:
            self.spans[path] = self.db.execute("select lo, hi, tests from span where path = ?", (path,)).fetchall()
        return self.spans[path]

    def hit_line(self, path, line):
        """The tests of the functions around a line of the map's commit."""
        found = False
        for lo, hi, tests in self.spans_of(path):
            if lo <= line <= hi:
                found = True
                self.hit |= int.from_bytes(zlib.decompress(tests), "little")
        return found

    def lines(self, commit, path):
        """The file's lines at a commit; at the work tree when it is None."""
        if (commit, path) not in self.text:
            if commit is None:
                full = os.path.join(ROOT, path)
                text = open(full, errors="replace").read() if os.path.exists(full) else ""
            else:
                text = git("show", f"{commit}:./{path}", ok=(0, 128))
            self.text[(commit, path)] = text.splitlines()
        return self.text[(commit, path)]

    @staticmethod
    def item_at(lines, index):
        """((kind, name), implementing type, whether other crates can name it)
        of the item holding a line."""
        while index < len(lines) and re.match(r"^\s*(#\[|//|$|\)\]|\)\])", lines[index]):
            index += 1  # an attribute belongs to the item below it
        if index >= len(lines):
            return None
        indent = len(lines[index]) - len(lines[index].lstrip())
        item, first, public = None, True, False
        for i in range(index, -1, -1):
            line = lines[i]
            if not line.strip():
                continue
            here = len(line) - len(line.lstrip())
            if not first and here >= indent:
                continue
            m = ITEM.match(line)
            if m and item is None:
                item, indent, first = (m[2], m[3]), here, False
                public = bool(re.match(r"\s*(pub\s|macro_rules!)", line))
                if here == 0:
                    break
                continue
            m = IMPL.match(line)
            if m:
                head = m[2].split(" where ")[0].split("{")[0]
                head = head.split(" for ")[-1] if " for " in head else re.sub(r"^\s*<.*?>\s+", " ", head)
                owner = re.findall(r"\b([A-Z]\w*)\b", head)
                return (item or ("impl", owner[0] if owner else ""), owner[0] if owner else None, public or " for " in m[2])
            if here < indent:
                indent = here
            first = False
            if here == 0 and item:
                break
        return (item, None, public) if item else None

    def follow(self, name, only=None):
        """Has the functions mentioning a name (under one path, if given), and
        the constants, aliases and macros that do, affected."""
        if name and (name, only) not in self.seen:
            self.seen.add((name, only))
            self.names.append((name, only))

    def resolve(self):
        """Follows the collected names, one search for all of a level."""
        while self.names and self.everything is None:
            level, self.names = collections.defaultdict(set), []
            for name, only in self.seen - self.done:
                level[name].add(only)
            self.done |= self.seen
            patterns = [x for name in sorted(level) for x in ("-e", name)]
            found = git("grep", "-I", "-n", "-w", "-F", *patterns, self.commit, "--", *(p.rstrip("/") for p in SOURCES), ok=(0, 1))
            mentions = collections.Counter()
            for line in found.splitlines():
                _, path, number, text = line.split(":", 3)
                if not path.endswith(".rs") or SILENT.match(text) or text.lstrip().startswith("use "):
                    continue
                for name in {w for w in re.findall(r"\w+", text) if w in level}:
                    if any(only is None or path.startswith(only) for only in level[name]):
                        mentions[name] += 1
                        self.mention(path, int(number), text)
            self.why += [f"{name}: {mentions[name]} mentions" for name in sorted(level)]

    def mention(self, path, number, text):
        if self.hit_line(path, number):
            return
        lines = self.lines(self.commit, path)
        m = IMPL.match(text)
        if m:  # every function of the type's implementations
            end = next((i for i in range(number, len(lines)) if lines[i].startswith(m[1] + "}")), number)
            for lo, hi, tests in self.spans_of(path):
                if number <= lo and hi <= end + 1:
                    self.hit |= int.from_bytes(zlib.decompress(tests), "little")
            return
        item = self.item_at(lines, number - 1)
        # A type that contains a changed one behaves as before; what a
        # constant, an alias or a macro mentions is what it is.
        if item and item[0][0] in ("const", "static", "type", "macro_rules!"):
            self.follow(item[0][1], None if item[2] else self.crate(path))

    @staticmethod
    def crate(path):
        return "/".join(path.split("/")[:2]) + "/"

    @staticmethod
    def imports(lines):
        """{(full path, whether public)} of a file's `use` items."""
        found = set()
        for public, tree in re.findall(r"^\s*(pub(?:\([^)]*\))?\s+)?use\s+([^;]+);", "\n".join(lines), re.M):
            work = [("", re.sub(r"//.*", "", tree))]
            while work:
                prefix, tree = work.pop()
                tree = tree.strip()
                if tree == "self":
                    prefix, tree = prefix.strip().removesuffix("::"), ""
                elif not tree:
                    continue  # after a last comma
                if "{" not in tree:
                    found.add((prefix + re.sub(r"\s+", " ", tree), bool(public)))
                    continue
                head, inner = tree.split("{", 1)
                depth, part = 0, ""
                for c in inner[:inner.rindex("}")]:
                    depth += (c == "{") - (c == "}")
                    if c == "," and depth == 0:
                        work.append((prefix + head, part))
                        part = ""
                    else:
                        part += c
                work.append((prefix + head, part))
        return found

    def item(self, path, lines, index):
        """Follows the item that holds a changed line outside any function."""
        if self.in_use(lines, index):
            return  # `change` compares the files' imports
        item = self.item_at(lines, index)
        if item is None:
            if not re.match(r"^[\s})\];,]*$", lines[index]):
                self.follow_file(path)
            return
        (kind, name), owner, public = item
        if kind == "mod":
            return  # the new module's own lines say what changed
        if kind == "fn" and self.is_test(lines, index):
            return  # a new test is unknown to the map and runs
        if kind == "fn" and self.count(name) > COMMON:
            name = owner or name
        self.follow(name, None if public else self.crate(path))

    @staticmethod
    def in_use(lines, index):
        for i in range(index, max(-1, index - 60), -1):
            if i != index and re.search(r";\s*(//.*)?$|^\s*$|}\s*$", lines[i]):
                return False  # an item ended above the line
            if re.match(r"\s*(pub(\([^)]*\))?\s+)?use\b", lines[i]):
                return True
        return False

    @staticmethod
    def is_test(lines, index):
        return any("#[test]" in line for line in lines[max(0, index - 6):index + 1])

    def count(self, name):
        if name not in self.counts:
            found = git("grep", "-I", "-c", "-w", "-F", "-e", name, self.commit, "--", "crates", ok=(0, 1))
            self.counts[name] = sum(int(line.rsplit(":", 1)[1]) for line in found.splitlines())
        return self.counts[name]

    def follow_file(self, path):
        for _, _, tests in self.spans_of(path):
            self.hit |= int.from_bytes(zlib.decompress(tests), "little")

    def back(self, base, path):
        """Carries a line of `base` to the map's commit."""
        hunks = [] if base == self.commit else [
            (int(a), int(b or 1), int(c), int(d or 1)) for a, b, c, d in HUNK.findall(git("diff", "-U0", self.commit, base, "--", path))]

        def carry(line):
            delta = 0
            for old, old_n, new, new_n in hunks:
                if new_n and new <= line < new + new_n:
                    return [*range(old, old + old_n)] or [old, old + 1]
                if line >= new + new_n:
                    delta += old_n - new_n
            return [line + delta]
        return carry

    def change(self, base, path):
        name = os.path.basename(path)
        if name in ("Cargo.toml", "Cargo.lock", "build.rs", "rust-toolchain.toml") or path.startswith(".cargo/"):
            self.everything = path
            return
        if not path.startswith(SOURCES):
            return
        if not path.endswith(".rs"):
            if not path.endswith(".md"):
                self.crates.add(path.split("/")[1])
            return
        old, new = self.lines(base, path), self.lines(None, path)
        # An import counts when it names another thing than before.
        for tree, public in self.imports(old) ^ self.imports(new):
            self.follow(re.findall(r"\w+|\*", tree)[-1].strip("*"), None if public else path)
        carry = self.back(base, path)
        for a, b, c, d in HUNK.findall(git("diff", "-U0", base, "--", path)):
            a, b, c, d = int(a), int(b or 1), int(c), int(d or 1)
            removed, added = range(a, a + b), range(c, c + d)
            if all(SILENT.match(old[i - 1]) for i in removed) and all(SILENT.match(new[i - 1]) for i in added):
                continue
            # A pure insertion belongs to the function open around it.
            for line in removed if b else (a, a + 1):
                if b and SILENT.match(old[line - 1]):
                    continue
                covered = [self.hit_line(path, at) for at in carry(line)] if line else [False]
                if b and not any(covered):
                    self.item(path, old, line - 1)
                elif not b and not all(covered):
                    break
            else:
                if not b:
                    continue
            if d and (not b or not self.inside(path, carry(a))):
                for line in added:
                    if not SILENT.match(new[line - 1]):
                        self.item(path, new, line - 1)

    def inside(self, path, lines):
        return any(lo <= line <= hi for lo, hi, _ in self.spans_of(path) for line in lines)

    def selected(self):
        """The affected tests, or None for every one."""
        if self.everything:
            return None
        chosen = {tuple(t) for i, t in enumerate(self.tests) if self.hit >> i & 1}
        return chosen | {tuple(t) for t in self.tests if t[1].split("::")[0] in self.crates}


def select(args):
    """(tests the map knows, affected tests or None for all, notes)"""
    s = Selection(args.map)
    changed = git("diff", "--name-only", "--relative", args.base, "--", ".").splitlines()
    changed += git("ls-files", "-o", "--exclude-standard", "--", ".").splitlines()
    for path in changed:
        s.change(args.base, path)
        if s.everything:
            break
    s.resolve()
    chosen = s.selected()
    notes = [f"map @ {s.commit[:12]}, {len(changed)} files changed since {args.base[:12]}"]
    notes += [f"everything: {s.everything}"] if s.everything else s.why
    return {tuple(t) for t in s.tests}, chosen, notes


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="cmd", required=True)
    rec = sub.add_parser("record")
    rec.add_argument("--map", default=DEFAULT_MAP)
    rec.add_argument("--target", default=os.path.join(STATE, "target"))
    rec.add_argument("--jobs", type=int, default=20)
    sel = sub.add_parser("select")
    sel.add_argument("--base", required=True, help="the commit whose tests are known to pass")
    sel.add_argument("--map", default=DEFAULT_MAP)
    sel.add_argument("-v", action="store_true", help="list the tests")
    args = parser.parse_args()
    if args.cmd == "record":
        return record(args)
    known, chosen, notes = select(args)
    print("\n".join(notes))
    print(f"{len(known) if chosen is None else len(chosen)} of {len(known)} tests")
    for test in sorted(chosen or ()) if args.v else ():
        print(" ".join(test))


if __name__ == "__main__":
    main()
