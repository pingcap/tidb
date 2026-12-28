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

Most tests of the NextGen scope run under both kernels. A change of a function
that depends on the kernel affects all its tests under both. Another change
runs all its tests under classic, and under NextGen as many as run each
kernel-dependent function they reach COVER times.

What this cannot see: a new trait method that callers reach without naming it
or its type. Every test is run from time to time for that reason.
"""

import argparse
import array
import bisect
import array
import collections
import concurrent.futures
import glob
import hashlib
import heapq
import io
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tarfile
import tempfile
import tomllib
import zlib

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))  # rust/
LLVM = os.environ.get("TIA_LLVM_BIN", "/opt/homebrew/opt/llvm/bin")
STATE = os.path.join(os.path.expanduser("~"), ".cargo", "tidb-tia")
DEFAULT_MAP = os.path.join(STATE, "map.sqlite")
# The gate's NextGen scope: every test of these crates, and in the others the
# tests that ask for the kernel (`kernel_tests`).
NEXTGEN = ("tidb-session", "tidb-ddl", "tidb-model")
COVER = 5  # NextGen tests per kernel-dependent function, for a change outside them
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
    mark_kernel(fresh)
    os.replace(fresh, args.map)
    print(f"tia record: {args.map} @ {head[:12]}, {os.path.getsize(args.map) >> 20} MB")


ASKS = re.compile(r"\b(is_next_gen|is_classic|is_starter|is_premium|is_premium_reserved)\b")


TEST = re.compile(r"^([ \t]*)#\[test\]\n(?:\1#\[[^\n]*\n)*\1(?:pub )?fn (\w+)\(.*?^\1\}", re.M | re.S)


def kernel_tests():
    """{(crate, test function)} outside NEXTGEN whose own body asks for the
    kernel: under classic alone, half of what they check would never run."""
    files = git("grep", "-lE", r"is_next_gen|is_classic|is_starter|is_premium", "--", "crates/*.rs").split()
    return {(path.split("/")[1], test[2])
            for path in files if path.split("/")[1] not in NEXTGEN
            for test in TEST.finditer(open(os.path.join(ROOT, path)).read()) if ASKS.search(test[0])}


def mark_kernel(path):
    """Stores which functions depend on the kernel: they ask for it, or run in
    a test under one kernel and not under the other in a third of the cases."""
    import numpy
    db = sqlite3.connect(path)
    commit, = db.execute("select commit_id from meta").fetchone()
    index = {tuple(t): i for i, *t in db.execute("select * from test order by id")}
    pairs = [(index["classic", b, n], i) for (kernel, b, n), i in index.items() if kernel == "nextgen" and ("classic", b, n) in index]
    classic, nextgen = (numpy.array(side) for side in zip(*pairs))
    texts, marked = {}, []
    for row, file, lo, hi, tests in db.execute("select rowid, path, lo, hi, tests from span"):
        ran = numpy.unpackbits(numpy.frombuffer(zlib.decompress(tests), numpy.uint8), bitorder="little")
        a, b = ran[classic], ran[nextgen]
        differ, either = int((a != b).sum()), int((a | b).sum())
        if not either:
            continue
        if file not in texts:
            texts[file] = git("show", f"{commit}:./{file}", ok=(0, 128)).splitlines()
        if differ * 3 >= either or ASKS.search("\n".join(texts[file][lo - 1:hi])):
            marked.append((row,))
    db.execute("create table kernel(span integer primary key)")
    db.executemany("insert into kernel values (?)", marked)
    db.commit()
    db.close()


def index_words(path):
    """Stores the source files of the map's commit and, for each word, the
    lines that hold it, numbered through all files. A selection asks for
    thousands of names, and each `git grep` reads every file again."""
    db = sqlite3.connect(path)
    commit, = db.execute("select commit_id from meta").fetchone()
    tar = subprocess.run(["git", "archive", "--format=tar", commit, *SOURCES], cwd=ROOT, capture_output=True, check=True).stdout
    files, words, first = [], collections.defaultdict(lambda: array.array("I")), 0
    with tarfile.open(fileobj=io.BytesIO(tar)) as members:
        for member in members:
            if not member.isfile() or not member.name.endswith(".rs"):
                continue
            text = members.extractfile(member).read().decode(errors="replace")
            lines = text.splitlines()
            files.append((first, member.name, zlib.compress(text.encode(), 1)))
            for number, line in enumerate(lines, first + 1):
                for word in set(re.findall(r"\w+", line)):
                    words[word].append(number)
            first += len(lines)
    db.execute("create table file(first integer primary key, path text, text blob)")
    db.executemany("insert into file values (?, ?, ?)", files)
    db.execute("create index file_path on file(path)")
    db.execute("create table word(word text primary key, lines blob) without rowid")
    db.executemany("insert into word values (?, ?)", ((w, zlib.compress(words[w].tobytes(), 1)) for w in sorted(words)))
    db.commit()
    db.close()


# --- select ---------------------------------------------------------------

HUNK = re.compile(r"^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@", re.M)
ITEM = re.compile(r"^(\s*)(?:pub(?:\([^)]*\))?\s+)?(?:default\s+|async\s+|const\s+(?=fn|unsafe|extern)|unsafe\s+|extern\s+\"[^\"]*\"\s+)*"
                  r"(fn|struct|enum|trait|type|const|static|union|macro_rules!|mod)\s+(?:mut\s+)?(\w+)")
CLOSES = re.compile(r"^[\s})\];,]*$")
IMPL = re.compile(r"^(\s*)(?:unsafe\s+)?impl\b(.*)")
SILENT = re.compile(r"^\s*(//.*)?$")
# Names too common to follow; the type they belong to is followed instead.
COMMON = 400


class Selection:
    def __init__(self, path):
        self.db = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        if not self.db.execute("select 1 from sqlite_master where name = 'kernel'").fetchone():
            mark_kernel(path)
        if not self.db.execute("select 1 from sqlite_master where name = 'word'").fetchone():
            index_words(path)
        self.commit, = self.db.execute("select commit_id from meta").fetchone()
        self.tests = [t for _, *t in self.db.execute("select * from test order by id")]
        self.hit = 0
        self.both = 0  # hit through a kernel-dependent function
        self.everything = None
        self.crates, self.why = set(), []
        self.spans, self.text = {}, {}
        self.files = self.db.execute("select first, path from file order by first").fetchall()
        self.names, self.seen, self.done = [], set(), set()

    def spans_of(self, path):
        if path not in self.spans:
            self.spans[path] = self.db.execute(
                "select lo, hi, tests, kernel.span from span left join kernel on kernel.span = span.rowid where path = ?", (path,)).fetchall()
        return self.spans[path]

    def take(self, tests, kernel):
        tests = int.from_bytes(zlib.decompress(tests), "little")
        self.hit |= tests
        if kernel is not None:
            self.both |= tests

    def hit_line(self, path, line):
        """The tests of the functions around a line of the map's commit."""
        found = False
        for lo, hi, tests, kernel in self.spans_of(path):
            if lo <= line <= hi:
                found = True
                self.take(tests, kernel)
        return found

    def lines(self, commit, path):
        """The file's lines at a commit; at the work tree when it is None."""
        if (commit, path) not in self.text:
            if commit is None:
                full = os.path.join(ROOT, path)
                text = open(full, errors="replace").read() if os.path.exists(full) else ""
            else:
                known = commit == self.commit and self.db.execute("select text from file where path = ?", (path,)).fetchone()
                text = zlib.decompress(known[0]).decode() if known else git("show", f"{commit}:./{path}", ok=(0, 128))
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
        """Follows the collected names to where they are mentioned."""
        while self.names and self.everything is None:
            level, self.names = collections.defaultdict(set), []
            for name, only in self.seen - self.done:
                level[name].add(only)
            self.done |= self.seen
            for name in sorted(level):
                mentions = 0
                for path, number in self.places(name):
                    if not any(only is None or path.startswith(only) for only in level[name]):
                        continue
                    text = self.lines(self.commit, path)[number - 1]
                    if not SILENT.match(text) and not text.lstrip().startswith("use "):
                        mentions += 1
                        self.mention(path, number, text)
                self.why.append(f"{name}: {mentions} mentions")

    def places(self, name):
        """[(path, line)] of a name at the map's commit."""
        found = self.db.execute("select lines from word where word = ?", (name,)).fetchone()
        places = []
        for number in array.array("I", zlib.decompress(found[0])) if found else ():
            first, path = self.files[bisect.bisect_left(self.files, (number,)) - 1]
            places.append((path, number - first))
        return places

    def mention(self, path, number, text):
        if self.hit_line(path, number):
            return
        lines = self.lines(self.commit, path)
        m = IMPL.match(text)
        if m:  # every function of the type's implementations
            end = next((i for i in range(number, len(lines)) if lines[i].startswith(m[1] + "}")), number)
            for lo, hi, tests, kernel in self.spans_of(path):
                if number <= lo and hi <= end + 1:
                    self.take(tests, kernel)
            return
        item = self.item_at(lines, number - 1)
        # A type that contains a changed one behaves as before; what a
        # constant, an alias or a macro mentions is what it is. A trait's
        # associated type (no `=`) only bounds what is chosen elsewhere.
        if item and item[0][0] in ("const", "static", "type", "macro_rules!") and not (item[0][0] == "type" and "=" not in text):
            self.follow(item[0][1], None if item[2] else self.crate(path))

    @staticmethod
    def crate(path):
        return "/".join(path.split("/")[:2]) + "/"

    @staticmethod
    def imports(lines):
        """{(full path, whether public)} of a file's `use` items."""
        found = set()
        # Comments first: one inside a `use` list may hold a `;` or a brace.
        code = "\n".join(re.sub(r"//.*", "", line) for line in lines)
        for public, tree in re.findall(r"^\s*(pub(?:\([^)]*\))?\s+)?use\s+([\w\s:{},*#]+);", code, re.M):
            work = [("", tree)]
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
        if CLOSES.match(lines[index]):
            return  # the end of an item whose other lines say what changed
        if self.in_use(lines, index):
            return  # `change` compares the files' imports
        item = self.item_at(lines, index)
        if item is None:
            self.follow_file(path)
            return
        (kind, name), owner, public = item
        if kind == "mod":
            return  # the new module's own lines say what changed
        if kind == "fn" and self.is_test(lines, index):
            return  # a new test is unknown to the map and runs
        if kind == "fn" and len(self.places(name)) > COMMON:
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

    def follow_file(self, path):
        for _, _, tests, kernel in self.spans_of(path):
            self.take(tests, kernel)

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
        if name in ("Cargo.toml", "Cargo.lock"):
            if self.manifest(name, self.lines(base, path)) != self.manifest(name, self.lines(None, path)):
                self.everything = path
            return
        if name in ("build.rs", "rust-toolchain.toml") or path.startswith(".cargo/"):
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
            name = re.findall(r"\w+|\*", tree)[-1]
            if name != "_":
                self.follow(name.strip("*"), None if public else path)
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

    @staticmethod
    def manifest(name, lines):
        """What of a manifest can change a known test by itself. A dependency
        on another crate of the workspace cannot: the code that uses it does."""
        content = tomllib.loads("\n".join(lines))
        if name == "Cargo.lock":
            return [p for p in content.get("package", ()) if "source" in p]
        content.get("workspace", {}).pop("members", None)
        content.pop("test", None)  # a new test target's tests are unknown and run
        content.get("package", {}).pop("autotests", None)
        for kind in ("dependencies", "dev-dependencies"):
            content[kind] = {d: how for d, how in content.get(kind, {}).items()
                             if not isinstance(how, dict) or how.keys() != {"path"}}
        return content

    def inside(self, path, lines):
        return any(lo <= line <= hi for lo, hi, *_ in self.spans_of(path) for line in lines)

    def selected(self, seconds):
        """The affected tests, or None for every one."""
        if self.everything:
            return None
        for i, (_, binary, _) in enumerate(self.tests):
            if binary.split("::")[0] in self.crates:
                self.both |= 1 << i
        self.hit |= self.both
        run = self.hit & ~self.spare(seconds)
        return {tuple(t) for i, t in enumerate(self.tests) if run >> i & 1}

    def spare(self, seconds):
        """The NextGen tests that a change outside the kernel-dependent
        functions can leave out, as bits."""
        left = {i for i, t in enumerate(self.tests) if t[0] == "nextgen" and (self.hit & ~self.both) >> i & 1}
        if not left:
            return 0
        mask, functions = sum(1 << i for i in left), []
        reach = collections.Counter()
        for tests, in self.db.execute("select tests from span join kernel on kernel.span = span.rowid"):
            bits = bin(int.from_bytes(zlib.decompress(tests), "little") & mask)
            runs = [len(bits) - 1 - at.start() for at in re.finditer("1", bits)]
            reach.update(runs)
            functions.append(runs)
        # From the rarest function up, the tests that reach most for their time.
        worth = {i: reach[i] / (seconds.get(" ".join(self.tests[i]), 0.2) + 0.1) for i in left}
        for runs in sorted(functions, key=len):
            missing = COVER - sum(i not in left for i in runs)
            if missing > 0:
                left.difference_update(heapq.nlargest(missing, (i for i in runs if i in left), worth.get))
        self.why.insert(0, f"NextGen: {len(left)} tests run under classic alone")
        return sum(1 << i for i in left)


def select(args, seconds={}):
    """(tests the map knows, tests to run or None for all, notes). `seconds`
    says how long "KERNEL BINARY NAME" took, to prefer the cheap ones."""
    s = Selection(args.map)
    changed = git("diff", "--name-only", "--relative", args.base, "--", ".").splitlines()
    changed += git("ls-files", "-o", "--exclude-standard", "--", ".").splitlines()
    for path in changed:
        s.change(args.base, path)
        if s.everything:
            break
    s.resolve()
    chosen = s.selected(seconds)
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
