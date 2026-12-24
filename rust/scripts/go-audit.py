#!/usr/bin/env python3
"""Go/Rust divergence audit: what is left to read, printed side by side.

    python3 -I rust/scripts/go-audit.py <go-master-tree> status
    python3 -I rust/scripts/go-audit.py <go-master-tree> pack OUT [--changed BASE | --all]
        [--files REGEX] [--lines N]
    python3 -I rust/scripts/go-audit.py <go-master-tree> record COVERAGE.tsv...

An audit reads a Go function beside the Rust that ports it. This script finds
the pairs, so a reader spends no time searching, and remembers which pairs were
read, so the next audit reads only what changed. A Go function's Rust side is
the first of these that exists:

  cited      a fn go-call-audit.py takes as its port (``/// Go `X`.``, or the
             fn of its name in a module whose Go home is its file or package)
  named      a fn of its name, where the name is unique in Go or the Rust file
             cites the Go file
  mentioned  a fn whose comments name it (`X` in backquotes); of a long one,
             only the lines around the name and around what changed
  file       a Rust file whose comments name it: its path, not its text

The ledger (rust/docs/parity/go-audit.tsv) has one row per Go file:

    go file <TAB> level <TAB> Go commit <TAB> Rust commit

`level` is full, partial, skimmed or not-read. A function of a `full` or
`skimmed` file is stale when its Go body, or the set of Rust bodies that port
it, differs from the one at those commits; comments and white space do not
count, and neither does moving a function. `partial` and `not-read` files stay
to do as a whole. What stands outside functions (constants, types, error
tables) is one more entry of its file, `(top level)`, in Go and in Rust.

  status  what is stale or unread, per Go package.
  pack    writes the pairs to read into OUT/NNN-<package>.md, about N lines
          each (default 6000: one reader's sitting), biggest signals first, and
          OUT/INDEX.tsv. Default: everything the ledger leaves to do. --changed
          BASE: only pairs whose Rust changed since BASE (the review of a
          branch). Both list last, as `rust-only`, the Rust that changed and
          has no Go function known: helpers, and lines outside functions.
          --all: ignores the ledger.
  record  merges coverage rows (`go file <TAB> level [<TAB> note]`) into the
          ledger at the trees' current commits. Both trees must be clean there.

Only packages linked into cmd/tidb-server (and client-go) are listed.

Signals printed with a pair are hints, not findings: `no port` (none of the
four; it may still exist under another name), `calls` (Go calls whose ports the Rust port never reaches),
`text` (string literals of Go absent from the port).
"""

import collections
import hashlib
import importlib.util
import multiprocessing
import pickle
import re
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
RUST = HERE.parent
LEDGER = RUST / "docs/parity/go-audit.tsv"
CACHE = Path.home() / ".cache/tidb-go-audit"
LEVELS = ("full", "skimmed", "partial", "not-read")
WORKERS = 6
LONG, AROUND = 200, 40  # lines of a fn printed whole; lines around a mention

spec = importlib.util.spec_from_file_location("go_call_audit", HERE / "go-call-audit.py")
base = importlib.util.module_from_spec(spec)
spec.loader.exec_module(base)

MODULES = [  # (directory of the Go tree, its import path)
    ("pkg", "github.com/pingcap/tidb/pkg"),
    ("cmd/tidb-server", "github.com/pingcap/tidb/cmd/tidb-server"),
    ("br/pkg", "github.com/pingcap/tidb/br/pkg"),
    ("lightning/pkg", "github.com/pingcap/tidb/lightning/pkg"),
]
# `Name`, `Type.Method`, `pkg.Name`: Rust fns are snake case, so a name with a
# capital in it is a Go function where Go has one of that name.
MENTION = re.compile(r"`\*?([A-Za-z_][\w.]*[A-Z]\w*|[A-Z]\w+)(?:\(\))?`")
GO_BASENAME = re.compile(r"\b([a-z][\w-]*\.go)\b")
SKIP = ("/testdata/", "/mock", "/testkit/", "/pkg/parser/parser.go", "/pkg/parser/hintparser.go")  # the last two: goyacc's
TOP = "(top level)"


def git(tree, *args):
    return subprocess.run(["git", "-C", str(tree), *args], capture_output=True, text=True, check=True).stdout


def digest(lines):
    """A body's identity: its code without comment lines and white space."""
    code = "".join("".join(l.split()) for l in lines if not l.lstrip().startswith("//"))
    return hashlib.sha1(code.encode()).hexdigest()[:12]


def comment_start(lines, first):
    """The first line of the comments and attributes above line `first`."""
    while first > 1 and lines[first - 2].lstrip().startswith(("//", "#[")):
        first -= 1
    return first


def top_lines(lines, spans):
    """The numbers of the code lines outside functions, imports and test modules."""
    inside = set()
    for first, last in spans:
        inside.update(range(first, last + 1))
    out, until = [], None  # `until`: the line that ends a block being skipped
    for n, line in enumerate(lines, 1):
        text = line.strip()
        if until is not None:
            if line.rstrip() == until or (until == ";" and text.endswith(";")):
                until = None
        elif line.startswith("import ("):
            until = ")"
        elif re.match(r"(pub(\(\w+\))? )?use ", text):
            until = None if text.endswith(";") else ";"
        elif text == "#[cfg(test)]" and n < len(lines) and re.match(r"\s*(pub(\(\w+\))? )?mod \w+ \{$", lines[n]):
            until = line[: len(line) - len(line.lstrip())] + "}"
        elif n not in inside and text and not text.startswith(("//", "import ", "package ")):
            out.append(n)
    return out


def rust_tops(root, crate, spans):
    """{Rust file: digest of what stands outside its functions}"""
    out = {}
    for path in sorted((crate / "src").rglob("*.rs")):
        if not base.is_test_path(path):
            rel, lines = str(path.relative_to(root)), path.read_text(encoding="utf-8").splitlines()
            out[rel] = digest([lines[n - 1] for n in top_lines(lines, spans.get(rel, ()))])
    return out


def _rust_fns(args):
    root, crate = args
    base.RUST = root
    out, texts, names = [], {}, {}
    for rel, line, name, claim, words, home, _, literals, last in base.rust_fns([crate]):
        if rel not in texts:
            text = (root / rel).read_text(encoding="utf-8")
            lines = text.splitlines()
            comments = " ".join(l.lstrip().lstrip("/!").strip() for l in lines if l.lstrip().startswith("//"))
            names[rel] = frozenset(MENTION.findall(comments)), frozenset(GO_BASENAME.findall(text))
            texts[rel] = lines
        lines = texts[rel]
        comments = " ".join(
            l.lstrip().lstrip("/!").strip() for l in lines[comment_start(lines, line) - 1 : last] if l.lstrip().startswith("//")
        )
        out.append(
            (rel, line, last, name, claim, words, home, literals, digest(lines[line - 1 : last]),
             frozenset(MENTION.findall(comments)))
        )
    spans = collections.defaultdict(list)
    for fn in out:
        spans[fn[0]].append(fn[1:3])
    return out, names, rust_tops(root, crate, spans)


def go_file(fid, spans, go_root, cgo):
    path = spans[fid][0]
    try:
        return str(path.relative_to(go_root))
    except ValueError:
        return "client-go/" + str(path.relative_to(cgo))


def go_functions(mentions, cites, go):
    """The Go functions that names in a Rust file's comments stand for: the
    only one of the name, else the one in a Go file the Rust file cites."""
    for claim in mentions:
        fid = base.resolve_claim(claim, go)
        if not fid and "." not in claim:
            near = [f for f in go.by_name.get(claim, ()) if go.spans[f][0].name in cites]
            fid = near[0] if len(near) == 1 else None
        if fid:
            yield fid


def build_index(go_root: Path, rust_root: Path):
    """The pairs of two source trees: {"go": {id: ...}, "rust": [fn],
    "ports": {id: (how, [fn])}, "files": {id: [Rust file]},
    "tops": {Rust file: digest of its top level}}."""
    go = base.Go()
    roots = []
    for sub, module in MODULES:
        if (go_root / sub).is_dir():
            go.parse(go_root / sub, sub, module, SKIP)
            roots.append((module, sub))
    cgo = base.client_go_dir(go_root)
    if cgo:
        go.parse(cgo, "client-go", "github.com/tikv/client-go/v2", ("/testdata/", "/mock", "/integration_tests/", "/examples/", "/testutils/"))
        roots.append(("github.com/tikv/client-go/v2", "client-go"))
    go.resolve_calls(roots)

    base.RUST = rust_root
    with multiprocessing.get_context("fork").Pool(WORKERS) as pool:
        parts = pool.map(_rust_fns, [(rust_root, d) for d in base.rust_dirs()], chunksize=4)
    rust, seen = [], set()
    names = {rel: n for _, part, _ in parts for rel, n in part.items()}
    cited, named, mentioned = (collections.defaultdict(list) for _ in range(3))
    by_snake = collections.defaultdict(list)
    for fid, (_, _, name) in go.funcs.items():
        by_snake[base.snake(name)].append(fid)
    for rel, line, last, name, claim, words, home, literals, sha, mentions in (f for p, _, _ in parts for f in p):
        if (rel, line) in seen:  # a Drop body also stands under its type's name
            continue
        seen.add((rel, line))
        fn = (rel, line, last, name, words, literals, sha)
        rust.append(fn)
        gid, _, _ = base.resolve_port(name, claim, home, go)
        if gid:
            cited[gid].append(fn)
        same = by_snake.get(name, ())
        for fid in same:
            if len(same) == 1 or go.spans[fid][0].name in names[rel][1]:
                named[fid].append(fn)
        for fid in go_functions(mentions, names[rel][1], go):
            mentioned[fid].append(fn)
    mentioning = collections.defaultdict(list)
    for rel, (mentions, cites) in names.items():
        for fid in go_functions(mentions, cites, go):
            mentioning[fid].append(rel)
    texts, out, names_of = {}, {}, {}
    for fid, (path, first, last) in go.spans.items():
        if path not in names_of:
            names_of[path] = go_file(fid, go.spans, go_root, cgo)
        if path not in texts:
            texts[path] = path.read_text(encoding="utf-8").splitlines()
        out[fid] = {
            "file": names_of[path], "path": str(path), "first": first, "last": min(last, len(texts[path])),
            "name": fid.rsplit(":", 1)[1], "sha": digest(texts[path][first - 1 : last]),
            "calls": sorted(go.calls.get(fid, ())), "literals": go.literals[fid], "top": None,
        }
    spans = collections.defaultdict(list)
    for path, first, last in go.spans.values():
        spans[path].append((first, last))
    cited_by = collections.defaultdict(list)
    for rel, (_, cites) in names.items():
        for name in cites:
            cited_by[name].append(rel)
    files = collections.defaultdict(list)
    for path, lines in texts.items():
        if top := top_lines(lines, spans[path]):
            file = names_of[path]
            fid = f"{file}:{TOP}"
            out[fid] = {
                "file": file, "path": str(path), "first": 0, "last": len(top), "name": TOP,
                "sha": digest([lines[n - 1] for n in top]), "calls": [], "literals": set(), "top": top,
            }
            package = file.split("/")[-2]
            files[fid] = [r for r in cited_by[path.name] if package.replace("_", "") in r.replace("_", "").replace("-", "")]
    ports = {}
    for fid in out:
        for how, found in (("cited", cited), ("named", named), ("mentioned", mentioned)):
            if fid in found:
                ports[fid] = (how, found[fid])
                break
    return {"go": out, "rust": rust, "ports": ports, "tops": {rel: sha for _, _, t in parts for rel, sha in t.items()},
            "files": {f: sorted(r) for f, r in (*mentioning.items(), *files.items()) if r}}


def index_at(go_root, go_sha, rust_sha):
    """The index of two commits, built once and kept in ~/.cache."""
    code = hashlib.sha1((HERE / "go-call-audit.py").read_bytes() + Path(__file__).read_bytes()).hexdigest()[:8]
    cached = CACHE / f"{go_sha[:12]}-{rust_sha[:12]}-{code}.pickle"
    if cached.is_file():
        return pickle.loads(cached.read_bytes())
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp).resolve()
        for tree, sha, sub, paths in (
            (go_root, go_sha, "go", ["go.mod", *(m for m, _ in MODULES)]),
            (RUST.parent, rust_sha, "rust-tree", ["rust/crates", "rust/third_party/tikv-client-rs/src"]),
        ):
            (tmp / sub).mkdir()
            archive = subprocess.Popen(["git", "-C", str(tree), "archive", sha, *paths], stdout=subprocess.PIPE)
            subprocess.run(["tar", "-x", "-C", str(tmp / sub)], stdin=archive.stdout, check=True)
            if archive.wait():
                sys.exit(f"go-audit: cannot read {sha} of {tree}")
        index = build_index(tmp / "go", tmp / "rust-tree/rust")
    CACHE.mkdir(parents=True, exist_ok=True)
    for old in sorted(CACHE.glob("*.pickle"), key=lambda p: p.stat().st_mtime)[:-5]:
        old.unlink()
    cached.write_bytes(pickle.dumps(index))
    return index


def port(index, fid):
    return index["ports"].get(fid, ("", ()))[1]


def port_shas(index, fid):
    return frozenset(fn[6] for fn in port(index, fid))


def read_ledger():
    rows = {}
    if LEDGER.is_file():
        for line in LEDGER.read_text().splitlines():
            if line and not line.startswith("#"):
                file, level, go_sha, rust_sha = line.split("\t")
                rows[file] = (level, go_sha, rust_sha)
    return rows


def to_read(go_root, index):
    """({go id: reason}, [Rust fn], {Rust file: commit}) the ledger leaves to
    read: pairs, changed fns with no Go function, changed top levels."""
    ledger = read_ledger()
    audits = {v[1:] for v in ledger.values() if v[0] in ("full", "skimmed")}
    # The newest audit is the one that read the Rust without a Go function.
    newest = max(audits, key=lambda a: int(git(RUST.parent, "show", "-s", "--format=%ct", a[1])), default=None)
    then, rust_only, tops = {}, [], {}
    for audit in audits:
        old = index_at(go_root, *audit)
        then[audit] = {f: (g["sha"], port_shas(old, f)) for f, g in old["go"].items()}
        if audit == newest:
            known = {fn[6] for fn in old["rust"]}
            paired = {fn[:2] for _, fns in index["ports"].values() for fn in fns}
            rust_only = [fn for fn in index["rust"] if fn[6] not in known and fn[:2] not in paired]
            tops = {rel: audit[1] for rel, sha in index["tops"].items() if old["tops"].get(rel) != sha}
    out = {}
    for fid, g in index["go"].items():
        level, *audit = ledger.get(g["file"], ("not-read", "", ""))
        if level not in ("full", "skimmed"):
            out[fid] = level
            continue
        was = then[tuple(audit)].get(fid)
        if was is None:
            out[fid] = "new in Go"
        elif was[0] != g["sha"]:
            out[fid] = "Go changed"
        elif was[1] != port_shas(index, fid):
            out[fid] = "Rust changed"
    return out, rust_only, tops


def top_changes(index, rel, commit):
    """The changed lines outside the functions of a Rust file, with three lines
    around them."""
    lines = (RUST / rel).read_text(encoding="utf-8").splitlines()
    old = subprocess.run(["git", "-C", str(RUST.parent), "show", f"{commit}:rust/{rel}"], capture_output=True, text=True).stdout
    before = {"".join(l.split()) for l in old.splitlines()}
    top = top_lines(lines, [fn[1:3] for fn in index["rust"] if fn[0] == rel])
    new = [n for n in top if "".join(lines[n - 1].split()) not in before]
    now = {"".join(l.split()) for l in lines}
    gone = [l for l in old.splitlines() if l.strip() and not l.lstrip().startswith("//") and "".join(l.split()) not in now]
    keep = sorted({k for n in new for k in range(max(n - 3, 1), min(n + 3, len(lines)) + 1)})
    return [f"{n:5} {lines[n - 1]}" for n in keep] + ["  removed lines of the file:"] * bool(gone) + [f"    - {l}" for l in gone[:200]]


def changed_since(ref):
    """{rel: [(first, last)]} of the Rust lines changed since `ref`."""
    touched = collections.defaultdict(list)
    current = None
    for line in git(RUST.parent, "diff", "-U0", ref, "--", "rust").splitlines():
        if line.startswith("+++ "):
            current = line[4:].removeprefix("b/").removeprefix("rust/")
        elif line.startswith("@@") and current:
            m = re.search(r"\+(\d+)(?:,(\d+))?", line)
            first, count = int(m.group(1)), int(m.group(2) or 1)
            touched[current].append((first, first + max(count, 1) - 1))
    return touched


def signals(fid, index, words_of, literals_of):
    g, mine = index["go"][fid], port(index, fid)
    if not mine:
        return ["file" if fid in index["files"] else "no port"]
    out = []
    # Two hops of Rust helpers, as go-call-audit.py reaches.
    reach = frozenset().union(*(p[4] for p in mine))
    text = set().union(*(p[5] for p in mine))
    for _ in range(2):
        for word in list(reach):
            defs = words_of.get(word, ())
            if 0 < len(defs) <= 3:
                reach = reach.union(*defs)
                text |= literals_of[word]
    names = {p[3] for p in mine}
    lost = [
        index["go"][c]["name"] for c in g["calls"]
        if c != fid and c in index["go"] and (t := {p[3] for p in port(index, c)} - names) and not reach & t
    ]
    if lost:
        out.append("calls: " + ", ".join(lost))
    absent = sorted(l for l in g["literals"] if l not in text)
    if absent:
        out.append("text: " + ", ".join(repr(l[:60]) for l in absent[:6]))
    return out


def numbered(path, first, last, only=None):
    lines = Path(path).read_text(encoding="utf-8").splitlines()
    if only:
        return [f"{n:5} {lines[n - 1]}" for n in only]
    # The doc comment above says what the function promises.
    return [f"{n:5} {lines[n - 1]}" for n in range(comment_start(lines, first), last + 1)]


def rust_text(fn, how, go_name, touched):
    """A Rust fn's text; of a long fn that only mentions `go_name`, the parts
    near the mentions and near the changed lines."""
    rel, first, last = fn[:3]
    text = numbered(RUST / rel, first, last)
    if how != "mentioned" or len(text) <= LONG:
        return text
    start, short = last - len(text) + 1, go_name.rsplit(".", 1)[-1]
    near = {n for n, l in enumerate(text) if f"{short}`" in l or f"{short}()`" in l}
    near |= {n for n in range(len(text)) if any(a <= start + n <= b for a, b in touched.get(rel, ()))}
    keep = sorted({0} | {k for n in near for k in range(max(n - AROUND, 0), min(n + AROUND + 1, len(text)))})
    out, previous = [], -1
    for k in keep:
        if k != previous + 1:
            out.append(f"      ... {k - previous - 1} lines")
        out.append(text[k])
        previous = k
    if previous != len(text) - 1:
        out.append(f"      ... {len(text) - 1 - previous} lines")
    return out


def linked(go_root):
    """The package directories cmd/tidb-server links."""
    module = "github.com/pingcap/tidb/"
    deps = subprocess.run(["go", "list", "-deps", "./cmd/tidb-server"], cwd=go_root, capture_output=True, text=True, check=True).stdout
    return {d[len(module):] for d in deps.splitlines() if d.startswith(module)}


def pack(index, wanted, out: Path, budget, rust_only=(), tops={}, touched={}):
    if out.exists() and any(out.iterdir()):
        sys.exit(f"go-audit: {out} is not empty")
    out.mkdir(parents=True, exist_ok=True)
    words_of, literals_of = collections.defaultdict(list), collections.defaultdict(set)
    for fn in index["rust"]:
        words_of[fn[3]].append(fn[4])
        literals_of[fn[3]] |= fn[5]
    packages = collections.defaultdict(list)
    for fid, reason in wanted.items():
        g = index["go"][fid]
        packages[g["file"].rsplit("/", 1)[0]].append((g["file"], g["first"], fid, reason))
    rows, number = ["packet\tgo file\tgo function\treason\tsignals\n"], 0
    printed = {}  # a Rust fn that ports several Go functions is printed once

    def flush(package, chunk):
        nonlocal number
        number += 1
        name = f"{number:03}-{package.replace('/', '-')}.md"
        (out / name).write_text("\n".join(chunk) + "\n", encoding="utf-8")
        return name

    for package, items in sorted(packages.items()):
        by_file = collections.defaultdict(list)
        for file, _, fid, reason in sorted(items):
            by_file[file].append((fid, reason, signals(fid, index, words_of, literals_of)))
        # A Go file stays whole; the ones with the most signals come first.
        files = sorted(by_file.items(), key=lambda kv: (-sum(1 for x in kv[1] if x[2]), kv[0]))
        chunk, pending = [], []
        printed.clear()
        for file, fns in files:
            for fid, reason, sig in fns:
                g = index["go"][fid]
                chunk += [f"\n## Go {g['name']}  {file}:{g['first']}  ({reason})", *(f"! {s}" for s in sig)]
                chunk += numbered(g["path"], g["first"], g["last"], g["top"])
                if not port(index, fid):
                    chunk += [f"--- Rust file {rel} names it" for rel in index["files"].get(fid, ())]
                how = index["ports"].get(fid, ("",))[0]
                for fn in port(index, fid):
                    rel, line, _, name = fn[:4]
                    if (rel, line) in printed:
                        chunk.append(f"--- Rust {rel}:{line} `{name}`: printed above, under Go {printed[(rel, line)]}")
                        continue
                    text = rust_text(fn, how, g["name"], touched)
                    if not any(l.startswith("      ... ") for l in text[1:]):
                        printed[(rel, line)] = g["name"]
                    chunk += [f"--- Rust {rel}:{line} `{name}` ({how})", *text]
                pending.append(f"{file}\t{g['name']}\t{reason}\t{'; '.join(sig)}\n")
                if len(chunk) >= budget:
                    name = flush(package, chunk)
                    rows += [f"{name}\t{p}" for p in pending]
                    chunk, pending = [], []
                    printed.clear()
        if chunk:
            name = flush(package, chunk)
            rows += [f"{name}\t{p}" for p in pending]
    chunk = []
    for rel, line, last, name, *_ in rust_only:
        chunk += [f"\n--- Rust {rel}:{line} `{name}` (no Go function known)", *numbered(RUST / rel, line, last)]
        if len(chunk) >= budget:
            flush("rust-only", chunk)
            chunk = []
    for rel, commit in sorted(tops.items()):
        if text := top_changes(index, rel, commit):
            chunk += [f"\n--- Rust {rel} {TOP}, changed since {commit}", *text]
    if chunk:
        flush("rust-only", chunk)
    (out / "INDEX.tsv").write_text("".join(rows), encoding="utf-8")
    print(f"go-audit: {len(wanted)} Go functions, {len(rust_only)} Rust functions and {len(tops)} top levels with no Go function in {number} packets under {out}")


def status(index, wanted, rust_only, tops):
    lines = collections.Counter()
    todo = collections.defaultdict(collections.Counter)
    for fid, g in index["go"].items():
        size = g["last"] - g["first"] + 1
        package = "/".join(g["file"].split("/")[:3 if g["file"].startswith("pkg/") else 2])
        lines[package] += size
        if fid in wanted:
            todo[package][wanted[fid]] += size
    left = sum(sum(c.values()) for c in todo.values())
    total = sum(lines.values())
    print(f"{total - left} of {total} Go function lines audited and unchanged ({100 * (total - left) / total:.1f}%)")
    if rust_only or tops:
        print(f"{sum(f[2] - f[1] + 1 for f in rust_only):7} lines in {len(rust_only)} changed Rust functions with no Go function; "
              f"{len(tops)} Rust files changed outside functions")
    for package, reasons in sorted(todo.items(), key=lambda kv: -sum(kv[1].values())):
        what = ", ".join(f"{k} {v}" for k, v in reasons.most_common())
        print(f"{sum(reasons.values()):7} of {lines[package]:7}  {package}  ({what})")


def record(go_root, paths):
    for tree, what in ((go_root, ["pkg", "cmd", "br", "lightning", "go.mod"]), (RUST.parent, ["rust/crates", "rust/third_party/tikv-client-rs"])):
        if git(tree, "status", "--porcelain", "--untracked-files=no", "--", *what):
            sys.exit(f"go-audit: {tree} has uncommitted changes; the ledger names commits")
    go_sha, rust_sha = git(go_root, "rev-parse", "HEAD").strip(), git(RUST.parent, "rev-parse", "HEAD").strip()
    rows, count = read_ledger(), 0
    for path in paths:
        for number, line in enumerate(Path(path).read_text().splitlines(), 1):
            if not line.strip() or line.startswith("#"):
                continue
            file, level = (line.split("\t") + [""])[:2]
            if level not in LEVELS:
                sys.exit(f"{path}:{number}: level {level!r} is none of {', '.join(LEVELS)}")
            exists = client_go_file(go_root, file) if file.startswith("client-go/") else (go_root / file).is_file()
            if not exists:
                sys.exit(f"{path}:{number}: no Go file {file}")
            rows[normal(file)] = (level, go_sha[:12], rust_sha[:12])
            count += 1
    LEDGER.parent.mkdir(parents=True, exist_ok=True)
    LEDGER.write_text(
        "# Go files audited against their Rust ports: file, level, Go commit, Rust commit (rust/scripts/go-audit.py)\n"
        + "".join("\t".join((f, *v)) + "\n" for f, v in sorted(rows.items()))
    )
    print(f"go-audit: recorded {count} files at Go {go_sha[:12]}, Rust {rust_sha[:12]}")


def normal(file):
    return file.replace("/./", "/")


def client_go_file(go_root, file):
    cgo = base.client_go_dir(go_root)
    return cgo and (cgo / normal(file)[len("client-go/"):]).is_file()


def main():
    args = sys.argv[1:]
    if len(args) < 2 or args[1] not in ("status", "pack", "record"):
        print(__doc__)
        sys.exit(2)

    def option(name, default=None):
        return args[args.index(name) + 1] if name in args else default

    go_root, command = Path(args[0]).resolve(), args[1]
    if command == "record":
        return record(go_root, args[2:])
    index = build_index(go_root, RUST)
    packages = linked(go_root)
    index["go"] = {
        f: g for f, g in index["go"].items() if g["file"].startswith("client-go/") or g["file"].rsplit("/", 1)[0] in packages
    }
    if command == "status":
        return status(index, *to_read(go_root, index))
    rust_only, tops, touched = (), {}, {}
    if "--changed" in args:
        touched = changed_since(option("--changed"))
        hit = {f[:2]: f for f in index["rust"] if any(a <= f[2] and f[1] <= b for a, b in touched.get(f[0], ()))}
        wanted, owned = {}, set()
        # A fn is read against the Go function it ports; one that ports none,
        # against those its comments mention.
        for hows in (("cited", "named"), ("mentioned",)):
            for fid, (how, fns) in index["ports"].items():
                if fid in index["go"] and how in hows and any(fn[:2] in hit and fn[:2] not in owned for fn in fns):
                    wanted[fid] = "Rust changed"
            owned |= {fn[:2] for fid in wanted for fn in port(index, fid)}
        paired = {fn[:2] for fid in wanted for fn in port(index, fid)}
        rust_only = [f for key, f in hit.items() if key not in paired]
        tops = {rel: option("--changed") for rel in touched if rel in index["tops"] and top_changes(index, rel, option("--changed"))}
    elif "--all" in args:
        wanted = {f: "all" for f in index["go"]}
    else:
        wanted, rust_only, tops = to_read(go_root, index)
    if files := option("--files"):
        wanted = {f: r for f, r in wanted.items() if re.search(files, index["go"][f]["file"])}
        rust_only, tops = (), {}
    pack(index, wanted, Path(args[2]).resolve(), int(option("--lines", 6000)), rust_only, tops, touched)


if __name__ == "__main__":
    main()
