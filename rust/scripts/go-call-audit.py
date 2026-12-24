#!/usr/bin/env python3
"""Go call-edge audit: a Rust port of a Go function must reach the ports of
the Go functions it calls.

    python3 -I rust/scripts/go-call-audit.py <go-master-tree> [--client-go DIR]
        [--limit K] [--grep TEXT] [--check | --update | --changed BASE]

Each non-test Rust fn whose doc comment opens with "Go `X`", "Source `X`"
or "client-go `X`" ports the Go function X (`Name`, `Type.Method`,
`pkg.Name` or `recv.Method`). For every such port P of a Go function G, and
every Go function F that G calls and Rust ports too, P must reach a port of
F: name it in its body, or call a Rust fn that does (two helper hops). A
missing edge is a Go call the port dropped, the way every client-go
`getTimestampWithRetry` port called the oracle once and never reached
`Backoffer.Backoff` (ngaut/tidb#87).

Go calls resolve the way Go scopes them, and only when that picks exactly
one function: `F(...)` is F of the same package, `p.F(...)` is F of the
package the file imports as `p`, and `x.M(...)` is the one method named M
in the scanned trees (ambiguous method names are skipped). A Rust citation
resolves by its name, narrowed by a qualifier that is a receiver type or a
package name. Unresolved edges are skipped, never reported.

--changed BASE lists only ports in Rust files changed since BASE (git diff
against the working tree): the review of a commit's ports, whose rows
the author answers -- a call to add, a counterpart to cite or name by Go,
or Rust structure doing the job.

The client-go tree defaults to the module the Go tree's go.mod pins.
--check fails when the count exceeds go-call-audit.baseline; --update
records it.
"""

import collections
import json
import re
import sys
from pathlib import Path

RUST = Path(__file__).resolve().parents[1]
BASELINE = RUST / "scripts/go-call-audit.baseline"

GO_FUNC = re.compile(r"^func\s+(?:\(\s*(\w*)\s*\*?\s*(\w+)(?:\[[^\]]*\])?\s*\)\s*)?(\w+)\s*(?:\[[^\]]*\])?\(([^)]*)")
# A type declaration, alone or inside a `type ( ... )` block.
GO_TYPE = re.compile(r"^(?:type\s+(\w+)|\t(\w+)\s+(?:struct|interface)\s*\{)")
GO_PARAM = re.compile(r"(\w+)\s+\*?(?:\[\])?(?:\w+\.)?(\w+)")
GO_CALL = re.compile(r"(?:\b([A-Za-z_]\w*)\s*\.\s*)?\b([A-Za-z_]\w*)\s*\(")
GO_IMPORT = re.compile(r'^\s*(?:import\s+)?(?:(\w+|\.|_)\s+)?"([^"]+)"')
GO_KEYWORDS = {"if", "for", "switch", "return", "func", "go", "defer", "select", "case", "range"}
# Method names Go's standard library types carry (time.Time.After,
# strings.Builder.String, sync.Mutex.Lock, ...): `x.After(...)` names one of
# those far more often than the one pkg method of that name.
STDLIB_METHODS = {
    "After", "Before", "Since", "Add", "Sub", "Equal", "Compare", "Unix", "UnixNano", "UnixMilli",
    "Text", "String", "Error", "Len", "Less", "Swap", "Read", "Write", "Close", "Lock", "Unlock",
    "RLock", "RUnlock", "Load", "Store", "Swap", "CompareAndSwap", "Wait", "Done", "Err", "Value",
    "Get", "Set", "Put", "Format", "Parse", "Reset", "Bytes", "Int64", "Uint64", "Int32", "Uint32",
    "Seconds", "Milliseconds", "Microseconds", "Nanoseconds", "Truncate", "Round", "In", "UTC",
    "Local", "Year", "Month", "Day", "Hour", "Minute", "Second", "Nanosecond", "IsZero", "Cap",
    "WriteString", "WriteByte", "Grow", "Next", "Scan", "Stop", "Signal", "Broadcast", "Do",
    "Cancel", "Deadline", "Name", "Type", "Kind", "Elem", "Interface", "Contains", "Delete",
    "Keys", "Values", "Range", "Clone", "Copy", "Fill", "Push", "Pop", "Init", "Fix", "Remove",
    # Prometheus collectors (metrics are not behavior a port must keep).
    "Observe", "Inc", "Dec", "WithLabelValues", "Collect", "Describe",
}
# A shutdown check on the executor's finished flag: Go `<-e.finished` /
# `e.Finished.Load()`, Rust `finished.load(...)`.
GO_FINISHED = re.compile(
    r"(?:<-\s*[\w.]*\b[Ff]inished\b|\b[Ff]inished\s*\.\s*Load\s*\(|atomic\.Load\w*\(\s*&[\w.]*\b[Ff]inished\b)"
)
GO_STR = re.compile(r'"((?:[^"\\]|\\.)*)"')
RUST_STR = re.compile(r'"((?:[^"\\]|\\.)*)"')
RUST_FINISHED = re.compile(r"\bfinished\s*\.\s*load\s*\(")
QUIET_PKGS = re.compile(r"/(?:logutil|metrics?|tracing|trace|traceevent|intest|dbterror/plannererrors)(?:/|$)")
# A port's citation names the function and stops: "Go `X`.", "Go `X`:",
# "Go `X` (...)". "Go `X`'s step", "Go `X` -> `Y`" or "Go `X` in place of"
# name a function the Rust fn only takes part in.
CLAIM = re.compile(
    r"^\s*///\s*(?:Go|Source|client-go)\s+`([A-Za-z_][\w.]*)(?:\(\))?`(?=\s*$|[:.,;)]|\s+\(|\s+--|\s+and\b|\s+with\b|\s+over\b)"
)
RUST_FN = re.compile(
    r"^\s*(?:pub(?:\([\w:]+\))?\s+)?(?:default\s+)?(?:const\s+)?(?:async\s+)?(?:unsafe\s+)?fn\s+([A-Za-z_]\w*)"
)
WORD = re.compile(r"\b[A-Za-z_]\w*\b")
IMPL_DROP = re.compile(r"^\s*impl(?:<[^>]*>)?\s+(?:std::ops::)?Drop\s+for\s+(\w+)")
# A module's Go home: the first Go file, else package, its `//!` docs name
# (client-go paths have no `pkg/` prefix).
GO_HOME_FILE = re.compile(r"`((?:pkg/|txnkv/|tikv/|internal/|config/|oracle/|util/|kv/|rawkv/|tikvrpc/|metrics/|error/)[\w/.-]*?\.go)")
GO_HOME_PKG = re.compile(r"`((?:pkg|txnkv|tikv|internal|config|oracle|util|kv|rawkv|tikvrpc|metrics|error)(?:/[\w-]+)*)`")


def snake(name: str) -> str:
    s1 = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1_\2", name)
    return re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", s1).lower()
CFG_TEST_MOD = re.compile(r"#\[cfg\(test\)\]\s*(?:pub(?:\([\w:]+\))?\s+)?mod\s+\w+\s*\{")


class Go:
    def __init__(self):
        self.funcs = {}  # id -> (pkgdir, recv, name, calls)
        self.by_pkg = collections.defaultdict(list)  # (pkgdir, name) -> [id] (funcs only)
        self.methods = collections.defaultdict(list)  # name -> [id]
        self.by_name = collections.defaultdict(list)  # name -> [id]
        self.pkg_names = collections.defaultdict(set)  # basename -> {pkgdir}
        self.raw_calls = {}  # id -> [(qual, name)]
        self.imports = {}  # id -> {alias: pkgdir}
        self.sizes = {}  # id -> non-blank body lines
        self.spans = {}  # id -> (file, first line, last line)
        self.var_types = {}  # id -> {var: type}
        self.finished = {}  # id -> whether the body checks a finished flag
        self.literals = {}  # id -> string literals (8+ chars) of the body
        self.by_home = collections.defaultdict(list)  # (file-or-pkg suffix, snake) -> [id]
        self.type_pkgs = collections.defaultdict(set)  # type name -> {pkgdir}

    def parse(self, root: Path, label: str, module: str, skip=("/testdata/", "/mock", "/parser/")):
        for path in root.rglob("*.go"):
            s = str(path)
            if path.name.endswith("_test.go") or path.name.endswith(".pb.go"):
                continue
            if any(part in s for part in skip):
                continue
            try:
                lines = path.read_text(encoding="utf-8").splitlines()
            except (UnicodeDecodeError, OSError):
                continue
            pkgdir = f"{label}/{path.parent.relative_to(root)}"
            self.pkg_names[path.parent.name].add(pkgdir)
            imports = {}
            in_block = False
            for line in lines[:200]:
                t = line.strip()
                if t.startswith("import ("):
                    in_block = True
                    continue
                if in_block and t == ")":
                    in_block = False
                    continue
                if in_block or t.startswith("import "):
                    m = GO_IMPORT.match(t)
                    if m:
                        imp = m.group(2)
                        alias = m.group(1) or imp.rstrip("/").split("/")[-1]
                        if alias.startswith("v") and alias[1:].isdigit():
                            alias = imp.split("/")[-2]
                        imports[alias] = imp
            for line in lines:
                tm = GO_TYPE.match(line)
                if tm:
                    self.type_pkgs[tm.group(1) or tm.group(2)].add(pkgdir)
            i = 0
            while i < len(lines):
                m = GO_FUNC.match(lines[i])
                if not m:
                    i += 1
                    continue
                recv_var, recv, name = m.group(1), m.group(2), m.group(3)
                # Variable -> type of the receiver and the parameters
                # (`bo *retry.Backoffer` -> Backoffer), for method calls.
                types = {}
                if recv_var and recv:
                    types[recv_var] = recv
                for part in m.group(4).split(","):
                    pm = GO_PARAM.match(part.strip())
                    if pm:
                        types[pm.group(1)] = pm.group(2)
                body, j = [], i
                if lines[i].rstrip().endswith("}"):
                    # A one-line function: its body is that line.
                    body.append(lines[i].split("//", 1)[0])
                else:
                    j = i + 1
                    while j < len(lines) and lines[j] != "}":
                        body.append(lines[j].split("//", 1)[0])
                        j += 1
                fid = f"{pkgdir}/{path.name}:{recv + '.' if recv else ''}{name}"
                calls = []
                for line in body:
                    for q, n in GO_CALL.findall(line):
                        if n not in GO_KEYWORDS:
                            calls.append((q, n))
                self.funcs[fid] = (pkgdir, recv, name)
                self.finished[fid] = bool(GO_FINISHED.search("\n".join(body)))
                self.spans[fid] = (path, i + 1, j + 1)
                self.sizes[fid] = sum(1 for l in body if l.strip())
                self.raw_calls[fid] = calls
                self.literals[fid] = {
                    lit for line in body for lit in GO_STR.findall(line) if len(lit) >= 8
                }
                self.imports[fid] = (imports, module, label)
                self.var_types[fid] = types
                self.by_name[name].append(fid)
                rel_file = str(path.relative_to(root))
                self.by_home[("file", rel_file, snake(name))].append(fid)
                self.by_home[("pkg", str(path.parent.relative_to(root)), snake(name))].append(fid)
                if recv:
                    self.methods[name].append(fid)
                else:
                    self.by_pkg[(pkgdir, name)].append(fid)
                i = j + 1

    def import_dir(self, imp: str, module_roots):
        for prefix, label in module_roots:
            if imp == prefix or imp.startswith(prefix + "/"):
                rest = imp[len(prefix):].lstrip("/")
                return f"{label}/{rest}" if rest else f"{label}/."
        return None

    def resolve_calls(self, module_roots):
        self.calls = {}
        for fid, raw in self.raw_calls.items():
            pkgdir = self.funcs[fid][0]
            imports, _, _ = self.imports[fid]
            out = set()
            for q, n in raw:
                if not q:
                    cands = self.by_pkg.get((pkgdir, n), [])
                elif q in imports:
                    d = self.import_dir(imports[q], module_roots)
                    cands = self.by_pkg.get((d, n), []) if d else []
                elif q in self.var_types[fid]:
                    # A receiver or parameter of a known type.
                    t = self.var_types[fid][q]
                    cands = [m for m in self.methods.get(n, []) if self.funcs[m][1] == t]
                    if len(cands) > 1:
                        # The type of the caller's package or of one it
                        # imports, else of its module.
                        dirs = {pkgdir} | {
                            d for d in (self.import_dir(i, module_roots) for i in imports.values()) if d
                        }
                        near = [m for m in cands if self.funcs[m][0] in dirs]
                        if not near:
                            label = pkgdir.split("/", 1)[0]
                            near = [m for m in cands if self.funcs[m][0].split("/", 1)[0] == label]
                        cands = near
                elif n in STDLIB_METHODS:
                    cands = []
                else:
                    cands = self.methods.get(n, [])
                # A getter or one-line wrapper (`return x.f`) is a field
                # access or an inlined call in Rust, not an edge to keep.
                if len(cands) == 1 and (self.sizes[cands[0]] > 3 or self.raw_calls[cands[0]]):
                    # Logging and metrics are not behavior a port must keep.
                    if not QUIET_PKGS.search(self.funcs[cands[0]][0]):
                        out.add(cands[0])
            self.calls[fid] = out


def strip_rust(text: str) -> str:
    """Comments and literals blanked, newlines kept (line numbers hold).

    One pass, so `//` or `/*` inside a string and quotes inside a comment
    are what they are.
    """
    out = []
    i, n = 0, len(text)

    def keep_newlines(chunk):
        out.append("\n" * chunk.count("\n"))

    while i < n:
        c = text[i]
        if c == "/" and text.startswith("//", i):
            j = text.find("\n", i)
            i = n if j < 0 else j
            continue
        if c == "/" and text.startswith("/*", i):
            depth, j = 1, i + 2
            while j < n and depth:
                if text.startswith("/*", j):
                    depth, j = depth + 1, j + 2
                elif text.startswith("*/", j):
                    depth, j = depth - 1, j + 2
                else:
                    j += 1
            keep_newlines(text[i:j])
            i = j
            continue
        m = re.match(r'(?:b|c)?r(#*)"', text[i:i + 300]) if c in "rbc" and (i == 0 or not (text[i - 1].isalnum() or text[i - 1] == "_")) else None
        if m:
            close = '"' + m.group(1)
            j = text.find(close, i + m.end())
            j = n if j < 0 else j + len(close)
            out.append('""')
            keep_newlines(text[i:j])
            i = j
            continue
        if c == '"' or (c == "b" and text.startswith('b"', i) and (i == 0 or not (text[i - 1].isalnum() or text[i - 1] == "_"))):
            j = i + (2 if c == "b" else 1)
            while j < n and text[j] != '"':
                j += 2 if text[j] == "\\" else 1
            j += 1
            out.append('""')
            keep_newlines(text[i:j])
            i = j
            continue
        if c == "'":
            # A char literal ('x', '\n', '\u{..}', b'x'); a lifetime has no
            # closing quote right after its name.
            m = re.match(r"'(?:\\(?:u\{[0-9a-fA-F]+\}|x[0-9a-fA-F]{2}|.)|[^'\\\n])'", text[i:i + 16])
            if m:
                out.append("' '")
                i += m.end()
                continue
        out.append(c)
        i += 1
    return "".join(out)


def is_test_path(path: Path) -> bool:
    parts = path.parts
    name = path.name
    return (
        "tests" in parts or "benches" in parts or "testdata" in parts
        or name.startswith("test") or name.endswith("_test.rs") or name.endswith("_tests.rs")
        or "_test_" in name or "source_tests" in name
    )


def rust_dirs():
    return sorted(d for d in (RUST / "crates").iterdir() if (d / "src").is_dir()) + [RUST / "third_party/tikv-client-rs"]


def rust_fns(dirs=None):
    """(rel, line, name, claim or None, body words, module's Go home) of
    non-test fns."""
    out = []
    for crate_dir in dirs or rust_dirs():
        src = crate_dir / "src"
        if not src.is_dir():
            continue
        for path in src.rglob("*.rs"):
            if is_test_path(path):
                continue
            try:
                raw = path.read_text(encoding="utf-8")
            except UnicodeDecodeError:
                continue
            lines = raw.splitlines()
            stripped = strip_rust(raw)
            slines = stripped.split("\n")
            offsets = [0]
            for l in slines:
                offsets.append(offsets[-1] + len(l) + 1)
            # Lines inside `#[cfg(test)] mod {}` bodies are test code.
            test_lines = set()
            for m in CFG_TEST_MOD.finditer(stripped):
                depth, j = 1, m.end()
                while j < len(stripped) and depth:
                    depth += {"{": 1, "}": -1}.get(stripped[j], 0)
                    j += 1
                first = stripped.count("\n", 0, m.start())
                last = stripped.count("\n", 0, j)
                test_lines.update(range(first, last + 1))
            rel = str(path.relative_to(RUST))
            first = []
            for l in lines[:80]:
                t = l.lstrip()
                if not t.startswith("//!"):
                    if first:
                        break
                    continue
                if t.rstrip() == "//!" and first:
                    break
                first.append(t)
            module_doc = " ".join(first)
            home = None
            mf = GO_HOME_FILE.search(module_doc)
            mp = GO_HOME_PKG.search(module_doc)
            if mf:
                home = ("file", mf.group(1))
            elif mp:
                home = ("pkg", mp.group(1))
            for idx, line in enumerate(lines):
                if idx in test_lines or idx >= len(slines):
                    continue
                m = RUST_FN.match(line)
                if not m:
                    continue
                name = m.group(1)
                k = idx - 1
                attrs = []
                while k >= 0 and (lines[k].lstrip().startswith("#[") or lines[k].strip() == ""):
                    attrs.append(lines[k])
                    k -= 1
                if any("#[test]" in a or "tokio::test" in a for a in attrs):
                    continue
                start = k
                while start >= 0 and lines[start].lstrip().startswith("///"):
                    start -= 1
                doc = lines[start + 1 : k + 1]
                claim = None
                if doc:
                    c = CLAIM.match(doc[0])
                    if c:
                        claim = c.group(1)
                pos = offsets[idx]
                brace = stripped.find("{", pos)
                semi = stripped.find(";", pos)
                if brace < 0 or (0 <= semi < brace):
                    continue
                depth, j = 1, brace + 1
                while j < len(stripped) and depth:
                    depth += {"{": 1, "}": -1}.get(stripped[j], 0)
                    j += 1
                words = frozenset(WORD.findall(stripped[brace:j]))
                checks = bool(RUST_FINISHED.search(stripped[brace:j]))
                last = stripped.count("\n", 0, j)
                raw_body = "\n".join(lines[idx : last + 1])
                literals = frozenset(l for l in RUST_STR.findall(raw_body) if len(l) >= 8)
                out.append((rel, idx + 1, name, claim, words, home, checks, literals, last + 1))
                # Go `defer f()` is often a Rust `Drop`: a port that names the
                # type reaches its `drop` body.
                if name == "drop":
                    for back in range(idx - 1, max(idx - 40, -1), -1):
                        im = IMPL_DROP.match(lines[back])
                        if im:
                            out.append((rel, idx + 1, im.group(1), None, words, None, False, literals, last + 1))
                            break
                        if lines[back].startswith("impl"):
                            break
    return out


def resolve_claim(claim: str, go: Go):
    parts = claim.rstrip("()").split(".")
    name = parts[-1]
    cands = go.by_name.get(name, [])
    if len(parts) > 1:
        qual = parts[-2].lstrip("*")
        narrowed = [
            f for f in cands
            if (go.funcs[f][1] or "").lower() == qual.lower()
            or go.funcs[f][0].rsplit("/", 1)[-1] == qual
        ]
        if narrowed:
            cands = narrowed
        elif qual[:1].isupper():
            # A Go type with no such method: a field, or a method promoted
            # from an embedded type of the same package. Only the latter
            # resolves; `SessionVars.TimeZone` is a field, not
            # `StatementContext.TimeZone`, and a type Go does not declare
            # resolves nothing (cite `StatementContext.X`, not `StmtCtx.X`).
            pkgs = go.type_pkgs.get(qual, ())
            cands = [f for f in cands if go.funcs[f][0] in pkgs]
    return cands[0] if len(set(cands)) == 1 else None


def resolve_port(name, claim, home, go: Go):
    """(Go id, claim, by name) of the Go function a Rust fn ports."""
    gid = resolve_claim(claim, go) if claim else None
    if gid is None and home is not None:
        # The Go-name convention: a fn of a module whose Go home is a
        # file or package ports the function there of its name.
        kind, where = home
        where = where[len("pkg/"):] if where.startswith("pkg/") else where
        cands = set(go.by_home.get((kind, where, name), []))
        if len(cands) == 1:
            gid = next(iter(cands))
            return gid, go.funcs[gid][2] + " (by name)", True
    return gid, claim, False


def client_go_dir(go_root: Path):
    m = re.search(r"github.com/tikv/client-go/v2 (\S+)", (go_root / "go.mod").read_text())
    if not m:
        return None
    d = Path.home() / "go/pkg/mod/github.com/tikv/client-go" / f"v2@{m.group(1)}"
    return d if d.is_dir() else None


def main():
    args = sys.argv[1:]
    if not args or args[0].startswith("--"):
        print(__doc__)
        sys.exit(2)
    go_root = Path(args[0])
    limit = int(args[args.index("--limit") + 1]) if "--limit" in args else 60
    grep = args[args.index("--grep") + 1] if "--grep" in args else None
    cgo = Path(args[args.index("--client-go") + 1]) if "--client-go" in args else client_go_dir(go_root)

    go = Go()
    go.parse(go_root / "pkg", "pkg", "github.com/pingcap/tidb/pkg")
    roots = [("github.com/pingcap/tidb/pkg", "pkg")]
    if cgo:
        go.parse(cgo, "client-go", "github.com/tikv/client-go/v2")
        roots.append(("github.com/tikv/client-go/v2", "client-go"))
    go.resolve_calls(roots)

    fns = rust_fns()
    bodies = collections.defaultdict(list)  # rust fn name -> [words]
    lits = collections.defaultdict(set)  # rust fn name -> literals
    for _, _, name, _, words, _, _, literals, _ in fns:
        bodies[name].append(words)
        lits[name] |= literals
    hop1 = {}

    def one_hop(word):
        got = hop1.get(word)
        if got is None:
            # Hop only through a name few fns define: a call to `new` or
            # `get_timestamp` could be any of dozens, and following them all
            # would reach every target.
            defs = bodies.get(word, ())
            got = frozenset().union(*defs) if 0 < len(defs) <= 3 else frozenset()
            hop1[word] = got
        return got

    ports = collections.defaultdict(set)  # go id -> {rust fn name}
    idiom_rows = []
    resolved = []
    by_convention = 0
    spans = {}  # (rel, first line) -> last line
    for rel, line, name, claim, words, home, checks, _, last in fns:
        spans[(rel, line)] = last
        gid, claim, by_name = resolve_port(name, claim, home, go)
        by_convention += by_name
        if gid:
            ports[gid].add(name)
            resolved.append((rel, line, name, claim, gid, words))
            # A shutdown check the Go function does not make: a worker that
            # stops on `finished` where Go's stops only on its channel or
            # ctx.Done drops the work already taken (ExecPlan R5-70).
            if checks and not (go.finished.get(gid) or any(go.finished.get(c) for c in go.calls.get(gid, ()))):
                idiom_rows.append(f"- {rel}:{line} `{name}` (Go `{claim}`) checks `finished`; Go's does not")

    # Every Rust fn of one crate that cites the same Go function is one port
    # split in parts: together they must reach its callees.
    groups = collections.defaultdict(list)
    for rel, line, name, claim, gid, words in resolved:
        groups[(rel.split("/")[1], gid)].append((rel, line, name, claim, words))
    merged = []
    for (_, gid), parts in groups.items():
        rel, line, name, claim, _ = parts[0]
        names = {p[2] for p in parts}
        # Own names stay: a port delegating to a same-named fn (a trait
        # method to its inherent one) reaches through it.
        words = frozenset().union(*(p[4] for p in parts))
        label = name if len(parts) == 1 else f"{name} (+{len(parts) - 1} parts)"
        merged.append((rel, line, label, claim, gid, words, names))

    explain = args[args.index("--explain") + 1] if "--explain" in args else None
    if explain:
        for rel, line, name, claim, gid, words, names in merged:
            if explain in names:
                print(f"{rel}:{line} {sorted(names)} -> Go {gid}")
                for fid in sorted(go.calls.get(gid, ())):
                    print(f"   calls {fid}  ports={sorted(ports.get(fid, ()))}")
        unresolved = [(q, n) for q, n in go.raw_calls.get(next((m[4] for m in merged if explain in m[6]), ""), [])]
        print("   raw calls:", sorted(set(f"{q}.{n}" if q else n for q, n in unresolved))[:60])
        return

    rows = []
    edge_classes = collections.Counter()
    for rel, line, name, claim, gid, words, names in merged:
        need = []
        for fid in sorted(go.calls.get(gid, ())):
            if fid == gid or fid not in ports:
                continue
            targets = ports[fid] - names
            if targets:
                need.append((go.funcs[fid][2], targets))
        if not need:
            continue
        reach = set(words)
        missing = [(n, t) for n, t in need if not (reach & t)]
        if missing:
            level1 = set()
            for w in reach:
                level1 |= one_hop(w)
            reach |= level1
            missing = [(n, t) for n, t in missing if not (reach & t)]
        if missing:
            level2 = set()
            for w in level1:
                level2 |= one_hop(w)
            reach |= level2
            missing = [(n, t) for n, t in missing if not (reach & t)]
        if missing:
            # Evidence that a counterpart exists under another name or
            # inline: a reached fn named like the callee, the callee's
            # string literals in reached code, or the callee's own ported
            # callees reached directly.
            reach_flat = {w.replace("_", "") for w in reach}
            reach_lits = set()
            for w in reach:
                if w in lits and len(bodies.get(w, ())) <= 3:
                    reach_lits |= lits[w]
            for part in names:
                reach_lits |= lits.get(part, set())
            classes = []
            for n, t in missing:
                fid = next(f for f in go.calls[gid] if go.funcs[f][2] == n and ports.get(f, set()) - names == t)
                if snake(n).replace("_", "") in reach_flat:
                    classes.append("named")
                elif go.literals.get(fid, set()) & reach_lits:
                    classes.append("inlined")
                elif any(reach & (ports[c] - names) for c in go.calls.get(fid, ()) if c in ports):
                    classes.append("sub-steps")
                else:
                    classes.append("unexplained")
            row = f"- {rel}:{line} `{name}` (Go `{claim}`) misses: " + "; ".join(
                f"{n} -> {'/'.join(sorted(t))} [{c}]" for (n, t), c in zip(missing, classes)
            )
            for c in classes:
                edge_classes[c] += 1
            if grep is None or grep in row:
                rows.append(row)

    if "--changed" in args:
        import subprocess
        base = args[args.index("--changed") + 1]
        changed = subprocess.run(
            ["git", "diff", "--name-only", base, "--", "."],
            cwd=RUST, capture_output=True, text=True, check=True,
        ).stdout.split()
        changed = {c[len("rust/"):] if c.startswith("rust/") else c for c in changed}
        diff = subprocess.run(
            ["git", "diff", "-U0", base, "--", "."],
            cwd=RUST, capture_output=True, text=True, check=True,
        ).stdout
        touched = collections.defaultdict(list)  # rel -> [(start, end)]
        current = None
        for line in diff.splitlines():
            if line.startswith("+++ "):
                path = line[4:].removeprefix("b/")
                current = path[len("rust/"):] if path.startswith("rust/") else path
            elif line.startswith("@@") and current:
                m = re.search(r"\+(\d+)(?:,(\d+))?", line)
                start, length = int(m.group(1)), int(m.group(2) or 1)
                touched[current].append((start, start + max(length, 1) - 1))
        def hit(row):
            rel, line = row[2:].split(" ", 1)[0].rsplit(":", 1)
            first = int(line)
            last = spans.get((rel, first), first)
            return any(a <= last and first <= b for a, b in touched.get(rel, ()))
        mine = [r for r in rows if r[2:].split(":", 1)[0] in changed and hit(r)]
        print(f"## Ports in files changed since {base} missing a Go call edge ({len(mine)})\n")
        print("\n".join(mine))
        return
    count = len(rows)
    counts = {"ports_missing_edges": count, "invented_finished_checks": len(idiom_rows)}
    if "--update" in args:
        BASELINE.write_text(json.dumps(counts, sort_keys=True) + "\n")
        print(f"go-call-audit: baseline {counts}")
        return
    if "--check" in args:
        was = json.loads(BASELINE.read_text())
        grown = {k: (was.get(k, 0), v) for k, v in counts.items() if v > was.get(k, 0)}
        if grown:
            for k, (a, b) in sorted(grown.items()):
                print(f"go-call-audit: {k} grew {a} -> {b}")
            sys.exit(1)
        print(f"go-call-audit: {counts}, none above baseline")
        return
    if "--classes" in args:
        print(f"{count} ports, missing edges by evidence: {dict(edge_classes)}")
        return
    if "--idiom" in args:
        print(f"## Ports that check `finished` where Go's function does not ({len(idiom_rows)})\n")
        print("\n".join(idiom_rows[:limit]))
        return
    print(f"## Ports missing a Go call edge ({count} of {len(resolved)} resolved ports, {by_convention} by name)\n")
    print("\n".join(rows[:limit]))
    if count > limit:
        print(f"... {count - limit} more")


if __name__ == "__main__":
    main()
