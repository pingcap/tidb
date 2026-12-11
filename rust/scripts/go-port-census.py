#!/usr/bin/env python3
"""Go-port census: duplicate ports, mixed crates, and ports off the live path.

Reads the Go citations Rust code makes about itself:

* a module's claim: the first Go file (`pkg/kv/key.go`) or package
  (`pkg/kv`) its `//!` docs name;
* an item's claim: a `///` doc whose first sentence starts with
  "Go `X`", "Source `X`" or "client-go `X`", on a `pub` struct / enum /
  trait / type / fn / static / const.

Reports:

1. Go files claimed by modules in two or more crates (duplicate ports).
2. Go symbols claimed by items in two or more crates (duplicate ports).
3. Crates whose modules claim more than one Go package (boundaries that
   are not Go packages), ranked by package count.
4. Claimed Go functions with no caller outside tests (ports off the live
   path; a Rust-only path may be doing their job).
5. Go stdlib symbols ported in two or more crates (one shared port each).

Usage: go-port-census.py [--section N] [--limit K] [--check | --update]

Section 6 counts the statement spine's copy layers, one ratcheted key each.
--check fails when a section's count exceeds go-port-census.baseline (a
ratchet: new duplicates fail the gate); --update records the current counts
after duplicates are removed.
"""
import collections
import json
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CRATES = os.path.join(ROOT, "crates")

GO_FILE = re.compile(r"`((?:pkg|br|lightning|dumpling)/[\w/.-]+?\.go)(?::[\d-]+)?`")
GO_PKG = re.compile(r"`((?:pkg|br|lightning|dumpling)/[\w/-]+)`")
# A port's citation names the function and stops ("Go `X`.", "Go `X`:",
# "Go `X` (...)"); "Go `X`'s step" or "Go `X` -> `Y`" names a function the
# item only takes part in (the same rule as go-call-audit.py).
CLAIM = re.compile(
    r"^\s*///\s*(?:Go|Source|client-go)\s+`([A-Za-z_][\w.]*)(?:\(\))?`(?=\s*$|[:.,;)]|\s+\(|\s+--|\s+and\b|\s+with\b|\s+over\b)"
)
ITEM = re.compile(
    r"^\s*pub(?:\([\w:]+\))?\s+(?:const\s+fn|async\s+fn|unsafe\s+fn|fn|struct|enum|trait|type|static|const)\s+([A-Za-z_]\w*)"
)


def is_test_path(path):
    parts = path.split(os.sep)
    name = parts[-1]
    return (
        "tests" in parts
        or "benches" in parts
        or "testdata" in parts
        or name.startswith("test")
        or name.endswith("_test.rs")
        or name.endswith("_tests.rs")
        or "_test_" in name
        or "source_tests" in name
    )


def rust_files():
    for crate in sorted(os.listdir(CRATES)):
        src = os.path.join(CRATES, crate, "src")
        if not os.path.isdir(src):
            continue
        for dirpath, _, names in os.walk(src):
            for name in names:
                if name.endswith(".rs"):
                    yield crate, os.path.join(dirpath, name)


def strip_cfg_test(text):
    """Drop `#[cfg(test)] mod ... { ... }` bodies (brace-matched)."""
    out, i = [], 0
    marker = re.compile(r"#\[cfg\(test\)\]\s*(?:pub(?:\([\w:]+\))?\s+)?mod\s+\w+\s*\{")
    while True:
        m = marker.search(text, i)
        if not m:
            out.append(text[i:])
            break
        out.append(text[i : m.start()])
        depth, j = 1, m.end()
        while j < len(text) and depth:
            if text[j] == "{":
                depth += 1
            elif text[j] == "}":
                depth -= 1
            j += 1
        i = j
    return "".join(out)


def main():
    section = None
    limit = 40
    args = sys.argv[1:]
    if "--section" in args:
        section = int(args[args.index("--section") + 1])
    if "--limit" in args:
        limit = int(args[args.index("--limit") + 1])

    file_claims = collections.defaultdict(set)  # go file -> {(crate, rs)}
    pkg_claims = collections.defaultdict(set)  # crate -> {go pkg}
    item_claims = collections.defaultdict(set)  # go symbol -> {(crate, rs:line, name)}
    fn_claims = []  # (crate, rs, line, name, symbol)
    prod_text = collections.defaultdict(str)  # crate -> non-test source text
    all_prod = []

    for crate, path in rust_files():
        try:
            text = open(path, encoding="utf-8").read()
        except UnicodeDecodeError:
            continue
        rel = os.path.relpath(path, ROOT)
        test_file = is_test_path(path)
        if not test_file:
            body = strip_cfg_test(text)
            all_prod.append((crate, rel, body))
        lines = text.splitlines()
        # Module claim: the first Go file, else package, in the first `//!`
        # paragraph (later paragraphs cite Go code the module only uses).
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
        module_doc = "\n".join(first)
        f = GO_FILE.search(module_doc)
        p = GO_PKG.search(module_doc)
        if test_file:
            f = p = None
        if f:
            file_claims[f.group(1)].add((crate, rel))
            pkg_claims[crate].add(os.path.dirname(f.group(1)))
        elif p:
            pkg_claims[crate].add(p.group(1))
        if test_file:
            continue
        # Item claims.
        for idx, line in enumerate(lines):
            m = ITEM.match(line)
            if not m:
                continue
            k = idx - 1
            while k >= 0 and (lines[k].lstrip().startswith("#[") or lines[k].strip() == ""):
                k -= 1
            start = k
            while start >= 0 and lines[start].lstrip().startswith("///"):
                start -= 1
            doc = lines[start + 1 : k + 1]
            if not doc:
                continue
            c = CLAIM.match(doc[0])
            if not c:
                continue
            symbol = c.group(1)
            name = m.group(1)
            if "." in symbol:
                item_claims[symbol].add((crate, f"{rel}:{idx + 1}", name))
            if re.search(r"\bfn\s", line):
                fn_claims.append((crate, rel, idx + 1, name, symbol))

    out = []
    counts = {}

    def report(n, title, rows):
        counts[str(n)] = len(rows)
        if section is not None and section != n:
            return
        out.append(f"## {n}. {title} ({len(rows)})\n")
        out.extend(rows[:limit])
        if len(rows) > limit:
            out.append(f"... {len(rows) - limit} more")
        out.append("")

    rows = []
    for go, owners in sorted(file_claims.items(), key=lambda kv: -len({c for c, _ in kv[1]})):
        crates = sorted({c for c, _ in owners})
        if len(crates) > 1:
            rows.append(f"- `{go}`: " + "; ".join(f"{r}" for _, r in sorted(owners)))
    report(1, "Go files claimed by modules in two or more crates", rows)

    stdlib = {"json", "errors", "context", "ctx", "strconv", "fmt", "strings", "bytes", "time",
              "sort", "math", "sync", "atomic", "os", "io", "err", "http", "url", "filepath", "path",
              "hex", "binary", "utf8", "unicode", "rand", "bufio", "regexp", "slices", "maps", "net"}
    rows, std_rows = [], []
    for sym, owners in sorted(item_claims.items(), key=lambda kv: -len({c for c, _, _ in kv[1]})):
        crates = sorted({c for c, _, _ in owners})
        if len(crates) > 1:
            row = f"- `{sym}` ({len(crates)} crates): " + "; ".join(f"{n} ({r})" for _, r, n in sorted(owners))
            (std_rows if sym.split(".")[0] in stdlib else rows).append(row)
    report(2, "TiDB / client-go symbols claimed by items in two or more crates", rows)
    report(5, "Go stdlib symbols ported in two or more crates", std_rows)

    rows = []
    for crate, pkgs in sorted(pkg_claims.items(), key=lambda kv: -len(kv[1])):
        if len(pkgs) > 1:
            rows.append(f"- {crate}: {len(pkgs)} packages: " + ", ".join(sorted(pkgs)))
    report(3, "Crates whose modules claim more than one Go package", rows)

    # 4. Claimed fns with no use outside their definition in non-test code.
    if section in (None, 4):
        words = collections.Counter()
        word = re.compile(r"\b[A-Za-z_]\w*\b")
        for _, _, body in all_prod:
            words.update(word.findall(body))
        rows = []
        for crate, rel, line, name, symbol in fn_claims:
            if name in ("new", "default", "fmt", "drop", "clone", "from", "eq", "hash", "next"):
                continue
            # The definition itself counts once.
            if words[name] <= 1:
                rows.append(f"- {crate} `{name}` (Go `{symbol}`) {rel}:{line}")
        report(4, "Claimed Go functions with no caller outside tests", rows)

    # 6. The statement spine (ExecPlan E): the layers Go's one StmtCtx and one
    # ExecuteStmt are copied through. Every E slice lowers one of these.
    if section in (None, 6):
        def read(rel):
            return open(os.path.join(ROOT, rel), encoding="utf-8").read()

        def block(text, header):
            """The body of the first `header ... {` item, to its closing brace."""
            start = text.index(header)
            start = text.index("{", start) + 1
            depth, i = 1, start
            while depth:
                depth += {"{": 1, "}": -1}.get(text[i], 0)
                i += 1
            return text[start:i - 1]

        def fields(rel, header):
            # A field is `name:` at the struct's own indent. The type may start
            # on the next line (rustfmt wraps long ones), so nothing is required
            # after the colon except that it is not a path's `::`.
            body = block(read(rel), header)
            return len(re.findall(r"(?m)^    (?:pub(?:\([a-z]+\))? )?[a-z_][a-z0-9_]*:(?!:)", body))

        stmt_context = "crates/tidb-sessionctx/src/stmt_context.rs"
        stmt_ctx_build = "crates/tidb-executor/src/stmt_ctx_build.rs"
        metrics = {
            "stmt_context_fields": fields(stmt_context, "pub struct StmtContextData {"),
            "stmt_context_with_setters": len(re.findall(r"\bfn with_", read(stmt_context))),
            "statement_var_snapshot_fields": fields(stmt_ctx_build, "pub struct StatementVarSnapshot {"),
            "stmt_ctx_session_methods": len(
                re.findall(r"(?m)^    fn ", block(read(stmt_ctx_build), "pub trait StmtCtxSession"))
            ),
            "session_fields": fields("crates/tidb-session/src/lib.rs", "pub struct Session {"),
            "statement_context_builders": len(
                re.findall(r"\bfn statement_context\w*\(", read(stmt_ctx_build))
            ),
            "builder_field_copies": sum(
                len(re.findall(r"\bbuilder\.[a-z_.]+ = ctx\.", body)) for _, _, body in all_prod
            ),
            "record_set_types": sum(
                len(re.findall(r"\bpub struct \w*RecordSet\b", body)) for _, _, body in all_prod
            ),
        }
        rows = [f"- {name}: {count}" for name, count in metrics.items()]
        report(6, "Statement spine (ExecPlan E): copies of Go's StmtCtx and ExecuteStmt", rows)
        for name, count in metrics.items():
            counts[f"6.{name}"] = count

    baseline_path = os.path.join(ROOT, "scripts", "go-port-census.baseline")
    if "--update" in args:
        with open(baseline_path, "w") as handle:
            json.dump(counts, handle, indent=1, sort_keys=True)
            handle.write("\n")
        print(f"go-port-census: baseline {counts}")
        return
    if "--check" in args:
        baseline = json.load(open(baseline_path))
        grown = {k: (baseline.get(k, 0), v) for k, v in counts.items() if v > baseline.get(k, 0)}
        if grown:
            for k, (was, now) in sorted(grown.items()):
                print(f"go-port-census: section {k} grew {was} -> {now}")
            sys.exit(1)
        print(f"go-port-census: {counts}, none above baseline")
        return
    print("\n".join(out))


if __name__ == "__main__":
    main()
