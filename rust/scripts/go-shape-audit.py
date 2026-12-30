#!/usr/bin/env python3
"""Compare the shape of Rust functions with the Go functions they port.

    go-shape-audit.py GO_MASTER_TREE            fail on a function whose shape
                                                got worse than the baseline
    go-shape-audit.py GO_MASTER_TREE --update   accept improvements (refuses
                                                anything worse or new)
    go-shape-audit.py GO_MASTER_TREE --list N   the N largest of each kind

A test compares answers; this compares structure. Three kinds of debt:

long    the function has more than 150 code lines and more than twice the code
        lines of the Go function it ports (its namesake, or the first Go
        function its doc comment names), or ports none.
merged  the function has more than 100 code lines and its comments name four or
        more Go functions that have no Rust function of their own.
twice   two functions of more than 15 code lines that both claim to be the same
        Go function: by a name of three words or more, or by a doc comment
        opening "Go `X`:", "Go `X`." or "Go `X` (". Only a name Go uses once
        counts.

The baseline, docs/parity/go-shape.tsv, may only shrink. An entry may grow by
5 percent, so that a fix inside a listed function does not need a rewrite.
Code lines leave out blank and comment lines, in both languages.
"""
import collections
import itertools
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BASELINE = os.path.join(ROOT, "docs/parity/go-shape.tsv")
LONG_FLOOR, LONG_RATIO = 150, 2
MERGED_FLOOR, MERGED_NAMES = 100, 4
TWICE_FLOOR = 15
SLACK = 1.05

GENERATED = re.compile(r'// BEGIN GENERATED.*?// END GENERATED', re.S)
GO_TOKEN = re.compile(r'//[^\n]*|/\*.*?\*/|"(?:\\.|[^"\\\n])*"|`[^`]*`|\'(?:\\.|[^\'\\\n])+\'', re.S)
RUST_TOKEN = re.compile(
    r'//[^\n]*|/\*.*?\*/|b?r(#*)".*?"\1|b?"(?:\\.|[^"\\])*"|b?\'(?:\\(?:x[0-9a-fA-F]{2}|u\{[^}]*\}|.)|[^\'\\\n])\'', re.S)
RUST_FN = re.compile(r'^[ \t]*(?:pub(?:\([^)]*\))?\s+)?(?:default\s+|const\s+|async\s+|unsafe\s+|extern\s+"[^"]*"\s+)*fn\s+(\w+)', re.M)
GO_MAP = re.compile(r'^var\s+(\w+)\s*=\s*map\[', re.M)
GO_FN = re.compile(r'^func\s+(?:\([^)]*\)\s*)?(\w+)', re.M)
CLAIM = re.compile(r"\s*/// Go(?:'s| master's)? `(?:[(*\w)]+\.)*(\w+)(?:\(\))?`(?:[.:]| \()")
CITE = re.compile(r"Go(?:'s| master)? `((?:[(*\w)]+\.)*)(\w+)(?:\(\))?`")


def blank(text, token):
    """`text` with comments and literals blanked, offsets and lines kept."""
    return token.sub(lambda m: re.sub(r'[^\n]', ' ', m.group(0)), text)


def close(code, start):
    """The offset after the block that opens at `start`."""
    depth = 0
    for m in re.compile(r'[{}]').finditer(code, start):
        depth += 1 if m.group(0) == '{' else -1
        if depth == 0:
            return m.end()
    return len(code)


def code_lines(code, start, end):
    return sum(1 for line in code[start:end].split('\n') if line.strip())


def files(root, suffix, skip):
    for folder, folders, names in os.walk(root):
        folders[:] = sorted(d for d in folders if d not in skip and not d.startswith("tests_"))
        for name in sorted(names):
            if name.endswith(suffix):
                yield os.path.join(folder, name)


def read(path):
    with open(path, encoding="utf-8", errors="replace") as handle:
        return handle.read()


def go_functions(tree):
    """Lowercase name -> code sizes of the Go functions, and of the package
    maps that Rust writes as a lookup function, so named."""
    sizes = collections.defaultdict(list)
    roots = [os.path.join(tree, part) for part in ("pkg", "br", "cmd", "lightning", "dumpling")]
    paths = [p for root in roots for p in files(root, ".go", {"testdata", "tests"})]
    # The hand-written parser is Go code of this repository only.
    parser = os.path.join(os.path.dirname(ROOT), "pkg", "parser")
    paths += [os.path.join(parser, name) for name in sorted(os.listdir(parser))
              if name.endswith(".go") and not os.path.exists(os.path.join(tree, "pkg", "parser", name))]
    for path in paths:
        if path.endswith("_test.go"):
            continue
        text = read(path)
        code = blank(text, GO_TOKEN)
        for m in itertools.chain(GO_FN.finditer(code), GO_MAP.finditer(code)):
            line_end = code.find('\n', m.end())
            end = code.find('\n}', m.end())
            if code[m.start():line_end].rstrip().endswith('}') or end < 0:
                end = line_end
            name = m.group(1).lower()
            sizes[name].append(code_lines(code, m.start(), end + 2))
    return sizes


def without_tests(code):
    """Blank the bodies of `#[cfg(test)]` items, `#[test]` functions and test modules."""
    for m in list(re.finditer(r'#\[(?:cfg\((?:all\()?test\b[^\]]*|test)\][^;{}]*\{|^\s*(?:pub(?:\([^)]*\))?\s+)?mod\s+\w*tests?\w*\s*\{', code, re.M)):
        if code[m.end() - 1] != '{':  # inside a block already blanked
            continue
        end = close(code, m.end() - 1)
        code = code[:m.start()] + re.sub(r'[^\n]', ' ', code[m.start():end]) + code[end:]
    return code


def test_modules(text, path):
    """The files of the modules `text` declares only for tests."""
    folder, base = os.path.split(path)
    if base not in ("lib.rs", "main.rs", "mod.rs"):
        folder = os.path.join(folder, base[:-3])
    for m in re.finditer(r'#\[cfg\((?:all\()?test\b[^\]]*\]\s*(?:#\[[^\]]*\]\s*)*(?:pub(?:\([^)]*\))?\s+)?mod\s+(\w+)\s*;', text):
        yield os.path.join(folder, m.group(1) + ".rs")
        yield os.path.join(folder, m.group(1), "")


def product_sources(crates):
    """(path, text, code) of the product files; `code` is `text` with its
    comments, literals and tests blanked."""
    sources, tests = [], []
    for path in files(crates, ".rs", {"target", "tests", "benches", "generated", "examples"}):
        base = os.path.basename(path)
        if "test" in base or base.endswith("_generated.rs"):
            continue
        text = read(path)
        if re.search(r'^#!\[cfg\((?:all\()?test\b', text, re.M):
            continue
        tests += test_modules(text, path)
        sources.append((path, text))
    for path, text in sources:
        if not path.startswith(tuple(tests)):
            yield os.path.relpath(path, crates), text, without_tests(blank(text, RUST_TOKEN))


def product_functions(sources):
    """(path, text, code, start, name, brace, end) of the functions of `sources`."""
    for path, text, code in sources:
        done = 0
        for m in RUST_FN.finditer(code):
            if m.start() < done:
                continue  # a nested function belongs to its owner
            brace = re.compile(r'[;{]').search(code, m.end())
            # `;` inside a signature's array type is not its end.
            while brace and brace.group(0) == ';' and code[m.end():brace.start()].count('[') > code[m.end():brace.start()].count(']'):
                brace = re.compile(r'[;{]').search(code, brace.end())
            if not brace or brace.group(0) == ';':
                continue
            done = close(code, brace.start())
            yield path, text, code, m.start(), m.group(1), brace.start(), done


def doc_start(text, start):
    """Where the comments and attributes above the function at `start` begin."""
    while True:
        previous = text.rfind('\n', 0, max(start - 1, 0)) + 1
        if previous == start or not re.match(r'[ \t]*(///|#\[|//)', text[previous:start]):
            return start
        start = previous


def rust_functions():
    """(path, name, claim, code lines, doc cites, all cites) of product code."""
    out = []
    for path, text, code, start, name, _, end in product_functions(product_sources(os.path.join(ROOT, "crates"))):
        if any(m.start() < start < m.end() for m in GENERATED.finditer(text)):
            continue
        doc = doc_start(text, start)
        claim = CLAIM.match(text, doc)
        out.append((
            path, name, claim.group(1).lower() if claim else None,
            code_lines(code, start, end),
            [c.group(2).lower() for c in CITE.finditer(text, doc, start)],
            {c.group(2).lower() for c in CITE.finditer(text, doc, end)},
        ))
    return out


def debt(tree):
    """(kind, function, value, note), one per finding."""
    go = go_functions(tree)
    rust = rust_functions()
    ported = {name.replace('_', '').lower() for _, name, *_ in rust}
    found = {}
    by_source = collections.defaultdict(list)
    for path, name, claim, size, doc, cites in rust:
        # The crate, not the file: a move inside the crate is no new debt.
        key = f"{path.split(os.sep)[0]}::{name}"
        flat = name.replace('_', '').lower()
        source = flat if flat in go else next((c for c in doc if c in go), None)
        if size > max(LONG_FLOOR, LONG_RATIO * max(go.get(source, [0]))):
            note = f"Go {source} has {max(go[source])}" if source else "names no Go function"
            found[("long", key)] = max(found.get(("long", key), (0,))[0], size), note
        merged = sorted(c for c in cites if c in go and c != flat and c not in ported)
        if size > MERGED_FLOOR and len(merged) >= MERGED_NAMES:
            found[("merged", key)] = len(merged), " ".join(merged[:8])
        # One or two words (`run_loop`) are a coincidence, three are a port.
        for same in {claim, flat if name.count('_') > 1 else claim}:
            if len(go.get(same, ())) == 1 and size > TWICE_FLOOR:
                by_source[same].append(f"{path}::{name}")
    for source, keys in by_source.items():
        names = sorted(set(keys))
        if len(names) > 1 and go[source][0] > TWICE_FLOOR:
            found[("twice", source)] = len(names), " ".join(names[:4])
    return found


def load():
    if not os.path.exists(BASELINE):
        return {}
    rows = [line.split('\t') for line in read(BASELINE).splitlines() if line and not line.startswith('#')]
    return {(kind, key): int(value) for kind, key, value in rows}


def main():
    arguments = [a for a in sys.argv[1:] if not a.startswith('--')]
    if not arguments:
        sys.exit(__doc__)
    found = debt(arguments[0])
    if "--list" in sys.argv:
        limit = int(arguments[1]) if len(arguments) > 1 else 20
        for kind in ("long", "merged", "twice"):
            rows = sorted(((v, key, note) for (k, key), (v, note) in found.items() if k == kind), reverse=True)
            print(f"== {kind}: {len(rows)}")
            for value, key, note in rows[:limit]:
                print(f"{value:6} {key}  ({note})")
        return
    baseline = load()
    first = not baseline
    worse = [
        (kind, key, baseline.get((kind, key)), value, note)
        for (kind, key), (value, note) in sorted(found.items())
        if value > baseline.get((kind, key), 0) * SLACK
    ]
    if worse and not first:
        for kind, key, old, value, note in worse:
            print(f"{kind}: {key}: {value}, baseline {old if old is not None else 'none'} ({note})")
        sys.exit("go-shape-audit: write one Rust function per Go function, with Go's name")
    better = [k for k, old in baseline.items() if k not in found or found[k][0] < old]
    if "--update" in sys.argv:
        with open(BASELINE, "w", encoding="utf-8") as handle:
            handle.write("# go-shape-audit.py's accepted debt: kind, function, value. It may only shrink.\n")
            for (kind, key), (value, _) in sorted(found.items()):
                kept = value if first else min(value, baseline.get((kind, key), value))
                handle.write(f"{kind}\t{key}\t{kept}\n")
        print(f"go-shape-audit: baseline written, {len(found)} entries")
    elif first:
        sys.exit("go-shape-audit: no baseline; write it with --update")
    else:
        print(f"go-shape-audit: ok, {len(found)} known, {len(better)} better than the baseline")


if __name__ == "__main__":
    main()
