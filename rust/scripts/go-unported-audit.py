#!/usr/bin/env python3
"""Go TiDB functions and tests whose names Rust never mentions.

    go-unported-audit.py GO_MASTER_TREE                 fail when a package has more
                                                        of them than the baseline
    go-unported-audit.py GO_MASTER_TREE --update        lower the baseline
    go-unported-audit.py GO_MASTER_TREE --list [REGEX] [--texts]
                                                        each function of the packages
                                                        that match, longest first, with
                                                        the texts it holds and Rust lacks
    go-unported-audit.py GO_MASTER_TREE --tests [REGEX] each test

A function counts when it has five lines or more, something in Go calls it, and
no Rust word equals its name (case and underscores aside). `--texts` keeps only
those that also hold an error or log text no Rust source has: behaviour that is
missing, not renamed. A listed function may live on under another name; read
Go's callers before porting it. A test counts by its name alone.

`docs/parity/go-unported.tsv` holds the counts: kind, package, count.
"""
import collections
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
RUST = os.path.join(HERE, "..")
BASELINE = os.path.join(RUST, "docs", "parity", "go-unported.tsv")
HEADER = "# Go functions and tests that no Rust source names: kind, package, count. Only shrinks.\n"

SHORTEST = 5
FUNCTION = re.compile(r"(?m)^func\s+(?:\(\s*\w*\s*\*?\s*(\w+)[^)]*\)\s*)?(\w+)\s*[\[(]")
TEST = re.compile(r"(?m)^func (Test\w+)\(\w+ \*testing\.T\)")
LITERAL = re.compile(r'"((?:[^"\\\n]|\\.)*)"')
# Test support, generated code, and what a tidb-server process does not run.
SKIP = re.compile(r"/(mock\w*|testkit|testutil|testdata|testfailpoint|testsetup|example|_\w+|goyacc|tests?|tools|parser|bench\w*|dashboard)/")
SKIP_FILE = re.compile(r"mock|\.pb\.|generated|bindata")


def read(path):
    with open(path, errors="replace") as file:
        return file.read()


def flat(name):
    return name.replace("_", "").lower()


def rust_sources():
    """The words of the Rust sources, and their text with joined literals."""
    words, texts = set(), []
    for base in ("crates", "third_party"):
        for d, subdirs, names in os.walk(os.path.join(RUST, base)):
            subdirs[:] = [s for s in subdirs if s != "target"]
            for name in names:
                if name.endswith(".rs"):
                    text = read(os.path.join(d, name))
                    words.update(map(flat, set(re.findall(r"[A-Za-z_]\w+", text))))
                    texts.append(re.sub(r"\\\n\s*", "", text))
    return words, "\n".join(texts)


def go_files(root):
    for d, _, names in os.walk(os.path.join(root, "pkg")):
        package = d[len(root) + 1:]
        if SKIP.search("/" + package + "/"):
            continue
        for name in names:
            if name.endswith(".go") and not SKIP_FILE.search(name):
                yield package, name, read(os.path.join(d, name))


def missing_texts(body, corpus):
    """The longest fixed part of each literal of `body` that Rust lacks."""
    out = []
    for literal in LITERAL.findall(re.sub(r"(?m)^\s*//.*$", "", body)):
        part = max((p.strip() for p in re.split(r"%[-+#.\d]*[a-zA-Z]|\\.", literal)), key=len)
        if len(part) >= 6 and part not in corpus:
            out.append(part)
    return out


def unported(root, with_texts):
    """{package: [(lines, place, function, texts)]}, {package: [test]}"""
    words, corpus = rust_sources()
    found, uses, tests = [], collections.Counter(), collections.defaultdict(list)
    for package, name, text in go_files(root):
        if name.endswith("_test.go"):
            tests[package] += [t for t in TEST.findall(text) if t != "TestMain" and flat(t) not in words]
            continue
        uses.update(re.findall(r"\b[A-Za-z]\w*\b", re.sub(r"(?m)//.*$", "", text)))
        for m in FUNCTION.finditer(text):
            end = text.find("\n}\n", m.start())
            body = text[m.start():end if end > 0 else len(text)]
            found.append((package, f"{name}:{text.count(chr(10), 0, m.start()) + 1}", m, body))
    functions = collections.defaultdict(list)
    for package, place, m, body in found:
        receiver, name = m.groups()
        lines = body.count("\n")
        if lines < SHORTEST or "ForTest" in name or name.startswith("Test") or name in ("init", "String"):
            continue
        if flat(name) in words or uses[name] < 2:
            continue
        title = f"{receiver}.{name}" if receiver else name
        functions[package].append((lines, place, title, missing_texts(body, corpus) if with_texts else []))
    return functions, tests


def main():
    arguments = [a for a in sys.argv[1:] if not a.startswith("--")]
    if not arguments:
        sys.exit(__doc__)
    functions, tests = unported(os.path.abspath(arguments[0]), "--list" in sys.argv)
    wanted = re.compile(arguments[1] if len(arguments) > 1 else ".")
    if "--list" in sys.argv:
        total = 0
        for package in sorted(functions, key=lambda p: -sum(row[0] for row in functions[p])):
            rows = [r for r in sorted(functions[package], reverse=True) if r[3] or "--texts" not in sys.argv]
            if rows and wanted.search(package):
                total += len(rows)
                print(f"{package}: {len(rows)} functions, {sum(r[0] for r in rows)} lines")
                for lines, place, title, texts in rows:
                    print(f"  {lines:4} {place} {title}" + "".join(f" | {t[:60]}" for t in texts[:4]))
        print(f"{total} functions")
        return
    if "--tests" in sys.argv:
        for package in sorted(tests):
            if tests[package] and wanted.search(package):
                print(f"{package}: {len(tests[package])}\n  " + "\n  ".join(tests[package]))
        return
    counts = {("func", p): len(rows) for p, rows in functions.items()}
    counts.update({("test", p): len(names) for p, names in tests.items() if names})
    known = {}
    if os.path.exists(BASELINE):
        rows = [line.split("\t") for line in read(BASELINE).splitlines() if not line.startswith("#")]
        known = {(kind, package): int(count) for kind, package, count in rows}
    worse = [(key, count) for key, count in sorted(counts.items()) if count > known.get(key, 0)]
    if known and worse:
        for (kind, package), count in worse:
            print(f"{package}: {count} {kind}s Rust never names, baseline {known.get((kind, package), 0)}")
        sys.exit("go-unported-audit: name the Go function in the Rust port's comment, or port it")
    if "--update" in sys.argv:
        with open(BASELINE, "w") as out:
            out.write(HEADER + "".join(f"{kind}\t{package}\t{count}\n" for (kind, package), count in sorted(counts.items())))
    elif not known:
        sys.exit("go-unported-audit: no baseline; write it with --update")
    of = lambda kind: sum(count for (k, _), count in counts.items() if k == kind)
    print(f"ok: {of('func')} functions and {of('test')} tests that Rust never names")


if __name__ == "__main__":
    main()
