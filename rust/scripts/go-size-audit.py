#!/usr/bin/env python3
"""Compare the size of Rust code with the Go packages it ports.

    go-size-audit.py GO_MASTER_TREE            fail when a package drifts
                                               further than the baseline
    go-size-audit.py GO_MASTER_TREE --update   lower the baseline (refuses
                                               anything worse or new)
    go-size-audit.py GO_MASTER_TREE --list N   every package, the N largest
                                               differences of each kind first
    go-size-audit.py GO_MASTER_TREE --files PACKAGE
                                               the Rust and Go files of one

A copy, an interface that exists for a fake or a second model of one Go type
shows as size before anyone reads it; so does a package that is half ported.

big     more than 1.5 times Go's words of code, and 1,000 more.
small   less than half of Go's words of code, and 1,000 less.

Words, because rustfmt gives each field of a table a line of its own; three
words are about a line, and `--list` prints both.

A Rust file belongs to the Go package of the Go file its `//!` docs open with;
one that names no file, to the package that declares most of its function names;
then to its parent module's; then to the package the crate is named after or its
`lib.rs` opens with. Crates of no Go package (ports of Go's own library and of
other modules) are listed as `(crate)`. Comments,
text in quotes, tests and generated code count in neither language.

The baseline, docs/parity/go-size.tsv, holds kind, package and the difference
in words. It may only shrink; an entry may grow by 5 percent.
"""
import collections
import importlib.util
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
BASELINE = os.path.join(ROOT, "docs/parity/go-size.tsv")
HEADER = "# go-size-audit.py's accepted drift: kind, Go package, difference in words. It may only shrink.\n"
BIG, SMALL, FLOOR, SLACK = 1.5, 0.5, 1000, 1.05
ROOTS = ("pkg", "br", "cmd", "lightning", "dumpling")
# Crates whose Go package has another name.
RENAMED = {"datatype": "pkg/types", "lexer": "pkg/parser", "copr": "pkg/store/copr", "expr": "pkg/expression",
           "stats": "pkg/statistics", "model": "pkg/meta/model", "mysql": "pkg/parser/mysql", "privilege": "pkg/privilege/privileges"}

specification = importlib.util.spec_from_file_location("go_shape_audit", os.path.join(HERE, "go-shape-audit.py"))
shape = importlib.util.module_from_spec(specification)
specification.loader.exec_module(shape)

GO_NAME = re.compile(r"`((?:%s)/[\w/.-]+?)(?::[\d-]+)?`" % "|".join(ROOTS))
WORD = re.compile(r"\w+")
GENERATED_GO = re.compile(r"^// Code generated .* DO NOT EDIT\.$", re.M)


def size(code):
    """(words, lines) of `code`."""
    return len(WORD.findall(code)), sum(1 for line in code.split("\n") if line.strip())


def total(files):
    """The words and lines of `files`."""
    return tuple(map(sum, zip(*files.values()))) or (0, 0)


def go_packages(tree):
    """Go package -> {file: size}, and function name -> the packages
    that declare it."""
    packages, functions = collections.defaultdict(dict), collections.defaultdict(set)

    def add(package, name, text):
        code = shape.blank(text, shape.GO_TOKEN)
        packages[package][name] = size(code)
        for match in shape.GO_FN.finditer(code):
            functions[match.group(1).lower()].add(package)

    # The hand-written parser is Go code of this repository only.
    parser = os.path.join(os.path.dirname(ROOT), "pkg", "parser")
    for name in sorted(os.listdir(parser)):
        path = os.path.join(parser, name)
        if name.endswith(".go") and not name.endswith("_test.go") and not os.path.exists(os.path.join(tree, "pkg", "parser", name)):
            add("pkg/parser", name, shape.read(path))
    for root in ROOTS:
        for path in shape.files(os.path.join(tree, root), ".go", {"testdata", "tests"}):
            if path.endswith("_test.go"):
                continue
            text = shape.read(path)
            if GENERATED_GO.search(text[:2000]):
                continue
            relative = os.path.relpath(path, tree)
            add(os.path.dirname(relative), os.path.basename(path), text)
    return packages, functions


def voted(code, functions):
    """The Go package that alone declares most of the file's functions of two
    words or more, when three do and they are the majority."""
    votes = collections.Counter()
    for match in shape.RUST_FN.finditer(code):
        name = match.group(1)
        declared = functions.get(name.replace("_", "").lower(), ())
        if "_" in name.strip("_") and len(declared) == 1:
            votes[next(iter(declared))] += 1
    if votes:
        package, count = votes.most_common(1)[0]
        if count > 2 and count * 2 > sum(votes.values()):
            return package
    return None


def claimed(text, packages, whole=False):
    """The package of the Go file (with `whole`, or the Go package) that the
    first paragraph of the `//!` docs names."""
    doc = []
    for line in text.split("\n")[:80]:
        line = line.strip()
        if line == "//!" and doc or doc and not line.startswith("//!"):
            break
        if line.startswith("//! "):
            doc.append(line[4:])
    for match in GO_NAME.finditer("\n".join(doc)):
        name = match.group(1).rstrip("/")
        if name.endswith(".go"):
            name = os.path.dirname(name)
        elif not whole:
            continue
        if name in packages:
            return name
    return None


def by_crate(crate, packages):
    """`tidb-domain-infosync` -> `pkg/domain/infosync`: the shortest path that
    ends in the crate's name."""
    name = crate.removeprefix("tidb-")
    if name in RENAMED:
        return RENAMED[name]
    found = [package for package in packages
             if ("-" + package.replace("/", "-").replace("_", "-")).endswith("-" + name) and package.count("/")]
    return min(found, key=lambda package: (package.count("/"), package), default=None)


def rust_packages(packages, functions, sources):
    """Go package -> {Rust file: size}."""
    crates, claims, sizes = {}, {}, {}
    for path, text, code in sources:
        crate = path.split(os.sep)[0]
        sizes[path] = size(shape.GENERATED.sub(lambda m: re.sub(r"[^\n]", " ", m.group(0)), code))
        claims[path] = claimed(text, packages) or voted(code, functions)
        if path == os.path.join(crate, "src", "lib.rs"):
            crates[crate] = claimed(text, packages) or by_crate(crate, packages) or claimed(text, packages, whole=True)
    found = collections.defaultdict(dict)
    for path, held in sizes.items():
        found[owner(path, claims, crates)][path] = held
    return found


def owner(path, claims, crates):
    crate = path.split(os.sep)[0]
    if claims[path]:
        return claims[path]
    folder = os.path.dirname(path)
    while folder.count(os.sep) > 1:
        claim = claims.get(folder + ".rs") or claims.get(os.path.join(folder, "mod.rs"))
        if claim:
            return claim
        folder = os.path.dirname(folder)
    return crates.get(crate) or f"({crate})"


def drift(packages, rust):
    """(kind, package) -> (difference in words, Rust size, Go size)."""
    found = {}
    for package in set(packages) | set(rust):
        go, ours = total(packages.get(package, {})), total(rust.get(package, {}))
        if ours[0] > BIG * go[0] and ours[0] - go[0] > FLOOR:
            found["big", package] = ours[0] - go[0], ours, go
        elif ours[0] and ours[0] < SMALL * go[0] and go[0] - ours[0] > FLOOR:
            found["small", package] = go[0] - ours[0], ours, go
    return found


def sizes_of(ours, go):
    return f"Rust {ours[0]} words, {ours[1]} lines; Go {go[0]} words, {go[1]} lines"


def load():
    if not os.path.exists(BASELINE):
        return {}
    rows = [line.split("\t") for line in shape.read(BASELINE).splitlines() if line and not line.startswith("#")]
    return {(kind, package): int(value) for kind, package, value in rows}


def main():
    arguments = [a for a in sys.argv[1:] if not a.startswith("--")]
    if not arguments:
        sys.exit(__doc__)
    packages, functions = go_packages(arguments[0])
    rust = rust_packages(packages, functions, shape.product_sources(os.path.join(ROOT, "crates")))
    if "--files" in sys.argv:
        for name, side in (("Rust", rust), ("Go", packages)):
            held = side.get(arguments[1], {})
            print("== %s: %d words, %d lines" % (name, *total(held)))
            for path, (words, lines) in sorted(held.items(), key=lambda item: -item[1][0]):
                print(f"{words:8} {lines:7} {path}")
        return
    found = drift(packages, rust)
    if "--list" in sys.argv:
        limit = int(arguments[1]) if len(arguments) > 1 else 30
        whole = [total({name: total(files) for name, files in side.items()}) for side in (rust, packages)]
        print(sizes_of(*whole))
        for kind in ("big", "small"):
            rows = sorted(((value, package) for (k, package), value in found.items() if k == kind), reverse=True)
            print(f"== {kind}: {len(rows)}")
            for (value, ours, go), package in rows[:limit]:
                print(f"{value:7} {package}: {sizes_of(ours, go)}")
        return
    baseline = load()
    first = not baseline
    worse = [(key, value) for key, value in sorted(found.items()) if value[0] > baseline.get(key, 0) * SLACK]
    if worse and not first:
        for (kind, package), (value, ours, go) in worse:
            print(f"{kind}: {package}: {value} words, baseline {baseline.get((kind, package), 'none')} ({sizes_of(ours, go)})")
        sys.exit("go-size-audit: port the Go package once, and all of it")
    if "--update" in sys.argv:
        with open(BASELINE, "w", encoding="utf-8") as handle:
            handle.write(HEADER)
            for key, (value, _, _) in sorted(found.items()):
                handle.write("\t".join((*key, str(min(value, baseline.get(key, value))))) + "\n")
        print(f"go-size-audit: baseline written, {len(found)} entries")
    elif first:
        sys.exit("go-size-audit: no baseline; write it with --update")
    else:
        print(f"go-size-audit: ok, {len(found)} known")


if __name__ == "__main__":
    main()
