#!/usr/bin/env python3
"""Fail on a dependency that no source of its crate names.

    unused-deps.py          fail on one
    unused-deps.py --fix    remove them

A dependency that nothing uses makes a crate a dependent of the other one: a
change there builds and tests this crate for nothing. Only `[dependencies]` is
read; `[dev-dependencies]` are dev-unify.py's. A name that a feature of the crate
mentions is used.
"""
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
# The library name of a package from a registry, where it is not the package's.
LIBRARIES = {"md-5": "md5"}


def read(path):
    with open(path, encoding="utf-8") as handle:
        return handle.read()


def libraries(crates):
    """Package -> the library name its Cargo.toml gives it."""
    names = dict(LIBRARIES)
    for crate in os.listdir(crates):
        path = os.path.join(crates, crate, "Cargo.toml")
        if os.path.exists(path):
            section = re.search(r'^\[lib\]\n((?:[^\[\n].*\n|\n)*)', read(path), re.M)
            if section and (name := re.search(r'^name\s*=\s*"([^"]+)"', section.group(1), re.M)):
                names[crate] = name.group(1)
    return names


def unused(crates):
    """(crate, dependency) of those nothing names."""
    names = libraries(crates)
    for crate in sorted(os.listdir(crates)):
        manifest = os.path.join(crates, crate, "Cargo.toml")
        if not os.path.exists(manifest):
            continue
        text, words = read(manifest), set()
        for folder, folders, files in os.walk(os.path.join(crates, crate)):
            folders[:] = [name for name in folders if name != "target"]
            for name in files:
                if name.endswith(".rs"):
                    words.update(re.findall(r'\w+', read(os.path.join(folder, name))))
        section = re.search(r'^\[dependencies\]\n((?:[^\[\n].*\n|\n)*)', text, re.M)
        for name in re.findall(r'^([\w-]+)\s*=', section.group(1) if section else "", re.M):
            if names.get(name, name.replace('-', '_')) not in words and not re.search(rf'"(?:dep:)?{re.escape(name)}[/"?]', text):
                yield crate, name


def main():
    crates = os.path.join(ROOT, "crates")
    found = list(unused(crates))
    for crate, name in found:
        print(f"{crate}: {name}: no source names it")
        if "--fix" in sys.argv:
            path = os.path.join(crates, crate, "Cargo.toml")
            head, middle, rest = read(path).partition("[dependencies]\n")
            with open(path, "w", encoding="utf-8") as handle:
                handle.write(head + middle + re.sub(rf'^{re.escape(name)}\s*=.*\n', '', rest, count=1, flags=re.M))
    if found and "--fix" not in sys.argv:
        sys.exit("unused-deps: remove them: unused-deps.py --fix, then dev-unify.py")


if __name__ == "__main__":
    main()
