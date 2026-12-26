#!/usr/bin/env python3
"""Every message Go TiDB's server code logs is logged by Rust product code.

    go-log-audit.py GO_MASTER_TREE             fail on a message Go logs, Rust
                                               does not, and the list lacks
    go-log-audit.py GO_MASTER_TREE --update    drop the messages Rust logs now
                                               (refuses to add one)
    go-log-audit.py GO_MASTER_TREE --list      the missing ones per package

A message is the literal first argument of Info, Warn, Error, Debug, Fatal or
Panic, or the function name `util.Recover` reports a recovered panic under
(level `Recover`). Rust logs it when product code holds the same literal.

`docs/parity/go-log.tsv` lists the known gaps: package, file, level, message.
A message absent from Rust usually marks a branch of the Go function that was
not ported, so read the function, not only the log line. The list only shrinks.
"""
import collections
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
CRATES = os.path.join(HERE, "..", "crates")
BASELINE = os.path.join(HERE, "..", "docs", "parity", "go-log.tsv")
HEADER = "# Messages Go logs and Rust does not: package, file, level, message. Only shrinks.\n"

# Test support, and what a tidb-server process does not run.
GO_SKIP = ("/testkit", "/mock", "/testutil", "/testdata", "/lightning", "/parser/", "/util/testleak", "_testutil", "/_")
LOG = re.compile(r'\.(Info|Warn|Error|Debug|Fatal|Panic)\(\s*"((?:[^"\\]|\\.)*)"')
RECOVER = re.compile(r'\bRecover\(\s*[\w."]+\s*,\s*"((?:[^"\\]|\\.)*)"')
# A shorter literal is not a sentence anyone searches a log for.
SHORTEST = 6
TEST_MODULE = re.compile(r"\n#\[cfg\(test\)\]\n(?:#\[[^\n]*\n)*(?:pub(?:\([^)]*\))? )?mod \w+ \{.*?\n\}(?=\n|$)", re.S)


def read(path):
    with open(path, errors="replace") as file:
        return file.read()


def go_messages(root):
    """{(package, file, level, message)}"""
    messages = set()
    for d, _, names in os.walk(os.path.join(root, "pkg")):
        package = d[len(root) + 1:]
        if any(skip in "/" + package + "/" for skip in GO_SKIP):
            continue
        for name in names:
            if not name.endswith(".go") or name.endswith("_test.go"):
                continue
            text = re.sub(r"(?m)^\s*//.*$", "", read(os.path.join(d, name)))
            for level, message in LOG.findall(text) + [("Recover", name) for name in RECOVER.findall(text)]:
                if len(message) >= SHORTEST:
                    messages.add((package, name, level, message))
    return messages


def rust_text():
    texts = []
    for d, _, names in os.walk(CRATES):
        if "/tests" in d or "/benches" in d or "/examples" in d:
            continue
        for name in names:
            if name.endswith(".rs") and not name.startswith("tests") and not name.endswith(("_test.rs", "_tests.rs")):
                text = TEST_MODULE.sub("\n", read(os.path.join(d, name)))
                texts.append(re.sub(r"(?m)^\s*//.*$", "", text))
    # A literal that goes on in the next line.
    return re.sub(r"\\\n\s*", "", "\n".join(texts))


def main():
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    root = os.path.abspath(sys.argv[1])
    mode = sys.argv[2] if len(sys.argv) > 2 else "--check"
    go = go_messages(root)
    rust = rust_text()
    missing = {entry for entry in go if entry[3] not in rust}
    known = set()
    if os.path.exists(BASELINE):
        known = {tuple(line.split("\t")) for line in read(BASELINE).split("\n") if line and not line.startswith("#")}
    if mode == "--list":
        total = collections.Counter(entry[0] for entry in go)
        for package, count in collections.Counter(entry[0] for entry in missing).most_common():
            print(f"{count} of {total[package]}\t{package}")
        print(f"{len(missing)} of {len(go)}")
        return
    new, gone = sorted(missing - known), sorted(known - missing)
    if mode == "--update":
        if new and known:
            sys.exit("the list only shrinks; log these messages:\n" + "\n".join("\t".join(entry) for entry in new))
        with open(BASELINE, "w") as out:
            out.write(HEADER + "".join("\t".join(entry) + "\n" for entry in sorted(missing)))
        print(f"{len(missing)} of {len(go)} messages missing")
        return
    for package, name, level, message in new:
        print(f'{package}/{name} logs "{message}" ({level}); Rust does not')
    for entry in gone:
        print(f'"{entry[3]}" of {entry[0]}/{entry[1]} is logged now, or gone from Go: run --update')
    if new or gone:
        sys.exit(1)
    print(f"ok: {len(go)} messages, {len(missing)} known gaps")


if __name__ == "__main__":
    main()
