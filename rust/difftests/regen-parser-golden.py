#!/usr/bin/env python3
"""Regenerate the parser goldens from Go master's parser.

Usage: regen-parser-golden.py GO_MASTER_TREE

This branch's own pkg/parser is a hand-written parser that answers some
statements differently, so `godump`'s restore modes are built inside a Go
master tree (its token mode, which needs the hand-written lexer's types, left
out). Rewrites `corpus/parser/*.golden.txt` where the answer changed, and
`corpus/coverage/integration_parser_golden.tsv`. A curated statement Go master
rejects is reported: delete it from the topic, then run this again.
"""
import glob
import os
import re
import shutil
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))


def build(master, out):
    source = open(os.path.join(HERE, "godump", "main.go")).read()
    start, end = source.index("// newScanner builds"), source.index("// restoreStatement parses")
    source = source[:start] + source[end:]
    source = re.sub(r"\t\tdefault:\n\t\t\tdumpStatement\(out, idx, line\)\n", "", source)
    work = os.path.join(master, "zzgodump")
    os.mkdir(work)
    try:
        with open(os.path.join(work, "main.go"), "w") as file:
            file.write(source)
        subprocess.run(["go", "build", "-p", "12", "-o", out, "./zzgodump"], cwd=master, check=True)
    finally:
        shutil.rmtree(work)


def blocks(text):
    return re.findall(r"#IDX \d+\n.*?\n#END\n", text, re.S)


def body(block):
    return block.split("\n", 1)[1]


def main():
    helper = os.path.join(ROOT, "rust", "target", "godump-framed-restore")
    os.makedirs(os.path.dirname(helper), exist_ok=True)
    build(os.path.abspath(sys.argv[1]), helper)
    rejected = 0
    for golden in sorted(glob.glob(os.path.join(HERE, "corpus", "parser", "*.golden.txt"))):
        topic = golden.replace(".golden.txt", ".txt")
        with open(topic, "rb") as file:
            answer = subprocess.run([helper, "restore"], stdin=file, capture_output=True, check=True).stdout
        # Universal newlines would fold a carriage return inside a literal.
        new = blocks(answer.decode())
        with open(golden, newline="") as file:
            old = blocks(file.read())
        for block in new:
            if body(block) == "!ERR\n#END\n":
                rejected += 1
                print(f"{topic}: Go master rejects statement {block.splitlines()[0][5:]}")
        if [body(block) for block in old] != [body(block) for block in new]:
            with open(golden, "w", newline="") as file:
                file.write("".join(new))
            print("rewrote", os.path.relpath(golden, HERE))
    if rejected:
        sys.exit(1)
    subprocess.run(
        ["cargo", "run", "--profile", "gate", "-p", "difftest", "--bin", "integration_parser_golden", "--", "--write"],
        cwd=os.path.join(ROOT, "rust"),
        check=True,
    )


main()
