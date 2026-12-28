#!/usr/bin/env python3
"""Records Go TiDB's answers for the `go_answers!` tests of tidb-session.

    record-go-answers.py GO_MASTER_TREE IN.sql OUT.txt [--ordered]

IN.sql holds sections: a line `## test_name`, then one statement per line. Each
section runs in Go's test kit, on a store of its own, once as the classic kernel
and once as NextGen. OUT.txt gets every statement with its answer below it:

    => RS a|b;c|d       rows, sorted (`=> ROWS` in Go's order with --ordered)
    => ERR 1146 text    an error
    => NEXTGEN ...      NextGen's answer, where it differs

The statement `schema diffs` lists what `updateSchemaVersion` stored since the
last one, each schema and table id as the order it was first seen in. The
statement `last message` gives the OK packet's text of the statement before it
("Rows matched: 1  Changed: 1  Warnings: 0"). The
statement `tiflash replica T` gives table T of `test` an available TiFlash
replica; its section runs on a store with one mock TiFlash node. A section that
starts with the statement `old collations` runs with new collations off.

Append OUT.txt to a file of `crates/tidb-session/testdata/` and name its sections
in that file's `go_answers!`; leave no empty line between two sections, it would
run as a statement. The recorder, `record-go-answers.go.txt`, reaches the Go tree
as an overlay, so the tree is not written to.
"""
import json
import os
import re
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))


def record(tree, sql, ordered, tags):
    """[(statement or section, answer or None)] of one kernel."""
    package = os.path.join(tree, "pkg", "zzrecord")
    with tempfile.TemporaryDirectory(prefix="record-go-answers-") as work:
        overlay = os.path.join(work, "overlay.json")
        with open(overlay, "w") as out:
            json.dump({"Replace": {os.path.join(package, "record_test.go"): os.path.join(HERE, "record-go-answers.go.txt")}}, out)
        # The package exists only in the overlay, so the test runs elsewhere.
        binary = os.path.join(work, "record.test")
        done = subprocess.run(
            ["go", "test", "-c", "-vet=off", "-overlay", overlay, "-tags", tags, "-o", binary, "./pkg/zzrecord"],
            cwd=tree, capture_output=True, text=True, errors="replace",
        )
        if not done.returncode:
            done = subprocess.run(
                [binary, "-test.v", "-test.run", "TestRecord"], cwd=work,
                env=dict(os.environ, PROBE=sql, ORDERED="1" if ordered else ""),
                capture_output=True, text=True, errors="replace",
            )
    out = []
    for line in done.stdout.split("\n"):
        if line.startswith("REC => "):
            out[-1] = (out[-1][0], line[4:])
        elif line.startswith("REC "):
            out.append((line[4:], None))
    if done.returncode or not out:
        shown = [l for l in (done.stdout + done.stderr).split("\n") if re.match(r"FAIL|panic|--- FAIL|.*\.go:\d+:\d+:|go: ", l)]
        sys.exit(f"record-go-answers: go test -tags {tags} failed:\n" + "\n".join(shown[:20] or [done.stderr[-2000:]]))
    return out


def main():
    arguments = [a for a in sys.argv[1:] if not a.startswith("--")]
    if len(arguments) != 3:
        sys.exit(__doc__)
    tree, sql, target = map(os.path.abspath, arguments)
    ordered = "--ordered" in sys.argv
    classic, nextgen = (record(tree, sql, ordered, tags) for tags in ("intest", "nextgen,intest"))
    if [s for s, _ in classic] != [s for s, _ in nextgen]:
        sys.exit("record-go-answers: the two kernels ran different statements")
    differ = 0
    with open(target, "w") as out:
        for (statement, answer), (_, other) in zip(classic, nextgen):
            out.write(statement + "\n" + (answer + "\n" if answer else ""))
            if answer != other:
                differ += 1
                out.write("=> NEXTGEN " + (other[3:] if other else "OK") + "\n")
    print(f"{len(classic)} lines, {differ} answered differently by NextGen")


if __name__ == "__main__":
    main()
