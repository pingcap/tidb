#!/usr/bin/env python3
"""Stack frame sizes of a built binary's functions, largest first.

    python3 rust/scripts/stack-frame-audit.py BINARY [--min BYTES] [--match REGEX] [--top N]

Why: a Rust frame holds every by-value temporary of every branch inlined
into the function (128-byte errors, 600-byte requests, whole inner futures),
so a hot path's stack can reach hundreds of KB while every allocation budget
passes. `tidb-session`'s `statements_stay_within_their_stack_budgets` is the
gate; when it fails, run this on the test binary (or on tidb-server) to see
which functions hold the stack, then look at a function's slots with
`stack-slot-audit.py`.

Reads `objdump -d` and adds up each function's prologue adjustments of the
stack pointer (x86-64 `sub $N,%rsp` and the probe loop's `lea -N(%rsp),%r11`;
arm64 `sub sp, sp, #N[, lsl #12]` and `stp ..., [sp, #-N]!`). Frames set up
through a register (`sub sp, sp, x9`) are reported with a `+`.
"""
import argparse, re, subprocess, sys

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("binary")
    ap.add_argument("--min", type=int, default=4096)
    ap.add_argument("--match", default="")
    ap.add_argument("--top", type=int, default=80)
    ap.add_argument("--prologue", type=int, default=48, help="instructions read per function")
    args = ap.parse_args()
    want = re.compile(args.match) if args.match else None
    proc = subprocess.Popen(["objdump", "-d", "--no-show-raw-insn", "-C", args.binary],
                            stdout=subprocess.PIPE, text=True, errors="replace")
    head = re.compile(r"^[0-9a-f]+ <(.+)>:$")
    x86_sub = re.compile(r"\bsubq?\s+\$(0x[0-9a-f]+|\d+),\s*%rsp")
    x86_probe = re.compile(r"\blea[q]?\s+-(0x[0-9a-f]+|\d+)\(%rsp\),\s*%r11")
    arm_sub = re.compile(r"\bsub\s+sp,\s*sp,\s*#(0x[0-9a-f]+|\d+)(?:,\s*lsl\s+#(\d+))?")
    arm_stp = re.compile(r"\bstp\s+\S+\s+\S+\s+\[sp,\s*#-(0x[0-9a-f]+|\d+)\]!")
    arm_reg = re.compile(r"\bsub\s+sp,\s*sp,\s*x\d+")
    frames = {}
    name, seen, total, dyn = None, 0, 0, False
    def close():
        if name is not None and total >= args.min and (want is None or want.search(name)):
            frames[name] = max(frames.get(name, (0, False))[0], total), dyn
    for line in proc.stdout:
        m = head.match(line)
        if m:
            close()
            name, seen, total, dyn = m.group(1), 0, 0, False
            continue
        if name is None or seen >= args.prologue:
            continue
        seen += 1
        m = x86_probe.search(line)
        if m:
            total += int(m.group(1), 0); continue
        m = x86_sub.search(line)
        if m:
            total += int(m.group(1), 0); continue
        m = arm_sub.search(line)
        if m:
            total += int(m.group(1), 0) << int(m.group(2) or 0); continue
        m = arm_stp.search(line)
        if m:
            total += int(m.group(1), 0); continue
        if arm_reg.search(line):
            dyn = True
    close()
    proc.wait()
    def short(n):
        n = re.sub(r"::h[0-9a-f]{16}$", "", n)
        for _ in range(6):
            n = re.sub(r"<[^<>]*>", "", n)
        return n
    rows = sorted(frames.items(), key=lambda kv: -kv[1][0])
    print(f"{len(rows)} functions with frames >= {args.min} bytes")
    for n, (size, dyn) in rows[: args.top]:
        print(f"{size:8d}{'+' if dyn else ' '} {short(n)[:150]}")

if __name__ == "__main__":
    main()
