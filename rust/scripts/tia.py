#!/usr/bin/env python3
"""Test-impact selection (rust/docs/dev-speed-execplan.md, milestone 3).

record  Builds the test binaries with coverage instrumentation, runs every
        test in its own process, and records which workspace source files
        each test executed (the coverage map, stamped with HEAD).
select  Given the map, lists the tests a change can affect: every test whose
        files intersect the files changed since the map's commit, every test
        the map has not seen, and every test of a crate whose change the map
        cannot see (a non-Rust input, a manifest, a file no test executed).
        Prints a nextest filterset, or "all" when the change is outside what
        the map can reason about.

    python3 -I scripts/tia.py record [-p PKG ...] [--map PATH] [--jobs N]
    python3 -I scripts/tia.py select --list nextest-list.json [--map PATH]
"""

import argparse
import concurrent.futures
import json
import os
import re
import subprocess
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))  # rust/
LLVM = os.environ.get("TIA_LLVM_BIN", "/opt/homebrew/opt/llvm/bin")
DEFAULT_MAP = os.path.join(os.path.expanduser("~"), ".cargo", "tidb-tia-map.json")
PROFILE = "gate"
TEST_TIMEOUT = 600


def run(*cmd, **kw):
    return subprocess.run(cmd, check=True, capture_output=True, text=True, **kw).stdout


def git(*args):
    return run("git", *args, cwd=ROOT).strip()


# --- record ---------------------------------------------------------------


def build(packages):
    """Instrumented test binaries: [(binary_id, executable, package_dir)]."""
    env = dict(os.environ)
    env["RUSTFLAGS"] = "-Zthreads=8 -C instrument-coverage"
    env.setdefault("CARGO_INCREMENTAL", "1")
    env.setdefault("CARGO_PROFILE_DEV_DEBUG", "0")
    env.setdefault("CARGO_PROFILE_TEST_DEBUG", "0")
    env.setdefault("CARGO_CACHE_AUTO_CLEAN_FREQUENCY", "never")
    args = ["cargo", "test", "-j12", "--profile", PROFILE, "--no-run", "--message-format", "json"]
    args += [a for p in packages for a in ("-p", p)] if packages else ["--workspace"]
    out = subprocess.run(args, cwd=ROOT, env=env, capture_output=True, text=True)
    if out.returncode != 0:
        sys.stderr.write(out.stderr[-4000:])
        sys.exit("tia record: instrumented build failed")
    metadata = json.loads(run("cargo", "metadata", "--format-version", "1", "--no-deps", cwd=ROOT))
    names = {p["manifest_path"]: p["name"] for p in metadata["packages"]}
    binaries = []
    for line in out.stdout.splitlines():
        try:
            msg = json.loads(line)
        except ValueError:
            continue
        if msg.get("reason") != "compiler-artifact" or not msg.get("executable"):
            continue
        target = msg["target"]
        if "test" not in msg.get("profile", {}) or not msg["profile"].get("test"):
            continue
        pkg_name = names.get(msg["manifest_path"])
        if pkg_name is None:
            continue
        kind = target["kind"][0]
        binary_id = pkg_name if kind in ("lib", "rlib", "proc-macro") else f"{pkg_name}::{target['name']}"
        manifest_dir = os.path.dirname(msg["manifest_path"])
        binaries.append((binary_id, msg["executable"], manifest_dir))
    return binaries


def list_tests(executable, cwd):
    out = subprocess.run([executable, "--list"], cwd=cwd, capture_output=True, text=True)
    return [line[: -len(": test")] for line in out.stdout.splitlines() if line.endswith(": test")]


def executed_functions(executable, test, cwd, scratch):
    raw = os.path.join(scratch, f"{os.getpid()}-{abs(hash((executable, test)))}.profraw")
    sparse = raw[:-3] + "data"
    env = dict(os.environ, LLVM_PROFILE_FILE=raw, RUST_MIN_STACK="33554432")
    try:
        subprocess.run([executable, test, "--exact"], cwd=cwd, env=env, capture_output=True, timeout=TEST_TIMEOUT)
    except subprocess.TimeoutExpired:
        pass
    names = set()
    if os.path.exists(raw):
        subprocess.run([os.path.join(LLVM, "llvm-profdata"), "merge", "-sparse", raw, "-o", sparse],
                       capture_output=True)
        os.remove(raw)
        if os.path.exists(sparse):
            shown = subprocess.run([os.path.join(LLVM, "llvm-profdata"), "show", "--all-functions", sparse],
                                   capture_output=True, text=True).stdout
            current = None
            for line in shown.splitlines():
                if line.startswith("  ") and not line.startswith("   ") and line.endswith(":"):
                    current = line.strip()[:-1]
                elif line.startswith("    Function count: ") and current and int(line.split(": ")[1]) > 0:
                    names.add(current)
            return names, sparse
    return names, None


def function_files(executable, profdata):
    """Function name -> workspace files, from the binary's coverage mapping."""
    lcov = subprocess.run([os.path.join(LLVM, "llvm-cov"), "export", "-format=lcov",
                           f"-instr-profile={profdata}", executable],
                          cwd=ROOT, capture_output=True, text=True).stdout
    mapping, current = {}, None
    for line in lcov.splitlines():
        if line.startswith("SF:"):
            path = line[3:]
            if path.startswith(ROOT + "/"):
                path = path[len(ROOT) + 1:]
            current = path if path.startswith(("crates/", "third_party/", "difftests/")) else None
        elif line.startswith("FN:") and current:
            mapping.setdefault(line.split(",", 1)[1], set()).add(current)
    return mapping


def record(args):
    head = git("rev-parse", "HEAD")
    if git("status", "--porcelain", "--untracked-files=no", "--", "crates", "third_party", "Cargo.toml", "Cargo.lock"):
        sys.exit("tia record: commit first; the map is stamped with HEAD")
    binaries = build(args.packages)
    files, index, tests = [], {}, {}
    with tempfile.TemporaryDirectory(prefix="tia-") as scratch:
        for binary_id, executable, cwd in binaries:
            names = list_tests(executable, cwd)
            if not names:
                continue
            per_test, keep = {}, None
            with concurrent.futures.ThreadPoolExecutor(max_workers=args.jobs) as pool:
                futures = {pool.submit(executed_functions, executable, n, cwd, scratch): n for n in names}
                for future in concurrent.futures.as_completed(futures):
                    funcs, sparse = future.result()
                    per_test[futures[future]] = funcs
                    if sparse:
                        if keep is None:
                            keep = sparse
                        else:
                            os.remove(sparse)
            if keep is None:
                continue
            mapping = function_files(executable, keep)
            os.remove(keep)
            for name, funcs in per_test.items():
                ids = set()
                for func in funcs:
                    for path in mapping.get(func, ()):
                        if path not in index:
                            index[path] = len(files)
                            files.append(path)
                        ids.add(index[path])
                tests[f"{binary_id} {name}"] = sorted(ids)
            print(f"tia record: {binary_id}: {len(names)} tests", flush=True)
    previous = {}
    if args.packages and os.path.exists(args.map):
        previous = json.load(open(args.map))
    if previous:
        # A partial record refreshes its packages' tests in the existing map.
        old_files = previous["files"]
        for key, ids in previous["tests"].items():
            if key in tests:
                continue
            new_ids = set()
            for i in ids:
                path = old_files[i]
                if path not in index:
                    index[path] = len(files)
                    files.append(path)
                new_ids.add(index[path])
            tests[key] = sorted(new_ids)
        head = previous["commit"] if previous["commit"] != head else head
    json.dump({"commit": head, "files": files, "tests": tests}, open(args.map, "w"))
    print(f"tia record: {len(tests)} tests, {len(files)} files -> {args.map} @ {head[:12]}")


# --- select ---------------------------------------------------------------


def crate_of(path):
    parts = path.split("/")
    if parts[0] in ("crates", "third_party") and len(parts) > 1:
        return parts[1]
    return None


def select(args):
    if not os.path.exists(args.map):
        print("all")
        return
    tia = json.load(open(args.map))
    files = tia["files"]
    universe = set(files)
    try:
        # Against the working tree: committed and uncommitted changes alike.
        changed = git("diff", "--name-only", tia["commit"], "--", ".").splitlines()
    except subprocess.CalledProcessError:
        print("all")
        return
    changed = [p[len("rust/"):] if p.startswith("rust/") else p for p in changed]
    listing = json.load(open(args.list))
    # Every current test, by binary id, and each binary's package directory.
    current = {}
    for binary_id, suite in listing["rust-suites"].items():
        for name in suite["testcases"]:
            current[f"{binary_id} {name}"] = binary_id
    exact_files, whole_crates = set(), set()
    for path in changed:
        crate = crate_of(path)
        if path.endswith(".rs") and path in universe:
            exact_files.add(path)
        elif crate is not None:
            # A manifest, a fixture, a build script, or a file no test ran:
            # every test of the crates that link it runs (the gate's revdeps
            # widen this to dependents).
            whole_crates.add(crate)
        elif path.startswith(("docs/", "scripts/")) or path.endswith(".md"):
            continue
        else:
            print("all")
            return
    hit = {files.index(p) for p in exact_files} if exact_files else set()
    selected = set()
    for key, binary_id in current.items():
        ids = tia["tests"].get(key)
        if ids is None or hit.intersection(ids):
            selected.add(key)
        elif binary_id.split("::")[0] in whole_crates:
            selected.add(key)
    if whole_crates:
        # Dependents of a crate the map cannot see through: the caller's
        # revdeps closure, passed as packages to keep whole.
        for key, binary_id in current.items():
            if binary_id.split("::")[0] in set(args.keep_packages or ()):
                selected.add(key)
    by_binary = {}
    for key in selected:
        binary_id, name = key.split(" ", 1)
        by_binary.setdefault(binary_id, []).append(name)
    if not by_binary:
        print("none")
        return
    terms = []
    for binary_id, names in sorted(by_binary.items()):
        total = len(listing["rust-suites"][binary_id]["testcases"])
        if len(names) == total:
            terms.append(f"binary_id({binary_id})")
        else:
            tests = " | ".join(f"test(={n})" for n in sorted(names))
            terms.append(f"(binary_id({binary_id}) & ({tests}))")
    print(" | ".join(terms))
    sys.stderr.write(f"tia select: {len(selected)} of {len(current)} tests ({len(exact_files)} mapped files, "
                     f"{len(whole_crates)} whole crates) since {tia['commit'][:12]}\n")


def main():
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="cmd", required=True)
    rec = sub.add_parser("record")
    rec.add_argument("-p", dest="packages", action="append", default=[])
    rec.add_argument("--map", default=DEFAULT_MAP)
    rec.add_argument("--jobs", type=int, default=12)
    sel = sub.add_parser("select")
    sel.add_argument("--list", required=True)
    sel.add_argument("--map", default=DEFAULT_MAP)
    sel.add_argument("--keep-packages", nargs="*")
    args = parser.parse_args()
    {"record": record, "select": select}[args.cmd](args)


if __name__ == "__main__":
    main()
