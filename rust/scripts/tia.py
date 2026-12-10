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
REPLAY = "replay "  # map keys of corpus replay topics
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
    # No incremental caches: the instrumented build is a second variant of
    # the whole graph, and its caches would not fit beside the gate's.
    env["CARGO_INCREMENTAL"] = "0"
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


def enrolled_topics():
    src = open(os.path.join(ROOT, "difftests/result-tests/src/enrolled_topics.rs")).read()
    body = src[src.index("pub const TOPICS"):]
    body = body[: body.index("];")]
    return re.findall(r'^\s*"([^"]+)",', body, re.M)


def topic_functions(executable, topic, cwd, scratch):
    """The functions one replay topic executes (the corpus replay's child
    process, `production_replay::replay_topics`)."""
    raw = os.path.join(scratch, f"topic-{abs(hash(topic))}.profraw")
    sparse = raw[:-3] + "data"
    env = dict(os.environ, LLVM_PROFILE_FILE=raw, RUST_MIN_STACK="33554432", INTEGRATION_TOPIC=topic)
    try:
        subprocess.run([executable, "production_replay::replay_topics", "--ignored", "--exact"],
                       cwd=cwd, env=env, capture_output=True, timeout=1800)
    except subprocess.TimeoutExpired:
        pass
    names = set()
    if os.path.exists(raw):
        subprocess.run([os.path.join(LLVM, "llvm-profdata"), "merge", "-sparse", raw, "-o", sparse], capture_output=True)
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
            os.remove(sparse)
    return names


def function_spans(executable, profdata, scratch):
    """Function name -> [(workspace file, first line, last line)], streamed
    from `llvm-cov export` JSON so a large binary's mapping is never held
    whole."""
    out = os.path.join(scratch, "export.json")
    with open(out, "w") as sink:
        subprocess.run([os.path.join(LLVM, "llvm-cov"), "export", "-format=text", "-skip-expansions",
                        f"-instr-profile={profdata}", executable], cwd=ROOT, stdout=sink,
                       stderr=subprocess.DEVNULL)
    decoder = json.JSONDecoder()
    spans = {}
    with open(out) as source:
        buf = ""
        while '"functions":[' not in buf:
            chunk = source.read(1 << 20)
            if not chunk:
                return spans
            buf += chunk
        buf = buf[buf.index('"functions":[') + len('"functions":['):]
        while True:
            buf = buf.lstrip(", \n")
            if buf.startswith("]"):
                break
            try:
                obj, used = decoder.raw_decode(buf)
            except ValueError:
                chunk = source.read(1 << 22)
                if not chunk:
                    break
                buf += chunk
                continue
            buf = buf[used:]
            names = obj["filenames"]
            per_file = {}
            for region in obj["regions"]:
                if region[7] != 0:  # code regions only
                    continue
                path = names[region[5]]
                if path.startswith(ROOT + "/"):
                    path = path[len(ROOT) + 1:]
                if not path.startswith(("crates/", "third_party/", "difftests/")):
                    continue
                lo, hi = per_file.get(path, (region[0], region[2]))
                per_file[path] = (min(lo, region[0]), max(hi, region[2]))
            if per_file:
                spans[obj["name"]] = [(path, lo, hi) for path, (lo, hi) in per_file.items()]
    os.remove(out)
    return spans


def record(args):
    head = git("rev-parse", "HEAD")
    if git("status", "--porcelain", "--untracked-files=no", "--", "crates", "third_party", "Cargo.toml", "Cargo.lock"):
        sys.exit("tia record: commit first; the map is stamped with HEAD")
    if args.packages:
        batches = [args.packages]
    else:
        metadata = json.loads(run("cargo", "metadata", "--format-version", "1", "--no-deps", cwd=ROOT))
        members = sorted(p["name"] for p in metadata["packages"]
                         if any(t.get("test", True) and set(t["kind"]) & {"lib", "test"} for t in p["targets"]))
        batches = [members[i:i + 20] for i in range(0, len(members), 20)]
    files, index, tests = [], {}, {}
    for batch in batches:
      binaries = build(batch)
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
                if binary_id == "tidb-server":
                    # The corpus replay's topics, each as the gate runs it.
                    topics = {pool.submit(topic_functions, executable, t, cwd, scratch): t
                              for t in enrolled_topics()}
                    for future in concurrent.futures.as_completed(topics):
                        per_test[REPLAY + topics[future]] = future.result()
            if keep is None:
                continue
            spans = function_spans(executable, keep, scratch)
            os.remove(keep)
            for name, funcs in per_test.items():
                ids = set()
                for func in funcs:
                    for span in spans.get(func, ()):
                        if span not in index:
                            index[span] = len(files)
                            files.append(span)
                        ids.add(index[span])
                key = name if name.startswith(REPLAY) else f"{binary_id} {name}"
                tests[key] = sorted(ids)
            print(f"tia record: {binary_id}: {len(names)} tests", flush=True)
        # This batch's instrumented test executables are no other build's.
        for _, executable, _ in binaries:
            if os.path.exists(executable):
                os.remove(executable)
    previous = {}
    if args.packages and os.path.exists(args.map):
        previous = json.load(open(args.map))
    if previous:
        # A partial record refreshes its packages' tests in the existing map.
        old_files = [tuple(span) for span in previous["spans"]]
        for key, ids in previous["tests"].items():
            if key in tests:
                continue
            new_ids = set()
            for i in ids:
                span = old_files[i]
                if span not in index:
                    index[span] = len(files)
                    files.append(span)
                new_ids.add(index[span])
            tests[key] = sorted(new_ids)
        head = previous["commit"] if previous["commit"] != head else head
    json.dump({"commit": head, "spans": files, "tests": tests}, open(args.map, "w"))
    print(f"tia record: {len(tests)} tests, {len(files)} function spans -> {args.map} @ {head[:12]}")


# --- select ---------------------------------------------------------------


def crate_of(path):
    parts = path.split("/")
    if parts[0] in ("crates", "third_party") and len(parts) > 1:
        return parts[1]
    return None


def changed_old_lines(commit, path):
    """Lines of `path` at `commit` that the working tree changed (a pure
    insertion touches the lines around it)."""
    diff = git("diff", "-U0", commit, "--", path)
    lines = set()
    for m in re.finditer(r"^@@ -(\d+)(?:,(\d+))? \+\d+(?:,\d+)? @@", diff, re.M):
        start, count = int(m.group(1)), int(m.group(2) if m.group(2) is not None else 1)
        if count == 0:
            lines.update((start, start + 1))
        else:
            lines.update(range(start, start + count))
    return lines


def select(args):
    """Prints {"filter": nextest filterset or "all"/"none", "fallback_crates":
    [...]}. A changed line inside a recorded function selects the tests that
    executed it; any other change (a type, a const, a signature, a macro, a
    manifest, a fixture, a new or deleted file) falls back to the crate: the
    caller runs every test of the crates that link it."""
    def answer(filter_, crates=(), note="", replay="all"):
        print(json.dumps({"filter": filter_, "fallback_crates": sorted(crates), "replay": replay}))
        if note:
            sys.stderr.write(note + "\n")

    if not os.path.exists(args.map):
        return answer("all", note="tia select: no map")
    tia = json.load(open(args.map))
    spans = [tuple(span) for span in tia["spans"]]
    by_file = {}
    for i, (path, lo, hi) in enumerate(spans):
        by_file.setdefault(path, []).append((lo, hi, i))
    try:
        changed = git("diff", "--name-only", tia["commit"], "--", ".").splitlines()
    except subprocess.CalledProcessError:
        return answer("all", note="tia select: map commit unknown")
    changed = [p[len("rust/"):] if p.startswith("rust/") else p for p in changed]
    hit, crates = set(), set()
    for path in changed:
        crate = crate_of(path)
        if crate is None:
            if path.startswith(("docs/", "scripts/")) or path.endswith(".md"):
                continue
            return answer("all", note=f"tia select: {path} is outside the crates")
        if not path.endswith(".rs") or path not in by_file or not os.path.exists(os.path.join(ROOT, path)):
            crates.add(crate)
            continue
        for line in changed_old_lines(tia["commit"], path):
            inside = [i for lo, hi, i in by_file[path] if lo <= line <= hi]
            if inside:
                hit.update(inside)
            else:
                crates.add(crate)
                break
    listing = json.load(open(args.list))
    selected = {}
    total = 0
    for binary_id, suite in listing["rust-suites"].items():
        for name in suite["testcases"]:
            total += 1
            ids = tia["tests"].get(f"{binary_id} {name}")
            if ids is None or hit.intersection(ids):
                selected.setdefault(binary_id, []).append(name)
    terms = []
    for binary_id, names in sorted(selected.items()):
        # Most of a binary selected: run it whole (a shorter filterset).
        if 2 * len(names) > len(listing["rust-suites"][binary_id]["testcases"]):
            terms.append(f"binary_id({binary_id})")
        else:
            terms.append(f"(binary_id({binary_id}) & ({' | '.join(f'test(={n})' for n in sorted(names))}))")
    count = sum(len(v) for v in selected.values())
    filter_ = " | ".join(terms) if terms else "none"
    if len(filter_) > 500_000:  # beyond a comfortable argument length
        filter_ = "all"
    # Replay topics: the ones that ran a changed function, and every topic
    # when any change falls back to a crate (the replay drives them all).
    replay = "all"
    if not crates:
        recorded = {key[len(REPLAY):]: ids for key, ids in tia["tests"].items() if key.startswith(REPLAY)}
        if recorded:
            topics = [t for t, ids in recorded.items() if hit.intersection(ids)]
            replay = topics if topics else "none"
    answer(filter_, crates, replay=replay, note=
           f"tia select: {count} of {total} tests by {len(hit)} changed functions; "
           f"{len(crates)} crates fall back; replay {replay if isinstance(replay, str) else len(replay)} "
           f"since {tia['commit'][:12]}")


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
    args = parser.parse_args()
    {"record": record, "select": select}[args.cmd](args)


if __name__ == "__main__":
    main()
