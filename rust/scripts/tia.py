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
    # Only the build takes the workspace's one-cargo-at-a-time lock
    # (TIA_CARGO_WRAPPER, e.g. tidb-wt/scripts/cargo-serial.sh): a gate can
    # run between batches while the record runs its tests.
    wrapper = [os.environ["TIA_CARGO_WRAPPER"]] if os.environ.get("TIA_CARGO_WRAPPER") else []
    args = wrapper + ["cargo", "test", "-j12", "--profile", PROFILE, "--no-run", "--message-format", "json"]
    args += [a for p in packages for a in ("-p", p)] if packages else ["--workspace"]
    out = subprocess.run(args, cwd=ROOT, env=env, capture_output=True, text=True)
    if out.returncode != 0:
        sys.stderr.write(out.stderr[-4000:])
        sys.exit("tia record: instrumented build failed")
    metadata = json.loads(run("cargo", "metadata", "--format-version", "1", "--no-deps", "--offline", cwd=ROOT))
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
    out = os.path.join(scratch, f"export-{abs(hash(executable))}.json")
    with open(out, "w") as sink:
        # Workspace files are relative in the mapping; dependencies and std
        # are absolute and never selected on.
        subprocess.run([os.path.join(LLVM, "llvm-cov"), "export", "-format=text", "-skip-expansions",
                        "-ignore-filename-regex=^/", f"-instr-profile={profdata}", executable],
                       cwd=ROOT, stdout=sink, stderr=subprocess.DEVNULL)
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
    # A map of this same commit resumes: its binaries are not recorded again.
    tia = {"commit": head, "spans": [], "tests": {}, "binaries": []}
    if os.path.exists(args.map):
        previous = json.load(open(args.map))
        # Same sources as the map's commit (only scripts or docs moved).
        same = previous.get("commit") == head or subprocess.run(
            ["git", "diff", "--quiet", previous.get("commit", "HEAD"), head, "--",
             "crates", "third_party", "Cargo.toml", "Cargo.lock"], cwd=ROOT).returncode == 0
        if same or args.packages:
            tia = previous
            tia.setdefault("binaries", [])
    spans_list = [tuple(span) for span in tia["spans"]]
    index = {span: i for i, span in enumerate(spans_list)}
    done = set(tia["binaries"])

    def intern(span):
        if span not in index:
            index[span] = len(spans_list)
            spans_list.append(span)
        return index[span]

    def save():
        tia["spans"] = spans_list
        tia["binaries"] = sorted(done)
        tmp = args.map + ".tmp"
        json.dump(tia, open(tmp, "w"))
        os.replace(tmp, args.map)

    for batch in batches:
        binaries = [b for b in build(batch) if b[0] not in done or args.packages]
        if not binaries:
            continue
        with tempfile.TemporaryDirectory(prefix="tia-") as scratch, \
                concurrent.futures.ThreadPoolExecutor(max_workers=args.jobs) as tests_pool, \
                concurrent.futures.ThreadPoolExecutor(max_workers=4) as export_pool:
            pending = {}
            for binary_id, executable, cwd in binaries:
                names = list_tests(executable, cwd)
                futures = [(n, tests_pool.submit(executed_functions, executable, n, cwd, scratch)) for n in names]
                if binary_id == "tidb-server":
                    # The corpus replay's topics, each as the gate runs it.
                    futures += [(REPLAY + t, tests_pool.submit(topic_functions, executable, t, cwd, scratch))
                                for t in enrolled_topics()]
                pending[binary_id] = (executable, futures)

            def finish(binary_id, executable, futures):
                per_test, keep = {}, None
                for name, future in futures:
                    funcs, sparse = future.result() if not name.startswith(REPLAY) else (future.result(), None)
                    per_test[name] = funcs
                    if sparse:
                        if keep is None:
                            keep = sparse
                        else:
                            os.remove(sparse)
                spans = function_spans(executable, keep, scratch) if keep else {}
                if keep:
                    os.remove(keep)
                return binary_id, per_test, spans

            exports = [export_pool.submit(finish, b, e, f) for b, (e, f) in pending.items()]
            for future in concurrent.futures.as_completed(exports):
                binary_id, per_test, spans = future.result()
                for name, funcs in per_test.items():
                    ids = {intern(tuple(span)) for func in funcs for span in spans.get(func, ())}
                    key = name if name.startswith(REPLAY) else f"{binary_id} {name}"
                    tia["tests"][key] = sorted(ids)
                done.add(binary_id)
                print(f"tia record: {binary_id}: {len(per_test)} tests", flush=True)
        # This batch's instrumented test executables are no other build's.
        for _, executable, _ in binaries:
            if os.path.exists(executable):
                os.remove(executable)
        save()
    save()
    print(f"tia record: {len(tia['tests'])} tests, {len(spans_list)} function spans -> {args.map} @ {tia['commit'][:12]}")


# --- select ---------------------------------------------------------------


def crate_of(path):
    parts = path.split("/")
    if parts[0] in ("crates", "third_party", "difftests") and len(parts) > 1:
        return parts[1]
    return None


def test_only_scope(path):
    """For a file only tests compile, the tests it can affect, as
    ("lib", crate, module prefix) for an in-crate test module,
    ("file", crate, stem) for an integration test file, or ("tests", crate)
    for a shared integration-test helper; None for any other file.

    A change there reaches no other crate, so it never falls back to the
    crate's dependents."""
    parts = path.split("/")
    if len(parts) < 4 or parts[0] not in ("crates", "third_party", "difftests"):
        return None
    crate, rest = parts[1], parts[2:]
    if rest[0] == "tests":
        if len(rest) == 2:
            return ("file", crate, rest[1][:-3])
        return ("tests", crate)
    if rest[0] != "src":
        return None
    mods = rest[1:]
    mods[-1] = mods[-1][:-3]
    if mods[-1] == "mod":
        mods.pop()
    if not mods or mods == ["lib"]:
        return None
    if not any(m == "tests" or m.startswith("tests_") or m.endswith("_tests") for m in mods):
        return None
    return ("lib", crate, "::".join(mods))


def hunk_lines(diff, side):
    """Lines a `git diff -U0` touches on `side` ("old" or "new"); a pure
    insertion or deletion touches the lines around it."""
    lines = set()
    for m in re.finditer(r"^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@", diff, re.M):
        start, count = (m.group(1), m.group(2)) if side == "old" else (m.group(3), m.group(4))
        start, count = int(start), int(count if count is not None else 1)
        if count == 0:
            lines.update((start, start + 1))
        else:
            lines.update(range(start, start + count))
    return lines


def changed_map_lines(map_commit, base, path):
    """The lines of `path` changed since `base` (the last verified commit),
    numbered as at the map's commit; None where a changed line has no
    counterpart there (code written after the map was recorded)."""
    since = base or map_commit
    lines = hunk_lines(git("diff", "-U0", since, "--", path), "old")
    if since == map_commit:
        return lines
    # Carry `since`'s line numbers back to the map commit's.
    hunks = []
    for m in re.finditer(r"^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@", git("diff", "-U0", map_commit, since, "--", path), re.M):
        old, old_n = int(m.group(1)), int(m.group(2) if m.group(2) is not None else 1)
        new, new_n = int(m.group(3)), int(m.group(4) if m.group(4) is not None else 1)
        hunks.append((old, old_n, new, new_n))
    mapped = set()
    for line in lines:
        delta = 0
        for old, old_n, new, new_n in hunks:
            if new_n and new <= line < new + new_n:
                return None
            if (new_n and new + new_n <= line) or (not new_n and new < line):
                delta += old_n - new_n
        mapped.add(line + delta)
    return mapped


def select(args):
    """Prints {"filter": nextest filterset or "all"/"none", "fallback_crates":
    [...]}. A changed line inside a recorded function selects the tests that
    executed it; any other change (a type, a const, a signature, a macro, a
    manifest, a fixture, a new or deleted file) falls back to the crate: the
    caller runs every test of the crates that link it."""
    def answer(filter_, crates=(), note="", replay="all", packages=None):
        out = {"filter": filter_, "fallback_crates": sorted(crates), "replay": replay}
        if args.packages_only:
            out = {"packages": "all" if packages is None else sorted(packages),
                   "fallback_crates": sorted(crates), "replay": replay}
        print(json.dumps(out))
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
        # What changed since the last verified commit; the map's own commit
        # only renumbers lines (changed_map_lines).
        changed = set(git("diff", "--name-only", args.base or tia["commit"], "--", ".").splitlines())
    except subprocess.CalledProcessError:
        return answer("all", note="tia select: map commit unknown")
    changed = [p[len("rust/"):] if p.startswith("rust/") else p for p in changed]
    hit, crates, scopes = set(), set(), set()
    for path in changed:
        crate = crate_of(path)
        if crate is None:
            # Docs, scripts and the test runner's scheduling (priorities,
            # timeouts) change no test's outcome; a full gate every tenth
            # run still covers them.
            if path.startswith(("docs/", "scripts/")) or path.endswith(".md") or path == ".config/nextest.toml":
                continue
            return answer("all", note=f"tia select: {path} is outside the crates")
        scope = test_only_scope(path) if path.endswith(".rs") else None
        # Where a change cannot be pinned to recorded functions: a test-only
        # file's tests, else the crate and its dependents.
        unpinned = (lambda: scopes.add(scope)) if scope else (lambda: crates.add(crate))
        if not path.endswith(".rs") or path not in by_file or not os.path.exists(os.path.join(ROOT, path)):
            unpinned()
            continue
        lines = changed_map_lines(tia["commit"], args.base, path)
        if lines is None:
            unpinned()
            continue
        for line in lines:
            inside = [i for lo, hi, i in by_file[path] if lo <= line <= hi]
            if inside:
                hit.update(inside)
            else:
                unpinned()
                break
    def replay_topics():
        # Replay topics: the ones that ran a changed function, and every
        # topic when any change falls back to a crate (the replay drives
        # them all).
        if crates:
            return "all"
        recorded = {key[len(REPLAY):]: ids for key, ids in tia["tests"].items() if key.startswith(REPLAY)}
        if not recorded:
            return "all"
        topics = [t for t, ids in recorded.items() if hit.intersection(ids)]
        return topics if topics else "none"

    if args.packages_only:
        # The packages whose test binaries hold the selected tests, before
        # any test binary is built: recorded tests that ran a changed
        # function, plus the crates of test-only files and of fallbacks (the
        # caller adds the fallbacks' dependents).
        packages = {key.split(" ")[0].split("::")[0] for key, ids in tia["tests"].items()
                    if not key.startswith(REPLAY) and hit.intersection(ids)}
        packages |= {scope[1] for scope in scopes}
        return answer("", crates, replay=replay_topics(), packages=packages,
                      note=f"tia select: {len(hit)} changed functions in {len(packages)} packages; "
                           f"{len(crates)} crates fall back since {tia['commit'][:12]}")
    listing = json.load(open(args.list))
    selected = {}
    total = 0
    def in_scope(binary_id, suite, name):
        package = suite.get("package-name") or binary_id.split("::")[0]
        for scope in scopes:
            if scope[1] != package and scope[1] != package.replace("_", "-"):
                continue
            kind = suite.get("kind")
            if scope[0] == "lib" and kind == "lib" and name.startswith(scope[2] + "::"):
                return True
            if scope[0] == "tests" and kind == "test":
                return True
            if scope[0] == "file" and kind == "test" and (
                binary_id == f"{package}::{scope[2]}" or name.startswith(scope[2] + "::")
            ):
                return True
        return False

    for binary_id, suite in listing["rust-suites"].items():
        for name in suite["testcases"]:
            total += 1
            if scopes and in_scope(binary_id, suite, name):
                selected.setdefault(binary_id, []).append(name)
                continue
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
    sel.add_argument("--list", help="nextest list JSON (required unless --packages-only)")
    sel.add_argument("--map", default=DEFAULT_MAP)
    sel.add_argument("--base", help="the commit the change is verified against (the gate's merge base)")
    sel.add_argument("--packages-only", action="store_true",
                     help="print the packages whose tests are selected, from the map alone (no --list)")
    args = parser.parse_args()
    {"record": record, "select": select}[args.cmd](args)


if __name__ == "__main__":
    main()
