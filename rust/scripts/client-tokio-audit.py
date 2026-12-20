#!/usr/bin/env python3
"""Client tokio audit: the vendored TiKV client awaits nothing that needs a
current tokio runtime, outside the places that say so.

An embedder's goroutine polls the client's futures in place, in no tokio
runtime (`tidb-kv` no longer enters one around them). So the client's
non-test code must not call, directly:

  tokio::time::sleep / sleep_until / timeout / timeout_at   -> crate::go::transport::*
  tokio::spawn / tokio::task::spawn                         -> crate::go::spawn

(the shims use the goroutine timers and the client's task runtime), nor
import those names from `tokio::time`. A direct call compiles and passes
every test that runs under tokio, then panics with "there is no reactor
running" the first time a goroutine reaches it, usually on a slow path.

What genuinely needs tokio's reactor or ambient spawner (intervals,
`JoinSet`, sockets, `reqwest`, `spawn_blocking`, `Handle::current`) must run
inside a tokio task or under `crate::go::in_task_runtime`; each such use is
listed in ALLOWED below with the reason, by file and count.

Usage: client-tokio-audit.py [--list] [--check]
"""
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SRC = os.path.join(ROOT, "third_party", "tikv-client-rs", "src")

# The shim itself falls back to tokio for the standalone client.
SHIM = {"go.rs", os.path.join("go", "transport.rs"), os.path.join("go", "timer.rs"), os.path.join("go", "grpc_stream.rs")}

BANNED = re.compile(
    r"tokio::time::(?:sleep|sleep_until|timeout|timeout_at)\b|tokio::(?:task::)?spawn\b"
)
BANNED_IMPORT = re.compile(r"use tokio::time::(?:\{[^}]*\b(?:sleep|sleep_until|timeout|timeout_at)\b[^}]*\}|(?:sleep|sleep_until|timeout|timeout_at)\s*;)")
AMBIENT = re.compile(
    r"tokio::time::interval(?:_at)?\b|JoinSet::new\(\)|tokio::task::spawn_blocking\b|\.spawn_blocking\(|Handle::current\(\)|tokio::net::|reqwest::Client\b"
)

# file -> (count, why it is safe)
ALLOWED = {
    "region_cache.rs": (4, "interval loops inside tasks started with crate::go::spawn"),
    os.path.join("pd", "retry.rs"): (3, "PD loops: tokio tasks, or PD home jobs polled in the runtime"),
    os.path.join("pd", "router_service_discovery.rs"): (2, "PD discovery loops"),
    os.path.join("pd", "resource_manager_discovery.rs"): (1, "PD discovery loop"),
    os.path.join("pd", "tso_service_discovery.rs"): (1, "PD discovery loop"),
    os.path.join("pd", "tso", "client.rs"): (1, "TSO client loop"),
    os.path.join("pd", "router", "client.rs"): (1, "router client loop"),
    os.path.join("pd", "home.rs"): (1, "captures the runtime the PD home is created in"),
    os.path.join("pd", "resource_group", "controller", "global_controller.rs"): (1, "controller loop started with crate::go::spawn"),
    os.path.join("transaction", "range_task.rs"): (2, "run_on_range runs under in_task_runtime"),
    os.path.join("common", "security.rs"): (2, "standalone fallback when no embedder transport is installed"),
    os.path.join("pd", "http", "client.rs"): (6, "reqwest: do_request sends under in_task_runtime"),
    os.path.join("util", "dns.rs"): (1, "connect runs under in_task_runtime"),
}


def non_test_body(text):
    match = re.search(r"#\[cfg\(test\)\]\s*(?:pub(?:\(crate\))? )?mod ", text)
    return text[: match.start()] if match else text


def scan():
    banned, ambient = [], {}
    for directory, _, files in os.walk(SRC):
        rel_dir = os.path.relpath(directory, SRC)
        if rel_dir.split(os.sep)[0] in ("generated", "mock") or "tests" in rel_dir.split(os.sep):
            continue
        for name in sorted(files):
            rel = os.path.normpath(os.path.join(rel_dir, name))
            if (not name.endswith(".rs") or name.endswith(("_tests.rs", "_test.rs"))
                    or name in ("mock.rs", "mockserver.rs", "test_support.rs", "testutil.rs") or name.startswith("test")):
                continue
            body = non_test_body(open(os.path.join(directory, name), errors="replace").read())
            for number, line in enumerate(body.split("\n"), 1):
                code = line.split("//")[0]
                if rel not in SHIM and (BANNED.search(code) or BANNED_IMPORT.search(code)):
                    banned.append(f"{rel}:{number}: {line.strip()[:110]}")
                if rel not in SHIM and AMBIENT.search(code) and not code.strip().startswith("use "):
                    ambient.setdefault(rel, []).append(f"{rel}:{number}: {line.strip()[:110]}")
    return banned, ambient


def main():
    banned, ambient = scan()
    failures = list(banned)
    for rel, sites in sorted(ambient.items()):
        allowed = ALLOWED.get(rel, (0, ""))[0]
        if len(sites) > allowed:
            failures.append(f"{rel}: {len(sites)} uses that need a tokio runtime, {allowed} allowed:")
            failures.extend("    " + site for site in sites)
    if "--list" in sys.argv:
        for rel, sites in sorted(ambient.items()):
            print(f"{rel}: {len(sites)} (allowed {ALLOWED.get(rel, (0, ''))[0]}: {ALLOWED.get(rel, (0, 'NOT LISTED'))[1]})")
            for site in sites:
                print("    " + site)
    if failures:
        print("client-tokio-audit: the client would need a current tokio runtime at:", file=sys.stderr)
        for failure in failures:
            print("  " + failure, file=sys.stderr)
        return 1 if "--check" in sys.argv else 0
    print(f"client-tokio-audit: ok ({sum(len(s) for s in ambient.values())} listed runtime uses)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
