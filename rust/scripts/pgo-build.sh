#!/usr/bin/env bash
# Profile-guided release build of tidb-server (fat LTO, as the release profile).
#
#   scripts/pgo-build.sh gen   [TARGET_DIR]   instrumented build; its server writes
#                                             profiles to $PGO_RAW_DIR (default /tmp/pgo-raw)
#   scripts/pgo-build.sh merge [PROFDATA]     merge $PGO_RAW_DIR/*.profraw into PROFDATA
#   scripts/pgo-build.sh use   PROFDATA [TARGET_DIR]   optimized build with the profile
#
# Train between `gen` and `merge`: start the instrumented server with
# LLVM_PROFILE_FILE=$PGO_RAW_DIR/tidb-%p-%m.profraw and run the workload it should be
# fast at (the testbed used sysbench oltp_point_select, oltp_write_only, oltp_read_only
# and oltp_read_write, 25 s each at 128 threads), then stop it cleanly so the profiles
# are written. A profile from an older tree still applies to a newer one: functions
# whose code changed lose their profile (rustc warns), the rest keep it.
#
# Measured on the testbed (16-vCPU pod, sysbench at 256 threads, same source), TPS
# without -> with the profile: point select 138.6k -> 182.9k, write_only 9,594 ->
# 14,227, read_only 4,699 -> 6,941, read_write 2,983 -> 4,660.
set -euo pipefail
cd "$(dirname "$0")/.."
RAW=${PGO_RAW_DIR:-/tmp/pgo-raw}
toolchain=$(rustup show active-toolchain | cut -d' ' -f1)
host=$(rustc -vV | sed -n 's/^host: //p')
profdata_tool() {
  rustup component add llvm-tools-preview >/dev/null 2>&1 || true
  echo "$(rustc --print sysroot)/lib/rustlib/$host/bin/llvm-profdata"
}
build() { # TARGET_DIR FLAG
  # The flag joins .cargo/config.toml's rustflags (frame pointers, which the CPU
  # profiler walks, and the parallel frontend) as one more `cfg(all())` table, which
  # cargo merges with them; a RUSTFLAGS variable would replace them all instead.
  [ -z "${RUSTFLAGS:-}" ] || { echo "unset RUSTFLAGS: it replaces the configured rustflags" >&2; exit 2; }
  CARGO_PROFILE_RELEASE_DEBUG=line-tables-only cargo build --release --locked \
    --config "target.'cfg(all())'.rustflags = [\"$2\"]" \
    --target-dir "$1" -p tidb-server --bin tidb-server
  echo "built $1/release/tidb-server ($toolchain)"
}
case "${1:-}" in
gen)
  rm -rf "$RAW"; mkdir -p "$RAW"
  build "${2:-target/pgo-gen}" "-Cprofile-generate=$RAW";;
merge)
  out=${2:-target/pgo.profdata}
  "$(profdata_tool)" merge -o "$out" "$RAW"/*.profraw
  ls -l "$out";;
use)
  [ -f "${2:-}" ] || { echo "usage: $0 use PROFDATA [TARGET_DIR]" >&2; exit 2; }
  build "${3:-target/pgo-use}" "-Cprofile-use=$(cd "$(dirname "$2")" && pwd)/$(basename "$2")";;
*)
  sed -n '2,20p' "$0" >&2; exit 2;;
esac
