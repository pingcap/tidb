#!/bin/zsh
# Usage: pre-gate.sh GO_MASTER_TREE [--sources]
#
# The checks of the gate that fail most and cost least, on the working tree:
# the ratchets, the parser's suites, the parser compared with Go master's, and
# this branch's new session, DDL and model tests under the NextGen kernel.
# --sources leaves out the suites, for a gate that runs them itself.
# Every check runs, side by side where it takes no build; the exit status is
# the number that failed.
master=${1:?usage: pre-gate.sh GO_MASTER_TREE [--sources]}
sources=$2
master=${master:A}
cd ${0:A:h}/.. || exit 2
base=$(git merge-base HEAD origin/hparser-integration) || exit 2
# Go master builds with the Go its go.mod names, whichever the machine has.
export GOTOOLCHAIN=go$(awk '$1 == "go" {print $2}' $master/go.mod)
failed=0
check() {
  local name=$1; shift
  if "$@" < /dev/null; then echo "ok      $name"; else echo "FAILED  $name"; failed=$((failed + 1)); fi
}
out=$(mktemp -d) || exit 2
trap 'rm -rf "${out:?}"' EXIT
started=()
start() {
  started+=($1)
  { "${@:2}"; echo $? > $out/$1.exit; } < /dev/null > $out/$1 2>&1 &
}
finish() {
  local name
  wait
  for name in $started; do
    cat $out/$name
    check $name [ "$(cat $out/$name.exit)" = 0 ]
  done
}

start unused-deps python3 -I scripts/unused-deps.py
start dev-unify python3 -I scripts/dev-unify.py --check
start go-port-census python3 scripts/go-port-census.py --check
start client-tokio-audit python3 scripts/client-tokio-audit.py --check
start go-failpoint-audit python3 scripts/go-failpoint-audit.py --check
start go-vardef-audit python3 -I scripts/go-vardef-audit.py $master --check
start go-sysvar-use-audit python3 -I scripts/go-sysvar-use-audit.py $master
start go-const-audit python3 -I scripts/go-const-audit.py $master
start go-sizeof-audit python3 -I scripts/go-sizeof-audit.py $master
start go-blocking-audit python3 -I scripts/go-blocking-audit.py --check
start go-lock-audit env -C crates python3 ../scripts/go-lock-audit.py --check
start go-shape-audit python3 -I scripts/go-shape-audit.py $master
start go-size-audit python3 -I scripts/go-size-audit.py $master
start go-size-audit-test python3 -I scripts/tests/test_go_size_audit.py
start generate-errno python3 -I scripts/generate-errno.py $master --check
start go-copy-audit python3 -I scripts/go-copy-audit.py $master
start go-copy-audit-test python3 -I scripts/tests/test_go_copy_audit.py
start go-metric-audit python3 -I scripts/go-metric-audit.py $master --check
start go-log-audit python3 -I scripts/go-log-audit.py $master
start go-unported-audit python3 -I scripts/go-unported-audit.py $master
start go-metric-audit-test python3 -I scripts/tests/test_go_metric_audit.py
start tia-test python3 -I scripts/tests/test_tia.py

# The server as it is shipped: the test builds turn the test features on.
start product-build env CARGO_INCREMENTAL=1 CARGO_PROFILE_DEV_DEBUG=0 cargo check --quiet --locked -p tidb-server --bin tidb-server

if [ -n "$(git diff --name-only $base -- crates/tidb-{lexer,parser,ast,hint}; git ls-files -o --exclude-standard -- crates/tidb-{lexer,parser,ast,hint})" ]; then
  start parser-comparison python3 -I difftests/compare-parsers.py $master
fi
finish
[ -z "$sources" ] || exit $failed

test=(env CARGO_INCREMENTAL=1 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
  cargo nextest run --cargo-profile gate --no-fail-fast)
check parser-tests $test -p difftest -p tidb-parser

# Tests this branch added: `fn name()` lines and `go_answers!` entries.
kernel=(crates/tidb-session crates/tidb-ddl crates/tidb-model)
added=($(git diff $base -- $kernel | sed -nE 's/^\+ *(async )?fn ([a-z0-9_]+)\(\) .*/\2/p; s/^\+ *"[a-z0-9_]+\.txt": ([a-z0-9_]+),$/\1/p' | sort -u))
if [ ${#added} -gt 0 ]; then
  filter="test(/::(${(j:|:)added})\$/)"
  if grep -q '^test-kernel' crates/tidb-config-kerneltype/Cargo.toml; then
    check nextgen-tests env TIDB_TEST_KERNEL=nextgen $test --no-tests=pass --package=${^kernel:t} -E $filter
  else
    check nextgen-tests $test --no-tests=pass --package=${^kernel:t} --features tidb-config-kerneltype/nextgen -E $filter
  fi
fi
exit $failed
