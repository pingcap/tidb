<<<<<<< HEAD
#!/usr/bin/env bash
#
# Run the BR/Lightning cases currently verified on tidbx-ultra playground.
# CI should parallelize this script externally by suite and group. A single
# invocation intentionally runs its selected cases serially.

set -euo pipefail

CUR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
REPO=$(cd "$CUR/../../.." && pwd)

CASE_FILE="$CUR/supported_cases.tsv"
SUITE="all"
GROUP="G0"
GROUP_COUNT=""
RUN_ROOT="${TIDBX_ULTRA_TEST_ROOT:-/tmp/tidbx_ultra_br_lightning_ci}"
PACKAGE_DIR="${PACKAGE_DIR:-/home/cs/code/package}"
PLAYGROUND_BINPATH="${PLAYGROUND_BINPATH:-${PLAYGROUND_BIN:-${PLAYGROUND_BINARY_PATH:-}}}"
DB_BINPATH="${DB_BINPATH:-${TIDBX_SERVER_BINPATH:-${TIDBX_SERVER_BIN:-}}}"
TIKV_WORKER_BINPATH="${TIKV_WORKER_BINPATH:-${TIKV_WORKER_BIN:-}}"
PD_CTL_BINPATH="${PD_CTL_BINPATH:-${PD_CTL_BIN:-}}"
PLAYGROUND_VERSION="${PLAYGROUND_VERSION:-v9.0.1}"
CASE_TIMEOUT_SECONDS="${CASE_TIMEOUT_SECONDS:-900}"
PORT_OFFSET_BASE="${PORT_OFFSET_BASE:-10000}"
PORT_OFFSET_STEP="${PORT_OFFSET_STEP:-1000}"
LIST_GROUPS=0
DRY_RUN=0
KEEP_WORKDIR="${KEEP_WORKDIR:-0}"
RUN_ID="${RUN_ID:-$(date +%Y%m%d_%H%M%S)}"
EXPLICIT_CASES=()

configure_tiup_env() {
  : "${TIUP_MIRRORS:=https://mirrors.pingkai.cn}"
  if [[ -z "${TIUP_HOME:-}" ]]; then
    TIUP_HOME="$RUN_ROOT/.tiup"
  fi
  export TIUP_HOME TIUP_MIRRORS
}

usage() {
  cat <<'EOF'
Usage:
  br/tests/tidbx-ultra/run_group.sh [options]

Options:
  --suite br|lightning|all       Suite to run. Default: all.
  --group G0                     Group to run. Default: G0.
  --groups N                     Total group count. Defaults: br=4, lightning=8, all=12.
  --case suite:case              Run an explicit supported case. Can be repeated.
  --list-groups                  Print group assignment and exit.
  --dry-run                      Print selected cases and exit.
  --run-root DIR                 Work/log/result root. Default: /tmp/tidbx_ultra_br_lightning_ci.
  --package-dir DIR              Local fallback dir containing playground/tidbx-server/tikv-worker.
  --playground-binpath FILE      playground binary path. Env: PLAYGROUND_BINPATH.
  --db-binpath FILE              tidbx-server path passed to --db.binpath. Env: DB_BINPATH.
  --tikv-worker-binpath FILE     tikv-worker path passed to --tikv.worker.binpath.
  --pd-ctl-binpath FILE          Optional pd-ctl binary path. Env: PD_CTL_BINPATH.
  --playground-version VERSION   Playground version argument. Default: v9.0.1.
  --timeout SECONDS              Per-case timeout. Default: 900.
  -h, --help                     Print this help.

CI parallelization example:
  ./br/tests/tidbx-ultra/run_group.sh --suite br --groups 4 --group G0
  ./br/tests/tidbx-ultra/run_group.sh --suite lightning --groups 8 --group G0
EOF
}

die() {
  echo "error: $*" >&2
  exit 2
}

sanitize_case_name() {
  printf '%s' "$1" | tr -c 'A-Za-z0-9_.-' '_'
}

parse_group_index() {
  local group="$1"
  [[ "$group" =~ ^G([0-9]+)$ ]] || die "invalid group: $group"
  echo $((10#${BASH_REMATCH[1]}))
}

default_group_count() {
  case "$SUITE" in
    br) echo 4 ;;
    lightning) echo 8 ;;
    all) echo 12 ;;
    *) die "invalid suite: $SUITE" ;;
  esac
}

resolve_binary_paths() {
  [[ -n "$PLAYGROUND_BINPATH" ]] || PLAYGROUND_BINPATH="$PACKAGE_DIR/playground"
  [[ -n "$DB_BINPATH" ]] || DB_BINPATH="$PACKAGE_DIR/tidbx-server"
  [[ -n "$TIKV_WORKER_BINPATH" ]] || TIKV_WORKER_BINPATH="$PACKAGE_DIR/tikv-worker"
}

build_case_path_prefix() {
  local case_repo="$1"
  local tests_root="$2"
  local prefix="$CUR/wrapper:$case_repo/bin:$tests_root:$REPO/tests/_utils"
  local candidate dir

  for candidate in "$PLAYGROUND_BINPATH" "$DB_BINPATH" "$TIKV_WORKER_BINPATH" "${PD_CTL_BINPATH:-}" "$PACKAGE_DIR/.package-dir-marker"; do
    [[ -n "$candidate" ]] || continue
    dir="$(dirname "$candidate")"
    [[ -d "$dir" ]] || continue
    case ":$prefix:" in
      *":$dir:"*) ;;
      *) prefix="$prefix:$dir" ;;
    esac
  done

  printf '%s\n' "$prefix"
}

load_supported_cases() {
  local line_suite line_case
  SELECTABLE_CASES=()
  while IFS=$'\t' read -r line_suite line_case; do
    [[ -z "${line_suite:-}" || "$line_suite" == \#* ]] && continue
    [[ "$line_suite" == "suite" ]] && continue
    [[ -n "${line_case:-}" ]] || continue
    if [[ "$SUITE" == "all" || "$SUITE" == "$line_suite" ]]; then
      SELECTABLE_CASES+=("$line_suite"$'\t'"$line_case")
    fi
  done < "$CASE_FILE"
}

case_is_supported() {
  local suite="$1"
  local case_name="$2"
  local line_suite line_case
  while IFS=$'\t' read -r line_suite line_case; do
    [[ -z "${line_suite:-}" || "$line_suite" == \#* ]] && continue
    if [[ "$line_suite" == "$suite" && "$line_case" == "$case_name" ]]; then
      return 0
    fi
  done < "$CASE_FILE"
  return 1
}

select_group_cases() {
  SELECTED_CASES=()
  if ((${#EXPLICIT_CASES[@]} > 0)); then
    SELECTED_CASES=("${EXPLICIT_CASES[@]}")
    return
  fi

  load_supported_cases
  [[ -n "$GROUP_COUNT" ]] || GROUP_COUNT="$(default_group_count)"
  [[ "$GROUP_COUNT" =~ ^[0-9]+$ && "$GROUP_COUNT" -gt 0 ]] || die "invalid --groups: $GROUP_COUNT"

  local group_index total split_length remainder start length i
  group_index="$(parse_group_index "$GROUP")"
  ((group_index < GROUP_COUNT)) || die "$GROUP out of range for --groups $GROUP_COUNT"

  total="${#SELECTABLE_CASES[@]}"
  split_length=$((total / GROUP_COUNT))
  remainder=$((total % GROUP_COUNT))
  start=$((group_index * split_length))
  if ((group_index < remainder)); then
    start=$((start + group_index))
    length=$((split_length + 1))
  else
    start=$((start + remainder))
    length=$split_length
  fi

  for ((i = start; i < start + length && i < total; i++)); do
    SELECTED_CASES+=("${SELECTABLE_CASES[i]}")
  done
}

print_groups() {
  load_supported_cases
  [[ -n "$GROUP_COUNT" ]] || GROUP_COUNT="$(default_group_count)"
  local total split_length remainder i start length j
  total="${#SELECTABLE_CASES[@]}"
  split_length=$((total / GROUP_COUNT))
  remainder=$((total % GROUP_COUNT))
  echo "suite=$SUITE groups=$GROUP_COUNT total=$total"
  for ((i = 0; i < GROUP_COUNT; i++)); do
    start=$((i * split_length))
    if ((i < remainder)); then
      start=$((start + i))
      length=$((split_length + 1))
    else
      start=$((start + remainder))
      length=$split_length
    fi
    printf 'G%d count=%d' "$i" "$length"
    for ((j = start; j < start + length && j < total; j++)); do
      printf ' %s:%s' "${SELECTABLE_CASES[j]%%$'\t'*}" "${SELECTABLE_CASES[j]#*$'\t'}"
    done
    printf '\n'
  done
}

write_tls_stripping_bin_wrapper() {
  local wrapper_path="$1"
  cat > "$wrapper_path" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail

name="$(basename "$0")"
args=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --ca|--cert|--key|-ca|-cert|-key)
      shift 2
      ;;
    --ca=*|--cert=*|--key=*|-ca=*|-cert=*|-key=*)
      shift
      ;;
    *)
      args+=("${1//https:\/\//http://}")
      shift
      ;;
  esac
done

exec "${ORIGINAL_REPO:?}/bin/$name" "${args[@]}"
EOF
  chmod +x "$wrapper_path"
}

prepare_case_repo() {
  local case_repo="$1"
  rm -rf "$case_repo"
  mkdir -p "$case_repo/bin"

  local path base bin_file
  for path in "$REPO"/* "$REPO"/.[!.]*; do
    base="$(basename "$path")"
    case "$base" in
      .git|bin) continue ;;
    esac
    ln -s "$path" "$case_repo/$base"
  done

  if [[ -d "$REPO/bin" ]]; then
    for bin_file in "$REPO"/bin/*; do
      [[ -e "$bin_file" ]] || continue
      ln -s "$bin_file" "$case_repo/bin/$(basename "$bin_file")"
    done
  fi

  for bin_file in gc brv4.0.8; do
    if [[ -e "$REPO/bin/$bin_file" || "$bin_file" == "brv4.0.8" ]]; then
      rm -f "$case_repo/bin/$bin_file"
      write_tls_stripping_bin_wrapper "$case_repo/bin/$bin_file"
    fi
  done
}

internal_run_one() {
  local suite="$1"
  local case_name="$2"
  local work_dir="${INTERNAL_WORK_DIR:?INTERNAL_WORK_DIR is required}"
  local safe_case script tests_root case_repo start_ts end_ts duration rc

  safe_case="$(sanitize_case_name "$case_name")"
  case "$suite" in
    br) tests_root="$REPO/br/tests" ;;
    lightning) tests_root="$REPO/lightning/tests" ;;
    *) die "invalid suite: $suite" ;;
  esac
  script="$tests_root/$case_name/run.sh"
  [[ -f "$script" ]] || die "case script not found: $script"

  rm -rf "$work_dir"
  mkdir -p "$work_dir" "$RUN_ROOT/cover" "$RUN_ROOT/logs"
  case_repo="$work_dir/repo"
  prepare_case_repo "$case_repo"

  export ORIGINAL_REPO="$REPO"
  export PROBE_ROOT="$RUN_ROOT"
  resolve_binary_paths
  export PACKAGE_DIR PLAYGROUND_VERSION PLAYGROUND_BINPATH DB_BINPATH TIKV_WORKER_BINPATH PD_CTL_BINPATH
  export TEST_NAME="$case_name"
  export TEST_DIR="$work_dir"
  export COV_DIR="$RUN_ROOT/cover"
  export TESTS_ROOT="$tests_root"
  export UTILS_DIR="$CUR/wrapper"
  export TIDB_CONFIG="$tests_root/config/tidb.toml"
  export TIKV_CONFIG="$tests_root/config/tikv.toml"
  export PD_CONFIG="$tests_root/config/pd.toml"
  export PATH="$(build_case_path_prefix "$case_repo" "$tests_root"):$PATH"
  export TIDBX_KEYSPACE_NAME="${TIDBX_KEYSPACE_NAME:-default_ultra}"
  export TIDBX_ULTRA=1
  export PROBE_PORT_OFFSET="${PROBE_PORT_OFFSET:-$PORT_OFFSET_BASE}"

  source "$CUR/wrapper/run_services"
  trap 'stop_services || true' EXIT

  echo "SUITE=$suite"
  echo "CASE=$case_name"
  echo "WORK_DIR=$work_dir"
  echo "CASE_REPO=$case_repo"
  echo "PROBE_PORT_OFFSET=$PROBE_PORT_OFFSET"

  start_ts="$(date +%s)"
  start_services

  run_curl "http://$PD_ADDR/pd/api/v1/version" | grep -o 'v[0-9.]\+' > "$TEST_DIR/cluster_version.txt"
  IFS='.' read -r CLUSTER_VERSION_MAJOR CLUSTER_VERSION_MINOR CLUSTER_VERSION_REVISION < "$TEST_DIR/cluster_version.txt"
  export CLUSTER_VERSION_MAJOR="${CLUSTER_VERSION_MAJOR#v}"
  export CLUSTER_VERSION_MINOR
  export CLUSTER_VERSION_REVISION

  export INTEGRATION_TEST=1
  export PD_ADDR TIDB_IP TIDB_PORT TIDB_ADDR TIDB_STATUS_ADDR TIKV_ADDR
  export BR_LOG_TO_TERM=1
  export ENABLE_ENCRYPTION_CHECK=true

  MASTER_KEY_DIR="$TEST_DIR/master_key"
  mkdir -p "$MASTER_KEY_DIR"
  openssl rand -hex 32 > "$MASTER_KEY_DIR/master.key"
  MASTER_KEY_PATH="local://$MASTER_KEY_DIR/master.key"
  export ENCRYPTION_ARGS="--crypter.method aes128-ctr --crypter.key 0123456789abcdef0123456789abcdef --master-key-crypter-method AES256-CTR --master-key $MASTER_KEY_PATH"

  echo "*===== Running test $script =====*"
  set +e
  cd "$case_repo"
  if [[ "${TIDBX_ULTRA_CASE_XTRACE:-0}" == "1" ]]; then
    bash -x "$script"
  else
    bash "$script"
  fi
  rc=$?
  set -e

  end_ts="$(date +%s)"
  duration=$((end_ts - start_ts))
  echo "CASE_EXIT_CODE=$rc"
  echo "CASE_DURATION_SECONDS=$duration"
  exit "$rc"
}

first_reason_line() {
  local file="$1"
  if [[ ! -f "$file" ]]; then
    printf 'no output captured'
    return
  fi
  local line
  line="$(
    rg -i -m 1 'tidb lightning encountered error|Error:|ERROR|failed|panic:|command not found|No such file or directory|not found|FAIL|timeout|address already in use|bind:' "$file" 2>/dev/null ||
      tail -n 20 "$file" | head -n 1
  )"
  printf '%s' "$line" | tr '\t\r\n' '   ' | sed 's/[[:space:]][[:space:]]*/ /g; s/^ //; s/ $//' | cut -c 1-240
}

append_result() {
  local suite="$1" case_name="$2" status="$3" exit_code="$4" duration="$5" log_path="$6" reason="$7"
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
    "$suite" "$case_name" "$status" "$exit_code" "$duration" "$log_path" "$reason" >> "$RESULT_TSV"
}

case_requires_default_ports() {
  local suite="$1"
  local case_name="$2"
  [[ "$suite" == "lightning" && "$case_name" == "lightning_cmdline_override" ]]
}

run_case() {
  local suite="$1"
  local case_name="$2"
  local safe_case work_dir log_path start_ts end_ts duration raw_rc case_rc status reason group_index port_offset

  safe_case="$(sanitize_case_name "$case_name")"
  group_index="$(parse_group_index "$GROUP")"
  if case_requires_default_ports "$suite" "$case_name"; then
    port_offset=0
  else
    port_offset=$((PORT_OFFSET_BASE + group_index * PORT_OFFSET_STEP))
  fi

  work_dir="$RUN_ROOT/work/$RUN_ID/${suite}_${safe_case}"
  log_path="$RUN_ROOT/logs/$RUN_ID/${suite}_${safe_case}.log"
  mkdir -p "$(dirname "$log_path")"

  echo "RUN suite=$suite case=$case_name port_offset=$port_offset timeout=${CASE_TIMEOUT_SECONDS}s"
  start_ts="$(date +%s)"
  set +e
  if command -v timeout >/dev/null 2>&1; then
    PROBE_PORT_OFFSET="$port_offset" INTERNAL_WORK_DIR="$work_dir" timeout --foreground --kill-after=30s "$CASE_TIMEOUT_SECONDS" \
      "$0" --internal-run-one "$suite" "$case_name" > >(tee "$log_path") 2>&1
  else
    PROBE_PORT_OFFSET="$port_offset" INTERNAL_WORK_DIR="$work_dir" "$0" --internal-run-one "$suite" "$case_name" > >(tee "$log_path") 2>&1
  fi
  raw_rc=$?
  set -e
  end_ts="$(date +%s)"
  duration=$((end_ts - start_ts))

  case_rc="$(awk -F= '/^CASE_EXIT_CODE=/{v=$2} END {print v}' "$log_path" 2>/dev/null || true)"
  if [[ "$case_rc" =~ ^[0-9]+$ ]]; then
    raw_rc="$case_rc"
  fi

  if [[ "$raw_rc" -eq 0 ]]; then
    status="PASS"
    reason="case completed successfully"
  else
    status="FAIL"
    if [[ "$raw_rc" -eq 124 || "$raw_rc" -eq 137 ]]; then
      reason="timed out after ${CASE_TIMEOUT_SECONDS}s"
    else
      reason="$(first_reason_line "$log_path")"
    fi
  fi

  append_result "$suite" "$case_name" "$status" "$raw_rc" "$duration" "$log_path" "$reason"
  echo "DONE suite=$suite case=$case_name status=$status exit=$raw_rc duration=${duration}s log=$log_path"

  if [[ "$status" != "PASS" ]]; then
    return 1
  fi

  if [[ "$KEEP_WORKDIR" != "1" ]]; then
    rm -rf "$work_dir"
  fi
}

write_summary() {
  {
    echo "RUN_ID=$RUN_ID"
    echo "SUITE=$SUITE"
    echo "GROUP=$GROUP"
    echo "GROUP_COUNT=$GROUP_COUNT"
    echo "RESULT_TSV=$RESULT_TSV"
    echo
    echo "Status counts:"
    awk -F'\t' 'NR>1 {count[$3]++} END {for (k in count) print k, count[k]}' "$RESULT_TSV" | sort
    echo
    echo "Suite/status counts:"
    awk -F'\t' 'NR>1 {count[$1 "/" $3]++} END {for (k in count) print k, count[k]}' "$RESULT_TSV" | sort
  } > "$SUMMARY_FILE"
  cat "$SUMMARY_FILE"
}

if [[ "${1:-}" == "--internal-run-one" ]]; then
  shift
  configure_tiup_env
  internal_run_one "$@"
fi

while [[ $# -gt 0 ]]; do
  case "$1" in
    --suite)
      SUITE="$2"
      shift 2
      ;;
    --group)
      GROUP="$2"
      shift 2
      ;;
    --groups)
      GROUP_COUNT="$2"
      shift 2
      ;;
    --case)
      key="$2"
      if [[ "$key" == *:* ]]; then
        case_suite="${key%%:*}"
        case_name="${key#*:}"
      else
        [[ "$SUITE" != "all" ]] || die "--case without suite requires --suite br|lightning"
        case_suite="$SUITE"
        case_name="$key"
      fi
      case_is_supported "$case_suite" "$case_name" || die "unsupported or not-yet-passing case: $case_suite:$case_name"
      EXPLICIT_CASES+=("$case_suite"$'\t'"$case_name")
      shift 2
      ;;
    --list-groups)
      LIST_GROUPS=1
      shift
      ;;
    --dry-run)
      DRY_RUN=1
      shift
      ;;
    --run-root)
      RUN_ROOT="$2"
      shift 2
      ;;
    --package-dir)
      PACKAGE_DIR="$2"
      shift 2
      ;;
    --playground-binpath)
      PLAYGROUND_BINPATH="$2"
      shift 2
      ;;
    --db-binpath)
      DB_BINPATH="$2"
      shift 2
      ;;
    --tikv-worker-binpath)
      TIKV_WORKER_BINPATH="$2"
      shift 2
      ;;
    --pd-ctl-binpath)
      PD_CTL_BINPATH="$2"
      shift 2
      ;;
    --playground-version)
      PLAYGROUND_VERSION="$2"
      shift 2
      ;;
    --timeout)
      CASE_TIMEOUT_SECONDS="$2"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      die "unknown arg: $1"
      ;;
  esac
done

case "$SUITE" in
  br|lightning|all) ;;
  *) die "invalid --suite: $SUITE" ;;
esac

configure_tiup_env

[[ -f "$CASE_FILE" ]] || die "case file not found: $CASE_FILE"

if ((LIST_GROUPS)); then
  print_groups
  exit 0
fi

select_group_cases
[[ -n "$GROUP_COUNT" ]] || GROUP_COUNT="$(default_group_count)"

echo "RUN_ID=$RUN_ID suite=$SUITE group=$GROUP groups=$GROUP_COUNT selected=${#SELECTED_CASES[@]}"
for item in "${SELECTED_CASES[@]}"; do
  echo "SELECTED ${item%%$'\t'*}:${item#*$'\t'}"
done

if ((DRY_RUN)); then
  exit 0
fi

resolve_binary_paths
export PACKAGE_DIR PLAYGROUND_VERSION PLAYGROUND_BINPATH DB_BINPATH TIKV_WORKER_BINPATH PD_CTL_BINPATH

[[ -x "$PLAYGROUND_BINPATH" ]] || die "playground not executable: $PLAYGROUND_BINPATH"
[[ -x "$DB_BINPATH" ]] || die "db binary not executable: $DB_BINPATH"
[[ -x "$TIKV_WORKER_BINPATH" ]] || die "tikv-worker not executable: $TIKV_WORKER_BINPATH"
if [[ -n "$PD_CTL_BINPATH" && ! -x "$PD_CTL_BINPATH" ]]; then
  die "pd-ctl not executable: $PD_CTL_BINPATH"
fi

RESULT_DIR="$RUN_ROOT/results/$RUN_ID"
mkdir -p "$RESULT_DIR" "$RUN_ROOT/logs/$RUN_ID"
RESULT_TSV="$RESULT_DIR/${SUITE}_${GROUP}.tsv"
SUMMARY_FILE="$RESULT_DIR/${SUITE}_${GROUP}.summary"
printf 'suite\tcase\tstatus\texit_code\tduration_seconds\tlog_path\tshort_reason\n' > "$RESULT_TSV"

failed=0
for item in "${SELECTED_CASES[@]}"; do
  case_suite="${item%%$'\t'*}"
  case_name="${item#*$'\t'}"
  if ! run_case "$case_suite" "$case_name"; then
    failed=1
  fi
done

write_summary
exit "$failed"
||||||| 642f201ad6
=======
#!/usr/bin/env bash
#
# Run the BR/Lightning/Dumpling cases currently verified on tidbx-ultra playground.
# CI should parallelize this script externally by suite and group. A single
# invocation intentionally runs its selected cases serially.

set -euo pipefail

CUR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
REPO=$(cd "$CUR/../../.." && pwd)

CASE_FILE="$CUR/supported_cases.tsv"
DUMPLING_CASE_FILE="$CUR/dumpling_supported_cases.tsv"
SUITE="all"
GROUP="G0"
GROUP_COUNT=""
RUN_ROOT="${TIDBX_ULTRA_TEST_ROOT:-/tmp/tidbx_ultra_br_lightning_ci}"
PACKAGE_DIR="${PACKAGE_DIR:-/home/cs/code/package}"
PLAYGROUND_BINPATH="${PLAYGROUND_BINPATH:-${PLAYGROUND_BIN:-${PLAYGROUND_BINARY_PATH:-}}}"
DB_BINPATH="${DB_BINPATH:-${TIDBX_SERVER_BINPATH:-${TIDBX_SERVER_BIN:-}}}"
TIKV_WORKER_BINPATH="${TIKV_WORKER_BINPATH:-${TIKV_WORKER_BIN:-}}"
PD_CTL_BINPATH="${PD_CTL_BINPATH:-${PD_CTL_BIN:-}}"
PLAYGROUND_VERSION="${PLAYGROUND_VERSION:-v9.0.1}"
CASE_TIMEOUT_SECONDS="${CASE_TIMEOUT_SECONDS:-900}"
PORT_OFFSET_BASE="${PORT_OFFSET_BASE:-10000}"
PORT_OFFSET_STEP="${PORT_OFFSET_STEP:-1000}"
LIST_GROUPS=0
DRY_RUN=0
KEEP_WORKDIR="${KEEP_WORKDIR:-0}"
RUN_ID="${RUN_ID:-$(date +%Y%m%d_%H%M%S)}"
EXPLICIT_CASES=()

configure_tiup_env() {
  : "${TIUP_MIRRORS:=https://mirrors.pingkai.cn}"
  if [[ -z "${TIUP_HOME:-}" ]]; then
    TIUP_HOME="$RUN_ROOT/.tiup"
  fi
  export TIUP_HOME TIUP_MIRRORS
}

usage() {
  cat <<'EOF'
Usage:
  br/tests/tidbx-ultra/run_group.sh [options]

Options:
  --suite br|lightning|dumpling|all
                                  Suite to run. Default: all. "all" covers BR/Lightning only.
  --group G0                     Group to run. Default: G0.
  --groups N                     Total group count. Defaults: br=4, lightning=8, dumpling=4, all=12.
  --case suite:case              Run an explicit supported case. Can be repeated.
  --list-groups                  Print group assignment and exit.
  --dry-run                      Print selected cases and exit.
  --run-root DIR                 Work/log/result root. Default: /tmp/tidbx_ultra_br_lightning_ci.
  --package-dir DIR              Local fallback dir containing playground/tidbx-server/tikv-worker.
  --playground-binpath FILE      playground binary path. Env: PLAYGROUND_BINPATH.
  --db-binpath FILE              tidbx-server path passed to --db.binpath. Env: DB_BINPATH.
  --tikv-worker-binpath FILE     tikv-worker path passed to --tikv.worker.binpath.
  --pd-ctl-binpath FILE          Optional pd-ctl binary path. Env: PD_CTL_BINPATH.
  --playground-version VERSION   Playground version argument. Default: v9.0.1.
  --timeout SECONDS              Per-case timeout. Default: 900.
  -h, --help                     Print this help.

CI parallelization example:
  ./br/tests/tidbx-ultra/run_group.sh --suite br --groups 4 --group G0
  ./br/tests/tidbx-ultra/run_group.sh --suite lightning --groups 8 --group G0
  ./br/tests/tidbx-ultra/run_group.sh --suite dumpling --groups 4 --group G0
EOF
}

die() {
  echo "error: $*" >&2
  exit 2
}

sanitize_case_name() {
  printf '%s' "$1" | tr -c 'A-Za-z0-9_.-' '_'
}

parse_group_index() {
  local group="$1"
  [[ "$group" =~ ^G([0-9]+)$ ]] || die "invalid group: $group"
  echo $((10#${BASH_REMATCH[1]}))
}

default_group_count() {
  case "$SUITE" in
    br) echo 4 ;;
    lightning) echo 8 ;;
    dumpling) echo 4 ;;
    all) echo 12 ;;
    *) die "invalid suite: $SUITE" ;;
  esac
}

resolve_binary_paths() {
  [[ -n "$PLAYGROUND_BINPATH" ]] || PLAYGROUND_BINPATH="$PACKAGE_DIR/playground"
  [[ -n "$DB_BINPATH" ]] || DB_BINPATH="$PACKAGE_DIR/tidbx-server"
  [[ -n "$TIKV_WORKER_BINPATH" ]] || TIKV_WORKER_BINPATH="$PACKAGE_DIR/tikv-worker"
}

build_case_path_prefix() {
  local suite="$1"
  local case_repo="$2"
  local tests_root="$3"
  local prefix
  if [[ "$suite" == "dumpling" ]]; then
    prefix="$CUR/wrapper/dumpling:$CUR/wrapper:$case_repo/bin:$tests_root/_utils:$tests_root:$REPO/tests/_utils"
  else
    prefix="$CUR/wrapper:$case_repo/bin:$tests_root:$REPO/tests/_utils"
  fi
  local candidate dir

  for candidate in "$PLAYGROUND_BINPATH" "$DB_BINPATH" "$TIKV_WORKER_BINPATH" "${PD_CTL_BINPATH:-}" "$PACKAGE_DIR/.package-dir-marker"; do
    [[ -n "$candidate" ]] || continue
    dir="$(dirname "$candidate")"
    [[ -d "$dir" ]] || continue
    case ":$prefix:" in
      *":$dir:"*) ;;
      *) prefix="$prefix:$dir" ;;
    esac
  done

  printf '%s\n' "$prefix"
}

load_supported_cases() {
  local line_suite line_case line_group
  SELECTABLE_CASES=()
  local files=("$CASE_FILE")
  if [[ "$SUITE" == "dumpling" ]]; then
    files=("$DUMPLING_CASE_FILE")
  fi
  local file
  for file in "${files[@]}"; do
    while IFS=$'\t' read -r line_suite line_case line_group; do
      [[ -z "${line_suite:-}" || "$line_suite" == \#* ]] && continue
      [[ "$line_suite" == "suite" ]] && continue
      [[ -n "${line_case:-}" ]] || continue
      if [[ "$SUITE" == "all" || "$SUITE" == "$line_suite" ]]; then
        SELECTABLE_CASES+=("$line_suite"$'\t'"$line_case")
      fi
    done < "$file"
  done
}

case_is_supported() {
  local suite="$1"
  local case_name="$2"
  local line_suite line_case line_group
  local file="$CASE_FILE"
  if [[ "$suite" == "dumpling" ]]; then
    file="$DUMPLING_CASE_FILE"
  fi
  while IFS=$'\t' read -r line_suite line_case line_group; do
    [[ -z "${line_suite:-}" || "$line_suite" == \#* ]] && continue
    if [[ "$line_suite" == "$suite" && "$line_case" == "$case_name" ]]; then
      return 0
    fi
  done < "$file"
  return 1
}

select_preassigned_dumpling_group() {
  if [[ "$SUITE" != "dumpling" ]]; then
    return 1
  fi

  [[ -n "$GROUP_COUNT" ]] || GROUP_COUNT="$(default_group_count)"
  if [[ "$GROUP_COUNT" != "4" ]]; then
    return 1
  fi

  local group_index line_suite line_case line_group
  group_index="$(parse_group_index "$GROUP")"
  ((group_index < GROUP_COUNT)) || die "$GROUP out of range for --groups $GROUP_COUNT"

  SELECTED_CASES=()
  while IFS=$'\t' read -r line_suite line_case line_group; do
    [[ -z "${line_suite:-}" || "$line_suite" == \#* ]] && continue
    [[ -n "${line_case:-}" && -n "${line_group:-}" ]] || continue
    if [[ "$line_suite" == "dumpling" && "$line_group" == "$GROUP" ]]; then
      SELECTED_CASES+=("$line_suite"$'\t'"$line_case")
    fi
  done < "$DUMPLING_CASE_FILE"
  return 0
}

select_group_cases() {
  SELECTED_CASES=()
  if ((${#EXPLICIT_CASES[@]} > 0)); then
    SELECTED_CASES=("${EXPLICIT_CASES[@]}")
    return
  fi

  if select_preassigned_dumpling_group; then
    return
  fi

  load_supported_cases
  [[ -n "$GROUP_COUNT" ]] || GROUP_COUNT="$(default_group_count)"
  [[ "$GROUP_COUNT" =~ ^[0-9]+$ && "$GROUP_COUNT" -gt 0 ]] || die "invalid --groups: $GROUP_COUNT"

  local group_index total split_length remainder start length i
  group_index="$(parse_group_index "$GROUP")"
  ((group_index < GROUP_COUNT)) || die "$GROUP out of range for --groups $GROUP_COUNT"

  total="${#SELECTABLE_CASES[@]}"
  split_length=$((total / GROUP_COUNT))
  remainder=$((total % GROUP_COUNT))
  start=$((group_index * split_length))
  if ((group_index < remainder)); then
    start=$((start + group_index))
    length=$((split_length + 1))
  else
    start=$((start + remainder))
    length=$split_length
  fi

  for ((i = start; i < start + length && i < total; i++)); do
    SELECTED_CASES+=("${SELECTABLE_CASES[i]}")
  done
}

print_groups() {
  if [[ "$SUITE" == "dumpling" && ( -z "$GROUP_COUNT" || "$GROUP_COUNT" == "4" ) ]]; then
    GROUP_COUNT="${GROUP_COUNT:-4}"
    local i line_suite line_case line_group count line
    echo "suite=$SUITE groups=$GROUP_COUNT total=$(awk -F'\t' '$1 == "dumpling" { count++ } END { print count + 0 }' "$DUMPLING_CASE_FILE")"
    for ((i = 0; i < GROUP_COUNT; i++)); do
      count=0
      line=""
      while IFS=$'\t' read -r line_suite line_case line_group; do
        [[ -z "${line_suite:-}" || "$line_suite" == \#* ]] && continue
        if [[ "$line_suite" == "dumpling" && "$line_group" == "G$i" ]]; then
          count=$((count + 1))
          line="$line $line_suite:$line_case"
        fi
      done < "$DUMPLING_CASE_FILE"
      printf 'G%d count=%d%s\n' "$i" "$count" "$line"
    done
    return
  fi

  load_supported_cases
  [[ -n "$GROUP_COUNT" ]] || GROUP_COUNT="$(default_group_count)"
  local total split_length remainder i start length j
  total="${#SELECTABLE_CASES[@]}"
  split_length=$((total / GROUP_COUNT))
  remainder=$((total % GROUP_COUNT))
  echo "suite=$SUITE groups=$GROUP_COUNT total=$total"
  for ((i = 0; i < GROUP_COUNT; i++)); do
    start=$((i * split_length))
    if ((i < remainder)); then
      start=$((start + i))
      length=$((split_length + 1))
    else
      start=$((start + remainder))
      length=$split_length
    fi
    printf 'G%d count=%d' "$i" "$length"
    for ((j = start; j < start + length && j < total; j++)); do
      printf ' %s:%s' "${SELECTABLE_CASES[j]%%$'\t'*}" "${SELECTABLE_CASES[j]#*$'\t'}"
    done
    printf '\n'
  done
}

write_tls_stripping_bin_wrapper() {
  local wrapper_path="$1"
  cat > "$wrapper_path" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail

name="$(basename "$0")"
args=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --ca|--cert|--key|-ca|-cert|-key)
      shift 2
      ;;
    --ca=*|--cert=*|--key=*|-ca=*|-cert=*|-key=*)
      shift
      ;;
    *)
      args+=("${1//https:\/\//http://}")
      shift
      ;;
  esac
done

exec "${ORIGINAL_REPO:?}/bin/$name" "${args[@]}"
EOF
  chmod +x "$wrapper_path"
}

prepare_case_repo() {
  local case_repo="$1"
  rm -rf "$case_repo"
  mkdir -p "$case_repo/bin"

  local path base bin_file
  for path in "$REPO"/* "$REPO"/.[!.]*; do
    base="$(basename "$path")"
    case "$base" in
      .git|bin) continue ;;
    esac
    ln -s "$path" "$case_repo/$base"
  done

  if [[ -d "$REPO/bin" ]]; then
    for bin_file in "$REPO"/bin/*; do
      [[ -e "$bin_file" ]] || continue
      ln -s "$bin_file" "$case_repo/bin/$(basename "$bin_file")"
    done
  fi

  for bin_file in gc brv4.0.8; do
    if [[ -e "$REPO/bin/$bin_file" || "$bin_file" == "brv4.0.8" ]]; then
      rm -f "$case_repo/bin/$bin_file"
      write_tls_stripping_bin_wrapper "$case_repo/bin/$bin_file"
    fi
  done
}

internal_run_one_dumpling() {
  local case_name="$1"
  local work_dir="$2"
  local tests_root="$REPO/dumpling/tests"
  local script="$tests_root/$case_name/run.sh"
  local case_repo="$work_dir/repo"
  local start_ts end_ts duration rc

  [[ -f "$script" ]] || die "case script not found: $script"

  rm -rf "$work_dir"
  mkdir -p "$work_dir" "$RUN_ROOT/cover" "$RUN_ROOT/logs"
  prepare_case_repo "$case_repo"
  resolve_binary_paths

  export ORIGINAL_REPO="$REPO"
  export PROBE_ROOT="$RUN_ROOT"
  export PACKAGE_DIR PLAYGROUND_VERSION PLAYGROUND_BINPATH DB_BINPATH TIKV_WORKER_BINPATH PD_CTL_BINPATH
  export TEST_NAME="$case_name"
  export TEST_DIR="$work_dir"
  export COV_DIR="$RUN_ROOT/cover"
  export TESTS_ROOT="$tests_root"
  export UTILS_DIR="$CUR/wrapper"
  export DUMPLING_TEST_DIR="$work_dir/dumpling"
  export DUMPLING_TEST_USER="${DUMPLING_TEST_USER:-root}"
  export DUMPLING_TEST_PORT="${DUMPLING_TEST_PORT:-3306}"
  export DUMPLING_TEST_DATABASE="${DUMPLING_TEST_DATABASE:-}"
  export DUMPLING_BASE_NAME="$tests_root/$case_name"
  export DUMPLING_OUTPUT_DIR="$DUMPLING_TEST_DIR/sql_res.$case_name"
  export TIDBX_KEYSPACE_NAME="${TIDBX_KEYSPACE_NAME:-default_ultra}"
  export TIDBX_ULTRA=1
  export TIDBX_ULTRA_DUMPLING=1
  export PROBE_PORT_OFFSET="${PROBE_PORT_OFFSET:-$PORT_OFFSET_BASE}"
  export DUMPLING_TIDB_CONFIG="${DUMPLING_TIDB_CONFIG:-$REPO/br/tests/config/tidb-dumpling.toml}"
  export REAL_MYSQL_BIN="${REAL_MYSQL_BIN:-$(command -v mysql || true)}"
  [[ -n "$REAL_MYSQL_BIN" ]] || die "mysql client not found in PATH"
  export PATH="$(build_case_path_prefix "dumpling" "$case_repo" "$tests_root"):$PATH"

  mkdir -p "$DUMPLING_TEST_DIR" "$DUMPLING_OUTPUT_DIR"
  source "$CUR/wrapper/dumpling_services"
  trap 'stop_dumpling_services || true' EXIT

  echo "SUITE=dumpling"
  echo "CASE=$case_name"
  echo "WORK_DIR=$work_dir"
  echo "CASE_REPO=$case_repo"
  echo "PROBE_PORT_OFFSET=$PROBE_PORT_OFFSET"
  echo "DUMPLING_SOURCE_PORT=$DUMPLING_SOURCE_PORT"
  echo "DUMPLING_TARGET_PORT=$DUMPLING_TARGET_PORT"

  start_ts="$(date +%s)"
  start_dumpling_services

  # Each Dumpling test reuses existing single-cluster scripts. The PATH
  # wrappers translate their legacy 3306/4000 port convention to the source and
  # target ultra clusters started above.
  echo "*===== Running test $script =====*"
  set +e
  cd "$case_repo"
  if [[ "${TIDBX_ULTRA_CASE_XTRACE:-0}" == "1" ]]; then
    bash -x "$script"
  else
    bash "$script"
  fi
  rc=$?
  set -e

  end_ts="$(date +%s)"
  duration=$((end_ts - start_ts))
  echo "CASE_EXIT_CODE=$rc"
  echo "CASE_DURATION_SECONDS=$duration"
  exit "$rc"
}

internal_run_one() {
  local suite="$1"
  local case_name="$2"
  local work_dir="${INTERNAL_WORK_DIR:?INTERNAL_WORK_DIR is required}"
  local safe_case script tests_root case_repo start_ts end_ts duration rc

  if [[ "$suite" == "dumpling" ]]; then
    internal_run_one_dumpling "$case_name" "$work_dir"
    return
  fi

  safe_case="$(sanitize_case_name "$case_name")"
  case "$suite" in
    br) tests_root="$REPO/br/tests" ;;
    lightning) tests_root="$REPO/lightning/tests" ;;
    *) die "invalid suite: $suite" ;;
  esac
  script="$tests_root/$case_name/run.sh"
  [[ -f "$script" ]] || die "case script not found: $script"

  rm -rf "$work_dir"
  mkdir -p "$work_dir" "$RUN_ROOT/cover" "$RUN_ROOT/logs"
  case_repo="$work_dir/repo"
  prepare_case_repo "$case_repo"

  export ORIGINAL_REPO="$REPO"
  export PROBE_ROOT="$RUN_ROOT"
  resolve_binary_paths
  export PACKAGE_DIR PLAYGROUND_VERSION PLAYGROUND_BINPATH DB_BINPATH TIKV_WORKER_BINPATH PD_CTL_BINPATH
  export TEST_NAME="$case_name"
  export TEST_DIR="$work_dir"
  export COV_DIR="$RUN_ROOT/cover"
  export TESTS_ROOT="$tests_root"
  export UTILS_DIR="$CUR/wrapper"
  export TIDB_CONFIG="$tests_root/config/tidb.toml"
  export TIKV_CONFIG="$tests_root/config/tikv.toml"
  export PD_CONFIG="$tests_root/config/pd.toml"
  export PATH="$(build_case_path_prefix "$suite" "$case_repo" "$tests_root"):$PATH"
  export TIDBX_KEYSPACE_NAME="${TIDBX_KEYSPACE_NAME:-default_ultra}"
  export TIDBX_ULTRA=1
  export PROBE_PORT_OFFSET="${PROBE_PORT_OFFSET:-$PORT_OFFSET_BASE}"

  source "$CUR/wrapper/run_services"
  trap 'stop_services || true' EXIT

  echo "SUITE=$suite"
  echo "CASE=$case_name"
  echo "WORK_DIR=$work_dir"
  echo "CASE_REPO=$case_repo"
  echo "PROBE_PORT_OFFSET=$PROBE_PORT_OFFSET"

  start_ts="$(date +%s)"
  start_services

  run_curl "http://$PD_ADDR/pd/api/v1/version" | grep -o 'v[0-9.]\+' > "$TEST_DIR/cluster_version.txt"
  IFS='.' read -r CLUSTER_VERSION_MAJOR CLUSTER_VERSION_MINOR CLUSTER_VERSION_REVISION < "$TEST_DIR/cluster_version.txt"
  export CLUSTER_VERSION_MAJOR="${CLUSTER_VERSION_MAJOR#v}"
  export CLUSTER_VERSION_MINOR
  export CLUSTER_VERSION_REVISION

  export INTEGRATION_TEST=1
  export PD_ADDR TIDB_IP TIDB_PORT TIDB_ADDR TIDB_STATUS_ADDR TIKV_ADDR
  export BR_LOG_TO_TERM=1
  export ENABLE_ENCRYPTION_CHECK=true

  MASTER_KEY_DIR="$TEST_DIR/master_key"
  mkdir -p "$MASTER_KEY_DIR"
  openssl rand -hex 32 > "$MASTER_KEY_DIR/master.key"
  MASTER_KEY_PATH="local://$MASTER_KEY_DIR/master.key"
  export ENCRYPTION_ARGS="--crypter.method aes128-ctr --crypter.key 0123456789abcdef0123456789abcdef --master-key-crypter-method AES256-CTR --master-key $MASTER_KEY_PATH"

  echo "*===== Running test $script =====*"
  set +e
  cd "$case_repo"
  if [[ "${TIDBX_ULTRA_CASE_XTRACE:-0}" == "1" ]]; then
    bash -x "$script"
  else
    bash "$script"
  fi
  rc=$?
  set -e

  end_ts="$(date +%s)"
  duration=$((end_ts - start_ts))
  echo "CASE_EXIT_CODE=$rc"
  echo "CASE_DURATION_SECONDS=$duration"
  exit "$rc"
}

first_reason_line() {
  local file="$1"
  if [[ ! -f "$file" ]]; then
    printf 'no output captured'
    return
  fi
  local line
  line="$(
    rg -i -m 1 'tidb lightning encountered error|Error:|ERROR|failed|panic:|command not found|No such file or directory|not found|FAIL|timeout|address already in use|bind:' "$file" 2>/dev/null ||
      tail -n 20 "$file" | head -n 1
  )"
  printf '%s' "$line" | tr '\t\r\n' '   ' | sed 's/[[:space:]][[:space:]]*/ /g; s/^ //; s/ $//' | cut -c 1-240
}

append_result() {
  local suite="$1" case_name="$2" status="$3" exit_code="$4" duration="$5" log_path="$6" reason="$7"
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
    "$suite" "$case_name" "$status" "$exit_code" "$duration" "$log_path" "$reason" >> "$RESULT_TSV"
}

case_requires_default_ports() {
  local suite="$1"
  local case_name="$2"
  [[ "$suite" == "lightning" && "$case_name" == "lightning_cmdline_override" ]]
}

run_case() {
  local suite="$1"
  local case_name="$2"
  local safe_case work_dir log_path start_ts end_ts duration raw_rc case_rc status reason group_index port_offset

  safe_case="$(sanitize_case_name "$case_name")"
  group_index="$(parse_group_index "$GROUP")"
  if case_requires_default_ports "$suite" "$case_name"; then
    port_offset=0
  else
    port_offset=$((PORT_OFFSET_BASE + group_index * PORT_OFFSET_STEP))
  fi

  work_dir="$RUN_ROOT/work/$RUN_ID/${suite}_${safe_case}"
  log_path="$RUN_ROOT/logs/$RUN_ID/${suite}_${safe_case}.log"
  mkdir -p "$(dirname "$log_path")"

  echo "RUN suite=$suite case=$case_name port_offset=$port_offset timeout=${CASE_TIMEOUT_SECONDS}s"
  start_ts="$(date +%s)"
  set +e
  if command -v timeout >/dev/null 2>&1; then
    PROBE_PORT_OFFSET="$port_offset" INTERNAL_WORK_DIR="$work_dir" timeout --foreground --kill-after=30s "$CASE_TIMEOUT_SECONDS" \
      "$0" --internal-run-one "$suite" "$case_name" > >(tee "$log_path") 2>&1
  else
    PROBE_PORT_OFFSET="$port_offset" INTERNAL_WORK_DIR="$work_dir" "$0" --internal-run-one "$suite" "$case_name" > >(tee "$log_path") 2>&1
  fi
  raw_rc=$?
  set -e
  end_ts="$(date +%s)"
  duration=$((end_ts - start_ts))

  case_rc="$(awk -F= '/^CASE_EXIT_CODE=/{v=$2} END {print v}' "$log_path" 2>/dev/null || true)"
  if [[ "$case_rc" =~ ^[0-9]+$ ]]; then
    raw_rc="$case_rc"
  fi

  if [[ "$raw_rc" -eq 0 ]]; then
    status="PASS"
    reason="case completed successfully"
  else
    status="FAIL"
    if [[ "$raw_rc" -eq 124 || "$raw_rc" -eq 137 ]]; then
      reason="timed out after ${CASE_TIMEOUT_SECONDS}s"
    else
      reason="$(first_reason_line "$log_path")"
    fi
  fi

  append_result "$suite" "$case_name" "$status" "$raw_rc" "$duration" "$log_path" "$reason"
  echo "DONE suite=$suite case=$case_name status=$status exit=$raw_rc duration=${duration}s log=$log_path"

  if [[ "$status" != "PASS" ]]; then
    return 1
  fi

  if [[ "$KEEP_WORKDIR" != "1" ]]; then
    rm -rf "$work_dir"
  fi
}

write_summary() {
  {
    echo "RUN_ID=$RUN_ID"
    echo "SUITE=$SUITE"
    echo "GROUP=$GROUP"
    echo "GROUP_COUNT=$GROUP_COUNT"
    echo "RESULT_TSV=$RESULT_TSV"
    echo
    echo "Status counts:"
    awk -F'\t' 'NR>1 {count[$3]++} END {for (k in count) print k, count[k]}' "$RESULT_TSV" | sort
    echo
    echo "Suite/status counts:"
    awk -F'\t' 'NR>1 {count[$1 "/" $3]++} END {for (k in count) print k, count[k]}' "$RESULT_TSV" | sort
  } > "$SUMMARY_FILE"
  cat "$SUMMARY_FILE"
}

if [[ "${1:-}" == "--internal-run-one" ]]; then
  shift
  configure_tiup_env
  internal_run_one "$@"
fi

while [[ $# -gt 0 ]]; do
  case "$1" in
    --suite)
      SUITE="$2"
      shift 2
      ;;
    --group)
      GROUP="$2"
      shift 2
      ;;
    --groups)
      GROUP_COUNT="$2"
      shift 2
      ;;
    --case)
      key="$2"
      if [[ "$key" == *:* ]]; then
        case_suite="${key%%:*}"
        case_name="${key#*:}"
      else
        [[ "$SUITE" != "all" ]] || die "--case without suite requires --suite br|lightning|dumpling"
        case_suite="$SUITE"
        case_name="$key"
      fi
      case_is_supported "$case_suite" "$case_name" || die "unsupported or not-yet-passing case: $case_suite:$case_name"
      EXPLICIT_CASES+=("$case_suite"$'\t'"$case_name")
      shift 2
      ;;
    --list-groups)
      LIST_GROUPS=1
      shift
      ;;
    --dry-run)
      DRY_RUN=1
      shift
      ;;
    --run-root)
      RUN_ROOT="$2"
      shift 2
      ;;
    --package-dir)
      PACKAGE_DIR="$2"
      shift 2
      ;;
    --playground-binpath)
      PLAYGROUND_BINPATH="$2"
      shift 2
      ;;
    --db-binpath)
      DB_BINPATH="$2"
      shift 2
      ;;
    --tikv-worker-binpath)
      TIKV_WORKER_BINPATH="$2"
      shift 2
      ;;
    --pd-ctl-binpath)
      PD_CTL_BINPATH="$2"
      shift 2
      ;;
    --playground-version)
      PLAYGROUND_VERSION="$2"
      shift 2
      ;;
    --timeout)
      CASE_TIMEOUT_SECONDS="$2"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      die "unknown arg: $1"
      ;;
  esac
done

case "$SUITE" in
  br|lightning|dumpling|all) ;;
  *) die "invalid --suite: $SUITE" ;;
esac

configure_tiup_env

[[ -f "$CASE_FILE" ]] || die "case file not found: $CASE_FILE"
[[ -f "$DUMPLING_CASE_FILE" ]] || die "dumpling case file not found: $DUMPLING_CASE_FILE"

if ((LIST_GROUPS)); then
  print_groups
  exit 0
fi

select_group_cases
[[ -n "$GROUP_COUNT" ]] || GROUP_COUNT="$(default_group_count)"

echo "RUN_ID=$RUN_ID suite=$SUITE group=$GROUP groups=$GROUP_COUNT selected=${#SELECTED_CASES[@]}"
for item in "${SELECTED_CASES[@]}"; do
  echo "SELECTED ${item%%$'\t'*}:${item#*$'\t'}"
done

if ((DRY_RUN)); then
  exit 0
fi

resolve_binary_paths
export PACKAGE_DIR PLAYGROUND_VERSION PLAYGROUND_BINPATH DB_BINPATH TIKV_WORKER_BINPATH PD_CTL_BINPATH

[[ -x "$PLAYGROUND_BINPATH" ]] || die "playground not executable: $PLAYGROUND_BINPATH"
[[ -x "$DB_BINPATH" ]] || die "db binary not executable: $DB_BINPATH"
[[ -x "$TIKV_WORKER_BINPATH" ]] || die "tikv-worker not executable: $TIKV_WORKER_BINPATH"
if [[ -n "$PD_CTL_BINPATH" && ! -x "$PD_CTL_BINPATH" ]]; then
  die "pd-ctl not executable: $PD_CTL_BINPATH"
fi

RESULT_DIR="$RUN_ROOT/results/$RUN_ID"
mkdir -p "$RESULT_DIR" "$RUN_ROOT/logs/$RUN_ID"
RESULT_TSV="$RESULT_DIR/${SUITE}_${GROUP}.tsv"
SUMMARY_FILE="$RESULT_DIR/${SUITE}_${GROUP}.summary"
printf 'suite\tcase\tstatus\texit_code\tduration_seconds\tlog_path\tshort_reason\n' > "$RESULT_TSV"

failed=0
for item in "${SELECTED_CASES[@]}"; do
  case_suite="${item%%$'\t'*}"
  case_name="${item#*$'\t'}"
  if ! run_case "$case_suite" "$case_name"; then
    failed=1
  fi
done

write_summary
exit "$failed"
>>>>>>> aa4666ba407cb6a8d539771580127f75711bd670
