#!/usr/bin/env bash
# Copyright 2026 PingCAP, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Cleanup-safe runner for tests/realtikvtest: starts tiup playground (tikv-slim),
# waits for PD readiness, runs scoped go test (auto-enabling failpoints if needed),
# tears down playground + data directory on exit, and verifies PD is unreachable.

set -euo pipefail

usage() {
	cat <<'EOF'
Usage: tools/check/realtikv-go-test.sh [--pd-port PORT] [--tag TAG] <realtikvtest_subdir> [go test args...]

Example:
  tools/check/realtikv-go-test.sh tests/realtikvtest/addindextest -run TestAddIndex
EOF
}

pd_port=2379
tag="realtikvtest-$$-$(date +%s)"
while [ $# -gt 0 ]; do
	case "$1" in
		-h|--help)
			usage
			exit 0
			;;
		--pd-port)
			pd_port="$2"
			shift 2
			;;
		--tag)
			tag="$2"
			shift 2
			;;
		*)
			break
			;;
	esac
done

if [ $# -lt 1 ]; then
	usage >&2
	exit 1
fi

target_dir="$1"
shift

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "${script_dir}/../.." && pwd)"
pd_addr="127.0.0.1:${pd_port}"
data_dir="${HOME}/.tiup/data/${tag}"
playground_pid=""
owned_data_dir=0

if [ -e "${data_dir}" ]; then
	echo "ERROR: TiUP data directory already exists: ${data_dir} (use a unique --tag)" >&2
	exit 1
fi

if curl -sf "http://${pd_addr}/pd/api/v1/version" >/dev/null 2>&1; then
	echo "ERROR: PD endpoint ${pd_addr} is already reachable; choose another --pd-port" >&2
	exit 1
fi

cleanup() {
	if [ -n "${playground_pid}" ]; then
		kill "${playground_pid}" 2>/dev/null || true
		wait "${playground_pid}" 2>/dev/null || true
	fi
	if [ "${owned_data_dir}" -eq 1 ]; then
		rm -rf "${data_dir}"
	fi
	if [ -n "${playground_pid}" ] && curl -sf "http://${pd_addr}/pd/api/v1/version" >/dev/null 2>&1; then
		echo "WARNING: PD at ${pd_addr} is still reachable after cleanup" >&2
	fi
}
trap cleanup EXIT INT TERM

playground_args=(--mode tikv-slim --tag "${tag}")
if [ "${pd_port}" != "2379" ]; then
	playground_args+=(--pd.port "${pd_port}")
fi

owned_data_dir=1
tiup playground "${playground_args[@]}" &
playground_pid=$!

ready=0
for _ in $(seq 1 120); do
	if ! kill -0 "${playground_pid}" 2>/dev/null; then
		echo "ERROR: tiup playground exited before PD became ready at ${pd_addr}" >&2
		exit 1
	fi
	if curl -sf "http://${pd_addr}/pd/api/v1/version" >/dev/null 2>&1; then
		ready=1
		break
	fi
	sleep 1
done
if [ "${ready}" -ne 1 ] || ! kill -0 "${playground_pid}" 2>/dev/null; then
	echo "ERROR: PD at ${pd_addr} did not become ready while playground was running" >&2
	exit 1
fi

go_test_args=("$@")
if [ "${pd_port}" != "2379" ]; then
	injected=0
	merged=()
	for arg in "${go_test_args[@]}"; do
		merged+=("${arg}")
		if [ "${injected}" -eq 0 ] && [ "${arg}" = "-args" ]; then
			merged+=(-tikv-path "tikv://${pd_addr}?disableGC=true")
			injected=1
		fi
	done
	if [ "${injected}" -eq 0 ]; then
		merged+=(-args -tikv-path "tikv://${pd_addr}?disableGC=true")
	fi
	go_test_args=("${merged[@]}")
fi

"${repo_root}/tools/check/failpoint-go-test.sh" --auto "${target_dir}" "${go_test_args[@]}"
