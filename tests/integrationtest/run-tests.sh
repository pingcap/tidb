#!/usr/bin/env bash
# Copyright 2019 PingCAP, Inc.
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

TIDB_TEST_STORE_NAME=$TIDB_TEST_STORE_NAME
TIKV_PATH=$TIKV_PATH
NEXT_GEN=$NEXT_GEN

build=1
mysql_tester="./mysql_tester"
tidb_server=""
portgenerator=""
mysql_tester_log="./integration-test.out"
tests=""
record=0
record_case=""
stats="s"
collation_opt=2
runs_on_port=0
diagnostic_mode=0
diagnostic_test_case="ddl/diagnostic_mode"
run_diagnostic_after_regular=0
diagnostic_store_path=""
start_in_diagnostic_mode=0
SERVER_PID=""
profile=""
profile_out=""
profile_ext="profile_result"
profile_race=0
profile_record=0
collation_opt_set=0
# Directory that holds t/ and r/. Set with -T to run tests kept outside this directory.
test_root="."
# The link to the statistics of this directory that a -T run puts in the test directory.
stats_link=""

set -eu
function cleanup()
{
    set +e
    PIDS=$(jobs -p)
    for pid in $PIDS; do
        kill -9 "$pid" 2>/dev/null || true
    done
    if [[ -n "$diagnostic_store_path" && -d "$diagnostic_store_path" ]]; then
        rm -rf -- "$diagnostic_store_path"
    fi
    if [[ -n "$stats_link" && -L "$stats_link" ]]; then
        rm -f -- "$stats_link"
    fi
}
trap cleanup EXIT
# make tests stable time zone wise
export TZ="Asia/Shanghai"

function help_message()
{
    echo "Usage: $0 [options]

    -h: Print this help message.

    -d <y|Y|n|N|b|B>: \"y\" or \"Y\" for only enabling the new collation during test.
                      \"n\" or \"N\" for only disabling the new collation during test.
                      \"b\" or \"B\" for tests the prefix is 'collation', enabling and disabling new collation during test, and for other tests, only enabling the new collation [default].
                      Enable/Disable the new collation during the integration test.

    -s <tidb-server-path>: Use tidb-server in <tidb-server-path> for testing.
                           eg. \"./run-tests.sh -s ./integrationtest_tidb-server\"

    -b <y|Y|n|N>: \"y\" or \"Y\" for building test binaries [default \"y\" if this option is not specified].
                  \"n\" or \"N\" for not to build.
                  The building of tidb-server will be skiped if \"-s <tidb-server-path>\" is provided.
                  The building of portgenerator will be skiped if \"-s <portgenerator-path>\" is provided.

    -r <test-name>|all: Run tests in file \"t/<test-name>.test\" and record result to file \"r/<test-name>.result\".
                        \"all\" for running all tests and record their results.

    -t <test-name>: Run tests in file \"t/<test-name>.test\".
                    This option will be ignored if \"-r <test-name>\" is provided.
                    Run all tests if this option is not provided.

    -p <profile>: Run the tests with the global system variables in the TOML file <profile>
                  and compare the results with the default results in \"r/\", ignoring plan output.
                  Results and a report are written to \"profile-out/<profile-name>/\".
                  A test that has a result file for this profile, \"r/<test-name>.<profile-name>.result\",
                  is compared with that file instead of the default result.
                  With -r <test-name>|all, record such a file for each test whose rows, errors or
                  warnings under the profile differ from its default result.
                  Cannot be combined with -P. See README.md.

    -T <dir>: Use the tests in \"<dir>/t\" and the results in \"<dir>/r\" instead of the ones here,
              for tests kept outside this repository. Works with -t, -r and -p.
              The diagnostic-mode test is not run.

    -P <port>: Use tidb-server running on <port> for testing.
               Before running, execute SET GLOBAL tidb_redact_log = OFF; on that server.
               This persists the global setting; -P does not apply init.sql.
               See README.md for external-server and reused-store setup.

"
}

# Function to find an available port starting from a given port
function find_available_port() {
    local port=$1

    while :; do
        if [ "$port" -ge 65536 ]; then
            echo "Error: No available ports found below 65536." >&2
            exit 1
        fi
        if ! lsof -nP -i :"$port" &> /dev/null; then
            echo $port
            return 0
        fi
        ((port++))
    done
}

# Function to find multiple available ports starting from a given port
function find_multiple_available_ports() {
    local start_port=$1
    local count=$2
    local ports=()

    while [ ${#ports[@]} -lt $count ]; do
        local available_port=$(find_available_port $start_port)
        if [ $? -eq 0 ]; then
            ports+=($available_port)
            ((start_port = available_port + 1))
        else
            echo "Error: Could not find an available port." >&2
            exit 1
        fi
    done

    echo "${ports[@]}"
}

function build_tidb_server()
{
    tidb_server="$(pwd)/integrationtest_tidb-server"
    echo "building tidb-server binary: $tidb_server"
    rm -rf $tidb_server
    if [ "${TIDB_TEST_STORE_NAME}" = "tikv" ]; then
        make -C ../.. server SERVER_OUT=$tidb_server
    else
        make -C ../.. server SERVER_OUT=$tidb_server RACE_FLAG="-race"
    fi
}

function build_mysql_tester()
{
    echo "building mysql-tester binary: $mysql_tester"
    rm -rf $mysql_tester
    GOBIN=$PWD go install github.com/pingcap/mysql-tester/src@f2d90ea9522d30c9a8e8d70cc31c7f016ca2801f
    mv src mysql_tester
}

function extract_stats()
{
    echo "extracting statistics: $stats"
    rm -rf $stats
    unzip -qq s.zip
}

while getopts "t:s:r:b:d:c:i:P:p:T:h" opt; do
    case $opt in
        P)
            runs_on_port="$OPTARG"
            port="$OPTARG"
            build=0
            ;;
        p)
            profile="$OPTARG"
            ;;
        T)
            test_root="$OPTARG"
            ;;
        t)
            tests="$OPTARG"
            ;;
        s)
            tidb_server="$OPTARG"
            ;;
        r)
            record=1
            record_case="$OPTARG"
            ;;
        b)
            case $OPTARG in
                y|Y)
                    build=1
                    ;;
                n|N)
                    build=0
                    ;;
                *)
                    help_message 1>&2
                    exit 1
                    ;;
            esac
            ;;
        d)
            collation_opt_set=1
            case $OPTARG in
                y|Y)
                    collation_opt=1
                    ;;
                n|N)
                    collation_opt=0
                    ;;
                b|B)
                    collation_opt=2
                    ;;
                *)
                    help_message 1>&2
                    exit 1
                    ;;
            esac
            ;;
        h)
            help_message
            exit 0
            ;;
        *)
            help_message 1>&2
            exit 1
            ;;
    esac
done

if [[ "$test_root" != "." ]]; then
    if [[ ! -d "$test_root/t" ]]; then
        echo "Error: no t/ directory in the test directory: $test_root" >&2
        exit 1
    fi
    mkdir -p "$test_root/r"
    test_root=$(cd "$test_root" && pwd)
fi

if [[ -n "$profile" ]]; then
    if [[ "$runs_on_port" -ne 0 ]]; then
        echo "Error: -p cannot be combined with -P." >&2
        exit 1
    fi
    # With -r, record result files for this profile instead of comparing.
    if [[ $record = 1 ]]; then
        profile_record=1
        record=0
        tests="$record_case"
        if [[ "$tests" = "all" ]]; then
            tests=""
        fi
    fi
    if [[ ! -f "$profile" ]]; then
        echo "Error: profile file not found: $profile" >&2
        exit 1
    fi
    profile_name=$(basename "$profile")
    profile_name="${profile_name%.*}"
    # The output directory is removed before each run, so its name must not
    # resolve to profile-out itself or to its parent.
    if [[ -z "$profile_name" || "$profile_name" = "." || "$profile_name" = ".." ]]; then
        echo "Error: cannot derive an output directory name from profile file: $profile" >&2
        exit 1
    fi
    # The name becomes part of the server's start options and of result file names.
    if [[ "$profile_name" =~ [[:space:]] ]]; then
        echo "Error: the profile file name must not contain white space: $profile" >&2
        exit 1
    fi
    profile_out="profile-out/$profile_name"
    # One pass is enough to compare against the default results.
    if [[ $collation_opt_set = 0 ]]; then
        collation_opt=1
    fi
fi

selected_case="$tests"
if [[ $record = 1 ]]; then
    selected_case="$record_case"
fi

if [[ -n "$profile" ]]; then
    if [[ "$selected_case" = "$diagnostic_test_case" ]]; then
        echo "Error: $diagnostic_test_case does not support -p." >&2
        exit 1
    fi
elif [[ -z "$selected_case" || "$selected_case" = "all" ]]; then
    if [[ "${TIDB_TEST_STORE_NAME}" != "tikv" && "$test_root" = "." ]]; then
        run_diagnostic_after_regular=1
    fi
elif [[ "$selected_case" = "$diagnostic_test_case" ]]; then
    diagnostic_mode=1
fi

if [[ $run_diagnostic_after_regular = 1 && "$runs_on_port" -ne 0 ]]; then
    echo "Error: running all integration tests with -P cannot start the additional diagnostic-mode TiDB." >&2
    echo "Run without -P so the runner can start diagnostic TiDB and check its startup log." >&2
    exit 1
fi

if [[ $diagnostic_mode = 1 && "$runs_on_port" -ne 0 ]]; then
    echo "Error: $diagnostic_test_case does not support -P because its startup log must be checked." >&2
    exit 1
fi

extract_stats

# mysql-tester runs in the test directory, and LOAD STATS 's/<file>' reads the
# file relative to it. Give tests kept elsewhere the statistics of this
# directory, unless they bring an s/ of their own.
if [[ "$test_root" != "." && ! -e "$test_root/$stats" ]]; then
    ln -s "$PWD/$stats" "$test_root/$stats"
    stats_link="$test_root/$stats"
fi

if [ $build -eq 1 ]; then
    if [ -z "$tidb_server" ]; then
        build_tidb_server
    else
        echo "skip building tidb-server, using existing binary: $tidb_server"
    fi
    if [[ $diagnostic_mode = 0 ]]; then
        build_mysql_tester
    fi
else
    if [ -z "$tidb_server" ] && [ "$runs_on_port" -eq 0 ]; then
        tidb_server="./integrationtest_tidb-server"
        if [[ ! -f "$tidb_server" ]]; then
            build_tidb_server
        else
            echo "skip building tidb-server, using existing binary: $tidb_server"
        fi
    fi
    if [ -z "$mysql_tester" ]; then
        mysql_tester="./mysql_tester"
        if [[ ! -f "$mysql_tester" ]]; then
            build_mysql_tester
        else
            echo "skip building mysql-tester, using existing binary: $mysql_tester"
        fi
    fi
fi

rm -rf $mysql_tester_log

init_sql_file="init.sql"
if [[ -n "$profile" ]]; then
    rm -rf "$profile_out"
    mkdir -p "$profile_out"
    find -H "$test_root/r" -name "*.$profile_ext" -delete
    init_sql_file="$profile_out/init.sql"
    # Built once: the tool runs before every test file.
    profiletest_bin="$PWD/$profile_out/profiletest"
    go build -o "$profiletest_bin" ./profiletest
    "$profiletest_bin" init-sql -profile "$profile" -base init.sql -out "$init_sql_file"
fi

if [ "$runs_on_port" -eq 0 ]
then
    ports=($(find_multiple_available_ports 4000 2))
    port=6999
    status=${ports[1]}
    if [[ $diagnostic_mode = 1 || $run_diagnostic_after_regular = 1 ]]; then
        if [[ "${TIDB_TEST_STORE_NAME}" = "tikv" ]]; then
            echo "Error: the diagnostic integrationtest runner requires a persistent UniStore." >&2
            exit 1
        fi
        diagnostic_store_path=$(mktemp -d "${TMPDIR:-/tmp}/tidb-integrationtest-diagnostic.XXXXXX")
    fi
fi

function start_tidb_server()
{
    config_file="config.toml"
    if [[ $enabled_new_collation = 0 ]]; then
        config_file="disable_new_collation.toml"
    fi

    # Golden results inspect literal values in errors and EXPLAIN output.
    start_options="-P $port -status $status -config $config_file -initialize-sql-file $init_sql_file"
    if [ "${TIDB_TEST_STORE_NAME}" = "tikv" ]; then
        start_options="$start_options -store tikv -path ${TIKV_PATH}"
    elif [[ $diagnostic_mode = 1 ]]; then
        start_options="$start_options -store unistore -path $diagnostic_store_path"
    else
        start_options="$start_options -store unistore -path ''"
    fi

    if [[ $start_in_diagnostic_mode = 1 ]]; then
        start_options="$start_options --diagnostic-mode"
    fi

    if [ -n "$NEXT_GEN" ] && [ "$NEXT_GEN" != "0" ] && [ "$NEXT_GEN" != "false" ]; then
        start_options="$start_options -keyspace-name SYSTEM --tidb-service-scope dxf_service"
    fi

    echo "start tidb-server, log file: $mysql_tester_log"
    $tidb_server -V
    local skip_stats_refresh='github.com/pingcap/tidb/pkg/domain/skipPeriodicStatsRefresh=return(true)'
    GO_FAILPOINTS="${GO_FAILPOINTS:+${GO_FAILPOINTS};}${skip_stats_refresh}" \
        "$tidb_server" $start_options > "$mysql_tester_log" 2>&1 &
    SERVER_PID=$!
    echo "tidb-server(PID: $SERVER_PID) started"
}

function wait_for_tidb_server()
{
    local status_url="http://127.0.0.1:${status}/status"
    for _ in $(seq 1 120); do
        if ! kill -0 "$SERVER_PID" 2>/dev/null; then
            echo "tidb-server exited before becoming ready. Log tail:" >&2
            tail -n 100 "$mysql_tester_log" >&2 || true
            return 1
        fi
        if curl -sf --max-time 2 "$status_url" >/dev/null; then
            return 0
        fi
        sleep 1
    done
    echo "timed out waiting for tidb-server. Log tail:" >&2
    tail -n 100 "$mysql_tester_log" >&2 || true
    return 1
}

function stop_tidb_server()
{
    kill -15 "$SERVER_PID" 2>/dev/null || true
    for _ in $(seq 1 30); do
        if ! kill -0 "$SERVER_PID" 2>/dev/null; then
            break
        fi
        sleep 1
    done
    if kill -0 "$SERVER_PID" 2>/dev/null; then
        echo "tidb-server(PID: $SERVER_PID) did not stop gracefully, sending SIGKILL" >&2
        kill -9 "$SERVER_PID" 2>/dev/null || true
    fi
    wait "$SERVER_PID" || true
    SERVER_PID=""
}

function bootstrap_diagnostic_store()
{
    echo "bootstrap storage before diagnostic-mode startup"
    start_in_diagnostic_mode=0
    start_tidb_server
    wait_for_tidb_server
    stop_tidb_server
    start_in_diagnostic_mode=1
}

# Run mysql-tester in the directory that holds t/ and r/, which it reads
# relative to its working directory.
function mysql_tester_in_test_root()
{
    local bin="$mysql_tester"
    if [[ "$bin" != /* ]]; then
        bin="$PWD/${bin#./}"
    fi
    (cd "$test_root" && "$bin" "$@")
}

function run_mysql_tester()
{
    coll_disabled="false"
    coll_msg="enabled new collation"
    if [[ $enabled_new_collation = 0 ]]; then
        coll_disabled="true"
        coll_msg="disabled new collation"
    fi
    if [ $record -eq 1 ]; then
      if [ "$record_case" = 'all' ]; then
          echo "record all cases"
          mysql_tester_in_test_root -port "$port" --check-error=true --collation-disable="$coll_disabled" --record
      else
          echo "record result for case: \"$record_case\""
          mysql_tester_in_test_root -port "$port" --check-error=true --collation-disable="$coll_disabled" --record "$record_case"
      fi
    else
      if [ -z "$tests" ]; then
          echo "run all integration test cases ($coll_msg)"
      else
          echo "run integration test cases($coll_msg): $tests"
      fi
      mysql_tester_in_test_root -port "$port" --check-error=true --collation-disable="$coll_disabled" $tests
    fi
}

function run_diagnostic_tester()
{
    go run ./diagnostictest \
        -port "$port" \
        -test "diagnostictest/testdata/diagnostic_mode.test" \
        -result "diagnostictest/testdata/diagnostic_mode.result" \
        -record="$record"

    # Starting diagnostic TiDB truncates this file, excluding bootstrap logs.
    if [[ ! -f "$mysql_tester_log" || ! -r "$mysql_tester_log" || ! -s "$mysql_tester_log" ]]; then
        echo "Error: diagnostic TiDB log is missing, unreadable or empty: $mysql_tester_log" >&2
        return 1
    fi
    local grep_status
    if grep -nF 'start DDL' "$mysql_tester_log"; then
        echo "Error: diagnostic TiDB must not start DDL, but its log contains 'start DDL': $mysql_tester_log" >&2
        return 1
    else
        grep_status=$?
        if [[ $grep_status -ne 1 ]]; then
            echo "Error: failed to read diagnostic TiDB log: $mysql_tester_log" >&2
            return 1
        fi
    fi
}

# Record the results under the profile next to the default results, then move
# them out of r/. A failing statement stops only its own test file, and the
# comparison reports that file as aborted.
function run_profile_tester()
{
    coll_disabled="false"
    if [[ $enabled_new_collation = 0 ]]; then
        coll_disabled="true"
    fi
    wait_for_tidb_server
    "$profiletest_bin" verify -profile "$profile" -port "$port"
    echo "record results under profile $profile"
    # One mysql-tester run per test file, with the profile put back in between:
    # a test that sets a global variable resets it to the default at its end,
    # and the tests after it would run without that setting.
    local test_list="$tests" list_scope="" last_test=""
    if [[ -z "$test_list" ]]; then
        # With the new collation disabled and no test named, mysql-tester runs only the collation tests.
        if [[ $enabled_new_collation = 0 ]]; then
            list_scope="-collation-only"
        fi
        test_list=$("$profiletest_bin" list -t "$test_root/t" $list_scope)
    fi
    for test_name in $test_list; do
        "$profiletest_bin" restore -profile "$profile" -port "$port" -after "$last_test"
        mysql_tester_in_test_root -port "$port" --check-error=true --collation-disable="$coll_disabled" \
            --record --extension "$profile_ext" "$test_name" 2>&1 | tee -a "$profile_out/mysql_tester.log" || true
        last_test="$test_name"
    done
    while IFS= read -r recorded; do
        target="$profile_out/${recorded%.$profile_ext}.result"
        mkdir -p "$(dirname "$target")"
        mv "$test_root/$recorded" "$target"
    done < <(cd "$test_root" && find -H r -name "*.$profile_ext")
}

function run_tester()
{
    if [[ -n "$profile" ]]; then
        run_profile_tester
    elif [[ $diagnostic_mode = 1 ]]; then
        run_diagnostic_tester
    else
        run_mysql_tester
    fi
}

function check_data_race() {
    if [ "${TIDB_TEST_STORE_NAME}" = "tikv" ]; then
        return
    fi
    race=`grep 'DATA RACE' $mysql_tester_log || true`
    if [[ ! -z "$race" && -n "$profile" ]]; then
        # Keep going: the comparison is still useful, and the race is reported with it.
        cp "$mysql_tester_log" "$profile_out/tidb-server.log"
        grep -A 80 'WARNING: DATA RACE' "$mysql_tester_log" > "$profile_out/data_race.log" || true
        profile_race=1
        return
    fi
    if [ ! -z "$race" ]; then
        echo "tidb-server DATA RACE!"
        cat $mysql_tester_log
        exit 1
    fi
}

enabled_new_collation=""
function check_case_name() {
    if [ $collation_opt != 2 ]; then
        return
    fi

    if [[ -z "$selected_case" || "$selected_case" = "all" ]]; then
        return
    fi

    IFS='/' read -ra parts <<< "$selected_case"

    last_part="${parts[${#parts[@]}-1]}"

    if [[ $last_part == collation* || $selected_case == collation* ]]; then
        collation_opt=2
    else
        collation_opt=1
    fi
}

check_case_name
if [[ $collation_opt = 0 || $collation_opt = 2 ]]; then
    enabled_new_collation=0
    if [ "$runs_on_port" -eq 0 ]
    then
        if [[ $diagnostic_mode = 1 ]]; then
            bootstrap_diagnostic_store
        fi
        start_tidb_server
        if [[ $diagnostic_mode = 1 ]]; then
            wait_for_tidb_server
        fi
    fi
    run_tester
    if [ "$runs_on_port" -eq 0 ]
    then
        stop_tidb_server
    fi
    check_data_race
fi

if [[ $collation_opt = 1 || $collation_opt = 2 ]]; then
    enabled_new_collation=1
    if [ "$runs_on_port" -eq 0 ]
    then
        if [[ $diagnostic_mode = 1 ]]; then
            bootstrap_diagnostic_store
        fi
        start_tidb_server
        if [[ $diagnostic_mode = 1 ]]; then
            wait_for_tidb_server
        fi
    fi
    run_tester
    if [ "$runs_on_port" -eq 0 ]
    then
        stop_tidb_server
    fi
    check_data_race
fi

if [[ $run_diagnostic_after_regular = 1 ]]; then
    diagnostic_mode=1
    bootstrap_diagnostic_store
    start_tidb_server
    wait_for_tidb_server
    run_diagnostic_tester
    stop_tidb_server
    check_data_race
fi

if [[ -n "$profile" ]]; then
    if [[ $profile_race = 1 ]]; then
        echo "tidb-server DATA RACE under profile $profile! See $profile_out/data_race.log" >&2
    fi
    # With the new collation disabled and no test named, mysql-tester runs only the collation tests.
    diff_scope=""
    if [[ $collation_opt = 0 && -z "$tests" ]]; then
        diff_scope="-collation-only"
    fi
    if [[ $profile_record = 1 ]]; then
        # The tests that were to run are named, so that one without a result
        # stops the recording: mysql-tester can fail before it starts a test.
        "$profiletest_bin" pin -profile "$profile" -t "$test_root/t" -baseline "$test_root/r" -actual "$profile_out/r" \
            -tester-log "$profile_out/mysql_tester.log" $diff_scope $tests
        exit "$profile_race"
    fi
    diff_status=0
    "$profiletest_bin" diff -profile "$profile" -t "$test_root/t" -baseline "$test_root/r" -actual "$profile_out/r" \
        -tester-log "$profile_out/mysql_tester.log" -report "$profile_out/report.md" $diff_scope $tests || diff_status=$?
    if [[ $profile_race = 1 ]]; then
        exit 1
    fi
    if [[ $diff_status -ne 0 ]]; then
        exit "$diff_status"
    fi
    echo "integrationtest passed under profile $profile!"
    exit 0
fi

echo "integrationtest passed!"
