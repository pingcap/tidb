#!/bin/bash
# stack-chain.sh 'SQL[;SQL...]' ['SETUP;...']: the frames of a statement's deepest call chain,
# each with its size, from tidb-session's `stack_chain_of_a_statement` run under lldb with a
# watchpoint on the lowest stack word it writes. TRACE_PREPARED=1 [TRACE_PARAMS=3,...]: the SQL's
# cached binary execution. STACK_CHAIN_BINARY: a test binary already built.
# Use it when `statements_stay_within_their_budgets` fails.
#
# Run from rust/. Builds the tidb-session test binary under the gate profile if needed.
set -euo pipefail
sql=${1:?usage: stack-chain.sh 'SQL[;SQL...]' ['SETUP;...']}
setup=${2:-}
export CARGO_INCREMENTAL=1 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_CACHE_AUTO_CLEAN_FREQUENCY=never
binary=${STACK_CHAIN_BINARY:-$(cargo test -p tidb-session --lib --profile gate --no-run --message-format=json 2>/dev/null | python3 -c '
import json, sys
for line in sys.stdin:
    try: message = json.loads(line)
    except ValueError: continue
    if message.get("reason") == "compiler-artifact" and message.get("executable") and message["target"]["name"] == "tidb_session":
        print(message["executable"])' | tail -1)}
dump=$(mktemp)
cat > "$dump" <<'PY'
import lldb, re
debugger = lldb.debugger
debugger.SetAsync(False)
target = debugger.GetSelectedTarget()
process = target.GetProcess()
def stopped():
    return next((t for t in process if t.GetStopReason() in (lldb.eStopReasonBreakpoint, lldb.eStopReasonWatchpoint)), process.GetSelectedThread())
address = stopped().GetFrameAtIndex(0).FindRegister("x0").GetValueAsUnsigned()
target.BreakpointDelete(1)
target.WatchAddress(address, 8, False, True, lldb.SBError())
frames = []
# Every writer of the word is one chain that reached it: keep the deepest.
for _ in range(20):
    process.Continue()
    if process.GetState() != lldb.eStateStopped:
        break
    thread = stopped()
    if thread.GetStopReason() != lldb.eStopReasonWatchpoint:
        break
    hit = [(frame.GetSP(), frame.GetFunctionName() or "?") for frame in thread]
    if not any("stack_chain_of_a_statement" in name for _, name in hit):
        continue
    if not frames or hit[0][0] < frames[0][0]:
        frames = hit
def short(name):
    name = re.sub(r"::h[0-9a-f]{16}$", "", name)
    for _ in range(8):
        name = re.sub(r"<[^<>]*>", "<>", name)
    return name
rows = []
for index, (sp, name) in enumerate(frames):
    caller_sp = frames[index + 1][0] if index + 1 < len(frames) else sp
    rows.append((caller_sp - sp, short(name)))
    if "stack_chain_of_a_statement" in name:
        break
total = sum(size for size, _ in rows)
print(f"CHAIN {len(rows)} frames, {total} bytes, deepest first")
for size, name in rows:
    print(f"CHAIN {size:8d}  {name[:170]}")
print("CHAIN largest:")
for size, name in sorted(rows, reverse=True)[:25]:
    print(f"CHAIN {size:8d}  {name[:170]}")
PY
TRACE_SQL="$sql" TRACE_SETUP="$setup" lldb -b -o "breakpoint set -r stack_chain_watch" -o run \
    -o "script exec(open('$dump').read())" -o "process kill" -o quit -- \
    "$binary" --ignored --exact tests_allocation_budget::stack_chain_of_a_statement --nocapture --test-threads=1 2>&1 \
    | grep -E "^CHAIN|bytes of stack:" | sed 's/^CHAIN //'
rm -f "$dump"
