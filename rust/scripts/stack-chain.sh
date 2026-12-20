#!/bin/bash
# stack-chain.sh 'SQL[;SQL...]' ['SETUP;...']: the frames of a statement's deepest call chain,
# each with its size, from tidb-session's `stack_chain_of_a_statement` run under lldb on a stack a
# little too small. Use it when `statements_stay_within_their_stack_budgets` fails.
#
# Run from rust/. Builds the tidb-session test binary under the gate profile if needed.
set -euo pipefail
sql=${1:?usage: stack-chain.sh 'SQL[;SQL...]' ['SETUP;...']}
setup=${2:-}
export CARGO_INCREMENTAL=1 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_CACHE_AUTO_CLEAN_FREQUENCY=never
binary=$(cargo test -p tidb-session --lib --profile gate --no-run --message-format=json 2>/dev/null | python3 -c '
import json, sys
for line in sys.stdin:
    try: message = json.loads(line)
    except ValueError: continue
    if message.get("reason") == "compiler-artifact" and message.get("executable") and message["target"]["name"] == "tidb_session":
        print(message["executable"])' | tail -1)
dump=$(mktemp)
cat > "$dump" <<'PY'
import lldb, re
process = lldb.debugger.GetSelectedTarget().GetProcess()
thread = next((t for t in process if t.GetStopReason() == lldb.eStopReasonException), process.GetSelectedThread())
frames = [(frame.GetSP(), frame.GetFunctionName() or "?") for frame in thread]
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
# `-k`: what lldb runs when the process crashes (the overflow).
TRACE_SQL="$sql" TRACE_SETUP="$setup" STACK_CHAIN_OVERFLOW=1 STACK_CHAIN_MARGIN=${STACK_CHAIN_MARGIN:-2048} lldb -b -o run \
    -k "script exec(open('$dump').read())" -k "process kill" -k quit -- \
    "$binary" --ignored --exact tests_allocation_budget::stack_chain_of_a_statement --nocapture --test-threads=1 2>&1 \
    | grep -E "^CHAIN|bytes of stack:" | sed 's/^CHAIN //'
rm -f "$dump"
