#!/usr/bin/env bash
# Temporary diagnostics for the release-8.5 unit-test control.
# Resolve this process's cgroup in both full and container-relative mounts.
if [[ -f /sys/fs/cgroup/cgroup.controllers ]]; then
    root=/sys/fs/cgroup
    rel=$(awk -F: '$1 == "0" {print $3}' /proc/self/cgroup)
    counter=memory.current
    metrics=(memory.current memory.max memory.peak memory.events memory.pressure cpu.max cpu.stat)
else
    root=/sys/fs/cgroup/memory
    rel=$(awk -F: '$2 ~ /(^|,)memory(,|$)/ {print $3}' /proc/self/cgroup)
    counter=memory.usage_in_bytes
    metrics=(memory.usage_in_bytes memory.limit_in_bytes memory.max_usage_in_bytes memory.failcnt memory.oom_control)
fi
group="$root$rel"
[[ -r "$group/$counter" ]] || group=$root

sample() {
    echo "ci-resource sample $(date -u +%FT%TZ) group=$group"
    for name in "${metrics[@]}"; do
        if [[ -r "$group/$name" ]]; then
            printf 'ci-resource %s ' "$name"
            tr '\n' ' ' < "$group/$name"
            printf '\n'
        fi
    done
    if [[ -r "$group/memory.stat" ]]; then
        awk '$1 ~ /^(anon|file|kernel|rss|cache|total_rss|total_cache)$/ {print "ci-resource", $0}' "$group/memory.stat"
    fi
    ps -eo pid,comm,rss,stat --sort=-rss | head -9 | sed 's/^/ci-rss /'
    df -Pk . | tail -1 | sed 's/^/ci-disk /'
}

sample
while sleep 10; do sample; done &
sampler=$!
trap 'kill "$sampler" 2>/dev/null || true' EXIT
"$@"
result=$?
kill "$sampler" 2>/dev/null || true
wait "$sampler" 2>/dev/null || true
sample
echo "ci-resource bazel-exit=$result"
exit "$result"
