// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Go `internal/runtime/cgroup` and `runtime.defaultGOMAXPROCS` (Go 1.25+):
//! the default `GOMAXPROCS` is the CPUs the process may run on, lowered to
//! the CPU bandwidth limit of its cgroup rounded UP, and never below 2.

/// Go `runtime.adjustCgroupGOMAXPROCS`: lowers `procs` to the cgroup's CPU
/// limit, rounded up, at least 2.
pub(crate) fn adjust_cgroup_gomaxprocs(procs: usize, limit: Option<f64>) -> usize {
    match limit {
        // The cast saturates; a limit that large never lowers `procs`.
        #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
        Some(limit) => procs.min(limit.ceil().max(2.0) as usize),
        None => procs,
    }
}

/// Go `cgroup.parseV2Limit`: `cpu.max` is `<quota> <period>\n`, the quota
/// `max` for no limit.
pub(crate) fn parse_v2_limit(buf: &str) -> Option<f64> {
    let (quota, period) = buf.split_once(' ')?;
    if quota == "max" {
        return None;
    }
    let period = period.strip_suffix('\n')?;
    #[allow(clippy::cast_precision_loss)]
    Some(quota.parse::<i64>().ok()? as f64 / period.parse::<i64>().ok()? as f64)
}

/// Go `cgroup.ReadCPULimit` for v1: `cpu.cfs_quota_us` (negative for no
/// limit) over `cpu.cfs_period_us`.
pub(crate) fn parse_v1_limit(quota: &str, period: &str) -> Option<f64> {
    let quota = quota.trim_end_matches('\n').parse::<i64>().ok()?;
    if quota < 0 {
        return None;
    }
    #[allow(clippy::cast_precision_loss)]
    Some(quota as f64 / period.trim_end_matches('\n').parse::<i64>().ok()? as f64)
}

/// Go `cgroup.parseCPUCgroup` over `/proc/self/cgroup` (lines
/// `hierarchy-ID:controller-list:cgroup-path`): the v1 hierarchy with the
/// `cpu` controller when there is one, else the v2 hierarchy (ID 0, no
/// controllers). Returns whether it is v2 and the cgroup's path.
pub(crate) fn parse_cpu_cgroup(proc_self_cgroup: &str) -> Option<(bool, &str)> {
    let mut v2 = None;
    for line in proc_self_cgroup.lines() {
        let mut fields = line.splitn(3, ':');
        let (Some(id), Some(controllers), Some(path)) = (fields.next(), fields.next(), fields.next()) else {
            continue;
        };
        if id == "0" && controllers.is_empty() {
            v2 = Some(path);
        } else if controllers.split(',').any(|controller| controller == "cpu") {
            return Some((false, path));
        }
    }
    v2.map(|path| (true, path))
}

/// Go `cgroup.parseCPUMount` over `/proc/self/mountinfo`: the directory of
/// `cgroup` under the mount of its hierarchy (cgroup2, or the v1 hierarchy
/// with the `cpu` controller). A mount shows part of the hierarchy (its
/// root field); the cgroup's path is relative to that.
pub(crate) fn parse_cpu_mount(mountinfo: &str, v2: bool, cgroup: &str) -> Option<String> {
    for line in mountinfo.lines() {
        // `ID parent major:minor root mount-point options... - fstype source super-options`
        let (mount, filesystem) = line.split_once(" - ")?;
        let mut mount = mount.split(' ');
        let (Some(root), Some(mount_point)) = (mount.nth(3), mount.next()) else { continue };
        let mut filesystem = filesystem.split(' ');
        let (Some(fstype), Some(options)) = (filesystem.next(), filesystem.nth(1)) else { continue };
        let found = if v2 {
            fstype == "cgroup2"
        } else {
            fstype == "cgroup" && options.split(',').any(|option| option == "cpu")
        };
        if !found {
            continue;
        }
        let relative = if root == "/" { cgroup } else { cgroup.strip_prefix(root).unwrap_or(cgroup) };
        return Some(format!("{}{}", mount_point.trim_end_matches('/'), if relative == "/" { "" } else { relative }));
    }
    None
}

/// Go `cgroup.OpenCPU` + `ReadCPULimit`: the CPU bandwidth limit of this
/// process's cgroup, in CPUs; `None` without one (or off Linux).
pub(crate) fn cpu_limit() -> Option<f64> {
    if !cfg!(target_os = "linux") {
        return None;
    }
    let cgroups = std::fs::read_to_string("/proc/self/cgroup").ok()?;
    let (v2, cgroup) = parse_cpu_cgroup(&cgroups)?;
    let directory = parse_cpu_mount(&std::fs::read_to_string("/proc/self/mountinfo").ok()?, v2, cgroup)?;
    let read = |file: &str| std::fs::read_to_string(format!("{directory}/{file}")).ok();
    if v2 {
        parse_v2_limit(&read("cpu.max")?)
    } else {
        parse_v1_limit(&read("cpu.cfs_quota_us")?, &read("cpu.cfs_period_us")?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go `TestParseV2Limit` and `adjustCgroupGOMAXPROCS`: a limit of 14.23
    /// CPUs is 15 Ps (the floor, 14, left a pod's connections one worker
    /// short of Go's), a fractional CPU is 2, and no limit keeps the CPUs.
    #[test]
    fn the_cgroup_limit_rounds_up_to_at_least_two() {
        assert_eq!(parse_v2_limit("1423000 100000\n"), Some(14.23));
        assert_eq!(parse_v2_limit("max 100000\n"), None);
        assert_eq!(parse_v2_limit("garbage"), None);
        assert_eq!(parse_v1_limit("-1\n", "100000\n"), None);
        assert_eq!(parse_v1_limit("250000\n", "100000\n"), Some(2.5));
        assert_eq!(adjust_cgroup_gomaxprocs(16, Some(14.23)), 15);
        assert_eq!(adjust_cgroup_gomaxprocs(16, Some(0.5)), 2);
        assert_eq!(adjust_cgroup_gomaxprocs(16, Some(64.0)), 16);
        assert_eq!(adjust_cgroup_gomaxprocs(16, None), 16);
    }

    /// Go `TestParseCPUCgroup` / `TestParseCPUMount`: v2 in a container's
    /// own namespace, v1 with a co-mounted cpu controller, and a mount that
    /// shows a subtree of the hierarchy.
    #[test]
    fn the_cpu_cgroup_directory() {
        assert_eq!(parse_cpu_cgroup("0::/\n"), Some((true, "/")));
        let v1 = "12:memory:/kubepods/pod1/c1\n5:cpu,cpuacct:/kubepods/pod1/c1\n0::/ignored\n";
        assert_eq!(parse_cpu_cgroup(v1), Some((false, "/kubepods/pod1/c1")));
        let v2_mount = "1262 1255 0:27 / /sys/fs/cgroup ro,nosuid,nodev,noexec,relatime - cgroup2 cgroup rw,nsdelegate\n";
        assert_eq!(parse_cpu_mount(v2_mount, true, "/").as_deref(), Some("/sys/fs/cgroup"));
        assert_eq!(parse_cpu_mount(v2_mount, true, "/app").as_deref(), Some("/sys/fs/cgroup/app"));
        let v1_mount = "30 25 0:26 /kubepods/pod1/c1 /sys/fs/cgroup/cpu,cpuacct rw,relatime - cgroup cgroup rw,cpu,cpuacct\n\
                        31 25 0:27 / /sys/fs/cgroup/memory rw - cgroup cgroup rw,memory\n";
        assert_eq!(
            parse_cpu_mount(v1_mount, false, "/kubepods/pod1/c1").as_deref(),
            Some("/sys/fs/cgroup/cpu,cpuacct")
        );
        assert_eq!(parse_cpu_mount(v1_mount, true, "/"), None);
    }
}
