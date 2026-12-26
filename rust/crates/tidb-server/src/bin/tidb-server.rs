// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Executable entry point for the bounded read-only Rust SQL node.

// Go's runtime owns its own allocator; the node's statement path is
// allocation-heavy, so the binary runs on jemalloc like production TiKV.
use tidb_jemalloc as _;

use std::process::ExitCode;

use tidb_server::{run_configured_node, NodeConfigError};

fn runtime_exit_code<E: std::fmt::Display>(result: Result<(), E>) -> ExitCode {
    match result {
        // Go `main`: `exitCodeForSignal(sig)`, the shutdown signal's.
        Ok(()) => ExitCode::from(tidb_server::shutdown_signal::exit_code()),
        Err(error) => {
            eprintln!("tidb-server startup/runtime failure: {error}");
            ExitCode::FAILURE
        }
    }
}

fn main() -> ExitCode {
    // First of all, while this is the only thread: the program's code moves
    // onto huge pages (Linux). A failure leaves it as it was.
    if let Err(reason) = tidb_goruntime::huge_text::back_text_with_huge_pages() {
        eprintln!("the program's code stays on small pages: {reason}");
    }
    // Growing the table of open files later stops every thread that opens one.
    if let Err(error) = tidb_goruntime::fd_table::grow() {
        eprintln!("the table of open files grows as it is needed: {error}");
    }
    // The heap takes huge pages when a client logs in; idle, it would only
    // keep more memory resident.
    tidb_goruntime::huge_text::hold_huge_heap();
    // First, before any thread exists: Go's background work runs on growable
    // goroutine stacks, and this gives every thread the same headroom.
    tidb_worker_stack::install_as_default_thread_stack();
    // Go's runtime records its start, which `time.Now()` measures from.
    tidb_monotime::mark_process_start();
    // One monotonic clock for TiDB and its client, before either reads it:
    // the goroutine runtime's (the time-stamp counter where the kernel keeps
    // time by it).
    tikv_client::util::monotonic::set_nanotime_source(tidb_goruntime::proc::nanotime);
    // Go's package `init`s, which run before `main`.
    tidb_planner::init();
    // Go failpoint's package `init`: a bad `GO_FAILPOINTS` prints and exits 1.
    if let Err(error) = tidb_failpoint::init_from_env() {
        println!("{error}");
        return ExitCode::from(1);
    }
    let arguments = std::env::args().collect::<Vec<_>>();
    // Go `initFlagSet`: `fset.Parse`, then `-help` prints the usage and exits.
    let flags = match tidb_server::parse_main_flags(arguments.clone()) {
        Ok(flags) => flags,
        Err(error) => {
            eprintln!("{error}");
            eprint!("{}", tidb_server::node_config_help_text());
            return ExitCode::from(2);
        }
    };
    if flags.help {
        eprint!("{}", tidb_server::node_config_help_text());
        return ExitCode::SUCCESS;
    }
    // Go `main`: `tidb-server [-redact=...] collect-log <input> [<output>]`
    // de-redacts a log file and exits.
    if flags.args.first().map(String::as_str) == Some("collect-log") && flags.args.len() > 1 {
        let output = flags.args.get(2).map_or("-", String::as_str);
        return match tidb_redact::de_redact_file(flags.redact.unwrap_or(false), &flags.args[1], output) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("{error}");
                ExitCode::from(2)
            }
        };
    }
    if flags.version {
        return match tidb_server::initialize_versions_for_display(arguments) {
            Ok(()) => {
                println!("{}", tidb_printer::get_tidb_info());
                ExitCode::SUCCESS
            }
            Err(error) => {
                eprintln!("tidb-server configuration failure: {error}");
                ExitCode::from(2)
            }
        };
    }
    // Not in Go: the scheduler's per-keyspace SQL CPU is reported, never
    // charged; any other `TIDB_SQL_CPU_RU` (`enforce` included) stops here.
    if let Err(error) = tidb_session::domain::resource_groups_controller::check_sql_cpu_ru_env() {
        eprintln!("tidb-server configuration failure: {error}");
        return ExitCode::from(2);
    }
    match tidb_server::parse_node_config(arguments) {
        Ok(config) => {
            if !config.affinity_cpus.is_empty() {
                if let Err(error) = tidb_sys_linux::set_affinity(&config.affinity_cpus) {
                    eprintln!("set cpu affinity failure: {error}");
                    return ExitCode::FAILURE;
                }
            }
            // Go `main`: the kernel-type checks, then in standby mode the
            // wait for activation, which rewrites the configuration.
            if let Err(message) = tidb_server::standby_node::install_and_check_kernel_config(&config) {
                eprintln!("{message}");
                return ExitCode::SUCCESS;
            }
            let activated = match tidb_server::standby_node::wait_for_activate_if_standby(
                flags.starter_additional_params.as_deref().unwrap_or_default(),
            ) {
                Ok(activated) => activated,
                Err(error) => {
                    eprintln!("tidb-server startup/runtime failure: {error}");
                    return ExitCode::FAILURE;
                }
            };
            let starter = tidb_config_deploymode::is_starter();
            if starter {
                let metadata = tidb_server::standby_node::standby_controller()
                    .and_then(|controller| controller.activation_metadata())
                    .unwrap_or_default();
                if let Err(error) = tidb_server::standby_node::prepare_keyspace_observability_for_starter(
                    &metadata.into_iter().collect(),
                ) {
                    eprintln!("tidb-server startup/runtime failure: {error}");
                    return ExitCode::FAILURE;
                }
            }
            // Both rewrite the global configuration.
            let config = if activated || starter {
                match tidb_server::standby_node::activated_node_config(&config) {
                    Ok(config) => config,
                    Err(error) => {
                        eprintln!("tidb-server configuration failure: {error}");
                        return ExitCode::from(2);
                    }
                }
            } else {
                config
            };
            let result = run_configured_node(config);
            // Go's deferred `standbyController.EndStandby(err)`: a failure
            // before the server is created still answers the activate caller.
            if let Some(controller) = tidb_server::standby_node::standby_controller() {
                controller.end_standby(result.as_ref().err().map(ToString::to_string));
            }
            runtime_exit_code(result)
        }
        Err(NodeConfigError::HelpRequested) => {
            eprint!("{}", tidb_server::node_config_help_text());
            ExitCode::SUCCESS
        }
        Err(NodeConfigError::ConfigCheckSucceeded) => {
            println!("config check successful");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("tidb-server configuration failure: {error}");
            ExitCode::from(2)
        }
    }
}

#[cfg(test)]
mod tests {
    // `cmd/tidb-server/main_test.go` (343 lines), dispositioned test by
    // test:
    // * `TestExitCodeForSignal` — TRANSCREATED in
    //   `crate::shutdown_signal`, whose handler is also the WIRING: a
    //   SIGINT-started shutdown exits 130 live.
    // * `TestSetVersionByConfig{InNextGen,InvalidNextGenReleaseVersion,
    //   NormalizeLegacyPlaceholderForNextGen}` — Go's own suite SKIPS all
    //   three on the classic kernel, which is the kernel this port builds
    //   ("Kernel Type"=Classic); skipped here for the same reason.
    // * `TestOverrideConfigKeyspaceActivateMode`, `TestInitDeployMode`,
    //   `TestCreateMgrClientRequiresPodIdentityInStarter`,
    //   `TestSetupKeyspaceObservabilityForStarter{,SkipsNonTiKV}` —
    //   nextgen keyspace/starter infrastructure, out of the ported scope
    //   by name.
    // * `TestRunMain` — the coverage-server harness, not a behavior test.
    // * `TestSetGlobalVars` — TRANSCREATED in part in
    //   `crate::set_global_vars` (port/socket/isolation-engines legs plus
    //   the registry defaults); the instance-scope promotion leg stays with
    //   `setInstanceVar`, named there.
    use super::*;

    #[test]
    fn runtime_failure_is_a_nonzero_process_result() {
        assert_eq!(
            runtime_exit_code(Err("injected shutdown failure")),
            ExitCode::FAILURE
        );
    }
}
