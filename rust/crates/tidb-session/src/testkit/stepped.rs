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

//! Go `pkg/testkit/stepped.go`: a test kit whose command runs in the
//! background and stops at the session's break points
//! (`pkg/util/breakpoint`) until the foreground continues it.

use std::sync::mpsc::{sync_channel, Receiver, RecvTimeoutError, SyncSender};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tidb_context::ValueStoreContext as _;

use super::{TestKit, TkResult};

/// Go `defaultChanTimeout`.
const DEFAULT_CHAN_TIMEOUT: Duration = Duration::from_secs(10);

/// Go `steppedTestKitMsg` from the background command: `msgTpCmdStopOnBreakPoint`
/// or `msgTpCmdDone` (with the kit back, or `errCommandRunFailed`).
enum CommandMsg {
    StopOnBreakPoint(String),
    Done(Option<(TestKit, Option<TkResult>)>),
}

/// The background half of a running command.
struct RunningCommand {
    /// Go `ch1`: foreground to background (`msgTpCmdContinue`).
    to_command: SyncSender<()>,
    /// Go `ch2`: background to foreground.
    from_command: Receiver<CommandMsg>,
}

/// Go `SteppedTestKit`: the test kit that can run stepped commands.
pub struct SteppedTestKit {
    /// The connection, lent to the running command's thread.
    tk: Option<TestKit>,
    running: Option<RunningCommand>,
    /// Go `breakPoints`: the break points to stop at.
    break_points: Vec<String>,
    /// Go `cmdStopAt`: the break point the current command stopped at.
    cmd_stop_at: String,
    /// Go `cmdResult`: the result of the latest command.
    cmd_result: Option<TkResult>,
}

impl SteppedTestKit {
    /// Go `NewSteppedTestKit(t, store)`, over a connection the caller opened
    /// on the store (`tk.new_tk()`).
    #[must_use]
    pub fn new(tk: TestKit) -> Self {
        Self {
            tk: Some(tk),
            running: None,
            break_points: Vec::new(),
            cmd_stop_at: String::new(),
            cmd_result: None,
        }
    }

    /// Go `ExpectIdle`: no command is running.
    pub fn expect_idle(&self) {
        assert_eq!("", self.cmd_stop_at);
    }

    /// Go `ExpectStopOnBreakPoint`.
    pub fn expect_stop_on_break_point(&self, break_point: &str) {
        assert_eq!(break_point, self.cmd_stop_at);
    }

    /// Go `ExpectStopOnAnyBreakPoint`.
    pub fn expect_stop_on_any_break_point(&self) {
        assert_ne!("", self.cmd_stop_at);
    }

    /// Go `SetBreakPoints`.
    pub fn set_break_points(&mut self, break_points: &[&str]) {
        self.break_points = break_points
            .iter()
            .map(|point| (*point).to_owned())
            .collect();
    }

    /// Go `handleCommandMsg`.
    fn handle_command_msg(&mut self) {
        let running = self.running.as_ref().expect("a command is running");
        let msg = match running.from_command.recv_timeout(DEFAULT_CHAN_TIMEOUT) {
            Ok(msg) => msg,
            Err(RecvTimeoutError::Timeout) => panic!("send msg timeout"),
            Err(RecvTimeoutError::Disconnected) => panic!("internal command failed"),
        };
        match msg {
            CommandMsg::Done(done) => {
                self.cmd_stop_at.clear();
                self.running = None;
                let Some((tk, result)) = done else {
                    panic!("internal command failed");
                };
                self.tk = Some(tk);
                self.cmd_result = result;
            }
            CommandMsg::StopOnBreakPoint(break_point) => {
                assert_ne!("", break_point);
                self.cmd_stop_at = break_point;
            }
        }
    }

    /// Go `beforeCommand`.
    fn before_command(&mut self) {
        self.expect_idle();
        self.cmd_result = None;
    }

    /// Go `steppedCommand`: `command` runs on the kit in the background
    /// with the break points enabled, until it stops at one or finishes.
    fn stepped_command(
        &mut self,
        command: impl FnOnce(&mut TestKit) -> Option<TkResult> + Send + 'static,
    ) -> &mut Self {
        self.before_command();
        let mut tk = self.tk.take().expect("no command is running");
        let (to_command, command_rx) = sync_channel::<()>(0);
        let (command_tx, from_command) = sync_channel::<CommandMsg>(0);
        let break_points = self.break_points.clone();
        std::thread::spawn(move || {
            let notify_tx = command_tx.clone();
            let continue_rx = Mutex::new(command_rx);
            // Go `notifyBreakPointAndWait`.
            let notify: Arc<dyn Fn(String) + Send + Sync + 'static> =
                Arc::new(move |break_point: String| {
                    notify_tx
                        .send_timeout_compat(CommandMsg::StopOnBreakPoint(break_point))
                        .expect("send msg timeout");
                    continue_rx
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .recv_timeout(DEFAULT_CHAN_TIMEOUT)
                        .expect("recv continue timeout");
                });
            tk.session().set_value(
                tidb_breakpoint::NOTIFY_BREAK_POINT_FUNC_KEY,
                Box::new(notify),
            );
            let guards: Vec<_> = break_points
                .iter()
                .map(|point| {
                    tidb_failpoint::enable_for_test(
                        &format!("github.com/pingcap/tidb/pkg/util/breakpoint/{point}"),
                        "return",
                    )
                })
                .collect();
            let outcome =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| command(&mut tk)));
            tk.session()
                .clear_value(tidb_breakpoint::NOTIFY_BREAK_POINT_FUNC_KEY);
            drop(guards);
            let done = outcome.ok().map(|result| (tk, result));
            let _ = command_tx.send_timeout_compat(CommandMsg::Done(done));
        });
        self.running = Some(RunningCommand {
            to_command,
            from_command,
        });
        self.handle_command_msg();
        self
    }

    /// Go `Continue`: continues the current command.
    pub fn continue_(&mut self) -> &mut Self {
        self.expect_stop_on_any_break_point();
        let running = self.running.as_ref().expect("a command is running");
        running
            .to_command
            .send_timeout_compat(())
            .expect("send msg timeout");
        self.handle_command_msg();
        self
    }

    /// Go `SteppedMustExec`.
    pub fn stepped_must_exec(&mut self, sql: &str) -> &mut Self {
        let sql = sql.to_owned();
        self.stepped_command(move |tk| {
            tk.must_exec(&sql);
            None
        })
    }

    /// Go `SteppedMustQuery`.
    pub fn stepped_must_query(&mut self, sql: &str) -> &mut Self {
        let sql = sql.to_owned();
        self.stepped_command(move |tk| Some(tk.must_query(&sql)))
    }

    /// Go `MustExec`.
    pub fn must_exec(&mut self, sql: &str) {
        self.before_command();
        self.tk
            .as_mut()
            .expect("no command is running")
            .must_exec(sql);
    }

    /// Go `MustQuery`.
    pub fn must_query(&mut self, sql: &str) -> TkResult {
        self.before_command();
        let result = self
            .tk
            .as_mut()
            .expect("no command is running")
            .must_query(sql);
        self.cmd_result = Some(result.clone());
        result
    }

    /// Go `GetQueryResult`: the query result of the latest command.
    pub fn get_query_result(&self) -> &TkResult {
        self.expect_idle();
        self.cmd_result
            .as_ref()
            .expect("the latest command returned no query result")
    }
}

/// Go's `select` on the channel or `time.After(defaultChanTimeout)`.
trait SendTimeout<T> {
    fn send_timeout_compat(&self, value: T) -> Result<(), String>;
}

impl<T> SendTimeout<T> for SyncSender<T> {
    fn send_timeout_compat(&self, value: T) -> Result<(), String> {
        let deadline = std::time::Instant::now() + DEFAULT_CHAN_TIMEOUT;
        let mut value = value;
        loop {
            match self.try_send(value) {
                Ok(()) => return Ok(()),
                Err(std::sync::mpsc::TrySendError::Disconnected(_)) => {
                    return Err("channel closed".to_owned())
                }
                Err(std::sync::mpsc::TrySendError::Full(back)) => {
                    if std::time::Instant::now() >= deadline {
                        return Err("send msg timeout".to_owned());
                    }
                    value = back;
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        }
    }
}
