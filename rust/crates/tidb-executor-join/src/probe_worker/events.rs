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

//! The probe stage owns its receiver and disconnects it on close. Standalone
//! workers take a caller-owned channel and must also listen for close on send.

use super::{ExecError, ProbeWorkerEvent, Receiver, Sender, StatementMemory, Stop, TryRecvError};
use crossbeam_channel::select_biased;
use tidb_goruntime::chan;

pub(crate) enum Events {
    Stage(chan::Sender<ProbeWorkerEvent>),
    Direct(Sender<ProbeWorkerEvent>),
}

impl From<chan::Sender<ProbeWorkerEvent>> for Events {
    fn from(events: chan::Sender<ProbeWorkerEvent>) -> Self {
        Self::Stage(events)
    }
}

pub(super) fn killed(memory: &StatementMemory) -> Stop {
    match memory.check() {
        Err(error) => error.into(),
        Ok(()) => Stop::Error(ExecError::internal(
            "probe kill event without a kill reason",
        )),
    }
}

impl Events {
    pub(super) fn error(&self, close: &Receiver<()>, worker_id: usize, error: ExecError) {
        let event = ProbeWorkerEvent::Error { worker_id, error };
        match self {
            Self::Stage(tx) => {
                let _ = tx.send(event);
            }
            Self::Direct(tx) => select_biased! {
                recv(close) -> _ => {},
                send(tx, event) -> _ => {},
            },
        }
    }

    pub(super) fn send(
        &self,
        event: ProbeWorkerEvent,
        close: &Receiver<()>,
        memory: &StatementMemory,
        kill: &Receiver<()>,
    ) -> Result<(), Stop> {
        match self {
            Self::Stage(tx) => {
                if !matches!(close.try_recv(), Err(TryRecvError::Empty)) {
                    return Err(Stop::Closed);
                }
                if !matches!(kill.try_recv(), Err(TryRecvError::Empty)) {
                    return Err(killed(memory));
                }
                tx.send(event).map_err(|_| Stop::Closed)
            }
            Self::Direct(tx) => select_biased! {
                recv(close) -> _ => Err(Stop::Closed),
                recv(kill) -> _ => Err(killed(memory)),
                send(tx, event) -> result => result.map_err(|_| Stop::Closed),
            },
        }
    }
}
