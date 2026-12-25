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

//! A call whose server answered before it had the whole request
//! (issue #190). Such a server then closes the stream, and h2 refuses what
//! the client still writes. grpc-go takes a write to a finished stream as
//! the end of the stream and reports what the server said.

use bytes::Bytes;
use hyper::Response;
use tonic::Status;

use super::unavailable;

/// Why a request body was not sent whole.
#[derive(Debug)]
pub(super) enum Unsent {
    /// The body itself failed: the call fails with its status.
    Body(Status),
    /// The stream took no more of it: the server or the connection closed it.
    Refused(h2::Error),
}

impl Unsent {
    /// Closes the stream if the write was refused for another reason than a
    /// closed stream (data of 2 GiB), so the response never waits for more.
    pub(super) fn refused(error: h2::Error, send: &mut h2::SendStream<Bytes>) -> Self {
        send.send_reset(h2::Reason::CANCEL);
        Self::Refused(error)
    }
}

/// What the server said on a stream that refused a write: its response, or
/// its reset. A lost connection stays unavailable, so the call can be tried
/// again. This does not wait for the peer: the stream is closed.
pub(super) async fn answer(
    refused: h2::Error,
    response: h2::client::ResponseFuture,
) -> Result<Response<h2::RecvStream>, Status> {
    response.await.map_err(|error| {
        if error.is_reset() && error.is_remote() {
            Status::from_error(error.into())
        } else {
            unavailable(format_args!("{error} (the request was not sent whole: {refused})"))
        }
    })
}

#[cfg(test)]
#[path = "early_response_tests.rs"]
mod tests;
