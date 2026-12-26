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

//! The request retries of Go's storage clients: `s3store/retry.go` and
//! `ossstore/retry.go` over `s3like/retry.go`, `gcs.go`'s `shouldRetry` with
//! the storage client's backoff, and `azblob.go`'s `getDefaultClientOptions`
//! with azcore's retry policy. Each attempt is signed and counted anew, as
//! the SDKs do.

use std::error::Error as StdError;
use std::future::Future;
use std::time::Duration;

use crate::error::Error;

/// Go `maxAttempts` of `s3store` and `ossstore`.
const MAX_ATTEMPTS: u32 = 20;
/// Go `azblobRetryTimes`.
const AZBLOB_RETRY_TIMES: u32 = 5;
/// azcore's default `RetryOptions.MaxRetryDelay`.
const AZBLOB_MAX_RETRY_DELAY: Duration = Duration::from_secs(60);
/// Go `gcs_extra.go`'s `defaultRetry`: the tries of one part's upload.
const GCS_PART_ATTEMPTS: u32 = 3;

/// Which Go client's rules a request is retried under.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Retryer {
    /// Go `s3store.newRetryer`.
    S3,
    /// Go `ossstore.newRetryer`.
    Oss,
    /// Go `GCSStorage`'s client: `WithErrorFunc(shouldRetry)` and
    /// `RetryAlways`, until the caller's context ends.
    Gcs,
    /// Go `xmlMPUPart.Upload`: a part again at once.
    GcsPart,
    /// Go `GCSWriter`'s other requests, sent once.
    GcsOnce,
    /// Go `getDefaultClientOptions`.
    Azure,
}

/// What the retry rules read of a response.
pub(crate) trait Reply {
    fn status(&self) -> u16;
    fn headers(&self) -> &http::HeaderMap;
}

impl Reply for reqwest::Response {
    fn status(&self) -> u16 {
        self.status().as_u16()
    }
    fn headers(&self) -> &http::HeaderMap {
        self.headers()
    }
}

impl Reply for http::Response<opendal::HttpBody> {
    fn status(&self) -> u16 {
        self.status().as_u16()
    }
    fn headers(&self) -> &http::HeaderMap {
        self.headers()
    }
}

/// A failed attempt; `cause` is the transport's error, `None` when the
/// request was never sent (a signing or credential failure).
pub(crate) trait Failure {
    fn cause(&self) -> Option<&(dyn StdError + 'static)>;
}

impl Failure for opendal::Error {
    fn cause(&self) -> Option<&(dyn StdError + 'static)> {
        self.source()
    }
}

/// A failed attempt of a request sent without `opendal`.
pub(crate) struct SendError {
    pub error: crate::Error,
    pub cause: Option<reqwest::Error>,
}

impl Failure for SendError {
    fn cause(&self) -> Option<&(dyn StdError + 'static)> {
        self.cause.as_ref().map(|e| e as _)
    }
}

impl From<crate::Error> for SendError {
    fn from(error: crate::Error) -> Self {
        Self { error, cause: None }
    }
}

impl From<SendError> for crate::Error {
    fn from(failed: SendError) -> Self {
        failed.error
    }
}

/// The texts of an error and its sources, in lower case.
fn chain_text(error: &(dyn StdError + 'static)) -> String {
    let mut text = String::new();
    let mut next = Some(error);
    while let Some(error) = next {
        text.push_str(&error.to_string().to_lowercase());
        text.push('\n');
        next = error.source();
    }
    text
}

/// A number in `[0, 1)` (Go `rand.Float64`).
fn rand_float64() -> f64 {
    (uuid::Uuid::new_v4().as_u128() as u32) as f64 / (f64::from(u32::MAX) + 1.0)
}

impl Retryer {
    /// The attempts one request may take; `None` has no limit.
    fn max_attempts(self) -> Option<u32> {
        match self {
            Self::S3 | Self::Oss => Some(MAX_ATTEMPTS),
            Self::Gcs => None,
            Self::GcsPart => Some(GCS_PART_ATTEMPTS),
            Self::GcsOnce => Some(1),
            Self::Azure => Some(AZBLOB_RETRY_TIMES + 1),
        }
    }

    /// The statuses that are tried again: AWS's
    /// `DefaultRetryableHTTPStatusCodes`, the OSS SDK's
    /// `HTTPStatusCodeRetryable`, `storage.ShouldRetry` with `shouldRetry`'s
    /// 401, and azcore's default `StatusCodes`.
    fn is_status_retryable(self, status: u16) -> bool {
        match self {
            Self::S3 => matches!(status, 500 | 502 | 503 | 504),
            Self::Oss => matches!(status, 401 | 408 | 429 | 500..),
            Self::Gcs => matches!(status, 401 | 408 | 429 | 500..=599),
            Self::GcsPart => status != 200,
            Self::GcsOnce => false,
            Self::Azure => matches!(status, 408 | 429 | 500 | 502 | 503 | 504),
        }
    }

    /// Go `s3like.Retryer.IsErrorRetryable` (over each SDK's connection
    /// check), `shouldRetry`, and azcore's rule that any transport error is
    /// tried again.
    fn is_error_retryable(self, error: &(dyn StdError + 'static)) -> bool {
        let text = chain_text(error);
        // Go `net.DNSError`: a name that does not exist is final.
        let temporary_dns = text.contains("temporary failure") || text.contains("try again");
        let dns = text.contains("dns error") && !temporary_dns;
        match self {
            Self::S3 | Self::Oss => !dns && !text.contains("connection refused"),
            Self::Gcs => {
                temporary_dns
                    || [
                        "connection refused",
                        "connection reset",
                        "broken pipe",
                        "connection closed",
                        "connection error",
                        "goaway",
                        "http2 error",
                        "unexpected eof",
                        "end of file",
                    ]
                    .iter()
                    .any(|retriable| text.contains(retriable))
            }
            Self::GcsPart | Self::Azure => true,
            Self::GcsOnce => false,
        }
    }

    /// The wait after the failed attempt number `attempt` (from 1).
    fn retry_delay(self, attempt: u32, headers: Option<&http::HeaderMap>) -> Duration {
        match self {
            // The SDKs' full jitter below 32 s, raised to 1 s by Go
            // `s3like.Retryer.RetryDelay`. AWS's waits the whole maximum
            // once the exponent passes it.
            Self::S3 | Self::Oss => {
                let delay = if self == Self::S3 && attempt > 5 {
                    32.0
                } else {
                    rand_float64() * f64::from(1u32 << attempt.min(5))
                };
                Duration::from_secs_f64(delay.max(1.0))
            }
            // Go `gax.Backoff.Pause`: up to 1 s, doubled up to 30 s.
            Self::Gcs => Duration::from_secs_f64(rand_float64() * f64::from(1u32 << (attempt - 1).min(5)).min(30.0)),
            Self::GcsPart | Self::GcsOnce => Duration::ZERO,
            // azcore `RetryAfter`, else `calcDelay`.
            Self::Azure => headers.and_then(retry_after).unwrap_or_else(|| {
                let factor = f64::from((1u32 << attempt.min(16)) - 1);
                Duration::from_secs_f64(factor * 0.8 * (rand_float64() / 2.0 + 0.8)).min(AZBLOB_MAX_RETRY_DELAY)
            }),
        }
    }

    /// Runs `attempt` until it succeeds, fails for good or has used its
    /// attempts; the last response or error is returned as it is.
    pub(crate) async fn run<R, E, F>(self, mut attempt: impl FnMut() -> F) -> Result<R, E>
    where
        R: Reply,
        E: Failure,
        F: Future<Output = Result<R, E>>,
    {
        let mut tried = 0;
        loop {
            let result = attempt().await;
            tried += 1;
            let retryable = match &result {
                Ok(reply) => self.is_status_retryable(reply.status()),
                Err(failed) => failed.cause().is_some_and(|cause| self.is_error_retryable(cause)),
            };
            if !retryable || self.max_attempts().is_some_and(|max| tried >= max) {
                return result;
            }
            let delay = self.retry_delay(tried, result.as_ref().ok().map(Reply::headers));
            // azcore gives up on a `Retry-After` past its maximum.
            if self == Self::Azure && delay > AZBLOB_MAX_RETRY_DELAY {
                return result;
            }
            drop(result);
            tokio::time::sleep(delay).await;
        }
    }

    /// [`Retryer::run`] for an `opendal` transport: a response still
    /// refused after the last attempt is an error that no caller tries again.
    pub(crate) async fn fetch<F>(
        self,
        attempt: impl FnMut() -> F,
    ) -> opendal::Result<http::Response<opendal::HttpBody>>
    where
        F: Future<Output = opendal::Result<http::Response<opendal::HttpBody>>>,
    {
        let exhausted = |status: u16| {
            let attempts = self.max_attempts().unwrap_or(1);
            opendal::Error::new(
                opendal::ErrorKind::Unexpected,
                format!("exceeded maximum number of attempts, {attempts}, HTTP {status}"),
            )
            .set_persistent()
        };
        match self.run(attempt).await {
            Ok(response) if self != Self::GcsPart && self.is_status_retryable(Reply::status(&response)) => {
                Err(exhausted(Reply::status(&response)))
            }
            Err(error) if error.is_temporary() => Err(error.set_persistent()),
            result => result,
        }
    }
}

/// Sends one attempt of a storage client's own request. The error names the
/// `service`, not the URL, which may hold a SAS.
pub(crate) async fn execute(
    http: &reqwest::Client,
    service: &str,
    request: http::Request<Vec<u8>>,
) -> Result<reqwest::Response, SendError> {
    let request =
        reqwest::Request::try_from(request).map_err(|_| Error::other(format!("{service}: invalid request")))?;
    http.execute(request).await.map_err(|cause| {
        let cause = cause.without_url();
        SendError { error: Error::other(format!("{service}: {cause}")), cause: Some(cause) }
    })
}

/// azcore `shared.RetryAfter`: the service's wait, from
/// `retry-after-ms`, `x-ms-retry-after-ms` or `Retry-After` (seconds or a
/// date).
fn retry_after(headers: &http::HeaderMap) -> Option<Duration> {
    let get = |name: &str| headers.get(name).and_then(|value| value.to_str().ok());
    for name in ["retry-after-ms", "x-ms-retry-after-ms"] {
        if let Some(ms) = get(name).and_then(|value| value.parse::<u64>().ok()).filter(|ms| *ms > 0) {
            return Some(Duration::from_millis(ms));
        }
    }
    let value = get("retry-after")?;
    if let Ok(seconds) = value.parse::<u64>() {
        return (seconds > 0).then(|| Duration::from_secs(seconds));
    }
    let until = chrono::DateTime::parse_from_rfc2822(value).ok()?;
    (until.to_utc() - chrono::Utc::now()).to_std().ok().filter(|wait| !wait.is_zero())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// AWS `DefaultRetryableHTTPStatusCodes`, the OSS SDK's
    /// `HTTPStatusCodeRetryable`, `storage.ShouldRetry` / Go `shouldRetry`,
    /// and azcore's `setDefaults`.
    #[test]
    fn retryable_statuses_are_each_sdks() {
        let of = |retryer: Retryer| {
            (100..600).filter(|status| retryer.is_status_retryable(*status)).collect::<Vec<u16>>()
        };
        assert_eq!(of(Retryer::S3), [500, 502, 503, 504]);
        assert_eq!(of(Retryer::Oss), [401, 408, 429].into_iter().chain(500..600).collect::<Vec<_>>());
        assert_eq!(of(Retryer::Gcs), [401, 408, 429].into_iter().chain(500..600).collect::<Vec<_>>());
        assert_eq!(of(Retryer::Azure), [408, 429, 500, 502, 503, 504]);
        assert!(of(Retryer::GcsOnce).is_empty());
    }

    /// Go `s3like.Retryer.IsErrorRetryable` (`TestS3TiDBRetryer...`): a reset
    /// connection is tried again, a refused one is not; GCS and Azure try a
    /// refused one again.
    #[test]
    fn refused_connections_are_final_only_for_s3_and_oss() {
        let reset = std::io::Error::other("read: connection reset by peer");
        let refused = std::io::Error::other("tcp connect error: Connection refused (os error 61)");
        for retryer in [Retryer::S3, Retryer::Oss, Retryer::Gcs, Retryer::Azure] {
            assert!(retryer.is_error_retryable(&reset), "{retryer:?}");
            let s3_like = matches!(retryer, Retryer::S3 | Retryer::Oss);
            assert_eq!(retryer.is_error_retryable(&refused), !s3_like, "{retryer:?}");
        }
    }

    /// Go `s3like.Retryer.RetryDelay`: at least one second, at most 32.
    #[test]
    fn s3_delays_stay_between_one_and_thirty_two_seconds() {
        for attempt in 1..20 {
            let delay = Retryer::S3.retry_delay(attempt, None);
            assert!(delay >= Duration::from_secs(1) && delay <= Duration::from_secs(32), "{attempt}: {delay:?}");
        }
        assert_eq!(Retryer::S3.retry_delay(6, None), Duration::from_secs(32));
    }
}
