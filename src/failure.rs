//! A failed job's `failure`: what went wrong, in a form a program can act
//! on, beside `error`, which says it for people.
//!
//! When jobcell ends a job itself (a timeout, an input it couldn't fetch, an
//! upload that failed, ...), the failure is jobcell's, with a code of its
//! own under the reserved `jobcell.` prefix ([`Code`]), set where the
//! failure happens. It is informational only: nothing is retried or
//! resubmitted because of it.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// Who gave a job's failure. Set by the server, never taken from a job.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum By {
    /// The job's own, given when it failed on its own.
    Job,
    /// jobcell's: it ended the job itself.
    Jobcell,
}

/// A failed job's `failure`, as stored in its manifest and shown by
/// `GET /jobs/{id}`: `{"by", "code", "retryable", "message", "details"}`.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Failure {
    pub by: By,
    pub code: String,
    /// Whether the same submit, unchanged, may succeed: `None` (`null`)
    /// when that isn't known. Always written.
    #[serde(default)]
    pub retryable: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// Stored and shown as given, never interpreted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<Map<String, Value>>,
}

/// jobcell's own failure codes, each with its `retryable`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Code {
    /// The job ran past `JOB_TIMEOUT_SECS` (its inputs and its command).
    Timeout,
    /// Server restarts interrupted it `MAX_ATTEMPTS` times.
    Interrupted,
    /// Its command couldn't be started, or its worker handed the job.
    StartFailed,
    /// Its worker exited (or closed its output) before answering.
    WorkerDied,
    /// Its params (or its log) couldn't be written to its work dir.
    Params,
    /// An input's URL answered `404` or `410`.
    InputNotFound,
    /// An input's URL answered another status that isn't retried.
    InputRefused,
    /// Its inputs are larger than `MAX_INPUT_BYTES`.
    InputTooLarge,
    /// An input still couldn't be fetched after retries: a network error,
    /// a `5xx` or `429`, a stall, a short body.
    InputUnreachable,
    /// The caller's store refused a declared output: a status that isn't
    /// retried, or an answer the server can't use.
    UploadRefused,
    /// A result or a declared output is larger than where it goes takes.
    UploadTooLarge,
    /// An upload still failed after retries: a network error, a `5xx` or
    /// `429`, a stall (the caller's store or the server's bucket).
    UploadUnreachable,
    /// The command succeeded without writing a declared output.
    UploadMissingOutput,
    /// The upload phase ran past `UPLOAD_TIMEOUT_SECS`.
    UploadTimeout,
    /// Anything else on the server's side.
    Internal,
}

impl Code {
    #[cfg(test)]
    pub const ALL: [Code; 15] = [
        Code::Timeout,
        Code::Interrupted,
        Code::StartFailed,
        Code::WorkerDied,
        Code::Params,
        Code::InputNotFound,
        Code::InputRefused,
        Code::InputTooLarge,
        Code::InputUnreachable,
        Code::UploadRefused,
        Code::UploadTooLarge,
        Code::UploadUnreachable,
        Code::UploadMissingOutput,
        Code::UploadTimeout,
        Code::Internal,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Code::Timeout => "jobcell.timeout",
            Code::Interrupted => "jobcell.interrupted",
            Code::StartFailed => "jobcell.start_failed",
            Code::WorkerDied => "jobcell.worker_died",
            Code::Params => "jobcell.params",
            Code::InputNotFound => "jobcell.input.not_found",
            Code::InputRefused => "jobcell.input.refused",
            Code::InputTooLarge => "jobcell.input.too_large",
            Code::InputUnreachable => "jobcell.input.unreachable",
            Code::UploadRefused => "jobcell.upload.refused",
            Code::UploadTooLarge => "jobcell.upload.too_large",
            Code::UploadUnreachable => "jobcell.upload.unreachable",
            Code::UploadMissingOutput => "jobcell.upload.missing_output",
            Code::UploadTimeout => "jobcell.upload.timeout",
            Code::Internal => "jobcell.internal",
        }
    }

    /// `Some(false)`: the submit itself must change (its input, its
    /// outputs). `Some(true)`: the cause was passing (the network, a
    /// store's `5xx`). `None`: jobcell can't tell.
    pub fn retryable(self) -> Option<bool> {
        match self {
            Code::InputNotFound
            | Code::InputRefused
            | Code::InputTooLarge
            | Code::UploadRefused
            | Code::UploadTooLarge => Some(false),
            Code::InputUnreachable | Code::UploadUnreachable => Some(true),
            Code::Timeout
            | Code::Interrupted
            | Code::StartFailed
            | Code::WorkerDied
            | Code::Params
            | Code::UploadMissingOutput
            | Code::UploadTimeout
            | Code::Internal => None,
        }
    }

    /// The cause of a failure with this code; `message` becomes the job's
    /// `error`, word for word.
    pub fn because(self, message: impl Into<String>) -> Cause {
        Cause {
            code: self,
            message: message.into(),
        }
    }
}

/// Why jobcell ended a job: its code, and its `error`.
#[derive(Debug)]
pub struct Cause {
    pub code: Code,
    pub message: String,
}

impl Cause {
    /// The failure jobcell records: its code and `retryable`, no message
    /// (that is `error`) and no details.
    pub fn failure(&self) -> Failure {
        Failure {
            by: By::Jobcell,
            code: self.code.as_str().to_string(),
            retryable: self.code.retryable(),
            message: None,
            details: None,
        }
    }
}

impl std::fmt::Display for Cause {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each code is distinct, under the reserved prefix, at most 64
    /// characters, and lowercase segments joined by dots; its failure is
    /// jobcell's, with no message or details.
    #[test]
    fn jobcell_s_codes() {
        let mut seen = std::collections::HashSet::new();
        for code in Code::ALL {
            let s = code.as_str();
            assert!(seen.insert(s), "{s} twice");
            assert!(s.starts_with("jobcell.") && s.len() <= 64, "{s}");
            assert!(
                s.split('.').all(|seg| !seg.is_empty()
                    && seg
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')),
                "{s}"
            );
            let f = code.because("why").failure();
            assert_eq!(
                (f.by, f.code.as_str(), f.retryable, f.message, f.details),
                (By::Jobcell, s, code.retryable(), None, None)
            );
        }
    }
}
