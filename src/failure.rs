//! A failed job's `failure`: what went wrong, in a form a program can act
//! on, beside `error`, which says it for people.
//!
//! When jobcell ends a job itself (a timeout, an input it couldn't fetch, an
//! upload that failed, ...), the failure is jobcell's, with a code of its
//! own under the reserved `jobcell.` prefix ([`Code`]), set where the
//! failure happens. A job that fails on its own (a non-zero exit, `ok:
//! false` from a worker) may give one: `$JOB_FAILURE` (`failure.json` in its
//! work dir), or `failure` in a worker's reply ([`from_job`],
//! [`from_value`]). Either way it is informational only: nothing is retried
//! or resubmitted because of it.

use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value};

/// The longest code a job may give.
pub const MAX_CODE: usize = 64;
/// The deepest a job's failure may nest (its own object counted as one):
/// well inside serde_json's 128 levels, so the manifest that stores it, a
/// level further in, always reads back.
pub const MAX_DEPTH: usize = 64;
/// The prefix of jobcell's own codes, which no job may give.
pub const RESERVED: &str = "jobcell.";

/// Who gave a job's failure. Set by the server, never taken from a job.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum By {
    /// The job's own, given when it failed on its own.
    Job,
    /// jobcell's: it ended the job itself.
    Jobcell,
    /// A value a later version may set: treat it as unknown.
    // This version never sets one. It keeps one as it is: a manifest a
    // later jobcell wrote reads back (after a rollback, say) and is written
    // back the same.
    #[serde(untagged)]
    Other(String),
}

/// A failed job's `failure`: what went wrong, for programs (`error` says it
/// for people).
// Stored in the job's manifest as it is shown.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
pub struct Failure {
    pub by: By,
    /// Lowercase ASCII segments joined by dots, at most 64 characters.
    /// A code under `jobcell.` is jobcell's own; any other is the job's.
    pub code: String,
    /// Whether the same submit, unchanged, may succeed; `null` when that
    /// isn't known. Always written.
    #[serde(default)]
    pub retryable: Option<bool>,
    /// The job's message, if it gave one (jobcell's own failures have
    /// none: `error` says it).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// The job's, if it gave any: shown as given, never interpreted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<Map<String, Value>>,
}

/// A failure's `by`, `code` and `retryable`: what a webhook carries of a
/// failed job's (the rest, its message and details, is for `GET
/// /jobs/{id}`), and what an error carries of a refusal (see README,
/// Refusals).
#[derive(Serialize, Debug)]
#[cfg_attr(
    test,
    derive(schemars::JsonSchema),
    schemars(rename = "FailureSummary")
)]
pub struct Summary<'a> {
    pub by: &'a By,
    pub code: &'a str,
    /// Always written; `null` when that isn't known.
    pub retryable: Option<bool>,
}

impl Failure {
    pub fn summary(&self) -> Summary<'_> {
        Summary {
            by: &self.by,
            code: &self.code,
            retryable: self.retryable,
        }
    }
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
    /// Every code (the metrics' `code` labels, in this order).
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

/// A request the server refused, for programs: the `failure` beside an
/// error's `error`, `{"by": "jobcell", "code", "retryable"}`, as a failed
/// job's says it. These codes are never a job's (a refused request made
/// none), and they share the reserved `jobcell.` prefix.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// The queue is full (`MAX_QUEUED_JOBS`).
    QueueFull,
    /// The tenant has `MAX_QUEUED_JOBS_PER_TENANT` jobs queued already.
    TenantQueueFull,
    /// Too many jobs wait for their webhooks (`CALLBACK_MAX_PENDING`, or
    /// the tenant's share of it): a submit with a `callback_url`.
    WebhooksPending,
    /// A submit's `timeout_secs` is 0, or above `JOB_TIMEOUT_SECS`.
    TimeoutSecs,
    /// A query parameter that isn't valid (`wake`).
    Query,
    /// A submit's `labels` aren't valid.
    Labels,
    /// A `cursor` that isn't in the form the server gives.
    Cursor,
}

/// `by` in every refusal: jobcell's.
static JOBCELL: By = By::Jobcell;

impl Refusal {
    #[cfg(test)]
    pub const ALL: [Refusal; 7] = [
        Refusal::QueueFull,
        Refusal::TenantQueueFull,
        Refusal::WebhooksPending,
        Refusal::TimeoutSecs,
        Refusal::Labels,
        Refusal::Query,
        Refusal::Cursor,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Refusal::QueueFull => "jobcell.queue.full",
            Refusal::TenantQueueFull => "jobcell.queue.tenant_full",
            Refusal::WebhooksPending => "jobcell.queue.webhooks_pending",
            Refusal::TimeoutSecs => "jobcell.submit.timeout_secs",
            Refusal::Query => "jobcell.query.invalid",
            Refusal::Labels => "jobcell.submit.labels",
            Refusal::Cursor => "jobcell.query.cursor",
        }
    }

    /// The HTTP status it is answered with.
    pub fn status(self) -> u16 {
        match self {
            Refusal::QueueFull | Refusal::WebhooksPending => 503,
            Refusal::TenantQueueFull => 429,
            Refusal::TimeoutSecs | Refusal::Labels | Refusal::Query | Refusal::Cursor => 400,
        }
    }

    /// Whether the same request, unchanged, may be taken later: `false` for
    /// a request that must change.
    pub fn retryable(self) -> bool {
        match self {
            Refusal::QueueFull | Refusal::TenantQueueFull | Refusal::WebhooksPending => true,
            Refusal::TimeoutSecs | Refusal::Labels | Refusal::Query | Refusal::Cursor => false,
        }
    }

    /// The `Retry-After` it is answered with, in seconds, if any: a full
    /// queue's.
    pub fn retry_after(self) -> Option<&'static str> {
        match self {
            Refusal::QueueFull | Refusal::TenantQueueFull | Refusal::WebhooksPending => Some("60"),
            Refusal::TimeoutSecs | Refusal::Labels | Refusal::Query | Refusal::Cursor => None,
        }
    }

    /// Its `failure`: `by` jobcell, its code, and `retryable`.
    pub fn summary(self) -> Summary<'static> {
        Summary {
            by: &JOBCELL,
            code: self.as_str(),
            retryable: Some(self.retryable()),
        }
    }
}

/// Why jobcell ended a job: its code, and its `error`.
#[derive(Debug)]
pub struct Cause {
    pub code: Code,
    pub message: String,
}

/// A manifest's stored `failure`, read so it can never fail its manifest
/// (which the server would take for corrupt, and the janitor delete): one
/// that doesn't parse (a field of a later version's shape, say) is left out,
/// alone, and logged in fixed words. What is written is checked strictly
/// before it is stored; this is only the reading.
pub fn lenient<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Failure>, D::Error> {
    let Some(value) = Option::<Value>::deserialize(d)? else {
        return Ok(None);
    };
    match serde_json::from_value(value) {
        Ok(failure) => Ok(Some(failure)),
        Err(_) => {
            tracing::warn!("a manifest's stored failure doesn't read as one: it is left out");
            Ok(None)
        }
    }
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

/// A job's failure from `$JOB_FAILURE`'s bytes (see [`from_value`]).
pub fn from_job(bytes: &[u8]) -> Result<Failure, &'static str> {
    let value = serde_json::from_slice(bytes).map_err(|_| "it is not valid JSON")?;
    from_value(value)
}

/// A job's failure from JSON: an object with a `code` (lowercase ASCII
/// segments joined by dots, at most [`MAX_CODE`] characters, not under the
/// reserved `jobcell.` prefix), and optionally `retryable` (true, false or
/// null), `message` (a string) and `details` (an object). Other keys, `by`
/// included, are ignored: `by` is the server's to set. The error says why
/// in fixed words, never with any of the content (a serde error would
/// quote it).
pub fn from_value(value: Value) -> Result<Failure, &'static str> {
    if depth(&value) > MAX_DEPTH {
        return Err("it is nested more than 64 levels deep");
    }
    let Value::Object(mut map) = value else {
        return Err("it is not a JSON object");
    };
    let code = match map.remove("code") {
        Some(Value::String(code)) => code,
        None | Some(Value::Null) => return Err("it has no code"),
        Some(_) => return Err("its code is not a string"),
    };
    if !valid_code(&code) {
        return Err(BAD_CODE);
    }
    if code.starts_with(RESERVED) {
        return Err("its code starts with jobcell., which only jobcell gives");
    }
    let retryable = match map.remove("retryable") {
        None | Some(Value::Null) => None,
        Some(Value::Bool(b)) => Some(b),
        Some(_) => return Err("its retryable is not true, false or null"),
    };
    let message = match map.remove("message") {
        None | Some(Value::Null) => None,
        Some(Value::String(m)) => Some(m),
        Some(_) => return Err("its message is not a string"),
    };
    let details = match map.remove("details") {
        None | Some(Value::Null) => None,
        Some(Value::Object(d)) => Some(d),
        Some(_) => return Err("its details are not a JSON object"),
    };
    Ok(Failure {
        by: By::Job,
        code,
        retryable,
        message,
        details,
    })
}

const BAD_CODE: &str =
    "its code is not lowercase segments of a-z, 0-9 and _ joined by dots, at most 64 characters";

/// How deep `value`'s arrays and objects nest (a scalar is 0). Bounded by
/// what serde_json reads (128 levels), so the recursion is too.
fn depth(value: &Value) -> usize {
    match value {
        Value::Array(items) => 1 + items.iter().map(depth).max().unwrap_or(0),
        Value::Object(fields) => 1 + fields.values().map(depth).max().unwrap_or(0),
        _ => 0,
    }
}

/// `[a-z0-9_]+(\.[a-z0-9_]+)*`, at most [`MAX_CODE`] characters.
pub fn valid_code(code: &str) -> bool {
    code.len() <= MAX_CODE
        && code.split('.').all(|segment| {
            !segment.is_empty()
                && segment
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        })
}

/// Whether `value`, serialized, takes more than `max` bytes. Counted as it
/// is written, never held whole, and given up past `max`.
pub fn larger_than(value: &Value, max: usize) -> bool {
    struct Count {
        n: usize,
        max: usize,
    }
    impl std::io::Write for Count {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.n += buf.len();
            if self.n > self.max {
                return Err(std::io::Error::other("larger"));
            }
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    serde_json::to_writer(&mut Count { n: 0, max }, value).is_err()
}

#[cfg(test)]
mod job_tests {
    use super::*;
    use serde_json::json;

    /// What a job may give, and what is kept of it.
    #[test]
    fn a_job_s_failure_is_read_as_given() {
        let f = from_job(
            br#"{"code": "input.invalid", "retryable": false, "message": "line 3: bad header",
                 "details": {"line": 3, "nested": {"a": [1, 2]}}, "by": "jobcell", "extra": 1}"#,
        )
        .unwrap();
        assert_eq!(
            serde_json::to_value(&f).unwrap(),
            json!({"by": "job", "code": "input.invalid", "retryable": false,
                   "message": "line 3: bad header", "details": {"line": 3, "nested": {"a": [1, 2]}}})
        );
        // Only a code: `retryable` is unknown (null, and written); no
        // message or details.
        let f = from_job(br#"{"code": "a", "retryable": null, "message": null}"#).unwrap();
        assert_eq!(
            serde_json::to_value(&f).unwrap(),
            json!({"by": "job", "code": "a", "retryable": null})
        );
        let longest = "a".repeat(64);
        for code in [
            "a",
            "a_b.c9",
            "0",
            "x.y.z",
            &longest,
            "jobcell",
            "jobcellx.y",
        ] {
            assert!(from_value(json!({ "code": code })).is_ok(), "{code}");
        }
    }

    /// Anything else is refused, in fixed words that quote none of it.
    #[test]
    fn invalid_failures_are_refused_without_their_content() {
        let c = "jcfail-canary";
        let reserved = "its code starts with jobcell., which only jobcell gives";
        let cases: Vec<(String, &str)> = vec![
            (format!("{c} not json"), "it is not valid JSON"),
            (format!(r#"{{"code": "{c}"#), "it is not valid JSON"),
            (format!(r#"["{c}"]"#), "it is not a JSON object"),
            (format!(r#""{c}""#), "it is not a JSON object"),
            (format!(r#"{{"message": "{c}"}}"#), "it has no code"),
            (r#"{"code": null}"#.into(), "it has no code"),
            (r#"{"code": 5}"#.into(), "its code is not a string"),
            (r#"{"code": "jobcell.timeout"}"#.into(), reserved),
            (r#"{"code": "jobcell.input.not_found"}"#.into(), reserved),
            (
                format!(r#"{{"code": "x", "retryable": "{c}"}}"#),
                "its retryable is not true, false or null",
            ),
            (
                r#"{"code": "x", "retryable": 1}"#.into(),
                "its retryable is not true, false or null",
            ),
            (
                r#"{"code": "x", "message": 5}"#.into(),
                "its message is not a string",
            ),
            (
                format!(r#"{{"code": "x", "details": ["{c}"]}}"#),
                "its details are not a JSON object",
            ),
            (
                r#"{"code": "x", "details": "d"}"#.into(),
                "its details are not a JSON object",
            ),
        ];
        for (text, why) in cases {
            let got = from_job(text.as_bytes()).unwrap_err();
            assert_eq!(got, why, "{text}");
            assert!(!got.contains(c));
        }
        let longer = "a".repeat(65);
        for code in [
            "",
            "A",
            "Input.invalid",
            "a..b",
            ".a",
            "a.",
            "a-b",
            "a b",
            "a/b",
            "é",
            c,
            &longer,
            "a.\n",
        ] {
            assert_eq!(
                from_value(json!({ "code": code })),
                Err(BAD_CODE),
                "{code:?}"
            );
        }
        // Nesting past serde_json's limit is invalid JSON, not a crash.
        let deep = format!(
            r#"{{"code": "x", "details": {{"a": {}1{}}}}}"#,
            "[".repeat(10_000),
            "]".repeat(10_000)
        );
        assert_eq!(from_job(deep.as_bytes()), Err("it is not valid JSON"));
    }

    /// A failure nests at most 64 levels: a manifest that stores one that
    /// deep still reads back (serde_json reads 128), and one level more is
    /// refused (a failure of 127 levels reads alone but not in a manifest).
    #[test]
    fn a_failure_nests_at_most_64_levels() {
        let nested = |levels: usize| {
            let arrays = levels - 2;
            let text = format!(
                r#"{{"code": "deep.ok", "details": {{"a": {}1{}}}}}"#,
                "[".repeat(arrays),
                "]".repeat(arrays)
            );
            serde_json::from_str::<Value>(&text).unwrap()
        };
        assert_eq!(depth(&nested(64)), 64);
        let f = from_value(nested(64)).expect("64 levels");
        assert_eq!(
            from_value(nested(65)),
            Err("it is nested more than 64 levels deep")
        );
        let m = json!({
            "id": "test.x", "tenant": "t", "state": "failed", "params": null, "attempts": 1,
            "created_at": 1, "failure": f,
        });
        let back: crate::job::Manifest = serde_json::from_str(&m.to_string()).unwrap();
        assert_eq!(back.failure, Some(f));
    }

    #[test]
    fn sizes_are_counted_up_to_the_bound() {
        let v = json!({"code": "x", "message": "a".repeat(100)});
        let len = serde_json::to_vec(&v).unwrap().len();
        assert!(!larger_than(&v, len));
        assert!(larger_than(&v, len - 1));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `by` reads a value only a later version writes, and writes it back
    /// the same; its own two read and write as they are named.
    #[test]
    fn an_unknown_by_is_kept() {
        let f: Failure = serde_json::from_value(
            serde_json::json!({"by": "something_new", "code": "x", "retryable": null}),
        )
        .unwrap();
        assert_eq!(f.by, By::Other("something_new".into()));
        assert_eq!(serde_json::to_value(&f).unwrap()["by"], "something_new");
        for (by, name) in [(By::Job, "job"), (By::Jobcell, "jobcell")] {
            assert_eq!(serde_json::to_value(&by).unwrap(), name);
            assert_eq!(serde_json::from_value::<By>(name.into()).unwrap(), by);
        }
    }

    /// README.md, "Failures" and "Refusals": their tables list every code
    /// of jobcell's with its `retryable` (and a refusal's status), and no
    /// other.
    #[test]
    fn the_readme_lists_jobcell_s_codes() {
        let readme = include_str!("../README.md");
        let rows: Vec<&str> = readme
            .lines()
            .filter(|l| l.starts_with("| `jobcell."))
            .collect();
        assert_eq!(
            rows.len(),
            Code::ALL.len() + Refusal::ALL.len(),
            "{rows:#?}"
        );
        for code in Code::ALL {
            let retryable = code
                .retryable()
                .map_or_else(|| "null".to_string(), |b| b.to_string());
            let row = format!("| `{}` | `{retryable}` |", code.as_str());
            assert!(rows.iter().any(|r| r.starts_with(&row)), "{row}");
        }
        for refusal in Refusal::ALL {
            let row = format!(
                "| `{}` | `{}` | `{}` |",
                refusal.as_str(),
                refusal.status(),
                refusal.retryable()
            );
            assert!(rows.iter().any(|r| r.starts_with(&row)), "{row}");
        }
    }

    /// A refusal's code is jobcell's, distinct from every other, and no job
    /// may give it; its failure is `{by: jobcell, code, retryable}`.
    #[test]
    fn refusal_codes() {
        let mut seen: std::collections::HashSet<&str> =
            Code::ALL.iter().map(|c| c.as_str()).collect();
        for refusal in Refusal::ALL {
            let s = refusal.as_str();
            assert!(seen.insert(s), "{s} twice");
            assert!(s.starts_with("jobcell.") && valid_code(s), "{s}");
            assert!(from_value(serde_json::json!({ "code": s })).is_err(), "{s}");
            assert_eq!(
                serde_json::to_value(refusal.summary()).unwrap(),
                serde_json::json!({"by": "jobcell", "code": s, "retryable": refusal.retryable()})
            );
            assert!(matches!(refusal.status(), 400..=599), "{s}");
            // A refusal to retry later says when; one to change, never.
            assert_eq!(refusal.retry_after().is_some(), refusal.retryable(), "{s}");
        }
    }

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
            assert!(valid_code(s), "{s}");
            // No job may give it.
            assert!(from_value(serde_json::json!({ "code": s })).is_err(), "{s}");
            let f = code.because("why").failure();
            assert_eq!(
                (f.by, f.code.as_str(), f.retryable, f.message, f.details),
                (By::Jobcell, s, code.retryable(), None, None)
            );
        }
    }
}
