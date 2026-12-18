//! `GET /metrics`: this instance's counters, in the Prometheus text format
//! (0.0.4), written here by hand: a few atomics, no dependency.
//!
//! Every label takes a few fixed values (a state, one of jobcell's own
//! codes, an outcome), never a job's id, tenant, label or a code a job
//! gave, so the number of series stays the same however many jobs run.
//! Counters count from the server's start, as Prometheus expects.

use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use crate::failure::{By, Code, Failure, Refusal};
use crate::job::JobState;

/// Duration buckets, in seconds: a second to a day.
const BUCKETS: [f64; 14] = [
    1.0, 5.0, 15.0, 30.0, 60.0, 120.0, 300.0, 600.0, 1800.0, 3600.0, 7200.0, 14400.0, 28800.0,
    86400.0,
];

/// A failed job's `code` label: jobcell's own codes, then these two.
const JOB_GAVE_ONE: &str = "job";
const NO_FAILURE: &str = "none";

/// The refusals counted (a submit the queue had no room for).
const REFUSALS: [Refusal; 3] = [
    Refusal::QueueFull,
    Refusal::TenantQueueFull,
    Refusal::WebhooksPending,
];

#[derive(Default)]
struct Counter(AtomicU64);

impl Counter {
    fn add(&self, n: u64) {
        self.0.fetch_add(n, Ordering::Relaxed);
    }

    fn get(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

/// A histogram of durations: a count per bucket (not cumulative; summed
/// when written), the count and the sum (in microseconds).
#[derive(Default)]
struct Histogram {
    buckets: [Counter; BUCKETS.len()],
    count: Counter,
    sum_micros: Counter,
}

impl Histogram {
    fn observe(&self, d: Duration) {
        let secs = d.as_secs_f64();
        if let Some(i) = BUCKETS.iter().position(|&le| secs <= le) {
            self.buckets[i].add(1);
        }
        self.count.add(1);
        self.sum_micros
            .add(u64::try_from(d.as_micros()).unwrap_or(u64::MAX));
    }
}

/// How a webhook attempt went (`result`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Attempt {
    /// A `2xx`.
    Delivered,
    /// Anything else that is retried (or given up when out of attempts).
    Failed,
    /// `410 Gone`.
    Gone,
    /// Not sent: refused before it went (the allowlist, a rotated key, too
    /// old).
    Refused,
}

impl Attempt {
    const ALL: [Attempt; 4] = [
        Attempt::Delivered,
        Attempt::Failed,
        Attempt::Gone,
        Attempt::Refused,
    ];

    fn name(self) -> &'static str {
        match self {
            Attempt::Delivered => "delivered",
            Attempt::Failed => "failed",
            Attempt::Gone => "gone",
            Attempt::Refused => "refused",
        }
    }
}

/// Where a job's output bytes went (`to`).
#[derive(Clone, Copy, Debug)]
pub enum Output {
    /// A result, into the server's bucket.
    Bucket,
    /// A declared output, to the caller's URL.
    Caller,
}

/// The counters. Each `record_*` is a few relaxed atomic adds.
#[derive(Default)]
pub struct Metrics {
    submitted: Counter,
    refused: [Counter; REFUSALS.len()],
    finished: [Counter; 3],
    /// jobcell's codes in `Code::ALL`'s order, then `job`, then `none`.
    failed: [Counter; FAILURE_LABELS],
    queue_wait: Histogram,
    run: Histogram,
    upload: Histogram,
    attempts: [Counter; 4],
    /// Deliveries ended: delivered, failed.
    deliveries: [Counter; 2],
    input_bytes: Counter,
    output_bytes: [Counter; 2],
}

/// jobcell's codes, a job's own, none.
const FAILURE_LABELS: usize = 17;

/// What `GET /metrics` reads of the engine's state when it is written.
pub struct Gauges {
    pub queued: usize,
    pub running: usize,
    pub slots: usize,
    pub max_queued: usize,
    pub idle_workers: Option<usize>,
}

impl Metrics {
    /// A job accepted (not an idempotent replay).
    pub fn record_submitted(&self) {
        self.submitted.add(1);
    }

    /// A submit refused for want of room.
    pub fn record_refused(&self, refusal: Refusal) {
        if let Some(i) = REFUSALS.iter().position(|r| *r == refusal) {
            self.refused[i].add(1);
        }
    }

    /// A job that reached a final state, and, failed, its failure's code:
    /// one of jobcell's, `job` for any a job gave, `none` without.
    pub fn record_finished(&self, state: JobState, failure: Option<&Failure>) {
        let i = match state {
            JobState::Succeeded => 0,
            JobState::Failed => 1,
            JobState::Cancelled => 2,
            _ => return,
        };
        self.finished[i].add(1);
        if state == JobState::Failed {
            self.failed[failure_label(failure)].add(1);
        }
    }

    pub fn record_queue_wait(&self, d: Duration) {
        self.queue_wait.observe(d);
    }

    pub fn record_run(&self, d: Duration) {
        self.run.observe(d);
    }

    pub fn record_upload(&self, d: Duration) {
        self.upload.observe(d);
    }

    pub fn record_attempt(&self, attempt: Attempt) {
        let i = Attempt::ALL
            .iter()
            .position(|a| *a == attempt)
            .expect("listed");
        self.attempts[i].add(1);
    }

    /// Deliveries that ended: `delivered` of them delivered, `failed`
    /// given up.
    pub fn record_deliveries(&self, delivered: u64, failed: u64) {
        self.deliveries[0].add(delivered);
        self.deliveries[1].add(failed);
    }

    pub fn record_input_bytes(&self, n: u64) {
        self.input_bytes.add(n);
    }

    pub fn record_output_bytes(&self, to: Output, n: u64) {
        self.output_bytes[to as usize].add(n);
    }

    /// The text `GET /metrics` serves.
    pub fn render(&self, g: &Gauges) -> String {
        let mut out = String::new();
        let mut gauge = |name: &str, help: &str, value: usize| {
            head(&mut out, name, help, "gauge");
            let _ = writeln!(out, "{name} {value}");
        };
        gauge(
            "jobcell_jobs_queued",
            "Jobs waiting for a slot (the queue's depth).",
            g.queued,
        );
        gauge(
            "jobcell_jobs_running",
            "Jobs running, or uploading their results.",
            g.running,
        );
        gauge(
            "jobcell_slots",
            "Jobs that can run at once (MAX_CONCURRENT_JOBS).",
            g.slots,
        );
        gauge(
            "jobcell_queue_capacity",
            "Jobs that may wait beyond the running ones (MAX_QUEUED_JOBS).",
            g.max_queued,
        );
        if let Some(idle) = g.idle_workers {
            gauge(
                "jobcell_idle_workers",
                "Workers ready for a job (JOB_MODE=worker).",
                idle,
            );
        }
        head(
            &mut out,
            "jobcell_build_info",
            "The server's version.",
            "gauge",
        );
        let _ = writeln!(
            out,
            "jobcell_build_info{{version=\"{}\"}} 1",
            env!("CARGO_PKG_VERSION")
        );

        counter(
            &mut out,
            "jobcell_jobs_submitted_total",
            "Jobs accepted (idempotent replays aside).",
        );
        let _ = writeln!(out, "jobcell_jobs_submitted_total {}", self.submitted.get());
        counter(
            &mut out,
            "jobcell_submits_refused_total",
            "Submits refused for want of room, by refusal code.",
        );
        for (r, c) in REFUSALS.iter().zip(&self.refused) {
            let _ = writeln!(
                out,
                "jobcell_submits_refused_total{{code=\"{}\"}} {}",
                r.as_str(),
                c.get()
            );
        }
        counter(
            &mut out,
            "jobcell_jobs_finished_total",
            "Jobs that reached a final state, by state.",
        );
        for (state, c) in ["succeeded", "failed", "cancelled"]
            .iter()
            .zip(&self.finished)
        {
            let _ = writeln!(
                out,
                "jobcell_jobs_finished_total{{state=\"{state}\"}} {}",
                c.get()
            );
        }
        counter(
            &mut out,
            "jobcell_jobs_failed_total",
            "Failed jobs, by failure code: jobcell's own, job (any code a job gave), none.",
        );
        for (i, c) in self.failed.iter().enumerate() {
            let _ = writeln!(
                out,
                "jobcell_jobs_failed_total{{code=\"{}\"}} {}",
                label_of(i),
                c.get()
            );
        }

        histogram(
            &mut out,
            "jobcell_job_queue_wait_seconds",
            "From a job's submit (or its re-queue after a restart) to taking a slot.",
            &self.queue_wait,
        );
        histogram(
            &mut out,
            "jobcell_job_run_seconds",
            "From taking a slot to the end of its command: its inputs fetched, its command run.",
            &self.run,
        );
        histogram(
            &mut out,
            "jobcell_job_upload_seconds",
            "From the end of a job's command to the end of its uploads: results, outputs, log.",
            &self.upload,
        );

        counter(
            &mut out,
            "jobcell_webhook_attempts_total",
            "Webhook attempts, by result.",
        );
        for (a, c) in Attempt::ALL.iter().zip(&self.attempts) {
            let _ = writeln!(
                out,
                "jobcell_webhook_attempts_total{{result=\"{}\"}} {}",
                a.name(),
                c.get()
            );
        }
        counter(
            &mut out,
            "jobcell_webhook_deliveries_total",
            "Webhook deliveries that ended: delivered, or failed (given up).",
        );
        for (status, c) in ["delivered", "failed"].iter().zip(&self.deliveries) {
            let _ = writeln!(
                out,
                "jobcell_webhook_deliveries_total{{status=\"{status}\"}} {}",
                c.get()
            );
        }

        counter(
            &mut out,
            "jobcell_input_bytes_total",
            "Bytes of inputs fetched.",
        );
        let _ = writeln!(out, "jobcell_input_bytes_total {}", self.input_bytes.get());
        counter(
            &mut out,
            "jobcell_output_bytes_total",
            "Bytes of results uploaded: to the server's bucket, or a declared output to the caller.",
        );
        for (to, c) in ["bucket", "caller"].iter().zip(&self.output_bytes) {
            let _ = writeln!(out, "jobcell_output_bytes_total{{to=\"{to}\"}} {}", c.get());
        }
        out
    }
}

/// A failure's `code` label's index (see `Metrics::failed`).
fn failure_label(failure: Option<&Failure>) -> usize {
    match failure {
        None => FAILURE_LABELS - 1,
        Some(f) if f.by == By::Jobcell => Code::ALL
            .iter()
            .position(|c| c.as_str() == f.code)
            .unwrap_or(FAILURE_LABELS - 2),
        Some(_) => FAILURE_LABELS - 2,
    }
}

fn label_of(i: usize) -> &'static str {
    match i {
        i if i < Code::ALL.len() => Code::ALL[i].as_str(),
        i if i == FAILURE_LABELS - 2 => JOB_GAVE_ONE,
        _ => NO_FAILURE,
    }
}

const _: () = assert!(Code::ALL.len() + 2 == FAILURE_LABELS);

fn head(out: &mut String, name: &str, help: &str, kind: &str) {
    let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} {kind}");
}

fn counter(out: &mut String, name: &str, help: &str) {
    head(out, name, help, "counter");
}

fn histogram(out: &mut String, name: &str, help: &str, h: &Histogram) {
    head(out, name, help, "histogram");
    let mut cumulative = 0;
    for (le, c) in BUCKETS.iter().zip(&h.buckets) {
        cumulative += c.get();
        let _ = writeln!(out, "{name}_bucket{{le=\"{le}\"}} {cumulative}");
    }
    let _ = writeln!(out, "{name}_bucket{{le=\"+Inf\"}} {}", h.count.get());
    let _ = writeln!(out, "{name}_sum {}", h.sum_micros.get() as f64 / 1e6);
    let _ = writeln!(out, "{name}_count {}", h.count.get());
}

#[cfg(test)]
mod tests {
    use super::*;

    fn gauges() -> Gauges {
        Gauges {
            queued: 3,
            running: 2,
            slots: 2,
            max_queued: 100,
            idle_workers: None,
        }
    }

    /// Every line is a comment or `name{labels} value`; every series has
    /// its HELP and TYPE first; label values are fixed words.
    #[test]
    fn the_text_is_prometheus_text() {
        let m = Metrics::default();
        m.record_finished(JobState::Failed, None);
        let text = m.render(&gauges());
        let mut typed = Vec::new();
        for line in text.lines() {
            if let Some(rest) = line.strip_prefix("# TYPE ") {
                let (name, kind) = rest.split_once(' ').unwrap();
                assert!(["gauge", "counter", "histogram"].contains(&kind), "{line}");
                typed.push(name.to_string());
                continue;
            }
            if line.starts_with("# HELP ") {
                continue;
            }
            let (series, value) = line.rsplit_once(' ').expect(line);
            assert!(value.parse::<f64>().is_ok(), "{line}");
            let name = series.split('{').next().unwrap();
            assert!(
                typed.iter().any(|t| name == t
                    || name
                        .strip_prefix(t.as_str())
                        .is_some_and(|s| ["_bucket", "_sum", "_count"].contains(&s))),
                "{line}: no TYPE before it"
            );
            assert!(
                name.bytes().all(|b| b.is_ascii_lowercase() || b == b'_')
                    && name.starts_with("jobcell_"),
                "{name}"
            );
            if let Some(labels) = series.strip_prefix(name).filter(|l| !l.is_empty()) {
                let inner = labels
                    .strip_prefix('{')
                    .and_then(|l| l.strip_suffix('}'))
                    .expect(line);
                let (key, value) = inner.split_once('=').expect(line);
                assert!(key.bytes().all(|b| b.is_ascii_lowercase()), "{line}");
                let value = value
                    .strip_prefix('"')
                    .and_then(|v| v.strip_suffix('"'))
                    .expect(line);
                assert!(
                    value
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"._+".contains(&b)),
                    "{line}"
                );
            }
        }
        assert!(text.contains("jobcell_jobs_queued 3\n"));
        assert!(text.contains("jobcell_jobs_running 2\n"));
        assert!(text.contains("jobcell_slots 2\n"));
        assert!(text.contains("jobcell_queue_capacity 100\n"));
        assert!(
            !text.contains("jobcell_idle_workers"),
            "only in worker mode"
        );
        assert!(text.contains("jobcell_jobs_failed_total{code=\"none\"} 1\n"));
        assert!(text.contains(&format!(
            "jobcell_build_info{{version=\"{}\"}} 1\n",
            env!("CARGO_PKG_VERSION")
        )));
    }

    #[test]
    fn histograms_are_cumulative_with_a_sum_and_a_count() {
        let m = Metrics::default();
        for secs in [0.5, 1.0, 4.0, 7200.0, 100_000.0] {
            m.record_run(Duration::from_secs_f64(secs));
        }
        let text = m.render(&gauges());
        for (le, n) in [
            ("1", 2),
            ("5", 3),
            ("3600", 3),
            ("7200", 4),
            ("86400", 4),
            ("+Inf", 5),
        ] {
            let line = format!("jobcell_job_run_seconds_bucket{{le=\"{le}\"}} {n}\n");
            assert!(text.contains(&line), "{line}");
        }
        assert!(
            text.contains("jobcell_job_run_seconds_sum 107205.5\n"),
            "{text}"
        );
        assert!(text.contains("jobcell_job_run_seconds_count 5\n"));
        assert!(text.contains("jobcell_job_queue_wait_seconds_count 0\n"));
    }

    /// A failed job's code is one of jobcell's, or `job` for whatever a
    /// job gave (so a job can't add a series), or `none`.
    #[test]
    fn failure_codes_are_bounded() {
        let m = Metrics::default();
        let jobs = |code: &str| Failure {
            by: By::Job,
            code: code.into(),
            retryable: None,
            message: None,
            details: None,
        };
        for i in 0..50 {
            m.record_finished(JobState::Failed, Some(&jobs(&format!("tool.exit_{i}"))));
        }
        m.record_finished(
            JobState::Failed,
            Some(&Code::Timeout.because("x").failure()),
        );
        m.record_finished(JobState::Succeeded, None);
        m.record_finished(JobState::Cancelled, None);
        let text = m.render(&gauges());
        assert!(text.contains("jobcell_jobs_failed_total{code=\"job\"} 50\n"));
        assert!(text.contains("jobcell_jobs_failed_total{code=\"jobcell.timeout\"} 1\n"));
        assert!(!text.contains("tool.exit"));
        let series = text
            .lines()
            .filter(|l| l.starts_with("jobcell_jobs_failed_total{"))
            .count();
        assert_eq!(series, Code::ALL.len() + 2);
        assert!(text.contains("jobcell_jobs_finished_total{state=\"failed\"} 51\n"));
        assert!(text.contains("jobcell_jobs_finished_total{state=\"succeeded\"} 1\n"));
        assert!(text.contains("jobcell_jobs_finished_total{state=\"cancelled\"} 1\n"));
        // Webhooks, bytes, refusals.
        m.record_attempt(Attempt::Gone);
        m.record_deliveries(2, 1);
        m.record_input_bytes(10);
        m.record_output_bytes(Output::Caller, 7);
        m.record_refused(Refusal::TenantQueueFull);
        m.record_refused(Refusal::TimeoutSecs);
        let text = m.render(&gauges());
        for line in [
            "jobcell_webhook_attempts_total{result=\"gone\"} 1",
            "jobcell_webhook_deliveries_total{status=\"delivered\"} 2",
            "jobcell_webhook_deliveries_total{status=\"failed\"} 1",
            "jobcell_input_bytes_total 10",
            "jobcell_output_bytes_total{to=\"caller\"} 7",
            "jobcell_output_bytes_total{to=\"bucket\"} 0",
            "jobcell_submits_refused_total{code=\"jobcell.queue.tenant_full\"} 1",
        ] {
            assert!(text.contains(&format!("{line}\n")), "{line}");
        }
        assert!(
            !text.contains("timeout_secs"),
            "only room refusals are counted"
        );
    }
}
