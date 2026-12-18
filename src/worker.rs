//! Persistent workers (`JOB_MODE=worker`): `MAX_CONCURRENT_JOBS` long-lived
//! processes of `JOB_COMMAND` that load their expensive state once (say, a
//! model into GPU memory) and then run job after job.
//!
//! The protocol is JSON lines:
//!
//! ```text
//! worker -> server  {"ready": true}            once, when it can take jobs
//! server -> worker  {"id": …, "params": "/scratch/…/params.json", …}   one job
//! worker -> server  {"ok": true} | {"ok": false, "error": "why"}       its outcome
//! ```
//!
//! A failed job's reply may carry its `failure` too (`{"ok": false, "error":
//! "why", "failure": {"code": …}}`), as a one-shot job writes `$JOB_FAILURE`.
//!
//! A job request carries the same paths the per-job mode passes as env vars
//! (`params`, `input_dir`, `output_dir`, `progress`, `error_file`, `work_dir`)
//! plus `id`, `tenant` and `attempt`. A worker runs one job at a time.
//!
//! Stdout lines that aren't protocol messages are treated as log output, so a
//! library printing to stdout can't derail the protocol. Stderr is the log:
//! while a job runs, both go to its `job.log`. A worker that is killed
//! (cancel, timeout) or dies is replaced by a fresh one.

use std::fs::File;
use std::io::Write;
use std::path::Path;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};

/// Where a worker's log lines go while it runs a job.
type LogSink = Arc<Mutex<Option<File>>>;

pub struct Worker {
    pub slot: usize,
    child: Child,
    stdin: ChildStdin,
    stdout: Lines<BufReader<ChildStdout>>,
    log: LogSink,
}

/// One job, as sent to a worker.
#[derive(Serialize)]
pub struct Request<'a> {
    pub id: &'a str,
    pub tenant: &'a str,
    pub attempt: u32,
    pub work_dir: &'a Path,
    pub params: &'a Path,
    pub input_dir: &'a Path,
    pub output_dir: &'a Path,
    pub progress: &'a Path,
    pub error_file: &'a Path,
    /// The job's W3C trace context, if it has one (a one-shot job's
    /// `TRACEPARENT` and `TRACESTATE`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub traceparent: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tracestate: Option<&'a str>,
}

#[derive(Deserialize)]
struct Message {
    #[serde(default)]
    ready: bool,
    ok: Option<bool>,
    #[serde(default)]
    error: Option<String>,
    /// Not read with the reply (serde would refuse the whole reply for a
    /// `failure` nested past its limit): read on its own, after.
    #[serde(skip)]
    failure: ReplyFailure,
}

/// A failed job's `failure`, as its reply carried it. It is read apart from
/// the reply, so no `failure` keeps the reply itself from being read: the
/// reply is read as it always was, its unknown keys passed over.
#[derive(Default)]
pub enum ReplyFailure {
    /// No `failure`, or `null`.
    #[default]
    Absent,
    /// Any JSON, for the engine to check.
    Given(serde_json::Value),
    /// It can't be read: nested past serde_json's 128 levels, or given twice.
    Unreadable,
}

/// A reply's `failure` alone.
#[derive(Deserialize)]
struct FailureOnly {
    #[serde(default)]
    failure: Option<serde_json::Value>,
}

/// How a job on a worker ended.
pub enum Reply {
    Ok,
    /// `ok: false`, its `error` and `failure` if it gave them.
    Failed {
        error: Option<String>,
        failure: ReplyFailure,
    },
    /// The worker exited (or its stdout closed) before answering.
    Died(String),
}

impl Worker {
    /// Start a worker and wait until it reports ready (or `timeout`).
    pub async fn start(
        command: &Path,
        scratch: &Path,
        slot: usize,
        timeout: Duration,
        user: Option<crate::isolation::JobUser>,
    ) -> Result<Worker, String> {
        let mut cmd = Command::new(command);
        cmd.current_dir(scratch)
            .env("JOB_WORKER_SLOT", slot.to_string())
            // A worker serves many jobs: each job's trace context comes with
            // its request, never from the server's environment.
            .env_remove("TRACEPARENT")
            .env_remove("TRACESTATE")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            // Own process group, so killing it takes its children too.
            .process_group(0)
            .kill_on_drop(true);
        crate::isolation::scrub_env(&mut cmd);
        if let Some(user) = user {
            user.apply(&mut cmd);
        }
        let mut child = cmd
            .spawn()
            .map_err(|e| format!("starting {}: {e}", command.display()))?;
        if user.is_some()
            && let Err(e) = crate::isolation::check_job_caps(child.id().unwrap_or(0))
        {
            let _ = child.kill().await;
            return Err(format!("worker {slot}: {e}"));
        }
        let stdin = child.stdin.take().expect("piped");
        let stdout = BufReader::new(child.stdout.take().expect("piped")).lines();
        let stderr = BufReader::new(child.stderr.take().expect("piped")).lines();
        let log: LogSink = Arc::new(Mutex::new(None));
        tokio::spawn(forward(stderr, slot, log.clone()));
        let mut worker = Worker {
            slot,
            child,
            stdin,
            stdout,
            log,
        };

        let ready = async {
            loop {
                match worker.next_message().await {
                    Some(m) if m.ready => return Ok(()),
                    Some(_) => continue,
                    None => return Err(worker.exit_reason().await),
                }
            }
        };
        match tokio::time::timeout(timeout, ready).await {
            Ok(Ok(())) => {
                tracing::info!(worker = slot, pid = worker.pid(), "worker ready");
                Ok(worker)
            }
            Ok(Err(e)) => Err(format!("worker {slot} exited before it was ready: {e}")),
            Err(_) => {
                worker.kill().await;
                Err(format!(
                    "worker {slot} was not ready within {}s",
                    timeout.as_secs()
                ))
            }
        }
    }

    pub fn pid(&self) -> u32 {
        self.child.id().unwrap_or(0)
    }

    /// Send a job; its log lines go to `log` until [`Worker::finish`].
    pub async fn send(&mut self, request: &Request<'_>, log: File) -> Result<(), String> {
        *self.log.lock().unwrap() = Some(log);
        let mut line = serde_json::to_vec(request).expect("request serializes");
        line.push(b'\n');
        self.stdin
            .write_all(&line)
            .await
            .map_err(|e| format!("sending the job to worker {}: {e}", self.slot))?;
        self.stdin
            .flush()
            .await
            .map_err(|e| format!("sending the job to worker {}: {e}", self.slot))
    }

    /// Wait for the outcome of the job just sent.
    pub async fn reply(&mut self) -> Reply {
        loop {
            match self.next_message().await {
                Some(Message { ok: Some(true), .. }) => return Reply::Ok,
                Some(Message {
                    ok: Some(false),
                    error,
                    failure,
                    ..
                }) => return Reply::Failed { error, failure },
                Some(_) => continue,
                None => return Reply::Died(self.exit_reason().await),
            }
        }
    }

    /// Stop routing log lines to the finished job's log.
    pub fn finish(&self) {
        if let Some(mut file) = self.log.lock().unwrap().take() {
            let _ = file.flush();
        }
    }

    /// SIGTERM the worker's process group, SIGKILL after a grace period, and
    /// wait until it has exited (a failed signal is logged; see
    /// `engine::signal_job`).
    pub async fn kill(&mut self) {
        if let Some(pid) = self.child.id() {
            crate::engine::signal_job(pid, libc::SIGTERM);
            if tokio::time::timeout(Duration::from_secs(10), self.child.wait())
                .await
                .is_err()
            {
                crate::engine::signal_job(pid, libc::SIGKILL);
                let _ = self.child.wait().await;
            } else {
                crate::engine::signal_job(pid, libc::SIGKILL);
            }
        }
        self.finish();
    }

    /// The next protocol message on stdout; other lines go to the log.
    /// `None` once stdout closes.
    async fn next_message(&mut self) -> Option<Message> {
        loop {
            let line = self.stdout.next_line().await.ok().flatten()?;
            let trimmed = line.trim();
            if trimmed.starts_with('{')
                && let Ok(mut message) = serde_json::from_str::<Message>(trimmed)
                && (message.ready || message.ok.is_some())
            {
                if message.ok == Some(false) {
                    message.failure = match serde_json::from_str::<FailureOnly>(trimmed) {
                        Ok(FailureOnly {
                            failure: None | Some(serde_json::Value::Null),
                        }) => ReplyFailure::Absent,
                        Ok(FailureOnly { failure: Some(v) }) => ReplyFailure::Given(v),
                        Err(_) => ReplyFailure::Unreadable,
                    };
                }
                return Some(message);
            }
            write_log(&self.log, self.slot, &line);
        }
    }

    async fn exit_reason(&mut self) -> String {
        match tokio::time::timeout(Duration::from_secs(5), self.child.wait()).await {
            Ok(Ok(status)) => format!("worker exited with {status}"),
            Ok(Err(e)) => format!("worker lost: {e}"),
            Err(_) => {
                self.kill().await;
                "worker closed its output and was killed".into()
            }
        }
    }
}

async fn forward(
    mut lines: Lines<BufReader<tokio::process::ChildStderr>>,
    slot: usize,
    log: LogSink,
) {
    while let Ok(Some(line)) = lines.next_line().await {
        write_log(&log, slot, &line);
    }
}

/// Append to the running job's log if there is one, else the server's log.
fn write_log(sink: &LogSink, slot: usize, line: &str) {
    let mut guard = sink.lock().unwrap();
    match guard.as_mut() {
        Some(file) => {
            let _ = writeln!(file, "{line}");
        }
        None => tracing::info!(worker = slot, "{line}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A job's request carries its trace context when it has one, and no
    /// trace keys when it hasn't (as the request was before them).
    #[test]
    fn a_request_carries_the_job_s_trace_context() {
        let p = Path::new("/scratch/x");
        let request = |traceparent, tracestate| Request {
            id: "test.x",
            tenant: "t",
            attempt: 1,
            work_dir: p,
            params: p,
            input_dir: p,
            output_dir: p,
            progress: p,
            error_file: p,
            traceparent,
            tracestate,
        };
        let tp = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        let with = serde_json::to_value(request(Some(tp), Some("a=b"))).unwrap();
        assert_eq!(
            (with["traceparent"].as_str(), with["tracestate"].as_str()),
            (Some(tp), Some("a=b"))
        );
        let without = serde_json::to_value(request(None, None)).unwrap();
        assert!(without.get("traceparent").is_none() && without.get("tracestate").is_none());
    }
}
