//! Demo job (the default `JOB_COMMAND`). It's written in Rust because the
//! runtime image is distroless and has no shell.
//!
//! Contract with jobcell:
//!   cwd / $JOB_WORK_DIR  scratch dir on the block-storage volume (deleted afterwards)
//!   $JOB_PARAMS          path to params.json (the "params" from POST /jobs)
//!   $JOB_INPUT_DIR       the submitted "inputs", fetched before the job starts
//!   $JOB_OUTPUT_DIR      everything written here (recursively) is uploaded as a result
//!   $JOB_PROGRESS        write JSON here (atomically) to report progress, e.g.
//!                        {"message": ..., "done": 2, "total": 5, "unit": "seconds"}
//!   $JOB_ERROR_FILE      on failure, a one-line explanation for the API's `error`
//!   $JOB_FAILURE         on failure, JSON for the API's `failure`: a code of the job's
//!                        own, whether submitting again may help, and details
//!   $JOB_ID, $JOB_TENANT, $JOB_ATTEMPT
//!   stdout/stderr        captured to job.log, downloadable via log_url
//!   exit 0 = success; anything else = failed. SIGTERM on cancel/timeout.
//!
//! With JOB_MODE=worker the same binary runs as a persistent worker: it says
//! `{"ready":true}` on stdout, then reads one job per line on stdin (the
//! paths above as JSON fields) and answers `{"ok":true}` or
//! `{"ok":false,"error":"...","failure":{...}}`. Logs go to stderr.
//!
//! Params (all optional): {"size_mb": 64, "files": 3, "sleep": 5, "fail": false}
//! `fail` is true, or a number standing for the exit status of a tool the job
//! ran, which it maps to a failure code (`tool_failure`).
//! It also logs the size and SHA-256 of every input.

use std::io::{BufWriter, Write};
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use aws_lc_rs::digest::{Context, SHA256, digest};

fn env(name: &str) -> Result<String, String> {
    std::env::var(name).map_err(|_| format!("{name} not set (run me via jobcell)"))
}

/// Why a job failed: `error`, a line for people, and `failure`, for
/// programs (`$JOB_FAILURE`, or `failure` in a worker's reply).
struct Failed {
    error: String,
    failure: serde_json::Value,
}

impl Failed {
    /// A failure with a code of the job's own (lowercase segments joined by
    /// dots, never under `jobcell.`), whether the same submit may succeed
    /// (`None`: can't tell), and details for the caller.
    fn new(
        error: impl Into<String>,
        code: &str,
        retryable: Option<bool>,
        details: serde_json::Value,
    ) -> Self {
        Failed {
            error: error.into(),
            failure: serde_json::json!({ "code": code, "retryable": retryable, "details": details }),
        }
    }
}

/// Anything else that went wrong (an I/O error, say): the job can't tell
/// whether it would pass.
impl From<String> for Failed {
    fn from(error: String) -> Self {
        Failed::new(error, "demo.error", None, serde_json::json!({}))
    }
}

/// What a tool's exit status means as a failure code, here by sysexits.h,
/// which many tools follow: the code, and whether submitting again may help.
fn tool_failure(status: u64) -> (&'static str, Option<bool>) {
    match status {
        64 | 65 => ("input.invalid", Some(false)), // EX_USAGE, EX_DATAERR
        66 => ("input.missing", Some(false)),      // EX_NOINPUT
        69 | 75 => ("tool.unavailable", Some(true)), // EX_UNAVAILABLE, EX_TEMPFAIL
        _ => ("tool.failed", None),
    }
}

fn num(params: &serde_json::Value, key: &str, default: u64) -> Result<u64, Failed> {
    match params.get(key) {
        None | Some(serde_json::Value::Null) => Ok(default),
        Some(v) => v.as_u64().ok_or_else(|| {
            Failed::new(
                format!("param {key:?} must be a non-negative integer, got {v}"),
                "input.invalid",
                Some(false),
                serde_json::json!({ "param": key }),
            )
        }),
    }
}

/// One job's paths and identity, from env vars (one-shot) or a request line (worker).
#[derive(serde::Deserialize)]
struct Job {
    id: String,
    tenant: String,
    attempt: u32,
    params: PathBuf,
    input_dir: PathBuf,
    output_dir: PathBuf,
    progress: PathBuf,
    error_file: PathBuf,
    /// `$JOB_FAILURE`, one-shot only: a worker replies with its failure.
    #[serde(default)]
    failure: Option<PathBuf>,
}

impl Job {
    fn from_env() -> Result<Self, String> {
        Ok(Job {
            id: env("JOB_ID")?,
            tenant: env("JOB_TENANT")?,
            attempt: env("JOB_ATTEMPT")?
                .parse()
                .map_err(|_| "JOB_ATTEMPT is not a number")?,
            params: env("JOB_PARAMS")?.into(),
            input_dir: env("JOB_INPUT_DIR")?.into(),
            output_dir: env("JOB_OUTPUT_DIR")?.into(),
            progress: env("JOB_PROGRESS")?.into(),
            error_file: env("JOB_ERROR_FILE")?.into(),
            failure: std::env::var_os("JOB_FAILURE").map(PathBuf::from),
        })
    }
}

/// Logs go to stderr: in worker mode stdout carries the protocol.
macro_rules! say {
    ($($t:tt)*) => { eprintln!($($t)*) };
}

fn run(job: &Job) -> Result<(), Failed> {
    let id = &job.id;
    let out_dir = &job.output_dir;
    let raw = std::fs::read(&job.params).map_err(|e| format!("reading params: {e}"))?;
    let params: serde_json::Value =
        serde_json::from_slice(&raw).map_err(|e| format!("params: {e}"))?;

    say!("job {id} (tenant {}, attempt {})", job.tenant, job.attempt);
    say!("params: {params}");

    {
        let dir = &job.input_dir;
        let mut inputs: Vec<_> = std::fs::read_dir(dir)
            .map_err(|e| format!("{}: {e}", dir.display()))?
            .flatten()
            .collect();
        inputs.sort_by_key(|e| e.file_name());
        for entry in inputs {
            let bytes = std::fs::read(entry.path())
                .map_err(|e| format!("{}: {e}", entry.path().display()))?;
            say!(
                "input {:?}: {} bytes, sha256 {}",
                entry.file_name(),
                bytes.len(),
                hex::encode(digest(&SHA256, &bytes))
            );
        }
    }

    // `fail`: true (a tool's exit status 1) or a tool's non-zero exit status.
    let status = match params.get("fail") {
        Some(serde_json::Value::Bool(true)) => Some(1),
        Some(v) => v.as_u64().filter(|&n| n != 0),
        None => None,
    };
    if let Some(status) = status {
        let (code, retryable) = tool_failure(status);
        let details = serde_json::json!({ "exit_status": status });
        return Err(Failed::new("failing on purpose", code, retryable, details));
    }
    let size_mb = num(&params, "size_mb", 64)?;
    let files = num(&params, "files", 3)?;
    let sleep = num(&params, "sleep", 5)?;

    say!("simulating work for {sleep}s");
    for s in 0..sleep {
        progress(&job.progress, "simulating work", s, sleep);
        std::thread::sleep(Duration::from_secs(1));
    }

    // xorshift64*: fast, incompressible-enough filler; seeded per file.
    let mut chunk = vec![0u8; 1 << 20];
    for i in 1..=files {
        let name = format!("result-{i}.bin");
        say!("writing {name} ({size_mb} MiB)");
        let file =
            std::fs::File::create(out_dir.join(&name)).map_err(|e| format!("{name}: {e}"))?;
        let mut w = BufWriter::new(file);
        let mut hasher = Context::new(&SHA256);
        let mut state = 0x9E37_79B9_7F4A_7C15u64 ^ i ^ (id.len() as u64);
        for _ in 0..size_mb {
            for word in chunk.as_chunks_mut::<8>().0 {
                state ^= state >> 12;
                state ^= state << 25;
                state ^= state >> 27;
                *word = state.wrapping_mul(0x2545_F491_4F6C_DD1D).to_le_bytes();
            }
            hasher.update(&chunk);
            w.write_all(&chunk).map_err(|e| format!("{name}: {e}"))?;
        }
        w.into_inner()
            .map_err(|e| format!("{name}: {e}"))?
            .sync_all()
            .map_err(|e| format!("{name}: {e}"))?;
        say!("{}  ./{name}", hex::encode(hasher.finish()));
    }
    say!("done");
    Ok(())
}

/// Report progress, `done` of `total` seconds (jobcell works out the
/// fraction): write the JSON beside, then rename over, the progress file.
fn progress(path: &std::path::Path, message: &str, done: u64, total: u64) {
    let tmp = path.with_extension("tmp");
    let body = serde_json::json!({
        "message": message, "done": done, "total": total, "unit": "seconds",
    });
    if std::fs::write(&tmp, body.to_string()).is_ok() {
        let _ = std::fs::rename(&tmp, path);
    }
}

/// Worker mode: say ready, then one job per stdin line, one reply per job.
fn worker() -> ExitCode {
    use std::io::BufRead;
    say!(
        "worker {} starting",
        std::env::var("JOB_WORKER_SLOT").unwrap_or_default()
    );
    // Expensive setup (loading a model, say) would go here, once.
    println!("{}", serde_json::json!({ "ready": true }));
    for line in std::io::stdin().lock().lines() {
        let Ok(line) = line else { break };
        let reply = match serde_json::from_str::<Job>(&line) {
            Err(e) => serde_json::json!({ "ok": false, "error": format!("bad request: {e}") }),
            Ok(job) => match run(&job) {
                Ok(()) => serde_json::json!({ "ok": true }),
                Err(f) => {
                    say!("error: {}", f.error);
                    serde_json::json!({ "ok": false, "error": f.error, "failure": f.failure })
                }
            },
        };
        println!("{reply}");
    }
    ExitCode::SUCCESS // stdin closed: the server is going away
}

fn main() -> ExitCode {
    if std::env::var_os("JOB_WORKER_SLOT").is_some() {
        return worker();
    }
    let job = match Job::from_env() {
        Ok(job) => job,
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::from(2);
        }
    };
    match run(&job) {
        Ok(()) => ExitCode::SUCCESS,
        Err(f) => {
            eprintln!("error: {}", f.error);
            let _ = std::fs::write(&job.error_file, &f.error);
            if let Some(path) = &job.failure {
                let _ = std::fs::write(path, f.failure.to_string());
            }
            ExitCode::from(3)
        }
    }
}
