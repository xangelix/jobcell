//! Multipart uploads against a real S3 store, end to end, with 5 MiB parts:
//! results and logs in the server's bucket, the crash-leftover sweep, and
//! outputs into a caller's bucket through requests the test presigns as a
//! caller would (with this crate's own SigV4 code).
//! Ignored by default: they need a store. Run them against one on loopback
//! (RustFS 1.0.7, what compose.yml pins, in its own network namespace):
//!
//! ```text
//! unshare -rn sh -c 'ip link set lo up &&
//!   RUSTFS_ACCESS_KEY=<access> RUSTFS_SECRET_KEY=<secret> RUSTFS_ADDRESS=127.0.0.1:9000 \
//!     rustfs <data dir> & sleep 5;
//!   JOBCELL_TEST_S3=http://127.0.0.1:9000 JOBCELL_TEST_S3_KEYS=<access>:<secret> \
//!     cargo test -- --ignored real_s3'
//! ```
//!
//! Each test uses a bucket of its own.

use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::json;

use super::tests::{runtime, script, submit, until};
use super::*;
use crate::testutil::{RealStore, TENANT, TempDir};

const MIB: usize = 1024 * 1024;

async fn start(cfg: Config) -> Arc<Engine> {
    Engine::start(cfg).await.expect("engine starts")
}

/// A job that writes `files` (name, bytes of random data) to its outputs,
/// and a copy of each to `copy/`, then runs `then`.
fn writer(bin: &TempDir, files: &[(&str, usize)], then: &str) -> String {
    let copy = bin.0.join("copy");
    std::fs::create_dir_all(&copy).unwrap();
    let mut body = String::from("#!/bin/sh\nset -e\n");
    for (name, len) in files {
        body.push_str(&format!(
            "head -c {len} /dev/urandom > \"$JOB_OUTPUT_DIR/{name}\"\n\
             cp \"$JOB_OUTPUT_DIR/{name}\" {copy}/{name}\n",
            copy = copy.display()
        ));
    }
    body.push_str(then);
    script(bin, "writer", &body)
}

fn copy_of(bin: &TempDir, name: &str) -> Vec<u8> {
    std::fs::read(bin.0.join("copy").join(name)).unwrap()
}

fn http() -> reqwest::Client {
    reqwest::Client::builder().no_proxy().build().unwrap()
}

async fn download(url: &str) -> Vec<u8> {
    let resp = http().get(url).send().await.unwrap();
    assert!(resp.status().is_success(), "GET: {}", resp.status());
    resp.bytes().await.unwrap().to_vec()
}

/// The incomplete uploads of exactly `key`.
async fn uploads_of(engine: &Engine, key: &str) -> Vec<crate::s3::Upload> {
    engine.store.uploads(key).await.unwrap()
}

async fn eventually<F: std::future::Future<Output = bool>>(what: &str, f: impl Fn() -> F) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while !f().await {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn file_key(id: &str, name: &str) -> String {
    format!("jobs/test/{TENANT}/{id}/files/{name}")
}

/// Results and a log larger than the part size arrive whole, through the
/// presigned download URLs; up to the part size, in one PUT.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a real S3 store: see the module's doc"]
async fn real_s3_results_and_logs_go_up_in_parts() {
    let (store, bin, scratch) = (RealStore::from_env(), TempDir::new(), TempDir::new());
    let files = [
        ("twelve.bin", 12 * MIB),
        ("ten.bin", 10 * MIB),
        ("five.bin", 5 * MIB),
        ("five-and-a-byte.bin", 5 * MIB + 1),
        ("small.txt", 3),
    ];
    let log = format!("head -c {} /dev/zero | tr '\\0' x\n", 6 * MIB);
    let engine = start(store.config(&scratch.0, &writer(&bin, &files, &log))).await;
    let job = submit(&engine, TENANT, json!({})).await;
    let v = until(&engine, TENANT, &job.id, 60, |v| v.state.is_terminal())
        .await
        .unwrap();
    assert_eq!(v.state, JobState::Succeeded, "{:?}", v.error);
    for (name, len) in files {
        let f = v.files.iter().find(|f| f.name == name).unwrap();
        let got = download(&f.url).await;
        assert_eq!((f.size, got.len()), (len as u64, len), "{name}");
        assert!(got == copy_of(&bin, name), "{name}: the bytes differ");
    }
    let got = download(v.log_url.as_deref().unwrap()).await;
    assert!(got == vec![b'x'; 6 * MIB], "the log differs");
    let root = engine.store.jobs_root();
    assert!(engine.store.uploads(&root).await.unwrap().is_empty());
    eprintln!(
        "real S3: {} results and a 6 MiB log arrived whole",
        files.len()
    );
}

/// The store checks each request's signed SHA-256: a result that a process
/// the job left behind keeps rewriting (`len` bytes, 4 KiB blocks of its
/// first `span` bytes, all over them: a sequential rewrite can trail behind
/// the upload and never be caught) differs between hashing and sending, and
/// the store refuses it; the job fails, and a multipart upload is aborted.
async fn a_rewritten_result_is_refused(len: usize, span: usize) {
    let (store, bin, scratch) = (RealStore::from_env(), TempDir::new(), TempDir::new());
    let pid_file = bin.0.join("rewriter.pid");
    // The job ends once the rewriting has begun.
    let rewrite = format!(
        "( i=1; while :; do i=$(( (i * 1103515245 + 12345) % {blocks} )); \
         dd if=/dev/urandom of=\"$JOB_OUTPUT_DIR/moving.bin\" bs=4096 count=1 seek=$i \
         conv=notrunc status=none; touch {dir}/rewriting; done ) &\necho $! > {pid}\n\
         while [ ! -e {dir}/rewriting ]; do sleep 0.01; done\n",
        blocks = span / 4096,
        dir = bin.0.display(),
        pid = pid_file.display()
    );
    let cmd = writer(&bin, &[("moving.bin", len)], &rewrite);
    let mut cfg = store.config(&scratch.0, &cmd);
    cfg.upload_concurrency = 1;
    let engine = start(cfg).await;
    let job = submit(&engine, TENANT, json!({})).await;
    let v = until(&engine, TENANT, &job.id, 60, |v| v.state.is_terminal()).await;
    // Stopped by the PID the job recorded (it may have ended already: it
    // stops at its first failed write once the work dir is removed).
    let pid = std::fs::read_to_string(&pid_file).unwrap();
    let _ = std::process::Command::new("kill")
        .args(["-KILL", pid.trim()])
        .stderr(std::process::Stdio::null())
        .status();
    let v = v.unwrap();
    let error = v.error.clone().unwrap_or_default();
    eprintln!(
        "real S3: a rewritten {len}-byte result: {:?}: {error}",
        v.state
    );
    assert_eq!(v.state, JobState::Failed);
    assert!(
        error.contains("moving.bin") && error.contains("XAmzContentSHA256Mismatch"),
        "{error}"
    );
    let key = file_key(&job.id, "moving.bin");
    assert!(uploads_of(&engine, &key).await.is_empty(), "not aborted");
    assert!(engine.store.object(&key).await.unwrap().is_none());
}

/// In parts: the first part is rewritten; that part is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a real S3 store: see the module's doc"]
async fn real_s3_a_part_that_changed_is_refused_and_the_upload_aborted() {
    a_rewritten_result_is_refused(20 * MIB, 5 * MIB).await;
}

/// Below the part size, in one PUT: refused just the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a real S3 store: see the module's doc"]
async fn real_s3_a_single_put_that_changed_is_refused() {
    a_rewritten_result_is_refused(4 * MIB, 4 * MIB).await;
}

/// A job cancelled mid-upload has its upload aborted at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a real S3 store: see the module's doc"]
async fn real_s3_a_cancel_mid_upload_aborts_it() {
    let (store, bin, scratch) = (RealStore::from_env(), TempDir::new(), TempDir::new());
    let mut cfg = store.config(&scratch.0, &writer(&bin, &[("big.bin", 200 * MIB)], ""));
    cfg.upload_concurrency = 1;
    let engine = start(cfg).await;
    let job = submit(&engine, TENANT, json!({})).await;
    let key = file_key(&job.id, "big.bin");
    eventually("the upload to start", || async {
        !uploads_of(&engine, &key).await.is_empty()
    })
    .await;
    engine.cancel(TENANT, &job.id).await.unwrap();
    eventually("the upload to be aborted", || async {
        uploads_of(&engine, &key).await.is_empty()
    })
    .await;
    assert!(engine.store.object(&key).await.unwrap().is_none());
    eprintln!("real S3: a cancel mid-upload aborted it");
}

/// A crash mid-upload leaves the upload incomplete; the next start aborts
/// it before any job runs, and runs the job again, from scratch.
#[test]
#[ignore = "needs a real S3 store: see the module's doc"]
fn real_s3_a_crash_s_leftover_is_aborted_at_the_next_start() {
    let (store, bin, scratch) = (RealStore::from_env(), TempDir::new(), TempDir::new());
    let mut cfg = store.config(&scratch.0, &writer(&bin, &[("big.bin", 200 * MIB)], ""));
    cfg.upload_concurrency = 1;
    let rt = runtime();
    let (id, key, leftover) = rt.block_on(async {
        let engine = start(cfg.clone()).await;
        let job = submit(&engine, TENANT, json!({})).await;
        let key = file_key(&job.id, "big.bin");
        eventually("the upload to start", || async {
            !uploads_of(&engine, &key).await.is_empty()
        })
        .await;
        let leftover = uploads_of(&engine, &key).await;
        (job.id, key, leftover)
    });
    // The crash: every task dropped where it stood.
    rt.shutdown_background();
    let rt = runtime();
    rt.block_on(async {
        let probe = Store::new(&cfg).unwrap();
        let still = probe.uploads(&key).await.unwrap();
        assert_eq!(still, leftover, "the crash should have left its upload");
        let engine = start(cfg.clone()).await;
        let now = uploads_of(&engine, &key).await;
        assert!(
            now.iter().all(|u| !leftover.contains(u)),
            "the leftover survived the start: {now:?}"
        );
        let v = until(&engine, TENANT, &id, 120, |v| v.state.is_terminal())
            .await
            .unwrap();
        assert_eq!(v.state, JobState::Succeeded, "{:?}", v.error);
        let f = v.files.iter().find(|f| f.name == "big.bin").unwrap();
        assert!(download(&f.url).await == copy_of(&bin, "big.bin"));
        assert!(uploads_of(&engine, &key).await.is_empty());
        eprintln!(
            "real S3: the crash left upload {}; the restart aborted it and ran the job again",
            leftover[0].id
        );
    });
    rt.shutdown_background();
}

// ------------------------------------------- outputs in the caller's bucket

/// The caller: a client of its own, on a bucket of its own.
async fn caller(store: &RealStore) -> crate::s3::Client {
    let bucket = format!(
        "jc-caller-{}",
        &uuid::Uuid::now_v7().simple().to_string()[20..]
    );
    let parts = crate::s3::Parts {
        size: crate::multipart::MIN_PART,
        concurrency: 1,
        idle: Duration::from_secs(60),
    };
    let keys = (store.access_key.as_str(), store.secret_key.as_str());
    let endpoint = store.endpoint.as_str();
    let client =
        crate::s3::Client::new(endpoint, endpoint, &bucket, "us-east-1", keys, parts).unwrap();
    client.create_bucket().await.unwrap();
    client
}

/// What a caller does for an output: `CreateMultipartUpload` on `key`, then
/// presign `parts` UploadPart URLs, the completion and the abort (for the
/// completion, the upload id `complete_id` if given: a broken one).
async fn presigned(
    caller: &crate::s3::Client,
    name: &str,
    key: &str,
    (part_size, parts): (u64, usize),
    complete_id: Option<&str>,
) -> (String, Output) {
    use reqwest::Method;
    let id = caller.start_upload(key).await.unwrap();
    let upload = |id: &str| vec![("uploadId", id.to_string())];
    let part_urls = (1..=parts)
        .map(|n| {
            let query = [("partNumber", n.to_string()), ("uploadId", id.clone())];
            caller.presign(Method::PUT, key, &query, 3600)
        })
        .collect();
    let mp = crate::job::MultipartOutput {
        part_size,
        part_urls,
        complete_url: caller.presign(Method::POST, key, &upload(complete_id.unwrap_or(&id)), 3600),
        abort_url: Some(caller.presign(Method::DELETE, key, &upload(&id), 3600)),
    };
    let output = Output {
        name: name.into(),
        url: None,
        multipart: Some(Arc::new(mp)),
    };
    (id, output)
}

async fn submit_outputs(engine: &Arc<Engine>, outputs: Vec<Output>) -> JobView {
    let sub = Submission {
        outputs,
        ..Submission::default()
    };
    engine.submit(TENANT, sub, None).await.unwrap().view
}

const PART: u64 = 5 * MIB as u64;

/// A 12 MiB output arrives in the caller's bucket in three parts (of four
/// part URLs), through presigned requests only.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a real S3 store: see the module's doc"]
async fn real_s3_a_multipart_output_arrives_in_the_caller_s_bucket() {
    let (store, bin, scratch) = (RealStore::from_env(), TempDir::new(), TempDir::new());
    let caller = caller(&store).await;
    let engine = start(store.config(&scratch.0, &writer(&bin, &[("big.bin", 12 * MIB)], ""))).await;
    let (_, output) = presigned(&caller, "big.bin", "out/big.bin", (PART, 4), None).await;
    let job = submit_outputs(&engine, vec![output]).await;
    let v = until(&engine, TENANT, &job.id, 60, |v| v.state.is_terminal())
        .await
        .unwrap();
    assert_eq!(v.state, JobState::Succeeded, "{:?}", v.error);
    assert_eq!(
        (v.delivered[0].size, v.delivered[0].parts),
        (12 * MIB as u64, Some(3))
    );
    assert!(caller.get("out/big.bin").await.unwrap().unwrap() == copy_of(&bin, "big.bin"));
    assert!(caller.list_uploads("out/", 1000).await.unwrap().is_empty());
    assert!(v.files.is_empty());
    eprintln!("real S3: a 12 MiB output arrived in the caller's bucket in 3 presigned parts");
}

/// Too few part URLs: the job fails before sending anything, and the
/// caller's upload is aborted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a real S3 store: see the module's doc"]
async fn real_s3_too_few_part_urls_abort_the_caller_s_upload() {
    let (store, bin, scratch) = (RealStore::from_env(), TempDir::new(), TempDir::new());
    let caller = caller(&store).await;
    let engine = start(store.config(&scratch.0, &writer(&bin, &[("big.bin", 12 * MIB)], ""))).await;
    let (id, output) = presigned(&caller, "big.bin", "out/big.bin", (PART, 2), None).await;
    assert_eq!(caller.list_uploads("out/", 1000).await.unwrap()[0].id, id);
    let job = submit_outputs(&engine, vec![output]).await;
    let v = until(&engine, TENANT, &job.id, 60, |v| v.state.is_terminal())
        .await
        .unwrap();
    assert_eq!(v.state, JobState::Failed);
    eprintln!(
        "real S3: too few part URLs: {}",
        v.error.as_deref().unwrap()
    );
    eventually("the caller's upload to be aborted", || async {
        caller.list_uploads("out/", 1000).await.unwrap().is_empty()
    })
    .await;
    assert!(caller.get("out/big.bin").await.unwrap().is_none());
}

/// A completion the caller's store refuses (here a completion URL for an
/// upload that doesn't exist): the job fails, the upload is aborted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a real S3 store: see the module's doc"]
async fn real_s3_a_refused_completion_aborts_the_caller_s_upload() {
    let (store, bin, scratch) = (RealStore::from_env(), TempDir::new(), TempDir::new());
    let caller = caller(&store).await;
    let engine = start(store.config(&scratch.0, &writer(&bin, &[("big.bin", 12 * MIB)], ""))).await;
    let wrong = Some("bm8tc3VjaC11cGxvYWQ");
    let (_, output) = presigned(&caller, "big.bin", "out/big.bin", (PART, 3), wrong).await;
    let job = submit_outputs(&engine, vec![output]).await;
    let v = until(&engine, TENANT, &job.id, 60, |v| v.state.is_terminal())
        .await
        .unwrap();
    assert_eq!(v.state, JobState::Failed);
    let error = v.error.unwrap();
    eprintln!("real S3: a refused completion: {error}");
    assert!(
        error.contains("completing output big.bin") && error.contains("HTTP 4"),
        "{error}"
    );
    assert!(!error.contains("X-Amz-"), "{error}");
    eventually("the caller's upload to be aborted", || async {
        caller.list_uploads("out/", 1000).await.unwrap().is_empty()
    })
    .await;
    assert!(caller.get("out/big.bin").await.unwrap().is_none());
}

/// A job cancelled while it uploads its output's parts aborts the caller's
/// upload.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a real S3 store: see the module's doc"]
async fn real_s3_a_cancel_mid_upload_aborts_the_caller_s_upload() {
    let (store, bin, scratch) = (RealStore::from_env(), TempDir::new(), TempDir::new());
    let caller = caller(&store).await;
    let mut cfg = store.config(&scratch.0, &writer(&bin, &[("big.bin", 200 * MIB)], ""));
    cfg.upload_concurrency = 1;
    let engine = start(cfg).await;
    let (_, output) = presigned(&caller, "big.bin", "out/big.bin", (PART, 40), None).await;
    let job = submit_outputs(&engine, vec![output]).await;
    // Once its delivery has begun: an upload the job never began
    // delivering is left as the caller made it.
    eventually("the output's delivery to begin", || async {
        engine
            .active
            .lock()
            .unwrap()
            .get(&job.id)
            .is_some_and(|a| a.cell.began.lock().unwrap().iter().any(|n| n == "big.bin"))
    })
    .await;
    engine.cancel(TENANT, &job.id).await.unwrap();
    eventually("the caller's upload to be aborted", || async {
        caller.list_uploads("out/", 1000).await.unwrap().is_empty()
    })
    .await;
    assert!(caller.get("out/big.bin").await.unwrap().is_none());
    eprintln!("real S3: a cancel mid-upload aborted the caller's upload");
}

/// An empty output is one empty part, and an empty object.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a real S3 store: see the module's doc"]
async fn real_s3_an_empty_multipart_output_is_an_empty_object() {
    let (store, bin, scratch) = (RealStore::from_env(), TempDir::new(), TempDir::new());
    let caller = caller(&store).await;
    let engine = start(store.config(&scratch.0, &writer(&bin, &[("empty.bin", 0)], ""))).await;
    let (_, output) = presigned(&caller, "empty.bin", "out/empty.bin", (PART, 1), None).await;
    let job = submit_outputs(&engine, vec![output]).await;
    let v = until(&engine, TENANT, &job.id, 60, |v| v.state.is_terminal())
        .await
        .unwrap();
    assert_eq!(v.state, JobState::Succeeded, "{:?}", v.error);
    assert_eq!(caller.get("out/empty.bin").await.unwrap(), Some(vec![]));
    eprintln!("real S3: an empty output became an empty object");
}
