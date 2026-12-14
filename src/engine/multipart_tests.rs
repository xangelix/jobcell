//! Multipart uploads, end to end on the fake S3 (`testutil.rs`), which
//! enforces S3's rules for them (and R2's uniform parts): results and logs
//! in the server's bucket, and the crash-leftover sweep. The parts are 5 MiB
//! (S3's smallest), so a few of them make a test.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use serde_json::json;

use super::tests::{runtime, script, submit, until};
use super::*;
use crate::testutil::{self, FakeS3, Request, Response, TENANT, TempDir, param};

const MIB: usize = 1024 * 1024;

async fn start(s3: &FakeS3, scratch: &TempDir, command: &str) -> Arc<Engine> {
    Engine::start(testutil::config(s3, &scratch.0, command, None))
        .await
        .expect("engine starts")
}

/// Whether `req` is an `UploadPart` of part `n`.
fn is_part(req: &Request, n: u32) -> bool {
    req.method == "PUT" && param(&req.query, "partNumber").as_deref() == Some(&n.to_string())
}

fn is_complete(req: &Request) -> bool {
    req.method == "POST" && param(&req.query, "uploadId").is_some()
}

/// Answer the first `times` requests `matches` holds for with `answer`.
pub(super) fn fail(
    s3: &FakeS3,
    times: usize,
    matches: impl Fn(&Request) -> bool + Send + Sync + 'static,
    answer: impl Fn() -> Response + Send + Sync + 'static,
) {
    let left = AtomicUsize::new(times);
    s3.inject(move |req| {
        let take = matches(req)
            && left
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok();
        take.then(&answer)
    });
}

pub(super) fn s3_error(status: u16, code: &str) -> Response {
    Response::status(status).body(format!(
        "<Error><Code>{code}</Code><Message>injected</Message></Error>"
    ))
}

/// Holds the first request `matches` holds for until released (at most 20
/// s), then lets it through.
pub(super) struct Hold {
    held: AtomicBool,
    release: AtomicBool,
}

impl Hold {
    pub(super) fn on(
        s3: &FakeS3,
        matches: impl Fn(&Request) -> bool + Send + Sync + 'static,
    ) -> Arc<Hold> {
        let hold = Arc::new(Hold {
            held: AtomicBool::new(false),
            release: AtomicBool::new(false),
        });
        let h = hold.clone();
        s3.inject(move |req| {
            if matches(req) && !h.held.swap(true, Ordering::SeqCst) {
                let deadline = Instant::now() + Duration::from_secs(20);
                while !h.release.load(Ordering::SeqCst) && Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(10));
                }
            }
            None
        });
        hold
    }

    /// Hold every request `matches` holds for (until released, at most
    /// 20 s each).
    fn on_every(
        s3: &FakeS3,
        matches: impl Fn(&Request) -> bool + Send + Sync + 'static,
    ) -> Arc<Hold> {
        let hold = Arc::new(Hold {
            held: AtomicBool::new(false),
            release: AtomicBool::new(false),
        });
        let h = hold.clone();
        s3.inject(move |req| {
            if matches(req) {
                h.held.store(true, Ordering::SeqCst);
                let deadline = Instant::now() + Duration::from_secs(20);
                while !h.release.load(Ordering::SeqCst) && Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(10));
                }
            }
            None
        });
        hold
    }

    pub(super) async fn wait_held(&self) {
        let deadline = Instant::now() + Duration::from_secs(20);
        while !self.held.load(Ordering::SeqCst) {
            assert!(Instant::now() < deadline, "the request was never held");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    pub(super) fn release(&self) {
        self.release.store(true, Ordering::SeqCst);
    }
}

/// Wait until `f` holds (at most 20 s).
async fn eventually(what: &str, f: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !f() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn count(s3: &FakeS3, f: impl Fn(&Request) -> bool) -> usize {
    s3.requests().iter().filter(|r| f(r)).count()
}

/// A job that writes `files` (name, bytes of random data) to its outputs,
/// and a copy of each to `copy/`, for the test to compare.
fn writer(bin: &TempDir, files: &[(&str, usize)]) -> String {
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
    script(bin, "writer", &body)
}

fn copy_of(bin: &TempDir, name: &str) -> Vec<u8> {
    std::fs::read(bin.0.join("copy").join(name)).unwrap()
}

fn file_key(id: &str, name: &str) -> String {
    format!("jobs/test/{TENANT}/{id}/files/{name}")
}

/// Results larger than the part size (5 MiB here) go up in uniform parts,
/// the last one shorter; up to the part size, in one PUT. The log too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn results_and_logs_larger_than_a_part_go_up_in_parts() {
    let (s3, bin, scratch) = (FakeS3::start(), TempDir::new(), TempDir::new());
    let files = [
        ("twelve.bin", 12 * MIB),
        ("ten.bin", 10 * MIB),
        ("five.bin", 5 * MIB),
        ("five-and-a-byte.bin", 5 * MIB + 1),
        ("small.txt", 3),
    ];
    let cmd = writer(&bin, &files);
    // And a 6 MiB log.
    let body = std::fs::read_to_string(&cmd).unwrap();
    std::fs::write(
        &cmd,
        format!("{body}head -c {} /dev/zero | tr '\\0' x\n", 6 * MIB),
    )
    .unwrap();
    let engine = start(&s3, &scratch, &cmd).await;
    let job = submit(&engine, TENANT, json!({})).await;
    let v = until(&engine, TENANT, &job.id, 30, |v| v.state.is_terminal())
        .await
        .unwrap();
    assert_eq!(v.state, JobState::Succeeded, "{:?}", v.error);
    for (name, len) in files {
        let got = s3.object(&file_key(&job.id, name)).unwrap();
        assert_eq!(got.len(), len, "{name}");
        assert!(got == copy_of(&bin, name), "{name}: the bytes differ");
    }
    let log_key = format!("jobs/test/{TENANT}/{}/job.log", job.id);
    assert_eq!(s3.object(&log_key).unwrap(), vec![b'x'; 6 * MIB]);
    let mut completed = s3.completed();
    completed.sort();
    let five = 5 * MIB;
    assert_eq!(
        completed,
        [
            (file_key(&job.id, "five-and-a-byte.bin"), vec![five, 1]),
            (file_key(&job.id, "ten.bin"), vec![five, five]),
            (file_key(&job.id, "twelve.bin"), vec![five, five, 2 * MIB]),
            (log_key, vec![five, MIB]),
        ]
    );
    // Up to the part size: one PUT, no upload.
    let single: Vec<String> = s3
        .requests()
        .iter()
        .filter(|r| r.method == "PUT" && r.query.is_empty() && r.path.contains("/files/"))
        .map(|r| r.path.rsplit('/').next().unwrap().to_string())
        .collect();
    assert_eq!(single.len(), 2, "{single:?}");
    assert!(single.contains(&"five.bin".into()) && single.contains(&"small.txt".into()));
    assert!(s3.uploads().is_empty() && s3.aborted().is_empty());
}

/// A part the store refuses (a `4xx`) is not retried: the upload is aborted
/// and the job fails.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_part_aborts_the_upload_and_fails_the_job() {
    let (s3, bin, scratch) = (FakeS3::start(), TempDir::new(), TempDir::new());
    fail(
        &s3,
        usize::MAX,
        |r| is_part(r, 2),
        || s3_error(403, "AccessDenied"),
    );
    let engine = start(&s3, &scratch, &writer(&bin, &[("big.bin", 12 * MIB)])).await;
    let job = submit(&engine, TENANT, json!({})).await;
    let v = until(&engine, TENANT, &job.id, 30, |v| v.state.is_terminal())
        .await
        .unwrap();
    assert_eq!(v.state, JobState::Failed);
    let error = v.error.unwrap();
    assert!(
        error.contains("big.bin") && error.contains("AccessDenied"),
        "{error}"
    );
    let key = file_key(&job.id, "big.bin");
    assert_eq!(s3.aborted().len(), 1);
    assert_eq!(s3.aborted()[0].0, key);
    assert!(s3.uploads().is_empty() && s3.object(&key).is_none());
    assert_eq!(count(&s3, |r| is_part(r, 2)), 1, "a 403 was retried");
}

/// Network errors, `5xx` and `429` are retried, per part and for the
/// completion, as inputs are.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn parts_and_the_completion_are_retried_after_5xx_and_429() {
    let (s3, bin, scratch) = (FakeS3::start(), TempDir::new(), TempDir::new());
    fail(&s3, 1, |r| is_part(r, 1), || s3_error(503, "SlowDown"));
    fail(&s3, 1, |r| is_part(r, 3), || Response::status(429));
    fail(&s3, 1, is_complete, || s3_error(500, "InternalError"));
    let engine = start(&s3, &scratch, &writer(&bin, &[("big.bin", 12 * MIB)])).await;
    let job = submit(&engine, TENANT, json!({})).await;
    let v = until(&engine, TENANT, &job.id, 40, |v| v.state.is_terminal())
        .await
        .unwrap();
    assert_eq!(v.state, JobState::Succeeded, "{:?}", v.error);
    assert!(s3.object(&file_key(&job.id, "big.bin")).unwrap() == copy_of(&bin, "big.bin"));
    assert_eq!(count(&s3, |r| is_part(r, 1)), 2);
    assert_eq!(count(&s3, |r| is_part(r, 2)), 1);
    assert_eq!(count(&s3, |r| is_part(r, 3)), 2);
    assert_eq!(count(&s3, is_complete), 2);
    assert!(s3.aborted().is_empty());
}

/// `CompleteMultipartUpload` can answer `200` with an `<Error>` body: that
/// is a failure (and the upload is aborted), retried only for the codes S3
/// calls transient.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_200_completion_with_an_error_is_a_failure() {
    let (s3, bin, scratch) = (FakeS3::start(), TempDir::new(), TempDir::new());
    let error_200 = |code: &'static str| {
        move || {
            Response::status(200).body(format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>{code}</Code>\
                 <Message>injected</Message></Error>"
            ))
        }
    };
    fail(&s3, 1, is_complete, error_200("AccessDenied"));
    let engine = start(&s3, &scratch, &writer(&bin, &[("big.bin", 12 * MIB)])).await;
    let job = submit(&engine, TENANT, json!({})).await;
    let v = until(&engine, TENANT, &job.id, 30, |v| v.state.is_terminal())
        .await
        .unwrap();
    assert_eq!(v.state, JobState::Failed);
    assert!(
        v.error.as_deref().unwrap().contains("AccessDenied"),
        "{:?}",
        v.error
    );
    assert_eq!(count(&s3, is_complete), 1);
    assert_eq!(s3.aborted().len(), 1);
    assert!(s3.object(&file_key(&job.id, "big.bin")).is_none());

    // InternalError in a 200 is worth a retry.
    fail(&s3, 1, is_complete, error_200("InternalError"));
    let job = submit(&engine, TENANT, json!({})).await;
    let v = until(&engine, TENANT, &job.id, 30, |v| v.state.is_terminal())
        .await
        .unwrap();
    assert_eq!(v.state, JobState::Succeeded, "{:?}", v.error);
    assert_eq!(count(&s3, is_complete), 3);
    assert_eq!(s3.aborted().len(), 1);
}

/// At startup, every incomplete upload under this instance's `jobs/` (all
/// pages of the listing) is a previous process's, and is aborted; uploads of
/// other instances, or at keys the server never writes, are left alone.
#[test]
fn leftover_uploads_are_aborted_at_startup_and_only_this_instance_s() {
    let (s3, scratch) = (FakeS3::start(), TempDir::new());
    s3.set_upload_page(2);
    let (a, b) = (
        "test.01936f6e-0000-7000-8000-000000000001",
        "test.01936f6e-0000-7000-8000-000000000002",
    );
    let ours = [
        format!("jobs/test/{TENANT}/{a}/files/a.bin"),
        format!("jobs/test/{TENANT}/{a}/files/x/b.bin"),
        format!("jobs/test/{TENANT}/{a}/job.log"),
        format!("jobs/test/{TENANT}/{b}/files/a.bin"),
        format!("jobs/test/tenant-b/{b}/files/a.bin"),
    ];
    let others = [
        format!("jobs/other/{TENANT}/other.01936f6e-0000-7000-8000-000000000001/files/a"),
        format!("jobs/testing/{TENANT}/testing.01936f6e-0000-7000-8000-000000000001/files/a"),
        format!("jobs/test/bad.tenant/{a}/files/a"),
        format!("jobs/test/{TENANT}/not-a-job-id/files/a"),
        "keys/test/x".to_string(),
    ];
    let mut stale: Vec<(String, String)> = ours
        .iter()
        .map(|k| (k.clone(), s3.create_upload(k)))
        .collect();
    // A key can have several.
    stale.push((ours[0].clone(), s3.create_upload(&ours[0])));
    for k in &others {
        s3.create_upload(k);
    }
    let rt = runtime();
    rt.block_on(async {
        let _engine = start(&s3, &scratch, "true").await;
    });
    rt.shutdown_background();
    let mut aborted = s3.aborted();
    aborted.sort();
    stale.sort();
    assert_eq!(aborted, stale);
    let mut left: Vec<String> = s3.uploads().into_iter().map(|(_, u)| u.key).collect();
    left.sort();
    let mut others = others.to_vec();
    others.sort();
    assert_eq!(left, others);
    let pages = count(&s3, |r| {
        r.method == "GET" && param(&r.query, "uploads").is_some()
    });
    assert!(
        pages >= 3,
        "only {pages} listing pages for 6 uploads, 2 a page"
    );
}

/// The janitor's sweep aborts what nothing in this process owns, down to
/// the upload id: an older upload of the very key a running job is
/// uploading goes, the job's own upload stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sweep_leaves_an_upload_in_flight_alone() {
    let (s3, bin, scratch) = (FakeS3::start(), TempDir::new(), TempDir::new());
    let hold = Hold::on(&s3, |r| is_part(r, 2));
    let engine = start(&s3, &scratch, &writer(&bin, &[("big.bin", 12 * MIB)])).await;
    let job = submit(&engine, TENANT, json!({})).await;
    hold.wait_held().await;
    let key = file_key(&job.id, "big.bin");
    let live: Vec<String> = s3.uploads().into_iter().map(|(id, _)| id).collect();
    assert_eq!(live.len(), 1);
    // An earlier attempt's upload of the same key, and of another one.
    let older = s3.create_upload(&key);
    let log = s3.create_upload(&format!("jobs/test/{TENANT}/{}/job.log", job.id));
    assert_eq!(engine.store.abort_stale_uploads().await.unwrap(), 2);
    let mut aborted: Vec<String> = s3.aborted().into_iter().map(|(_, id)| id).collect();
    aborted.sort();
    assert_eq!(aborted, [older, log]);
    hold.release();
    let v = until(&engine, TENANT, &job.id, 30, |v| v.state.is_terminal())
        .await
        .unwrap();
    assert_eq!(v.state, JobState::Succeeded, "{:?}", v.error);
    assert!(s3.object(&key).unwrap() == copy_of(&bin, "big.bin"));
    assert!(s3.uploads().is_empty());
}

/// A job cancelled mid-upload has its upload aborted at once, not left for
/// the janitor.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_a_job_mid_upload_aborts_its_upload() {
    let (s3, bin, scratch) = (FakeS3::start(), TempDir::new(), TempDir::new());
    let hold = Hold::on(&s3, |r| is_part(r, 2));
    let engine = start(&s3, &scratch, &writer(&bin, &[("big.bin", 12 * MIB)])).await;
    let job = submit(&engine, TENANT, json!({})).await;
    hold.wait_held().await;
    assert!(matches!(
        engine.cancel(TENANT, &job.id).await,
        Ok(CancelResult::Cancelling)
    ));
    eventually("the upload to be aborted", || s3.aborted().len() == 1).await;
    hold.release();
    let key = file_key(&job.id, "big.bin");
    assert_eq!(s3.aborted()[0].0, key);
    assert!(s3.uploads().is_empty());
    eventually("the job to be gone", || s3.keys().is_empty()).await;
    assert!(matches!(
        engine.get(TENANT, &job.id, Duration::ZERO).await,
        Err(EngineError::NotFound)
    ));
}

/// A job cancelled while its `CreateMultipartUpload` is in flight: the
/// request still runs to the end, and the upload it created is aborted at
/// once (nothing is left for the janitor).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancel_while_the_upload_is_being_created_aborts_it_once_created() {
    let (s3, bin, scratch) = (FakeS3::start(), TempDir::new(), TempDir::new());
    let hold = Hold::on(&s3, |r| {
        r.method == "POST" && param(&r.query, "uploads").is_some()
    });
    let engine = start(&s3, &scratch, &writer(&bin, &[("big.bin", 12 * MIB)])).await;
    let job = submit(&engine, TENANT, json!({})).await;
    hold.wait_held().await;
    engine.cancel(TENANT, &job.id).await.unwrap();
    eventually("the job to be gone", || s3.keys().is_empty()).await;
    assert!(s3.uploads().is_empty() && s3.aborted().is_empty());
    hold.release();
    eventually("the upload to be aborted", || s3.aborted().len() == 1).await;
    assert!(s3.uploads().is_empty());
    assert_eq!(count(&s3, |r| is_part(r, 1)), 0);
}

// ------------------------------------------- outputs in the caller's bucket

/// A signature-looking canary in every presigned URL: it must never show up
/// in a view, an error or a log.
const SIG: &str = "jcmpsig";

/// An engine whose outputs may go to loopback (the caller's fake store).
async fn start_for_outputs(s3: &FakeS3, scratch: &TempDir, command: &str) -> Arc<Engine> {
    let mut cfg = testutil::config(s3, &scratch.0, command, None);
    cfg.input_allow_private = true;
    Engine::start(cfg).await.expect("engine starts")
}

/// A caller's multipart upload of `key` on `caller`, with `parts` part URLs
/// (presigned-looking; the fake checks no signature), and an abort URL if
/// `abort`.
fn caller_upload(
    caller: &FakeS3,
    key: &str,
    part_size: u64,
    parts: usize,
    abort: bool,
) -> crate::job::MultipartOutput {
    let id = caller.create_upload(key);
    let url = |q: &str| {
        format!(
            "{}/caller/{key}?{q}&X-Amz-Signature={SIG}",
            caller.endpoint()
        )
    };
    crate::job::MultipartOutput {
        part_size,
        part_urls: (1..=parts)
            .map(|n| url(&format!("partNumber={n}&uploadId={id}")))
            .collect(),
        complete_url: url(&format!("uploadId={id}")),
        abort_url: abort.then(|| url(&format!("uploadId={id}"))),
    }
}

fn multipart_output(name: &str, mp: crate::job::MultipartOutput) -> Output {
    Output {
        name: name.into(),
        url: None,
        multipart: Some(Arc::new(mp)),
    }
}

async fn submit_outputs(
    engine: &Arc<Engine>,
    outputs: Vec<Output>,
) -> Result<JobView, EngineError> {
    let sub = Submission {
        outputs,
        ..Submission::default()
    };
    engine.submit(TENANT, sub, None).await.map(|s| s.view)
}

fn is_abort(req: &Request) -> bool {
    req.method == "DELETE" && param(&req.query, "uploadId").is_some()
}

const PART: u64 = 5 * MIB as u64;

/// A declared multipart output goes to the caller's upload: exactly
/// ceil(size / part_size) uniform parts to the first part URLs, in order,
/// then the completion with their ETags; `delivered` shows the part count.
/// No URL is ever shown or logged, and the caller's store sees only the
/// presigned requests.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_multipart_output_goes_to_the_caller_s_upload() {
    let logs_before = testutil::logs().len();
    let (s3, caller, bin, scratch) = (
        FakeS3::start(),
        FakeS3::start(),
        TempDir::new(),
        TempDir::new(),
    );
    let engine = start_for_outputs(&s3, &scratch, &writer(&bin, &[("big.bin", 12 * MIB)])).await;
    let mp = caller_upload(&caller, "out/big.bin", PART, 4, true);
    let job = submit_outputs(&engine, vec![multipart_output("big.bin", mp)])
        .await
        .unwrap();
    let v = until(&engine, TENANT, &job.id, 30, |v| v.state.is_terminal())
        .await
        .unwrap();
    assert_eq!(v.state, JobState::Succeeded, "{:?}", v.error);
    let shown = serde_json::to_string(&v).unwrap();
    assert!(
        shown.contains(r#""delivered":[{"name":"big.bin","size":12582912,"parts":3}]"#),
        "{shown}"
    );
    assert!(v.files.is_empty() && !shown.contains(SIG));
    assert!(caller.object("out/big.bin").unwrap() == copy_of(&bin, "big.bin"));
    assert_eq!(
        caller.completed(),
        [(
            "out/big.bin".to_string(),
            vec![PART as usize, PART as usize, 2 * MIB]
        )]
    );
    // The spare fourth URL is never used; nothing is aborted.
    assert_eq!(count(&caller, |r| is_part(r, 4)), 0);
    assert_eq!(count(&caller, is_abort), 0);
    assert!(caller.uploads().is_empty());
    assert!(
        caller
            .requests()
            .iter()
            .all(|r| r.header("authorization").is_none())
    );
    assert!(s3.keys().iter().all(|k| !k.contains("big.bin")));
    let logs = testutil::logs();
    assert!(
        !logs[logs_before.min(logs.len())..].contains(SIG),
        "a log line carries a URL's query"
    );
}

/// A file that needs more parts than the caller gave URLs for fails the job
/// before anything is sent, and the caller's upload is aborted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn too_few_part_urls_fail_the_job_before_anything_is_sent() {
    let (s3, caller, bin, scratch) = (
        FakeS3::start(),
        FakeS3::start(),
        TempDir::new(),
        TempDir::new(),
    );
    let engine = start_for_outputs(&s3, &scratch, &writer(&bin, &[("big.bin", 12 * MIB)])).await;
    let mp = caller_upload(&caller, "out/big.bin", PART, 2, true);
    let job = submit_outputs(&engine, vec![multipart_output("big.bin", mp)])
        .await
        .unwrap();
    let v = until(&engine, TENANT, &job.id, 30, |v| v.state.is_terminal())
        .await
        .unwrap();
    assert_eq!(v.state, JobState::Failed);
    let error = v.error.unwrap();
    assert!(
        error.contains("need 3 parts of 5242880 bytes, but 2 part URLs"),
        "{error}"
    );
    assert!(!error.contains(SIG), "{error}");
    eventually("the caller's upload to be aborted", || {
        caller.aborted().len() == 1
    })
    .await;
    assert_eq!(count(&caller, |r| r.method == "PUT"), 0);
    assert_eq!(count(&caller, is_complete), 0);
}

/// A part or a completion the caller's store refuses fails the job and
/// aborts the upload (a 200 with an error included); a 5xx is retried.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_part_or_completion_aborts_the_caller_s_upload() {
    let (s3, caller, bin, scratch) = (
        FakeS3::start(),
        FakeS3::start(),
        TempDir::new(),
        TempDir::new(),
    );
    let engine = start_for_outputs(&s3, &scratch, &writer(&bin, &[("big.bin", 12 * MIB)])).await;
    let run = async |key: &str| {
        let mp = caller_upload(&caller, key, PART, 3, true);
        let job = submit_outputs(&engine, vec![multipart_output("big.bin", mp)])
            .await
            .unwrap();
        until(&engine, TENANT, &job.id, 30, |v| v.state.is_terminal())
            .await
            .unwrap()
    };
    fail(
        &caller,
        1,
        |r| is_part(r, 2),
        || s3_error(403, "AccessDenied"),
    );
    let v = run("out/a").await;
    assert_eq!(v.state, JobState::Failed);
    let error = v.error.unwrap();
    assert!(
        error.contains("part 2 of 3") && error.contains("HTTP 403 Forbidden (AccessDenied)"),
        "{error}"
    );
    assert!(!error.contains(SIG), "{error}");
    eventually("the first abort", || caller.aborted().len() == 1).await;

    let error_200 = || Response::status(200).body("<Error><Code>InvalidPart</Code></Error>");
    fail(&caller, 1, is_complete, error_200);
    let v = run("out/b").await;
    assert_eq!(v.state, JobState::Failed);
    assert!(
        v.error.as_deref().unwrap().contains("InvalidPart"),
        "{:?}",
        v.error
    );
    eventually("the second abort", || caller.aborted().len() == 2).await;

    fail(&caller, 1, |r| is_part(r, 1), || s3_error(503, "SlowDown"));
    fail(&caller, 1, is_complete, || Response::status(500));
    let v = run("out/c").await;
    assert_eq!(v.state, JobState::Succeeded, "{:?}", v.error);
    assert!(caller.object("out/c").unwrap() == copy_of(&bin, "big.bin"));
    let aborted: Vec<String> = caller.aborted().into_iter().map(|(k, _)| k).collect();
    assert_eq!(aborted, ["out/a", "out/b"]);
}

/// The caller's store is the caller's to choose: an answer of any length
/// is read only so far (a completion's to 1 MiB), so it can't fill the
/// server's memory.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_huge_answer_from_the_caller_s_store_is_not_read_whole() {
    let (s3, caller, bin, scratch) = (
        FakeS3::start(),
        FakeS3::start(),
        TempDir::new(),
        TempDir::new(),
    );
    let engine = start_for_outputs(&s3, &scratch, &writer(&bin, &[("big.bin", 6 * MIB)])).await;
    let huge = || {
        let mut body = vec![b' '; 2 * MIB];
        body.extend_from_slice(b"<CompleteMultipartUploadResult></CompleteMultipartUploadResult>");
        Response::status(200).body(body)
    };
    fail(&caller, usize::MAX, is_complete, huge);
    let mp = caller_upload(&caller, "out/big.bin", PART, 2, true);
    let job = submit_outputs(&engine, vec![multipart_output("big.bin", mp)])
        .await
        .unwrap();
    let v = until(&engine, TENANT, &job.id, 30, |v| v.state.is_terminal())
        .await
        .unwrap();
    assert_eq!(v.state, JobState::Failed);
    assert!(
        v.error
            .as_deref()
            .unwrap()
            .contains("the answer is larger than 1 MiB"),
        "{:?}",
        v.error
    );
    assert_eq!(
        count(&caller, is_complete),
        1,
        "a failure that won't change was retried"
    );
    eventually("the abort", || caller.aborted().len() == 1).await;
}

/// A job that ends without succeeding aborts the uploads its delivery
/// began and didn't complete, and no others: one that fails before its
/// upload phase, or is cancelled while it runs, leaves its uploads as the
/// caller made them; one whose output is refused aborts that upload, and
/// not one it completed or never reached.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_aborts_only_the_uploads_its_delivery_began() {
    let (s3, caller, bin, scratch) = (
        FakeS3::start(),
        FakeS3::start(),
        TempDir::new(),
        TempDir::new(),
    );
    let cmd = script(
        &bin,
        "job",
        "#!/bin/sh\ncase \"$(cat \"$JOB_PARAMS\")\" in\n\
         '\"fail\"') exit 1 ;;\n'\"wait\"') exec sleep 30 ;;\nesac\n\
         head -c 6291456 /dev/urandom > \"$JOB_OUTPUT_DIR/a.bin\"\n\
         head -c 6291456 /dev/urandom > \"$JOB_OUTPUT_DIR/b.bin\"\n",
    );
    let engine = start_for_outputs(&s3, &scratch, &cmd).await;
    let submit = async |params: serde_json::Value, outputs: Vec<Output>| {
        let sub = Submission {
            params,
            outputs,
            ..Submission::default()
        };
        engine.submit(TENANT, sub, None).await.unwrap().view
    };
    let aborted = || -> Vec<String> {
        let mut keys: Vec<String> = caller.aborted().into_iter().map(|(k, _)| k).collect();
        keys.sort();
        keys
    };

    // The command fails: no delivery began, nothing is aborted.
    let outputs = vec![
        multipart_output("a.bin", caller_upload(&caller, "fail/a", PART, 2, true)),
        multipart_output("b.bin", caller_upload(&caller, "fail/b", PART, 2, false)),
    ];
    let job = submit(json!("fail"), outputs).await;
    until(&engine, TENANT, &job.id, 30, |v| {
        v.state == JobState::Failed
    })
    .await
    .unwrap();

    // Cancelled while running, before its upload phase.
    let outputs = vec![multipart_output(
        "a.bin",
        caller_upload(&caller, "cancel/a", PART, 2, true),
    )];
    let job = submit(json!("wait"), outputs).await;
    until(&engine, TENANT, &job.id, 30, |v| {
        v.state == JobState::Running
    })
    .await
    .unwrap();
    engine.cancel(TENANT, &job.id).await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(aborted().is_empty(), "{:?}", aborted());

    // One output completes, the other is refused: only that one is aborted.
    fail(
        &caller,
        usize::MAX,
        |r| r.method == "PUT" && r.path.contains("/mixed/b"),
        || s3_error(403, "AccessDenied"),
    );
    let outputs = vec![
        multipart_output("a.bin", caller_upload(&caller, "mixed/a", PART, 2, true)),
        multipart_output("b.bin", caller_upload(&caller, "mixed/b", PART, 2, true)),
    ];
    let job = submit(json!({}), outputs).await;
    let v = until(&engine, TENANT, &job.id, 30, |v| v.state.is_terminal())
        .await
        .unwrap();
    assert_eq!(v.state, JobState::Failed);
    // Whichever went first: a.bin was completed or never reached; b.bin
    // began and was refused.
    eventually("the abort", || aborted() == ["mixed/b"]).await;
    let completed: Vec<String> = caller.completed().into_iter().map(|(k, _)| k).collect();
    assert!(completed.iter().all(|k| k == "mixed/a"), "{completed:?}");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(aborted(), ["mixed/b"]);
}

/// An empty output is one empty part.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_empty_multipart_output_is_one_empty_part() {
    let (s3, caller, bin, scratch) = (
        FakeS3::start(),
        FakeS3::start(),
        TempDir::new(),
        TempDir::new(),
    );
    let engine = start_for_outputs(&s3, &scratch, &writer(&bin, &[("empty.bin", 0)])).await;
    let mp = caller_upload(&caller, "out/empty.bin", PART, 1, true);
    let job = submit_outputs(&engine, vec![multipart_output("empty.bin", mp)])
        .await
        .unwrap();
    let v = until(&engine, TENANT, &job.id, 30, |v| v.state.is_terminal())
        .await
        .unwrap();
    assert_eq!(v.state, JobState::Succeeded, "{:?}", v.error);
    assert_eq!(v.delivered[0].parts, Some(1));
    assert_eq!(caller.completed(), [("out/empty.bin".to_string(), vec![0])]);
    assert_eq!(caller.object("out/empty.bin").unwrap(), b"");
}

/// What a submit refuses: a part size outside 5 MiB to 5 GiB, no part URLs,
/// both or neither of `url` and `multipart`, any of its URLs that an
/// output's `url` couldn't be, and more part URLs than MAX_OUTPUT_PARTS in
/// all (16 in the tests). No error carries a URL.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn submits_with_bad_multipart_outputs_are_refused() {
    let (s3, scratch) = (FakeS3::start(), TempDir::new());
    let engine = start(&s3, &scratch, "true").await;
    let base = |part_size: u64, parts: usize| crate::job::MultipartOutput {
        part_size,
        part_urls: (1..=parts)
            .map(|n| format!("https://store.example.com/b/k?partNumber={n}&X-Amz-Signature={SIG}"))
            .collect(),
        complete_url: format!("https://store.example.com/b/k?uploadId=u&X-Amz-Signature={SIG}"),
        abort_url: Some(format!(
            "https://store.example.com/b/k?uploadId=u&X-Amz-Signature={SIG}"
        )),
    };
    let refused = async |outputs: Vec<Output>| match submit_outputs(&engine, outputs).await {
        Err(EngineError::BadRequest(e)) => {
            assert!(!e.contains(SIG) && !e.contains("store.example.com"), "{e}");
            e
        }
        other => panic!("accepted: {other:?}"),
    };
    let accepted = async |outputs: Vec<Output>| {
        let view = submit_outputs(&engine, outputs).await.expect("accepted");
        engine.cancel(TENANT, &view.id).await.unwrap();
    };
    let one = |mp| vec![multipart_output("big.bin", mp)];

    let e = refused(one(base(PART - 1, 1))).await;
    assert!(
        e.contains("output big.bin: part_size must be 5 MiB to 5 GiB"),
        "{e}"
    );
    refused(one(base(5 * 1024 * MIB as u64 + 1, 1))).await;
    accepted(one(base(PART, 1))).await;
    accepted(one(base(5 * 1024 * MIB as u64, 1))).await;
    let e = refused(one(base(PART, 0))).await;
    assert!(
        e.contains("part_urls must hold 1 to 10000 URLs, got 0"),
        "{e}"
    );

    let mut bad = base(PART, 3);
    bad.part_urls[1] = format!("ftp://store.example.com/b/k?X-Amz-Signature={SIG}");
    let e = refused(one(bad)).await;
    assert_eq!(
        e,
        "output big.bin: part_urls[1]: URL must be http(s) with a host"
    );
    let mut bad = base(PART, 1);
    bad.complete_url = format!("http://169.254.169.254/latest?X-Amz-Signature={SIG}");
    let e = refused(one(bad)).await;
    assert_eq!(
        e,
        "output big.bin: complete_url: URL points at a non-public address"
    );
    let mut bad = base(PART, 1);
    bad.abort_url = Some(format!("not a url {SIG}"));
    let e = refused(one(bad)).await;
    assert!(
        e.starts_with("output big.bin: abort_url: invalid URL"),
        "{e}"
    );
    let mut both = multipart_output("big.bin", base(PART, 1));
    both.url = Some(format!(
        "https://store.example.com/b/k?X-Amz-Signature={SIG}"
    ));
    let e = refused(vec![both]).await;
    assert_eq!(e, "output big.bin: give url or multipart, not both");
    let neither = Output {
        name: "big.bin".into(),
        url: None,
        multipart: None,
    };
    assert_eq!(
        refused(vec![neither]).await,
        "output big.bin: needs a url or multipart"
    );
    let mut bad_name = multipart_output("../big.bin", base(PART, 1));
    bad_name.name = "../big.bin".into();
    assert!(
        refused(vec![bad_name])
            .await
            .contains("must match [A-Za-z0-9._-]")
    );

    // MAX_OUTPUT_PARTS counts every output's part URLs.
    let split = |a, b| {
        vec![
            multipart_output("a.bin", base(PART, a)),
            multipart_output("b.bin", base(PART, b)),
        ]
    };
    let e = refused(split(10, 7)).await;
    assert!(e.contains("too many part URLs (17 > 16)"), "{e}");
    accepted(split(10, 6)).await;
}

/// Idempotency compares output names only: a resubmit with fresh presigned
/// URLs (even another part size) replays the job.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_resubmit_with_fresh_part_urls_replays_the_job() {
    let (s3, caller, bin, scratch) = (
        FakeS3::start(),
        FakeS3::start(),
        TempDir::new(),
        TempDir::new(),
    );
    let cmd = script(&bin, "slow", "#!/bin/sh\nexec sleep 30\n");
    let engine = start_for_outputs(&s3, &scratch, &cmd).await;
    let submit = async |mp, name: &str| {
        let sub = Submission {
            outputs: vec![multipart_output(name, mp)],
            ..Submission::default()
        };
        engine.submit(TENANT, sub, Some("same-key".into())).await
    };
    let first = submit(caller_upload(&caller, "k", PART, 2, true), "out.bin")
        .await
        .unwrap();
    let again = submit(caller_upload(&caller, "k", 2 * PART, 5, false), "out.bin")
        .await
        .unwrap();
    assert!(again.replayed && again.view.id == first.view.id);
    let other = submit(caller_upload(&caller, "k", PART, 2, true), "other.bin").await;
    assert!(
        matches!(other, Err(EngineError::Conflict(_))),
        "{:?}",
        other.err()
    );
    engine.cancel(TENANT, &first.view.id).await.unwrap();
}

// ------------------------------------------------------------------ stalls

/// An engine whose upload requests give up after 1 s without progress
/// (`UPLOAD_IDLE_TIMEOUT_SECS`), with `slots` job slots; outputs may go to
/// loopback.
async fn start_impatient(
    s3: &FakeS3,
    scratch: &TempDir,
    command: &str,
    slots: usize,
) -> Arc<Engine> {
    let mut cfg = testutil::config(s3, &scratch.0, command, None);
    cfg.upload_idle_timeout = Duration::from_secs(1);
    cfg.max_concurrent_jobs = slots;
    cfg.input_allow_private = true;
    Engine::start(cfg).await.expect("engine starts")
}

/// A job that writes, by its params, `big.bin` (12 MiB), `huge.bin`
/// (64 MiB), `stuck.txt` or `fine.txt`; or sleeps 30 s, or fails.
fn by_params(bin: &TempDir) -> String {
    script(
        bin,
        "by-params",
        "#!/bin/sh
set -e
case \"$(cat \"$JOB_PARAMS\")\" in
\
         '\"big\"') head -c 12582912 /dev/urandom > \"$JOB_OUTPUT_DIR/big.bin\" ;;\n\
         '\"huge\"') head -c 67108864 /dev/urandom > \"$JOB_OUTPUT_DIR/huge.bin\" ;;\n\
         '\"stuck\"') echo stuck > \"$JOB_OUTPUT_DIR/stuck.txt\" ;;\n\
         '\"sleep\"') exec sleep 30 ;;\n'\"fail\"') exit 3 ;;\n\
         *) echo fine > \"$JOB_OUTPUT_DIR/fine.txt\" ;;\nesac\n",
    )
}

async fn finished(engine: &Arc<Engine>, id: &str) -> JobView {
    until(engine, TENANT, id, 60, |v| v.state.is_terminal())
        .await
        .unwrap()
}

/// A part whose answer doesn't come within the idle timeout is given up
/// and sent again, like a network error.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stalled_part_is_given_up_and_sent_again() {
    let (s3, bin, scratch) = (FakeS3::start(), TempDir::new(), TempDir::new());
    let hold = Hold::on(&s3, |r| is_part(r, 2));
    let engine = start_impatient(&s3, &scratch, &writer(&bin, &[("big.bin", 12 * MIB)]), 1).await;
    let job = submit(&engine, TENANT, json!({})).await;
    let v = finished(&engine, &job.id).await;
    hold.release();
    assert_eq!(v.state, JobState::Succeeded, "{:?}", v.error);
    assert!(s3.object(&file_key(&job.id, "big.bin")).unwrap() == copy_of(&bin, "big.bin"));
    assert_eq!(count(&s3, |r| is_part(r, 2)), 2);
}

/// A store that stops answering doesn't keep the job's slot: a part that
/// stalls on every attempt fails its job (and the upload is aborted), so
/// does a single PUT that stalls, and the next job gets the slot.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_store_that_stops_answering_does_not_keep_the_slot() {
    let (s3, bin, scratch) = (FakeS3::start(), TempDir::new(), TempDir::new());
    let hold = Hold::on_every(&s3, |r| is_part(r, 2) || r.path.ends_with("/stuck.txt"));
    let engine = start_impatient(&s3, &scratch, &by_params(&bin), 1).await;
    let (a, b, c) = (
        submit(&engine, TENANT, json!("big")).await,
        submit(&engine, TENANT, json!("stuck")).await,
        submit(&engine, TENANT, json!("fine")).await,
    );
    let (a, b, c) = (
        finished(&engine, &a.id).await,
        finished(&engine, &b.id).await,
        finished(&engine, &c.id).await,
    );
    hold.release();
    eprintln!("stalls: {:?}; {:?}", a.error, b.error);
    for v in [&a, &b] {
        assert_eq!(v.state, JobState::Failed);
        assert!(
            v.error.as_deref().unwrap().contains("stalled for 1s"),
            "{:?}",
            v.error
        );
    }
    assert_eq!(
        count(&s3, |r| is_part(r, 2)),
        3,
        "the stalled part's attempts"
    );
    assert_eq!(c.state, JobState::Succeeded, "{:?}", c.error);
    eventually("the stalled upload to be aborted", || {
        s3.aborted().len() == 1
    })
    .await;
}

/// Outputs to a caller's store that stalls: one that never reads a part,
/// one whose completion answer stops halfway, and a single PUT that is
/// never read all fail (the multipart ones are aborted) instead of hanging.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn outputs_to_a_store_that_stalls_fail_instead_of_hanging() {
    let (s3, caller, bin, scratch) = (
        FakeS3::start(),
        FakeS3::start(),
        TempDir::new(),
        TempDir::new(),
    );
    let (silent, _) = testutil::stand_in(testutil::StandIn::Silent);
    let (half, _) = testutil::stand_in(testutil::StandIn::HalfAnswer);
    let engine = start_impatient(&s3, &scratch, &by_params(&bin), 3).await;
    let at = |addr: std::net::SocketAddr, q: &str| format!("http://{addr}/b/k?{q}");

    // Parts to a store that never reads them (64 MiB: more than the socket
    // buffers hold, so the body itself stops moving).
    let mut never_read = caller_upload(&caller, "out/never-read", 64 * MIB as u64, 1, true);
    never_read.part_urls = vec![at(silent, "partNumber=1&uploadId=u")];
    // Parts that arrive, and a completion whose answer stops halfway.
    let mut half_done = caller_upload(&caller, "out/half", PART, 3, true);
    half_done.complete_url = at(half, "uploadId=u");
    let single = Output {
        name: "fine.txt".into(),
        url: Some(at(silent, "x=1")),
        multipart: None,
    };
    // Each job writes the file its output names.
    let submit = async |params: &str, output: Output| {
        let sub = Submission {
            params: json!(params),
            outputs: vec![output],
            ..Submission::default()
        };
        engine.submit(TENANT, sub, None).await.unwrap().view
    };
    let jobs = [
        submit("huge", multipart_output("huge.bin", never_read)).await,
        submit("big", multipart_output("big.bin", half_done)).await,
        submit("fine", single).await,
    ];
    for job in &jobs {
        let v = finished(&engine, &job.id).await;
        eprintln!("stalled output: {:?}", v.error);
        assert_eq!(v.state, JobState::Failed);
        assert!(
            v.error.as_deref().unwrap().contains("stalled for 1s"),
            "{:?}",
            v.error
        );
    }
    eventually("both multipart outputs to be aborted", || {
        caller.aborted().len() == 2
    })
    .await;
}

/// A store that is slow but keeps reading is not cut off: the idle timeout
/// counts from the last chunk taken, not from the request's start.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slow_store_that_keeps_reading_is_not_cut_off() {
    let (s3, bin, scratch) = (FakeS3::start(), TempDir::new(), TempDir::new());
    let slow = testutil::StandIn::Slow {
        chunk: MIB,
        pause: Duration::from_millis(400),
        slow: 8 * MIB,
    };
    let (addr, seen) = testutil::stand_in(slow);
    let engine = start_impatient(&s3, &scratch, &by_params(&bin), 1).await;
    let output = Output {
        name: "huge.bin".into(),
        url: Some(format!("http://{addr}/b/huge.bin")),
        multipart: None,
    };
    let started = Instant::now();
    let sub = Submission {
        params: json!("huge"),
        outputs: vec![output],
        ..Submission::default()
    };
    let job = engine.submit(TENANT, sub, None).await.unwrap().view;
    let v = finished(&engine, &job.id).await;
    let took = started.elapsed();
    assert_eq!(v.state, JobState::Succeeded, "{:?}", v.error);
    // Seven pauses of 400 ms: more than twice the idle timeout.
    assert!(
        took > Duration::from_secs(2),
        "{took:?}: not slower than the idle timeout"
    );
    assert_eq!(
        seen.lock().unwrap().as_slice(),
        [("PUT /b/huge.bin HTTP/1.1".to_string(), 64 * MIB)]
    );
}

// ------------------------------------------------- finished jobs' manifests

/// The stored manifest of `id`.
fn manifest(s3: &FakeS3, id: &str) -> serde_json::Value {
    let bytes = s3
        .object(&format!("jobs/test/{TENANT}/{id}/manifest.json"))
        .expect("a manifest");
    serde_json::from_slice(&bytes).unwrap()
}

/// Once a job is finished, its manifest keeps only its outputs' names: no
/// `url`, no part, completion or abort URLs, whether it succeeded or failed
/// (its aborts still go out). A replay still compares the names.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_finished_job_s_manifest_keeps_only_its_outputs_names() {
    let (s3, caller, bin, scratch) = (
        FakeS3::start(),
        FakeS3::start(),
        TempDir::new(),
        TempDir::new(),
    );
    let cmd = writer(&bin, &[("big.bin", 12 * MIB), ("small.txt", 5)]);
    let engine = start_for_outputs(&s3, &scratch, &cmd).await;
    let outputs = |parts: usize| {
        vec![
            multipart_output(
                "big.bin",
                caller_upload(&caller, "out/big.bin", PART, parts, true),
            ),
            Output {
                name: "small.txt".into(),
                url: Some(format!(
                    "{}/caller/small.txt?X-Amz-Signature={SIG}",
                    caller.endpoint()
                )),
                multipart: None,
            },
        ]
    };
    // Each under its own Idempotency-Key, `key-{parts}`.
    let submit = async |parts: usize, outputs: Vec<Output>| {
        let sub = Submission {
            outputs,
            ..Submission::default()
        };
        engine
            .submit(TENANT, sub, Some(format!("key-{parts}")))
            .await
    };
    let names =
        serde_json::json!([{"name": "big.bin", "url": ""}, {"name": "small.txt", "url": ""}]);

    // Succeeded.
    let ok = submit(3, outputs(3)).await.unwrap().view;
    let v = finished(&engine, &ok.id).await;
    assert_eq!(v.state, JobState::Succeeded, "{:?}", v.error);
    let m = manifest(&s3, &ok.id);
    assert_eq!(m["outputs"], names, "{m}");
    assert!(!m.to_string().contains(SIG));
    // A replay with fresh URLs, and a conflict on other names.
    let again = submit(3, outputs(4)).await.unwrap();
    assert!(again.replayed && again.view.id == ok.id);
    let mut other = outputs(3);
    other[1].name = "other.txt".into();
    assert!(matches!(
        submit(3, other).await,
        Err(EngineError::Conflict(_))
    ));

    // Failed (too few part URLs): stripped too, and its upload aborted.
    let failed = submit(2, outputs(2)).await.unwrap().view;
    let v = finished(&engine, &failed.id).await;
    assert_eq!(v.state, JobState::Failed);
    let m = manifest(&s3, &failed.id);
    assert_eq!(m["outputs"], names, "{m}");
    assert!(!m.to_string().contains(SIG));
    eventually("the abort", || caller.aborted().len() == 1).await;
}

/// A job given up after interrupted runs (recovery) is finished too: its
/// manifest drops its outputs' URLs. No delivery began in this process, so
/// nothing is aborted.
#[test]
fn a_job_given_up_at_recovery_drops_its_output_urls() {
    let (s3, caller, scratch) = (FakeS3::start(), FakeS3::start(), TempDir::new());
    let id = format!("test.{}", uuid::Uuid::now_v7());
    let mp = caller_upload(&caller, "out/big.bin", PART, 3, true);
    let interrupted = serde_json::json!({
        "id": id, "tenant": TENANT, "state": "uploading", "params": {}, "attempts": 3,
        "created_at": now(), "outputs": [{"name": "big.bin", "multipart": mp}],
    });
    let key = format!("jobs/test/{TENANT}/{id}/manifest.json");
    let mut cfg = testutil::config(&s3, &scratch.0, "true", None);
    cfg.input_allow_private = true;
    let rt = runtime();
    rt.block_on(async {
        // A first start makes the bucket; the manifest is put in as a
        // previous process left it.
        drop(Engine::start(cfg.clone()).await.unwrap());
        let store = Store::new(&cfg).unwrap();
        let m: Manifest = serde_json::from_value(interrupted).unwrap();
        store.put_manifest(&m).await.unwrap();
        assert!(s3.object(&key).is_some());
        let _engine = Engine::start(cfg.clone()).await.unwrap();
        let m = manifest(&s3, &id);
        assert_eq!(m["state"], "failed", "{m}");
        assert_eq!(
            m["outputs"],
            serde_json::json!([{"name": "big.bin", "url": ""}]),
            "{m}"
        );
        assert!(!m.to_string().contains(SIG));
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(count(&caller, is_abort), 0);
    });
    rt.shutdown_background();
}

// ------------------------------------------- review findings (Dec 12)

/// Review finding 5: a `200` completion holding an `<Error>` put the
/// store's whole `<Message>` (here 900 KB, with a newline and a fake log
/// line) into the job's error. Only the filtered S3 code may show.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r5_a_completion_error_shows_only_its_code() {
    let (s3, caller, bin, scratch) = (
        FakeS3::start(),
        FakeS3::start(),
        TempDir::new(),
        TempDir::new(),
    );
    let engine = start_for_outputs(&s3, &scratch, &writer(&bin, &[("out.bin", 1024)])).await;
    let message = format!(
        "{}\n2026-12-12T00:00:00Z  INFO jobcell: forged log line",
        "M".repeat(900_000)
    );
    fail(&caller, 1, is_complete, move || {
        Response::status(200).body(format!(
            "<Error><Code>InternalErrorX</Code><Message>{message}</Message></Error>"
        ))
    });
    let mp = caller_upload(&caller, "out/out.bin", PART, 1, true);
    let job = submit_outputs(&engine, vec![multipart_output("out.bin", mp)])
        .await
        .unwrap();
    let v = until(&engine, TENANT, &job.id, 30, |v| v.state.is_terminal())
        .await
        .unwrap();
    let error = v.error.unwrap_or_default();
    eprintln!("r5: the error is {} bytes", error.len());
    assert_eq!(v.state, JobState::Failed);
    assert!(
        error.len() < 512 && !error.contains("MMM") && !error.contains('\n'),
        "{}",
        &error[..error.len().min(200)]
    );
    assert!(error.contains("InternalErrorX"), "{error}");
}

/// Review finding 5: on a 301/302/303 reqwest turned the completion POST
/// into a GET and followed it, and what that GET answered came back in the
/// job's error. No request to a caller's store follows a redirect.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r5_a_caller_store_s_redirects_are_not_followed() {
    let (s3, caller, bin, scratch) = (
        FakeS3::start(),
        FakeS3::start(),
        TempDir::new(),
        TempDir::new(),
    );
    let engine = start_for_outputs(&s3, &scratch, &writer(&bin, &[("out.bin", 1024)])).await;
    let secret = format!("{}/caller/secret", caller.endpoint());
    let to = secret.clone();
    caller.inject(move |r| {
        (is_complete(r) || is_abort(r)).then(|| Response::status(302).header("location", &to))
    });
    caller.inject(|r| {
        r.path.ends_with("/secret").then(|| {
            Response::status(200)
                .body("<Error><Code>Leak</Code><Message>internal-canary-7f3a</Message></Error>")
        })
    });
    let mp = caller_upload(&caller, "out/out.bin", PART, 1, true);
    let job = submit_outputs(&engine, vec![multipart_output("out.bin", mp)])
        .await
        .unwrap();
    let v = until(&engine, TENANT, &job.id, 30, |v| v.state.is_terminal())
        .await
        .unwrap();
    let error = v.error.unwrap_or_default();
    eprintln!("r5: a redirected completion: {error}");
    assert_eq!(v.state, JobState::Failed);
    assert!(
        error.contains("HTTP 302") && !error.contains("canary"),
        "{error}"
    );
    // The abort (it was touched: a part went) is redirected too, and not followed.
    eventually("the abort to be sent", || count(&caller, is_abort) == 1).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        count(&caller, |r| r.path.ends_with("/secret")),
        0,
        "a redirect was followed"
    );
}

/// Review finding 8: an ETag from the caller's store was kept whole (hyper
/// takes headers near 400 KB), in memory and in the completion's XML, for
/// each of up to 1000 parts. An ETag past 256 bytes fails the part.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r8_a_huge_etag_fails_the_part() {
    let (s3, caller, bin, scratch) = (
        FakeS3::start(),
        FakeS3::start(),
        TempDir::new(),
        TempDir::new(),
    );
    let engine = start_for_outputs(&s3, &scratch, &writer(&bin, &[("out.bin", 1024)])).await;
    let huge = format!("\"{}\"", "e".repeat(10_000));
    caller.inject(move |r| is_part(r, 1).then(|| Response::status(200).header("ETag", &huge)));
    let mp = caller_upload(&caller, "out/out.bin", PART, 1, true);
    let job = submit_outputs(&engine, vec![multipart_output("out.bin", mp)])
        .await
        .unwrap();
    let v = until(&engine, TENANT, &job.id, 30, |v| v.state.is_terminal())
        .await
        .unwrap();
    let error = v.error.unwrap_or_default();
    eprintln!("r8: {error}");
    assert_eq!(v.state, JobState::Failed);
    assert!(error.contains("ETag longer than 256 bytes"), "{error}");
    assert_eq!(
        count(&caller, is_complete),
        0,
        "a completion carried the huge ETag"
    );
    assert_eq!(
        count(&caller, |r| is_part(r, 1)),
        1,
        "a refused ETag was retried"
    );
}

/// Review finding 1: a job that never ran (submitted and cancelled at
/// once), or that failed before its upload phase, still DELETEd every
/// output's `abort_url` (four each here: the tests' MAX_INPUTS): tenant-
/// chosen requests from the server for nothing. Now only an upload whose
/// delivery began is aborted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r1_a_job_that_never_ran_sends_no_aborts() {
    let (s3, caller, bin, scratch) = (
        FakeS3::start(),
        FakeS3::start(),
        TempDir::new(),
        TempDir::new(),
    );
    let engine = start_impatient(&s3, &scratch, &by_params(&bin), 1).await;
    let outputs = |tag: &str| -> Vec<Output> {
        (0..4)
            .map(|i| {
                multipart_output(
                    &format!("o{i}.bin"),
                    caller_upload(&caller, &format!("{tag}/{i}"), PART, 1, true),
                )
            })
            .collect()
    };
    let hold = submit(&engine, TENANT, json!("sleep")).await;
    let sub = |params: &str, outputs| Submission {
        params: json!(params),
        outputs,
        ..Submission::default()
    };
    for _ in 0..5 {
        let v = engine
            .submit(TENANT, sub("fine", outputs("never-ran")), None)
            .await
            .unwrap()
            .view;
        engine.cancel(TENANT, &v.id).await.unwrap();
    }
    engine.cancel(TENANT, &hold.id).await.unwrap();
    // A job that runs and fails before its upload phase (it writes none of
    // its outputs: they are left as the caller made them).
    let failed = engine
        .submit(TENANT, sub("fail", outputs("failed")), None)
        .await
        .unwrap()
        .view;
    let v = until(&engine, TENANT, &failed.id, 30, |v| v.state.is_terminal())
        .await
        .unwrap();
    assert_eq!(v.state, JobState::Failed);
    tokio::time::sleep(Duration::from_millis(500)).await;
    eprintln!(
        "r1: aborts sent for jobs that never began a delivery: {}",
        count(&caller, is_abort)
    );
    assert_eq!(count(&caller, is_abort), 0);
}

/// Review finding 1: every abort ran as a task of its own, unbounded, and
/// read the error body (64 KiB, the idle timer reset per chunk), so a store
/// that answers with a trickling body kept a socket open per abort. Now a
/// tenant's aborts go one at a time, and only the status is read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn r1_aborts_go_one_at_a_time_and_read_no_body() {
    let (s3, caller, bin, scratch) = (
        FakeS3::start(),
        FakeS3::start(),
        TempDir::new(),
        TempDir::new(),
    );
    let (trickler, counts) = testutil::trickler(403, Duration::from_millis(500));
    fail(
        &caller,
        usize::MAX,
        |r| r.method == "PUT",
        || s3_error(403, "AccessDenied"),
    );
    let engine = start_impatient(&s3, &scratch, &by_params(&bin), 4).await;
    let mut jobs = Vec::new();
    for i in 0..4 {
        let mut mp = caller_upload(&caller, &format!("r1/{i}"), PART, 3, true);
        mp.abort_url = Some(format!("http://{trickler}/abort/{i}?X-Amz-Signature={SIG}"));
        let sub = Submission {
            params: json!("big"),
            outputs: vec![multipart_output("big.bin", mp)],
            ..Submission::default()
        };
        jobs.push(engine.submit(TENANT, sub, None).await.unwrap().view);
    }
    for job in &jobs {
        let v = finished(&engine, &job.id).await;
        assert_eq!(v.state, JobState::Failed);
    }
    eventually("the four aborts", || {
        counts.accepted.load(Ordering::SeqCst) == 4
    })
    .await;
    eventually("their connections to close", || {
        counts.open.load(Ordering::SeqCst) == 0
    })
    .await;
    let most = counts.max_waiting.load(Ordering::SeqCst);
    eprintln!("r1: the most aborts in flight at once: {most}");
    assert_eq!(most, 1, "a tenant's aborts ran side by side");
}

/// Review finding 1: the queue of a tenant's aborts is bounded (64 waiting,
/// one in flight); past it an abort is dropped, and logged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn r1_a_tenant_s_abort_queue_is_bounded() {
    let logs_before = testutil::logs().len();
    let (s3, caller, bin, scratch) = (
        FakeS3::start(),
        FakeS3::start(),
        TempDir::new(),
        TempDir::new(),
    );
    let (silent, _) = testutil::stand_in(testutil::StandIn::Silent);
    fail(
        &caller,
        usize::MAX,
        |r| r.method == "PUT",
        || s3_error(403, "AccessDenied"),
    );
    // The abort in flight goes to a store that never answers, and waits out
    // its 30 s deadline: none finishes while the 70 are queued.
    let mut cfg = testutil::config(&s3, &scratch.0, &by_params(&bin), None);
    (
        cfg.upload_idle_timeout,
        cfg.max_concurrent_jobs,
        cfg.input_allow_private,
    ) = (Duration::from_secs(30), 4, true);
    let engine = Engine::start(cfg).await.unwrap();
    let mut left = 70;
    while left > 0 {
        let mut wave = Vec::new();
        for _ in 0..left.min(16) {
            let mut mp = caller_upload(&caller, "r1c/x", PART, 3, true);
            mp.abort_url = Some(format!("http://{silent}/abort"));
            let sub = Submission {
                params: json!("big"),
                outputs: vec![multipart_output("big.bin", mp)],
                ..Submission::default()
            };
            wave.push(engine.submit(TENANT, sub, None).await.unwrap().view);
        }
        for job in &wave {
            finished(&engine, &job.id).await;
        }
        left -= wave.len();
    }
    let logs = testutil::logs();
    let dropped = logs[logs_before.min(logs.len())..]
        .matches("not aborting output big.bin")
        .count();
    eprintln!("r1: of 70 aborts, {dropped} dropped");
    // One in flight and 64 waiting.
    assert_eq!(dropped, 5);
}

/// Review finding 2: `GET /jobs` read and parsed every live job's manifest
/// from the bucket (up to ~8.6 MB each, with its part URLs) and then copied
/// the live one too. A live job is now viewed from memory, borrowed; only
/// finished jobs' manifests (which hold no output URLs) are read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r2_listing_reads_no_live_job_from_the_bucket() {
    let (s3, caller, bin, scratch) = (
        FakeS3::start(),
        FakeS3::start(),
        TempDir::new(),
        TempDir::new(),
    );
    let engine = start_impatient(&s3, &scratch, &by_params(&bin), 1).await;
    let done = submit(&engine, TENANT, json!("fine")).await;
    finished(&engine, &done.id).await;
    let running = submit(&engine, TENANT, json!("sleep")).await;
    until(&engine, TENANT, &running.id, 20, |v| {
        v.state == JobState::Running
    })
    .await
    .unwrap();
    for i in 0..3 {
        let mp = caller_upload(&caller, &format!("q/{i}"), PART, 16, true);
        let sub = Submission {
            params: json!("big"),
            outputs: vec![multipart_output("big.bin", mp)],
            ..Submission::default()
        };
        engine.submit(TENANT, sub, None).await.unwrap();
    }
    let manifest_reads = || {
        count(&s3, |r| {
            r.method == "GET" && r.path.ends_with("/manifest.json")
        })
    };
    let before = manifest_reads();
    let listed = engine.list(TENANT).await.unwrap();
    let reads = manifest_reads() - before;
    eprintln!("r2: GET /jobs of 5 jobs (4 live) read {reads} manifests from the bucket");
    assert_eq!(listed.len(), 5);
    assert_eq!(reads, 1, "only the finished job's manifest is read");
    engine.cancel(TENANT, &running.id).await.unwrap();
}

/// Review finding 2: a copy of a manifest (the runner's snapshot, a
/// webhook's) shares a multipart output's URLs instead of copying them, and
/// the manifest is stored just as before.
#[test]
fn r2_a_manifest_copy_shares_its_part_urls() {
    let caller = FakeS3::start();
    let mp = caller_upload(&caller, "k", PART, 1000, true);
    let m: Manifest = serde_json::from_value(json!({
        "id": "test.01936f6e-0000-7000-8000-000000000001", "tenant": TENANT, "state": "queued",
        "params": {}, "attempts": 0, "created_at": 0,
        "outputs": [{"name": "big.bin", "multipart": mp}],
    }))
    .unwrap();
    let copy = m.clone();
    let (a, b) = (
        m.outputs[0].multipart.as_ref(),
        copy.outputs[0].multipart.as_ref(),
    );
    assert!(
        Arc::ptr_eq(a.unwrap(), b.unwrap()),
        "the part URLs were copied"
    );
    let stored = serde_json::to_value(&copy).unwrap();
    assert_eq!(
        stored["outputs"][0]["multipart"]["part_urls"]
            .as_array()
            .unwrap()
            .len(),
        1000
    );
}

/// Review finding 3: a tenant's store held a job slot past
/// JOB_TIMEOUT_SECS: the upload phase waited only on the upload and a
/// cancel, and a completion answer that trickles a byte at a time never
/// stalls. Now the upload phase has a deadline (UPLOAD_TIMEOUT_SECS), the
/// slot comes free, and the touched upload is aborted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r3_a_trickling_store_does_not_keep_the_slot_past_the_deadline() {
    let (s3, caller, bin, scratch) = (
        FakeS3::start(),
        FakeS3::start(),
        TempDir::new(),
        TempDir::new(),
    );
    let (trickler, _) = testutil::trickler(200, Duration::ZERO);
    let mut cfg = testutil::config(&s3, &scratch.0, &by_params(&bin), None);
    cfg.upload_idle_timeout = Duration::from_secs(1);
    cfg.upload_timeout = Duration::from_secs(2);
    (cfg.max_concurrent_jobs, cfg.input_allow_private) = (1, true);
    let engine = Engine::start(cfg).await.unwrap();
    let mut mp = caller_upload(&caller, "out/fine.txt", PART, 1, true);
    mp.complete_url = format!("http://{trickler}/complete?uploadId=u");
    let sub = Submission {
        params: json!("fine"),
        outputs: vec![multipart_output("fine.txt", mp)],
        ..Submission::default()
    };
    let started = Instant::now();
    let a = engine.submit(TENANT, sub, None).await.unwrap().view;
    let b = submit(&engine, TENANT, json!("fine")).await;
    let va = finished(&engine, &a.id).await;
    let vb = finished(&engine, &b.id).await;
    let took = started.elapsed();
    eprintln!(
        "r3: {:?} after {took:?}; the next job {:?}",
        va.error, vb.state
    );
    assert_eq!(va.state, JobState::Failed);
    assert!(
        va.error
            .as_deref()
            .unwrap()
            .contains("uploading timed out after 2s"),
        "{:?}",
        va.error
    );
    assert!(took < Duration::from_secs(10), "{took:?}");
    assert_eq!(vb.state, JobState::Succeeded, "{:?}", vb.error);
    eventually("the touched upload to be aborted", || {
        caller.aborted().len() == 1
    })
    .await;
}

#[path = "main_job_types.rs"]
pub(super) mod main_types;

/// Review finding 6: a jobcell rolled back to `main` couldn't parse this
/// branch's manifests (`main`'s `Output.url` is a `String`; a multipart
/// output, and every output of a finished job, had none), took them for
/// corrupt, and its janitor deleted the jobs. Every manifest this branch
/// writes (a queued job's with a multipart output, a finished one's with
/// its URLs dropped, one with delivered parts) loads with `main`'s types.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r6_main_loads_every_manifest_this_branch_writes() {
    let (s3, caller, bin, scratch) = (
        FakeS3::start(),
        FakeS3::start(),
        TempDir::new(),
        TempDir::new(),
    );
    let engine = start_impatient(&s3, &scratch, &by_params(&bin), 1).await;
    let hold = submit(&engine, TENANT, json!("sleep")).await;
    let outputs = |key: &str| {
        vec![
            multipart_output("big.bin", caller_upload(&caller, key, PART, 3, true)),
            Output {
                name: "fine.txt".into(),
                url: Some(format!("{}/caller/fine.txt", caller.endpoint())),
                multipart: None,
            },
        ]
    };
    let sub = |params: &str, outputs| Submission {
        params: json!(params),
        outputs,
        ..Submission::default()
    };
    // Queued behind `hold`, with a multipart output: stored with its URLs.
    let queued = engine
        .submit(TENANT, sub("big", outputs("q")), None)
        .await
        .unwrap()
        .view;
    let load = |id: &str| -> Result<main_types::Manifest, String> {
        let bytes = s3
            .object(&format!("jobs/test/{TENANT}/{id}/manifest.json"))
            .ok_or("no manifest")?;
        serde_json::from_slice(&bytes).map_err(|e| e.to_string())
    };
    let m = load(&queued.id).expect("main parses a queued job with a multipart output");
    assert_eq!(m.outputs.len(), 2);
    engine.cancel(TENANT, &hold.id).await.unwrap();
    // Finished: failed (big.bin is written, fine.txt isn't), its URLs dropped.
    let v = finished(&engine, &queued.id).await;
    assert_eq!(v.state, JobState::Failed);
    let m = load(&queued.id).expect("main parses a finished job's manifest");
    assert_eq!(m.state, main_types::JobState::Failed);
    // Succeeded, with a delivered multipart output (its part count).
    let ok = engine
        .submit(TENANT, sub("big", vec![outputs("s").remove(0)]), None)
        .await
        .unwrap()
        .view;
    let v = finished(&engine, &ok.id).await;
    assert_eq!(v.state, JobState::Succeeded, "{:?}", v.error);
    let m = load(&ok.id).expect("main parses a succeeded job's manifest");
    assert_eq!(m.delivered[0].name, "big.bin");
}

/// Review (info): a declared output over 5 TiB, S3's largest object, was
/// sent part after part until the store refused the completion. It is
/// refused before anything is sent (a sparse 6 TiB file here).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_output_over_5_tib_is_refused_before_anything_is_sent() {
    let (s3, caller, bin, scratch) = (
        FakeS3::start(),
        FakeS3::start(),
        TempDir::new(),
        TempDir::new(),
    );
    let cmd = script(
        &bin,
        "sparse",
        "#!/bin/sh\ntruncate -s 6T \"$JOB_OUTPUT_DIR/huge.bin\"\n",
    );
    let engine = start_for_outputs(&s3, &scratch, &cmd).await;
    // One part URL: before, the job failed on the part count instead
    // (and never read the file).
    let mp = caller_upload(&caller, "out/huge.bin", 5 * 1024 * MIB as u64, 1, true);
    let job = submit_outputs(&engine, vec![multipart_output("huge.bin", mp)])
        .await
        .unwrap();
    let v = until(&engine, TENANT, &job.id, 30, |v| v.state.is_terminal())
        .await
        .unwrap();
    let error = v.error.unwrap_or_default();
    eprintln!("info: {error}");
    assert_eq!(v.state, JobState::Failed);
    assert!(
        error.contains("more than one object may hold (5 TiB)"),
        "{error}"
    );
    assert_eq!(count(&caller, |r| r.method == "PUT"), 0);
}

/// Review (info): the sweep stopped at the first upload it couldn't
/// abort, so one such upload kept every later key's leftovers; and keys
/// the store escapes with numeric references (`&#13;`) were never matched.
#[test]
fn the_sweep_goes_on_past_a_failed_abort_and_decodes_numeric_references() {
    let (s3, scratch) = (FakeS3::start(), TempDir::new());
    let id = "test.01936f6e-0000-7000-8000-000000000001";
    let key = |name: &str| format!("jobs/test/{TENANT}/{id}/files/{name}");
    s3.create_upload(&key("a-stuck.bin"));
    s3.create_upload(&key("b.bin"));
    s3.create_upload(&key("c\rd.bin"));
    fail(
        &s3,
        usize::MAX,
        |r| is_abort(r) && r.path.contains("a-stuck"),
        || s3_error(403, "AccessDenied"),
    );
    let rt = runtime();
    rt.block_on(async {
        let _engine = start(&s3, &scratch, "true").await;
    });
    rt.shutdown_background();
    let left: Vec<String> = s3.uploads().into_iter().map(|(_, u)| u.key).collect();
    assert_eq!(
        left,
        [key("a-stuck.bin")],
        "the sweep stopped, or missed a key"
    );
}

/// Change `name`'s first bytes in its job's output dir whenever its upload
/// has hashed a payload and is about to send it: the bytes sent are then
/// never the bytes signed.
pub(super) fn rewrite_after_hashing(store: &Store, scratch: &std::path::Path, name: &'static str) {
    use std::os::unix::fs::FileExt;
    let scratch = scratch.to_path_buf();
    store.after_hashing(move |key| {
        // jobs/{instance}/{tenant}/{id}/files/{name}
        let parts: Vec<&str> = key.split('/').collect();
        if parts.len() == 6 && parts[5] == name {
            let path = scratch.join(parts[3]).join("out").join(name);
            let stamp = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
                .to_le_bytes();
            let file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
            file.write_all_at(&stamp, 0).unwrap();
        }
    });
}

/// A result whose bytes change between hashing and sending is refused by
/// the store's check of the signed hash, in one PUT or in parts (that
/// upload aborted), every time: the change is made in exactly that window.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_result_changed_after_hashing_is_refused() {
    let (s3, bin, scratch) = (FakeS3::start(), TempDir::new(), TempDir::new());
    let cmd = writer(
        &bin,
        &[("one-put.bin", 4 * MIB), ("in-parts.bin", 12 * MIB)],
    );
    let engine = start(&s3, &scratch, &cmd).await;
    rewrite_after_hashing(&engine.store, &scratch.0, "one-put.bin");
    let job = submit(&engine, TENANT, json!({})).await;
    let first = job.id.clone();
    let v = until(&engine, TENANT, &job.id, 30, |v| v.state.is_terminal())
        .await
        .unwrap();
    assert_eq!(v.state, JobState::Failed);
    assert!(
        v.error
            .as_deref()
            .unwrap()
            .contains("XAmzContentSHA256Mismatch"),
        "{:?}",
        v.error
    );
    rewrite_after_hashing(&engine.store, &scratch.0, "in-parts.bin");
    let job = submit(&engine, TENANT, json!({})).await;
    let v = until(&engine, TENANT, &job.id, 30, |v| v.state.is_terminal())
        .await
        .unwrap();
    assert_eq!(v.state, JobState::Failed);
    assert!(
        v.error
            .as_deref()
            .unwrap()
            .contains("XAmzContentSHA256Mismatch"),
        "{:?}",
        v.error
    );
    eventually("the upload in parts to be aborted", || {
        s3.aborted().len() == 1
    })
    .await;
    // Only the refused file is missing: the other one may have gone up
    // before it.
    let stored = s3.keys();
    let one_put = format!("{first}/files/one-put.bin");
    assert!(!stored.iter().any(|k| k.ends_with(&one_put)), "{stored:?}");
    let second = format!("{}/files/in-parts.bin", job.id);
    assert!(!stored.iter().any(|k| k.ends_with(&second)), "{stored:?}");
}

// --------------------------------------------- re-review findings (Dec 12)

/// Review N1: a URL's length was bounded only by the body limit, so one
/// input URL (or abort URL) could take all ~8.6 MB of it, and live on in
/// finished jobs and the abort queue. Every URL a submit gives (input,
/// output, part, completion, abort) is capped at 8 KiB.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn n1_every_url_is_capped_at_submit() {
    let (s3, caller, bin, scratch) = (
        FakeS3::start(),
        FakeS3::start(),
        TempDir::new(),
        TempDir::new(),
    );
    let engine = start_impatient(&s3, &scratch, &by_params(&bin), 1).await;
    let hold = submit(&engine, TENANT, json!("sleep")).await;
    // A URL of exactly `len` bytes.
    let url = |len: usize| {
        let head = format!("{}/caller/k?X-Amz-Signature=", caller.endpoint());
        format!("{head}{}", "a".repeat(len - head.len()))
    };
    let mp = || caller_upload(&caller, "k", PART, 2, true);
    // Each case makes a submit whose URL of that kind is `n` bytes.
    type Case<'a> = (&'a str, Box<dyn Fn(usize) -> Submission + 'a>);
    let cases: Vec<Case> = vec![
        (
            "input",
            Box::new(|n| Submission {
                inputs: vec![crate::job::Input {
                    name: "in.bin".into(),
                    url: url(n),
                }],
                ..Submission::default()
            }),
        ),
        (
            "output",
            Box::new(|n| Submission {
                outputs: vec![Output {
                    name: "out.bin".into(),
                    url: Some(url(n)),
                    multipart: None,
                }],
                ..Submission::default()
            }),
        ),
        (
            "part",
            Box::new(|n| {
                let mut m = mp();
                m.part_urls[1] = url(n);
                Submission {
                    outputs: vec![multipart_output("out.bin", m)],
                    ..Submission::default()
                }
            }),
        ),
        (
            "completion",
            Box::new(|n| {
                let mut m = mp();
                m.complete_url = url(n);
                Submission {
                    outputs: vec![multipart_output("out.bin", m)],
                    ..Submission::default()
                }
            }),
        ),
        (
            "abort",
            Box::new(|n| {
                let mut m = mp();
                m.abort_url = Some(url(n));
                Submission {
                    outputs: vec![multipart_output("out.bin", m)],
                    ..Submission::default()
                }
            }),
        ),
    ];
    for (what, sub) in &cases {
        let accepted = engine
            .submit(TENANT, sub(crate::fetch::MAX_URL_BYTES), None)
            .await;
        let v = accepted
            .unwrap_or_else(|e| panic!("{what}: an 8 KiB URL refused: {e:?}"))
            .view;
        engine.cancel(TENANT, &v.id).await.unwrap();
        match engine
            .submit(TENANT, sub(crate::fetch::MAX_URL_BYTES + 1), None)
            .await
        {
            Err(EngineError::BadRequest(e)) => {
                assert!(
                    e.contains("longer than 8192 bytes") && !e.contains("aaaa"),
                    "{what}: {e}"
                );
            }
            other => panic!(
                "{what}: a URL over 8 KiB accepted: {:?}",
                other.map(|s| s.view.id)
            ),
        }
    }
    engine.cancel(TENANT, &hold.id).await.unwrap();
}

/// Review N1: a finished job kept its input URLs (and params) in its
/// manifest, which GET /jobs and GET /jobs/{id} read from the bucket for
/// RESULT_TTL_SECS. A finished job's manifest keeps only names.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn n1_a_finished_job_keeps_no_input_url_or_params() {
    let (s3, caller, bin, scratch) = (
        FakeS3::start(),
        FakeS3::start(),
        TempDir::new(),
        TempDir::new(),
    );
    let engine = start_impatient(&s3, &scratch, &by_params(&bin), 1).await;
    let sub = Submission {
        params: json!({"secret-param": "jcn1-param-canary"}),
        inputs: vec![crate::job::Input {
            name: "in.bin".into(),
            url: format!("{}/caller/missing?X-Amz-Signature={SIG}", caller.endpoint()),
        }],
        ..Submission::default()
    };
    let job = engine.submit(TENANT, sub, None).await.unwrap().view;
    let v = finished(&engine, &job.id).await;
    assert_eq!(v.state, JobState::Failed, "the input 404s");
    let m = manifest(&s3, &job.id);
    eprintln!(
        "n1: a finished job's inputs: {}; params: {}",
        m["inputs"], m["params"]
    );
    assert_eq!(m["inputs"], json!([{"name": "in.bin", "url": ""}]), "{m}");
    assert!(m["params"].is_null(), "{m}");
    assert!(!m.to_string().contains(SIG) && !m.to_string().contains("canary"));
}

/// A job that writes "HEAD" to its log, then makes the log sparse and
/// `log_len` bytes long (a job taken over could; no scratch space used),
/// and writes `fine.txt`; `"wait"` params make it sleep first.
fn huge_log(bin: &TempDir, log_len: &str) -> String {
    script(
        bin,
        "huge-log",
        &format!(
            "#!/bin/sh\necho HEAD\ntruncate -s {log_len} /proc/self/fd/1\n\
             echo fine > \"$JOB_OUTPUT_DIR/fine.txt\"\n"
        ),
    )
}

/// Review N2: the log upload had no size limit: a job could make its log
/// sparse and up to 5 TiB long, and the server hashed and uploaded all of
/// it. Past LOG_MAX_BYTES the log keeps its head and tail, and says so.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn n2_a_huge_log_is_cut_to_its_head_and_tail() {
    let (s3, bin, scratch) = (FakeS3::start(), TempDir::new(), TempDir::new());
    let mut cfg = testutil::config(&s3, &scratch.0, &huge_log(&bin, "64M"), None);
    cfg.log_max_bytes = 4 * MIB as u64;
    let engine = Engine::start(cfg).await.unwrap();
    let job = submit(&engine, TENANT, json!({})).await;
    let v = finished(&engine, &job.id).await;
    assert_eq!(v.state, JobState::Succeeded, "{:?}", v.error);
    let log = s3
        .object(&format!("jobs/test/{TENANT}/{}/job.log", job.id))
        .unwrap();
    eprintln!("n2: a 64 MiB log went up as {} bytes", log.len());
    assert!(log.len() <= 4 * MIB + 512, "{} bytes", log.len());
    assert!(log.starts_with(b"HEAD\n"));
    let note = "[jobcell: this log is 67108864 bytes, more than LOG_MAX_BYTES (4194304)";
    assert!(testutil_contains(&log, note), "no note of the cut");
}

fn testutil_contains(hay: &[u8], needle: &str) -> bool {
    hay.windows(needle.len()).any(|w| w == needle.as_bytes())
}

/// Review N2: a cancel while the log was uploading was lost: DELETE
/// answered 202, and the job finished `succeeded`, results and all.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn n2_a_cancel_during_the_log_upload_ends_the_job_cancelled() {
    let (s3, bin, scratch) = (FakeS3::start(), TempDir::new(), TempDir::new());
    let hold = Hold::on(&s3, |r| r.method == "PUT" && r.path.ends_with("/job.log"));
    let engine = start(&s3, &scratch, &by_params(&bin)).await;
    let job = submit(&engine, TENANT, json!("fine")).await;
    hold.wait_held().await;
    let answer = engine.cancel(TENANT, &job.id).await.unwrap();
    assert!(matches!(answer, CancelResult::Cancelling));
    hold.release();
    // Gone: its manifest deleted. (The held log PUT, its body already
    // read by the fake, may still land afterwards: an orphaned file the
    // janitor deletes, as a real store could leave it too.)
    let manifest_key = format!("jobs/test/{TENANT}/{}/manifest.json", job.id);
    eventually("the job to be gone", || s3.object(&manifest_key).is_none()).await;
    let got = engine.get(TENANT, &job.id, Duration::ZERO).await;
    eprintln!(
        "n2: after a cancel during its log upload, the job: {:?}",
        got.as_ref().map(|v| v.state)
    );
    assert!(
        matches!(got, Err(EngineError::NotFound)),
        "{:?}",
        got.map(|v| v.state)
    );
}

/// Review N2: the log upload ran outside the upload deadline: a store
/// slow to take the log kept the job's slot past UPLOAD_TIMEOUT_SECS. Now
/// past the deadline the job keeps no log, and the slot is free.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn n2_the_log_upload_keeps_to_the_upload_deadline() {
    let (s3, bin, scratch) = (FakeS3::start(), TempDir::new(), TempDir::new());
    let hold = Hold::on_every(&s3, |r| r.method == "PUT" && r.path.ends_with("/job.log"));
    let mut cfg = testutil::config(&s3, &scratch.0, &by_params(&bin), None);
    (
        cfg.upload_timeout,
        cfg.upload_idle_timeout,
        cfg.max_concurrent_jobs,
    ) = (Duration::from_secs(2), Duration::from_secs(30), 1);
    let engine = Engine::start(cfg).await.unwrap();
    let started = Instant::now();
    let a = submit(&engine, TENANT, json!("fine")).await;
    let b = submit(&engine, TENANT, json!("fine")).await;
    let va = finished(&engine, &a.id).await;
    let took = started.elapsed();
    hold.release();
    let vb = finished(&engine, &b.id).await;
    eprintln!(
        "n2: a log the store doesn't take: the job {:?} after {took:?}, log {:?}",
        va.state,
        va.log_url.is_some()
    );
    assert_eq!(va.state, JobState::Succeeded, "{:?}", va.error);
    assert!(va.log_url.is_none(), "the job kept a log it never uploaded");
    assert!(
        took < Duration::from_secs(8),
        "{took:?}: the slot was held past the deadline"
    );
    assert_eq!(vb.state, JobState::Succeeded, "{:?}", vb.error);
}

/// Re-review of f4b7233: the cut log's copy at the scratch dir's top was removed
/// only once its upload returned, so a cancel or the upload deadline that
/// won meanwhile left it there (the size of LOG_MAX_BYTES) until a restart.
/// It is unlinked as soon as it is made: none is left, however the upload
/// ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cut_log_s_copy_is_never_left_behind() {
    for ends_by in ["a cancel", "the upload deadline"] {
        let (s3, bin, scratch) = (FakeS3::start(), TempDir::new(), TempDir::new());
        let hold = Hold::on_every(&s3, |r| r.method == "PUT" && r.path.ends_with("/job.log"));
        let mut cfg = testutil::config(&s3, &scratch.0, &huge_log(&bin, "64M"), None);
        (cfg.log_max_bytes, cfg.upload_timeout) = (4 * MIB as u64, Duration::from_secs(2));
        let engine = Engine::start(cfg).await.unwrap();
        let job = submit(&engine, TENANT, json!({})).await;
        hold.wait_held().await;
        if ends_by == "a cancel" {
            engine.cancel(TENANT, &job.id).await.unwrap();
            let manifest_key = format!("jobs/test/{TENANT}/{}/manifest.json", job.id);
            eventually("the job to be gone", || s3.object(&manifest_key).is_none()).await;
        } else {
            let v = finished(&engine, &job.id).await;
            assert!(v.log_url.is_none(), "the job kept a log it never uploaded");
        }
        hold.release();
        tokio::time::sleep(Duration::from_millis(500)).await;
        let left: Vec<_> = std::fs::read_dir(&scratch.0)
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.ends_with(".log"))
            .collect();
        eprintln!(
            "log copy: a cut log's upload ended by {ends_by}: copies left at the scratch top: {left:?}"
        );
        assert!(left.is_empty(), "{ends_by}: {left:?}");
    }
}

/// Review N2: a cancel just as the job is recorded as finished is never
/// lost: it either cancels the job (202) or, if the job is already being
/// recorded, waits for that and deletes it as a finished job (204).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn n2_a_cancel_while_the_job_is_recorded_is_not_lost() {
    let (s3, bin, scratch) = (FakeS3::start(), TempDir::new(), TempDir::new());
    let hold = Hold::on(&s3, |r| {
        r.method == "PUT"
            && r.path.ends_with("/manifest.json")
            && testutil_contains(&r.body, "\"state\":\"succeeded\"")
    });
    let engine = start(&s3, &scratch, &by_params(&bin)).await;
    let job = submit(&engine, TENANT, json!("fine")).await;
    hold.wait_held().await;
    let (e, id) = (engine.clone(), job.id.clone());
    let cancel = tokio::spawn(async move { e.cancel(TENANT, &id).await });
    tokio::time::sleep(Duration::from_millis(300)).await;
    hold.release();
    let answer = cancel.await.unwrap().unwrap();
    let got = engine.get(TENANT, &job.id, Duration::ZERO).await;
    eprintln!(
        "n2: a cancel while the job was recorded: {}; the job then: {:?}",
        match answer {
            CancelResult::Cancelling => "202",
            CancelResult::Deleted => "204",
        },
        got.as_ref().map(|v| v.state)
    );
    assert!(
        matches!(answer, CancelResult::Deleted),
        "the cancel was taken, then lost"
    );
    assert!(
        matches!(got, Err(EngineError::NotFound)),
        "{:?}",
        got.map(|v| v.state)
    );
}

/// Review N4: a failed job's view didn't say which of its uploads the
/// server aborts, so a caller couldn't tell an upload left in its bucket
/// (never begun in this run, an abort dropped from a full queue) from one
/// being aborted. The view lists each multipart output it didn't complete.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn n4_a_failed_job_says_what_became_of_each_upload() {
    let (s3, caller, bin, scratch) = (
        FakeS3::start(),
        FakeS3::start(),
        TempDir::new(),
        TempDir::new(),
    );
    // a.bin is delivered first (outputs go in name order) and refused.
    fail(
        &caller,
        usize::MAX,
        |r| r.method == "PUT" && r.path.contains("/r4a"),
        || s3_error(403, "AccessDenied"),
    );
    let cmd = writer(&bin, &[("a.bin", 1024), ("b.bin", 1024), ("c.bin", 1024)]);
    let engine = start_for_outputs(&s3, &scratch, &cmd).await;
    let mut no_abort = caller_upload(&caller, "r4c", PART, 1, true);
    no_abort.abort_url = None;
    let outputs = vec![
        multipart_output("a.bin", caller_upload(&caller, "r4a", PART, 1, true)),
        multipart_output("b.bin", caller_upload(&caller, "r4b", PART, 1, true)),
        multipart_output("c.bin", no_abort),
    ];
    let job = submit_outputs(&engine, outputs).await.unwrap();
    let v = finished(&engine, &job.id).await;
    assert_eq!(v.state, JobState::Failed);
    let shown = serde_json::to_value(&v).unwrap();
    eprintln!("n4: a failed job's view: aborts {}", shown["aborts"]);
    assert_eq!(
        shown["aborts"],
        json!([
            {"name": "a.bin", "abort": "queued"},
            {"name": "b.bin", "abort": "not_begun"},
            {"name": "c.bin", "abort": "no_abort_url"},
        ])
    );
}

/// Review N5: every manifest write (each state change, each webhook
/// attempt) serialized the whole manifest, up to ~8.7 MB, and writes of
/// different jobs overlapped without bound. They go at most four at a
/// time now, so at most four such copies are made at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn n5_manifest_writes_go_four_at_a_time() {
    let (s3, scratch) = (FakeS3::start(), TempDir::new());
    let (now_in, most) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let (n, m) = (now_in.clone(), most.clone());
    s3.inject(move |r| {
        if r.method == "PUT" && r.path.ends_with("/manifest.json") {
            let at = n.fetch_add(1, Ordering::SeqCst) + 1;
            m.fetch_max(at, Ordering::SeqCst);
            std::thread::sleep(Duration::from_millis(300));
            n.fetch_sub(1, Ordering::SeqCst);
        }
        None
    });
    let store = Store::new(&testutil::config(&s3, &scratch.0, "true", None)).unwrap();
    let writes = (0..12).map(|i| {
        let store = store.clone();
        let m: Manifest = serde_json::from_value(json!({
            "id": format!("test.01936f6e-0000-7000-8000-{i:012}"), "tenant": TENANT,
            "state": "queued", "params": {}, "attempts": 0, "created_at": 0,
        }))
        .unwrap();
        tokio::spawn(async move { store.put_manifest(&m).await })
    });
    for w in writes.collect::<Vec<_>>() {
        w.await.unwrap().unwrap();
    }
    let most = most.load(Ordering::SeqCst);
    eprintln!("n5: the most manifest writes at once, of 12: {most}");
    assert_eq!(most, 4);
}
