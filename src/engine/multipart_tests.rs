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
fn fail(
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

fn s3_error(status: u16, code: &str) -> Response {
    Response::status(status).body(format!(
        "<Error><Code>{code}</Code><Message>injected</Message></Error>"
    ))
}

/// Holds the first request `matches` holds for until released (at most 20
/// s), then lets it through.
struct Hold {
    held: AtomicBool,
    release: AtomicBool,
}

impl Hold {
    fn on(s3: &FakeS3, matches: impl Fn(&Request) -> bool + Send + Sync + 'static) -> Arc<Hold> {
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

    async fn wait_held(&self) {
        let deadline = Instant::now() + Duration::from_secs(20);
        while !self.held.load(Ordering::SeqCst) {
            assert!(Instant::now() < deadline, "the request was never held");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    fn release(&self) {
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
