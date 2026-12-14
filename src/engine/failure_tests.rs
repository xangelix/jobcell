//! A failed job's `failure`, end to end on the fake S3 (`testutil.rs`).
//! When jobcell ends a job itself, the failure is jobcell's, with the code
//! of the place it failed and that code's `retryable`, and the job's `error`
//! is worded exactly as before: every test here checks it word for word.

use std::sync::Arc;
use std::time::Duration;

use serde_json::json;

use super::multipart_tests::{Hold, fail, main_types, s3_error};
use super::tests::{script, submit, until};
use super::*;
use crate::failure::By;
use crate::job::MultipartOutput;
use crate::testutil::{self, FakeS3, Request, Response, TENANT, TempDir};

async fn start(
    s3: &FakeS3,
    scratch: &TempDir,
    command: &str,
    tune: impl FnOnce(&mut Config),
) -> Arc<Engine> {
    let mut cfg = testutil::config(s3, &scratch.0, command, None);
    tune(&mut cfg);
    Engine::start(cfg).await.expect("engine starts")
}

async fn ended(engine: &Engine, id: &str) -> JobView {
    until(engine, TENANT, id, 60, |v| v.state.is_terminal())
        .await
        .expect("the job ends")
}

/// Failed with exactly `error`, and jobcell's failure `code` (no message,
/// no details: `error` says it).
fn failed_by_jobcell(v: &JobView, error: &str, code: &str, retryable: Option<bool>) {
    assert_eq!(v.state, JobState::Failed, "{:?}", v.error);
    assert_eq!(v.error.as_deref(), Some(error));
    let f = v.failure.as_ref().expect("jobcell's failure");
    assert_eq!(
        (&f.by, f.code.as_str(), f.retryable),
        (&By::Jobcell, code, retryable),
        "{error}"
    );
    assert_eq!((&f.message, &f.details), (&None, &None));
}

/// A job that writes `$JOB_OUTPUT_DIR/<name>` as its params say,
/// `"<name>:<bytes>"`, or a sparse 6 TiB file for `"<name>:sparse"`.
fn writer(bin: &TempDir) -> String {
    script(
        bin,
        "writer",
        "#!/bin/sh\nset -e\np=$(tr -d '\"' < \"$JOB_PARAMS\")\nname=${p%%:*}\nsize=${p#*:}\n\
         if [ \"$size\" = sparse ]; then truncate -s 6T \"$JOB_OUTPUT_DIR/$name\"\n\
         else head -c \"$size\" /dev/zero > \"$JOB_OUTPUT_DIR/$name\"; fi\n",
    )
}

/// Answer `GET path` on `s3` with `body`.
fn serve(s3: &FakeS3, path: &'static str, body: &'static [u8]) {
    s3.inject(move |req| {
        (req.method == "GET" && req.path == path).then(|| Response::status(200).body(body))
    });
}

fn with_inputs(name: &str, url: String) -> Submission {
    Submission {
        params: json!({}),
        inputs: vec![crate::job::Input {
            name: name.into(),
            url,
        }],
        ..Submission::default()
    }
}

fn with_output(params: &str, output: Output) -> Submission {
    Submission {
        params: json!(params),
        outputs: vec![output],
        ..Submission::default()
    }
}

async fn submitted(engine: &Arc<Engine>, sub: Submission) -> JobView {
    match engine.submit(TENANT, sub, None).await {
        Ok(s) => s.view,
        Err(e) => panic!("submit refused: {e:?}"),
    }
}

fn is_put(path: &'static str) -> impl Fn(&Request) -> bool + Send + Sync + 'static {
    move |req: &Request| req.method == "PUT" && req.path == path
}

// ------------------------------------------------------------ the command

/// A timeout is jobcell's, and the view and the manifest show its failure
/// as `{"by", "code", "retryable": null}`, with no message or details.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_timeout_is_jobcell_s() {
    let (s3, bin, scratch) = (FakeS3::start(), TempDir::new(), TempDir::new());
    let cmd = script(&bin, "sleeper", "#!/bin/sh\nexec sleep 30\n");
    let engine = start(&s3, &scratch, &cmd, |c| {
        c.job_timeout = Duration::from_secs(2)
    })
    .await;
    let a = submit(&engine, TENANT, json!({})).await;
    let v = ended(&engine, &a.id).await;
    failed_by_jobcell(&v, "timed out after 2s", "jobcell.timeout", None);
    let shown = json!({"by": "jobcell", "code": "jobcell.timeout", "retryable": null});
    assert_eq!(serde_json::to_value(&v).unwrap()["failure"], shown);
    let stored = s3
        .object(&format!("jobs/test/{TENANT}/{}/manifest.json", a.id))
        .unwrap();
    let stored: serde_json::Value = serde_json::from_slice(&stored).unwrap();
    assert_eq!(stored["failure"], shown);
}

/// A job that fails on its own and gives no failure has none: jobcell
/// sets one only when it ends the job itself. A succeeded job has none
/// either, in its view or its manifest.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_s_own_failure_is_not_jobcell_s() {
    let (s3, bin, scratch) = (FakeS3::start(), TempDir::new(), TempDir::new());
    let cmd = script(
        &bin,
        "exit-by-params",
        "#!/bin/sh\nexit \"$(cat \"$JOB_PARAMS\")\"\n",
    );
    let engine = start(&s3, &scratch, &cmd, |_| {}).await;
    let (bad, good) = (
        submit(&engine, TENANT, json!(3)).await,
        submit(&engine, TENANT, json!(0)).await,
    );
    let v = ended(&engine, &bad.id).await;
    assert_eq!(v.state, JobState::Failed);
    assert_eq!(v.error.as_deref(), Some("job exited with exit status: 3"));
    assert!(v.failure.is_none(), "{:?}", v.failure);
    let v = ended(&engine, &good.id).await;
    assert_eq!(v.state, JobState::Succeeded, "{:?}", v.error);
    assert!(serde_json::to_value(&v).unwrap().get("failure").is_none());
    let stored = s3
        .object(&format!("jobs/test/{TENANT}/{}/manifest.json", good.id))
        .unwrap();
    let stored: serde_json::Value = serde_json::from_slice(&stored).unwrap();
    assert!(stored.get("failure").is_none(), "{stored}");
}

/// A command that can't be started.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_command_that_cannot_start_is_jobcell_s() {
    let (s3, bin, scratch) = (FakeS3::start(), TempDir::new(), TempDir::new());
    let missing = bin.0.join("no-such-job");
    let engine = start(&s3, &scratch, missing.to_str().unwrap(), |_| {}).await;
    let a = submit(&engine, TENANT, json!({})).await;
    let v = ended(&engine, &a.id).await;
    failed_by_jobcell(
        &v,
        "failed to start job: No such file or directory (os error 2)",
        "jobcell.start_failed",
        None,
    );
}

/// Worker mode: a worker that can't be handed the job (its stdin is
/// closed), and one that dies with the job.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn workers_that_fail_the_job_are_jobcell_s() {
    let (s3, bin, scratch) = (FakeS3::start(), TempDir::new(), TempDir::new());
    let deaf = script(
        &bin,
        "deaf-worker",
        "#!/bin/sh\nexec 0<&-\necho '{\"ready\": true}'\nexec sleep 30\n",
    );
    let dying = script(
        &bin,
        "dying-worker",
        "#!/bin/sh\necho '{\"ready\": true}'\nread -r line\nexit 3\n",
    );
    for (cmd, error, code) in [
        (
            deaf,
            "sending the job to worker 0: Broken pipe (os error 32)",
            "jobcell.start_failed",
        ),
        (
            dying,
            "worker exited with exit status: 3",
            "jobcell.worker_died",
        ),
    ] {
        let scratch = TempDir::new();
        let engine = start(&s3, &scratch, &cmd, |c| {
            c.job_mode = JobMode::Worker;
            c.max_concurrent_jobs = 1;
        })
        .await;
        let a = submit(&engine, TENANT, json!({})).await;
        let v = ended(&engine, &a.id).await;
        failed_by_jobcell(&v, error, code, None);
    }
    drop(scratch);
}

/// Params that can't be written to the work dir (a directory is in the
/// way, made while the input is fetched).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn params_that_cannot_be_written_are_jobcell_s() {
    let (s3, inputs, bin, scratch) = (
        FakeS3::start(),
        FakeS3::start(),
        TempDir::new(),
        TempDir::new(),
    );
    let hold = Hold::on(&inputs, |r| r.method == "GET" && r.path == "/in/p.bin");
    serve(&inputs, "/in/p.bin", b"x");
    let cmd = script(&bin, "ok", "#!/bin/sh\n");
    let engine = start(&s3, &scratch, &cmd, |c| c.input_allow_private = true).await;
    let url = format!("{}/in/p.bin", inputs.endpoint());
    let a = submitted(&engine, with_inputs("p.bin", url)).await;
    hold.wait_held().await;
    std::fs::create_dir(scratch.0.join(&a.id).join("params.json")).unwrap();
    hold.release();
    let v = ended(&engine, &a.id).await;
    failed_by_jobcell(
        &v,
        "writing params: Is a directory (os error 21)",
        "jobcell.params",
        None,
    );
}

/// The scratch volume refusing the job's work dir: the server's side.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_scratch_dir_that_refuses_the_job_is_jobcell_s() {
    use std::os::unix::fs::PermissionsExt;
    // SAFETY: a plain getter.
    if unsafe { libc::geteuid() } == 0 {
        eprintln!("skipped: root writes to a read-only directory");
        return;
    }
    let (s3, scratch) = (FakeS3::start(), TempDir::new());
    let engine = start(&s3, &scratch, "true", |_| {}).await;
    let mode = |m| std::fs::set_permissions(&scratch.0, std::fs::Permissions::from_mode(m));
    mode(0o555).unwrap();
    let a = submit(&engine, TENANT, json!({})).await;
    let v = ended(&engine, &a.id).await;
    mode(0o755).unwrap();
    failed_by_jobcell(
        &v,
        "preparing scratch: Permission denied (os error 13)",
        "jobcell.internal",
        None,
    );
}

/// A job given up after `MAX_ATTEMPTS` interrupted runs (at a restart).
#[test]
fn interrupted_runs_are_jobcell_s() {
    let (s3, scratch) = (FakeS3::start(), TempDir::new());
    let id = format!("test.{}", uuid::Uuid::now_v7());
    let cfg = testutil::config(&s3, &scratch.0, "true", None);
    let rt = super::tests::runtime();
    rt.block_on(async {
        // A first start makes the bucket; the manifest is put in as a
        // previous process left it.
        drop(Engine::start(cfg.clone()).await.unwrap());
        let left: Manifest = serde_json::from_value(json!({
            "id": id, "tenant": TENANT, "state": "running", "params": {}, "attempts": 3,
            "created_at": now(),
        }))
        .unwrap();
        Store::new(&cfg).unwrap().put_manifest(&left).await.unwrap();
        let engine = Engine::start(cfg.clone()).await.unwrap();
        let v = engine.get(TENANT, &id, Duration::ZERO).await.unwrap();
        failed_by_jobcell(
            &v,
            "interrupted 3 times by server restarts",
            "jobcell.interrupted",
            None,
        );
    });
    rt.shutdown_background();
}

// ----------------------------------------------------------------- inputs

/// Inputs: a missing object and another refusal are the submitter's to fix
/// (`retryable: false`), as is an input past `MAX_INPUT_BYTES`; a store
/// that keeps failing (here a `503` on all three attempts) may pass.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inputs_fail_with_their_own_codes() {
    let (s3, inputs, bin, scratch) = (
        FakeS3::start(),
        FakeS3::start(),
        TempDir::new(),
        TempDir::new(),
    );
    fail(
        &inputs,
        1,
        |r| r.path == "/in/b.bin",
        || Response::status(403),
    );
    fail(
        &inputs,
        3,
        |r| r.path == "/in/d.bin",
        || Response::status(503),
    );
    serve(&inputs, "/in/c.bin", &[b'x'; 100]);
    let cmd = script(&bin, "ok", "#!/bin/sh\n");
    let engine = start(&s3, &scratch, &cmd, |c| {
        c.input_allow_private = true;
        c.max_input_bytes = 10;
    })
    .await;
    let at = |name: &str| format!("{}/in/{name}", inputs.endpoint());
    let mut jobs = vec![];
    for name in ["a.bin", "b.bin", "c.bin", "d.bin"] {
        jobs.push(submitted(&engine, with_inputs(name, at(name))).await.id);
    }
    let expected = [
        (
            format!("fetching input a.bin ({}): HTTP 404 Not Found", at("a.bin")),
            "jobcell.input.not_found",
            Some(false),
        ),
        (
            format!("fetching input b.bin ({}): HTTP 403 Forbidden", at("b.bin")),
            "jobcell.input.refused",
            Some(false),
        ),
        (
            format!(
                "input c.bin ({}) is larger than MAX_INPUT_BYTES (10)",
                at("c.bin")
            ),
            "jobcell.input.too_large",
            Some(false),
        ),
        (
            format!(
                "fetching input d.bin ({}): HTTP 503 Service Unavailable",
                at("d.bin")
            ),
            "jobcell.input.unreachable",
            Some(true),
        ),
    ];
    for (id, (error, code, retryable)) in jobs.iter().zip(expected) {
        let v = ended(&engine, id).await;
        failed_by_jobcell(&v, &error, code, retryable);
    }
}

/// No log line of `id`'s says it retried: a refusal fails at once.
fn no_retry(id: &str) {
    let logs = testutil::logs();
    let retried: Vec<&str> = logs
        .lines()
        .filter(|l| l.contains(id) && l.contains("retrying"))
        .collect();
    assert!(retried.is_empty(), "{retried:?}");
}

/// The words a failure's `error` holds.
fn text(e: &Cause) -> &str {
    &e.message
}

/// The address guard's refusals are the submitter's (`retryable: false`)
/// and fail at once: a name that resolves only to non-public addresses (as
/// `localhost` does), for an input, a declared output, and a part of a
/// multipart one. Never `unreachable`, which a client may resubmit forever.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_address_guard_s_refusals_are_the_submitter_s() {
    testutil::logs();
    let (s3, bin, scratch) = (FakeS3::start(), TempDir::new(), TempDir::new());
    let engine = start(&s3, &scratch, &writer(&bin), |_| {}).await;
    let port = s3.endpoint().rsplit(':').next().unwrap().to_string();
    let at = |name: &str| format!("http://localhost:{port}/caller/{name}");
    let input = submitted(&engine, with_inputs("a.bin", at("a.bin"))).await;
    let put = Output {
        name: "o.bin".into(),
        url: Some(at("o.bin")),
        multipart: None,
    };
    let output = submitted(&engine, with_output("o.bin:10", put)).await;
    let parts = Output {
        name: "p.bin".into(),
        url: None,
        multipart: Some(Arc::new(MultipartOutput {
            part_size: 5 * 1024 * 1024,
            part_urls: vec![format!("{}?partNumber=1&uploadId=u", at("p.bin"))],
            complete_url: format!("{}?uploadId=u", at("p.bin")),
            abort_url: None,
        })),
    };
    let part = submitted(&engine, with_output("p.bin:10", parts)).await;
    let refused = "error sending request: client error (Connect): dns error: error resolving DNS: localhost resolves \
                   only to non-public addresses (INPUT_ALLOW_PRIVATE is off)";
    for (id, error, code) in [
        (
            &input.id,
            format!("fetching input a.bin ({}): {refused}", at("a.bin")),
            "jobcell.input.refused",
        ),
        (
            &output.id,
            format!("delivering output o.bin ({}): {refused}", at("o.bin")),
            "jobcell.upload.refused",
        ),
        (
            &part.id,
            format!("output p.bin: part 1 of 1 ({}): {refused}", at("p.bin")),
            "jobcell.upload.refused",
        ),
    ] {
        let v = ended(&engine, id).await;
        failed_by_jobcell(&v, &error, code, Some(false));
        no_retry(id);
    }
}

/// A redirect to a non-public address, and one to a name that resolves only
/// to one, are refused too, and at once: the first request is the only one.
/// (A host taken to loopback past the guard stands in for a public store.)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn redirects_the_guard_refuses_are_the_submitter_s() {
    let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (counted, target) = (hits.clone(), FakeS3::start());
    let port = target.endpoint().rsplit(':').next().unwrap().to_string();
    let to = port.clone();
    let server = testutil::Server::start(Arc::new(move |req: &Request| {
        counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let host = if req.path == "/literal" {
            "127.0.0.1"
        } else {
            "localhost"
        };
        Response::status(302).header("location", &format!("http://{host}:{to}/x"))
    }));
    let client = crate::fetch::client_resolving(false, "store.example.com", server.addr);
    for (path, refusal) in [
        (
            "/literal",
            "error following redirect: redirect to a non-public address".to_string(),
        ),
        (
            "/name",
            "error sending request: client error (Connect): dns error: error resolving DNS: localhost resolves only \
             to non-public addresses (INPUT_ALLOW_PRIVATE is off)"
                .to_string(),
        ),
    ] {
        let root = TempDir::new();
        std::fs::create_dir_all(root.0.join("job/in")).unwrap();
        let url = format!("http://store.example.com:{}{path}", server.addr.port());
        let input = crate::job::Input {
            name: "a.bin".into(),
            url: url.clone(),
        };
        let before = hits.load(std::sync::atomic::Ordering::SeqCst);
        let fetched = crate::fetch::fetch_all(
            &client,
            &[input],
            (&root.0, crate::safefs::Perms::umask(0o666)),
            std::path::Path::new("job/in"),
            0,
            std::path::Path::new("job/progress.json"),
        )
        .await;
        let e = fetched.expect_err("the guard refuses it");
        assert_eq!(text(&e), format!("fetching input a.bin ({url}): {refusal}"));
        assert_eq!(e.code, Code::InputRefused);
        let once = hits.load(std::sync::atomic::Ordering::SeqCst) - before;
        assert_eq!(once, 1, "{path}: tried again");
    }
}

// ---------------------------------------------------------------- uploads

/// Declared outputs to the caller's store: a refusal (of a `PUT`, of a
/// part) and an output larger than the part URLs it was given are the
/// submitter's to fix; a store that keeps failing may pass; an output the
/// job didn't write can't be told.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn declared_outputs_fail_with_their_own_codes() {
    let (s3, caller, bin, scratch) = (
        FakeS3::start(),
        FakeS3::start(),
        TempDir::new(),
        TempDir::new(),
    );
    fail(&caller, 1, is_put("/caller/r.bin"), || {
        Response::status(403)
    });
    fail(&caller, 3, is_put("/caller/u.bin"), || {
        Response::status(503)
    });
    fail(
        &caller,
        1,
        |r| r.method == "PUT" && r.path == "/caller/p.bin",
        || s3_error(403, "AccessDenied"),
    );
    let engine = start(&s3, &scratch, &writer(&bin), |c| {
        c.input_allow_private = true;
    })
    .await;
    let url = |name: &str| format!("{}/caller/{name}", caller.endpoint());
    let put = |name: &str| Output {
        name: name.into(),
        url: Some(url(name)),
        multipart: None,
    };
    let parts = |name: &str, n: usize| {
        let id = caller.create_upload(name);
        let at = |q: &str| format!("{}?{q}&X-Amz-Signature=s", url(name));
        Output {
            name: name.into(),
            url: None,
            multipart: Some(Arc::new(MultipartOutput {
                part_size: 5 * 1024 * 1024,
                part_urls: (1..=n)
                    .map(|k| at(&format!("partNumber={k}&uploadId={id}")))
                    .collect(),
                complete_url: at(&format!("uploadId={id}")),
                abort_url: None,
            })),
        }
    };
    let cases = [
        (
            with_output("r.bin:10", put("r.bin")),
            format!(
                "delivering output r.bin ({}): HTTP 403 Forbidden",
                url("r.bin")
            ),
            "jobcell.upload.refused",
            Some(false),
        ),
        (
            with_output("p.bin:10", parts("p.bin", 1)),
            format!(
                "output p.bin: part 1 of 1 ({}): HTTP 403 Forbidden (AccessDenied)",
                url("p.bin")
            ),
            "jobcell.upload.refused",
            Some(false),
        ),
        (
            with_output("big.bin:6291456", parts("big.bin", 1)),
            format!(
                "output big.bin ({}): 6291456 bytes need 2 parts of 5242880 bytes, but 1 part \
                 URLs were given",
                url("big.bin")
            ),
            "jobcell.upload.too_large",
            Some(false),
        ),
        (
            with_output("u.bin:10", put("u.bin")),
            format!(
                "delivering output u.bin ({}): HTTP 503 Service Unavailable",
                url("u.bin")
            ),
            "jobcell.upload.unreachable",
            Some(true),
        ),
        (
            with_output("other.txt:1", put("m.bin")),
            "the job did not produce its declared output \"m.bin\"".to_string(),
            "jobcell.upload.missing_output",
            None,
        ),
    ];
    let mut jobs = vec![];
    for (sub, error, code, retryable) in cases {
        jobs.push((submitted(&engine, sub).await.id, error, code, retryable));
    }
    for (id, error, code, retryable) in jobs {
        let v = ended(&engine, &id).await;
        failed_by_jobcell(&v, &error, code, retryable);
    }
}

/// Results in the server's own bucket: larger than one object may be (a
/// sparse 6 TiB file), a store that answers `503` (a single `PUT` isn't
/// retried), and one that refuses (the server's side).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn results_fail_with_their_own_codes() {
    let (s3, bin, scratch) = (FakeS3::start(), TempDir::new(), TempDir::new());
    let own = |name: &'static str| {
        move |r: &Request| r.method == "PUT" && r.path.ends_with(&format!("/files/{name}"))
    };
    fail(&s3, 1, own("slow.txt"), || s3_error(503, "SlowDown"));
    fail(&s3, 1, own("denied.txt"), || s3_error(403, "AccessDenied"));
    let engine = start(&s3, &scratch, &writer(&bin), |_| {}).await;
    let (huge, slow, denied) = (
        submit(&engine, TENANT, json!("huge.bin:sparse")).await,
        submit(&engine, TENANT, json!("slow.txt:10")).await,
        submit(&engine, TENANT, json!("denied.txt:10")).await,
    );
    let v = ended(&engine, &huge.id).await;
    failed_by_jobcell(
        &v,
        &format!(
            "uploading huge.bin: jobs/test/{TENANT}/{}/files/huge.bin: 6597069766656 bytes is \
             more than one object may hold (5 TiB)",
            huge.id
        ),
        "jobcell.upload.too_large",
        Some(false),
    );
    let v = ended(&engine, &slow.id).await;
    failed_by_jobcell(
        &v,
        "uploading slow.txt: HTTP 503 Service Unavailable: SlowDown: injected",
        "jobcell.upload.unreachable",
        Some(true),
    );
    let v = ended(&engine, &denied.id).await;
    failed_by_jobcell(
        &v,
        "uploading denied.txt: HTTP 403 Forbidden: AccessDenied: injected",
        "jobcell.internal",
        None,
    );
}

/// The upload phase past `UPLOAD_TIMEOUT_SECS`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upload_past_its_deadline_is_jobcell_s() {
    let (s3, caller, bin, scratch) = (
        FakeS3::start(),
        FakeS3::start(),
        TempDir::new(),
        TempDir::new(),
    );
    let hold = Hold::on(&caller, is_put("/caller/t.bin"));
    let engine = start(&s3, &scratch, &writer(&bin), |c| {
        c.input_allow_private = true;
        c.upload_timeout = Duration::from_secs(1);
    })
    .await;
    let output = Output {
        name: "t.bin".into(),
        url: Some(format!("{}/caller/t.bin", caller.endpoint())),
        multipart: None,
    };
    let a = submitted(&engine, with_output("t.bin:10", output)).await;
    let v = ended(&engine, &a.id).await;
    hold.release();
    failed_by_jobcell(
        &v,
        "uploading timed out after 1s (UPLOAD_TIMEOUT_SECS)",
        "jobcell.upload.timeout",
        None,
    );
}

// ------------------------------------------------------- the job's own

/// A canary in every invalid failure below: no log line may hold it.
const CANARY: &str = "jcfail-canary";

/// The one log line saying why `id`'s failure was ignored.
fn ignored_once(logs: &str, id: &str, what: &str, why: &str) {
    let lines: Vec<&str> = logs
        .lines()
        .filter(|l| l.contains(id) && l.contains(what))
        .collect();
    assert_eq!(lines.len(), 1, "{id}: {lines:?}");
    assert!(
        lines[0].ends_with(&format!("{what}: {why}")),
        "{}",
        lines[0]
    );
}

/// A job that fails on its own gives its failure in `$JOB_FAILURE`: `by`
/// is the server's (the file's own `by` is ignored), and `error` is as
/// ever, from `$JOB_ERROR_FILE` when it wrote both. A job that succeeds
/// has none, whatever it wrote.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_s_failure_file_is_its_failure() {
    let (s3, bin, scratch) = (FakeS3::start(), TempDir::new(), TempDir::new());
    let cmd = script(
        &bin,
        "failing",
        "#!/bin/sh\ncase \"$(tr -d '\"' < \"$JOB_PARAMS\")\" in\n\
         both) echo 'line 3: bad header' > \"$JOB_ERROR_FILE\"\n\
         printf '%s' '{\"code\": \"input.invalid\", \"retryable\": false, \"message\": \"the \
         header on line 3\", \"details\": {\"line\": 3}, \"by\": \"jobcell\"}' > \"$JOB_FAILURE\"\n\
         exit 2 ;;\n\
         only) printf '%s' '{\"code\": \"tool.crashed\"}' > \"$JOB_FAILURE\"; exit 70 ;;\n\
         deepest) printf '{\"code\": \"deep.ok\", \"details\": {\"a\": %s1%s}}' \
         \"$(printf '%62s' '' | tr ' ' '[')\" \"$(printf '%62s' '' | tr ' ' ']')\" > \"$JOB_FAILURE\"; exit 1 ;;\n\
         *) printf '%s' '{\"code\": \"tool.crashed\"}' > \"$JOB_FAILURE\" ;;\nesac\n",
    );
    let engine = start(&s3, &scratch, &cmd, |_| {}).await;
    let (both, only, ok, deepest) = (
        submit(&engine, TENANT, json!("both")).await,
        submit(&engine, TENANT, json!("only")).await,
        submit(&engine, TENANT, json!("ok")).await,
        submit(&engine, TENANT, json!("deepest")).await,
    );
    // 64 levels, the most: kept, and read back from the stored manifest.
    let v = ended(&engine, &deepest.id).await;
    assert_eq!(v.error.as_deref(), Some("job exited with exit status: 1"));
    let shown = serde_json::to_value(&v).unwrap();
    assert_eq!(shown["failure"]["code"], "deep.ok");
    assert!(shown["failure"]["details"]["a"].is_array());
    let v = ended(&engine, &both.id).await;
    assert_eq!(
        (v.state, v.error.as_deref()),
        (
            JobState::Failed,
            Some("line 3: bad header (job exited with exit status: 2)")
        )
    );
    assert_eq!(
        serde_json::to_value(&v).unwrap()["failure"],
        json!({"by": "job", "code": "input.invalid", "retryable": false,
               "message": "the header on line 3", "details": {"line": 3}})
    );
    let v = ended(&engine, &only.id).await;
    assert_eq!(v.error.as_deref(), Some("job exited with exit status: 70"));
    assert_eq!(
        serde_json::to_value(&v).unwrap()["failure"],
        json!({"by": "job", "code": "tool.crashed", "retryable": null})
    );
    let v = ended(&engine, &ok.id).await;
    assert_eq!(v.state, JobState::Succeeded, "{:?}", v.error);
    assert!(v.failure.is_none());
}

/// When jobcell ends the job itself, its failure stands and the job's file
/// isn't read: a timeout, and an upload refused after the command
/// succeeded.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jobcell_s_failure_stands_over_the_job_s() {
    let (s3, caller, bin) = (FakeS3::start(), FakeS3::start(), TempDir::new());
    let cmd = script(
        &bin,
        "writes-a-failure",
        "#!/bin/sh\nprintf '%s' '{\"code\": \"mine.instead\"}' > \"$JOB_FAILURE\"\n\
         echo x > \"$JOB_OUTPUT_DIR/out.bin\"\nif [ \"$(cat \"$JOB_PARAMS\")\" = '\"slow\"' ]; \
         then exec sleep 30; fi\n",
    );
    let scratch = TempDir::new();
    let engine = start(&s3, &scratch, &cmd, |c| {
        c.job_timeout = Duration::from_secs(2)
    })
    .await;
    let a = submit(&engine, TENANT, json!("slow")).await;
    let v = ended(&engine, &a.id).await;
    failed_by_jobcell(&v, "timed out after 2s", "jobcell.timeout", None);

    fail(&caller, 1, is_put("/caller/out.bin"), || {
        Response::status(403)
    });
    let scratch = TempDir::new();
    let engine = start(&s3, &scratch, &cmd, |c| c.input_allow_private = true).await;
    let url = format!("{}/caller/out.bin", caller.endpoint());
    let output = Output {
        name: "out.bin".into(),
        url: Some(url.clone()),
        multipart: None,
    };
    let a = submitted(&engine, with_output("fast", output)).await;
    let v = ended(&engine, &a.id).await;
    failed_by_jobcell(
        &v,
        &format!("delivering output out.bin ({url}): HTTP 403 Forbidden"),
        "jobcell.upload.refused",
        Some(false),
    );
}

/// A `$JOB_FAILURE` that isn't valid is ignored: no failure, `error`
/// unchanged, and one log line that says why without any of its content.
/// Not JSON, a jobcell code, an invalid code, a wrong type, a link to a
/// valid file elsewhere, a FIFO, a file over 16 KiB, and one nested 100
/// levels (fine for JSON, but a manifest holding it wouldn't read back).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalid_failure_files_are_ignored() {
    testutil::logs();
    let (s3, bin, scratch, outside) = (
        FakeS3::start(),
        TempDir::new(),
        TempDir::new(),
        TempDir::new(),
    );
    let valid = outside.0.join("valid.json");
    std::fs::write(
        &valid,
        format!(r#"{{"code": "from.elsewhere", "message": "{CANARY}"}}"#),
    )
    .unwrap();
    let cmd = script(
        &bin,
        "invalid",
        &format!(
            "#!/bin/sh\nf=\"$JOB_FAILURE\"\ncase \"$(tr -d '\"' < \"$JOB_PARAMS\")\" in\n\
             garbage) printf '{CANARY} not json' > \"$f\" ;;\n\
             reserved) printf '%s' '{{\"code\": \"jobcell.timeout\", \"message\": \"{CANARY}\"}}' \
             > \"$f\" ;;\n\
             badcode) printf '%s' '{{\"code\": \"Not-Valid {CANARY}\"}}' > \"$f\" ;;\n\
             types) printf '%s' '{{\"code\": \"x\", \"retryable\": \"{CANARY}\"}}' > \"$f\" ;;\n\
             link) ln -s {valid} \"$f\" ;;\n\
             fifo) mkfifo \"$f\" ;;\n\
             big) printf '{{\"code\": \"x\", \"message\": \"%s{CANARY}\"}}' \
             \"$(head -c 16384 /dev/zero | tr '\\0' a)\" > \"$f\" ;;\n\
             deep) printf '{{\"code\": \"x\", \"details\": {{\"{CANARY}\": %s1%s}}}}' \
             \"$(printf '%98s' '' | tr ' ' '[')\" \"$(printf '%98s' '' | tr ' ' ']')\" > \"$f\" ;;\n\
             esac\nexit 1\n",
            valid = valid.display()
        ),
    );
    let engine = start(&s3, &scratch, &cmd, |_| {}).await;
    let not_a_file = "it is not a regular file the server can read without following a link";
    let cases = [
        ("garbage", "it is not valid JSON"),
        (
            "reserved",
            "its code starts with jobcell., which only jobcell gives",
        ),
        (
            "badcode",
            "its code is not lowercase segments of a-z, 0-9 and _ joined by dots, at most 64 \
             characters",
        ),
        ("types", "its retryable is not true, false or null"),
        ("link", not_a_file),
        ("fifo", not_a_file),
        ("big", "it is larger than 16 KiB"),
        ("deep", "it is nested more than 64 levels deep"),
    ];
    let mut jobs = vec![];
    for (kind, why) in cases {
        jobs.push((submit(&engine, TENANT, json!(kind)).await.id, kind, why));
    }
    for (id, kind, _) in &jobs {
        let v = ended(&engine, id).await;
        assert_eq!(
            (v.state, v.error.as_deref()),
            (JobState::Failed, Some("job exited with exit status: 1")),
            "{kind}"
        );
        assert!(v.failure.is_none(), "{kind}: {:?}", v.failure);
    }
    let logs = testutil::logs();
    for (id, _, why) in &jobs {
        ignored_once(&logs, id, "ignoring the job's $JOB_FAILURE", why);
    }
    assert!(
        !logs.contains(CANARY),
        "a log line holds a failure's content"
    );
}

/// Worker mode: the failure rides the reply (`{"ok": false, "error",
/// "failure"}`) and is checked as `$JOB_FAILURE` is. One that isn't valid
/// is ignored, and logged without its content; one nested too deep to read
/// never costs the reply itself (its `error` still counts); an `ok: true`
/// reply's is never read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_s_reply_carries_its_failure() {
    testutil::logs();
    let (s3, bin, scratch) = (FakeS3::start(), TempDir::new(), TempDir::new());
    let cmd = script(
        &bin,
        "worker",
        &format!(
            "#!/bin/sh\necho '{{\"ready\": true}}'\nwhile read -r line; do\n\
             p=$(echo \"$line\" | sed -n 's/.*\"params\":\"\\([^\"]*\\)\".*/\\1/p')\n\
             case \"$(tr -d '\"' < \"$p\")\" in\n\
             given) echo '{{\"ok\": false, \"error\": \"bad input\", \"failure\": {{\"code\": \
             \"input.invalid\", \"retryable\": false, \"details\": {{\"field\": \"lang\"}}}}}}' ;;\n\
             reserved) echo '{{\"ok\": false, \"error\": \"bad input\", \"failure\": {{\"code\": \
             \"jobcell.timeout\", \"message\": \"{CANARY}\"}}}}' ;;\n\
             shape) echo '{{\"ok\": false, \"failure\": [\"{CANARY}\"]}}' ;;\n\
             big) printf '{{\"ok\": false, \"failure\": {{\"code\": \"x\", \"message\": \
             \"%s{CANARY}\"}}}}\\n' \"$(head -c 17000 /dev/zero | tr '\\0' a)\" ;;\n\
             deep) printf '{{\"ok\": false, \"error\": \"bad input\", \"failure\": {{\"code\": \
             \"x\", \"details\": {{\"{CANARY}\": %s1%s}}}}}}\\n' \"$(printf '%200s' '' | tr ' ' '[')\" \
             \"$(printf '%200s' '' | tr ' ' ']')\" ;;\n\
             *) echo '{{\"ok\": true, \"failure\": {{\"code\": \"never.read\"}}}}' ;;\n\
             esac\ndone\n"
        ),
    );
    let engine = start(&s3, &scratch, &cmd, |c| {
        c.job_mode = JobMode::Worker;
        c.max_concurrent_jobs = 1;
    })
    .await;
    let mut jobs = vec![];
    for kind in ["given", "reserved", "shape", "big", "deep", "fine"] {
        jobs.push(submit(&engine, TENANT, json!(kind)).await.id);
    }
    let v = ended(&engine, &jobs[0]).await;
    assert_eq!(v.error.as_deref(), Some("bad input (job failed)"));
    assert_eq!(
        serde_json::to_value(&v).unwrap()["failure"],
        json!({"by": "job", "code": "input.invalid", "retryable": false,
               "details": {"field": "lang"}})
    );
    let what = "ignoring the failure in the worker's reply";
    for (id, error, why) in [
        (
            &jobs[1],
            "bad input (job failed)",
            "its code starts with jobcell., which only jobcell gives",
        ),
        (&jobs[2], "job failed", "it is not a JSON object"),
        (&jobs[3], "job failed", "it is larger than 16 KiB"),
        (
            &jobs[4],
            "bad input (job failed)",
            "it can't be read (nested more than 128 levels deep, or given twice)",
        ),
    ] {
        let v = ended(&engine, id).await;
        assert_eq!(
            (v.state, v.error.as_deref()),
            (JobState::Failed, Some(error))
        );
        assert!(v.failure.is_none(), "{:?}", v.failure);
        ignored_once(&testutil::logs(), id, what, why);
    }
    let v = ended(&engine, &jobs[5]).await;
    assert_eq!(v.state, JobState::Succeeded, "{:?}", v.error);
    assert!(v.failure.is_none());
    assert!(!testutil::logs().contains(CANARY));
}

// --------------------------------------------------------------- manifests

/// (parity: skip) A stored failure never fails its manifest, which the
/// janitor would delete: an unknown `by` (a later version's) reads back and
/// is kept as it is, and a failure that doesn't read as one (a malformed
/// field, a wrong shape) is left out alone. Every job is kept by a sweep.
#[test]
fn a_stored_failure_never_fails_its_manifest() {
    let (s3, scratch) = (FakeS3::start(), TempDir::new());
    let cfg = testutil::config(&s3, &scratch.0, "true", None);
    let t = now();
    let cases = [
        json!({"by": "something_new", "code": "x.y", "retryable": true, "message": "m", "since": 3}),
        json!({"by": "jobcell", "code": "jobcell.timeout", "retryable": "maybe"}),
        json!({"by": "job", "code": 5}),
        json!({"by": 5, "code": "x"}),
        json!({"by": "job", "code": "x", "details": [1]}),
        json!("a string"),
        json!([1, 2]),
    ];
    let rt = super::tests::runtime();
    rt.block_on(async {
        drop(Engine::start(cfg.clone()).await.unwrap());
        let store = Store::new(&cfg).unwrap();
        let mut ids = vec![];
        for failure in &cases {
            let id = format!("test.{}", uuid::Uuid::now_v7());
            let m = json!({
                "id": id, "tenant": TENANT, "state": "failed", "params": null, "attempts": 1,
                "created_at": t, "finished_at": t, "expires_at": t + 3600,
                "error": "job exited with exit status: 2", "failure": failure,
            });
            let bytes = serde_json::to_vec(&m).unwrap();
            store
                .put_manifest_with(TENANT, &id, move || bytes)
                .await
                .unwrap();
            ids.push(id);
        }
        let engine = Engine::start(cfg.clone()).await.unwrap();
        for (i, id) in ids.iter().enumerate() {
            let v = engine.get(TENANT, id, Duration::ZERO).await.expect("kept");
            assert_eq!(v.error.as_deref(), Some("job exited with exit status: 2"));
            let shown = serde_json::to_value(&v).unwrap();
            if i == 0 {
                assert_eq!(
                    shown["failure"],
                    json!({"by": "something_new", "code": "x.y", "retryable": true, "message": "m"})
                );
            } else {
                assert!(shown.get("failure").is_none(), "{i}: {shown}");
            }
        }
        assert_eq!(
            engine.sweep().await.unwrap(),
            0,
            "the janitor deleted a job"
        );
        for id in &ids {
            let key = format!("jobs/test/{TENANT}/{id}/manifest.json");
            assert!(s3.object(&key).is_some(), "{key} is gone");
        }
        // Written back as it was read: the unknown `by` kept.
        let m: Manifest = serde_json::from_slice(
            &s3.object(&format!("jobs/test/{TENANT}/{}/manifest.json", ids[0]))
                .unwrap(),
        )
        .unwrap();
        let again: serde_json::Value = serde_json::to_value(&m).unwrap();
        assert_eq!(again["failure"]["by"], "something_new");
    });
    rt.shutdown_background();
}

/// A manifest written before `failure` existed reads back unchanged: its
/// `error`, and no failure. And one with a failure loads with `main`'s
/// types too (they ignore keys they don't know), so a rollback keeps it.
#[test]
fn manifests_with_and_without_a_failure_read_back() {
    let (s3, scratch) = (FakeS3::start(), TempDir::new());
    let id = format!("test.{}", uuid::Uuid::now_v7());
    let cfg = testutil::config(&s3, &scratch.0, "true", None);
    let rt = super::tests::runtime();
    rt.block_on(async {
        drop(Engine::start(cfg.clone()).await.unwrap());
        let t = now();
        let old: Manifest = serde_json::from_value(json!({
            "id": id, "tenant": TENANT, "state": "failed", "params": null, "attempts": 1,
            "created_at": t, "finished_at": t, "expires_at": t + 3600,
            "error": "job exited with exit status: 2",
        }))
        .unwrap();
        assert!(old.failure.is_none());
        let store = Store::new(&cfg).unwrap();
        store.put_manifest(&old).await.unwrap();
        let engine = Engine::start(cfg.clone()).await.unwrap();
        let v = engine.get(TENANT, &id, Duration::ZERO).await.unwrap();
        assert_eq!(
            (v.state, v.error.as_deref()),
            (JobState::Failed, Some("job exited with exit status: 2"))
        );
        assert!(v.failure.is_none());
        assert!(serde_json::to_value(&v).unwrap().get("failure").is_none());

        let mut new = old.clone();
        new.failure = Some(Code::Timeout.because("timed out after 2s").failure());
        let bytes = serde_json::to_vec(&new).unwrap();
        let back: Manifest = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(back.failure, new.failure);
        let main: main_types::Manifest = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            main.error.as_deref(),
            Some("job exited with exit status: 2")
        );
    });
    rt.shutdown_background();
}
