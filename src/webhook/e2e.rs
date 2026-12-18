//! End to end: a real engine on the fake S3 (`testutil.rs`), delivering to
//! local receivers. Loopback is reached through `CALLBACK_ALLOW` (with
//! `CALLBACK_ALLOW_HTTP`), the way a deployment allows an internal receiver.

use std::sync::Arc;
use std::time::{Duration, Instant};

use super::tests::{secret_bytes, verify};
use super::*;
use crate::config::Webhooks;
use crate::engine::{CancelResult, Engine, EngineError, Submission};
use crate::job::{JobView, now};
use crate::testutil::{self, FakeS3, Receiver, Request, Response, TENANT, TempDir};

const LOOPBACK: &str = "127.0.0.1/32";

struct Harness {
    engine: Arc<Engine>,
    clock: Clock,
    _scratch: TempDir,
}

async fn start(s3: &FakeS3, command: &str, webhooks: Option<Webhooks>, clock: Clock) -> Harness {
    let scratch = TempDir::new();
    let cfg = testutil::config(s3, &scratch.0, command, webhooks);
    let engine = Engine::start_with(cfg, clock.clone())
        .await
        .expect("engine starts");
    Harness {
        engine,
        clock,
        _scratch: scratch,
    }
}

fn loopback() -> Option<Webhooks> {
    Some(testutil::webhooks(LOOPBACK, true))
}

fn with_callback(url: &str, events: Option<Vec<JobState>>) -> Submission {
    Submission {
        callback_url: Some(url.into()),
        callback_events: events,
        ..Submission::default()
    }
}

async fn submit(h: &Harness, url: &str, events: Option<Vec<JobState>>) -> JobView {
    match h
        .engine
        .submit(TENANT, with_callback(url, events), None)
        .await
    {
        Ok(s) => s.view,
        Err(e) => panic!("submit refused: {e:?}"),
    }
}

/// Poll `GET /jobs/{id}` until `done` holds (at most 20 s).
async fn until(engine: &Engine, id: &str, what: &str, done: impl Fn(&JobView) -> bool) -> JobView {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let got = engine.get(TENANT, id, Duration::ZERO).await;
        match got {
            Ok(v) if done(&v) => return v,
            other if Instant::now() > deadline => panic!("timed out waiting for {what}: {other:?}"),
            _ => tokio::time::sleep(Duration::from_millis(20)).await,
        }
    }
}

/// Wait (blocking) until `f` holds, at most 20 s.
fn wait(what: &str, mut f: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !f() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

async fn received(rx: &Receiver, n: usize) -> Vec<Request> {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let reqs = rx.requests();
        if reqs.len() >= n {
            return reqs;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {n} request(s), got {}",
            reqs.len()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Finished, and no delivery pending.
fn settled(v: &JobView) -> bool {
    v.state.is_terminal()
        && v.deliveries
            .iter()
            .all(|d| d.status != DeliveryStatus::Pending)
}

fn attempts(v: &JobView) -> u32 {
    v.deliveries.first().map_or(0, |d| d.attempts)
}

/// The receiver's view of a request: the signature checks out with `whsec`.
fn assert_signed(r: &Request, whsec: &str) {
    let ts = r.header("webhook-timestamp").expect("webhook-timestamp");
    let now = ts.parse::<u64>().expect("integer timestamp");
    let (id, sig) = (
        r.header("webhook-id").expect("webhook-id"),
        r.header("webhook-signature").expect("signature"),
    );
    assert!(sig.starts_with("v1,") && !sig.contains(' '), "{sig}");
    assert!(
        verify(whsec, id, ts, sig, &r.body, now),
        "signature does not verify"
    );
}

fn body(r: &Request) -> serde_json::Value {
    serde_json::from_slice(&r.body).expect("JSON body")
}

/// Answer 500 to the first request, then `then`.
fn fail_once(rx: &Receiver, then: u16) {
    let mut n = 0;
    rx.answer(move |_| {
        n += 1;
        Response::status(if n == 1 { 500 } else { then })
    });
}

// --------------------------------------------------------------- delivery

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delivers_a_signed_webhook_for_the_terminal_state_by_default() {
    let (s3, rx) = (FakeS3::start(), Receiver::start());
    let h = start(&s3, "true", loopback(), Clock::System).await;
    let view = submit(&h, &rx.url("/hooks/jobcell?team=a"), None).await;
    let whsec = view
        .callback_secret
        .clone()
        .expect("the submit response has the secret");
    assert!(whsec.starts_with("whsec_") && secret_bytes(&whsec).len() == 32);
    assert_eq!(
        view.callback_events,
        Some(vec![
            JobState::Succeeded,
            JobState::Failed,
            JobState::Cancelled
        ])
    );

    let done = until(&h.engine, &view.id, "the delivery", |v| {
        settled(v) && !v.deliveries.is_empty()
    })
    .await;
    assert_eq!(done.state, JobState::Succeeded);
    assert_eq!(done.callback_secret, None, "GET never shows the secret");
    let d = &done.deliveries[0];
    assert_eq!(
        (done.deliveries.len(), d.event, d.status, d.attempts),
        (1, JobState::Succeeded, DeliveryStatus::Delivered, 1)
    );
    assert_eq!(d.id, delivery_id(&view.id, JobState::Succeeded));

    let reqs = rx.requests();
    assert_eq!(reqs.len(), 1);
    let r = &reqs[0];
    assert_eq!(
        (r.method.as_str(), r.path.as_str(), r.query.as_str()),
        ("POST", "/hooks/jobcell", "team=a")
    );
    assert_eq!(r.header("content-type"), Some("application/json"));
    assert!(
        r.header("user-agent")
            .is_some_and(|ua| ua.starts_with("jobcell/"))
    );
    assert_eq!(r.header("webhook-id"), Some(d.id.as_str()));
    assert_signed(r, &whsec);
    let wrong = ServerKey::new(b"another-server-key-0123456789abcdef0123456789")
        .job_secret(&view.id)
        .encoded();
    let ts = r.header("webhook-timestamp").unwrap();
    assert!(!verify(
        &wrong,
        &d.id,
        ts,
        r.header("webhook-signature").unwrap(),
        &r.body,
        ts.parse().unwrap()
    ));

    let finished = done.finished_at.expect("finished");
    assert_eq!(
        body(r),
        serde_json::json!({
            "type": "job.succeeded",
            "timestamp": rfc3339(finished),
            "data": {"id": view.id, "state": "succeeded", "error": null, "created_at": view.created_at, "updated_at": finished},
        })
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_the_listed_states_are_sent_in_state_order() {
    let (s3, rx) = (FakeS3::start(), Receiver::start());
    let h = start(&s3, "true", loopback(), Clock::System).await;
    let events = vec![
        JobState::Succeeded,
        JobState::Running,
        JobState::Queued,
        JobState::Running,
    ];
    let view = submit(&h, &rx.url("/all"), Some(events)).await;
    assert_eq!(
        view.callback_events,
        Some(vec![
            JobState::Queued,
            JobState::Running,
            JobState::Succeeded
        ])
    );
    let done = until(&h.engine, &view.id, "three deliveries", |v| {
        settled(v) && v.deliveries.len() == 3
    })
    .await;
    assert!(
        done.deliveries
            .iter()
            .all(|d| d.status == DeliveryStatus::Delivered)
    );

    let reqs = received(&rx, 3).await;
    let whsec = view.callback_secret.unwrap();
    let types: Vec<String> = reqs
        .iter()
        .map(|r| body(r)["type"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(types, ["job.queued", "job.running", "job.succeeded"]);
    let ids: std::collections::HashSet<&str> = reqs
        .iter()
        .map(|r| r.header("webhook-id").unwrap())
        .collect();
    for r in &reqs {
        assert_signed(r, &whsec);
    }
    assert_eq!(ids.len(), 3, "one id per state");

    // A job that asked only about failure hears nothing when it succeeds.
    let quiet = submit(&h, &rx.url("/quiet"), Some(vec![JobState::Failed])).await;
    let done = until(&h.engine, &quiet.id, "success", |v| {
        v.state == JobState::Succeeded
    })
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(done.deliveries.is_empty());
    assert!(rx.requests().iter().all(|r| r.path != "/quiet"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_job_sends_its_error() {
    let (s3, rx) = (FakeS3::start(), Receiver::start());
    let h = start(&s3, "false", loopback(), Clock::System).await;
    let view = submit(&h, &rx.url("/f"), None).await;
    let done = until(&h.engine, &view.id, "the delivery", |v| {
        settled(v) && !v.deliveries.is_empty()
    })
    .await;
    assert_eq!(done.state, JobState::Failed);
    let reqs = received(&rx, 1).await;
    let b = body(&reqs[0]);
    assert_eq!(
        (b["type"].as_str(), b["data"]["state"].as_str()),
        (Some("job.failed"), Some("failed"))
    );
    assert_eq!(b["data"]["error"].as_str(), done.error.as_deref());
    assert!(done.error.is_some());
    assert_signed(&reqs[0], &view.callback_secret.unwrap());
}

/// An executable shell script `name` with `body`, in `bin`.
fn job_script(bin: &TempDir, name: &str, body: &str) -> String {
    let script = bin.0.join(name);
    std::fs::write(&script, body).unwrap();
    let mut perms = std::fs::metadata(&script).unwrap().permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut perms, 0o755);
    std::fs::set_permissions(&script, perms).unwrap();
    script.to_str().unwrap().to_string()
}

/// A failed job's webhook carries its failure thinly, `{by, code,
/// retryable}`, and the same bytes on a retry; its message and details
/// are only in `GET /jobs/{id}`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_job_s_webhook_carries_only_by_code_and_retryable() {
    let (s3, rx, bin) = (FakeS3::start(), Receiver::start(), TempDir::new());
    fail_once(&rx, 204);
    let cmd = job_script(
        &bin,
        "fails",
        "#!/bin/sh\nprintf '%s' '{\"code\": \"input.invalid\", \"retryable\": false, \
         \"message\": \"jcwh-message\", \"details\": {\"field\": \"jcwh-details\"}}' \
         > \"$JOB_FAILURE\"\nexit 2\n",
    );
    let h = start(&s3, &cmd, loopback(), Clock::manual(now())).await;
    let view = submit(&h, &rx.url("/failed"), None).await;
    let first = until(&h.engine, &view.id, "the first attempt", |v| {
        attempts(v) == 1
    })
    .await;
    h.clock
        .advance(first.deliveries[0].next_attempt_at.unwrap() - h.clock.now());
    let done = until(&h.engine, &view.id, "the retry", settled).await;
    assert_eq!(done.deliveries[0].status, DeliveryStatus::Delivered);
    let reqs = rx.requests();
    assert_eq!(reqs.len(), 2);
    assert_eq!(reqs[0].body, reqs[1].body, "the same bytes every attempt");
    let b = body(&reqs[0]);
    assert_eq!(
        (b["data"]["error"].as_str(), &b["data"]["failure"]),
        (
            Some("job exited with exit status: 2"),
            &serde_json::json!({"by": "job", "code": "input.invalid", "retryable": false})
        )
    );
    let raw = String::from_utf8(reqs[0].body.clone()).unwrap();
    assert!(!raw.contains("jcwh-"), "{raw}");
    let f = done.failure.expect("GET shows the whole failure");
    assert_eq!(
        (
            f.message.as_deref(),
            f.details.map(serde_json::Value::Object)
        ),
        (
            Some("jcwh-message"),
            Some(serde_json::json!({"field": "jcwh-details"}))
        )
    );
    assert_signed(&reqs[1], &view.callback_secret.unwrap());
}

/// jobcell's own failure goes out the same way (`retryable` null when
/// unknown).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jobcell_s_failure_goes_out_in_the_webhook() {
    let (s3, rx, bin) = (FakeS3::start(), Receiver::start(), TempDir::new());
    let missing = bin.0.join("no-such-job");
    let h = start(&s3, missing.to_str().unwrap(), loopback(), Clock::System).await;
    let view = submit(&h, &rx.url("/jobcell"), None).await;
    until(&h.engine, &view.id, "the delivery", |v| {
        settled(v) && !v.deliveries.is_empty()
    })
    .await;
    let b = body(&received(&rx, 1).await[0]);
    assert_eq!(
        b["data"]["failure"],
        serde_json::json!({"by": "jobcell", "code": "jobcell.start_failed", "retryable": null})
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retry_reuses_the_delivery_id_and_body() {
    let (s3, rx) = (FakeS3::start(), Receiver::start());
    fail_once(&rx, 204);
    let h = start(&s3, "true", loopback(), Clock::manual(now())).await;
    let view = submit(&h, &rx.url("/retry"), None).await;

    let first = until(&h.engine, &view.id, "the first attempt", |v| {
        attempts(v) == 1
    })
    .await;
    let d = &first.deliveries[0];
    assert_eq!(
        (d.status, d.last_error.as_deref()),
        (
            DeliveryStatus::Pending,
            Some("HTTP 500 Internal Server Error")
        )
    );
    let gap = d.next_attempt_at.expect("scheduled") - h.clock.now();
    assert!((5..=10).contains(&gap), "{gap}");
    // Nothing happens before the clock gets there.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(rx.requests().len(), 1);

    h.clock.advance(gap);
    let done = until(&h.engine, &view.id, "the retry", settled).await;
    assert_eq!(
        (done.deliveries[0].status, done.deliveries[0].attempts),
        (DeliveryStatus::Delivered, 2)
    );
    let reqs = rx.requests();
    assert_eq!(reqs.len(), 2);
    assert_eq!(reqs[0].header("webhook-id"), reqs[1].header("webhook-id"));
    assert_eq!(reqs[0].body, reqs[1].body);
    let ts = |r: &Request| {
        r.header("webhook-timestamp")
            .unwrap()
            .parse::<u64>()
            .unwrap()
    };
    assert_eq!(
        ts(&reqs[1]),
        ts(&reqs[0]) + gap,
        "each attempt is signed at its own time"
    );
    let whsec = view.callback_secret.unwrap();
    assert_signed(&reqs[0], &whsec);
    assert_signed(&reqs[1], &whsec);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retries_back_off_on_the_clock_and_give_up_after_max_attempts() {
    let (s3, rx) = (FakeS3::start(), Receiver::start());
    rx.answer(|_| Response::status(503));
    let mut wh = testutil::webhooks(LOOPBACK, true);
    wh.max_attempts = 4;
    let h = start(&s3, "true", Some(wh), Clock::manual(now())).await;
    let view = submit(&h, &rx.url("/backoff"), None).await;

    for n in 1..=3u32 {
        let v = until(&h.engine, &view.id, "an attempt", |v| attempts(v) == n).await;
        let d = &v.deliveries[0];
        assert_eq!(
            (v.state, d.status),
            (JobState::Succeeded, DeliveryStatus::Pending)
        );
        let gap = d.next_attempt_at.unwrap() - h.clock.now();
        let full = 10u64 << (n - 1);
        assert!(
            (full / 2..=full).contains(&gap),
            "attempt {n}: waits {gap}s, expected {}..={full}",
            full / 2
        );
        // Not a second early.
        h.clock.advance(gap - 1);
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(rx.requests().len(), n as usize);
        h.clock.advance(1);
    }
    let done = until(&h.engine, &view.id, "giving up", settled).await;
    let d = &done.deliveries[0];
    assert_eq!((d.status, d.attempts), (DeliveryStatus::Failed, 4));
    assert_eq!(
        d.last_error.as_deref(),
        Some("HTTP 503 Service Unavailable (gave up after 4 attempts)")
    );
    h.clock.advance(7 * 24 * 3600);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(rx.requests().len(), 4);
    assert_eq!(done.state, JobState::Succeeded);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retries_give_up_when_max_age_passes() {
    let (s3, rx) = (FakeS3::start(), Receiver::start());
    rx.answer(|_| Response::status(500));
    let mut wh = testutil::webhooks(LOOPBACK, true);
    wh.max_attempts = 1000;
    wh.max_age = Duration::from_secs(60);
    let h = start(&s3, "true", Some(wh), Clock::manual(now())).await;
    let view = submit(&h, &rx.url("/age"), None).await;
    let mut seen = 0;
    let done = loop {
        let v = until(&h.engine, &view.id, "an attempt", |v| attempts(v) > seen).await;
        let d = &v.deliveries[0];
        if d.status != DeliveryStatus::Pending {
            break v;
        }
        seen = d.attempts;
        h.clock.advance(d.next_attempt_at.unwrap() - h.clock.now());
    };
    let d = &done.deliveries[0];
    assert_eq!(d.status, DeliveryStatus::Failed);
    assert!(
        d.last_error
            .as_deref()
            .unwrap()
            .ends_with("(gave up: CALLBACK_MAX_AGE_SECS reached)"),
        "{d:?}"
    );
    assert!((2..10).contains(&d.attempts), "{}", d.attempts);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gone_stops_the_job_s_deliveries() {
    let (s3, rx) = (FakeS3::start(), Receiver::start());
    rx.answer(|_| Response::status(410));
    let h = start(&s3, "true", loopback(), Clock::System).await;
    let events = vec![JobState::Queued, JobState::Running, JobState::Succeeded];
    let view = submit(&h, &rx.url("/gone"), Some(events)).await;
    let done = until(&h.engine, &view.id, "the 410", settled).await;
    assert_eq!(done.state, JobState::Succeeded);
    let first = &done.deliveries[0];
    assert_eq!(
        (first.event, first.status, first.attempts),
        (JobState::Queued, DeliveryStatus::Failed, 1)
    );
    assert!(first.last_error.as_deref().unwrap().contains("410"));
    assert!(
        done.deliveries
            .iter()
            .all(|d| d.status == DeliveryStatus::Failed)
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(rx.requests().len(), 1, "nothing is sent after a 410");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delivery_failures_never_change_a_job_s_outcome() {
    let (s3, rx) = (FakeS3::start(), Receiver::start());
    rx.answer(|_| Response::status(500));
    // A port nothing listens on.
    let closed = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let ok = start(&s3, "true", loopback(), Clock::manual(now())).await;
    for url in [rx.url("/500"), format!("http://127.0.0.1:{closed}/down")] {
        let view = submit(&ok, &url, None).await;
        let v = until(&ok.engine, &view.id, "an attempt", |v| attempts(v) == 1).await;
        assert_eq!(
            (v.state, v.error.as_deref()),
            (JobState::Succeeded, None),
            "{url}"
        );
        assert_eq!(v.deliveries[0].status, DeliveryStatus::Pending);
    }
    // Its own bucket: an engine recovers whatever its instance left there.
    let failing = start(&FakeS3::start(), "false", loopback(), Clock::manual(now())).await;
    let view = submit(&failing, &rx.url("/500"), None).await;
    let v = until(&failing.engine, &view.id, "an attempt", |v| {
        attempts(v) == 1
    })
    .await;
    assert_eq!(v.state, JobState::Failed);
    assert!(
        v.error.as_deref().unwrap().contains("exit status: 1"),
        "{:?}",
        v.error
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancelled_job_is_notified_then_deleted() {
    let (s3, rx) = (FakeS3::start(), Receiver::start());
    let bin = TempDir::new();
    let script = bin.0.join("slow-job");
    std::fs::write(&script, "#!/bin/sh\nexec sleep 30\n").unwrap();
    let mut perms = std::fs::metadata(&script).unwrap().permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut perms, 0o755);
    std::fs::set_permissions(&script, perms).unwrap();
    let h = start(&s3, script.to_str().unwrap(), loopback(), Clock::System).await;
    let view = submit(&h, &rx.url("/cancel"), None).await;
    until(&h.engine, &view.id, "running", |v| {
        v.state == JobState::Running
    })
    .await;
    assert!(matches!(
        h.engine.cancel(TENANT, &view.id).await,
        Ok(CancelResult::Cancelling)
    ));

    let reqs = received(&rx, 1).await;
    let b = body(&reqs[0]);
    assert_eq!(
        (b["type"].as_str(), b["data"]["id"].as_str()),
        (Some("job.cancelled"), Some(view.id.as_str()))
    );
    // Cancelled is a state of its own, not a failure.
    assert!(b["data"].get("failure").is_none(), "{b}");
    assert_signed(&reqs[0], &view.callback_secret.unwrap());
    // Gone from the API at once, and from the bucket once delivered.
    assert!(matches!(
        h.engine.get(TENANT, &view.id, Duration::ZERO).await,
        Err(EngineError::NotFound)
    ));
    let prefix = format!("jobs/test/{TENANT}/{}/", view.id);
    wait("the cancelled job's objects to go", || {
        !s3.keys().iter().any(|k| k.starts_with(&prefix))
    });
    assert!(matches!(
        h.engine.cancel(TENANT, &view.id).await,
        Err(EngineError::NotFound)
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_secret_is_only_in_the_submit_response() {
    let (s3, rx) = (FakeS3::start(), Receiver::start());
    let h = start(&s3, "true", loopback(), Clock::System).await;
    let sub = || with_callback(&rx.url("/idem"), None);
    let first = h
        .engine
        .submit(TENANT, sub(), Some("key-1".into()))
        .await
        .unwrap();
    let again = h
        .engine
        .submit(TENANT, sub(), Some("key-1".into()))
        .await
        .unwrap();
    assert!(!first.replayed && again.replayed);
    assert_eq!(first.view.id, again.view.id);
    let secret = first.view.callback_secret.clone().unwrap();
    assert_eq!(
        again.view.callback_secret.as_deref(),
        Some(secret.as_str()),
        "a replay is the same submit"
    );
    let got = until(&h.engine, &first.view.id, "the delivery", |v| {
        settled(v) && !v.deliveries.is_empty()
    })
    .await;
    assert!(got.callback_secret.is_none());
    let listed = h.engine.list(TENANT).await.unwrap();
    assert!(listed.iter().all(|v| v.callback_secret.is_none()));
    assert!(!serde_json::to_string(&got).unwrap().contains("whsec_"));
    // Different states under the same key are a different request.
    let other = with_callback(&rx.url("/idem"), Some(vec![JobState::Running]));
    assert!(matches!(
        h.engine.submit(TENANT, other, Some("key-1".into())).await,
        Err(EngineError::Conflict(_))
    ));
}

// ------------------------------------------------------------------ secrets

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_secret_reaches_the_bucket_or_the_logs() {
    testutil::logs(); // capture from here on
    let (s3, rx) = (FakeS3::start(), Receiver::start());
    fail_once(&rx, 200);
    let h = start(&s3, "true", loopback(), Clock::manual(now())).await;
    let path_token = format!("pathtok{}", uuid::Uuid::now_v7().simple());
    let query_token = format!("querytok{}", uuid::Uuid::now_v7().simple());
    let url = rx.url(&format!("/h/{path_token}?auth={query_token}"));
    let all = vec![
        JobState::Queued,
        JobState::Running,
        JobState::Uploading,
        JobState::Succeeded,
    ];
    let view = submit(&h, &url, Some(all)).await;
    let done = loop {
        let v = h
            .engine
            .get(TENANT, &view.id, Duration::ZERO)
            .await
            .unwrap();
        if settled(&v) && v.deliveries.len() == 4 {
            break v;
        }
        if let Some(due) = v.deliveries.iter().find_map(|d| d.next_attempt_at)
            && due > h.clock.now()
        {
            h.clock.advance(due - h.clock.now());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert!(
        done.deliveries
            .iter()
            .all(|d| d.status == DeliveryStatus::Delivered)
    );
    assert_eq!(rx.requests().len(), 5, "four states, one retried");

    let whsec = view.callback_secret.clone().unwrap();
    let raw = secret_bytes(&whsec);
    let b64 = whsec["whsec_".len()..].to_string();
    let server_key = testutil::SERVER_KEY.to_vec();
    let mut secrets: Vec<Vec<u8>> = vec![
        whsec.clone().into_bytes(),
        b64.clone().into_bytes(),
        hex::encode(&raw).into_bytes(),
        raw.clone(),
        server_key.clone(),
        STANDARD.encode(&server_key).into_bytes(),
        hex::encode(&server_key).into_bytes(),
    ];
    // The signatures sent are not stored either.
    for r in rx.requests() {
        secrets.push(r.header("webhook-signature").unwrap().as_bytes()["v1,".len()..].to_vec());
    }
    let contains = |hay: &[u8], needle: &[u8]| hay.windows(needle.len()).any(|w| w == needle);
    let written = s3.written();
    assert!(
        written.len() >= 6,
        "the manifest was written on every transition and attempt"
    );
    let current: Vec<(String, Vec<u8>)> = s3
        .keys()
        .into_iter()
        .map(|k| (k.clone(), s3.object(&k).unwrap()))
        .collect();
    for (key, body) in written.iter().chain(&current) {
        for s in &secrets {
            assert!(
                !contains(key.as_bytes(), s) && !contains(body, s),
                "a secret in {key}"
            );
        }
    }
    // The manifest keeps the URL (deliveries need it) and nothing secret.
    let manifest = s3
        .object(&format!("jobs/test/{TENANT}/{}/manifest.json", view.id))
        .unwrap();
    assert!(contains(&manifest, path_token.as_bytes()));

    // Nothing logged at any level carries the secret or the URL's path or query.
    let logs = testutil::logs();
    assert!(logs.contains(&view.id), "the capture works");
    let raw_hex = hex::encode(&raw);
    let key_text = std::str::from_utf8(&server_key).unwrap();
    for needle in [
        whsec.as_str(),
        b64.as_str(),
        raw_hex.as_str(),
        key_text,
        path_token.as_str(),
        query_token.as_str(),
    ] {
        assert!(!logs.contains(needle), "logged: {needle}");
    }
    // Nor does the API or any delivery's error.
    let api = serde_json::to_string(&done).unwrap();
    assert!(!api.contains(&path_token) && !api.contains(&query_token));
}

// ---------------------------------------------------------------- targets

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn submit_refuses_unsafe_callbacks() {
    let (s3, rx) = (FakeS3::start(), Receiver::start());
    let h = start(
        &s3,
        "true",
        Some(testutil::webhooks("", false)),
        Clock::System,
    )
    .await;
    let refuse = |sub: Submission| {
        let engine = h.engine.clone();
        async move {
            match engine.submit(TENANT, sub, None).await {
                Err(EngineError::BadRequest(msg)) => msg,
                Err(e) => panic!("{e:?}"),
                Ok(_) => panic!("accepted"),
            }
        }
    };
    let port = rx.port();
    for (url, why) in [
        // Plain http without an allowlist: to loopback, and to a public host.
        (rx.url("/x"), "non-public"),
        ("http://hooks.example.com/x".into(), "https"),
        (format!("https://127.0.0.1:{port}/x"), "non-public"),
        (format!("https://[::1]:{port}/x"), "non-public"),
        ("https://10.0.0.1/x".into(), "non-public"),
        ("https://192.168.0.10/x".into(), "non-public"),
        (
            "https://169.254.169.254/latest/meta-data/".into(),
            "non-public",
        ),
        (
            "https://[fd00:ec2::254]/latest/meta-data/".into(),
            "non-public",
        ),
        ("https://[fe80::1]/x".into(), "non-public"),
        ("https://user:pw@hooks.example.com/x".into(), "credentials"),
        ("https://user@hooks.example.com/x".into(), "credentials"),
        ("ftp://hooks.example.com/x".into(), "https"),
    ] {
        let msg = refuse(with_callback(&url, None)).await;
        assert!(msg.contains(why), "{url}: {msg}");
    }
    let events_only = Submission {
        callback_events: Some(vec![JobState::Succeeded]),
        ..Submission::default()
    };
    assert!(refuse(events_only).await.contains("needs a callback_url"));
    assert!(
        refuse(with_callback("https://hooks.example.com/x", Some(vec![])))
            .await
            .contains("at least one")
    );
    assert_eq!(rx.connections(), 0);

    // Without a signing key, webhooks are off, and say so.
    let off = start(&FakeS3::start(), "true", None, Clock::System).await;
    match off
        .engine
        .submit(
            TENANT,
            with_callback("https://hooks.example.com/x", None),
            None,
        )
        .await
    {
        Err(EngineError::BadRequest(msg)) => {
            assert!(
                msg.contains("webhooks are disabled") && msg.contains("CALLBACK_KEY_FILE"),
                "{msg}"
            );
        }
        Err(e) => panic!("{e:?}"),
        Ok(_) => panic!("accepted without a key"),
    }
    assert!(
        off.engine
            .submit(TENANT, Submission::default(), None)
            .await
            .is_ok()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_name_that_resolves_inward_is_refused_at_delivery() {
    let (s3, rx) = (FakeS3::start(), Receiver::start());
    let h = start(
        &s3,
        "true",
        Some(testutil::webhooks("", false)),
        Clock::manual(now()),
    )
    .await;
    // A host name passes the submit check; it resolves (via /etc/hosts) to loopback only.
    let view = submit(&h, &format!("https://localhost:{}/x", rx.port()), None).await;
    let v = until(&h.engine, &view.id, "the attempt", |v| attempts(v) == 1).await;
    let d = &v.deliveries[0];
    let error = d.last_error.as_deref().unwrap();
    assert!(
        error.contains("refused addresses") && !error.contains("localhost"),
        "{error}"
    );
    assert_eq!(
        (d.status, v.state),
        (DeliveryStatus::Pending, JobState::Succeeded)
    );
    assert_eq!(rx.connections(), 0, "nothing connected to the receiver");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn redirects_are_not_followed() {
    let (s3, rx, elsewhere) = (FakeS3::start(), Receiver::start(), Receiver::start());
    let location = elsewhere.url("/stolen?k=t0k3n");
    rx.answer(move |_| Response::status(302).header("location", &location));
    let h = start(&s3, "true", loopback(), Clock::manual(now())).await;
    let view = submit(&h, &rx.url("/r"), None).await;
    let v = until(&h.engine, &view.id, "the attempt", |v| attempts(v) == 1).await;
    let d = &v.deliveries[0];
    assert_eq!(
        d.last_error.as_deref(),
        Some("HTTP 302 Found (redirects are not followed)")
    );
    assert_eq!(d.status, DeliveryStatus::Pending);
    assert_eq!(elsewhere.connections(), 0);
}

// ---------------------------------------------------------------- restarts

/// Start an engine on its own runtime, submit a job whose first delivery
/// fails, wait until that attempt is in the bucket, then drop the runtime
/// mid-flight (a crash). Returns the job id and its secret.
fn crash_after_first_attempt(
    s3: &FakeS3,
    rx: &Receiver,
    scratch: &TempDir,
    webhooks: Option<Webhooks>,
    t0: u64,
) -> (String, String) {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let cfg = testutil::config(s3, &scratch.0, "true", webhooks);
    let url = rx.url("/restart");
    let view = rt.block_on(async {
        let engine = Engine::start_with(cfg, Clock::manual(t0)).await.unwrap();
        let view = engine
            .submit(TENANT, with_callback(&url, None), None)
            .await
            .unwrap()
            .view;
        until(&engine, &view.id, "the first attempt", |v| attempts(v) == 1).await;
        view
    });
    let key = format!("jobs/test/{TENANT}/{}/manifest.json", view.id);
    wait("the attempt to be persisted", || {
        s3.object(&key)
            .and_then(|b| serde_json::from_slice::<crate::job::Manifest>(&b).ok())
            .and_then(|m| m.callback)
            .is_some_and(|cb| cb.deliveries.first().is_some_and(|d| d.attempts == 1))
    });
    rt.shutdown_background();
    (view.id, view.callback_secret.unwrap())
}

fn restart(
    s3: &FakeS3,
    scratch: &TempDir,
    webhooks: Option<Webhooks>,
    clock: Clock,
) -> (tokio::runtime::Runtime, Arc<Engine>) {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let cfg = testutil::config(s3, &scratch.0, "true", webhooks);
    let engine = rt.block_on(Engine::start_with(cfg, clock)).unwrap();
    (rt, engine)
}

#[test]
fn deliveries_resume_after_a_restart() {
    let (s3, rx, scratch) = (FakeS3::start(), Receiver::start(), TempDir::new());
    fail_once(&rx, 204);
    let t0 = now();
    let (id, whsec) = crash_after_first_attempt(&s3, &rx, &scratch, loopback(), t0);
    assert_eq!(rx.requests().len(), 1);

    // The next process derives the same secret from the key, and sends the
    // same delivery (the attempt was due long ago by its clock).
    let (rt, engine) = restart(&s3, &scratch, loopback(), Clock::manual(t0 + 3600));
    let done = rt.block_on(until(&engine, &id, "the resumed delivery", settled));
    let d = &done.deliveries[0];
    assert_eq!((d.status, d.attempts), (DeliveryStatus::Delivered, 2));
    let reqs = rx.requests();
    assert_eq!(reqs.len(), 2);
    assert_eq!(reqs[0].header("webhook-id"), reqs[1].header("webhook-id"));
    assert_eq!(reqs[0].body, reqs[1].body);
    assert_signed(&reqs[1], &whsec);
    let key = format!("jobs/test/{TENANT}/{id}/manifest.json");
    wait("the delivery to be persisted", || {
        s3.object(&key)
            .and_then(|b| serde_json::from_slice::<crate::job::Manifest>(&b).ok())
            .and_then(|m| m.callback)
            .is_some_and(|cb| cb.deliveries[0].status == DeliveryStatus::Delivered)
    });
    rt.shutdown_background();
}

#[test]
fn a_callback_is_checked_again_before_every_attempt() {
    let (s3, rx, scratch) = (FakeS3::start(), Receiver::start(), TempDir::new());
    rx.answer(|_| Response::status(500));
    let t0 = now();
    let (id, _) = crash_after_first_attempt(&s3, &rx, &scratch, loopback(), t0);
    // Restarted without the allowlist: the stored URL is refused, not sent.
    let (rt, engine) = restart(
        &s3,
        &scratch,
        Some(testutil::webhooks("", false)),
        Clock::manual(t0 + 3600),
    );
    let done = rt.block_on(until(&engine, &id, "the refusal", settled));
    let d = &done.deliveries[0];
    assert_eq!((d.status, d.attempts), (DeliveryStatus::Failed, 1));
    let error = d.last_error.as_deref().unwrap();
    assert!(
        error.starts_with("refused: callback_url points at a non-public address"),
        "{error}"
    );
    assert_eq!(rx.requests().len(), 1);
    rt.shutdown_background();
}

#[test]
fn a_delivery_older_than_max_age_is_given_up_after_a_restart() {
    let (s3, rx, scratch) = (FakeS3::start(), Receiver::start(), TempDir::new());
    rx.answer(|_| Response::status(500));
    let t0 = now();
    let (id, _) = crash_after_first_attempt(&s3, &rx, &scratch, loopback(), t0);
    let (rt, engine) = restart(&s3, &scratch, loopback(), Clock::manual(t0 + 2 * 24 * 3600));
    let done = rt.block_on(until(&engine, &id, "giving up", settled));
    let d = &done.deliveries[0];
    assert_eq!(d.status, DeliveryStatus::Failed);
    assert_eq!(
        d.last_error.as_deref(),
        Some("gave up: older than CALLBACK_MAX_AGE_SECS")
    );
    assert_eq!(rx.requests().len(), 1);
    rt.shutdown_background();
}

// ------------------------------------------- bounds (H4) and scrubbing (L1)

/// A second tenant on the same instance.
const OTHER: &str = "tenant-b";

/// An executable `sleep 30` job, in a dir the caller keeps.
fn slow_job(bin: &TempDir) -> String {
    let script = bin.0.join("slow-job");
    std::fs::write(&script, "#!/bin/sh\nexec sleep 30\n").unwrap();
    let mut perms = std::fs::metadata(&script).unwrap().permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut perms, 0o755);
    std::fs::set_permissions(&script, perms).unwrap();
    script.to_str().unwrap().to_string()
}

/// Submit with a webhook and cancel at once; `None` if the submit was
/// refused as full. Returns once the job only waits for its webhook.
async fn submit_and_cancel(engine: &Arc<Engine>, tenant: &str, sub: Submission) -> Option<JobView> {
    let view = match engine.submit(tenant, sub, None).await {
        Ok(s) => s.view,
        Err(EngineError::Refused(crate::failure::Refusal::WebhooksPending, _)) => return None,
        Err(e) => panic!("{e:?}"),
    };
    engine.cancel(tenant, &view.id).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while engine.get(tenant, &view.id, Duration::ZERO).await.is_ok() {
        assert!(Instant::now() < deadline, "the cancel never took");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    Some(view)
}

/// H4 (review test R2): jobs that only wait for their webhooks (cancelled,
/// or finished, with a receiver that never says yes) are bounded, per
/// tenant and in all. Past the bound a submit with a callback is a 503; one
/// without a callback is not, and another tenant still has room.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn h4_jobs_waiting_for_webhooks_are_bounded() {
    let (s3, rx, bin) = (FakeS3::start(), Receiver::start(), TempDir::new());
    rx.answer(|_| Response::status(503));
    let mut wh = testutil::webhooks(LOOPBACK, true);
    wh.max_pending = Some(6);
    wh.max_pending_per_tenant = Some(3);
    let h = start(&s3, &slow_job(&bin), Some(wh), Clock::manual(now())).await;
    let mut accepted = 0;
    for _ in 0..10 {
        accepted += usize::from(
            submit_and_cancel(&h.engine, TENANT, with_callback(&rx.url("/x"), None))
                .await
                .is_some(),
        );
    }
    assert_eq!(accepted, 3, "the tenant's share of CALLBACK_MAX_PENDING");
    assert_eq!(h.engine.deliverer_count(), 3);
    // Without a webhook: never refused for this.
    assert!(
        submit_and_cancel(&h.engine, TENANT, Submission::default())
            .await
            .is_some()
    );
    // Another tenant has its own share; then the whole instance is full.
    for _ in 0..3 {
        assert!(
            submit_and_cancel(&h.engine, OTHER, with_callback(&rx.url("/y"), None))
                .await
                .is_some()
        );
    }
    let manifests = s3
        .keys()
        .iter()
        .filter(|k| k.ends_with("/manifest.json"))
        .count();
    assert_eq!((h.engine.deliverer_count(), manifests), (6, 6));
    let third = submit_and_cancel(&h.engine, "tenant-c", with_callback(&rx.url("/z"), None));
    assert!(third.await.is_none(), "CALLBACK_MAX_PENDING in all");
}

/// H4: a restart resumes at most what the bounds allow, oldest first, and
/// gives the rest up (a cancelled job kept only for its webhook is deleted),
/// so a restart can't hold more than the running server could.
#[test]
fn h4_a_restart_resumes_within_the_bounds() {
    let (s3, rx, bin, scratch) = (
        FakeS3::start(),
        Receiver::start(),
        TempDir::new(),
        TempDir::new(),
    );
    rx.answer(|_| Response::status(503));
    let cmd = slow_job(&bin);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let mut wh = testutil::webhooks(LOOPBACK, true);
    wh.max_pending = Some(8);
    wh.max_pending_per_tenant = Some(4);
    let cfg = testutil::config(&s3, &scratch.0, &cmd, Some(wh));
    let t0 = now();
    rt.block_on(async {
        let engine = Engine::start_with(cfg, Clock::manual(t0)).await.unwrap();
        for tenant in [TENANT, OTHER] {
            for _ in 0..3 {
                let sub = with_callback(&rx.url("/x"), None);
                assert!(submit_and_cancel(&engine, tenant, sub).await.is_some());
            }
        }
        assert_eq!(engine.deliverer_count(), 6);
    });
    rt.shutdown_background();

    // The bound is lowered to 2 (1 per tenant) across the restart.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let mut wh = testutil::webhooks(LOOPBACK, true);
    wh.max_pending = Some(2);
    wh.max_pending_per_tenant = Some(1);
    let cfg = testutil::config(&s3, &scratch.0, &cmd, Some(wh));
    rt.block_on(async {
        let engine = Engine::start_with(cfg, Clock::manual(t0)).await.unwrap();
        assert_eq!(engine.deliverer_count(), 2);
        let manifests: Vec<String> = s3
            .keys()
            .into_iter()
            .filter(|k| k.ends_with("/manifest.json"))
            .collect();
        assert_eq!(manifests.len(), 2, "{manifests:?}");
        assert!(manifests.iter().any(|k| k.contains(TENANT)));
        assert!(manifests.iter().any(|k| k.contains(OTHER)));
    });
    rt.shutdown_background();
}

/// L1 (review test R3): a cancelled job whose `job.cancelled` webhook is
/// still pending keeps none of its params or presigned URLs, in the bucket
/// or in memory, and the webhook still goes out, signed, once the receiver
/// answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn l1_a_cancelled_job_keeps_only_what_its_webhook_needs() {
    let (s3, rx, bin) = (FakeS3::start(), Receiver::start(), TempDir::new());
    fail_once(&rx, 204);
    let clock = Clock::manual(now());
    let h = start(&s3, &slow_job(&bin), loopback(), clock.clone()).await;
    let mut sub = with_callback(&rx.url("/cancel"), None);
    sub.params = serde_json::json!({"patient": "jcfix-param-canary"});
    sub.outputs = vec![crate::job::Output {
        name: "out.bin".into(),
        url: Some("https://example.invalid/out.bin?X-Amz-Signature=jcfixsigcanary".into()),
        multipart: None,
    }];
    let view = submit_and_cancel(&h.engine, TENANT, sub).await.unwrap();
    received(&rx, 1).await;
    let canaries = |s3: &FakeS3| -> Vec<String> {
        s3.keys()
            .into_iter()
            .filter(|k| {
                let b = s3.object(k).unwrap();
                let s = String::from_utf8_lossy(&b);
                s.contains("jcfix-param-canary") || s.contains("jcfixsigcanary")
            })
            .collect()
    };
    let key = format!("jobs/test/{TENANT}/{}/manifest.json", view.id);
    wait("the failed attempt to be recorded", || {
        s3.object(&key)
            .is_some_and(|b| String::from_utf8_lossy(&b).contains("HTTP 500"))
    });
    assert!(canaries(&s3).is_empty(), "{:?}", canaries(&s3));
    clock.advance(3600);
    let reqs = received(&rx, 2).await;
    assert_eq!(body(&reqs[1])["type"], "job.cancelled");
    assert_signed(&reqs[1], &view.callback_secret.unwrap());
    let prefix = format!("jobs/test/{TENANT}/{}/", view.id);
    wait("the cancelled job's objects to go", || {
        !s3.keys().iter().any(|k| k.starts_with(&prefix))
    });
}

// --------------------------------------------------------- fairness (M1)

/// Accepts connections and never answers: the slowest receiver there is.
/// Returns its address and how many connections it has accepted.
fn tarpit() -> (std::net::SocketAddr, Arc<std::sync::atomic::AtomicUsize>) {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = l.local_addr().unwrap();
    let accepted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let count = accepted.clone();
    std::thread::spawn(move || {
        let mut held = Vec::new();
        for s in l.incoming().flatten() {
            count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            held.push(s);
        }
    });
    (addr, accepted)
}

/// M1 (review test R4): one tenant's receiver that never answers holds at
/// most its share of the delivery slots (with four tenants, 16 / 4) and its
/// own slot, so another tenant's webhook goes out at once instead of
/// waiting a timeout per 16 of the first tenant's pending attempts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn m1_one_tenant_s_slow_receiver_does_not_delay_another() {
    let (s3, fast, scratch) = (FakeS3::start(), Receiver::start(), TempDir::new());
    let (slow, accepted) = tarpit();
    let mut cfg = testutil::config(&s3, &scratch.0, "true", loopback());
    cfg.max_queued_jobs = 100;
    let names: Vec<String> = [TENANT, OTHER, "tenant-c", "tenant-d"]
        .map(String::from)
        .into();
    with_tenants(&mut cfg, &names);
    let engine = Engine::start_with(cfg, Clock::System).await.unwrap();
    let slow = format!("http://{slow}/hook");
    for _ in 0..32 {
        let sub = with_callback(&slow, Some(vec![JobState::Queued]));
        engine.submit(TENANT, sub, None).await.unwrap();
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    let held = accepted.load(std::sync::atomic::Ordering::SeqCst);
    let t0 = Instant::now();
    let sub = with_callback(&fast.url("/fast"), Some(vec![JobState::Queued]));
    engine.submit(OTHER, sub, None).await.unwrap();
    while fast.requests().is_empty() {
        assert!(
            t0.elapsed() < Duration::from_secs(2),
            "the other tenant's webhook waited behind the tarpit"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        held, 5,
        "requests in flight for the slow tenant: its share and its own slot"
    );
}

// ------------------------------------------------------- key rotation (I3)

/// Open question 2 and I3: during a rotation (the old key moved to
/// CALLBACK_KEY_FILE_PREVIOUS), a job submitted under the old key keeps its
/// secret: its pending delivery is signed with both keys, its own first, and
/// an idempotent replay returns the secret it was given. Once its key is
/// gone, a replay carries no secret.
#[test]
fn a_rotation_keeps_each_job_s_secret() {
    let (s3, rx, scratch) = (FakeS3::start(), Receiver::start(), TempDir::new());
    fail_once(&rx, 204);
    let t0 = now();
    let url = rx.url("/rotate");
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let cfg = testutil::config(&s3, &scratch.0, "true", loopback());
    let first = rt.block_on(async {
        let engine = Engine::start_with(cfg, Clock::manual(t0)).await.unwrap();
        let sub = with_callback(&url, None);
        let first = engine
            .submit(TENANT, sub, Some("rot-1".into()))
            .await
            .unwrap();
        until(&engine, &first.view.id, "the first attempt", |v| {
            attempts(v) == 1
        })
        .await;
        first.view
    });
    let key = format!("jobs/test/{TENANT}/{}/manifest.json", first.id);
    wait("the attempt to be persisted", || {
        s3.object(&key)
            .is_some_and(|b| String::from_utf8_lossy(&b).contains("HTTP 500"))
    });
    rt.shutdown_background();
    let secret = first.callback_secret.clone().unwrap();

    let new_key = ServerKey::new(b"rotated-server-key-0123456789abcdef0123456789");
    let mut rotated = testutil::webhooks(LOOPBACK, true);
    rotated.previous = Some(rotated.key.clone());
    rotated.key = new_key.clone();
    let clock = Clock::manual(t0);
    let (rt, engine) = restart(&s3, &scratch, Some(rotated), clock.clone());
    rt.block_on(async {
        let again = engine
            .submit(TENANT, with_callback(&url, None), Some("rot-1".into()))
            .await
            .unwrap();
        assert!(again.replayed);
        assert_eq!(again.view.callback_secret.as_deref(), Some(secret.as_str()));
        // A new job gets the new key's secret.
        let fresh = engine
            .submit(
                TENANT,
                with_callback(&url, Some(vec![JobState::Queued])),
                None,
            )
            .await
            .unwrap()
            .view;
        assert_eq!(
            fresh.callback_secret,
            Some(new_key.job_secret(&fresh.id).encoded())
        );
        clock.advance(3600);
        let reqs = received(&rx, 3).await;
        let retry = reqs
            .iter()
            .skip(1)
            .find(|r| body(r)["data"]["id"] == first.id.as_str())
            .expect("the retry");
        let (id, ts, sigs) = (
            retry.header("webhook-id").unwrap(),
            retry.header("webhook-timestamp").unwrap(),
            retry.header("webhook-signature").unwrap(),
        );
        let ts_n: u64 = ts.parse().unwrap();
        assert_eq!(sigs.split(' ').count(), 2, "{sigs}");
        assert!(sigs.starts_with(&sign(&secret_bytes(&secret), id, ts_n, &retry.body)));
        assert!(verify(&secret, id, ts, sigs, &retry.body, ts_n));
        let theirs = new_key.job_secret(&first.id).encoded();
        assert!(verify(&theirs, id, ts, sigs, &retry.body, ts_n));
    });
    rt.shutdown_background();

    // Rotated again: the job's key is gone.
    let mut gone = testutil::webhooks(LOOPBACK, true);
    gone.key = ServerKey::new(b"third-server-key-0123456789abcdef0123456789ab");
    let (rt, engine) = restart(&s3, &scratch, Some(gone), Clock::manual(t0));
    rt.block_on(async {
        let again = engine
            .submit(TENANT, with_callback(&url, None), Some("rot-1".into()))
            .await
            .unwrap();
        assert!(again.replayed && again.view.callback_secret.is_none());
    });
    rt.shutdown_background();
}

// ------------------------------------------------------------- TLS (I1)

/// I1 (open question 5), through a real handshake: a delivery that fails in
/// TLS records a fixed text, in `last_error` and in the log, with none of the
/// certificate's names. The receiver presents a self-signed certificate made
/// at test time with `openssl` (skipped where there is none).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn i1_a_tls_failure_is_a_fixed_message() {
    use rustls::pki_types::pem::PemObject as _;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer};
    testutil::logs();
    let dir = TempDir::new();
    let (cert, key) = (dir.0.join("cert.pem"), dir.0.join("key.pem"));
    let made = std::process::Command::new("openssl")
        .args([
            "req", "-x509", "-newkey", "rsa:3072", "-nodes", "-days", "1",
        ])
        .args(["-subj", "/CN=jcfix-secret-cn.internal"])
        .args([
            "-addext",
            "subjectAltName=DNS:jcfix-secret-san.internal,IP:127.0.0.1",
        ])
        .arg("-keyout")
        .arg(&key)
        .arg("-out")
        .arg(&cert)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status();
    if !made.is_ok_and(|s| s.success()) {
        eprintln!("skipped: no openssl to make a certificate");
        return;
    }
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(&cert)
        .unwrap()
        .map(Result::unwrap)
        .collect();
    let key = PrivateKeyDer::from_pem_file(&key).unwrap();
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let config = Arc::new(
        rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .unwrap(),
    );
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for tcp in listener.incoming().flatten() {
            let config = config.clone();
            std::thread::spawn(move || {
                let conn = rustls::ServerConnection::new(config).unwrap();
                let mut tls = rustls::StreamOwned::new(conn, tcp);
                let _ = std::io::Read::read(&mut tls, &mut [0u8; 1024]);
            });
        }
    });
    let s3 = FakeS3::start();
    let wh = testutil::webhooks("127.0.0.1/32", false);
    let h = start(&s3, "true", Some(wh), Clock::manual(now())).await;
    let view = submit(&h, &format!("https://127.0.0.1:{port}/x"), None).await;
    let v = until(&h.engine, &view.id, "the attempt", |v| attempts(v) == 1).await;
    let error = v.deliveries[0].last_error.clone().unwrap();
    eprintln!("I1: last_error {error:?}");
    assert!(error.starts_with("request failed: TLS: "), "{error}");
    assert!(!error.contains("jcfix-secret"), "{error}");
    assert!(!testutil::logs().contains("jcfix-secret"));
}

// ------------------------------------------------------------- policy

/// The review's recommendation (R5c shows why): with a webhook key, jobs that
/// run as the server's own user could read the key and sign for any job, so
/// the server refuses to start unless JOB_USER names another user or, as
/// `server`, makes that the operator's explicit choice.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn webhooks_need_a_job_user_or_an_explicit_choice() {
    let (s3, scratch) = (FakeS3::start(), TempDir::new());
    let mut cfg = testutil::config(&s3, &scratch.0, "true", loopback());
    cfg.jobs_as_server = false;
    let err = match Engine::start_with(cfg.clone(), Clock::System).await {
        Ok(_) => panic!("started with a webhook key and no JOB_USER"),
        Err(e) => e,
    };
    assert!(err.contains("JOB_USER=server"), "{err}");
    // Without webhooks, nothing changes.
    let mut plain = testutil::config(&s3, &scratch.0, "true", None);
    plain.jobs_as_server = false;
    assert!(Engine::start_with(plain, Clock::System).await.is_ok());
    cfg.jobs_as_server = true;
    assert!(Engine::start_with(cfg, Clock::System).await.is_ok());
}

// ------------------------------------------ fair shares (N3, N4)

/// `API_KEYS` with these tenants (made-up keys).
fn with_tenants(cfg: &mut crate::config::Config, names: &[String]) {
    cfg.api_keys = names
        .iter()
        .enumerate()
        .map(|(i, n)| {
            (
                crate::config::hash_key(&format!("test-key-{i}-0123456789")),
                n.clone(),
            )
        })
        .collect();
}

/// N3: each tenant's share of CALLBACK_MAX_PENDING defaults to the total
/// divided by the tenants in API_KEYS. With half of it, two tenants whose
/// receivers never answer took all the room, and every other tenant's
/// webhook submits were refused for up to CALLBACK_MAX_AGE_SECS.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn n3_the_per_tenant_share_defaults_to_a_fair_share() {
    let (s3, rx, bin, scratch) = (
        FakeS3::start(),
        Receiver::start(),
        TempDir::new(),
        TempDir::new(),
    );
    rx.answer(|_| Response::status(503));
    let mut wh = testutil::webhooks(LOOPBACK, true);
    wh.max_pending = Some(8);
    let mut cfg = testutil::config(&s3, &scratch.0, &slow_job(&bin), Some(wh));
    let names: Vec<String> = [TENANT, OTHER, "tenant-c", "tenant-d"]
        .map(String::from)
        .into();
    with_tenants(&mut cfg, &names);
    let engine = Engine::start_with(cfg, Clock::manual(now())).await.unwrap();
    let mut accepted = [0, 0];
    for (n, tenant) in [TENANT, OTHER].into_iter().enumerate() {
        for _ in 0..6 {
            let sub = with_callback(&rx.url("/x"), None);
            accepted[n] += usize::from(submit_and_cancel(&engine, tenant, sub).await.is_some());
        }
    }
    eprintln!("N3: accepted per tenant {accepted:?} of CALLBACK_MAX_PENDING 8, 4 tenants");
    assert_eq!(accepted, [2, 2], "8 / 4 tenants each");
    // Two tenants' broken receivers leave the others their room.
    let sub = with_callback(&rx.url("/z"), None);
    assert!(submit_and_cancel(&engine, "tenant-c", sub).await.is_some());
}

/// N4: sixteen tenants whose receivers never answer take every one of the
/// 16 shared delivery slots, and a seventeenth tenant's webhook still goes
/// out at once: each tenant has a slot of its own besides its share.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn n4_many_slow_tenants_do_not_delay_another() {
    let (s3, fast, scratch) = (FakeS3::start(), Receiver::start(), TempDir::new());
    let (slow, accepted) = tarpit();
    let mut cfg = testutil::config(&s3, &scratch.0, "true", loopback());
    cfg.max_queued_jobs = 100;
    let names: Vec<String> = (0..16)
        .map(|i| format!("slow-{i}"))
        .chain(["fast".to_string()])
        .collect();
    with_tenants(&mut cfg, &names);
    let engine = Engine::start_with(cfg, Clock::System).await.unwrap();
    let slow = format!("http://{slow}/hook");
    for name in &names[..16] {
        for _ in 0..2 {
            let sub = with_callback(&slow, Some(vec![JobState::Queued]));
            engine.submit(name, sub, None).await.unwrap();
        }
    }
    tokio::time::sleep(Duration::from_millis(700)).await;
    let held = accepted.load(std::sync::atomic::Ordering::SeqCst);
    let t0 = Instant::now();
    let sub = with_callback(&fast.url("/fast"), Some(vec![JobState::Queued]));
    engine.submit("fast", sub, None).await.unwrap();
    while fast.requests().is_empty() && t0.elapsed() < Duration::from_secs(10) {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let waited = t0.elapsed();
    eprintln!(
        "N4: the tarpit holds {held} connections; the other tenant's webhook went out after {waited:?}"
    );
    assert!(held >= 16, "the shared slots should all be taken: {held}");
    assert!(
        waited < Duration::from_secs(2),
        "the other tenant's webhook waited {waited:?} behind sixteen slow tenants"
    );
}
