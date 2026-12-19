//! The job API's later additions, end to end on the fake S3: typed progress
//! and when it changed, long-polls that wake on it, per-job timeouts,
//! per-tenant queue caps, labels, filtered and paged listings, trace
//! context, readiness and metrics.

use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::json;

use super::tests::{script, submit, until};
use super::*;
use crate::testutil::{self, FakeS3, TENANT, TempDir};

async fn start_with(cfg: Config) -> Arc<Engine> {
    Engine::start(cfg).await.expect("engine starts")
}

fn config(s3: &FakeS3, scratch: &TempDir, command: &str) -> Config {
    testutil::config(s3, &scratch.0, command, None)
}

/// Wait for `path` to exist (at most 20 s).
async fn exists(path: &std::path::Path) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !path.exists() {
        assert!(
            Instant::now() < deadline,
            "{} never appeared",
            path.display()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

// ------------------------------------------------------------- progress

/// A job's progress: typed fields checked, the fraction worked out from
/// `done` and `total`, its own fields passed through, and
/// `progress_updated_at` moved only when the progress itself changes (not
/// when the job writes the same again).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn progress_is_typed_and_knows_when_it_changed() {
    let (s3, bin, scratch) = (FakeS3::start(), TempDir::new(), TempDir::new());
    let cmd = script(
        &bin,
        "progress",
        "#!/bin/sh\n\
         w() { printf '%s' \"$1\" > \"$JOB_WORK_DIR/p.tmp\" && mv \"$JOB_WORK_DIR/p.tmp\" \"$JOB_PROGRESS\"; }\n\
         w '{\"done\":1,\"total\":4,\"unit\":\"files\",\"stage\":\"encode\"}'\n\
         until [ -e \"$JOB_WORK_DIR/again\" ]; do sleep 0.05; done\n\
         w '{\"done\":1,\"total\":4,\"unit\":\"files\",\"stage\":\"encode\"}'\n\
         touch \"$JOB_WORK_DIR/rewritten\"\n\
         until [ -e \"$JOB_WORK_DIR/next\" ]; do sleep 0.05; done\n\
         w '{\"done\":5,\"total\":4,\"fraction\":2,\"message\":\"too far\"}'\n\
         exec sleep 30\n",
    );
    let engine = start_with(config(&s3, &scratch, &cmd)).await;
    testutil::logs();
    let job = submit(&engine, TENANT, json!({})).await;
    let dir = scratch.0.join(&job.id);
    let first = until(&engine, TENANT, &job.id, 20, |v| v.progress.is_some())
        .await
        .unwrap();
    assert_eq!(
        first.progress,
        Some(json!({"done": 1, "total": 4, "unit": "files", "stage": "encode", "fraction": 0.25}))
    );
    let changed = first.progress_updated_at.expect("progress_updated_at");
    assert!(changed.abs_diff(now()) <= 2, "{changed}");

    // The same progress written again, a second or more later: no change.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    std::fs::write(dir.join("again"), "").unwrap();
    exists(&dir.join("rewritten")).await;
    tokio::time::sleep(progress::POLL * 2).await;
    let same = engine.get(TENANT, &job.id, Duration::ZERO).await.unwrap();
    assert_eq!(same.progress, first.progress);
    assert_eq!(
        same.progress_updated_at,
        Some(changed),
        "rewritten unchanged"
    );

    // New progress, every typed field of it invalid: dropped, the change kept.
    std::fs::write(dir.join("next"), "").unwrap();
    let last = until(&engine, TENANT, &job.id, 10, |v| {
        v.progress != first.progress
    })
    .await
    .unwrap();
    assert_eq!(last.progress, Some(json!({"message": "too far"})));
    assert!(last.progress_updated_at.unwrap() > changed);
    let logs = testutil::logs();
    for line in [
        "ignoring the job's progress done and total: done is greater than total",
        "ignoring the job's progress fraction: it is not a number from 0 to 1",
    ] {
        assert!(logs.contains(line), "no {line:?} in the log");
    }
    assert!(
        !logs.contains("too far"),
        "the log holds none of the progress"
    );
    engine.cancel(TENANT, &job.id).await.unwrap();
}

/// While jobcell fetches a job's inputs, the job's progress is the fetch's,
/// in bytes: `done` of `total` (the input's length), and the fraction.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_input_s_fetch_reports_its_bytes() {
    use std::io::{BufRead, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let release = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let go = release.clone();
    // 100 bytes: 10, then 10 more a second and a half later (the fetch
    // writes its progress at most once a second), then the rest once the
    // test has seen it.
    std::thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut reader = std::io::BufReader::new(stream.try_clone().unwrap());
        let mut line = String::new();
        while reader.read_line(&mut line).unwrap() > 2 {
            line.clear();
        }
        let mut out = stream;
        out.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 100\r\n\r\n")
            .unwrap();
        out.write_all(&[b'a'; 10]).unwrap();
        out.flush().unwrap();
        std::thread::sleep(Duration::from_millis(1500));
        out.write_all(&[b'b'; 10]).unwrap();
        out.flush().unwrap();
        while !go.load(std::sync::atomic::Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(20));
        }
        out.write_all(&[b'c'; 80]).unwrap();
    });
    let (s3, scratch) = (FakeS3::start(), TempDir::new());
    let mut cfg = config(&s3, &scratch, "true");
    cfg.input_allow_private = true;
    let engine = start_with(cfg).await;
    let sub = Submission {
        inputs: vec![Input {
            name: "a.bin".into(),
            url: format!("http://{addr}/a.bin"),
        }],
        ..Submission::default()
    };
    let job = engine.submit(TENANT, sub, None).await.unwrap().view;
    let fetching = until(&engine, TENANT, &job.id, 20, |v| {
        v.progress.as_ref().is_some_and(|p| p["done"] == 20)
    })
    .await;
    release.store(true, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(
        fetching.unwrap().progress,
        Some(
            json!({"message": "fetching input 1/1 (a.bin)", "done": 20, "total": 100,
                    "unit": "bytes", "fraction": 0.2})
        )
    );
    let done = until(&engine, TENANT, &job.id, 20, |v| v.state.is_terminal())
        .await
        .unwrap();
    assert_eq!(done.state, JobState::Succeeded, "{done:?}");
}

// -------------------------------------------------------------- timeouts

/// A job's own `timeout_secs` ends it when it runs past it, shows in its
/// view, and is at most `JOB_TIMEOUT_SECS` (60 s in the tests): 0 or more
/// is refused with its own code. A replay with another timeout is another
/// request.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_s_own_timeout() {
    let (s3, bin, scratch) = (FakeS3::start(), TempDir::new(), TempDir::new());
    let cmd = script(&bin, "sleepy", "#!/bin/sh\nexec sleep 30\n");
    let engine = start_with(config(&s3, &scratch, &cmd)).await;
    let with = |secs: u64| Submission {
        timeout_secs: Some(secs),
        ..Submission::default()
    };
    for secs in [0, 61, u64::MAX] {
        match engine.submit(TENANT, with(secs), None).await {
            Err(EngineError::Refused(Refusal::TimeoutSecs, msg)) => assert_eq!(
                msg,
                format!("timeout_secs must be 1 to 60 (JOB_TIMEOUT_SECS), got {secs}")
            ),
            other => panic!("timeout_secs {secs}: {:?}", other.map(|s| s.view)),
        }
    }
    let at_cap = engine.submit(TENANT, with(60), None).await.unwrap().view;
    assert_eq!(at_cap.timeout_secs, Some(60));
    engine.cancel(TENANT, &at_cap.id).await.unwrap();
    let plain = submit(&engine, TENANT, json!({})).await;
    assert_eq!(plain.timeout_secs, None, "no timeout of its own");
    engine.cancel(TENANT, &plain.id).await.unwrap();

    let started = Instant::now();
    let job = engine.submit(TENANT, with(1), None).await.unwrap().view;
    let failed = until(&engine, TENANT, &job.id, 30, |v| v.state.is_terminal())
        .await
        .unwrap();
    assert!(
        started.elapsed() < Duration::from_secs(20),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(failed.state, JobState::Failed);
    assert_eq!(failed.error.as_deref(), Some("timed out after 1s"));
    assert_eq!(failed.failure.unwrap().code, "jobcell.timeout");
    assert_eq!(failed.timeout_secs, Some(1));

    // Idempotency: the same submit replays; another timeout is a conflict.
    let key = || Some("timeout-key".to_string());
    let first = engine.submit(TENANT, with(30), key()).await.unwrap();
    let again = engine.submit(TENANT, with(30), key()).await.unwrap();
    assert!(!first.replayed && again.replayed && again.view.id == first.view.id);
    assert!(matches!(
        engine.submit(TENANT, with(31), key()).await,
        Err(EngineError::Conflict(_))
    ));
    engine.cancel(TENANT, &first.view.id).await.unwrap();
}

// ----------------------------------------------------- per-tenant queue

/// The tenant whose queue is capped in these tests' second half.
const OTHER: &str = "tenant-b";

/// `MAX_QUEUED_JOBS_PER_TENANT`: a tenant with that many jobs waiting for
/// a slot is refused (`jobcell.queue.tenant_full`, a `429`), however many
/// submits it makes at once; another tenant is not; and room comes back
/// as its jobs start.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_per_tenant_queue_cap() {
    let (s3, bin, scratch) = (FakeS3::start(), TempDir::new(), TempDir::new());
    let cmd = script(&bin, "sleepy", "#!/bin/sh\nexec sleep 30\n");
    let mut cfg = config(&s3, &scratch, &cmd);
    (cfg.max_concurrent_jobs, cfg.max_queued_jobs) = (1, 16);
    cfg.max_queued_jobs_per_tenant = Some(2);
    let engine = start_with(cfg).await;
    // One job holds the slot.
    let first = submit(&engine, TENANT, json!({})).await;
    until(&engine, TENANT, &first.id, 20, |v| {
        v.state == JobState::Running
    })
    .await
    .unwrap();
    // Ten submits at once: two are queued, eight refused.
    let all: Vec<_> = (0..10)
        .map(|_| {
            let engine = engine.clone();
            tokio::spawn(async move { engine.submit(TENANT, Submission::default(), None).await })
        })
        .collect();
    let (mut queued, mut refused) = (Vec::new(), 0);
    for job in all {
        match job.await.unwrap() {
            Ok(s) => queued.push(s.view.id),
            Err(EngineError::Refused(Refusal::TenantQueueFull, msg)) => {
                refused += 1;
                assert_eq!(
                    msg,
                    "this tenant has 2 jobs queued already (MAX_QUEUED_JOBS_PER_TENANT), retry later"
                );
            }
            Err(e) => panic!("{e:?}"),
        }
    }
    assert_eq!((queued.len(), refused), (2, 8), "{queued:?}");
    assert_eq!(engine.status().queued, 2);
    // Another tenant still submits.
    let other = submit(&engine, OTHER, json!({})).await;
    assert_eq!(other.state, JobState::Queued);
    // The running job ends: the next queued (one of the two) starts, and
    // one more fits.
    assert_eq!(engine.status().queued, 3);
    engine.cancel(TENANT, &first.id).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while (engine.status().running, engine.status().queued) != (1, 2) {
        assert!(Instant::now() < deadline, "{:?}", engine.status());
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let more = submit(&engine, TENANT, json!({})).await;
    assert!(matches!(
        engine.submit(TENANT, Submission::default(), None).await,
        Err(EngineError::Refused(Refusal::TenantQueueFull, _))
    ));
    for id in queued.iter().chain([&more.id]) {
        engine.cancel(TENANT, id).await.unwrap();
    }
    engine.cancel(OTHER, &other.id).await.unwrap();
}

/// Without `MAX_QUEUED_JOBS_PER_TENANT` (the default), one tenant may fill
/// the whole queue, as before; past `MAX_QUEUED_JOBS` it is refused with
/// the queue's own code.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn without_a_per_tenant_cap_the_queue_is_the_bound() {
    let (s3, bin, scratch) = (FakeS3::start(), TempDir::new(), TempDir::new());
    let cmd = script(&bin, "sleepy", "#!/bin/sh\nexec sleep 30\n");
    let mut cfg = config(&s3, &scratch, &cmd);
    (cfg.max_concurrent_jobs, cfg.max_queued_jobs) = (1, 3);
    let engine = start_with(cfg).await;
    let mut ids = Vec::new();
    for _ in 0..4 {
        ids.push(submit(&engine, TENANT, json!({})).await.id);
    }
    match engine.submit(TENANT, Submission::default(), None).await {
        Err(EngineError::Refused(Refusal::QueueFull, msg)) => {
            assert_eq!(msg, "queue full, retry later");
        }
        other => panic!("{:?}", other.map(|s| s.view)),
    }
    for id in &ids {
        engine.cancel(TENANT, id).await.unwrap();
    }
}

// ------------------------------------------------- long-polls and progress

/// A long-poll with `Wake::Progress` ends when the progress changes; the
/// default waits for the state, as ever, whatever the progress does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_long_poll_wakes_on_progress_only_when_asked() {
    let (s3, bin, scratch) = (FakeS3::start(), TempDir::new(), TempDir::new());
    let cmd = script(
        &bin,
        "ticking",
        "#!/bin/sh\ni=0\nwhile :; do i=$((i+1))\n\
         printf '{\"done\":%d}' $i > \"$JOB_WORK_DIR/p.tmp\" && mv \"$JOB_WORK_DIR/p.tmp\" \"$JOB_PROGRESS\"\n\
         sleep 2; done\n",
    );
    let engine = start_with(config(&s3, &scratch, &cmd)).await;
    let job = submit(&engine, TENANT, json!({})).await;
    let seen = until(&engine, TENANT, &job.id, 20, |v| v.progress.is_some())
        .await
        .unwrap();
    // The default: a progress change doesn't end the wait; 3 s pass.
    let started = Instant::now();
    let v = engine
        .get_waking(TENANT, &job.id, Duration::from_secs(3), Wake::State)
        .await
        .unwrap();
    assert!(
        started.elapsed() >= Duration::from_millis(2900),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(v.state, JobState::Running);
    assert_ne!(v.progress, seen.progress, "it moved meanwhile");
    // Waking on progress: back as soon as it changes (every 2 s, read
    // every 1 s), well before the 5 s.
    let before = v.progress.clone();
    let started = Instant::now();
    let v = engine
        .get_waking(TENANT, &job.id, Duration::from_secs(5), Wake::Progress)
        .await
        .unwrap();
    assert!(
        started.elapsed() < Duration::from_millis(4000),
        "{:?}",
        started.elapsed()
    );
    assert_ne!(v.progress, before);
    assert!(v.progress_updated_at.is_some());
    engine.cancel(TENANT, &job.id).await.unwrap();
    // A finished (or gone) job answers at once, whatever wakes it.
    let started = Instant::now();
    let gone = engine
        .get_waking(TENANT, &job.id, Duration::from_secs(5), Wake::Progress)
        .await;
    assert!(started.elapsed() < Duration::from_secs(2));
    assert!(matches!(gone, Err(EngineError::NotFound)), "{gone:?}");
}

// ---------------------------------------------------------------- labels

/// A job's labels: checked at submit (a refusal of its own), kept, shown
/// in the job and its listing, and part of what an idempotent replay
/// must match.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn labels_are_kept_and_shown() {
    let (s3, scratch) = (FakeS3::start(), TempDir::new());
    let engine = start_with(config(&s3, &scratch, "true")).await;
    let with = |labels: serde_json::Value| Submission {
        labels: Some(labels),
        ..Submission::default()
    };
    let job = engine
        .submit(TENANT, with(json!({"env": "prod", "team": "asr"})), None)
        .await
        .unwrap()
        .view;
    let want: crate::labels::Labels =
        [("env".into(), "prod".into()), ("team".into(), "asr".into())].into();
    assert_eq!(job.labels, want);
    let done = until(&engine, TENANT, &job.id, 20, |v| v.state.is_terminal())
        .await
        .unwrap();
    assert_eq!(done.labels, want, "kept to the end");
    let listed = engine.list(TENANT).await.unwrap();
    assert_eq!(listed.iter().find(|v| v.id == job.id).unwrap().labels, want);
    // The manifest has them; a job without has none, and no `labels` key.
    let stored = engine
        .store
        .get_manifest(TENANT, &job.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.labels, want);
    let plain = submit(&engine, TENANT, json!({})).await;
    assert!(plain.labels.is_empty());
    assert!(
        serde_json::to_value(&plain)
            .unwrap()
            .get("labels")
            .is_none()
    );

    match engine.submit(TENANT, with(json!({"Env": "x"})), None).await {
        Err(EngineError::Refused(Refusal::Labels, msg)) => {
            assert!(msg.starts_with("label key \"Env\""), "{msg}");
        }
        other => panic!("{:?}", other.map(|s| s.view)),
    }
    let key = || Some("labels-key".to_string());
    let first = engine
        .submit(TENANT, with(json!({"a": "1"})), key())
        .await
        .unwrap();
    assert!(
        engine
            .submit(TENANT, with(json!({"a": "1"})), key())
            .await
            .unwrap()
            .replayed
    );
    assert!(matches!(
        engine.submit(TENANT, with(json!({"a": "2"})), key()).await,
        Err(EngineError::Conflict(_))
    ));
    until(&engine, TENANT, &first.view.id, 20, |v| {
        v.state.is_terminal()
    })
    .await
    .unwrap();
}

// --------------------------------------------------------------- listing

/// A finished job made at `ms` (unix milliseconds) in the bucket, as an
/// earlier run of the server left it: its id's time is `ms`, its
/// `created_at` that second.
async fn finished_at(engine: &Engine, ms: u64, state: JobState, labels: &[(&str, &str)]) -> String {
    let uuid = uuid::Uuid::new_v7(uuid::Timestamp::from_unix(
        uuid::NoContext,
        ms / 1000,
        (ms % 1000) as u32 * 1_000_000,
    ));
    let mut m = crate::webhook::tests::manifest(None);
    m.id = format!("test.{uuid}");
    m.tenant = TENANT.into();
    m.created_at = ms / 1000;
    m.state = state;
    m.finished_at = Some(ms / 1000 + 1);
    m.expires_at = Some(now() + 3600);
    m.labels = labels
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    engine.store.put_manifest(&m).await.unwrap();
    m.id
}

async fn page(engine: &Engine, query: &str) -> (Vec<String>, Option<String>) {
    let q = crate::listing::parse(query).unwrap();
    match engine.list_jobs(TENANT, &q).await.unwrap() {
        crate::listing::Listing::Page(p) => {
            (p.jobs.into_iter().map(|v| v.id).collect(), p.next_cursor)
        }
        crate::listing::Listing::All(_) => panic!("{query}: not a page"),
    }
}

async fn all(engine: &Engine, query: &str) -> Vec<String> {
    let q = crate::listing::parse(query).unwrap();
    match engine.list_jobs(TENANT, &q).await.unwrap() {
        crate::listing::Listing::All(jobs) => jobs.into_iter().map(|v| v.id).collect(),
        crate::listing::Listing::Page(_) => panic!("{query}: a page"),
    }
}

/// Filters: by state (any of several), by `created_at` (exclusive bounds),
/// and by labels (all of them); without `limit`, every match in one list,
/// newest first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_listing_filters() {
    let (s3, scratch) = (FakeS3::start(), TempDir::new());
    let engine = start_with(config(&s3, &scratch, "true")).await;
    let base = 1_790_000_000_000u64;
    let a = finished_at(&engine, base, JobState::Succeeded, &[("env", "prod")]).await;
    let b = finished_at(
        &engine,
        base + 10_000,
        JobState::Failed,
        &[("env", "prod"), ("team", "asr")],
    )
    .await;
    let c = finished_at(
        &engine,
        base + 20_000,
        JobState::Succeeded,
        &[("env", "dev")],
    )
    .await;
    let d = finished_at(&engine, base + 30_000, JobState::Failed, &[]).await;
    let secs = base / 1000;
    assert_eq!(
        all(&engine, "").await,
        [d.as_str(), c.as_str(), b.as_str(), a.as_str()]
    );
    assert_eq!(all(&engine, "state=failed").await, [d.as_str(), b.as_str()]);
    assert_eq!(
        all(&engine, "state=failed,succeeded").await,
        [d.as_str(), c.as_str(), b.as_str(), a.as_str()]
    );
    assert_eq!(all(&engine, "state=running").await, Vec::<&str>::new());
    assert_eq!(
        all(&engine, &format!("created_after={}", secs + 10)).await,
        [d.as_str(), c.as_str()]
    );
    assert_eq!(
        all(&engine, &format!("created_before={}", secs + 10)).await,
        [a.as_str()]
    );
    assert_eq!(
        all(
            &engine,
            &format!("created_after={secs}&created_before={}", secs + 30)
        )
        .await,
        [c.as_str(), b.as_str()]
    );
    assert_eq!(
        all(&engine, "label=env:prod").await,
        [b.as_str(), a.as_str()]
    );
    assert_eq!(
        all(&engine, "label=env:prod&label=team:asr").await,
        [b.as_str()]
    );
    assert_eq!(
        all(&engine, "label=env:prod&state=succeeded").await,
        [a.as_str()]
    );
    assert_eq!(all(&engine, "label=env:qa").await, Vec::<&str>::new());
    // A job of another tenant is never listed.
    let mut theirs = crate::webhook::tests::manifest(None);
    theirs.id = format!("test.{}", uuid::Uuid::now_v7());
    theirs.tenant = "tenant-b".into();
    theirs.expires_at = Some(now() + 3600);
    engine.store.put_manifest(&theirs).await.unwrap();
    assert_eq!(all(&engine, "").await.len(), 4);
}

/// Pages: newest first, `limit` at a time, each starting just after the
/// last one's cursor. Jobs made meanwhile (newer) never show up on a later
/// page, and jobs that expire or are deleted meanwhile only leave theirs
/// short: every job there throughout is listed exactly once, in order.
/// Jobs made in the same second keep their order (by their ids' ms).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pages_are_stable_under_inserts_and_expiry() {
    let (s3, scratch) = (FakeS3::start(), TempDir::new());
    let engine = start_with(config(&s3, &scratch, "true")).await;
    let base = 1_790_000_000_000u64;
    // j[0] oldest .. j[7] newest; j[4..8] in one second.
    let mut j = Vec::new();
    for ms in [0, 2_000, 4_000, 6_000, 8_100, 8_200, 8_300, 8_400] {
        j.push(finished_at(&engine, base + ms, JobState::Succeeded, &[]).await);
    }
    let (first, cursor) = page(&engine, "limit=3").await;
    assert_eq!(first, [j[7].as_str(), j[6].as_str(), j[5].as_str()]);
    let cursor = cursor.expect("more to come");
    assert!(
        !cursor.contains(&j[5][5..13]),
        "the cursor is opaque: {cursor}"
    );

    // Meanwhile: two newer jobs, one expires, one is deleted.
    let newer = [
        finished_at(&engine, base + 9_000, JobState::Succeeded, &[]).await,
        submit(&engine, TENANT, json!({})).await.id,
    ];
    let mut expired = engine
        .store
        .get_manifest(TENANT, &j[4])
        .await
        .unwrap()
        .unwrap();
    expired.expires_at = Some(now() - 1);
    engine.store.put_manifest(&expired).await.unwrap();
    assert!(matches!(
        engine.cancel(TENANT, &j[2]).await,
        Ok(CancelResult::Deleted)
    ));

    let (second, cursor) = page(&engine, &format!("limit=3&cursor={cursor}")).await;
    assert_eq!(
        second,
        [j[3].as_str(), j[1].as_str(), j[0].as_str()],
        "after the cursor, the expired and deleted left out"
    );
    assert_eq!(cursor, None, "the last page");
    // The same pages again, from the start, list the new ones first.
    let (again, cursor) = page(&engine, "limit=2").await;
    assert_eq!(again, [newer[1].as_str(), newer[0].as_str()]);
    let (rest, _) = page(&engine, &format!("limit=1000&cursor={}", cursor.unwrap())).await;
    assert_eq!(
        rest,
        [
            j[7].as_str(),
            j[6].as_str(),
            j[5].as_str(),
            j[3].as_str(),
            j[1].as_str(),
            j[0].as_str()
        ]
    );
    // A full page with nothing after it has no cursor; nothing matching,
    // no cursor either.
    let (exact, cursor) = page(&engine, "limit=8").await;
    assert_eq!((exact.len(), cursor), (8, None));
    let (none, cursor) = page(&engine, "limit=1&label=x:y").await;
    assert_eq!((none.len(), cursor), (0, None));
    // Filtered pages: a page full with jobs left that may match has a
    // cursor, even if they turn out not to: the last page is then empty.
    let after = format!("limit=1&created_after={}", base / 1000 + 8);
    let (p1, c1) = page(&engine, &after).await;
    assert_eq!(p1, [newer[1].as_str()]);
    let (p2, c2) = page(&engine, &format!("{after}&cursor={}", c1.unwrap())).await;
    assert_eq!(p2, [newer[0].as_str()]);
    let (p3, c3) = page(&engine, &format!("{after}&cursor={}", c2.unwrap())).await;
    assert_eq!(
        (p3.len(), c3),
        (0, None),
        "j[4..8] were made at the bound's second: not after it"
    );
}

// ----------------------------------------------------------- trace context

const TRACEPARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

/// A job's trace context reaches its command (`TRACEPARENT`, `TRACESTATE`)
/// and its manifest, and names its log lines; a job without one gets
/// neither variable.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_s_trace_context_reaches_its_command_and_logs() {
    let (s3, bin, scratch) = (FakeS3::start(), TempDir::new(), TempDir::new());
    let cmd = script(
        &bin,
        "traced",
        "#!/bin/sh\nprintf 'tp=%s ts=%s set=%s' \"$TRACEPARENT\" \"$TRACESTATE\" \
         \"${TRACEPARENT+yes}\" > \"$JOB_ERROR_FILE\"\nexit 1\n",
    );
    let engine = start_with(config(&s3, &scratch, &cmd)).await;
    testutil::logs();
    let traced = Submission {
        trace: crate::trace::from_headers(&[TRACEPARENT], &["congo=t61rcWkgMzE"]),
        ..Submission::default()
    };
    let job = engine.submit(TENANT, traced, None).await.unwrap().view;
    let failed = until(&engine, TENANT, &job.id, 20, |v| v.state.is_terminal())
        .await
        .unwrap();
    assert_eq!(
        failed.error.as_deref(),
        Some(
            format!(
                "tp={TRACEPARENT} ts=congo=t61rcWkgMzE set=yes (job exited with exit status: 1)"
            )
            .as_str()
        )
    );
    let stored = engine
        .store
        .get_manifest(TENANT, &job.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        stored.trace.unwrap().tracestate.as_deref(),
        Some("congo=t61rcWkgMzE")
    );
    let logs = testutil::logs();
    let lines: Vec<&str> = logs.lines().filter(|l| l.contains(&job.id)).collect();
    assert!(
        lines.iter().any(
            |l| l.contains("trace_id=4bf92f3577b34da6a3ce929d0e0e4736") && l.contains("Failed")
        ),
        "the job's log lines name its trace: {lines:#?}"
    );

    let plain = submit(&engine, TENANT, json!({})).await;
    let failed = until(&engine, TENANT, &plain.id, 20, |v| v.state.is_terminal())
        .await
        .unwrap();
    assert_eq!(
        failed.error.as_deref(),
        Some("tp= ts= set= (job exited with exit status: 1)")
    );
    assert!(
        engine
            .store
            .get_manifest(TENANT, &plain.id)
            .await
            .unwrap()
            .unwrap()
            .trace
            .is_none()
    );
}

// ------------------------------------------------------------- readiness

/// Ready: not draining, the scratch dir there and writable, the store
/// taking a write; each failing says why. The store's check is reused for
/// `ready_cache`, however many probes come.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn readiness_says_why_not() {
    use crate::job::{ReadyReason, ReadyView};
    let (s3, scratch) = (FakeS3::start(), TempDir::new());
    let mut cfg = config(&s3, &scratch, "true");
    cfg.ready_cache = Duration::from_secs(2);
    let engine = start_with(cfg).await;
    let ready = ReadyView {
        ready: true,
        reason: None,
    };
    let not = |reason| ReadyView {
        ready: false,
        reason: Some(reason),
    };
    let probes = || {
        s3.requests()
            .iter()
            .filter(|r| r.method == "PUT" && r.path == "/jobcell/health/test")
            .count()
    };
    assert_eq!(engine.ready().await, ready);
    assert_eq!(engine.ready().await, ready);
    assert_eq!(probes(), 1, "one write within ready_cache");
    assert_eq!(s3.object("health/test").as_deref(), Some(&b"ready\n"[..]));

    // The store: refusing (403), then failing (503); each check after the
    // cache has run out.
    let answer = Arc::new(std::sync::Mutex::new(0u16));
    let a = answer.clone();
    s3.inject(move |req| {
        let status = *a.lock().unwrap();
        (status != 0 && req.path.starts_with("/jobcell/health/"))
            .then(|| testutil::Response::status(status).body("<Error><Code>X</Code></Error>"))
    });
    *answer.lock().unwrap() = 403;
    assert_eq!(engine.ready().await, ready, "still the cached answer");
    tokio::time::sleep(Duration::from_millis(2100)).await;
    assert_eq!(engine.ready().await, not(ReadyReason::StoreRefused));
    *answer.lock().unwrap() = 503;
    tokio::time::sleep(Duration::from_millis(2100)).await;
    assert_eq!(engine.ready().await, not(ReadyReason::StoreUnreachable));
    *answer.lock().unwrap() = 0;
    tokio::time::sleep(Duration::from_millis(2100)).await;
    assert_eq!(engine.ready().await, ready);

    // The scratch dir: not writable, then gone. (Root may write anywhere.)
    use std::os::unix::fs::PermissionsExt as _;
    // SAFETY: geteuid has no preconditions.
    if unsafe { libc::geteuid() } != 0 {
        std::fs::set_permissions(&scratch.0, std::fs::Permissions::from_mode(0o555)).unwrap();
        assert_eq!(engine.ready().await, not(ReadyReason::ScratchNotWritable));
        std::fs::set_permissions(&scratch.0, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    std::fs::remove_dir_all(&scratch.0).unwrap();
    assert_eq!(engine.ready().await, not(ReadyReason::ScratchMissing));
    std::fs::create_dir_all(&scratch.0).unwrap();
    assert_eq!(engine.ready().await, ready);

    // Draining comes first, and asks nothing of the store.
    engine.drain();
    let before = probes();
    tokio::time::sleep(Duration::from_millis(2100)).await;
    assert_eq!(engine.ready().await, not(ReadyReason::Draining));
    assert_eq!(probes(), before);
    assert_eq!(
        serde_json::to_value(engine.ready().await).unwrap(),
        json!({"ready": false, "reason": "draining"})
    );
}

// --------------------------------------------------------------- metrics

/// The engine counts what it does: a job's input bytes, its result bytes,
/// its waits and its run, its final state; a refused submit; a cancel.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_metrics_count_jobs() {
    let input = testutil::Server::start(Arc::new(|_: &testutil::Request| {
        testutil::Response::status(200).body(vec![b'x'; 1234])
    }));
    let (s3, bin, scratch) = (FakeS3::start(), TempDir::new(), TempDir::new());
    let cmd = script(
        &bin,
        "copy",
        "#!/bin/sh\ncase \"$(cat \"$JOB_PARAMS\")\" in *slow*) exec sleep 30;; esac\n\
         cp \"$JOB_INPUT_DIR/in.bin\" \"$JOB_OUTPUT_DIR/out.bin\"\n",
    );
    let mut cfg = config(&s3, &scratch, &cmd);
    cfg.input_allow_private = true;
    (cfg.max_concurrent_jobs, cfg.max_queued_jobs) = (1, 1);
    let engine = start_with(cfg).await;
    let sub = Submission {
        inputs: vec![Input {
            name: "in.bin".into(),
            url: format!("http://{}/in.bin", input.addr),
        }],
        ..Submission::default()
    };
    let job = engine.submit(TENANT, sub, None).await.unwrap().view;
    let done = until(&engine, TENANT, &job.id, 20, |v| v.state.is_terminal())
        .await
        .unwrap();
    assert_eq!(done.state, JobState::Succeeded, "{done:?}");
    // One slot, one place in the queue: a third submit is refused.
    let running = submit(&engine, TENANT, json!("slow")).await;
    let queued = submit(&engine, TENANT, json!("slow")).await;
    assert!(
        engine
            .submit(TENANT, Submission::default(), None)
            .await
            .is_err()
    );
    engine.cancel(TENANT, &queued.id).await.unwrap();
    engine.cancel(TENANT, &running.id).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while engine.status().running + engine.status().queued > 0 {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let text = engine.metrics_text();
    for line in [
        "jobcell_jobs_submitted_total 3",
        "jobcell_submits_refused_total{code=\"jobcell.queue.full\"} 1",
        "jobcell_jobs_finished_total{state=\"succeeded\"} 1",
        "jobcell_jobs_finished_total{state=\"cancelled\"} 2",
        "jobcell_input_bytes_total 1234",
        "jobcell_output_bytes_total{to=\"bucket\"} 1234",
        "jobcell_job_upload_seconds_count 1",
        "jobcell_jobs_queued 0",
        "jobcell_slots 1",
        "jobcell_queue_capacity 1",
    ] {
        assert!(text.contains(&format!("\n{line}\n")), "{line}:\n{text}");
    }
    // The first two took a slot (the queued one was cancelled waiting);
    // both ran, one until its cancel.
    assert!(
        text.contains("\njobcell_job_queue_wait_seconds_count 2\n"),
        "{text}"
    );
    assert!(
        text.contains("\njobcell_job_run_seconds_count 2\n"),
        "{text}"
    );
}

/// `MAX_QUEUED_JOBS` holds however many submits come at once: the jobs
/// being created count as queued until they are.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_queue_bound_holds_under_concurrent_submits() {
    let (s3, bin, scratch) = (FakeS3::start(), TempDir::new(), TempDir::new());
    let cmd = script(&bin, "sleepy", "#!/bin/sh\nexec sleep 30\n");
    let mut cfg = config(&s3, &scratch, &cmd);
    (cfg.max_concurrent_jobs, cfg.max_queued_jobs) = (1, 2);
    let engine = start_with(cfg).await;
    let all: Vec<_> = (0..12)
        .map(|_| {
            let engine = engine.clone();
            tokio::spawn(async move { engine.submit(TENANT, Submission::default(), None).await })
        })
        .collect();
    let (mut accepted, mut refused) = (Vec::new(), 0);
    for job in all {
        match job.await.unwrap() {
            Ok(s) => accepted.push(s.view.id),
            Err(EngineError::Refused(Refusal::QueueFull, _)) => refused += 1,
            Err(e) => panic!("{e:?}"),
        }
    }
    assert_eq!(
        (accepted.len(), refused),
        (3, 9),
        "one running and two queued"
    );
    for id in &accepted {
        engine.cancel(TENANT, id).await.unwrap();
    }
}
