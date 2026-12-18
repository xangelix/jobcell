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
