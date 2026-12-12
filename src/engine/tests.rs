//! Isolation, end to end on the fake S3 (`testutil.rs`): what a job leaves in
//! the bucket is never taken for the server's own state. Each test is a
//! regression test for a finding of the security review; its doc says which.

use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::json;

use super::*;
use crate::testutil::{self, FakeS3, TENANT, TempDir};

/// A second tenant on the same instance.
const VICTIM: &str = "tenant-b";

/// An executable shell script `name` in `dir`.
fn script(dir: &TempDir, name: &str, body: &str) -> String {
    let path = dir.0.join(name);
    std::fs::write(&path, body).unwrap();
    let mut perms = std::fs::metadata(&path).unwrap().permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut perms, 0o755);
    std::fs::set_permissions(&path, perms).unwrap();
    path.to_str().unwrap().to_string()
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

async fn start(s3: &FakeS3, scratch: &TempDir, command: &str) -> Arc<Engine> {
    Engine::start(testutil::config(s3, &scratch.0, command))
        .await
        .expect("engine starts")
}

async fn submit(engine: &Arc<Engine>, tenant: &str, params: serde_json::Value) -> JobView {
    match engine.submit(tenant, params, vec![], vec![], None).await {
        Ok(s) => s.view,
        Err(e) => panic!("submit refused: {e:?}"),
    }
}

/// Poll the job until `done` holds (at most `secs`).
async fn until(
    engine: &Engine,
    tenant: &str,
    id: &str,
    secs: u64,
    done: impl Fn(&JobView) -> bool,
) -> Result<JobView, String> {
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        match engine.get(tenant, id, Duration::ZERO).await {
            Ok(v) if done(&v) => return Ok(v),
            other if Instant::now() > deadline => return Err(format!("{other:?}")),
            _ => tokio::time::sleep(Duration::from_millis(20)).await,
        }
    }
}

fn contains(hay: &[u8], needle: &str) -> bool {
    hay.windows(needle.len()).any(|w| w == needle.as_bytes())
}

fn lines(path: &std::path::Path) -> Vec<String> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .map(str::to_string)
        .collect()
}

// ------------------------------------------------------------------ H1

/// H1: a job's result file named `manifest.json` (top level or nested) is
/// never adopted by recovery. Tenant A's job copies its params, a forged
/// *queued* manifest for tenant B's finished job, to its outputs. Before the
/// fix, the restart re-queued it: B's job ran again under B's name with A's
/// params, and B's manifest was rewritten.
#[test]
fn h1_an_output_named_manifest_json_is_never_adopted_as_a_job() {
    let s3 = FakeS3::start();
    let (scratch, bin) = (TempDir::new(), TempDir::new());
    let runs = bin.0.join("runs");
    let cmd = script(
        &bin,
        "echo-job",
        &format!(
            "#!/bin/sh\necho \"$JOB_TENANT $JOB_ID\" >> {runs}\nmkdir -p \"$JOB_OUTPUT_DIR/x\"\n\
             cp \"$JOB_PARAMS\" \"$JOB_OUTPUT_DIR/manifest.json\"\n\
             cp \"$JOB_PARAMS\" \"$JOB_OUTPUT_DIR/x/manifest.json\"\n",
            runs = runs.display()
        ),
    );
    let rt = runtime();
    let (victim, attacker) = rt.block_on(async {
        let engine = start(&s3, &scratch, &cmd).await;
        let v = submit(&engine, VICTIM, json!({})).await;
        until(&engine, VICTIM, &v.id, 20, |v| {
            v.state == JobState::Succeeded
        })
        .await
        .expect("the victim's job succeeds");
        // Tenant A knows B's job id (it is in B's presigned links).
        let forged = json!({
            "id": v.id, "tenant": VICTIM, "state": "queued",
            "params": {"forged": "by tenant-a"}, "attempts": 0, "created_at": now(),
        });
        let a = submit(&engine, TENANT, forged).await;
        until(&engine, TENANT, &a.id, 20, |v| {
            v.state == JobState::Succeeded
        })
        .await
        .expect("the attacker's job succeeds");
        (v.id, a.id)
    });
    rt.shutdown_background();
    for planted in ["manifest.json", "x/manifest.json"] {
        let key = format!("jobs/test/{TENANT}/{attacker}/files/{planted}");
        assert!(s3.object(&key).is_some(), "{key} was uploaded");
    }
    assert_eq!(lines(&runs).len(), 2);
    let before = s3.keys();

    // A restart (deploy, crash) runs recovery.
    let rt = runtime();
    rt.block_on(async {
        let engine = start(&s3, &scratch, &cmd).await;
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert_eq!(s3.keys(), before, "the restart added or removed objects");
        let view = engine.get(VICTIM, &victim, Duration::ZERO).await;
        let manifest = s3
            .object(&format!("jobs/test/{VICTIM}/{victim}/manifest.json"))
            .unwrap();
        let runs = lines(&runs);
        eprintln!(
            "H1: runs {runs:?}; tenant B's GET {:?}; B's manifest mentions the forgery: {}",
            view.as_ref().map(|v| v.state),
            contains(&manifest, "forged")
        );
        assert_eq!(
            runs.len(),
            2,
            "recovery ran a planted manifest as a job: {runs:?}"
        );
        assert!(
            !contains(&manifest, "forged"),
            "tenant B's manifest was rewritten"
        );
        assert!(matches!(&view, Ok(v) if v.state == JobState::Succeeded && v.error.is_none()));
    });
    rt.shutdown_background();
}

/// H1 (review test R1b): a planted manifest whose id is a path. Recovery
/// re-queued it, and the runner works in, then deletes, `SCRATCH_DIR.join(id)`,
/// which an absolute id replaces.
#[test]
fn h1_a_planted_manifest_cannot_point_the_runner_outside_scratch() {
    let s3 = FakeS3::start();
    let (scratch, bin, outside) = (TempDir::new(), TempDir::new(), TempDir::new());
    let canary = outside.0.join("keep-me");
    std::fs::write(&canary, "must survive").unwrap();
    let cmd = script(
        &bin,
        "echo-job",
        "#!/bin/sh\ncp \"$JOB_PARAMS\" \"$JOB_OUTPUT_DIR/manifest.json\"\n",
    );
    let rt = runtime();
    rt.block_on(async {
        let engine = start(&s3, &scratch, &cmd).await;
        let forged = json!({
            "id": outside.0.to_str().unwrap(), "tenant": TENANT, "state": "queued",
            "params": {}, "attempts": 0, "created_at": now(),
        });
        let a = submit(&engine, TENANT, forged).await;
        until(&engine, TENANT, &a.id, 20, |v| {
            v.state == JobState::Succeeded
        })
        .await
        .expect("the planting job succeeds");
    });
    rt.shutdown_background();
    let rt = runtime();
    rt.block_on(async {
        let _engine = start(&s3, &scratch, &cmd).await;
        let deadline = Instant::now() + Duration::from_secs(5);
        while canary.exists() && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    });
    rt.shutdown_background();
    assert!(
        canary.exists(),
        "recovery ran a planted job in {} and deleted it",
        outside.0.display()
    );
}

/// H1: a key is a manifest only at exactly
/// `jobs/{instance}/{tenant}/{id}/manifest.json`, with a valid tenant and a
/// canonical job id of this instance.
#[test]
fn h1_only_the_exact_key_is_a_manifest() {
    let (s3, scratch) = (FakeS3::start(), TempDir::new());
    let store = Store::new(&testutil::config(&s3, &scratch.0, "true")).unwrap();
    let id = "test.01936f6e-0000-7000-8000-000000000000";
    let key = format!("jobs/test/{TENANT}/{id}/manifest.json");
    assert_eq!(store.manifest_key_parts(&key), Some((TENANT, id)));
    for bad in [
        format!("jobs/test/{TENANT}/{id}/files/manifest.json"),
        format!("jobs/test/{TENANT}/{id}/files/x/manifest.json"),
        format!("jobs/test/{TENANT}/{id}/manifest.json.bak"),
        format!("jobs/other/{TENANT}/{id}/manifest.json"),
        format!("jobs/test/{TENANT}/other.01936f6e-0000-7000-8000-000000000000/manifest.json"),
        format!("jobs/test/{TENANT}/test.01936F6E-0000-7000-8000-000000000000/manifest.json"),
        format!("jobs/test/{TENANT}/test.01936f6e00007000800000000000000/manifest.json"),
        format!("jobs/test/{TENANT}//tmp/x/manifest.json"),
        format!("jobs/test/{TENANT}/../manifest.json"),
        format!("jobs/test/bad.tenant/{id}/manifest.json"),
        format!("jobs/test//{id}/manifest.json"),
        format!("keys/test/{TENANT}/{id}/manifest.json"),
    ] {
        assert_eq!(store.manifest_key_parts(&bad), None, "{bad}");
    }
    assert_eq!(
        store.job_key_parts(&format!("jobs/test/{TENANT}/{id}/files/a/b.txt")),
        Some((TENANT, id, "files/a/b.txt"))
    );
}

/// H1: job ids are `{instance}.{uuid}`; only the canonical form names a
/// directory or a key.
#[test]
fn h1_job_ids_are_validated() {
    let id = "test.01936f6e-0000-7000-8000-000000000000";
    assert!(crate::job::is_id("test", id));
    for bad in [
        "/tmp/x",
        "../x",
        "test./etc",
        "test.",
        "test",
        "other.01936f6e-0000-7000-8000-000000000000",
        "test.01936F6E-0000-7000-8000-000000000000",
        "test.{01936f6e-0000-7000-8000-000000000000}",
        "test.01936f6e-0000-7000-8000-000000000000/..",
    ] {
        assert!(!crate::job::is_id("test", bad), "{bad}");
    }
    // The API accepts other spellings of the same uuid and canonicalizes them.
    assert_eq!(
        crate::job::parse_id("test", "test.01936F6E00007000800000000000000F").as_deref(),
        Some("test.01936f6e-0000-7000-8000-00000000000f")
    );
    assert_eq!(
        crate::job::parse_id("test", "other.01936f6e-0000-7000-8000-000000000000"),
        None
    );
}

/// H1: `GET /jobs` lists only real jobs, not a result file that looks like
/// a manifest.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn h1_listing_shows_only_real_jobs() {
    let s3 = FakeS3::start();
    let (scratch, bin) = (TempDir::new(), TempDir::new());
    let cmd = script(
        &bin,
        "echo-job",
        "#!/bin/sh\ncp \"$JOB_PARAMS\" \"$JOB_OUTPUT_DIR/manifest.json\"\n",
    );
    let engine = start(&s3, &scratch, &cmd).await;
    let fake = json!({
        "id": "test.01936f6e-0000-7000-8000-000000000000", "tenant": TENANT,
        "state": "succeeded", "params": {}, "attempts": 1, "created_at": now(),
    });
    let a = submit(&engine, TENANT, fake).await;
    until(&engine, TENANT, &a.id, 20, |v| {
        v.state == JobState::Succeeded
    })
    .await
    .expect("the job succeeds");
    let ids: Vec<String> = engine
        .list(TENANT)
        .await
        .unwrap()
        .into_iter()
        .map(|v| v.id)
        .collect();
    assert_eq!(ids, vec![a.id]);
}
