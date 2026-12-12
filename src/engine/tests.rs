//! Isolation, end to end on the fake S3 (`testutil.rs`): what a job leaves in
//! the bucket or in its work dir is never taken for the server's own state,
//! never makes the server read anything else, and the job can't read the
//! server's secrets. Each test is a regression test for a finding of the
//! security review; its doc says which.

use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::json;

use super::*;
use crate::testutil::{self, FakeS3, TENANT, TempDir};

/// A second tenant on the same instance.
const VICTIM: &str = "tenant-b";

/// An executable shell script `name` in `dir`.
pub(super) fn script(dir: &TempDir, name: &str, body: &str) -> String {
    let path = dir.0.join(name);
    std::fs::write(&path, body).unwrap();
    let mut perms = std::fs::metadata(&path).unwrap().permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut perms, 0o755);
    std::fs::set_permissions(&path, perms).unwrap();
    path.to_str().unwrap().to_string()
}

pub(super) fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

async fn start(s3: &FakeS3, scratch: &TempDir, command: &str) -> Arc<Engine> {
    Engine::start(testutil::config(s3, &scratch.0, command, None))
        .await
        .expect("engine starts")
}

pub(super) async fn submit(
    engine: &Arc<Engine>,
    tenant: &str,
    params: serde_json::Value,
) -> JobView {
    let sub = Submission {
        params,
        ..Submission::default()
    };
    match engine.submit(tenant, sub, None).await {
        Ok(s) => s.view,
        Err(e) => panic!("submit refused: {e:?}"),
    }
}

/// Poll the job until `done` holds (at most `secs`).
pub(super) async fn until(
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

pub(super) fn contains(hay: &[u8], needle: &str) -> bool {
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
    let store = Store::new(&testutil::config(&s3, &scratch.0, "true", None)).unwrap();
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

// ------------------------------------------------------------------ H3

/// H3 (review test R5b): the server reads `job.log` and `$JOB_ERROR_FILE`
/// from the job's work dir. A job that only plants links (say, by unpacking
/// a tenant's archive) made the server publish a file of its own choosing as
/// `log_url`, and the server's own environment as the job's `error`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn h3_the_server_does_not_follow_links_out_of_the_work_dir() {
    let (s3, bin, scratch, secrets) = (
        FakeS3::start(),
        TempDir::new(),
        TempDir::new(),
        TempDir::new(),
    );
    let secret = secrets.0.join("callback.key");
    std::fs::write(&secret, "jcfix-secret-file-canary").unwrap();
    let cmd = script(
        &bin,
        "link-planting-job",
        &format!(
            "#!/bin/sh\necho log line\nln -sf {} \"$JOB_WORK_DIR/job.log\"\n\
             ln -sf /proc/self/environ \"$JOB_ERROR_FILE\"\nexit 1\n",
            secret.display()
        ),
    );
    let engine = start(&s3, &scratch, &cmd).await;
    let a = submit(&engine, TENANT, json!({})).await;
    let v = until(&engine, TENANT, &a.id, 20, |v| v.state == JobState::Failed)
        .await
        .expect("the job fails");
    let error = v.error.clone().unwrap_or_default();
    let log = s3
        .object(&format!("jobs/test/{TENANT}/{}/job.log", a.id))
        .unwrap_or_default();
    eprintln!(
        "H3: error {:?}; log {:?}",
        error.get(..60.min(error.len())),
        String::from_utf8_lossy(&log)
    );
    assert!(
        !error.contains("PATH="),
        "the job's error carries the server's environment"
    );
    assert!(
        !contains(&log, "jcfix-secret-file-canary"),
        "log_url serves a file the job linked to"
    );
    assert!(
        contains(&log, "log line"),
        "the job's own log is still kept"
    );
}

/// H3: a running job's `$JOB_PROGRESS` is shown only if it is a regular
/// file: not a link to another file, and not a FIFO (opening one for reading
/// blocked the request until something wrote to it).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn h3_progress_is_read_only_from_a_regular_file() {
    let (s3, bin, scratch, other) = (
        FakeS3::start(),
        TempDir::new(),
        TempDir::new(),
        TempDir::new(),
    );
    let elsewhere = other.0.join("elsewhere.json");
    std::fs::write(&elsewhere, r#"{"from": "outside the work dir"}"#).unwrap();
    let cmd = script(
        &bin,
        "progress-job",
        &format!(
            "#!/bin/sh\nif [ \"$(cat \"$JOB_PARAMS\")\" = '\"fifo\"' ]; then\n\
             rm -f \"$JOB_PROGRESS\"; mkfifo \"$JOB_PROGRESS\"\nelse\n\
             ln -sf {} \"$JOB_PROGRESS\"\nfi\ntouch \"$JOB_WORK_DIR/ready\"\nexec sleep 30\n",
            elsewhere.display()
        ),
    );
    let engine = start(&s3, &scratch, &cmd).await;
    for kind in ["link", "fifo"] {
        let a = submit(&engine, TENANT, json!(kind)).await;
        let ready = scratch.0.join(&a.id).join("ready");
        let deadline = Instant::now() + Duration::from_secs(20);
        while !ready.exists() {
            assert!(Instant::now() < deadline, "the {kind} job never started");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let got = tokio::time::timeout(
            Duration::from_secs(5),
            engine.get(TENANT, &a.id, Duration::ZERO),
        )
        .await;
        if got.is_err() {
            // Unblock the server's read (a writer opens the FIFO), so the
            // runtime can shut down.
            let fifo = scratch.0.join(&a.id).join("progress.json");
            let _ = std::fs::OpenOptions::new().write(true).open(fifo);
        }
        eprintln!("H3: {kind}: {got:?}");
        let v = got
            .unwrap_or_else(|_| panic!("GET of a job whose progress is a {kind} hung"))
            .unwrap();
        assert_eq!(v.state, JobState::Running);
        assert!(v.progress.is_none(), "{kind}: {:?}", v.progress);
        engine.cancel(TENANT, &a.id).await.unwrap();
    }
}

/// H3: a job that swaps its `job.log` for a FIFO hung the log upload (and
/// the job's slot) forever. The log is uploaded from the server's own file.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn h3_a_fifo_in_place_of_the_log_does_not_hang_the_job() {
    let (s3, bin, scratch) = (FakeS3::start(), TempDir::new(), TempDir::new());
    let cmd = script(
        &bin,
        "fifo-log-job",
        "#!/bin/sh\necho before the swap\nrm \"$JOB_WORK_DIR/job.log\"\n\
         mkfifo \"$JOB_WORK_DIR/job.log\"\nexit 3\n",
    );
    let engine = start(&s3, &scratch, &cmd).await;
    let a = submit(&engine, TENANT, json!({})).await;
    let failed = until(&engine, TENANT, &a.id, 10, |v| v.state == JobState::Failed).await;
    if failed.is_err() {
        let fifo = scratch.0.join(&a.id).join("job.log");
        let _ = std::fs::OpenOptions::new().write(true).open(fifo);
    }
    let v = failed.expect("the job fails without hanging");
    assert!(v.log_url.is_some());
    let log = s3
        .object(&format!("jobs/test/{TENANT}/{}/job.log", a.id))
        .unwrap_or_default();
    assert!(contains(&log, "before the swap"), "{log:?}");
}

/// H3: only regular files in `$JOB_OUTPUT_DIR` are results. A link to a
/// file outside, or a directory that is a link, is skipped.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn h3_links_in_the_output_dir_are_not_uploaded() {
    let (s3, bin, scratch, other) = (
        FakeS3::start(),
        TempDir::new(),
        TempDir::new(),
        TempDir::new(),
    );
    std::fs::write(other.0.join("secret.txt"), "jcfix-outside-canary").unwrap();
    let cmd = script(
        &bin,
        "link-output-job",
        &format!(
            "#!/bin/sh\necho mine > \"$JOB_OUTPUT_DIR/real.txt\"\n\
             ln -s {dir}/secret.txt \"$JOB_OUTPUT_DIR/linked.txt\"\n\
             ln -s {dir} \"$JOB_OUTPUT_DIR/linked-dir\"\n",
            dir = other.0.display()
        ),
    );
    let engine = start(&s3, &scratch, &cmd).await;
    let a = submit(&engine, TENANT, json!({})).await;
    let v = until(&engine, TENANT, &a.id, 20, |v| v.state.is_terminal())
        .await
        .expect("the job ends");
    assert_eq!(v.state, JobState::Succeeded, "{:?}", v.error);
    let names: Vec<&str> = v.files.iter().map(|f| f.name.as_str()).collect();
    assert_eq!(names, ["real.txt"]);
    let leaked: Vec<String> = s3
        .keys()
        .into_iter()
        .filter(|k| contains(&s3.object(k).unwrap(), "jcfix-outside-canary"))
        .collect();
    assert!(leaked.is_empty(), "{leaked:?}");
}

/// H3 guard: persistent workers still get their job's log and results, now
/// that the log is the server's own handle (`JOB_MODE=worker`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn h3_worker_mode_keeps_the_log_and_results() {
    let (s3, bin, scratch) = (FakeS3::start(), TempDir::new(), TempDir::new());
    let cmd = script(
        &bin,
        "worker",
        "#!/bin/sh\necho '{\"ready\": true}'\nwhile read -r line; do\n\
         out=$(echo \"$line\" | sed -n 's/.*\"output_dir\":\"\\([^\"]*\\)\".*/\\1/p')\n\
         echo \"working on it\"\necho hi > \"$out/result.txt\"\necho '{\"ok\": true}'\ndone\n",
    );
    let mut cfg = testutil::config(&s3, &scratch.0, &cmd, None);
    cfg.job_mode = JobMode::Worker;
    cfg.max_concurrent_jobs = 1;
    let engine = Engine::start(cfg).await.expect("engine starts");
    let a = submit(&engine, TENANT, json!({})).await;
    let v = until(&engine, TENANT, &a.id, 20, |v| v.state.is_terminal())
        .await
        .expect("the job ends");
    assert_eq!(v.state, JobState::Succeeded, "{:?}", v.error);
    let names: Vec<&str> = v.files.iter().map(|f| f.name.as_str()).collect();
    assert_eq!(names, ["result.txt"]);
    let log = s3
        .object(&format!("jobs/test/{TENANT}/{}/job.log", a.id))
        .unwrap_or_default();
    assert!(contains(&log, "working on it"), "{log:?}");
}

// ------------------------------------------------------------------ H2

/// H2 (review test R5): the job command runs as the server's user, but it
/// can't read the server's environment (S3 keys, API keys) through
/// `/proc/$PPID/environ`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn h2_a_job_cannot_read_the_server_s_environment() {
    let (s3, bin, scratch) = (FakeS3::start(), TempDir::new(), TempDir::new());
    let cmd = script(
        &bin,
        "curious-job",
        "#!/bin/sh\ntr '\\0' '\\n' < /proc/$PPID/environ > \"$JOB_OUTPUT_DIR/parent-environ.txt\"\n\
         echo \"$PPID\" > \"$JOB_OUTPUT_DIR/ppid.txt\"\ntrue\n",
    );
    let engine = start(&s3, &scratch, &cmd).await;
    let a = submit(&engine, TENANT, json!({})).await;
    let v = until(&engine, TENANT, &a.id, 20, |v| v.state.is_terminal())
        .await
        .expect("the job ends");
    assert_eq!(v.state, JobState::Succeeded, "{:?}", v.error);
    let file = |n: &str| {
        s3.object(&format!("jobs/test/{TENANT}/{}/files/{n}", a.id))
            .unwrap_or_default()
    };
    let ppid = String::from_utf8_lossy(&file("ppid.txt"))
        .trim()
        .to_string();
    assert_eq!(
        ppid,
        std::process::id().to_string(),
        "the job's parent is the server"
    );
    let environ = file("parent-environ.txt");
    eprintln!(
        "H2: the job read {} bytes of the server's environ",
        environ.len()
    );
    assert!(
        !contains(&environ, "PATH="),
        "the job read the server's environment from /proc/$PPID/environ"
    );
}

/// H2 and N2, `JOB_USER`: the server refuses to start when it can't run
/// jobs as another user, or couldn't signal them (CAP_KILL: a job of another
/// user could then never be cancelled, timed out or stopped), rather than
/// run them anyway.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn h2_job_user_needs_setuid_setgid_and_kill() {
    let caps = crate::isolation::effective_caps().unwrap();
    if caps & 0xe0 == 0xe0 {
        eprintln!("skipped: this process holds CAP_SETUID, CAP_SETGID and CAP_KILL");
        return;
    }
    let (s3, scratch) = (FakeS3::start(), TempDir::new());
    let mut cfg = testutil::config(&s3, &scratch.0, "true", None);
    cfg.job_user = Some(JobUser {
        uid: 65533,
        gid: 65533,
    });
    let err = match Engine::start(cfg).await {
        Ok(_) => panic!("started without the capabilities JOB_USER needs"),
        Err(e) => e,
    };
    assert!(
        err.contains("CAP_SETUID") && err.contains("CAP_KILL"),
        "{err}"
    );
}

/// H2 and N1, `JOB_USER` (review answer 1): jobs run as another user with
/// no capabilities at all, so a job can't read a file only the server can (a
/// webhook key, mode 0400), can't get back to the server's uid with the
/// server's own CAP_SETUID (ambient capabilities are not passed on), can't
/// signal the server, and still can't read its environment; its results and
/// log still arrive, and its work dir is removed even after the job locked
/// the server out of part of it.
///
/// It needs CAP_SETUID, CAP_SETGID, CAP_KILL and two users, so it is ignored
/// by default. Run it in a user namespace, in both shapes of server: a
/// non-root one with the capabilities ambient, and a uid 0 one with only
/// them in its bounding set (the test binary and temp dir must be reachable
/// by both users, hence the bind mount):
///
/// ```text
/// unshare --map-auto --map-root-user --mount -- sh -c 'mount --bind <dir> /mnt &&
///   setpriv --reuid=1000 --regid=1000 --groups=2000 --inh-caps=+setuid,+setgid,+kill \
///     --ambient-caps=+setuid,+setgid,+kill -- env TMPDIR=/mnt/tmp JOBCELL_TEST_JOB_USER=1001:2000 \
///     /mnt/bin/<test binary> --ignored --exact engine::tests::h2_jobs_run_as_job_user'
/// # or, as uid 0: setpriv --regid=2000 --clear-groups --bounding-set=-all,+setuid,+setgid,+chown,+kill
/// ```
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs CAP_SETUID, CAP_SETGID and a second user: see its doc"]
async fn h2_jobs_run_as_job_user() {
    use std::os::unix::fs::PermissionsExt;
    let user = JobUser::parse(&std::env::var("JOBCELL_TEST_JOB_USER").unwrap()).unwrap();
    // SAFETY: getters with no arguments.
    let (euid, egid) = unsafe { (libc::geteuid(), libc::getegid()) };
    let (s3, bin, scratch, secrets) = (
        FakeS3::start(),
        TempDir::new(),
        TempDir::new(),
        TempDir::new(),
    );
    let secret = secrets.0.join("callback.key");
    std::fs::write(&secret, "jcfix-server-only-canary").unwrap();
    std::fs::set_permissions(&secret, std::fs::Permissions::from_mode(0o400)).unwrap();
    let cmd = script(
        &bin,
        "contained-job",
        &format!(
            "#!/bin/sh\nid -u > \"$JOB_OUTPUT_DIR/uid.txt\"\necho a log line\n\
             cat {secret} > \"$JOB_OUTPUT_DIR/secret.txt\" 2>/dev/null || echo denied > \"$JOB_OUTPUT_DIR/secret.txt\"\n\
             if kill -0 $PPID 2>/dev/null; then echo yes; else echo no; fi > \"$JOB_OUTPUT_DIR/signal.txt\"\n\
             tr '\\0' '\\n' < /proc/$PPID/environ > \"$JOB_OUTPUT_DIR/environ.txt\" 2>/dev/null\n\
             mkdir \"$JOB_WORK_DIR/locked\" && echo x > \"$JOB_WORK_DIR/locked/f\" && chmod 000 \"$JOB_WORK_DIR/locked\"\n\
             grep -E '^(Cap(Inh|Prm|Eff|Bnd|Amb)|NoNewPrivs)' /proc/self/status > \"$JOB_OUTPUT_DIR/caps.txt\"\n\
             setpriv --reuid={euid} --regid={egid} --clear-groups cat {secret} \
             > \"$JOB_OUTPUT_DIR/escaped.txt\" 2>/dev/null || echo refused > \"$JOB_OUTPUT_DIR/escaped.txt\"\n\
             true\n",
            secret = secret.display()
        ),
    );
    let mut cfg = testutil::config(&s3, &scratch.0, &cmd, None);
    cfg.job_user = Some(user);
    let engine = Engine::start(cfg).await.expect("engine starts");
    let a = submit(&engine, TENANT, json!({})).await;
    let v = until(&engine, TENANT, &a.id, 20, |v| v.state.is_terminal())
        .await
        .expect("the job ends");
    assert_eq!(v.state, JobState::Succeeded, "{:?}", v.error);
    let file = |n: &str| {
        let bytes = s3
            .object(&format!("jobs/test/{TENANT}/{}/files/{n}", a.id))
            .unwrap_or_default();
        String::from_utf8_lossy(&bytes).trim().to_string()
    };
    assert_eq!(file("uid.txt"), user.uid.to_string());
    assert_eq!(file("secret.txt"), "denied");
    assert_eq!(file("signal.txt"), "no");
    assert!(!file("environ.txt").contains("PATH="));
    let caps = file("caps.txt");
    eprintln!(
        "H2: server euid {euid} CapEff {:#x}; the job's {}",
        crate::isolation::effective_caps().unwrap_or(0),
        caps.replace('\n', "; ")
    );
    for set in ["CapInh", "CapPrm", "CapEff", "CapAmb"] {
        let line = caps
            .lines()
            .find(|l| l.starts_with(set))
            .unwrap_or_default();
        assert!(line.ends_with("0000000000000000"), "{line}");
    }
    assert!(caps.contains("NoNewPrivs:\t1"), "{caps}");
    assert_eq!(
        file("escaped.txt"),
        "refused",
        "the job got back to the server's uid"
    );
    let log = s3
        .object(&format!("jobs/test/{TENANT}/{}/job.log", a.id))
        .unwrap_or_default();
    assert!(contains(&log, "a log line"));
    let deadline = Instant::now() + Duration::from_secs(10);
    while scratch.0.join(&a.id).exists() {
        assert!(Instant::now() < deadline, "the work dir was not removed");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    eprintln!("H2: JOB_USER {}:{} contained the job", user.uid, user.gid);
}

/// N2, `JOB_USER`: a job of another user is still stopped by DELETE, by its
/// timeout and by the server's shutdown. Signalling another user's process
/// needs CAP_KILL; without it the job kept running and held its slot. Ignored
/// by default; run like `h2_jobs_run_as_job_user`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs CAP_SETUID, CAP_SETGID, CAP_KILL and a second user: see h2_jobs_run_as_job_user"]
async fn h2_job_user_jobs_can_be_stopped() {
    let user = JobUser::parse(&std::env::var("JOBCELL_TEST_JOB_USER").unwrap()).unwrap();
    use std::os::unix::fs::PermissionsExt;
    let (s3, bin, scratch, pids) = (
        FakeS3::start(),
        TempDir::new(),
        TempDir::new(),
        TempDir::new(),
    );
    // The job (another user) writes its pid here.
    std::fs::set_permissions(&pids.0, std::fs::Permissions::from_mode(0o1777)).unwrap();
    let cmd = script(
        &bin,
        "long-job",
        &format!(
            "#!/bin/sh\necho $$ > {}/\"$JOB_ID\"\nexec sleep 300\n",
            pids.0.display()
        ),
    );
    let alive = |pid: u32| {
        std::fs::read_to_string(format!("/proc/{pid}/status")).is_ok_and(|s| {
            !s.lines()
                .any(|l| l.starts_with("State:") && l.contains('Z'))
        })
    };
    let pid_of = async |id: &str| {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(p) = std::fs::read_to_string(pids.0.join(id))
                .ok()
                .and_then(|s| s.trim().parse::<u32>().ok())
            {
                return p;
            }
            assert!(Instant::now() < deadline, "the job never started");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let gone_within = async |pid: u32, secs: u64| {
        let deadline = Instant::now() + Duration::from_secs(secs);
        while alive(pid) {
            if Instant::now() > deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        true
    };
    let mut cfg = testutil::config(&s3, &scratch.0, &cmd, None);
    cfg.job_user = Some(user);
    cfg.job_timeout = Duration::from_secs(3);
    let engine = Engine::start(cfg).await.expect("engine starts");

    // Cancelled.
    let a = submit(&engine, TENANT, json!({})).await;
    let pid = pid_of(&a.id).await;
    engine.cancel(TENANT, &a.id).await.unwrap();
    let cancelled = gone_within(pid, 20).await;
    // Timed out (JOB_TIMEOUT_SECS 3).
    let b = submit(&engine, TENANT, json!({})).await;
    let pid_b = pid_of(&b.id).await;
    let timed_out = gone_within(pid_b, 25).await;
    let v = until(&engine, TENANT, &b.id, 20, |v| v.state.is_terminal()).await;
    // Stopped at shutdown.
    let c = submit(&engine, TENANT, json!({})).await;
    let pid_c = pid_of(&c.id).await;
    engine.shutdown().await;
    let shut_down = gone_within(pid_c, 10).await;
    eprintln!(
        "N2: server CapEff {:#x}; gone after cancel {cancelled}, after timeout {timed_out} \
         ({:?}), after shutdown {shut_down}",
        crate::isolation::effective_caps().unwrap_or(0),
        v.as_ref().map(|v| v.error.clone()),
    );
    assert!(cancelled, "DELETE did not stop the job");
    assert!(timed_out, "JOB_TIMEOUT_SECS did not stop the job");
    assert!(
        v.is_ok_and(|v| v.error.is_some_and(|e| e.contains("timed out"))),
        "the timed-out job did not fail as timed out"
    );
    assert!(shut_down, "the shutdown did not stop the job");
}

/// V2-1, with a real job user: a key file that a POSIX ACL lets the job user
/// read (it really can), or that sits in a directory the job group can write
/// (the job user really can swap it), is refused; a key only the server can
/// read, in a directory only it can write, is accepted. Ignored by default;
/// run like `h2_jobs_run_as_job_user`.
#[test]
#[ignore = "needs CAP_SETUID, CAP_SETGID and a second user: see h2_jobs_run_as_job_user"]
fn v2_1_key_file_checks_hold_for_a_real_job_user() {
    use std::os::unix::fs::PermissionsExt;
    use std::os::unix::process::CommandExt;
    let user = JobUser::parse(&std::env::var("JOBCELL_TEST_JOB_USER").unwrap()).unwrap();
    let as_job = |sh: &str| {
        std::process::Command::new("/bin/sh")
            .args(["-c", sh])
            .uid(user.uid)
            .gid(user.gid)
            .output()
            .unwrap()
    };
    let chmod = |p: &std::path::Path, mode: u32| {
        std::fs::set_permissions(p, std::fs::Permissions::from_mode(mode)).unwrap()
    };
    let dir = TempDir::new();
    std::os::unix::fs::chown(&dir.0, None, Some(user.gid)).unwrap();
    chmod(&dir.0, 0o750);
    let key = dir.0.join("callback.key");
    std::fs::write(&key, "jcfix-key-file-0123456789abcdef0123456789").unwrap();
    chmod(&key, 0o400);
    let path = key.to_str().unwrap().to_string();
    let read = || crate::config::read_key_file("CALLBACK_KEY_FILE", &path, Some(user)).map(drop);
    let readable = || as_job(&format!("cat {path}")).status.success();

    assert!(!readable(), "the job user reads the clean key");
    assert!(read().is_ok(), "the clean key: {:?}", read());

    let acl = std::process::Command::new("setfacl")
        .args(["-m", &format!("u:{}:r", user.uid), &path])
        .status()
        .unwrap();
    assert!(acl.success());
    let (acl_read, acl_check) = (readable(), read());
    let _ = std::process::Command::new("setfacl")
        .args(["-b", &path])
        .status();

    chmod(&dir.0, 0o770);
    let swap = as_job(&format!(
        "echo forged > {path}.new && mv -f {path}.new {path} && echo swapped"
    ));
    let swapped = String::from_utf8_lossy(&swap.stdout).contains("swapped");
    // The swapped file is the job user's now: put the server's back.
    std::fs::remove_file(&key).unwrap();
    std::fs::write(&key, "jcfix-key-file-0123456789abcdef0123456789").unwrap();
    chmod(&key, 0o400);
    let dir_check = read();
    chmod(&dir.0, 0o750);
    eprintln!(
        "V2-1: ACL u:{}:r: the job user reads it {acl_read}, check {acl_check:?}; \
         group-writable dir: the job user swapped the key {swapped}, check {dir_check:?}",
        user.uid
    );
    assert!(
        acl_read,
        "the ACL should really let the job user read the key"
    );
    assert!(
        acl_check.is_err(),
        "a key the job user can read through an ACL was accepted"
    );
    assert!(
        swapped,
        "the job user should really be able to swap the key"
    );
    assert!(
        dir_check.is_err(),
        "a key in a directory the job user can write was accepted"
    );
}

/// V2-2: a JOB_USER server outside the job group (with CAP_DAC_OVERRIDE
/// instead, which the check once allowed) loses the setgid bit on the work
/// dirs, so the job can't read its own params. It must not start like that;
/// if it starts, the job must work. Run in a user namespace as uid 0, gid 0,
/// with CAP_SETUID, CAP_SETGID, CAP_KILL, CAP_CHOWN and CAP_DAC_OVERRIDE (setup
/// C of `ns.sh` in the review notes).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a server with CAP_DAC_OVERRIDE outside the job group: see its doc"]
async fn v2_2_a_server_outside_the_job_group_does_not_break_jobs() {
    let user = JobUser::parse(&std::env::var("JOBCELL_TEST_JOB_USER").unwrap()).unwrap();
    let (s3, bin, scratch) = (FakeS3::start(), TempDir::new(), TempDir::new());
    let cmd = script(
        &bin,
        "params-job",
        "#!/bin/sh
cat \"$JOB_PARAMS\" > \"$JOB_OUTPUT_DIR/params.json\"\n",
    );
    let mut cfg = testutil::config(&s3, &scratch.0, &cmd, None);
    cfg.job_user = Some(user);
    match Engine::start(cfg).await {
        Err(e) => {
            eprintln!("V2-2: refused: {e}");
            assert!(e.contains("group"), "{e}");
        }
        Ok(engine) => {
            let a = submit(&engine, TENANT, json!({"x": 1})).await;
            let v = until(&engine, TENANT, &a.id, 20, |v| v.state.is_terminal())
                .await
                .expect("the job ends");
            eprintln!("V2-2: started; the job ended {:?}: {:?}", v.state, v.error);
            assert_eq!(v.state, JobState::Succeeded, "{:?}", v.error);
        }
    }
}
