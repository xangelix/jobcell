//! Job queue + runner + janitor, and webhook delivery.
//!
//! The "queue" is just a fair (FIFO) semaphore: every accepted job gets a task
//! that waits for a slot. In-memory state only exists for queued/running jobs on
//! this process (and for finished jobs whose webhooks are still being
//! delivered); everything else lives in the bucket (see `store.rs`).
//!
//! A job with a `callback_url` also gets a deliverer task (see `webhook.rs`).
//! It shares the job's live manifest with the runner, and every write of that
//! manifest goes through one lock, so the runner's and the deliverer's
//! snapshots reach the bucket in the order they were taken.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::process::Command;
use tokio::sync::{Notify, Semaphore, mpsc, watch};
use tracing::Instrument as _;

use crate::config::{Config, JobMode};
use crate::failure::{Cause, Code, Failure, Refusal};
use crate::fetch;
use crate::isolation::{self, JobUser};
use crate::job::{
    AbortEntry, AbortStatus, Callback, DeliveryStatus, DeliveryView, FileEntry, FileView, Input,
    JobState, JobView, Manifest, Output, ReadyReason, ReadyView, StatusView, now,
};
use crate::progress;
use crate::safefs;
use crate::store::{KeyRecord, S3Error, Store};
use crate::webhook::{self, Answer, Clock};
use crate::worker::{self, Worker};

const KILL_GRACE: Duration = Duration::from_secs(15);
/// The most of `$JOB_PROGRESS` / `$JOB_ERROR_FILE` / `$JOB_FAILURE` the
/// server reads (and of a worker reply's `failure`).
const SIDE_FILE_MAX: u64 = 16 * 1024;
const _: () = assert!(SIDE_FILE_MAX == 16 * 1024, "logs and the README say 16 KiB");
/// Why a server with a webhook key and no `JOB_USER` doesn't start.
const WEBHOOKS_NEED_A_JOB_USER: &str = "CALLBACK_KEY_FILE is set, but JOB_USER isn't: jobs \
     would run as the server's own user, so a job could read the key file and sign webhooks for \
     any tenant's jobs. Set JOB_USER=<uid>:<gid> to run jobs as another user (see README, \
     Security), or JOB_USER=server to run them as the server's user anyway";

/// A tenant's aborts of callers' uploads that may wait for its worker.
const ABORT_QUEUE: usize = 64;

/// An abort waiting to go out: the output's name, for the log, and its
/// `abort_url`. Nothing else of the output.
struct PendingAbort {
    name: String,
    url: String,
}

/// Webhook requests in flight at once on the shared slots, across all jobs.
/// Each tenant may hold at most its share of them (this divided by the
/// tenants in API_KEYS), and has one slot of its own besides, so however
/// many tenants' receivers are slow (or never answer), another tenant's
/// webhook never waits behind them.
const CALLBACK_CONCURRENCY: usize = 16;

#[derive(Debug)]
pub enum EngineError {
    NotFound,
    BadRequest(String),
    /// An `Idempotency-Key` reused for a different request.
    Conflict(String),
    /// A request refused for a reason programs can tell apart (its
    /// `failure`): the refusal, and its `error`.
    Refused(Refusal, String),
    Storage(S3Error),
}

impl From<S3Error> for EngineError {
    fn from(e: S3Error) -> Self {
        EngineError::Storage(e)
    }
}

struct Active {
    tenant: String,
    seq: u64,
    cell: Arc<JobCell>,
    cancel: watch::Sender<bool>,
    /// Process-group id of the running command (0 = not running).
    pgid: Arc<AtomicU32>,
    /// Being recorded as finished, not cancelled: a cancel from now on waits
    /// for that, then deletes the job as a finished one.
    finishing: bool,
}

/// A job's live manifest, shared by its runner and its webhook deliverer.
struct JobCell {
    tenant: String,
    manifest: watch::Sender<Manifest>,
    /// Held while a snapshot of `manifest` is taken and written to the store,
    /// so writes land in the order they were taken.
    persist: tokio::sync::Mutex<()>,
    /// Wakes the deliverer: the manifest changed, or the job was deleted.
    wake: Notify,
    /// Set (under `persist`) once the job's objects are being deleted:
    /// nothing may write its manifest again.
    deleted: AtomicBool,
    /// The outputs whose delivery began in this run, and those delivered: a
    /// job that ends without succeeding aborts the multipart uploads it
    /// began and didn't complete, and no others.
    began: Mutex<Vec<String>>,
    delivered: Mutex<Vec<String>>,
    /// While it runs: the job's progress, as last read from its
    /// `$JOB_PROGRESS` (see `watch_progress`), and when that changed.
    progress: watch::Sender<Option<progress::Tracked>>,
}

impl JobCell {
    fn new(m: Manifest) -> Arc<Self> {
        Arc::new(JobCell {
            tenant: m.tenant.clone(),
            manifest: watch::channel(m).0,
            persist: tokio::sync::Mutex::new(()),
            wake: Notify::new(),
            deleted: AtomicBool::new(false),
            began: Mutex::default(),
            delivered: Mutex::default(),
            progress: watch::channel(None).0,
        })
    }

    fn id(&self) -> String {
        self.manifest.borrow().id.clone()
    }

    /// Mutate the manifest (waking long-pollers and the deliverer) and
    /// persist it. `Ok(false)`: the job is being deleted; nothing was changed.
    async fn modify(&self, store: &Store, f: impl FnOnce(&mut Manifest)) -> Result<bool, S3Error> {
        let _write = self.persist.lock().await;
        if self.deleted.load(Ordering::SeqCst) {
            return Ok(false);
        }
        self.manifest.send_modify(f);
        self.wake.notify_one();
        // Serialized from the manifest borrowed, never a copy of it, once it
        // is this write's turn.
        let id = self.id();
        let serialize =
            || serde_json::to_vec(&*self.manifest.borrow()).expect("manifest serializes");
        store
            .put_manifest_with(&self.tenant, &id, serialize)
            .await
            .map(|()| true)
    }
}

pub struct Engine {
    pub cfg: Config,
    store: Store,
    slots: Arc<Semaphore>,
    active: Mutex<HashMap<String, Active>>,
    seq: AtomicU64,
    shutting_down: AtomicBool,
    /// Told to stop (a signal, or `shutdown`): not ready (`GET /readyz`).
    draining: AtomicBool,
    /// `GET /readyz`'s last check of the object store: when, and what it
    /// found (`None`: it took a write). Held while a check runs, so probes
    /// that come at once share one.
    store_ready: tokio::sync::Mutex<Option<(tokio::time::Instant, Option<ReadyReason>)>>,
    /// Fetches job inputs.
    http: reqwest::Client,
    /// Delivers outputs to callers' stores (no redirects).
    outputs_http: reqwest::Client,
    /// Serializes submits that carry an `Idempotency-Key`, so two racing
    /// submits with one key create one job.
    keyed_submits: tokio::sync::Mutex<()>,
    /// Each tenant's jobs being created (their manifests being written),
    /// which count as queued until they are. Locked after `active`.
    creating: Mutex<HashMap<String, usize>>,
    /// `JOB_MODE=worker` only.
    workers: Option<WorkerPool>,
    /// Jobs with a webhook deliverer running: in flight, or finished with
    /// deliveries pending. Locked after `active` when both are held.
    deliverers: Mutex<HashMap<String, Arc<JobCell>>>,
    /// Each tenant's aborts of callers' uploads, waiting for its one worker.
    aborts: Mutex<HashMap<String, mpsc::Sender<PendingAbort>>>,
    /// At most this many jobs only wait for their webhooks (finished or
    /// cancelled, deliveries pending): in all, and per tenant.
    pending_cap: (usize, usize),
    /// Sends webhooks (when `CALLBACK_KEY_FILE` is set).
    callbacks: Option<reqwest::Client>,
    callback_slots: Semaphore,
    /// Each tenant's own slot and its share of `callback_slots`.
    tenant_callback_slots: Mutex<HashMap<String, Arc<TenantSlots>>>,
    /// The size of each tenant's share of `callback_slots`.
    callback_share: usize,
    /// Schedules webhook retries.
    clock: Clock,
    /// `GET /metrics`' counters.
    metrics: crate::metrics::Metrics,
}

/// One tenant's webhook slots: one reserved for it alone, and the permits
/// for its share of the shared ones.
struct TenantSlots {
    reserved: Semaphore,
    share: Semaphore,
}

/// What wakes a long-poll (`GET /jobs/{id}?wait=…&wake=…`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Wake {
    /// A change of the job's state (the default).
    #[default]
    State,
    /// A change of its state or of its progress.
    Progress,
}

/// A `POST /jobs` body.
#[derive(Default)]
pub struct Submission {
    pub params: serde_json::Value,
    pub inputs: Vec<Input>,
    pub outputs: Vec<Output>,
    pub callback_url: Option<String>,
    pub callback_events: Option<Vec<JobState>>,
    /// The job's own timeout, at most `JOB_TIMEOUT_SECS`.
    pub timeout_secs: Option<u64>,
    /// The caller's labels, as given (`labels::parse` checks them).
    pub labels: Option<serde_json::Value>,
    /// The submit's W3C trace context, if a valid one (`trace.rs`).
    pub trace: Option<crate::trace::TraceContext>,
}

/// A submit that passed its checks: what its job is made of.
struct Accepted {
    params: serde_json::Value,
    inputs: Vec<Input>,
    outputs: Vec<Output>,
    callback: Option<Callback>,
    timeout_secs: Option<u64>,
    labels: crate::labels::Labels,
    trace: Option<crate::trace::TraceContext>,
}

/// What the deliverer does next.
enum Step {
    Attempt(usize, crate::job::Delivery),
    Wait,
    Done,
}

/// Where a job's files live on the scratch volume (as the job is told).
struct JobPaths<'a> {
    work_dir: &'a Path,
    params: PathBuf,
    input_dir: PathBuf,
    output_dir: PathBuf,
    progress: PathBuf,
    error_file: PathBuf,
    /// `$JOB_FAILURE` (one-shot jobs; a worker replies with its failure).
    failure: PathBuf,
    /// `job.log`, the job's stdout and stderr. The server keeps this handle
    /// and uploads the log from it, whatever the job does to the path.
    log: std::fs::File,
}

/// The idle persistent workers (`JOB_MODE=worker`). Jobs take one in FIFO
/// order and hand it back when done; a lost worker is replaced in the
/// background, so the pool always heads back to `MAX_CONCURRENT_JOBS`.
struct WorkerPool {
    idle_tx: mpsc::UnboundedSender<Worker>,
    idle_rx: tokio::sync::Mutex<mpsc::UnboundedReceiver<Worker>>,
    ready: Arc<AtomicUsize>,
    command: PathBuf,
    scratch: PathBuf,
    ready_timeout: Duration,
    user: Option<JobUser>,
}

impl WorkerPool {
    async fn take(&self) -> Worker {
        let worker = self
            .idle_rx
            .lock()
            .await
            .recv()
            .await
            .expect("the pool holds a sender");
        self.ready.fetch_sub(1, Ordering::SeqCst);
        worker
    }

    fn put(&self, worker: Worker) {
        self.ready.fetch_add(1, Ordering::SeqCst);
        let _ = self.idle_tx.send(worker);
    }

    /// Start a worker for `slot`, retrying with backoff until one is ready.
    fn spawn(&self, slot: usize, first_delay: Duration) {
        let (tx, ready) = (self.idle_tx.clone(), self.ready.clone());
        let (command, scratch, timeout, user) = (
            self.command.clone(),
            self.scratch.clone(),
            self.ready_timeout,
            self.user,
        );
        tokio::spawn(async move {
            let mut delay = first_delay;
            loop {
                tokio::time::sleep(delay).await;
                match Worker::start(&command, &scratch, slot, timeout, user).await {
                    Ok(worker) => {
                        ready.fetch_add(1, Ordering::SeqCst);
                        let _ = tx.send(worker);
                        return;
                    }
                    Err(e) => {
                        tracing::error!("{e}");
                        delay = (delay * 2).clamp(Duration::from_secs(1), Duration::from_secs(60));
                    }
                }
            }
        });
    }

    /// Kill every idle worker (shutdown).
    async fn kill_idle(&self) {
        let mut rx = self.idle_rx.lock().await;
        while let Ok(mut worker) = rx.try_recv() {
            worker.kill().await;
        }
    }
}

/// A tenant's room for a job being created (`Engine::room_in_the_queue`),
/// given back when dropped.
struct Reserved<'a> {
    creating: &'a Mutex<HashMap<String, usize>>,
    tenant: String,
}

impl Drop for Reserved<'_> {
    fn drop(&mut self) {
        let mut creating = self.creating.lock().unwrap();
        if let Some(n) = creating.get_mut(&self.tenant) {
            *n -= 1;
            if *n == 0 {
                creating.remove(&self.tenant);
            }
        }
    }
}

/// What `submit` did.
pub struct Submitted {
    pub view: JobView,
    /// An earlier job with the same `Idempotency-Key` was returned.
    pub replayed: bool,
}

enum Outcome {
    Succeeded(Vec<FileEntry>),
    Failed(Failed),
    Cancelled,
    /// Killed by our own shutdown: leave the manifest alone so it is re-queued.
    Interrupted,
}

/// How a job failed: its `error`, and its `failure`.
enum Failed {
    /// jobcell ended it (a timeout, an input, an upload, ...): its code
    /// stands, set where the failure happened.
    Jobcell(Cause),
    /// It failed on its own (a non-zero exit, `ok: false` from a worker):
    /// its `error` as ever, and the failure it gave (`$JOB_FAILURE`, or its
    /// worker's reply), if a valid one.
    Job {
        error: String,
        failure: Option<Box<Failure>>,
    },
}

impl From<Cause> for Outcome {
    fn from(cause: Cause) -> Self {
        Outcome::Failed(Failed::Jobcell(cause))
    }
}

impl Failed {
    /// The job's `error` (worded as ever) and its `failure`.
    fn into_parts(self) -> (String, Option<Failure>) {
        match self {
            Failed::Jobcell(cause) => {
                let failure = cause.failure();
                (cause.message, Some(failure))
            }
            Failed::Job { error, failure } => (error, failure.map(|f| *f)),
        }
    }
}

pub enum CancelResult {
    /// Job was queued/running; it will be stopped and its data deleted.
    Cancelling,
    /// Job had already finished; its results were deleted.
    Deleted,
}

impl Engine {
    pub async fn start(cfg: Config) -> Result<Arc<Self>, String> {
        Self::start_with(cfg, Clock::System).await
    }

    /// [`Engine::start`] with the clock webhook retries are scheduled by.
    pub async fn start_with(cfg: Config, clock: Clock) -> Result<Arc<Self>, String> {
        // Before any job runs: jobs must not read this process's memory
        // or environment.
        isolation::protect_server()?;
        if let Some(user) = cfg.job_user {
            user.check()?;
        } else if cfg.webhooks.is_some() {
            // A job of the server's own user can read the key file (its path
            // is no secret) and then sign webhooks for any tenant's jobs: that
            // takes the operator's explicit choice.
            if !cfg.jobs_as_server {
                return Err(WEBHOOKS_NEED_A_JOB_USER.into());
            }
            tracing::warn!(
                "webhooks are on and jobs run as the server's own user (JOB_USER=server): a job \
                 can read CALLBACK_KEY_FILE and sign for any job; see README, Security"
            );
        }
        let store = Store::new(&cfg)?;

        // RustFS may still be starting; retry the first contact for a bit.
        let mut tries = 0;
        while let Err(e) = store.ensure_bucket().await {
            tries += 1;
            if tries >= 30 {
                return Err(format!("cannot reach object store: {e}"));
            }
            tracing::warn!("object store not ready ({e}), retrying");
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
        // Before any job runs, so every incomplete upload of this instance
        // is a previous process's: a job re-run after a restart starts its
        // uploads over.
        match store.abort_stale_uploads().await {
            Ok(0) => {}
            Ok(n) => tracing::info!("aborted {n} incomplete upload(s) of a previous run"),
            Err(e) => tracing::warn!("aborting incomplete uploads: {e} (the janitor retries)"),
        }

        if let Some(user) = cfg.job_user {
            isolation::prepare_scratch(&cfg.scratch_dir, user)?;
            tracing::info!("jobs run as uid {}, gid {}", user.uid, user.gid);
        } else if cfg.jobs_as_server {
            tracing::info!("jobs run as the server's own user (JOB_USER=server)");
        }
        // Anything left in scratch belongs to a previous process; it is unrecoverable.
        if let Err(e) = clear_dir(&cfg.scratch_dir, cfg.job_user).await {
            return Err(format!("scratch dir {}: {e}", cfg.scratch_dir.display()));
        }

        let workers = (cfg.job_mode == JobMode::Worker).then(|| {
            let (idle_tx, idle_rx) = mpsc::unbounded_channel();
            WorkerPool {
                idle_tx,
                idle_rx: tokio::sync::Mutex::new(idle_rx),
                ready: Arc::new(AtomicUsize::new(0)),
                command: cfg.job_command.clone(),
                scratch: cfg.scratch_dir.clone(),
                ready_timeout: cfg.worker_ready_timeout,
                user: cfg.job_user,
            }
        });
        if let Some(pool) = &workers {
            tracing::info!(
                "worker mode: starting {} worker(s)",
                cfg.max_concurrent_jobs
            );
            for slot in 0..cfg.max_concurrent_jobs {
                pool.spawn(slot, Duration::ZERO);
            }
        }
        let callbacks = cfg
            .webhooks
            .as_ref()
            .map(|w| webhook::client(&w.targets, w.timeout));
        // Fair shares are of the tenants API_KEYS names.
        let tenants = cfg
            .api_keys
            .values()
            .collect::<std::collections::HashSet<_>>()
            .len()
            .max(1);
        let pending_cap = {
            let wh = cfg.webhooks.as_ref();
            let all = wh
                .and_then(|w| w.max_pending)
                .unwrap_or(cfg.max_queued_jobs + cfg.max_concurrent_jobs)
                .max(1);
            // A tenant's fair share: no group of tenants smaller than all of
            // them can take all the room.
            let per_tenant = wh
                .and_then(|w| w.max_pending_per_tenant)
                .unwrap_or(all / tenants)
                .clamp(1, all);
            (all, per_tenant)
        };
        let callback_share = (CALLBACK_CONCURRENCY / tenants).max(1);
        let engine = Arc::new(Engine {
            workers,
            http: fetch::client(cfg.input_allow_private),
            outputs_http: fetch::output_client(cfg.input_allow_private),
            keyed_submits: tokio::sync::Mutex::new(()),
            creating: Mutex::default(),
            slots: Arc::new(Semaphore::new(cfg.max_concurrent_jobs)),
            cfg,
            store,
            active: Mutex::new(HashMap::new()),
            seq: AtomicU64::new(0),
            shutting_down: AtomicBool::new(false),
            draining: AtomicBool::new(false),
            store_ready: tokio::sync::Mutex::new(None),
            deliverers: Mutex::new(HashMap::new()),
            aborts: Mutex::new(HashMap::new()),
            pending_cap,
            callbacks,
            callback_slots: Semaphore::new(CALLBACK_CONCURRENCY),
            tenant_callback_slots: Mutex::new(HashMap::new()),
            callback_share,
            clock,
            metrics: crate::metrics::Metrics::default(),
        });
        engine
            .recover()
            .await
            .map_err(|e| format!("recovery: {e}"))?;
        tokio::spawn(engine.clone().janitor());
        Ok(engine)
    }

    // ---------------------------------------------------------------- API

    /// Accept a job. With an `Idempotency-Key`, a job already submitted under
    /// the same key is returned instead, unless it failed, was cancelled or
    /// expired (then the key starts a new job). Reusing a key for different
    /// params, input names or webhook states is a conflict.
    ///
    /// With a `callback_url`, the response carries the job's webhook secret
    /// (also on an idempotent replay: it is the same submit).
    pub async fn submit(
        self: &Arc<Self>,
        tenant: &str,
        sub: Submission,
        idempotency_key: Option<String>,
    ) -> Result<Submitted, EngineError> {
        let Submission {
            params,
            inputs,
            outputs,
            callback_url,
            callback_events,
            timeout_secs,
            labels,
            trace,
        } = sub;
        let labels =
            crate::labels::parse(labels).map_err(|e| EngineError::Refused(Refusal::Labels, e))?;
        let callback = self.callback(callback_url, callback_events)?;
        if let Some(secs) = timeout_secs {
            let cap = self.cfg.job_timeout.as_secs();
            if secs == 0 || secs > cap {
                return Err(EngineError::Refused(
                    Refusal::TimeoutSecs,
                    format!("timeout_secs must be 1 to {cap} (JOB_TIMEOUT_SECS), got {secs}"),
                ));
            }
        }
        let size = serde_json::to_vec(&params)
            .map(|v| v.len())
            .unwrap_or(usize::MAX);
        if size > self.cfg.max_params_bytes {
            return Err(EngineError::BadRequest(format!(
                "params too large ({size} > {} bytes)",
                self.cfg.max_params_bytes
            )));
        }
        if inputs.len() > self.cfg.max_inputs {
            return Err(EngineError::BadRequest(format!(
                "too many inputs ({} > {})",
                inputs.len(),
                self.cfg.max_inputs
            )));
        }
        if outputs.len() > self.cfg.max_inputs {
            return Err(EngineError::BadRequest(format!(
                "too many outputs ({} > {})",
                outputs.len(),
                self.cfg.max_inputs
            )));
        }
        let mut names = std::collections::HashSet::new();
        for input in &inputs {
            fetch::validate(&input.name, &input.url, self.cfg.input_allow_private)
                .map_err(|e| EngineError::BadRequest(format!("input {e}")))?;
            if !names.insert(input.name.as_str()) {
                return Err(EngineError::BadRequest(format!(
                    "duplicate input name {:?}",
                    input.name
                )));
            }
        }
        let (mut names, mut part_urls) = (std::collections::HashSet::new(), 0);
        for output in &outputs {
            part_urls += fetch::validate_output(output, self.cfg.input_allow_private)
                .map_err(|e| EngineError::BadRequest(format!("output {e}")))?;
            if !names.insert(output.name.as_str()) {
                return Err(EngineError::BadRequest(format!(
                    "duplicate output name {:?}",
                    output.name
                )));
            }
        }
        if part_urls > self.cfg.max_output_parts {
            return Err(EngineError::BadRequest(format!(
                "too many part URLs ({part_urls} > {}): a job's outputs may have \
                 MAX_OUTPUT_PARTS in all",
                self.cfg.max_output_parts
            )));
        }

        let job = Accepted {
            params,
            inputs,
            outputs,
            callback,
            timeout_secs,
            labels,
            trace,
        };
        let Some(key) = idempotency_key else {
            let view = self.create(tenant, job, None).await?;
            return Ok(Submitted {
                view: self.with_secret(view),
                replayed: false,
            });
        };
        if key.is_empty() || key.len() > 255 || key.chars().any(char::is_control) {
            return Err(EngineError::BadRequest(
                "Idempotency-Key must be 1-255 printable characters".into(),
            ));
        }
        let key_hash = sha256_hex(key.as_bytes());
        // Presigned URLs change on every resubmit, so only the names count
        // (and, for a webhook, the states it asked for). What a submit gives
        // beyond those counts only when given, so a key recorded before it
        // existed still replays the same submit.
        let fingerprint = {
            let ins: Vec<&str> = job.inputs.iter().map(|i| i.name.as_str()).collect();
            let outs: Vec<&str> = job.outputs.iter().map(|o| o.name.as_str()).collect();
            let mut canonical =
                serde_json::json!({ "params": job.params, "inputs": ins, "outputs": outs });
            if let Some(cb) = &job.callback {
                canonical["callback_events"] = serde_json::json!(cb.events);
            }
            if let Some(secs) = job.timeout_secs {
                canonical["timeout_secs"] = secs.into();
            }
            if !job.labels.is_empty() {
                canonical["labels"] = serde_json::json!(job.labels);
            }
            sha256_hex(&serde_json::to_vec(&canonical).expect("json serializes"))
        };

        let _guard = self.keyed_submits.lock().await;
        if let Some(record) = self
            .store
            .get_key_record(tenant, &key_hash)
            .await?
            .filter(|r| crate::job::is_id(&self.cfg.instance, &r.job_id))
        {
            match self.get(tenant, &record.job_id, Duration::ZERO).await {
                Ok(view) if !matches!(view.state, JobState::Failed | JobState::Cancelled) => {
                    if record.fingerprint != fingerprint {
                        return Err(EngineError::Conflict(
                            "Idempotency-Key was already used for a different request".into(),
                        ));
                    }
                    return Ok(Submitted {
                        view: self.with_secret(view),
                        replayed: true,
                    });
                }
                Ok(_) | Err(EngineError::NotFound) => {} // failed or gone: start over
                Err(e) => return Err(e),
            }
        }
        let view = self.create(tenant, job, Some(key_hash.clone())).await?;
        let record = KeyRecord {
            job_id: view.id.clone(),
            fingerprint,
        };
        self.store
            .put_key_record(tenant, &key_hash, &record)
            .await?;
        Ok(Submitted {
            view: self.with_secret(view),
            replayed: false,
        })
    }

    /// Check a submit's webhook fields. Webhooks need a signing key
    /// (`CALLBACK_KEY_FILE`); the states default to the terminal ones.
    fn callback(
        &self,
        url: Option<String>,
        events: Option<Vec<JobState>>,
    ) -> Result<Option<Callback>, EngineError> {
        let bad = |msg: &str| EngineError::BadRequest(msg.to_string());
        let Some(url) = url else {
            return match events {
                None => Ok(None),
                Some(_) => Err(bad("callback_events needs a callback_url")),
            };
        };
        let Some(wh) = &self.cfg.webhooks else {
            return Err(bad(
                "webhooks are disabled on this server: callback_url needs a signing key \
                 (CALLBACK_KEY_FILE)",
            ));
        };
        wh.targets
            .check_url(&url)
            .map_err(EngineError::BadRequest)?;
        let mut events = events
            .unwrap_or_else(|| vec![JobState::Succeeded, JobState::Failed, JobState::Cancelled]);
        if events.is_empty() {
            return Err(bad("callback_events must name at least one state"));
        }
        events.sort();
        events.dedup();
        Ok(Some(Callback {
            url,
            events,
            deliveries: vec![],
            stopped: false,
            key_id: Some(wh.key.id().to_string()),
        }))
    }

    /// A job with a webhook: add its signing secret, derived from the key it
    /// was submitted under (so a replay after a key rotation returns the same
    /// secret, as long as that key is still CALLBACK_KEY_FILE_PREVIOUS).
    fn with_secret(&self, mut view: JobView) -> JobView {
        if let (Some(_), Some(wh)) = (&view.callback_events, &self.cfg.webhooks) {
            view.callback_secret = wh
                .key_for(view.callback_key_id.as_deref())
                .map(|k| k.job_secret(&view.id).encoded());
        }
        view
    }

    async fn create(
        self: &Arc<Self>,
        tenant: &str,
        job: Accepted,
        idempotency_key: Option<String>,
    ) -> Result<JobView, EngineError> {
        let Accepted {
            params,
            inputs,
            outputs,
            callback,
            timeout_secs,
            labels,
            trace,
        } = job;
        let reserved = self.room_in_the_queue(tenant).inspect_err(|e| {
            if let EngineError::Refused(refusal, _) = e {
                self.metrics.record_refused(*refusal);
            }
        })?;
        if callback.is_some() && !self.room_for_a_webhook(tenant) {
            self.metrics.record_refused(Refusal::WebhooksPending);
            return Err(EngineError::Refused(
                Refusal::WebhooksPending,
                "too many jobs wait for their webhooks to be delivered, retry later".into(),
            ));
        }
        // `{instance}.{uuid}`: any job id says which instance owns it. A
        // UUIDv7 holds its creation time, so the ids sort in the order jobs
        // were created (see `listing.rs`); `created_at` is that time, to
        // the second.
        let uuid = uuid::Uuid::now_v7();
        let mut m = Manifest {
            id: format!("{}.{uuid}", self.cfg.instance),
            tenant: tenant.to_string(),
            state: JobState::Queued,
            params,
            inputs,
            outputs,
            delivered: vec![],
            idempotency_key,
            attempts: 0,
            created_at: crate::listing::uuid_secs(uuid).unwrap_or_else(now),
            started_at: None,
            finished_at: None,
            expires_at: None,
            error: None,
            failure: None,
            files: vec![],
            has_log: false,
            callback,
            aborts: vec![],
            timeout_secs,
            labels,
            trace,
        };
        let created_at = m.created_at;
        webhook::note(&mut m, JobState::Queued, created_at);
        // Persist before acknowledging, so an accepted job survives a restart.
        self.store.put_manifest(&m).await?;
        let id = m.id.clone();
        self.enqueue(m);
        // Queued now, it counts as itself.
        drop(reserved);
        self.metrics.record_submitted();
        self.get(tenant, &id, Duration::ZERO).await
    }

    /// Room for one more job in the queue: fewer than `MAX_QUEUED_JOBS`
    /// beyond the running ones, and with `MAX_QUEUED_JOBS_PER_TENANT`,
    /// fewer of the tenant's own jobs waiting for a slot than that. The
    /// room is reserved until the job is queued (the guard returned): the
    /// jobs being created count as queued, so submits made at once can't
    /// all take the last of it.
    fn room_in_the_queue(&self, tenant: &str) -> Result<Reserved<'_>, EngineError> {
        let active = self.active.lock().unwrap();
        let mut creating = self.creating.lock().unwrap();
        let all_creating: usize = creating.values().sum();
        if active.len() + all_creating >= self.cfg.max_queued_jobs + self.cfg.max_concurrent_jobs {
            return Err(EngineError::Refused(
                Refusal::QueueFull,
                "queue full, retry later".into(),
            ));
        }
        if let Some(cap) = self.cfg.max_queued_jobs_per_tenant {
            let queued = active
                .values()
                .filter(|a| {
                    a.tenant == tenant && a.cell.manifest.borrow().state == JobState::Queued
                })
                .count();
            let reserved = creating.get(tenant).copied().unwrap_or(0);
            if queued + reserved >= cap {
                return Err(EngineError::Refused(
                    Refusal::TenantQueueFull,
                    format!(
                        "this tenant has {cap} jobs queued already \
                         (MAX_QUEUED_JOBS_PER_TENANT), retry later"
                    ),
                ));
            }
        }
        *creating.entry(tenant.to_string()).or_default() += 1;
        Ok(Reserved {
            creating: &self.creating,
            tenant: tenant.to_string(),
        })
    }

    /// Whether a new job with a webhook may be accepted. Jobs that only wait
    /// for their webhooks (finished or cancelled, deliveries pending) count
    /// against `pending_cap`, in all and per tenant, so a receiver that never
    /// answers can't make them pile up in memory and in the bucket: past it,
    /// at most the jobs already queued or running can still join them. Jobs
    /// without a webhook are never refused for this.
    fn room_for_a_webhook(&self, tenant: &str) -> bool {
        let active = self.active.lock().unwrap();
        let deliverers = self.deliverers.lock().unwrap();
        let (mut all, mut mine) = (0, 0);
        for (id, cell) in deliverers.iter() {
            if !active.contains_key(id) {
                all += 1;
                mine += usize::from(cell.tenant == tenant);
            }
        }
        all < self.pending_cap.0 && mine < self.pending_cap.1
    }

    /// `GET /metrics`: the counters, and the queue and slots as they are.
    pub fn metrics_text(&self) -> String {
        let s = self.status();
        self.metrics.render(&crate::metrics::Gauges {
            queued: s.queued,
            running: s.running,
            slots: s.slots,
            max_queued: s.max_queued,
            idle_workers: s.idle_workers,
        })
    }

    /// Capacity, for clients choosing between instances.
    pub fn status(&self) -> StatusView {
        let active = self.active.lock().unwrap();
        let running = active
            .values()
            .filter(|a| a.cell.manifest.borrow().state != JobState::Queued)
            .count();
        StatusView {
            instance: self.cfg.instance.clone(),
            slots: self.cfg.max_concurrent_jobs,
            running,
            queued: active.len() - running,
            max_queued: self.cfg.max_queued_jobs,
            idle_workers: self
                .workers
                .as_ref()
                .map(|p| p.ready.load(Ordering::SeqCst)),
        }
    }

    /// Delete a finished job's objects and its idempotency-key mapping.
    async fn delete_job(&self, m: &Manifest) -> Result<(), S3Error> {
        self.store
            .delete_prefix(&self.store.job_prefix(&m.tenant, &m.id))
            .await?;
        if let Some(key) = &m.idempotency_key {
            self.store.drop_key_record(&m.tenant, key, &m.id).await?;
        }
        Ok(())
    }

    /// Look up a job; if it is still in flight and `wait` > 0, long-poll until
    /// its state changes or `wait` elapses.
    pub async fn get(
        &self,
        tenant: &str,
        id: &str,
        wait: Duration,
    ) -> Result<JobView, EngineError> {
        self.get_waking(tenant, id, wait, Wake::State).await
    }

    /// [`Engine::get`], whose long-poll also ends when the job's progress
    /// changes, with [`Wake::Progress`].
    pub async fn get_waking(
        &self,
        tenant: &str,
        id: &str,
        wait: Duration,
        wake: Wake,
    ) -> Result<JobView, EngineError> {
        if let Some(cell) = self.live_cell(tenant, id) {
            let mut rx = cell.manifest.subscribe();
            let state = rx.borrow().state;
            if !wait.is_zero() && !state.is_terminal() {
                // From now: a change before this is the view's already.
                let mut progress = cell.progress.subscribe();
                // The state, not just the manifest: webhook deliveries rewrite it too.
                let state_changed = async {
                    let _ = rx.wait_for(|m| m.state != state).await;
                };
                let woken = async {
                    match wake {
                        Wake::State => state_changed.await,
                        Wake::Progress => tokio::select! {
                            () = state_changed => {}
                            _ = progress.changed() => {}
                        },
                    }
                };
                let _ = tokio::time::timeout(wait, woken).await;
            }
            let view = {
                let m = rx.borrow();
                // A cancelled job is gone, even while its webhooks are still
                // being delivered.
                if m.state == JobState::Cancelled || m.is_expired(now()) {
                    return Err(EngineError::NotFound);
                }
                self.view_of(&m, true)
            };
            return Ok(self.completed(view).await);
        }
        let m = self
            .store
            .get_manifest(tenant, id)
            .await?
            .ok_or(EngineError::NotFound)?;
        if m.is_expired(now()) || m.state == JobState::Cancelled {
            // Lazy expiry: never serve expired results even if the janitor hasn't run.
            if self.deliverers.lock().unwrap().contains_key(id) {
                return Err(EngineError::NotFound);
            }
            let (store, prefix) = (self.store.clone(), self.store.job_prefix(tenant, id));
            let key = m
                .idempotency_key
                .clone()
                .map(|k| (m.tenant.clone(), k, m.id.clone()));
            tokio::spawn(async move {
                let _ = store.delete_prefix(&prefix).await;
                if let Some((tenant, key, id)) = key {
                    let _ = store.drop_key_record(&tenant, &key, &id).await;
                }
            });
            return Err(EngineError::NotFound);
        }
        Ok(self.completed(self.view_of(&m, true)).await)
    }

    /// The tenant's unexpired jobs that match `q`, newest first (by id:
    /// see `listing.rs`), all of them or a page. Only the jobs that may be
    /// on the page are read (`Query::may_list`, from their ids alone), and
    /// only until it is full; a live job is viewed from memory, borrowed,
    /// so its manifest in the bucket (all of its URLs) is never read for a
    /// listing.
    pub async fn list_jobs(
        &self,
        tenant: &str,
        q: &crate::listing::Query,
    ) -> Result<crate::listing::Listing, EngineError> {
        use crate::listing::{Listing, encode, uuid_of};
        let now = now();
        let mut ids: Vec<(uuid::Uuid, String)> = Vec::new();
        for obj in self
            .store
            .list(&format!("{}{tenant}/", self.store.jobs_root()))
            .await?
        {
            let Some((owner, id)) = self.store.manifest_key_parts(&obj.key) else {
                continue;
            };
            if owner != tenant {
                continue;
            }
            if let Some(uuid) = uuid_of(id).filter(|u| q.may_list(*u)) {
                ids.push((uuid, id.to_string()));
            }
        }
        ids.sort_unstable_by_key(|(uuid, _)| std::cmp::Reverse(*uuid));
        let mut out = Vec::new();
        let mut rest = ids.into_iter();
        let mut last = None;
        for (uuid, id) in rest.by_ref() {
            let shown = |m: &Manifest| {
                (!m.is_expired(now) && m.state != JobState::Cancelled)
                    .then(|| self.view_of(m, false))
            };
            let live = self.subscribe(tenant, &id).map(|rx| shown(&rx.borrow()));
            let view = match live {
                Some(view) => view,
                None => match self.store.get_manifest(tenant, &id).await? {
                    Some(m) => shown(&m),
                    None => continue,
                },
            };
            if let Some(view) = view.filter(|v| q.matches(v)) {
                out.push(self.completed(view).await);
                last = Some(uuid);
                if q.limit.is_some_and(|limit| out.len() >= limit) {
                    break;
                }
            }
        }
        let Some(_) = q.limit else {
            return Ok(Listing::All(out));
        };
        // Full, with jobs left that may match: the next page starts after
        // the last job of this one.
        let more = rest.next().is_some();
        Ok(Listing::Page(crate::job::JobPage {
            jobs: out,
            next_cursor: last.filter(|_| more).map(encode),
        }))
    }

    pub async fn cancel(&self, tenant: &str, id: &str) -> Result<CancelResult, EngineError> {
        let finishing = {
            let active = self.active.lock().unwrap();
            match active.get(id).filter(|a| a.tenant == tenant) {
                // `finish` reads the flag under this lock: the job ends cancelled.
                Some(a) if !a.finishing => {
                    a.cancel.send_replace(true);
                    return Ok(CancelResult::Cancelling);
                }
                Some(a) => Some(a.cell.manifest.subscribe()),
                None => None,
            }
        };
        // Already being recorded as finished: once it is, it is deleted as a
        // finished job, below.
        if let Some(mut rx) = finishing {
            let _ = rx.wait_for(|m| m.state.is_terminal()).await;
        }
        let Some(m) = self.store.get_manifest(tenant, id).await? else {
            return Err(EngineError::NotFound);
        };
        if m.state == JobState::Cancelled {
            // Already cancelled; only its webhooks are left.
            return Err(EngineError::NotFound);
        }
        // Stop the job's deliverer first, so nothing writes the manifest
        // again once it is deleted.
        let cell = self.deliverers.lock().unwrap().get(id).cloned();
        if let Some(cell) = cell.filter(|c| c.tenant == tenant) {
            let _write = cell.persist.lock().await;
            cell.deleted.store(true, Ordering::SeqCst);
            cell.wake.notify_one();
            self.delete_job(&m).await?;
        } else {
            self.delete_job(&m).await?;
        }
        Ok(CancelResult::Deleted)
    }

    /// Called on SIGTERM/SIGINT. Kills running job processes but leaves their
    /// manifests as `running`, so the next start re-queues them.
    pub async fn shutdown(&self) {
        self.drain();
        self.shutting_down.store(true, Ordering::SeqCst);
        if let Some(pool) = &self.workers {
            pool.kill_idle().await;
        }
        let pgids: Vec<u32> = {
            let active = self.active.lock().unwrap();
            active
                .values()
                .map(|a| a.pgid.load(Ordering::SeqCst))
                .filter(|p| *p != 0)
                .collect()
        };
        if pgids.is_empty() {
            return;
        }
        tracing::info!(
            "shutdown: stopping {} running job(s); they will be re-queued on restart",
            pgids.len()
        );
        for &p in &pgids {
            signal_job(p, libc::SIGTERM);
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
        for &p in &pgids {
            signal_job(p, libc::SIGKILL);
        }
    }

    /// The server was told to stop: from now on it isn't ready.
    pub fn drain(&self) {
        if !self.draining.swap(true, Ordering::SeqCst) {
            tracing::info!("draining: GET /readyz answers 503 from now on");
        }
    }

    /// Whether this instance can take jobs and finish them now: it isn't
    /// draining, its scratch dir is a directory it can write, and its
    /// object store takes a write (checked at most once per
    /// `ready_cache`, its answer shared meanwhile; within 5 s).
    pub async fn ready(&self) -> ReadyView {
        let reason = if self.draining.load(Ordering::SeqCst) {
            Some(ReadyReason::Draining)
        } else if let Some(reason) = self.scratch_ready().await {
            Some(reason)
        } else {
            self.store_ready().await
        };
        ReadyView {
            ready: reason.is_none(),
            reason,
        }
    }

    async fn scratch_ready(&self) -> Option<ReadyReason> {
        let dir = self.cfg.scratch_dir.clone();
        let checked = safefs::blocking(move || {
            use std::os::unix::ffi::OsStrExt as _;
            if !std::fs::metadata(&dir)?.is_dir() {
                return Ok(Some(ReadyReason::ScratchMissing));
            }
            let path = std::ffi::CString::new(dir.as_os_str().as_bytes())
                .map_err(std::io::Error::other)?;
            // SAFETY: a valid C string that outlives the call.
            let writable = unsafe { libc::access(path.as_ptr(), libc::W_OK | libc::X_OK) } == 0;
            Ok((!writable).then_some(ReadyReason::ScratchNotWritable))
        })
        .await;
        checked.unwrap_or(Some(ReadyReason::ScratchMissing))
    }

    async fn store_ready(&self) -> Option<ReadyReason> {
        let mut last = self.store_ready.lock().await;
        if let Some((at, reason)) = *last
            && at.elapsed() < self.cfg.ready_cache
        {
            return reason;
        }
        let reason = match tokio::time::timeout(Duration::from_secs(5), self.store.probe()).await {
            Ok(Ok(())) => None,
            Ok(Err(e)) => {
                tracing::warn!("readiness: the object store didn't take a write: {e}");
                Some(if e.is_transient() {
                    ReadyReason::StoreUnreachable
                } else {
                    ReadyReason::StoreRefused
                })
            }
            Err(_) => {
                tracing::warn!("readiness: the object store didn't answer within 5 s");
                Some(ReadyReason::StoreUnreachable)
            }
        };
        *last = Some((tokio::time::Instant::now(), reason));
        reason
    }

    // ---------------------------------------------------------- internals

    /// The job's live manifest: running here, or delivering webhooks.
    fn subscribe(&self, tenant: &str, id: &str) -> Option<watch::Receiver<Manifest>> {
        self.live_cell(tenant, id).map(|c| c.manifest.subscribe())
    }

    /// The job's live cell: running here, or delivering webhooks.
    fn live_cell(&self, tenant: &str, id: &str) -> Option<Arc<JobCell>> {
        let running = self.active.lock().unwrap().get(id).map(|a| a.cell.clone());
        let cell = running.or_else(|| self.deliverers.lock().unwrap().get(id).cloned());
        cell.filter(|c| c.tenant == tenant)
    }

    fn queue_position(&self, id: &str) -> Option<usize> {
        let active = self.active.lock().unwrap();
        let me = active.get(id)?;
        let ahead = active
            .values()
            .filter(|a| a.seq < me.seq && a.cell.manifest.borrow().state == JobState::Queued)
            .count();
        Some(ahead + 1)
    }

    /// The job's view, from its manifest borrowed: a view copies only what
    /// it shows, never the inputs' or outputs' URLs. It reads no other
    /// manifest (a second borrow of a watch's lock can deadlock against a
    /// waiting writer): [`Engine::completed`] adds the queue position and
    /// the progress once the borrow is over.
    fn view_of(&self, m: &Manifest, with_urls: bool) -> JobView {
        let mut v = JobView {
            id: m.id.clone(),
            state: m.state,
            created_at: m.created_at,
            started_at: m.started_at,
            finished_at: m.finished_at,
            expires_at: m.expires_at,
            queue_position: None,
            progress: None,
            progress_updated_at: None,
            timeout_secs: m.timeout_secs,
            labels: m.labels.clone(),
            error: m.error.clone(),
            failure: m.failure.clone(),
            files: vec![],
            delivered: if m.state == JobState::Succeeded {
                m.delivered.clone()
            } else {
                vec![]
            },
            aborts: if m.state == JobState::Failed {
                m.aborts.clone()
            } else {
                vec![]
            },
            log_url: None,
            urls_expire_at: None,
            callback_secret: None,
            callback_events: m.callback.as_ref().map(|cb| cb.events.clone()),
            callback_key_id: m.callback.as_ref().and_then(|cb| cb.key_id.clone()),
            deliveries: m
                .callback
                .iter()
                .flat_map(|cb| &cb.deliveries)
                .map(|d| DeliveryView {
                    id: webhook::delivery_id(&m.id, d.event),
                    event: d.event,
                    status: d.status,
                    attempts: d.attempts,
                    next_attempt_at: d
                        .next_attempt_at
                        .filter(|_| d.status == DeliveryStatus::Pending),
                    last_error: d.last_error.clone(),
                })
                .collect(),
        };
        if !with_urls || !m.state.is_terminal() {
            return v;
        }
        let now = now();
        // Never hand out a URL that outlives the retention window.
        let ttl = self
            .cfg
            .presign_ttl
            .as_secs()
            .min(m.expires_at.map_or(u64::MAX, |e| e.saturating_sub(now))) as u32;
        if m.state == JobState::Succeeded {
            for f in &m.files {
                let url = self
                    .store
                    .presign_get(&self.store.file_key(&m.tenant, &m.id, &f.name), ttl);
                v.files.push(FileView {
                    name: f.name.clone(),
                    size: f.size,
                    url,
                });
            }
        }
        if m.has_log {
            v.log_url = Some(
                self.store
                    .presign_get(&self.store.log_key(&m.tenant, &m.id), ttl),
            );
        }
        if !v.files.is_empty() || v.log_url.is_some() {
            v.urls_expire_at = Some(now + ttl as u64);
        }
        v
    }

    /// A view with what [`Engine::view_of`] leaves out, with no manifest
    /// borrowed: a queued job's place in the queue, a running job's
    /// progress (as `watch_progress` last read it) and when it changed.
    async fn completed(&self, mut v: JobView) -> JobView {
        if v.state == JobState::Queued {
            v.queue_position = self.queue_position(&v.id);
        }
        if v.state == JobState::Running {
            let cell = self
                .active
                .lock()
                .unwrap()
                .get(&v.id)
                .map(|a| a.cell.clone());
            if let Some(tracked) = cell.and_then(|c| c.progress.borrow().clone()) {
                v.progress = Some(tracked.value);
                v.progress_updated_at = Some(tracked.updated_at);
            }
        }
        v
    }

    /// Read the job's `$JOB_PROGRESS` every [`progress::POLL`] until `stop`
    /// (its sender dropped), as a side file is read (a regular file of at
    /// most `SIDE_FILE_MAX`, never through a link), and keep what it holds
    /// ([`progress::read`]) in the job's cell, with when that changed: a
    /// file rewritten with the same progress is no change.
    async fn watch_progress(
        self: Arc<Self>,
        id: String,
        cell: Arc<JobCell>,
        mut stop: tokio::sync::oneshot::Receiver<()>,
    ) {
        let mut last: Option<Vec<u8>> = None;
        loop {
            let bytes = self.side_bytes(&id, "progress.json").await.ok().flatten();
            if bytes != last {
                let value = bytes.as_deref().and_then(progress::read);
                last = bytes;
                cell.progress.send_if_modified(|tracked| {
                    if tracked.as_ref().map(|t| &t.value) == value.as_ref() {
                        return false;
                    }
                    *tracked = value.map(|value| progress::Tracked {
                        value,
                        updated_at: now(),
                    });
                    true
                });
            }
            tokio::select! {
                () = tokio::time::sleep(progress::POLL) => {}
                _ = &mut stop => return,
            }
        }
    }

    fn enqueue(self: &Arc<Self>, m: Manifest) {
        let id = m.id.clone();
        let m_tenant = m.tenant.clone();
        let with_callback = m.callback.is_some();
        let trace_id = m.trace.as_ref().map(|t| t.trace_id().to_string());
        let cell = JobCell::new(m);
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let active = Active {
            tenant: m_tenant.clone(),
            seq: self.seq.fetch_add(1, Ordering::Relaxed),
            cell: cell.clone(),
            cancel: cancel_tx,
            pgid: Arc::new(AtomicU32::new(0)),
            finishing: false,
        };
        self.active.lock().unwrap().insert(id.clone(), active);
        if with_callback {
            self.spawn_deliverer(cell);
        }
        // Everything a job logs carries its id and tenant, and its trace id
        // if it has a trace context.
        let trace_id = trace_id.as_deref().map(tracing::field::display);
        let span = tracing::info_span!("job", id = %id, tenant = %m_tenant, trace_id);
        tokio::spawn(self.clone().run(id, cancel_rx).instrument(span));
    }

    fn cell(&self, id: &str) -> Arc<JobCell> {
        self.active.lock().unwrap()[id].cell.clone()
    }

    fn snapshot(&self, id: &str) -> Manifest {
        self.cell(id).manifest.borrow().clone()
    }

    /// Mutate the in-memory manifest (waking long-pollers) and persist it.
    async fn update(&self, id: &str, f: impl FnOnce(&mut Manifest)) -> Result<(), S3Error> {
        self.cell(id).modify(&self.store, f).await.map(drop)
    }

    async fn run(self: Arc<Self>, id: String, mut cancel: watch::Receiver<bool>) {
        let queued = tokio::time::Instant::now();
        let permit = tokio::select! {
            p = self.slots.clone().acquire_owned() => p.expect("semaphore is never closed"),
            _ = cancelled(&mut cancel) => return self.finish(&id, Outcome::Cancelled).await,
        };
        self.metrics.record_queue_wait(queued.elapsed());
        let started = self.update(&id, |m| {
            let t = now();
            set_state(m, JobState::Running, t);
            m.started_at = Some(t);
            m.attempts += 1;
        });
        if let Err(e) = started.await {
            tracing::warn!("persisting running state failed: {e}");
        }

        // Ids are checked where they come in (the API, recovery); this keeps
        // anything else from ever naming a directory.
        if !crate::job::is_id(&self.cfg.instance, &id) {
            drop(permit);
            return self
                .finish(&id, Code::Internal.because("invalid job id").into())
                .await;
        }
        let workdir = self.cfg.scratch_dir.join(&id);
        // Its progress is read while it runs: until `execute` is done.
        let (stop_watching, stopped) = tokio::sync::oneshot::channel::<()>();
        let watcher = self
            .clone()
            .watch_progress(id.clone(), self.cell(&id), stopped);
        tokio::spawn(watcher.in_current_span());
        let outcome = self.execute(&id, &workdir, &mut cancel).await;
        drop(stop_watching);
        if let Err(e) = remove_work_dir(&workdir, self.cfg.job_user).await {
            tracing::warn!("cleaning {}: {e}", workdir.display());
        }
        drop(permit);
        if let Outcome::Interrupted = outcome {
            return;
        }
        self.finish(&id, outcome).await;
    }

    async fn execute(
        &self,
        id: &str,
        workdir: &Path,
        cancel: &mut watch::Receiver<bool>,
    ) -> Outcome {
        let m = self.snapshot(id);
        // How long it ran: until its command ended, or its run did first.
        let mut run = RunTimer {
            metrics: &self.metrics,
            started: Some(tokio::time::Instant::now()),
        };
        // Everything the server creates, reads or uploads in the work dir
        // goes through `safefs`: one level at a time from the scratch dir,
        // never through a link the job (or another one) left there.
        let scratch = self.cfg.scratch_dir.clone();
        let job = PathBuf::from(id);
        // The timeout covers fetching inputs as well as the command.
        let deadline = tokio::time::Instant::now() + self.timeout_of(&m);

        // With JOB_USER, the job group must reach what the server creates for
        // the job, whatever the server's own umask: exact modes (see
        // `isolation::JobUser`).
        let (dirs, files) = match self.cfg.job_user {
            Some(_) => (safefs::Perms::exact(0o2770), safefs::Perms::exact(0o660)),
            None => (safefs::Perms::umask(0o777), safefs::Perms::umask(0o666)),
        };
        let prepared = async {
            let _ = tokio::fs::remove_dir_all(workdir).await;
            let (root, dir) = (scratch.clone(), job.clone());
            safefs::blocking(move || {
                safefs::create_dir(&root, &dir, dirs)?;
                safefs::create_dir(&root, &dir.join("in"), dirs)?;
                safefs::create_dir(&root, &dir.join("out"), dirs)
            })
            .await
            .map_err(|e| Code::Internal.because(format!("preparing scratch: {e}")))?;
            fetch::fetch_all(
                &self.http,
                &m.inputs,
                (&scratch, files),
                &job.join("in"),
                self.cfg.max_input_bytes,
                &job.join("progress.json"),
            )
            .await
        };
        tokio::select! {
            r = prepared => match r {
                Ok(bytes) => self.metrics.record_input_bytes(bytes),
                Err(e) => return e.into(),
            },
            _ = tokio::time::sleep_until(deadline) => return self.timed_out(&m),
            _ = cancelled(cancel) => return Outcome::Cancelled,
        }

        let params = serde_json::to_vec(&m.params).expect("json");
        let (root, dir) = (scratch.clone(), job.clone());
        let log = safefs::blocking(move || {
            use std::io::Write as _;
            safefs::create_file(&root, &dir.join("params.json"), files)?.write_all(&params)?;
            safefs::create_file(&root, &dir.join("job.log"), files)
        })
        .await;
        let paths = JobPaths {
            work_dir: workdir,
            params: workdir.join("params.json"),
            input_dir: workdir.join("in"),
            output_dir: workdir.join("out"),
            progress: workdir.join("progress.json"),
            error_file: workdir.join("error.txt"),
            failure: workdir.join("failure.json"),
            log: match log {
                Ok(log) => log,
                Err(e) => return Code::Params.because(format!("writing params: {e}")).into(),
            },
        };
        let ran = match &self.workers {
            Some(pool) => self.run_on_worker(pool, &m, &paths, deadline, cancel).await,
            None => self.run_process(&m, &paths, deadline, cancel).await,
        };
        // The command has ended: the upload phase's deadline runs from here,
        // for the results and the log alike.
        run.stop();
        let uploading = tokio::time::Instant::now();
        let upload_deadline = uploading + self.cfg.upload_timeout;
        let outcome = match ran {
            Err(outcome @ (Outcome::Cancelled | Outcome::Interrupted)) => return outcome,
            Err(outcome) => outcome,
            Ok(()) => {
                self.upload_results(id, &m, (&scratch, &job), upload_deadline, cancel)
                    .await
            }
        };
        if let Outcome::Cancelled = outcome {
            return outcome;
        }
        let outcome = self
            .with_log(id, &paths.log, outcome, upload_deadline, cancel)
            .await;
        if !matches!(outcome, Outcome::Cancelled) {
            self.metrics.record_upload(uploading.elapsed());
        }
        outcome
    }

    /// The results and declared outputs, within the upload phase's
    /// `deadline`, given up on a cancel.
    async fn upload_results(
        &self,
        id: &str,
        m: &Manifest,
        (scratch, job): (&Path, &Path),
        deadline: tokio::time::Instant,
        cancel: &mut watch::Receiver<bool>,
    ) -> Outcome {
        let (scratch, job) = (scratch.to_path_buf(), job.to_path_buf());
        tracing::info!("command finished, uploading results");
        if let Err(e) = self
            .update(id, |m| set_state(m, JobState::Uploading, now()))
            .await
        {
            tracing::warn!("persisting uploading state failed: {e}");
        }
        let upload = async {
            let (mut files, mut delivered) = (Vec::new(), Vec::new());
            let (root, out) = (scratch.clone(), job.join("out"));
            let names = safefs::blocking(move || safefs::walk_files(&root, &out))
                .await
                .map_err(|e| Code::Internal.because(format!("listing results: {e}")))?;
            for name in names {
                let (root, path) = (scratch.clone(), job.join("out").join(&name));
                let file = safefs::blocking(move || safefs::open_file(&root, &path))
                    .await
                    .map_err(|e| Code::Internal.because(format!("reading result {name}: {e}")))?;
                if let Some(output) = m.outputs.iter().find(|o| o.name == name) {
                    self.cell(id).began.lock().unwrap().push(name.clone());
                    let done =
                        fetch::deliver(&self.outputs_http, file, output, self.pace()).await?;
                    self.metrics
                        .record_output_bytes(crate::metrics::Output::Caller, done.size);
                    self.cell(id).delivered.lock().unwrap().push(name.clone());
                    let parts = done
                        .parts
                        .map(|n| format!(", {n} parts"))
                        .unwrap_or_default();
                    tracing::info!(
                        "delivered {name} ({} bytes{parts}) to {}",
                        done.size,
                        fetch::redact(output.target())
                    );
                    delivered.push(FileEntry {
                        name,
                        size: done.size,
                        parts: done.parts,
                    });
                } else {
                    let key = self.store.file_key(&m.tenant, &m.id, &name);
                    let size =
                        self.store.upload_file(file, &key).await.map_err(|e| {
                            store_code(&e).because(format!("uploading {name}: {e}"))
                        })?;
                    self.metrics
                        .record_output_bytes(crate::metrics::Output::Bucket, size);
                    tracing::info!("uploaded {name} ({size} bytes)");
                    files.push(FileEntry {
                        name,
                        size,
                        parts: None,
                    });
                }
            }
            if let Some(missing) = m
                .outputs
                .iter()
                .find(|o| !delivered.iter().any(|d| d.name == o.name))
            {
                return Err(Code::UploadMissingOutput.because(format!(
                    "the job did not produce its declared output {:?}",
                    missing.name
                )));
            }
            Ok::<_, Cause>((files, delivered))
        };
        let outcome = tokio::select! {
            r = upload => match r {
                Ok((files, delivered)) => {
                    let set = move |m: &mut Manifest| m.delivered = delivered;
                    self.cell(id).manifest.send_modify(set);
                    Outcome::Succeeded(files)
                }
                Err(e) => e.into(),
            },
            _ = cancelled(cancel) => Outcome::Cancelled,
            // The upload phase has a deadline of its own, so no store (a
            // tenant's, slow on purpose) keeps the slot past it.
            _ = tokio::time::sleep_until(deadline) => Code::UploadTimeout.because(format!(
                "uploading timed out after {}s (UPLOAD_TIMEOUT_SECS)",
                self.cfg.upload_timeout.as_secs()
            )).into(),
        };
        outcome
    }

    /// Per-job mode: run `JOB_COMMAND` once for this job. `Err` carries the
    /// job's outcome when the command didn't succeed.
    async fn run_process(
        &self,
        m: &Manifest,
        p: &JobPaths<'_>,
        deadline: tokio::time::Instant,
        cancel: &mut watch::Receiver<bool>,
    ) -> Result<(), Outcome> {
        let id = m.id.as_str();
        let spawned = (|| {
            let log = p.log.try_clone()?;
            let mut cmd = Command::new(&self.cfg.job_command);
            cmd.current_dir(p.work_dir)
                .env("JOB_ID", &m.id)
                .env("JOB_TENANT", &m.tenant)
                .env("JOB_ATTEMPT", m.attempts.to_string())
                .env("JOB_PARAMS", &p.params)
                .env("JOB_WORK_DIR", p.work_dir)
                .env("JOB_INPUT_DIR", &p.input_dir)
                .env("JOB_OUTPUT_DIR", &p.output_dir)
                .env("JOB_PROGRESS", &p.progress)
                .env("JOB_ERROR_FILE", &p.error_file)
                .env("JOB_FAILURE", &p.failure)
                // The job's own trace context, or none: never one the
                // server's environment has.
                .env_remove("TRACEPARENT")
                .env_remove("TRACESTATE")
                .stdin(Stdio::null())
                .stdout(log.try_clone()?)
                .stderr(log)
                // Own process group so we can kill the whole tree on cancel/timeout.
                .process_group(0)
                .kill_on_drop(true);
            if let Some(t) = &m.trace {
                cmd.env("TRACEPARENT", &t.traceparent);
                if let Some(state) = &t.tracestate {
                    cmd.env("TRACESTATE", state);
                }
            }
            isolation::scrub_env(&mut cmd);
            if let Some(user) = self.cfg.job_user {
                user.apply(&mut cmd);
            }
            cmd.spawn()
        })();
        let mut child = spawned.map_err(|e| {
            Outcome::from(Code::StartFailed.because(format!("failed to start job: {e}")))
        })?;
        let pid = child.id().unwrap_or(0);
        let pgid = self.active.lock().unwrap()[id].pgid.clone();
        pgid.store(pid, Ordering::SeqCst);
        tracing::info!("started (pid {pid})");
        if self.cfg.job_user.is_some()
            && let Err(e) = isolation::check_job_caps(pid)
        {
            tracing::error!("{e}");
            kill_tree(&mut child).await;
            pgid.store(0, Ordering::SeqCst);
            return Err(Code::StartFailed.because(e).into());
        }

        let status = tokio::select! {
            s = child.wait() => { pgid.store(0, Ordering::SeqCst); s }
            _ = tokio::time::sleep_until(deadline) => {
                kill_tree(&mut child).await;
                pgid.store(0, Ordering::SeqCst);
                return Err(self.timed_out(m));
            }
            _ = cancelled(cancel) => {
                kill_tree(&mut child).await;
                pgid.store(0, Ordering::SeqCst);
                return Err(Outcome::Cancelled);
            }
        };
        if self.shutting_down.load(Ordering::SeqCst) {
            return Err(Outcome::Interrupted);
        }
        match status {
            Ok(s) if s.success() => Ok(()),
            Ok(s) => {
                let error = self
                    .job_error(id, None, &format!("job exited with {s}"))
                    .await;
                let failure = self.job_failure(id).await;
                let failure = failure.map(Box::new);
                Err(Outcome::Failed(Failed::Job { error, failure }))
            }
            Err(e) => Err(Code::Internal
                .because(format!("waiting for job: {e}"))
                .into()),
        }
    }

    /// Worker mode: hand the job to an idle persistent worker.
    async fn run_on_worker(
        &self,
        pool: &WorkerPool,
        m: &Manifest,
        p: &JobPaths<'_>,
        deadline: tokio::time::Instant,
        cancel: &mut watch::Receiver<bool>,
    ) -> Result<(), Outcome> {
        let id = m.id.as_str();
        let mut worker = tokio::select! {
            w = pool.take() => w,
            _ = tokio::time::sleep_until(deadline) => return Err(self.timed_out(m)),
            _ = cancelled(cancel) => return Err(Outcome::Cancelled),
        };
        let pgid = self.active.lock().unwrap()[id].pgid.clone();
        pgid.store(worker.pid(), Ordering::SeqCst);
        tracing::info!("running on worker {} (pid {})", worker.slot, worker.pid());

        let request = worker::Request {
            id,
            tenant: &m.tenant,
            attempt: m.attempts,
            work_dir: p.work_dir,
            params: &p.params,
            input_dir: &p.input_dir,
            output_dir: &p.output_dir,
            progress: &p.progress,
            error_file: &p.error_file,
            traceparent: m.trace.as_ref().map(|t| t.traceparent.as_str()),
            tracestate: m.trace.as_ref().and_then(|t| t.tracestate.as_deref()),
        };
        let sent = match p.log.try_clone() {
            Ok(log) => worker
                .send(&request, log)
                .await
                .map_err(|e| Code::StartFailed.because(e)),
            Err(e) => Err(Code::Internal.because(format!("opening the job's log: {e}"))),
        };
        if let Err(e) = sent {
            pgid.store(0, Ordering::SeqCst);
            worker.kill().await;
            self.respawn(worker.slot);
            return Err(e.into());
        }
        let reply = tokio::select! {
            r = worker.reply() => r,
            _ = tokio::time::sleep_until(deadline) => {
                pgid.store(0, Ordering::SeqCst);
                worker.kill().await;
                self.respawn(worker.slot);
                return Err(self.timed_out(m));
            }
            _ = cancelled(cancel) => {
                pgid.store(0, Ordering::SeqCst);
                worker.kill().await;
                self.respawn(worker.slot);
                return Err(Outcome::Cancelled);
            }
        };
        pgid.store(0, Ordering::SeqCst);
        worker.finish();
        if self.shutting_down.load(Ordering::SeqCst) {
            return Err(Outcome::Interrupted);
        }
        match reply {
            worker::Reply::Ok => {
                pool.put(worker);
                Ok(())
            }
            worker::Reply::Failed { error, failure } => {
                pool.put(worker);
                let error = self.job_error(id, error, "job failed").await;
                let failure = reply_failure(failure);
                let failure = failure.map(Box::new);
                Err(Outcome::Failed(Failed::Job { error, failure }))
            }
            worker::Reply::Died(reason) => {
                // A crash mid-job usually means this input crashes it: fail
                // the job rather than retry it, and start a fresh worker.
                tracing::warn!("worker {} died: {reason}", worker.slot);
                self.respawn(worker.slot);
                let error = self.job_error(id, None, &reason).await;
                Err(Code::WorkerDied.because(error).into())
            }
        }
    }

    /// How long the job may take to fetch its inputs and run its command:
    /// its own `timeout_secs`, at most `JOB_TIMEOUT_SECS` (which may have
    /// been lowered since it was submitted), and `JOB_TIMEOUT_SECS` without.
    fn timeout_of(&self, m: &Manifest) -> Duration {
        m.timeout_secs
            .map_or(self.cfg.job_timeout, Duration::from_secs)
            .min(self.cfg.job_timeout)
    }

    fn timed_out(&self, m: &Manifest) -> Outcome {
        Code::Timeout
            .because(format!("timed out after {}s", self.timeout_of(m).as_secs()))
            .into()
    }

    /// The failure message: the job's own (reply, then `$JOB_ERROR_FILE`),
    /// with `fallback` (e.g. the exit status) appended or used alone.
    async fn job_error(&self, id: &str, reply: Option<String>, fallback: &str) -> String {
        let own = match reply.filter(|e| !e.trim().is_empty()) {
            Some(e) => Some(e),
            None => self
                .side_file(id, "error.txt")
                .await
                .filter(|e| !e.trim().is_empty()),
        };
        match own {
            Some(msg) => format!("{} ({fallback})", msg.trim()),
            None => fallback.to_string(),
        }
    }

    /// Start a replacement worker for `slot` in the background.
    fn respawn(&self, slot: usize) {
        if self.shutting_down.load(Ordering::SeqCst) {
            return;
        }
        if let Some(pool) = &self.workers {
            pool.spawn(slot, Duration::from_secs(1));
        }
    }

    /// A small file the job may write in its work dir (`$JOB_PROGRESS`,
    /// `$JOB_ERROR_FILE`): `None` unless it is a regular file of at most
    /// `SIDE_FILE_MAX` bytes, reached without following a link.
    async fn side_file(&self, id: &str, name: &str) -> Option<String> {
        let bytes = self.side_bytes(id, name).await.ok()??;
        Some(String::from_utf8_lossy(&bytes).into_owned())
    }

    /// A side file's bytes: `Ok(None)` past `SIDE_FILE_MAX`, an error if it
    /// is missing, isn't a regular file or is reached through a link.
    async fn side_bytes(&self, id: &str, name: &str) -> std::io::Result<Option<Vec<u8>>> {
        let (root, rel) = (self.cfg.scratch_dir.clone(), Path::new(id).join(name));
        safefs::blocking(move || safefs::read_capped(&root, &rel, SIDE_FILE_MAX)).await
    }

    /// The failure a job that failed on its own gave in `$JOB_FAILURE`, read
    /// like `$JOB_ERROR_FILE`. `None` if it wrote none, or one that isn't
    /// valid (not a regular file reached without a link, over
    /// `SIDE_FILE_MAX`, or not a failure): that is logged, in fixed words,
    /// never with any of the file's content.
    async fn job_failure(&self, id: &str) -> Option<Failure> {
        let why = match self.side_bytes(id, "failure.json").await {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return None,
            Err(_) => "it is not a regular file the server can read without following a link",
            Ok(None) => "it is larger than 16 KiB",
            Ok(Some(bytes)) => match crate::failure::from_job(&bytes) {
                Ok(failure) => return Some(failure),
                Err(why) => why,
            },
        };
        tracing::warn!("ignoring the job's $JOB_FAILURE: {why}");
        None
    }

    /// The job ended without succeeding: abort the callers' uploads its
    /// delivery began (`began`) and didn't complete (`delivered`), through
    /// their `abort_url`s. An upload it never began delivering is left as the
    /// caller made it: a job that never ran, or failed or was cancelled before
    /// its upload phase, sends nothing to the URLs it was given. Not for a job
    /// interrupted by a shutdown: its re-run sends the parts again.
    fn abort_outputs(&self, cell: &JobCell) -> Vec<AbortEntry> {
        let (began, delivered) = (
            cell.began.lock().unwrap().clone(),
            cell.delivered.lock().unwrap().clone(),
        );
        let m = cell.manifest.borrow();
        let mut out = Vec::new();
        for output in &m.outputs {
            let Some(mp) = &output.multipart else {
                continue;
            };
            if delivered.contains(&output.name) {
                continue;
            }
            let abort = match mp.abort_url.as_deref() {
                None => AbortStatus::NoAbortUrl,
                Some(_) if !began.contains(&output.name) => AbortStatus::NotBegun,
                Some(url) if self.queue_abort(&cell.tenant, &output.name, url) => {
                    AbortStatus::Queued
                }
                Some(_) => AbortStatus::QueueFull,
            };
            out.push(AbortEntry {
                name: output.name.clone(),
                abort,
            });
        }
        out
    }

    /// Queue an abort on the tenant's queue (at most `ABORT_QUEUE` waiting,
    /// one going out at a time): a copy of its URL only. Past the bound it is
    /// dropped, and logged: the upload is the caller's to abort. Whether it
    /// was queued.
    fn queue_abort(&self, tenant: &str, name: &str, url: &str) -> bool {
        let mut queues = self.aborts.lock().unwrap();
        let queue = queues.entry(tenant.to_string()).or_insert_with(|| {
            let (tx, mut rx) = mpsc::channel::<PendingAbort>(ABORT_QUEUE);
            let (client, deadline) = (self.outputs_http.clone(), self.cfg.upload_idle_timeout);
            let worker = async move {
                while let Some(abort) = rx.recv().await {
                    fetch::abort(&client, &abort.name, &abort.url, deadline).await;
                }
            };
            tokio::spawn(worker.instrument(tracing::info_span!("aborts", tenant = %tenant)));
            tx
        });
        let pending = PendingAbort {
            name: name.to_string(),
            url: url.to_string(),
        };
        if queue.try_send(pending).is_err() {
            tracing::warn!(
                "{ABORT_QUEUE} aborts are waiting for this tenant already: not aborting output \
                 {name}; its upload is the caller's to abort"
            );
            return false;
        }
        true
    }

    /// How outputs go up (`UPLOAD_CONCURRENCY`, `UPLOAD_IDLE_TIMEOUT_SECS`).
    fn pace(&self) -> fetch::Pace {
        fetch::Pace {
            concurrency: self.cfg.upload_concurrency,
            idle: self.cfg.upload_idle_timeout,
        }
    }

    /// Upload the job log (best effort) and record that it exists. From the
    /// server's own handle on it: never by path.
    ///
    /// Within the upload phase's `deadline` (past it the job keeps no log,
    /// and its outcome stands), and given up on a cancel (the job is then
    /// cancelled). A log longer than `LOG_MAX_BYTES` goes up as its first and
    /// last halves of that, with a note of what was left out between them.
    async fn with_log(
        &self,
        id: &str,
        log: &std::fs::File,
        outcome: Outcome,
        deadline: tokio::time::Instant,
        cancel: &mut watch::Receiver<bool>,
    ) -> Outcome {
        tokio::select! {
            uploaded = self.upload_log(id, log) => match uploaded {
                Ok(()) => {
                    let set = |m: &mut Manifest| m.has_log = true;
                    self.cell(id).manifest.send_modify(set);
                }
                Err(e) => tracing::warn!("uploading log: {e}"),
            },
            _ = cancelled(cancel) => return Outcome::Cancelled,
            _ = tokio::time::sleep_until(deadline) => tracing::warn!(
                "the log was not uploaded within UPLOAD_TIMEOUT_SECS: the job keeps none"
            ),
        }
        outcome
    }

    /// Upload the log from the server's handle on it, cut to its head and
    /// tail past `LOG_MAX_BYTES` (a copy made at the scratch dir's top, which
    /// only the server can write, and unlinked there at once: only its handle
    /// holds it, so it is gone once the upload ends or is given up).
    async fn upload_log(&self, id: &str, log: &std::fs::File) -> Result<(), S3Error> {
        let key = self.store.log_key(&self.cell(id).tenant, id);
        let (len, max) = (log.metadata()?.len(), self.cfg.log_max_bytes);
        if len <= max {
            return self
                .store
                .upload_file(log.try_clone()?, &key)
                .await
                .map(drop);
        }
        let (log, root) = (log.try_clone()?, self.cfg.scratch_dir.clone());
        let rel = PathBuf::from(format!("{id}.log"));
        let cut = safefs::blocking(move || cut_log(&log, len, max, &root, &rel)).await?;
        self.store.upload_file(cut, &key).await.map(drop)
    }

    async fn finish(&self, id: &str, outcome: Outcome) {
        let cell = self.cell(id);
        if let Outcome::Cancelled = outcome {
            return self.finish_cancelled(id, &cell).await;
        }
        // A cancel that came after the job's last look at it is not lost:
        // checked here under `active`'s lock, which a cancel takes too; from
        // here on a cancel waits for the job to be recorded, then deletes it.
        let cancelled = {
            let mut active = self.active.lock().unwrap();
            match active.get_mut(id) {
                Some(a) if *a.cancel.borrow() => true,
                Some(a) => {
                    a.finishing = true;
                    false
                }
                None => false,
            }
        };
        if cancelled {
            return self.finish_cancelled(id, &cell).await;
        }

        let aborts = match outcome {
            Outcome::Failed(_) => self.abort_outputs(&cell),
            _ => vec![],
        };
        let finished = now();
        let expires = finished + self.cfg.result_ttl.as_secs();
        let (state, error, failure, files) = match outcome {
            Outcome::Succeeded(files) => (JobState::Succeeded, None, None, files),
            Outcome::Failed(failed) => {
                let (error, failure) = failed.into_parts();
                (JobState::Failed, Some(error), failure, vec![])
            }
            Outcome::Cancelled | Outcome::Interrupted => unreachable!(),
        };
        tracing::info!(
            "{state:?}{}",
            error
                .as_deref()
                .map(|e| format!(": {e}"))
                .unwrap_or_default()
        );
        self.metrics.record_finished(state, failure.as_ref());
        let apply = move |m: &mut Manifest| {
            m.aborts = aborts;
            m.error = error;
            m.failure = failure;
            m.files = files;
            m.finished_at = Some(finished);
            m.expires_at = Some(expires);
            set_state(m, state, finished);
        };
        // Persist BEFORE waking long-pollers, so anyone told "succeeded" can
        // immediately fetch it from the store.
        let write = cell.persist.lock().await;
        let mut final_m = cell.manifest.borrow().clone();
        apply(&mut final_m);
        // Its outputs are delivered, or being aborted from copies of their own.
        final_m.forget_urls();
        // Its deliverer keeps the manifest until the webhooks are delivered.
        if self.deliverers.lock().unwrap().contains_key(id) {
            webhook::keep_for_delivery(&mut final_m);
        }
        for attempt in 1..=5u32 {
            match self.store.put_manifest(&final_m).await {
                Ok(()) => break,
                Err(e) => {
                    tracing::error!("persisting final state (attempt {attempt}): {e}");
                    tokio::time::sleep(Duration::from_secs(5 * attempt as u64)).await;
                }
            }
        }
        self.active.lock().unwrap().remove(id);
        cell.manifest.send_replace(final_m);
        drop(write);
        cell.wake.notify_one();
    }

    /// A cancelled job is deleted. If its webhook still has deliveries to
    /// make (`job.cancelled` among them, by default), its manifest stays,
    /// already expired, until the deliverer is done; everything else goes now.
    async fn finish_cancelled(&self, id: &str, cell: &Arc<JobCell>) {
        tracing::info!("cancelled, deleting");
        self.metrics.record_finished(JobState::Cancelled, None);
        let write = cell.persist.lock().await;
        cell.manifest.send_modify(|m| {
            let t = now();
            set_state(m, JobState::Cancelled, t);
            m.finished_at = Some(t);
            m.expires_at = Some(t);
        });
        self.abort_outputs(cell);
        cell.manifest.send_modify(Manifest::forget_urls);
        let m = cell.manifest.borrow().clone();
        let delivering =
            self.deliverers.lock().unwrap().contains_key(id) && webhook::next_pending(&m).is_some();
        if delivering {
            // Only what the webhooks need stays, in memory and in the bucket:
            // no params, no presigned URLs.
            let mut kept_m = m.clone();
            webhook::keep_for_delivery(&mut kept_m);
            let kept = async {
                self.store.put_manifest(&kept_m).await?;
                self.store.delete_all_but_manifest(&m.tenant, &m.id).await?;
                if let Some(key) = &m.idempotency_key {
                    self.store.drop_key_record(&m.tenant, key, &m.id).await?;
                }
                Ok::<_, S3Error>(())
            };
            if let Err(e) = kept.await {
                tracing::warn!(
                    "deleting cancelled job: {e} (its deliverer or the janitor will retry)"
                );
            }
            cell.manifest.send_replace(kept_m);
        } else {
            cell.deleted.store(true, Ordering::SeqCst);
            if let Err(e) = self.delete_job(&m).await {
                tracing::warn!("deleting cancelled job: {e} (janitor will retry)");
                // Leave a terminal, already-expired manifest so the janitor cleans up.
                let _ = self.store.put_manifest(&m).await;
            }
        }
        self.active.lock().unwrap().remove(id);
        drop(write);
        cell.wake.notify_one();
    }

    /// Re-queue anything that was queued/running when the previous process
    /// died, and resume the webhook deliveries finished jobs still owe. Only
    /// manifests at their exact key count (a job's result file named
    /// `manifest.json` is not one), and only if they name the tenant and job
    /// their key does.
    async fn recover(self: &Arc<Self>) -> Result<(), S3Error> {
        let (mut pending, mut owed) = (Vec::new(), Vec::new());
        for obj in self.store.list(&self.store.jobs_root()).await? {
            let Some((tenant, id)) = self.store.manifest_key_parts(&obj.key) else {
                continue;
            };
            match self.store.get_manifest(tenant, id).await? {
                Some(m) if !m.state.is_terminal() => pending.push(m),
                Some(m) if webhook::next_pending(&m).is_some() => owed.push(m),
                _ => {}
            }
        }
        pending.sort_by_key(|m| m.created_at);
        for mut m in pending {
            if m.attempts >= self.cfg.max_attempts {
                let trace_id = m
                    .trace
                    .as_ref()
                    .map(|t| tracing::field::display(t.trace_id()));
                tracing::warn!(job = %m.id, trace_id, "giving up after {} interrupted attempts", m.attempts);
                let t = now();
                let cause = Code::Interrupted.because(format!(
                    "interrupted {} times by server restarts",
                    m.attempts
                ));
                m.failure = Some(cause.failure());
                m.error = Some(cause.message);
                self.metrics
                    .record_finished(JobState::Failed, m.failure.as_ref());
                m.finished_at = Some(t);
                m.expires_at = Some(t + self.cfg.result_ttl.as_secs());
                set_state(&mut m, JobState::Failed, t);
                // No delivery began in this process: its uploads are left as
                // they are (see `abort_outputs`), and the view says so.
                m.aborts = m
                    .outputs
                    .iter()
                    .filter_map(|o| o.multipart.as_ref().map(|mp| (o, mp)))
                    .map(|(o, mp)| AbortEntry {
                        name: o.name.clone(),
                        abort: if mp.abort_url.is_some() {
                            AbortStatus::NotBegun
                        } else {
                            AbortStatus::NoAbortUrl
                        },
                    })
                    .collect();
                m.forget_urls();
                self.store.put_manifest(&m).await?;
                if webhook::next_pending(&m).is_some() {
                    owed.push(m);
                }
                continue;
            }
            let trace_id = m
                .trace
                .as_ref()
                .map(|t| tracing::field::display(t.trace_id()));
            tracing::info!(job = %m.id, trace_id, "re-queueing after restart (attempt {})", m.attempts + 1);
            set_state(&mut m, JobState::Queued, now());
            m.started_at = None;
            self.store.put_manifest(&m).await?;
            self.enqueue(m);
        }
        if owed.is_empty() {
            return Ok(());
        }
        if self.callbacks.is_none() {
            tracing::warn!(
                "{} finished job(s) have webhook deliveries pending, but webhooks are off \
                 (no CALLBACK_KEY_FILE); they stay pending",
                owed.len()
            );
            return Ok(());
        }
        // Oldest first, within the same bounds as at runtime (a lowered
        // CALLBACK_MAX_PENDING, or a bucket from before the bounds): the rest
        // are given up, so a restart never holds more than the bounds allow.
        owed.sort_by_key(|m| webhook::next_pending(m).map_or(0, |(_, d)| d.at));
        let (cap, per_tenant) = self.pending_cap;
        let (mut resumed, mut given_up) = (0, 0);
        let mut per: HashMap<String, usize> = HashMap::new();
        for mut m in owed {
            webhook::keep_for_delivery(&mut m);
            let mine = per.entry(m.tenant.clone()).or_default();
            if resumed < cap && *mine < per_tenant {
                resumed += 1;
                *mine += 1;
                self.spawn_deliverer(JobCell::new(m));
                continue;
            }
            given_up += 1;
            let pending = m
                .callback
                .iter()
                .flat_map(|cb| &cb.deliveries)
                .filter(|d| d.status == DeliveryStatus::Pending)
                .count();
            self.metrics.record_deliveries(0, pending as u64);
            if m.state == JobState::Cancelled {
                // Kept only for its webhooks.
                self.delete_job(&m).await?;
            } else {
                webhook::give_up(
                    &mut m,
                    "not resumed: CALLBACK_MAX_PENDING was reached when the server started",
                );
                self.store.put_manifest(&m).await?;
            }
        }
        tracing::info!("resuming webhook deliveries for {resumed} finished job(s)");
        if given_up > 0 {
            tracing::warn!(
                "gave up the webhook deliveries of {given_up} finished job(s): more than \
                 CALLBACK_MAX_PENDING (or its per-tenant share) were pending"
            );
        }
        Ok(())
    }

    // ----------------------------------------------------------- webhooks

    /// Start delivering a job's webhooks (webhooks on, and the job has a callback).
    fn spawn_deliverer(self: &Arc<Self>, cell: Arc<JobCell>) {
        if self.callbacks.is_none() {
            return;
        }
        let id = cell.id();
        self.deliverers
            .lock()
            .unwrap()
            .insert(id.clone(), cell.clone());
        let trace_id = cell
            .manifest
            .borrow()
            .trace
            .as_ref()
            .map(|t| t.trace_id().to_string());
        let trace_id = trace_id.as_deref().map(tracing::field::display);
        let span = tracing::info_span!("webhook", job = %id, tenant = %cell.tenant, trace_id);
        tokio::spawn(self.clone().deliver(id, cell).instrument(span));
    }

    /// Deliver a job's webhooks one at a time, in the order its states were
    /// reached, until the job is finished and nothing is pending (or it is
    /// deleted). A cancelled job's manifest is deleted once this ends.
    async fn deliver(self: Arc<Self>, id: String, cell: Arc<JobCell>) {
        loop {
            if cell.deleted.load(Ordering::SeqCst) {
                break;
            }
            let step = {
                let m = cell.manifest.borrow();
                match webhook::next_pending(&m) {
                    Some((index, d)) => Step::Attempt(index, d),
                    // The runner leaves `active` before it sets a final state.
                    None if m.state.is_terminal() => Step::Done,
                    None => Step::Wait,
                }
            };
            match step {
                Step::Done => break,
                Step::Wait => cell.wake.notified().await,
                Step::Attempt(index, d) => {
                    // The first attempt goes at once; retries wait their turn.
                    let due = d.next_attempt_at.unwrap_or(d.at);
                    if d.attempts > 0 && self.clock.now() < due {
                        // Woken early (the manifest changed): look again.
                        tokio::select! {
                            () = self.clock.sleep_until(due) => {}
                            () = cell.wake.notified() => continue,
                        }
                    }
                    self.attempt(&cell, index, d).await;
                }
            }
        }
        self.deliverers.lock().unwrap().remove(&id);
        let m = cell.manifest.borrow().clone();
        if m.state == JobState::Cancelled {
            let _write = cell.persist.lock().await;
            if !cell.deleted.swap(true, Ordering::SeqCst)
                && let Err(e) = self.delete_job(&m).await
            {
                tracing::warn!("deleting cancelled job: {e} (janitor will retry)");
            }
        }
    }

    /// One attempt at the job's delivery `index`, recorded in its manifest.
    async fn attempt(&self, cell: &JobCell, index: usize, d: crate::job::Delivery) {
        let wh = self
            .cfg
            .webhooks
            .as_ref()
            .expect("deliverers run with webhooks on");
        let client = self
            .callbacks
            .as_ref()
            .expect("deliverers run with webhooks on");
        let m = cell.manifest.borrow().clone();
        let url = m.callback.as_ref().map(|cb| cb.url.as_str()).unwrap_or("");
        let key_id = m.callback.as_ref().and_then(|cb| cb.key_id.as_deref());
        let answer = if self.clock.now() > d.at.saturating_add(wh.max_age.as_secs()) {
            Answer::Refused("gave up: older than CALLBACK_MAX_AGE_SECS".into())
        } else {
            match (wh.targets.check_url(url), wh.signing_secrets(key_id, &m.id)) {
                // The allowlist may have changed since the submit.
                (Err(e), _) => Answer::Refused(format!("refused: {e}")),
                // Rotated twice since the submit: the receiver's secret is gone.
                (_, None) => Answer::Refused(
                    "refused: the key this job's secret comes from is neither \
                     CALLBACK_KEY_FILE nor CALLBACK_KEY_FILE_PREVIOUS any more"
                        .into(),
                ),
                (Ok(url), Some(secrets)) => {
                    // The tenant's own slot if it is free; otherwise its
                    // share of the shared slots, or its own slot, whichever
                    // frees first. A tenant's requests in the shared line
                    // are at most its share.
                    let slots = self.tenant_callback_slots(&cell.tenant);
                    let shared = async {
                        let share = slots.share.acquire().await.expect("never closed");
                        let slot = self.callback_slots.acquire().await.expect("never closed");
                        (share, slot)
                    };
                    let _held = tokio::select! {
                        biased;
                        own = slots.reserved.acquire() => (Some(own.expect("never closed")), None),
                        shared = shared => (None, Some(shared)),
                    };
                    let msg_id = webhook::delivery_id(&m.id, d.event);
                    let body = webhook::payload(&m, &d);
                    let signed = webhook::Signed {
                        msg_id: &msg_id,
                        secrets: &secrets,
                        timestamp: self.clock.now(),
                    };
                    webhook::post(client, url, signed, body, m.trace.as_ref()).await
                }
            }
        };
        let attempt = d.attempts + u32::from(!matches!(answer, Answer::Refused(_)));
        self.metrics.record_attempt(match &answer {
            Answer::Delivered => crate::metrics::Attempt::Delivered,
            Answer::Gone => crate::metrics::Attempt::Gone,
            Answer::Failed { .. } => crate::metrics::Attempt::Failed,
            Answer::Refused(_) => crate::metrics::Attempt::Refused,
        });
        match &answer {
            Answer::Delivered => {
                tracing::info!(event = d.event.as_str(), attempt, "webhook delivered");
            }
            Answer::Gone => tracing::warn!(
                event = d.event.as_str(),
                attempt,
                "webhook receiver answered 410 Gone: no more deliveries for this job"
            ),
            Answer::Failed { error, .. } | Answer::Refused(error) => {
                tracing::warn!(
                    event = d.event.as_str(),
                    attempt,
                    "webhook not delivered: {error}"
                );
            }
        }
        let limits = webhook::Limits {
            max_attempts: wh.max_attempts,
            max_age: wh.max_age.as_secs(),
        };
        let (now, jitter) = (self.clock.now(), webhook::jitter());
        let metrics = &self.metrics;
        let recorded = cell
            .modify(&self.store, |m| {
                if let Some(cb) = m.callback.as_mut() {
                    let pending = |cb: &Callback| {
                        cb.deliveries
                            .iter()
                            .map(|d| d.status == DeliveryStatus::Pending)
                            .collect::<Vec<_>>()
                    };
                    let before = pending(cb);
                    webhook::record(cb, index, &answer, now, limits, jitter);
                    // The deliveries this attempt ended, each counted once.
                    let (mut delivered, mut failed) = (0, 0);
                    for (d, was) in cb.deliveries.iter().zip(before) {
                        match d.status {
                            DeliveryStatus::Delivered if was => delivered += 1,
                            DeliveryStatus::Failed if was => failed += 1,
                            _ => {}
                        }
                    }
                    metrics.record_deliveries(delivered, failed);
                }
            })
            .await;
        if let Err(e) = recorded {
            // The in-memory state has it; the next write persists it. If the
            // process dies first, the delivery is simply made again.
            tracing::warn!("persisting webhook delivery state: {e}");
        }
    }

    /// The tenant's webhook slots (see `CALLBACK_CONCURRENCY`).
    fn tenant_callback_slots(&self, tenant: &str) -> Arc<TenantSlots> {
        let share = self.callback_share;
        self.tenant_callback_slots
            .lock()
            .unwrap()
            .entry(tenant.to_string())
            .or_insert_with(|| {
                Arc::new(TenantSlots {
                    reserved: Semaphore::new(1),
                    share: Semaphore::new(share),
                })
            })
            .clone()
    }

    async fn janitor(self: Arc<Self>) {
        loop {
            tokio::time::sleep(self.cfg.janitor_interval).await;
            match self.sweep().await {
                Ok(0) => {}
                Ok(n) => tracing::info!("janitor: deleted {n} expired job(s)"),
                Err(e) => tracing::warn!("janitor: {e}"),
            }
            // A crash's leftovers if startup couldn't abort them, and the
            // uploads of jobs cancelled mid-upload if aborting failed then.
            match self.store.abort_stale_uploads().await {
                Ok(0) => {}
                Ok(n) => tracing::info!("janitor: aborted {n} incomplete upload(s)"),
                Err(e) => tracing::warn!("janitor: aborting incomplete uploads: {e}"),
            }
        }
    }

    async fn sweep(&self) -> Result<usize, S3Error> {
        // Group keys by job prefix: jobs/{instance}/{tenant}/{id}/...
        let root = self.store.jobs_root();
        let mut jobs: HashMap<String, bool> = HashMap::new();
        for obj in self.store.list(&root).await? {
            // Keys the server never writes (an invalid tenant or job id) are
            // left alone.
            let Some((tenant, id, rest)) = self.store.job_key_parts(&obj.key) else {
                continue;
            };
            let has_manifest = jobs.entry(format!("{tenant}/{id}")).or_default();
            *has_manifest |= rest == "manifest.json";
        }
        let now = now();
        let mut deleted = 0;
        for (job, has_manifest) in jobs {
            let (tenant, id) = job.split_once('/').expect("tenant/id");
            let running = self.active.lock().unwrap().contains_key(id);
            if running || self.deliverers.lock().unwrap().contains_key(id) {
                continue;
            }
            let manifest = if has_manifest {
                self.store.get_manifest(tenant, id).await?
            } else {
                None
            };
            match manifest {
                Some(m) if !m.is_expired(now) => continue,
                Some(m) => self.delete_job(&m).await?,
                // Orphaned files (e.g. the lifecycle rule removed the manifest
                // first) or an unreadable manifest.
                None => {
                    self.store
                        .delete_prefix(&self.store.job_prefix(tenant, id))
                        .await?
                }
            }
            deleted += 1;
        }
        Ok(deleted)
    }
}

/// A copy of `log` (`len` bytes, more than `max`): its first and last
/// `max / 2` bytes, and a note between them of what was left out. Created
/// at `root/rel` and unlinked at once, before anything is written to it, so
/// nothing is left behind however its upload ends (a cancel, the deadline)
/// or this copy does; the handle returned is all that holds it.
fn cut_log(
    log: &std::fs::File,
    len: u64,
    max: u64,
    root: &Path,
    rel: &Path,
) -> std::io::Result<std::fs::File> {
    use std::io::Write as _;
    use std::os::unix::fs::FileExt as _;
    let half = max / 2;
    let mut out = safefs::create_file(root, rel, safefs::Perms::exact(0o600))?;
    std::fs::remove_file(root.join(rel))?;
    let copy = |from: u64, n: u64, out: &mut std::fs::File| -> std::io::Result<()> {
        let mut buf = vec![0; 1 << 20];
        let mut done = 0;
        while done < n {
            let k = (n - done).min(buf.len() as u64) as usize;
            log.read_exact_at(&mut buf[..k], from + done)?;
            out.write_all(&buf[..k])?;
            done += k as u64;
        }
        Ok(())
    };
    copy(0, half, &mut out)?;
    write!(
        out,
        "\n\n[jobcell: this log is {len} bytes, more than LOG_MAX_BYTES ({max}): its first \
         and last {half} bytes are kept, and the {} between them left out here]\n\n",
        len - 2 * half
    )?;
    copy(len - half, half, &mut out)?;
    Ok(out)
}

/// Times a job's run (`jobcell_job_run_seconds`): from its start to
/// `stop`, at the end of its command, or to its drop, if the run ended
/// first (an input it couldn't fetch, a timeout, a cancel).
struct RunTimer<'a> {
    metrics: &'a crate::metrics::Metrics,
    started: Option<tokio::time::Instant>,
}

impl RunTimer<'_> {
    fn stop(&mut self) {
        if let Some(started) = self.started.take() {
            self.metrics.record_run(started.elapsed());
        }
    }
}

impl Drop for RunTimer<'_> {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Move a job to `state` at `at`, queueing a webhook delivery if its
/// callback asked for that state.
fn set_state(m: &mut Manifest, state: JobState, at: u64) {
    m.state = state;
    webhook::note(m, state, at);
}

fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, bytes))
}

/// The failure in a worker's `ok: false` reply, as `$JOB_FAILURE` is read:
/// one that isn't valid (or can't be read, or serializes to more than
/// `SIDE_FILE_MAX` bytes) is ignored, and logged in fixed words, never with
/// its content.
fn reply_failure(given: worker::ReplyFailure) -> Option<Failure> {
    let checked = match given {
        worker::ReplyFailure::Absent => return None,
        worker::ReplyFailure::Unreadable => {
            Err("it can't be read (nested more than 128 levels deep, or given twice)")
        }
        worker::ReplyFailure::Given(value)
            if crate::failure::larger_than(&value, SIDE_FILE_MAX as usize) =>
        {
            Err("it is larger than 16 KiB")
        }
        worker::ReplyFailure::Given(value) => crate::failure::from_value(value),
    };
    match checked {
        Ok(failure) => Some(failure),
        Err(why) => {
            tracing::warn!("ignoring the failure in the worker's reply: {why}");
            None
        }
    }
}

/// Why the server's own bucket didn't take a result: larger than S3
/// stores, a passing fault (no answer, a `5xx`, a `429`), or anything else
/// (the server's side).
fn store_code(e: &S3Error) -> Code {
    match e {
        S3Error::TooLarge(_) => Code::UploadTooLarge,
        e if e.is_transient() => Code::UploadUnreachable,
        _ => Code::Internal,
    }
}

/// Resolves once cancellation is requested. (Wrapping `wait_for` drops its
/// non-Send borrow guard, and a dropped sender means "never".)
async fn cancelled(rx: &mut watch::Receiver<bool>) {
    if rx.wait_for(|c| *c).await.is_err() {
        std::future::pending::<()>().await;
    }
}

/// Signal a job's process group. A failure is logged, never ignored: the
/// job then keeps running (and holds its slot) until it ends by itself, and
/// the caller waits for that rather than take it for stopped.
pub(crate) fn signal_job(pgid: u32, signal: libc::c_int) {
    if let Err(e) = isolation::kill_group(pgid, signal) {
        tracing::error!(
            "could not signal job process group {pgid} ({signal}): {e}; it keeps running"
        );
    }
}

/// SIGTERM the job's process group, then SIGKILL after a grace period, and
/// wait until it has exited.
async fn kill_tree(child: &mut tokio::process::Child) {
    let Some(pid) = child.id() else { return };
    signal_job(pid, libc::SIGTERM);
    if tokio::time::timeout(KILL_GRACE, child.wait())
        .await
        .is_err()
    {
        signal_job(pid, libc::SIGKILL);
        let _ = child.wait().await;
    } else {
        // Leader exited; make sure stragglers in the group are gone too.
        signal_job(pid, libc::SIGKILL);
    }
}

async fn clear_dir(dir: &Path, user: Option<JobUser>) -> std::io::Result<()> {
    tokio::fs::create_dir_all(dir).await?;
    let mut rd = tokio::fs::read_dir(dir).await?;
    while let Some(entry) = rd.next_entry().await? {
        let path = entry.path();
        if entry.file_type().await?.is_dir() {
            remove_work_dir(&path, user).await?;
        } else {
            tokio::fs::remove_file(&path).await?;
        }
    }
    Ok(())
}

/// Remove a job's work dir. With `JOB_USER`, what the server can't remove
/// (the job took the group's access to its own files away) is removed as
/// the job's user, then the emptied dir by the server.
async fn remove_work_dir(dir: &Path, user: Option<JobUser>) -> std::io::Result<()> {
    let removed = tokio::fs::remove_dir_all(dir).await;
    let (Err(e), Some(user)) = (&removed, user) else {
        return removed;
    };
    if e.kind() != std::io::ErrorKind::PermissionDenied {
        return removed;
    }
    let path = dir.to_path_buf();
    safefs::blocking(move || isolation::remove_as(&path, user)).await?;
    tokio::fs::remove_dir(dir).await
}

#[cfg(test)]
impl Engine {
    /// Jobs with a webhook deliverer (running ones included).
    pub fn deliverer_count(&self) -> usize {
        self.deliverers.lock().unwrap().len()
    }

    /// Every unexpired job of the tenant, newest first (`GET /jobs`).
    pub async fn list(&self, tenant: &str) -> Result<Vec<JobView>, EngineError> {
        match self
            .list_jobs(tenant, &crate::listing::Query::default())
            .await?
        {
            crate::listing::Listing::All(jobs) => Ok(jobs),
            crate::listing::Listing::Page(page) => Ok(page.jobs),
        }
    }
}

#[cfg(test)]
mod api_tests;
#[cfg(test)]
mod failure_tests;
#[cfg(test)]
mod multipart_tests;
#[cfg(test)]
mod real_s3_tests;
#[cfg(test)]
mod tests;
