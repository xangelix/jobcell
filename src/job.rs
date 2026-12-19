use std::sync::Arc;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::failure::Failure;

/// A job's state. In the order a job moves through them, which is also the
/// order its webhooks are sent in.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum JobState {
    Queued,
    Running,
    Uploading,
    Succeeded,
    Failed,
    Cancelled,
}

impl JobState {
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            JobState::Succeeded | JobState::Failed | JobState::Cancelled
        )
    }

    /// The state's name, as the API spells it.
    pub fn as_str(self) -> &'static str {
        match self {
            JobState::Queued => "queued",
            JobState::Running => "running",
            JobState::Uploading => "uploading",
            JobState::Succeeded => "succeeded",
            JobState::Failed => "failed",
            JobState::Cancelled => "cancelled",
        }
    }
}

/// A file the job needs, fetched (`GET`) into `$JOB_INPUT_DIR/{name}` before
/// it runs, and again if the job is run again after a restart. Its URL is
/// never returned by the API.
// The URL is kept in the manifest for that second fetch.
#[derive(Serialize, Deserialize, Clone, Debug)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
pub struct Input {
    /// `[A-Za-z0-9._-]`, at most 128 bytes, not starting with a dot.
    pub name: String,
    /// Where to fetch it from (often presigned), at most 8 KiB.
    pub url: String,
}

/// A result the caller wants somewhere else: when the job succeeds, the
/// file `$JOB_OUTPUT_DIR/{name}` is uploaded to the caller's storage instead
/// of being kept in the server's bucket, either with one `PUT` to `url`
/// (typically presigned, at most 5 GiB) or as the parts of a multipart
/// upload the caller started (`multipart`, up to 5 TiB). Exactly one of the
/// two. Like input URLs, none of its URLs is ever returned by the API.
#[derive(Serialize, Deserialize, Clone, Debug)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
pub struct Output {
    /// The file `$JOB_OUTPUT_DIR/{name}`, named as an input is.
    pub name: String,
    /// Where to `PUT` the file, in one request, so at most 5 GiB (typically
    /// presigned). Exactly one of `url` and `multipart`.
    // Always written, `""` when there is none (a multipart output, a
    // finished job's): a jobcell rolled back to before multipart outputs
    // requires a `url` string, takes a manifest without one for corrupt,
    // and deletes the job. `""` is read back as none, and is no URL a
    // rolled-back jobcell could deliver to.
    #[serde(
        default,
        serialize_with = "url_or_empty",
        deserialize_with = "empty_is_none"
    )]
    #[cfg_attr(test, schemars(with = "Option<String>"))]
    pub url: Option<String>,
    /// A multipart upload the caller started, for a file over 5 GiB.
    // Shared: a copy of the manifest (the runner's, a webhook's) shares
    // the part URLs rather than copying them, and only the runner reads
    // them.
    #[serde(default, skip_serializing_if = "Option::is_none", with = "shared")]
    #[cfg_attr(test, schemars(with = "Option<MultipartOutput>"))]
    pub multipart: Option<Arc<MultipartOutput>>,
}

fn url_or_empty<S: Serializer>(url: &Option<String>, s: S) -> Result<S::Ok, S::Error> {
    s.serialize_str(url.as_deref().unwrap_or(""))
}

fn empty_is_none<'de, D: Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    Option::<String>::deserialize(d).map(|url| url.filter(|u| !u.is_empty()))
}

/// An `Option<Arc<T>>` (de)serialized as the `Option<T>` it holds (serde's
/// own impls need its `rc` feature).
mod shared {
    use super::*;

    pub fn serialize<S: Serializer, T: Serialize>(
        v: &Option<Arc<T>>,
        s: S,
    ) -> Result<S::Ok, S::Error> {
        v.as_deref().serialize(s)
    }

    pub fn deserialize<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
        d: D,
    ) -> Result<Option<Arc<T>>, D::Error> {
        Option::<T>::deserialize(d).map(|v| v.map(Arc::new))
    }
}

impl Output {
    /// Where the output goes (`url`, or the completion's URL), for logs and
    /// errors, redacted (`fetch::redact`).
    pub fn target(&self) -> &str {
        match (&self.url, &self.multipart) {
            (Some(url), _) => url,
            (None, Some(mp)) => &mp.complete_url,
            (None, None) => "",
        }
    }
}

/// A multipart upload the caller created in its own bucket
/// (`CreateMultipartUpload`), with each request the server makes presigned.
/// The server sends exactly `ceil(size / part_size)` parts (one for an empty
/// file), every one `part_size` bytes but the last, to the first part URLs
/// in order, then completes the upload; when the job ends without completing
/// it (it fails, or is cancelled), it aborts it through `abort_url`.
#[derive(Serialize, Deserialize, Clone, Debug)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct MultipartOutput {
    /// Every part's size but the last one's: 5 MiB to 5 GiB.
    pub part_size: u64,
    /// Presigned `UploadPart` URLs (`PUT`), part 1 first.
    pub part_urls: Vec<String>,
    /// Presigned `CompleteMultipartUpload` (`POST`).
    pub complete_url: String,
    /// Presigned `AbortMultipartUpload` (`DELETE`), optional.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub abort_url: Option<String>,
}

/// What becomes of a multipart output's upload in the caller's bucket when
/// its job fails without completing it.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum AbortStatus {
    /// Its abort is queued: it goes out with the tenant's others, one at a
    /// time (and may still fail at the store).
    Queued,
    /// Not sent: the tenant's abort queue was full.
    QueueFull,
    /// Not sent: this run never began delivering it (the job failed before
    /// its upload phase, or before this output, or was given up after
    /// restarts; an earlier run may have sent parts).
    NotBegun,
    /// Not sent: it has no `abort_url`.
    NoAbortUrl,
}

/// A multipart output a failed job didn't complete, and what becomes of
/// its upload.
#[derive(Serialize, Deserialize, Clone, Debug)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
pub struct AbortEntry {
    /// The output's name.
    pub name: String,
    pub abort: AbortStatus,
}

/// A file a job wrote: its name and size.
#[derive(Serialize, Deserialize, Clone, Debug)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
pub struct FileEntry {
    pub name: String,
    /// In bytes.
    pub size: u64,
    /// A multipart output: how many parts it went up in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parts: Option<u64>,
}

/// Persisted at `jobs/{tenant}/{id}/manifest.json`. This is the only job state
/// that survives a restart.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Manifest {
    pub id: String,
    pub tenant: String,
    pub state: JobState,
    pub params: serde_json::Value,
    #[serde(default)]
    pub inputs: Vec<Input>,
    #[serde(default)]
    pub outputs: Vec<Output>,
    /// Outputs uploaded to their URLs (filled in on success).
    #[serde(default)]
    pub delivered: Vec<FileEntry>,
    /// SHA-256 (hex) of the `Idempotency-Key` it was submitted with, so
    /// deleting the job can drop the key's mapping too.
    #[serde(default)]
    pub idempotency_key: Option<String>,
    pub attempts: u32,
    pub created_at: u64,
    #[serde(default)]
    pub started_at: Option<u64>,
    #[serde(default)]
    pub finished_at: Option<u64>,
    /// Set once terminal. After this the job and its files are deleted.
    #[serde(default)]
    pub expires_at: Option<u64>,
    #[serde(default)]
    pub error: Option<String>,
    /// A failed job: what went wrong, for programs (see `failure.rs`).
    /// Absent from manifests written before it existed, and from those of
    /// jobs that failed without one.
    /// Read leniently (`failure::lenient`): it never fails the manifest.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::failure::lenient"
    )]
    pub failure: Option<Failure>,
    #[serde(default)]
    pub files: Vec<FileEntry>,
    #[serde(default)]
    pub has_log: bool,
    /// The job's webhook (`callback_url` on submit) and its deliveries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub callback: Option<Callback>,
    /// A failed job: what becomes of each multipart output's upload it
    /// didn't complete.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub aborts: Vec<AbortEntry>,
    /// The job's own timeout (`timeout_secs` on submit), if it gave one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_secs: Option<u64>,
    /// The caller's labels, checked at submit. Read leniently
    /// (`labels::lenient`): they never fail the manifest.
    #[serde(
        default,
        skip_serializing_if = "std::collections::BTreeMap::is_empty",
        deserialize_with = "crate::labels::lenient"
    )]
    pub labels: crate::labels::Labels,
    /// The W3C trace context the submit came with, if a valid one. Read
    /// leniently (`trace::lenient`).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::trace::lenient"
    )]
    pub trace: Option<crate::trace::TraceContext>,
}

/// A job's webhook: where to POST, on which states, and how each delivery is
/// going. It holds no secret: every delivery derives the job's signing secret
/// from the server key again (see `webhook.rs`).
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Callback {
    /// Kept so deliveries survive a restart, but never returned by the API
    /// and never logged (its path or query may hold a token).
    pub url: String,
    /// The states to notify on, in state order.
    pub events: Vec<JobState>,
    /// One per listed state the job has reached, in the order reached.
    #[serde(default)]
    pub deliveries: Vec<Delivery>,
    /// The receiver answered `410 Gone`: nothing more is sent for this job.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub stopped: bool,
    /// The id of the server key the job's secret comes from (not a secret;
    /// see `webhook::ServerKey::id`). Absent for jobs submitted before ids
    /// were kept.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_id: Option<String>,
}

/// Where a webhook delivery stands.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum DeliveryStatus {
    /// Not delivered yet: attempts go on.
    Pending,
    /// The receiver answered a `2xx`.
    Delivered,
    /// Given up: out of attempts or time, refused, or `410 Gone`.
    Failed,
}

/// One webhook delivery: the notification that the job reached `event`.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Delivery {
    pub event: JobState,
    pub status: DeliveryStatus,
    /// When the job reached the state (unix seconds). The payload is built
    /// from it, so every attempt sends the same body.
    pub at: u64,
    pub attempts: u32,
    /// While pending: when the next attempt is due (unix seconds).
    #[serde(default)]
    pub next_attempt_at: Option<u64>,
    /// Why the last attempt failed. Never contains the URL.
    #[serde(default)]
    pub last_error: Option<String>,
}

impl Manifest {
    pub fn is_expired(&self, now: u64) -> bool {
        self.expires_at.is_some_and(|t| t <= now)
    }

    /// Drop what a finished job never reads again: its inputs' and outputs'
    /// URLs (`url`, and a multipart output's part, completion and abort
    /// URLs) and its params, keeping the names. Its inputs were fetched, its
    /// outputs delivered or their aborts hold copies of their own, a finished
    /// job is never run again, nothing shows its params, and an idempotent
    /// replay compares names only (from the key's record). So none of it is
    /// in a later write of the manifest, or in `GET /jobs`' reads.
    pub fn forget_urls(&mut self) {
        for input in &mut self.inputs {
            input.url.clear();
        }
        for output in &mut self.outputs {
            output.url = None;
            output.multipart = None;
        }
        self.params = serde_json::Value::Null;
    }
}

/// A job, as the API shows it.
#[derive(Serialize, Debug)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
pub struct JobView {
    /// `{instance}.{uuid}`: the id says which instance owns the job.
    pub id: String,
    pub state: JobState,
    /// When the job was submitted (unix seconds).
    pub created_at: u64,
    /// When it began running (unix seconds); `null` until then, and again
    /// if a restart puts it back in the queue.
    pub started_at: Option<u64>,
    /// When it finished (unix seconds); `null` until then.
    pub finished_at: Option<u64>,
    /// When the job and its results are deleted (unix seconds); `null`
    /// until it finishes.
    pub expires_at: Option<u64>,
    /// While queued: its place in the queue, `1` for the next to run.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub queue_position: Option<usize>,
    /// The job's own timeout, if it was submitted with one (`timeout_secs`):
    /// how long it may take to fetch its inputs and run its command. A job
    /// without one has `JOB_TIMEOUT_SECS`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout_secs: Option<u64>,
    /// The labels it was submitted with, if any.
    #[serde(skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    #[cfg_attr(test, schemars(with = "crate::labels::LabelsSchema"))]
    pub labels: crate::labels::Labels,
    /// While running: what the job last wrote to `$JOB_PROGRESS`, read
    /// once a second. An object's typed fields are checked (`Progress`:
    /// one that isn't valid is left out), and with `done` and `total` the
    /// server works out `fraction`; everything else the job wrote is passed
    /// through as it is.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(test, schemars(with = "crate::progress::ProgressValue"))]
    pub progress: Option<serde_json::Value>,
    /// With `progress`: when it last changed (unix seconds), as the server
    /// saw it. A job whose progress stays the same for long is slow or
    /// stalled; one that keeps changing it is working.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub progress_updated_at: Option<u64>,
    /// A failed job: what went wrong, for people.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// A failed job's failure, if it has one: what went wrong, for programs.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failure: Option<Failure>,
    /// A succeeded job's results in the server's bucket, each with a
    /// presigned download URL. Only in `GET /jobs/{id}`.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub files: Vec<FileView>,
    /// Declared outputs uploaded to the caller's URLs (no download URL here).
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub delivered: Vec<FileEntry>,
    /// A failed job: each multipart output it didn't complete, and whether
    /// the server aborts its upload.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub aborts: Vec<AbortEntry>,
    /// A finished job's log (its stdout and stderr), presigned. Only in
    /// `GET /jobs/{id}`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub log_url: Option<String>,
    /// When the presigned URLs (`files[].url`, `log_url`) stop working
    /// (unix seconds). Get the job again for fresh ones.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub urls_expire_at: Option<u64>,
    /// The job's webhook signing secret (`whsec_…`). Only in the response to
    /// the submit that created the job (and its idempotent replays).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub callback_secret: Option<String>,
    /// With a `callback_url`: the states it is notified of.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub callback_events: Option<Vec<JobState>>,
    /// With a `callback_url`: each delivery so far (no URL).
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub deliveries: Vec<DeliveryView>,
    /// The id of the key the job's secret comes from, for the submit
    /// response's secret. Never sent.
    #[serde(skip)]
    pub callback_key_id: Option<String>,
}

/// A page of `GET /jobs?limit=…`: the caller's jobs, newest first.
#[derive(Serialize, Debug)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
pub struct JobPage {
    /// At most `limit` jobs, without presigned URLs.
    pub jobs: Vec<JobView>,
    /// Pass it as `cursor` (with the same `limit` and filters) for the next
    /// page; `null` on the last one. Opaque: its form may change. A next
    /// page may be empty.
    pub next_cursor: Option<String>,
}

/// One webhook delivery: the notification that the job reached `event`.
#[derive(Serialize, Debug)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
pub struct DeliveryView {
    /// The `webhook-id` header: stable across retries, for receivers to dedupe.
    pub id: String,
    pub event: JobState,
    pub status: DeliveryStatus,
    /// Attempts made so far.
    pub attempts: u32,
    /// While pending: when the next attempt is due (unix seconds).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_attempt_at: Option<u64>,
    /// Why the last attempt failed. Never contains the URL.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

/// A result in the server's bucket.
#[derive(Serialize, Debug)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
pub struct FileView {
    /// Its path under `$JOB_OUTPUT_DIR` (`a/b.txt`).
    pub name: String,
    /// In bytes.
    pub size: u64,
    /// A presigned download URL, until `urls_expire_at`.
    pub url: String,
}

/// A job id of `instance` in any form `uuid` parses (`{instance}.{uuid}`),
/// as the canonical id. Ids name directories and object keys, so nothing
/// else (another instance's id, a path) is an id here.
pub fn parse_id(instance: &str, raw: &str) -> Option<String> {
    let (owner, uuid) = raw.split_once('.')?;
    let uuid = uuid::Uuid::parse_str(uuid)
        .ok()
        .filter(|_| owner == instance)?;
    Some(format!("{instance}.{uuid}"))
}

/// Whether `id` is a canonical job id of `instance`, as the server creates
/// them. Checked wherever an id comes from outside the process (the API, the
/// bucket) before it names a directory or an object key.
pub fn is_id(instance: &str, id: &str) -> bool {
    parse_id(instance, id).is_some_and(|canonical| canonical == id)
}

pub fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

#[cfg(test)]
pub(crate) mod tests {
    /// A view with every field empty (a queued job created at 0).
    pub fn view() -> super::JobView {
        super::JobView {
            id: "test.00000000-0000-0000-0000-000000000000".into(),
            state: super::JobState::Queued,
            created_at: 0,
            started_at: None,
            finished_at: None,
            expires_at: None,
            queue_position: None,
            timeout_secs: None,
            labels: Default::default(),
            progress: None,
            progress_updated_at: None,
            error: None,
            failure: None,
            files: vec![],
            delivered: vec![],
            aborts: vec![],
            log_url: None,
            urls_expire_at: None,
            callback_secret: None,
            callback_events: None,
            deliveries: vec![],
            callback_key_id: None,
        }
    }
}

/// What `GET /readyz` answers: whether this instance can take jobs and
/// finish them now.
#[derive(Serialize, Debug, PartialEq)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
pub struct ReadyView {
    pub ready: bool,
    /// When not: why.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<ReadyReason>,
}

/// Why an instance isn't ready.
#[derive(Serialize, Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum ReadyReason {
    /// It is stopping (it was sent `SIGTERM`, `SIGINT` or `SIGQUIT`, or is
    /// shutting down).
    Draining,
    /// Its scratch dir (`SCRATCH_DIR`) is missing, or isn't a directory.
    ScratchMissing,
    /// Its scratch dir isn't writable.
    ScratchNotWritable,
    /// Its object store didn't answer (a network error, a `5xx` or `429`,
    /// no answer in 5 s).
    StoreUnreachable,
    /// Its object store answered, but didn't take a write.
    StoreRefused,
}

/// What `GET /status` returns: enough for a client to pick the least busy
/// instance from a list.
#[derive(Serialize, Debug)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
pub struct StatusView {
    /// The instance's id (`INSTANCE_ID`), the first part of its job ids.
    pub instance: String,
    /// Jobs that can run at once.
    pub slots: usize,
    /// Jobs running now (or uploading their results).
    pub running: usize,
    /// Jobs waiting for a slot.
    pub queued: usize,
    /// Queued jobs accepted beyond the running ones before `POST /jobs` says 503.
    pub max_queued: usize,
    /// `JOB_MODE=worker`: workers loaded and waiting for a job.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idle_workers: Option<usize>,
}
