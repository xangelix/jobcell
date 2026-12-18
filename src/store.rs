//! The bucket *is* the database:
//!
//! ```text
//! jobs/{instance}/{tenant}/{job_id}/manifest.json   job state (written on every transition)
//! jobs/{instance}/{tenant}/{job_id}/files/{name}    result files (uploaded before the final manifest)
//! jobs/{instance}/{tenant}/{job_id}/job.log         stdout+stderr of the job command
//! keys/{instance}/{tenant}/{sha256(key)}.json        Idempotency-Key -> job id
//! health/{instance}                                  the readiness probe's write
//! ```
//!
//! A result or log larger than the part size goes up as a multipart upload;
//! an incomplete one under `jobs/{instance}/` that this process doesn't own
//! (a crash's, or a cancelled job's) is aborted by [`Store::abort_stale_uploads`].
//!
//! Everything an instance owns sits under its own `{instance}` segment, so
//! several instances can share a bucket without seeing each other's jobs.
//!
//! A job's result files sit under its own prefix, and their names are the
//! job's to choose, so a key is a manifest only at exactly
//! `jobs/{instance}/{tenant}/{job_id}/manifest.json`, with a valid tenant and
//! job id ([`Store::manifest_key_parts`]), and a manifest is believed only if
//! it names the tenant and job its key does. Callers build keys only from
//! validated ids ([`crate::job::is_id`]).

use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::config::Config;
use crate::job::Manifest;
pub use crate::s3::{Error as S3Error, Object};

pub type Result<T> = std::result::Result<T, S3Error>;

const OCTET: &str = "application/octet-stream";
const JSON: &str = "application/json";
/// Manifest writes in flight at once, across all jobs: each holds one
/// serialized copy of its manifest (at most about the body limit) from
/// before it is made until its PUT is done, so there are at most this many
/// such copies at a time, whatever the jobs and webhooks are doing.
const MANIFEST_WRITES: usize = 4;

/// What an `Idempotency-Key` maps to (`keys/.../{hash}.json`).
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct KeyRecord {
    pub job_id: String,
    /// SHA-256 (hex) of the request's params and input names: a key reused
    /// for a different request is refused rather than silently replayed.
    pub fingerprint: String,
}

#[derive(Clone)]
pub struct Store {
    s3: Arc<crate::s3::Client>,
    instance: String,
    manifest_writes: Arc<tokio::sync::Semaphore>,
}

impl Store {
    pub fn new(cfg: &Config) -> std::result::Result<Self, String> {
        let s3 = crate::s3::Client::new(
            &cfg.s3_endpoint,
            &cfg.s3_public_endpoint,
            &cfg.s3_bucket,
            &cfg.s3_region,
            (&cfg.s3_access_key, &cfg.s3_secret_key),
            crate::s3::Parts {
                size: cfg.s3_part_size,
                concurrency: cfg.upload_concurrency,
                idle: cfg.upload_idle_timeout,
            },
        )?;
        Ok(Store {
            s3: Arc::new(s3),
            instance: cfg.instance.clone(),
            manifest_writes: Arc::new(tokio::sync::Semaphore::new(MANIFEST_WRITES)),
        })
    }

    /// `jobs/{instance}/`: every job this instance owns.
    pub fn jobs_root(&self) -> String {
        format!("jobs/{}/", self.instance)
    }
    pub fn job_prefix(&self, tenant: &str, id: &str) -> String {
        format!("jobs/{}/{tenant}/{id}/", self.instance)
    }
    pub fn manifest_key(&self, tenant: &str, id: &str) -> String {
        format!("{}manifest.json", self.job_prefix(tenant, id))
    }
    pub fn file_key(&self, tenant: &str, id: &str, name: &str) -> String {
        format!("{}files/{name}", self.job_prefix(tenant, id))
    }
    pub fn log_key(&self, tenant: &str, id: &str) -> String {
        format!("{}job.log", self.job_prefix(tenant, id))
    }
    fn key_record_key(&self, tenant: &str, key_hash: &str) -> String {
        format!("keys/{}/{tenant}/{key_hash}.json", self.instance)
    }

    /// The tenant and job id of a manifest key: `key` must be exactly
    /// `jobs/{instance}/{tenant}/{id}/manifest.json`, with a valid tenant name
    /// and a canonical job id of this instance. Anything else under the
    /// prefix, such as a result file named `manifest.json`, is not a manifest.
    pub fn manifest_key_parts<'k>(&self, key: &'k str) -> Option<(&'k str, &'k str)> {
        self.job_key_parts(key)
            .filter(|(_, _, rest)| *rest == "manifest.json")
            .map(|(tenant, id, _)| (tenant, id))
    }

    /// `jobs/{instance}/{tenant}/{id}/{rest}` as (tenant, id, rest), for a
    /// valid tenant and a canonical job id of this instance.
    pub fn job_key_parts<'k>(&self, key: &'k str) -> Option<(&'k str, &'k str, &'k str)> {
        let rest = key.strip_prefix(&self.jobs_root())?;
        let mut parts = rest.splitn(3, '/');
        let (tenant, id, rest) = (parts.next()?, parts.next()?, parts.next()?);
        let valid = crate::config::valid_tenant(tenant) && crate::job::is_id(&self.instance, id);
        valid.then_some((tenant, id, rest))
    }

    /// The readiness probe's object, `health/{instance}`: one per instance,
    /// rewritten in place.
    fn probe_key(&self) -> String {
        format!("health/{}", self.instance)
    }

    /// Whether the bucket takes a write now (`GET /readyz`): the probe's
    /// object, rewritten.
    pub async fn probe(&self) -> Result<()> {
        self.s3
            .put_bytes(&self.probe_key(), b"ready\n".to_vec(), OCTET)
            .await
    }

    /// Check the bucket is reachable, creating it if it doesn't exist.
    pub async fn ensure_bucket(&self) -> Result<()> {
        match self.s3.check_bucket().await {
            Err(S3Error::Status(status, _)) if status == reqwest::StatusCode::NOT_FOUND => {
                tracing::info!("creating the bucket");
                self.s3.create_bucket().await?;
                self.s3.check_bucket().await
            }
            other => other,
        }
    }

    pub async fn put_manifest(&self, m: &Manifest) -> Result<()> {
        self.put_manifest_with(&m.tenant, &m.id, || {
            serde_json::to_vec(m).expect("manifest serializes")
        })
        .await
    }

    /// Write a manifest that `serialize` makes once it is this write's turn
    /// (`MANIFEST_WRITES` at a time).
    pub async fn put_manifest_with(
        &self,
        tenant: &str,
        id: &str,
        serialize: impl FnOnce() -> Vec<u8>,
    ) -> Result<()> {
        let _turn = self
            .manifest_writes
            .acquire()
            .await
            .expect("the semaphore is never closed");
        let body = serialize();
        self.s3
            .put_bytes(&self.manifest_key(tenant, id), body, JSON)
            .await
    }

    /// The job's manifest, if it has one that names this tenant and job.
    pub async fn get_manifest(&self, tenant: &str, id: &str) -> Result<Option<Manifest>> {
        if !crate::job::is_id(&self.instance, id) {
            return Ok(None);
        }
        let key = self.manifest_key(tenant, id);
        let Some(bytes) = self.s3.get(&key).await? else {
            return Ok(None);
        };
        match serde_json::from_slice::<Manifest>(&bytes) {
            Ok(m) if m.tenant == tenant && m.id == id => Ok(Some(m)),
            Ok(_) => {
                tracing::warn!(key, "manifest names another job; ignored");
                Ok(None)
            }
            Err(e) => {
                tracing::warn!(key, "corrupt manifest: {e}");
                Ok(None)
            }
        }
    }

    pub async fn get_key_record(&self, tenant: &str, key_hash: &str) -> Result<Option<KeyRecord>> {
        let bytes = self.s3.get(&self.key_record_key(tenant, key_hash)).await?;
        Ok(bytes.and_then(|b| serde_json::from_slice(&b).ok()))
    }

    pub async fn put_key_record(
        &self,
        tenant: &str,
        key_hash: &str,
        record: &KeyRecord,
    ) -> Result<()> {
        let body = serde_json::to_vec(record).expect("key record serializes");
        self.s3
            .put_bytes(&self.key_record_key(tenant, key_hash), body, JSON)
            .await
    }

    /// Drop a key's mapping if it still points at `job_id` (a newer job may
    /// have taken the key over since).
    pub async fn drop_key_record(&self, tenant: &str, key_hash: &str, job_id: &str) -> Result<()> {
        if let Some(record) = self.get_key_record(tenant, key_hash).await?
            && record.job_id == job_id
        {
            self.s3
                .delete(&self.key_record_key(tenant, key_hash))
                .await?;
        }
        Ok(())
    }

    pub async fn list(&self, prefix: &str) -> Result<Vec<Object>> {
        self.s3.list(prefix).await
    }

    /// Delete everything under a prefix. Deletes the manifest LAST so a partially
    /// deleted job still has a manifest and is retried by the next janitor sweep.
    pub async fn delete_prefix(&self, prefix: &str) -> Result<()> {
        let mut keys: Vec<String> = self
            .list(prefix)
            .await?
            .into_iter()
            .map(|o| o.key)
            .collect();
        keys.sort_by_key(|k| k.ends_with("/manifest.json"));
        for key in keys {
            self.s3.delete(&key).await?;
        }
        Ok(())
    }

    /// Delete everything of a job except its manifest (a cancelled job
    /// whose webhooks are still being delivered). Only the manifest's own
    /// key is kept: a result file named `manifest.json` goes too.
    pub async fn delete_all_but_manifest(&self, tenant: &str, id: &str) -> Result<()> {
        let manifest = self.manifest_key(tenant, id);
        for obj in self.list(&self.job_prefix(tenant, id)).await? {
            if obj.key != manifest {
                self.s3.delete(&obj.key).await?;
            }
        }
        Ok(())
    }

    pub fn presign_get(&self, key: &str, secs: u32) -> String {
        self.s3.presign_get(key, secs)
    }

    /// Upload an open local file, from its start: one PUT up to the part
    /// size, a multipart upload above it (at most 5 TiB).
    pub async fn upload_file(&self, file: std::fs::File, key: &str) -> Result<u64> {
        self.s3.put_file(key, file, OCTET).await
    }

    /// Abort this instance's incomplete multipart uploads that no upload in
    /// this process owns (all of them at startup): only at keys the server
    /// writes, under its own `jobs/{instance}/`. Returns how many.
    pub async fn abort_stale_uploads(&self) -> Result<usize> {
        self.s3
            .abort_stale_uploads(&self.jobs_root(), |key| self.job_key_parts(key).is_some())
            .await
    }
}

#[cfg(test)]
impl Store {
    /// See [`crate::s3::Client::after_hashing`].
    pub fn after_hashing(&self, f: impl Fn(&str) + Send + Sync + 'static) {
        self.s3.after_hashing(f);
    }

    /// The incomplete multipart uploads under `prefix`.
    pub async fn uploads(&self, prefix: &str) -> Result<Vec<crate::s3::Upload>> {
        self.s3.list_uploads(prefix, 1000).await
    }

    /// The object's bytes, if there is one.
    pub async fn object(&self, key: &str) -> Result<Option<Vec<u8>>> {
        self.s3.get(key).await
    }
}
