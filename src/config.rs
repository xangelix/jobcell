//! All configuration comes from environment variables. No config files, no database.

use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Duration;

#[derive(Clone)]
pub struct Config {
    /// This instance's name. It prefixes every object key and job id, so
    /// several instances can share one bucket and any job id names its owner.
    pub instance: String,
    pub listen: String,
    pub http_workers: usize,
    /// sha256(api_key) -> tenant name. Keys are never stored or compared in plaintext.
    pub api_keys: HashMap<[u8; 32], String>,

    pub s3_endpoint: String,
    /// Endpoint the *client* can reach. Presigned URLs embed (and sign) the host,
    /// so they must be generated against the public address, not `http://rustfs:9000`.
    pub s3_public_endpoint: String,
    pub s3_region: String,
    pub s3_bucket: String,
    pub s3_access_key: String,
    pub s3_secret_key: String,
    /// `S3_PART_SIZE_MIB`, in bytes: results and logs larger than this go up
    /// in parts of at least this size (more for files past 10,000 of them).
    pub s3_part_size: u64,
    /// Parts of one file uploaded at once, to the server's bucket or to an
    /// output's presigned part URLs.
    pub upload_concurrency: usize,
    /// The longest an upload request (or any request to the server's
    /// bucket) may go without sending or receiving a byte.
    pub upload_idle_timeout: Duration,

    pub scratch_dir: PathBuf,
    pub job_command: PathBuf,
    /// One process per job, or long-lived workers that take jobs over stdin.
    pub job_mode: JobMode,
    /// How long a worker may take to say it's ready (model downloads included).
    pub worker_ready_timeout: Duration,
    /// `JOB_USER`: run jobs as this user and group instead of the server's
    /// own (see `isolation.rs`).
    pub job_user: Option<crate::isolation::JobUser>,
    /// `JOB_USER=server`: jobs run as the server's own user, as without
    /// `JOB_USER`, but by the operator's explicit choice.
    pub jobs_as_server: bool,
    pub max_concurrent_jobs: usize,
    pub max_queued_jobs: usize,
    /// `MAX_QUEUED_JOBS_PER_TENANT`: the most jobs one tenant may have
    /// waiting for a slot (`None`: no cap of its own, only
    /// `MAX_QUEUED_JOBS`).
    pub max_queued_jobs_per_tenant: Option<usize>,
    pub max_attempts: u32,
    pub job_timeout: Duration,
    /// The upload phase's own deadline (results, logs aside, and declared
    /// outputs), after the command: `UPLOAD_TIMEOUT_SECS`, by default
    /// `JOB_TIMEOUT_SECS`.
    pub upload_timeout: Duration,
    /// `LOG_MAX_BYTES`: a longer log is uploaded as its first and last
    /// halves of this, with a note of what was left out.
    pub log_max_bytes: u64,
    pub max_params_bytes: usize,

    /// Inputs per job (`inputs` on submit), each fetched by URL before the job runs.
    pub max_inputs: usize,
    /// Total bytes one job may fetch. 0 = no limit.
    pub max_input_bytes: u64,
    /// Allow input URLs that resolve to loopback, private or link-local
    /// addresses. Off by default: a tenant shouldn't be able to make the
    /// server fetch from its own network (cloud metadata endpoints, ...).
    pub input_allow_private: bool,
    /// Part URLs one job's outputs may give, all of them together.
    pub max_output_parts: usize,

    pub result_ttl: Duration,
    pub presign_ttl: Duration,
    pub janitor_interval: Duration,
    pub max_wait: Duration,

    /// `OPENAPI_ENDPOINT`: who may `GET /openapi.json`, if anyone.
    pub openapi_endpoint: Endpoint,
    /// `METRICS_ENDPOINT`: who may `GET /metrics`, if anyone.
    pub metrics_endpoint: Endpoint,

    /// How long `GET /readyz` reuses its last check of the object store
    /// (not a setting: [`READY_CACHE`]; tests make it shorter).
    pub ready_cache: Duration,

    /// Webhooks (`callback_url` on submit). `None` unless `CALLBACK_KEY_FILE`
    /// is set: without a signing key, a `callback_url` is refused.
    pub webhooks: Option<Webhooks>,
}

/// Webhook settings (see `webhook.rs`).
#[derive(Clone)]
pub struct Webhooks {
    /// The server key every job's signing secret is derived from.
    pub key: crate::webhook::ServerKey,
    /// During a rotation, the key before it (`CALLBACK_KEY_FILE_PREVIOUS`):
    /// jobs submitted under it keep their secret, and every delivery is
    /// signed with both.
    pub previous: Option<crate::webhook::ServerKey>,
    /// Where callbacks may go besides public addresses.
    pub targets: crate::webhook::Targets,
    /// Attempts per delivery before it is given up.
    pub max_attempts: u32,
    /// How long after the job reached the state a delivery is still tried.
    pub max_age: Duration,
    /// Bound on one delivery request, connect to last response byte.
    pub timeout: Duration,
    /// Finished or cancelled jobs whose webhooks are still being delivered,
    /// at most: `CALLBACK_MAX_PENDING` (`None`: `MAX_QUEUED_JOBS` +
    /// `MAX_CONCURRENT_JOBS`) in all, and `CALLBACK_MAX_PENDING_PER_TENANT`
    /// (`None`: half of that) per tenant.
    pub max_pending: Option<usize>,
    pub max_pending_per_tenant: Option<usize>,
}

/// How long `GET /readyz` reuses its last check of the object store, so
/// that probes, however often they come, write to it at most once in this.
pub const READY_CACHE: Duration = Duration::from_secs(10);

/// The shortest webhook key accepted, in bytes (`openssl rand -hex 32` gives 64).
const MIN_KEY_BYTES: usize = 32;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JobMode {
    /// `JOB_COMMAND` runs once per job (the default).
    Oneshot,
    /// `MAX_CONCURRENT_JOBS` persistent `JOB_COMMAND` processes (see `worker.rs`).
    Worker,
}

/// Who may get a route only some servers serve: `OPENAPI_ENDPOINT` (`GET
/// /openapi.json`, the API's OpenAPI document) and `METRICS_ENDPOINT`
/// (`GET /metrics`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Endpoint {
    /// `auth` (the default): callers with an API key, checked as on every
    /// other keyed route.
    Auth,
    /// `public`: anyone who reaches the port, without a key.
    Public,
    /// `off`: no one. The server has no such route, and answers the path as
    /// it answers any path it doesn't know.
    Off,
}

impl Endpoint {
    /// The setting `name`, from its value (`None` when unset or empty).
    pub fn parse(name: &str, raw: Option<&str>) -> Result<Self, String> {
        match raw.map(str::trim) {
            None | Some("auth") => Ok(Endpoint::Auth),
            Some("public") => Ok(Endpoint::Public),
            Some("off") => Ok(Endpoint::Off),
            Some(other) => Err(format!("{name} must be auth, public or off, got {other:?}")),
        }
    }

    /// Whether the server has the route at all.
    pub fn served(self) -> bool {
        self != Endpoint::Off
    }
}

fn var(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.trim().is_empty())
}

fn req(name: &str) -> Result<String, String> {
    var(name).ok_or_else(|| format!("missing required env var {name}"))
}

fn flag(name: &str, default: bool) -> Result<bool, String> {
    match var(name).as_deref().map(str::trim) {
        None => Ok(default),
        Some("1" | "true" | "yes" | "on") => Ok(true),
        Some("0" | "false" | "no" | "off") => Ok(false),
        Some(v) => Err(format!("invalid boolean in {name}: {v:?}")),
    }
}

/// Instance names end up in object keys and job ids (`{instance}.{uuid}`).
fn instance_name(raw: &str) -> Result<String, String> {
    let ok = !raw.is_empty()
        && raw.len() <= 32
        && raw
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
    if ok {
        Ok(raw.to_string())
    } else {
        Err(format!(
            "invalid INSTANCE_ID {raw:?} (use [A-Za-z0-9_-], max 32)"
        ))
    }
}

fn num<T: std::str::FromStr>(name: &str, default: T) -> Result<T, String> {
    match var(name) {
        None => Ok(default),
        Some(v) => v
            .trim()
            .parse()
            .map_err(|_| format!("invalid number in {name}: {v:?}")),
    }
}

/// Tenant names end up in object keys and paths: `[A-Za-z0-9_-]`, 1 to 64.
pub fn valid_tenant(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// `S3_PART_SIZE_MIB` in bytes: S3's parts are 5 MiB to 5 GiB.
fn part_size_mib(mib: u64) -> Result<u64, String> {
    if (5..=5120).contains(&mib) {
        Ok(mib * crate::multipart::MIB)
    } else {
        Err(format!(
            "S3_PART_SIZE_MIB must be 5 to 5120 (5 MiB to 5 GiB), got {mib}"
        ))
    }
}

/// `MAX_OUTPUT_PARTS`: an upload has at most 10,000 parts.
fn max_output_parts(n: usize) -> Result<usize, String> {
    if (1..=crate::multipart::MAX_PARTS as usize).contains(&n) {
        Ok(n)
    } else {
        Err(format!("MAX_OUTPUT_PARTS must be 1 to 10000, got {n}"))
    }
}

/// `MAX_QUEUED_JOBS_PER_TENANT`: at least 1, if set (unset is no cap).
fn per_tenant_cap(n: Option<usize>) -> Result<Option<usize>, String> {
    match n {
        Some(0) => {
            Err("MAX_QUEUED_JOBS_PER_TENANT must be at least 1 (unset it for no cap)".into())
        }
        n => Ok(n),
    }
}

/// A number, if the variable is set.
fn opt_num<T: std::str::FromStr>(name: &str) -> Result<Option<T>, String> {
    var(name)
        .map(|v| {
            v.trim()
                .parse()
                .map_err(|_| format!("invalid number in {name}: {v:?}"))
        })
        .transpose()
}

pub fn hash_key(key: &str) -> [u8; 32] {
    let digest = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, key.as_bytes());
    digest.as_ref().try_into().expect("SHA-256 is 32 bytes")
}

/// `API_KEYS="alice:longrandomkey1,bob:longrandomkey2"`.
/// Tenant names end up in object keys (and therefore in presigned URLs), so they
/// are restricted to a safe charset and must NOT be secret.
fn parse_api_keys(raw: &str) -> Result<HashMap<[u8; 32], String>, String> {
    let mut map = HashMap::new();
    for entry in raw
        .split([',', '\n'])
        .map(str::trim)
        .filter(|e| !e.is_empty())
    {
        let (tenant, key) = entry
            .split_once(':')
            .ok_or_else(|| format!("API_KEYS entry must be tenant:key, got {entry:?}"))?;
        let (tenant, key) = (tenant.trim(), key.trim());
        if !valid_tenant(tenant) {
            return Err(format!(
                "invalid tenant name {tenant:?} (use [A-Za-z0-9_-], max 64)"
            ));
        }
        if key.len() < 16 {
            return Err(format!(
                "API key for tenant {tenant:?} is shorter than 16 chars"
            ));
        }
        if map.insert(hash_key(key), tenant.to_string()).is_some() {
            return Err(format!("duplicate API key (tenant {tenant:?})"));
        }
    }
    if map.is_empty() {
        return Err("API_KEYS is empty".into());
    }
    Ok(map)
}

/// A webhook key from the file the variable `name` names, if it is set. The
/// file holds the key as text (surrounding whitespace is ignored); its bytes
/// are the HKDF input, and only HKDF's extracted key is kept in memory. With
/// `JOB_USER`, the file must not be readable by the job's user.
fn read_key(
    name: &str,
    job_user: Option<crate::isolation::JobUser>,
) -> Result<Option<crate::webhook::ServerKey>, String> {
    var(name)
        .map(|path| read_key_file(name, &path, job_user))
        .transpose()
}

/// The key in the file at `path` (named by the variable `name`, for errors):
/// see [`read_key`].
pub(crate) fn read_key_file(
    name: &str,
    path: &str,
    job_user: Option<crate::isolation::JobUser>,
) -> Result<crate::webhook::ServerKey, String> {
    let file = std::fs::File::open(path).map_err(|e| format!("{name} {path}: {e}"))?;
    if let Some(user) = job_user {
        crate::isolation::check_private_file(&file, std::path::Path::new(path), user)
            .map_err(|e| format!("{name} {path}: {e}"))?;
    }
    let mut raw = Vec::new();
    std::io::Read::read_to_end(&mut &file, &mut raw).map_err(|e| format!("{name} {path}: {e}"))?;
    let key = raw.trim_ascii();
    if key.len() < MIN_KEY_BYTES {
        return Err(format!(
            "{name} {path}: the key must be at least {MIN_KEY_BYTES} bytes \
             (generate one with `openssl rand -hex 32`)"
        ));
    }
    let key = crate::webhook::ServerKey::new(key);
    // The raw bytes are not needed again.
    crate::webhook::wipe(&mut raw);
    Ok(key)
}

/// The webhook settings, if `CALLBACK_KEY_FILE` names a key (see
/// [`read_key`]).
fn webhooks(job_user: Option<crate::isolation::JobUser>) -> Result<Option<Webhooks>, String> {
    // Parsed even without a key, so a typo fails at startup either way.
    let targets = crate::webhook::Targets::parse(
        var("CALLBACK_ALLOW").as_deref().unwrap_or(""),
        flag("CALLBACK_ALLOW_HTTP", false)?,
    )
    .map_err(|e| format!("CALLBACK_ALLOW: {e}"))?;
    let max_attempts = num("CALLBACK_MAX_ATTEMPTS", 25u32)?.max(1);
    let max_age = Duration::from_secs(num("CALLBACK_MAX_AGE_SECS", 24 * 3600)?);
    let timeout = Duration::from_secs(num("CALLBACK_TIMEOUT_SECS", 15)?.clamp(1, 300));
    let max_pending = opt_num::<usize>("CALLBACK_MAX_PENDING")?.map(|n| n.max(1));
    let max_pending_per_tenant =
        opt_num::<usize>("CALLBACK_MAX_PENDING_PER_TENANT")?.map(|n| n.max(1));
    let previous = read_key("CALLBACK_KEY_FILE_PREVIOUS", job_user)?;
    let Some(key) = read_key("CALLBACK_KEY_FILE", job_user)? else {
        if previous.is_some() {
            return Err("CALLBACK_KEY_FILE_PREVIOUS needs CALLBACK_KEY_FILE".into());
        }
        return Ok(None);
    };
    if previous.as_ref().is_some_and(|p| p.id() == key.id()) {
        return Err("CALLBACK_KEY_FILE_PREVIOUS holds the same key as CALLBACK_KEY_FILE".into());
    }
    Ok(Some(Webhooks {
        key,
        previous,
        targets,
        max_attempts,
        max_age,
        timeout,
        max_pending,
        max_pending_per_tenant,
    }))
}

impl Config {
    pub fn from_env() -> Result<Self, String> {
        let s3_endpoint = req("S3_ENDPOINT")?;
        let result_ttl = Duration::from_secs(num("RESULT_TTL_SECS", 3 * 24 * 3600)?);
        let job_timeout = num("JOB_TIMEOUT_SECS", 9 * 3600)?;
        let (job_user, jobs_as_server) =
            crate::isolation::job_user_setting(var("JOB_USER").as_deref())?;
        let cfg = Config {
            instance: instance_name(var("INSTANCE_ID").as_deref().unwrap_or("default"))?,
            listen: var("LISTEN_ADDR").unwrap_or_else(|| "0.0.0.0:8080".into()),
            http_workers: num("HTTP_WORKERS", 2)?.max(1),
            api_keys: parse_api_keys(&req("API_KEYS")?)?,
            s3_public_endpoint: var("S3_PUBLIC_ENDPOINT").unwrap_or_else(|| s3_endpoint.clone()),
            s3_endpoint,
            s3_region: var("S3_REGION").unwrap_or_else(|| "us-east-1".into()),
            s3_bucket: var("S3_BUCKET").unwrap_or_else(|| "jobcell".into()),
            s3_access_key: req("S3_ACCESS_KEY")?,
            s3_secret_key: req("S3_SECRET_KEY")?,
            s3_part_size: part_size_mib(num("S3_PART_SIZE_MIB", 64)?)?,
            upload_concurrency: num("UPLOAD_CONCURRENCY", 4)?.max(1),
            upload_idle_timeout: Duration::from_secs(num("UPLOAD_IDLE_TIMEOUT_SECS", 60)?.max(1)),

            scratch_dir: var("SCRATCH_DIR")
                .unwrap_or_else(|| "/scratch".into())
                .into(),
            job_command: req("JOB_COMMAND")?.into(),
            job_mode: match var("JOB_MODE").as_deref().map(str::trim) {
                None | Some("oneshot") => JobMode::Oneshot,
                Some("worker") => JobMode::Worker,
                Some(other) => {
                    return Err(format!("JOB_MODE must be oneshot or worker, got {other:?}"));
                }
            },
            worker_ready_timeout: Duration::from_secs(num("WORKER_READY_TIMEOUT_SECS", 1800)?),
            job_user,
            jobs_as_server,
            max_concurrent_jobs: num("MAX_CONCURRENT_JOBS", 2)?.max(1),
            max_queued_jobs: num("MAX_QUEUED_JOBS", 100)?,
            max_queued_jobs_per_tenant: per_tenant_cap(opt_num("MAX_QUEUED_JOBS_PER_TENANT")?)?,
            max_attempts: num("MAX_ATTEMPTS", 3)?.max(1),
            job_timeout: Duration::from_secs(job_timeout),
            upload_timeout: Duration::from_secs(num("UPLOAD_TIMEOUT_SECS", job_timeout)?.max(1)),
            log_max_bytes: num("LOG_MAX_BYTES", 64 * 1024 * 1024u64)?.max(64 * 1024),
            max_params_bytes: num("MAX_PARAMS_BYTES", 64 * 1024)?,

            max_inputs: num("MAX_INPUTS", 16)?,
            max_input_bytes: num("MAX_INPUT_BYTES", 64 * 1024 * 1024 * 1024u64)?,
            input_allow_private: flag("INPUT_ALLOW_PRIVATE", false)?,
            max_output_parts: max_output_parts(num("MAX_OUTPUT_PARTS", 1000)?)?,

            result_ttl,
            presign_ttl: Duration::from_secs(num("PRESIGN_TTL_SECS", 3600)?),
            janitor_interval: Duration::from_secs(num("JANITOR_INTERVAL_SECS", 900)?.max(10)),
            max_wait: Duration::from_secs(num("MAX_WAIT_SECS", 60)?),

            openapi_endpoint: Endpoint::parse(
                "OPENAPI_ENDPOINT",
                var("OPENAPI_ENDPOINT").as_deref(),
            )?,
            metrics_endpoint: Endpoint::parse(
                "METRICS_ENDPOINT",
                var("METRICS_ENDPOINT").as_deref(),
            )?,
            ready_cache: READY_CACHE,

            webhooks: webhooks(job_user)?,
        };
        if cfg.presign_ttl.as_secs() > 7 * 24 * 3600 {
            return Err("PRESIGN_TTL_SECS cannot exceed 7 days (SigV4 limit)".into());
        }
        Ok(cfg)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn part_settings_stay_within_s3_s_bounds() {
        assert_eq!(part_size_mib(64), Ok(64 * 1024 * 1024));
        assert_eq!(part_size_mib(5), Ok(5 * 1024 * 1024));
        assert_eq!(part_size_mib(5120), Ok(5 * 1024 * 1024 * 1024));
        assert!(
            part_size_mib(4).is_err() && part_size_mib(5121).is_err() && part_size_mib(0).is_err()
        );
        assert_eq!(max_output_parts(1), Ok(1));
        assert_eq!(max_output_parts(10_000), Ok(10_000));
        assert!(max_output_parts(0).is_err() && max_output_parts(10_001).is_err());
    }

    #[test]
    fn the_per_tenant_cap_is_at_least_one_or_none() {
        assert_eq!(per_tenant_cap(None), Ok(None));
        assert_eq!(per_tenant_cap(Some(1)), Ok(Some(1)));
        assert_eq!(per_tenant_cap(Some(50)), Ok(Some(50)));
        assert!(per_tenant_cap(Some(0)).is_err());
    }

    #[test]
    fn an_endpoint_setting_is_auth_public_or_off() {
        use Endpoint::{Auth, Off, Public};
        for name in ["OPENAPI_ENDPOINT", "METRICS_ENDPOINT"] {
            // Unset (or empty, which `var` reads as unset): a key is needed.
            assert_eq!(Endpoint::parse(name, None), Ok(Auth));
            for (raw, want) in [
                ("auth", Auth),
                ("public", Public),
                ("off", Off),
                (" off ", Off),
            ] {
                assert_eq!(Endpoint::parse(name, Some(raw)), Ok(want), "{raw:?}");
            }
            // Anything else refuses to start, naming the setting and its values.
            for raw in ["Public", "none", "true", "keyed"] {
                assert_eq!(
                    Endpoint::parse(name, Some(raw)),
                    Err(format!("{name} must be auth, public or off, got {raw:?}")),
                );
            }
        }
        assert!(Auth.served() && Public.served() && !Off.served());
    }
}
