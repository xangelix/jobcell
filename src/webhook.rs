//! Webhooks: with a `callback_url` on submit, jobcell POSTs a signed
//! notification each time the job reaches a state the caller asked about.
//!
//! - **Format: Standard Webhooks** (standardwebhooks.com). The headers are
//!   `webhook-id`, `webhook-timestamp` and `webhook-signature: v1,<base64>`,
//!   the HMAC-SHA256 of `id.timestamp.body` under the job's secret, so stock
//!   receiver code verifies them.
//! - **Secrets.** A job's secret is `HKDF-SHA256(server key, salt =
//!   "jobcell webhook v1", info = job id)`. The caller gets it once, as
//!   `whsec_<base64>`, in the submit response. It is never stored: every
//!   delivery derives it again, so deliveries survive restarts with no secret
//!   in the bucket. The job's manifest names its key by a public id instead.
//!   During a rotation (`CALLBACK_KEY_FILE_PREVIOUS`), every delivery is
//!   signed with both keys' secrets, the job's own first, and an idempotent
//!   replay returns the secret of the job's own key.
//! - **Delivery** (driven by `engine.rs`): at least once, in state order per
//!   job, by the instance that owns the job. Pending deliveries live in the
//!   job's manifest and resume after a restart. The `webhook-id` is stable
//!   per (job, state), so receivers can dedupe. A 2xx is delivered, `410
//!   Gone` stops the job's deliveries, and anything else is retried with
//!   exponential backoff and jitter, up to `CALLBACK_MAX_ATTEMPTS` attempts
//!   and `CALLBACK_MAX_AGE_SECS` after the state was reached. Delivery never
//!   changes the job's own outcome.
//! - **Targets.** Stricter than input URLs: https only, no credentials in the
//!   URL, no redirects, no proxies, and connections only to the public
//!   addresses (`fetch::is_public`, the check input fetching uses too) that
//!   were checked when the name was resolved. Internal
//!   receivers need `CALLBACK_ALLOW` (CIDRs and host names); plain http goes
//!   only to those, and only with `CALLBACK_ALLOW_HTTP=true`. A URL is checked
//!   at submit and again before every attempt, and never appears in errors or
//!   logs (its path or query may hold a token).

use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;

use aws_lc_rs::{hkdf, hmac};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use reqwest::{StatusCode, Url};
use serde::Serialize;

use crate::fetch::{self, AddrPolicy, GuardedResolver};
use crate::job::{Callback, Delivery, DeliveryStatus, JobState, Manifest};

/// HKDF's salt: separates jobcell's webhook secrets from anything else the
/// same key might be used for.
const SALT: &[u8] = b"jobcell webhook v1";
/// Bytes in a job's secret.
const SECRET_LEN: usize = 32;
/// The longest `callback_url` accepted.
pub const MAX_URL_BYTES: usize = 2048;
/// The most of a response body read (and thrown away) before the connection is dropped.
const RESPONSE_DRAIN_BYTES: usize = 64 * 1024;
/// The longest error text kept for a delivery.
const MAX_ERROR_CHARS: usize = 300;
/// The first retry waits about this long; each later one doubles it...
const RETRY_BASE_SECS: u64 = 10;
/// ...up to this.
const RETRY_CAP_SECS: u64 = 2 * 3600;

// ------------------------------------------------------------------ secrets

/// HKDF `info` for a key's id. A job id (`{instance}.{uuid}`) never equals it.
const KEY_ID_INFO: &[u8] = b"jobcell key id";

/// The server's webhook key. Only HKDF's extracted key is kept, and a
/// public id for it.
#[derive(Clone)]
pub struct ServerKey {
    prk: Arc<hkdf::Prk>,
    id: String,
}

/// An HKDF output length in bytes.
struct Len(usize);

impl hkdf::KeyType for Len {
    fn len(&self) -> usize {
        self.0
    }
}

impl ServerKey {
    pub fn new(key: &[u8]) -> Self {
        let prk = hkdf::Salt::new(hkdf::HKDF_SHA256, SALT).extract(key);
        let mut id = [0u8; 8];
        prk.expand(&[KEY_ID_INFO], Len(id.len()))
            .and_then(|okm| okm.fill(&mut id))
            .expect("8 bytes is a valid HKDF-SHA256 length");
        ServerKey {
            prk: Arc::new(prk),
            id: hex::encode(id),
        }
    }

    /// The key's id: 16 hex digits, from HKDF with its own `info`, so it
    /// tells nothing about the key or any job's secret. Kept in each job's
    /// manifest to name the key its secret came from.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// The job's signing secret: HKDF-SHA256's expand step, with the job id
    /// as `info`.
    pub fn job_secret(&self, job_id: &str) -> JobSecret {
        let info = [job_id.as_bytes()];
        // HKDF_SHA256 as the length: its output size, 32 bytes.
        let okm = self
            .prk
            .expand(&info, hkdf::HKDF_SHA256)
            .expect("32 bytes is a valid HKDF-SHA256 length");
        let mut secret = [0u8; SECRET_LEN];
        okm.fill(&mut secret)
            .expect("the buffer has the requested length");
        JobSecret(secret)
    }
}

impl crate::config::Webhooks {
    /// The key a job's secret came from: the one its manifest names, if it is
    /// still configured (current or previous). A job submitted before key ids
    /// were kept is taken to be the current key's.
    pub fn key_for(&self, key_id: Option<&str>) -> Option<&ServerKey> {
        let Some(id) = key_id else {
            return Some(&self.key);
        };
        std::iter::once(&self.key)
            .chain(&self.previous)
            .find(|k| k.id() == id)
    }

    /// The secrets a job's deliveries are signed with: its own key's first,
    /// then the other configured key's, so a receiver that holds either
    /// verifies (Standard Webhooks lists several signatures for this).
    /// `None` if the job's key is no longer configured.
    pub fn signing_secrets(&self, key_id: Option<&str>, job_id: &str) -> Option<Vec<JobSecret>> {
        let own = self.key_for(key_id)?;
        let others = std::iter::once(&self.key)
            .chain(&self.previous)
            .filter(|k| k.id() != own.id());
        Some(
            std::iter::once(own)
                .chain(others)
                .map(|k| k.job_secret(job_id))
                .collect(),
        )
    }
}

/// A job's webhook signing secret. It has no `Debug`, so it can't be logged
/// by accident, and is zeroed when dropped.
pub struct JobSecret([u8; SECRET_LEN]);

impl JobSecret {
    /// As the caller receives it: `whsec_<base64>`.
    pub fn encoded(&self) -> String {
        format!("whsec_{}", STANDARD.encode(self.0))
    }

    pub fn sign(&self, msg_id: &str, timestamp: u64, body: &[u8]) -> String {
        sign(&self.0, msg_id, timestamp, body)
    }
}

impl Drop for JobSecret {
    fn drop(&mut self) {
        wipe(&mut self.0);
    }
}

/// A Standard Webhooks `v1` signature: `v1,` and the base64 of
/// HMAC-SHA256(secret, "{msg_id}.{timestamp}.{body}").
pub fn sign(secret: &[u8], msg_id: &str, timestamp: u64, body: &[u8]) -> String {
    let key = hmac::Key::new(hmac::HMAC_SHA256, secret);
    let mut ctx = hmac::Context::with_key(&key);
    ctx.update(msg_id.as_bytes());
    ctx.update(b".");
    ctx.update(timestamp.to_string().as_bytes());
    ctx.update(b".");
    ctx.update(body);
    format!("v1,{}", STANDARD.encode(ctx.sign().as_ref()))
}

/// Overwrite secret bytes before their memory is released.
pub fn wipe(buf: &mut [u8]) {
    for b in buf.iter_mut() {
        // SAFETY: `b` is a valid, aligned, exclusive reference to a byte.
        unsafe { std::ptr::write_volatile(b, 0) };
    }
    std::sync::atomic::compiler_fence(std::sync::atomic::Ordering::SeqCst);
}

/// The `webhook-id` of the job's delivery for `event`: the same on every
/// retry and after restarts, unique per (job, state), and without a `.` (the
/// signed content joins id, timestamp and body with dots).
pub fn delivery_id(job_id: &str, event: JobState) -> String {
    format!("msg_{}_{}", job_id.replace('.', "_"), event.as_str())
}

// ------------------------------------------------------------------ targets

/// Where callbacks may go besides public addresses (`CALLBACK_ALLOW`), and
/// whether plain http may go there (`CALLBACK_ALLOW_HTTP`).
#[derive(Clone, Default)]
pub struct Targets(Arc<TargetList>);

#[derive(Default)]
struct TargetList {
    nets: Vec<Net>,
    /// Lowercase, without a trailing dot.
    hosts: Vec<String>,
    allow_http: bool,
}

/// An address block: `addr/prefix`.
#[derive(Clone, Copy, Debug)]
struct Net {
    addr: IpAddr,
    prefix: u8,
}

impl Net {
    fn contains(&self, ip: IpAddr) -> bool {
        match (self.addr, ip) {
            (IpAddr::V4(net), IpAddr::V4(ip)) => {
                let mask = u32::MAX
                    .checked_shl(32 - u32::from(self.prefix))
                    .unwrap_or(0);
                u32::from(net) & mask == u32::from(ip) & mask
            }
            (IpAddr::V6(net), IpAddr::V6(ip)) => {
                let mask = u128::MAX
                    .checked_shl(128 - u32::from(self.prefix))
                    .unwrap_or(0);
                u128::from(net) & mask == u128::from(ip) & mask
            }
            _ => false,
        }
    }
}

/// IPv4-mapped IPv6 addresses (`::ffff:10.0.0.1`) are their IPv4 address.
fn canonical(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(ip, IpAddr::V4),
        v4 => v4,
    }
}

/// Cloud metadata services inside the private ranges: Alibaba Cloud's in
/// the shared address space, AWS's and Google Cloud's IPv6 ones in unique
/// local space. (The rest, 169.254.169.254 among them, are link-local.)
const METADATA: [IpAddr; 3] = [
    IpAddr::V4(std::net::Ipv4Addr::new(100, 100, 100, 200)),
    IpAddr::V6(std::net::Ipv6Addr::new(0xfd00, 0xec2, 0, 0, 0, 0, 0, 0x254)),
    IpAddr::V6(std::net::Ipv6Addr::new(0xfd20, 0xce, 0, 0, 0, 0, 0, 0x254)),
];

/// What a host name in `CALLBACK_ALLOW` may resolve to besides public
/// addresses: the private networks internal receivers live in (RFC 1918,
/// the shared address space `100.64.0.0/10`, unique local `fc00::/7`), minus
/// cloud metadata addresses. Never loopback or link-local, so a name whose
/// DNS someone else controls, or a typo, can't open those to every tenant.
fn private_network(ip: IpAddr) -> bool {
    let private = match ip {
        IpAddr::V4(v4) => {
            let [a, b, ..] = v4.octets();
            v4.is_private() || (a == 100 && (64..128).contains(&b))
        }
        IpAddr::V6(v6) => v6.segments()[0] & 0xfe00 == 0xfc00,
    };
    private && !METADATA.contains(&ip)
}

impl Targets {
    /// `CALLBACK_ALLOW`: CIDRs (`10.0.0.0/8`, `fd00::/8`), single addresses
    /// and host names (`hooks.internal`, matched exactly), separated by
    /// commas or spaces.
    pub fn parse(list: &str, allow_http: bool) -> Result<Targets, String> {
        let mut t = TargetList {
            allow_http,
            ..TargetList::default()
        };
        for entry in list.split([',', ' ', '\n', '\t']).filter(|e| !e.is_empty()) {
            let bad = || format!("invalid entry {entry:?} (use CIDRs, addresses or host names)");
            if let Some((addr, prefix)) = entry.split_once('/') {
                let addr: IpAddr = addr.parse().map_err(|_| bad())?;
                let mut prefix: u8 = prefix.parse().map_err(|_| bad())?;
                let mut addr = addr;
                if let IpAddr::V6(v6) = addr
                    && let Some(v4) = v6.to_ipv4_mapped()
                {
                    // `::ffff:10.0.0.0/104` is `10.0.0.0/8`.
                    prefix = prefix.checked_sub(96).ok_or_else(bad)?;
                    addr = IpAddr::V4(v4);
                }
                if prefix > if addr.is_ipv4() { 32 } else { 128 } {
                    return Err(bad());
                }
                t.nets.push(Net { addr, prefix });
            } else if let Ok(addr) = entry
                .trim_start_matches('[')
                .trim_end_matches(']')
                .parse::<IpAddr>()
            {
                let addr = canonical(addr);
                t.nets.push(Net {
                    addr,
                    prefix: if addr.is_ipv4() { 32 } else { 128 },
                });
            } else {
                let host = entry.trim_end_matches('.').to_ascii_lowercase();
                let label_ok = |l: &str| {
                    !l.is_empty()
                        && l.len() <= 63
                        && l.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
                };
                if host.len() > 253 || !host.split('.').all(label_ok) {
                    return Err(bad());
                }
                t.hosts.push(host);
            }
        }
        Ok(Targets(Arc::new(t)))
    }

    /// Whether `host` (a name from a URL) is listed by name.
    pub fn host_listed(&self, host: &str) -> bool {
        let host = host.trim_end_matches('.');
        self.0.hosts.iter().any(|h| h.eq_ignore_ascii_case(host))
    }

    fn net_listed(&self, ip: IpAddr) -> bool {
        let ip = canonical(ip);
        self.0.nets.iter().any(|n| n.contains(ip))
    }

    /// Whether a callback may connect to `ip`: a public address, one in a
    /// listed network, or, for a host listed by name, a private one
    /// ([`private_network`]). Loopback, link-local and cloud metadata
    /// addresses need a listed network, whatever the name; unspecified,
    /// multicast and broadcast addresses are never allowed.
    pub fn addr_allowed(&self, host_listed: bool, ip: IpAddr) -> bool {
        let ip = canonical(ip);
        let never = match ip {
            IpAddr::V4(v4) => v4.is_unspecified() || v4.is_multicast() || v4.is_broadcast(),
            IpAddr::V6(v6) => v6.is_unspecified() || v6.is_multicast(),
        };
        !never
            && (self.net_listed(ip) || fetch::is_public(ip) || (host_listed && private_network(ip)))
    }

    /// Check a callback URL, at submit and before every attempt. Host names
    /// are checked again when they resolve (see [`client`]). Errors never
    /// quote the URL.
    pub fn check_url(&self, raw: &str) -> Result<Url, String> {
        if raw.len() > MAX_URL_BYTES {
            return Err(format!("callback_url is longer than {MAX_URL_BYTES} bytes"));
        }
        let url = Url::parse(raw).map_err(|e| format!("callback_url is not a valid URL ({e})"))?;
        if !matches!(url.scheme(), "https" | "http") {
            return Err("callback_url must be https".into());
        }
        if !url.username().is_empty() || url.password().is_some() {
            return Err("callback_url must not contain credentials (user:password@)".into());
        }
        let listed = match url.host() {
            None => return Err("callback_url must have a host".into()),
            Some(url::Host::Domain(name)) => self.host_listed(name),
            Some(url::Host::Ipv4(ip)) => self.literal_listed(IpAddr::V4(ip))?,
            Some(url::Host::Ipv6(ip)) => self.literal_listed(IpAddr::V6(ip))?,
        };
        if url.scheme() == "http" && !(listed && self.0.allow_http) {
            return Err(if listed {
                "callback_url must be https (CALLBACK_ALLOW_HTTP=true allows http to CALLBACK_ALLOW targets)"
            } else {
                "callback_url must be https (plain http goes only to CALLBACK_ALLOW targets)"
            }
            .into());
        }
        Ok(url)
    }

    /// An address in a URL: refused unless allowed; listed if in a listed network.
    fn literal_listed(&self, ip: IpAddr) -> Result<bool, String> {
        if !self.addr_allowed(false, ip) {
            return Err(
                "callback_url points at a non-public address (not in CALLBACK_ALLOW)".into(),
            );
        }
        Ok(self.net_listed(ip))
    }
}

/// The client deliveries are sent with: names resolve only to allowed
/// addresses (and the connection goes to those), redirects are not followed,
/// proxies are ignored, connections are not reused, and every request is
/// bounded by `timeout`.
pub fn client(targets: &Targets, timeout: Duration) -> reqwest::Client {
    reqwest::Client::builder()
        .dns_resolver(Arc::new(GuardedResolver::new(AddrPolicy::Callbacks(
            targets.clone(),
        ))))
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .timeout(timeout)
        .connect_timeout(timeout.min(Duration::from_secs(10)))
        .pool_max_idle_per_host(0)
        .referer(false)
        .user_agent(concat!("jobcell/", env!("CARGO_PKG_VERSION")))
        .build()
        .expect("static reqwest config")
}

// ------------------------------------------------------------------ payload

/// A webhook's body. No outputs or URLs: get the job for the rest.
#[derive(Serialize)]
#[cfg_attr(test, derive(schemars::JsonSchema), schemars(rename = "WebhookEvent"))]
pub(crate) struct Envelope<'a> {
    /// `job.<state>`.
    #[serde(rename = "type")]
    kind: String,
    /// When the job reached the state (RFC 3339).
    #[cfg_attr(test, schemars(extend("format" = "date-time")))]
    timestamp: String,
    data: EnvelopeData<'a>,
}

/// The job a webhook is about.
#[derive(Serialize)]
#[cfg_attr(test, derive(schemars::JsonSchema), schemars(rename = "WebhookJob"))]
struct EnvelopeData<'a> {
    /// The job's id.
    id: &'a str,
    state: JobState,
    /// For `failed`: what went wrong, for people; `null` otherwise.
    error: Option<&'a str>,
    /// For `failed`, if the job has one: its failure's `by`, `code` and
    /// `retryable`. Absent otherwise.
    // Absent, not `null`, so the bodies of other states are as they were.
    #[serde(skip_serializing_if = "Option::is_none")]
    failure: Option<crate::failure::Summary<'a>>,
    /// When the job was submitted (unix seconds).
    created_at: u64,
    /// When the job reached the state (unix seconds).
    updated_at: u64,
    /// The labels the job was submitted with, if any.
    // Absent without, so those bodies are as they were.
    #[serde(skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    #[cfg_attr(test, schemars(with = "crate::labels::LabelsSchema"))]
    labels: &'a crate::labels::Labels,
}

/// A delivery's body: a thin envelope in Standard Webhooks' recommended
/// shape, `{"type": "job.<state>", "timestamp": <RFC 3339>, "data": {"id",
/// "state", "error", "failure", "created_at", "updated_at"}}`. No outputs or
/// URLs, and of a failure only `{by, code, retryable}`: the receiver calls
/// `GET /jobs/{id}` for the rest. It depends only on the manifest and the
/// delivery, so every attempt sends the same bytes.
pub fn payload(m: &Manifest, d: &Delivery) -> Vec<u8> {
    let (error, failure) = if d.event == JobState::Failed {
        (
            m.error.as_deref(),
            m.failure.as_ref().map(crate::failure::Failure::summary),
        )
    } else {
        (None, None)
    };
    let envelope = Envelope {
        kind: format!("job.{}", d.event.as_str()),
        timestamp: rfc3339(d.at),
        data: EnvelopeData {
            id: &m.id,
            state: d.event,
            error,
            failure,
            created_at: m.created_at,
            updated_at: d.at,
            labels: &m.labels,
        },
    };
    serde_json::to_vec(&envelope).expect("the payload serializes")
}

/// `2026-12-12T03:40:05Z`.
pub fn rfc3339(unix: u64) -> String {
    let (days, rem) = (unix / 86_400, unix % 86_400);
    let (y, m, d) = crate::s3::civil_from_days(days as i64);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        rem / 3600,
        rem / 60 % 60,
        rem % 60
    )
}

// ------------------------------------------------------------------ sending

/// How a delivery attempt went.
#[derive(Debug)]
pub enum Answer {
    Delivered,
    /// `410 Gone`: the receiver wants no more of this job's webhooks.
    Gone,
    /// Anything else: try again later. `retry_after`: the receiver's
    /// `Retry-After` (seconds) on a 429 or 503.
    Failed {
        error: String,
        retry_after: Option<u64>,
    },
    /// Not sent, and retrying won't help: the URL is no longer allowed, or
    /// the delivery is older than `CALLBACK_MAX_AGE_SECS`.
    Refused(String),
}

/// What a delivery is signed with: its `webhook-id`, the job's secrets,
/// and the attempt's `webhook-timestamp`.
pub struct Signed<'a> {
    pub msg_id: &'a str,
    pub secrets: &'a [JobSecret],
    pub timestamp: u64,
}

/// POST one delivery, signed with each of `secrets` (space-separated, as
/// Standard Webhooks lists them), with the job's trace context if it has
/// one. The response body is read up to a cap and discarded.
pub async fn post(
    client: &reqwest::Client,
    url: Url,
    signed: Signed<'_>,
    body: Vec<u8>,
    trace: Option<&crate::trace::TraceContext>,
) -> Answer {
    let Signed {
        msg_id,
        secrets,
        timestamp,
    } = signed;
    let signature = secrets
        .iter()
        .map(|s| s.sign(msg_id, timestamp, &body))
        .collect::<Vec<_>>()
        .join(" ");
    let mut request = client
        .post(url)
        .header("content-type", "application/json")
        .header("webhook-id", msg_id)
        .header("webhook-timestamp", timestamp.to_string())
        .header("webhook-signature", signature);
    // The job's trace context, as its submit gave it (not signed: Standard
    // Webhooks signs the id, the timestamp and the body).
    if let Some(t) = trace {
        request = request.header("traceparent", &t.traceparent);
        if let Some(state) = &t.tracestate {
            request = request.header("tracestate", state);
        }
    }
    let sent = request.body(body).send().await;
    let mut resp = match sent {
        Ok(resp) => resp,
        // `without_url`: reqwest's errors embed the URL. A TLS error becomes
        // a fixed text: rustls's own names the host and the certificate's.
        Err(e) => {
            let error = clip(match tls_failure(&e) {
                Some(why) => format!("request failed: {why}"),
                None => format!("request failed: {}", fetch::error_chain(&e.without_url())),
            });
            return Answer::Failed {
                error,
                retry_after: None,
            };
        }
    };
    let status = resp.status();
    let retry_after = resp
        .headers()
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|_| {
            matches!(
                status,
                StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE
            )
        });
    let mut drained = 0;
    while drained < RESPONSE_DRAIN_BYTES {
        match resp.chunk().await {
            Ok(Some(chunk)) => drained += chunk.len(),
            _ => break,
        }
    }
    drop(resp);
    if status.is_success() {
        Answer::Delivered
    } else if status == StatusCode::GONE {
        Answer::Gone
    } else if status.is_redirection() {
        Answer::Failed {
            error: format!("HTTP {status} (redirects are not followed)"),
            retry_after: None,
        }
    } else {
        Answer::Failed {
            error: format!("HTTP {status}"),
            retry_after,
        }
    }
}

/// What went wrong with TLS, if that is why a request failed, as a fixed
/// text. rustls's own messages name the host and, for a certificate that
/// doesn't match it, every name the certificate is valid for, which against
/// an allowlisted network would tell a tenant the internal names there.
/// tokio-rustls hands rustls's error up inside an `io::Error`, and
/// hyper-rustls wraps that in another one; an `io::Error`'s own `source`
/// skips the error it wraps (it returns that error's source), so each one is
/// looked inside.
pub fn tls_failure(e: &(dyn std::error::Error + 'static)) -> Option<&'static str> {
    if let Some(tls) = e.downcast_ref::<rustls::Error>() {
        return Some(describe_tls(tls));
    }
    let wrapped = e
        .downcast_ref::<std::io::Error>()
        .and_then(|io| io.get_ref());
    if let Some(why) = wrapped.and_then(|inner| tls_failure(inner)) {
        return Some(why);
    }
    e.source().and_then(tls_failure)
}

fn describe_tls(e: &rustls::Error) -> &'static str {
    use rustls::CertificateError as C;
    match e {
        rustls::Error::InvalidCertificate(c) => match c {
            C::Expired | C::ExpiredContext { .. } => "TLS: the receiver's certificate has expired",
            C::NotValidYet | C::NotValidYetContext { .. } => {
                "TLS: the receiver's certificate is not valid yet"
            }
            C::NotValidForName | C::NotValidForNameContext { .. } => {
                "TLS: the receiver's certificate is not valid for its host name"
            }
            C::UnknownIssuer => {
                "TLS: the receiver's certificate is not issued by a trusted authority"
            }
            C::Revoked => "TLS: the receiver's certificate is revoked",
            _ => "TLS: the receiver's certificate was rejected",
        },
        rustls::Error::AlertReceived(_) => "TLS: the receiver ended the handshake",
        _ => "TLS: the handshake failed",
    }
}

fn clip(mut s: String) -> String {
    if let Some((cut, _)) = s.char_indices().nth(MAX_ERROR_CHARS) {
        s.truncate(cut);
        s.push('…');
    }
    s
}

// ----------------------------------------------------------------- schedule

/// Seconds to wait after a delivery's `failures`-th failed attempt: 10 s,
/// doubling with each failure, at most 2 h, then randomized to between half
/// and all of that (`jitter` in [0, 1)). A `Retry-After` lengthens it, up to
/// the same cap.
pub fn retry_delay(failures: u32, jitter: f64, retry_after: Option<u64>) -> u64 {
    let exp = RETRY_BASE_SECS
        .saturating_mul(1u64 << failures.saturating_sub(1).min(32))
        .min(RETRY_CAP_SECS);
    let half = exp / 2;
    let delay = half + ((exp - half) as f64 * jitter.clamp(0.0, 1.0)) as u64;
    delay
        .max(retry_after.unwrap_or(0).min(RETRY_CAP_SECS))
        .max(1)
}

/// A uniform value in [0, 1) from the system's random source.
pub fn jitter() -> f64 {
    let mut b = [0u8; 8];
    if aws_lc_rs::rand::fill(&mut b).is_err() {
        return 0.5;
    }
    (u64::from_le_bytes(b) >> 11) as f64 / (1u64 << 53) as f64
}

/// Bounds on a delivery.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub max_attempts: u32,
    /// Seconds after the state was reached.
    pub max_age: u64,
}

/// The job reached `state` at `at`: queue a delivery if its webhook asked for
/// that state and has none for it yet (a job re-run after a restart reaches
/// some states again; each is notified once).
pub fn note(m: &mut Manifest, state: JobState, at: u64) {
    let Some(cb) = m.callback.as_mut() else {
        return;
    };
    if cb.stopped || !cb.events.contains(&state) || cb.deliveries.iter().any(|d| d.event == state) {
        return;
    }
    cb.deliveries.push(Delivery {
        event: state,
        status: DeliveryStatus::Pending,
        at,
        attempts: 0,
        next_attempt_at: Some(at),
        last_error: None,
    });
}

/// Drop what a finished job never uses again while its webhooks are being
/// delivered: params, inputs and outputs, with their presigned URLs. A
/// cancelled job is gone for the API, so it also drops its error, results,
/// log and idempotency key: only what [`payload`] uses is left.
pub fn keep_for_delivery(m: &mut Manifest) {
    m.params = serde_json::Value::Null;
    m.inputs.clear();
    m.outputs.clear();
    if m.state == JobState::Cancelled {
        m.error = None;
        m.failure = None;
        m.files.clear();
        m.delivered.clear();
        m.has_log = false;
        m.idempotency_key = None;
    }
}

/// Give up the job's pending deliveries, recording `why`.
pub fn give_up(m: &mut Manifest, why: &str) {
    let Some(cb) = m.callback.as_mut() else {
        return;
    };
    for d in cb
        .deliveries
        .iter_mut()
        .filter(|d| d.status == DeliveryStatus::Pending)
    {
        d.status = DeliveryStatus::Failed;
        d.next_attempt_at = None;
        d.last_error = Some(why.to_string());
    }
}

/// The first pending delivery (deliveries go out in the order states were reached).
pub fn next_pending(m: &Manifest) -> Option<(usize, Delivery)> {
    let cb = m.callback.as_ref()?;
    let i = cb
        .deliveries
        .iter()
        .position(|d| d.status == DeliveryStatus::Pending)?;
    Some((i, cb.deliveries[i].clone()))
}

/// Record how the attempt at delivery `index` went. `now`: when it ended.
pub fn record(
    cb: &mut Callback,
    index: usize,
    answer: &Answer,
    now: u64,
    limits: Limits,
    jitter: f64,
) {
    let d = &mut cb.deliveries[index];
    match answer {
        Answer::Delivered => {
            d.attempts += 1;
            d.status = DeliveryStatus::Delivered;
            d.next_attempt_at = None;
            d.last_error = None;
        }
        Answer::Gone => {
            d.attempts += 1;
            d.status = DeliveryStatus::Failed;
            d.next_attempt_at = None;
            d.last_error = Some("HTTP 410 Gone: the receiver asked for no more deliveries".into());
            for later in cb.deliveries[index + 1..]
                .iter_mut()
                .filter(|d| d.status == DeliveryStatus::Pending)
            {
                later.status = DeliveryStatus::Failed;
                later.next_attempt_at = None;
                later.last_error = Some("not sent: the receiver answered 410 Gone".into());
            }
            cb.stopped = true;
        }
        Answer::Refused(why) => {
            d.status = DeliveryStatus::Failed;
            d.next_attempt_at = None;
            d.last_error = Some(why.clone());
        }
        Answer::Failed { error, retry_after } => {
            d.attempts += 1;
            let next = now.saturating_add(retry_delay(d.attempts, jitter, *retry_after));
            if d.attempts >= limits.max_attempts {
                d.status = DeliveryStatus::Failed;
                d.next_attempt_at = None;
                d.last_error = Some(format!("{error} (gave up after {} attempts)", d.attempts));
            } else if next > d.at.saturating_add(limits.max_age) {
                d.status = DeliveryStatus::Failed;
                d.next_attempt_at = None;
                d.last_error = Some(format!("{error} (gave up: CALLBACK_MAX_AGE_SECS reached)"));
            } else {
                d.next_attempt_at = Some(next);
                d.last_error = Some(error.clone());
            }
        }
    }
}

// -------------------------------------------------------------------- clock

/// Wall-clock time for scheduling deliveries, in unix seconds. Tests step a
/// manual clock through retries.
#[derive(Clone)]
pub enum Clock {
    System,
    #[cfg(test)]
    Manual(Arc<tokio::sync::watch::Sender<u64>>),
}

impl Clock {
    pub fn now(&self) -> u64 {
        match self {
            Clock::System => crate::job::now(),
            #[cfg(test)]
            Clock::Manual(t) => *t.borrow(),
        }
    }

    pub async fn sleep_until(&self, t: u64) {
        match self {
            Clock::System => {
                let now = crate::job::now();
                if t > now {
                    tokio::time::sleep(Duration::from_secs(t - now)).await;
                }
            }
            #[cfg(test)]
            Clock::Manual(tx) => {
                let mut rx = tx.subscribe();
                let _ = rx.wait_for(|now| *now >= t).await;
            }
        }
    }

    #[cfg(test)]
    pub fn manual(start: u64) -> Clock {
        Clock::Manual(Arc::new(tokio::sync::watch::channel(start).0))
    }

    #[cfg(test)]
    pub fn advance(&self, secs: u64) {
        if let Clock::Manual(tx) = self {
            tx.send_modify(|t| *t += secs);
        }
    }
}

#[cfg(test)]
mod e2e;
#[cfg(test)]
pub(crate) mod tests;
