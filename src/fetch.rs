//! Fetching a job's inputs (`inputs` on submit) into `$JOB_INPUT_DIR` before
//! the job command runs.
//!
//! Input URLs come from tenants, so by default the server refuses to fetch
//! from loopback, private, link-local and similar addresses: a tenant
//! shouldn't be able to point it at the host's own network (a cloud metadata
//! endpoint, an internal admin page). The check covers DNS answers, IP
//! literals and redirects, and the connection goes to exactly the addresses
//! that were checked: proxy settings are ignored. `INPUT_ALLOW_PRIVATE=true`
//! lifts it, for local setups where inputs live on a private object store.
//!
//! Declared outputs go the other way, by the same rules: one `PUT` to a URL,
//! or the parts of a multipart upload the caller started in its own bucket,
//! each request presigned by the caller ([`deliver`]).

use std::net::{IpAddr, SocketAddr};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use reqwest::{StatusCode, Url};
use tokio::io::AsyncWriteExt;

use crate::failure::{Cause, Code};
use crate::job::{Input, MultipartOutput, Output};
use crate::{multipart, safefs};

/// Longest a download may go without receiving a byte.
const IDLE_TIMEOUT: Duration = Duration::from_secs(60);
/// The most of a caller's store's error answer that is read (for its code).
const ERROR_BODY_MAX: usize = 64 * 1024;
/// The most of a `CompleteMultipartUpload` answer that is read: a result is
/// well under a KiB, even with the whitespace S3 sends while it assembles.
const COMPLETE_BODY_MAX: usize = 1024 * 1024;
const ATTEMPTS: u32 = 3;
const MAX_REDIRECTS: usize = 10;

/// The client for fetching inputs: redirects followed, each one checked.
pub fn client(allow_private: bool) -> reqwest::Client {
    client_builder(allow_private)
        .build()
        .expect("static reqwest config")
}

fn client_builder(allow_private: bool) -> reqwest::ClientBuilder {
    let redirects = reqwest::redirect::Policy::custom(move |attempt| {
        if attempt.previous().len() >= MAX_REDIRECTS {
            attempt.error("too many redirects")
        } else if !allow_private && literal_non_public(attempt.url()) {
            attempt.error(Refused("redirect to a non-public address".into()))
        } else {
            attempt.follow()
        }
    });
    reqwest::Client::builder()
        .dns_resolver(Arc::new(GuardedResolver::new(AddrPolicy::Inputs {
            allow_private,
        })))
        .redirect(redirects)
        // A proxy would resolve and connect for us, past the guard above,
        // so `HTTP(S)_PROXY` and `ALL_PROXY` are ignored.
        .no_proxy()
        .connect_timeout(Duration::from_secs(30))
        .user_agent(concat!("jobcell/", env!("CARGO_PKG_VERSION")))
}

/// [`client`], with `host` taken to `addr` past the guard: in a test, a
/// public host on loopback (nothing else in it changes).
#[cfg(test)]
pub fn client_resolving(allow_private: bool, host: &str, addr: SocketAddr) -> reqwest::Client {
    client_builder(allow_private)
        .resolve(host, addr)
        .build()
        .expect("static reqwest config")
}

/// The address guard's refusal: a name that resolves only to addresses it
/// refuses, or a redirect to one. Worded as before (it was a plain string);
/// its own type tells it from a network error, so it fails at once (another
/// attempt can't change it) and is the submitter's (`retryable: false`).
pub(crate) struct Refused(pub(crate) String);

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// As the plain string's was.
impl std::fmt::Debug for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&self.0, f)
    }
}

impl std::error::Error for Refused {}

/// Whether the guard refused `e`'s request: a [`Refused`] anywhere in its
/// chain (an `io::Error` holding one included).
pub(crate) fn refused_by_guard(e: &(dyn std::error::Error + 'static)) -> bool {
    let mut next = Some(e);
    while let Some(e) = next {
        let held = e
            .downcast_ref::<std::io::Error>()
            .and_then(|io| io.get_ref())
            .is_some_and(|inner| inner.is::<Refused>());
        if e.is::<Refused>() || held {
            return true;
        }
        next = e.source();
    }
    false
}

/// The client for delivering outputs (`PUT`, `POST`, `DELETE` to a
/// caller's store): the same address guard, and no redirects. A redirect is
/// answered as it is, so it fails the request: reqwest would turn a `POST`
/// into a `GET` on a 301, 302 or 303 and bring back what that `GET`
/// answered, from wherever the store pointed it.
pub fn output_client(allow_private: bool) -> reqwest::Client {
    reqwest::Client::builder()
        .dns_resolver(Arc::new(GuardedResolver::new(AddrPolicy::Inputs {
            allow_private,
        })))
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .connect_timeout(Duration::from_secs(30))
        .user_agent(concat!("jobcell/", env!("CARGO_PKG_VERSION")))
        .build()
        .expect("static reqwest config")
}

/// Check a submitted input: a safe file name and an http(s) URL. The error
/// names the entry, for the caller to prefix ("input …").
pub fn validate(name: &str, url: &str, allow_private: bool) -> Result<(), String> {
    check_name(name)?;
    check_url(name, url, allow_private)
}

/// Check a submitted output: a safe file name and either a `url` or a
/// `multipart` upload, whose every URL is held to the rules of `url` (and of
/// input URLs). Returns how many part URLs it gives. The error names the
/// entry and the field, never the URL, for the caller to prefix ("output …").
pub fn validate_output(output: &Output, allow_private: bool) -> Result<usize, String> {
    let name = output.name.as_str();
    check_name(name)?;
    let mp = match (&output.url, &output.multipart) {
        (Some(url), None) => return check_url(name, url, allow_private).map(|()| 0),
        (None, Some(mp)) => mp,
        (Some(_), Some(_)) => return Err(format!("{name}: give url or multipart, not both")),
        (None, None) => return Err(format!("{name}: needs a url or multipart")),
    };
    if !(multipart::MIN_PART..=multipart::MAX_PART).contains(&mp.part_size) {
        return Err(format!(
            "{name}: part_size must be 5 MiB to 5 GiB ({} to {} bytes), got {}",
            multipart::MIN_PART,
            multipart::MAX_PART,
            mp.part_size
        ));
    }
    if mp.part_urls.is_empty() || mp.part_urls.len() as u64 > multipart::MAX_PARTS {
        return Err(format!(
            "{name}: part_urls must hold 1 to {} URLs, got {}",
            multipart::MAX_PARTS,
            mp.part_urls.len()
        ));
    }
    for (i, url) in mp.part_urls.iter().enumerate() {
        check_url(&format!("{name}: part_urls[{i}]"), url, allow_private)?;
    }
    check_url(
        &format!("{name}: complete_url"),
        &mp.complete_url,
        allow_private,
    )?;
    if let Some(url) = &mp.abort_url {
        check_url(&format!("{name}: abort_url"), url, allow_private)?;
    }
    Ok(mp.part_urls.len())
}

/// The longest URL a submit may give, any of them: input, output, part,
/// completion, abort. Presigned URLs run to a couple of KB, with a session
/// token. `POST /jobs`'s body limit is reckoned from it (`http::body_limit`).
pub const MAX_URL_BYTES: usize = 8192;
/// The longest input or output name.
pub const MAX_NAME_BYTES: usize = 128;
/// The most of a URL's path a log line or an error shows.
const SHOWN_PATH_BYTES: usize = 200;

/// A file name of `[A-Za-z0-9._-]{1,128}`, not starting with a dot.
fn check_name(name: &str) -> Result<(), String> {
    let name_ok = !name.is_empty()
        && name.len() <= MAX_NAME_BYTES
        && !name.starts_with('.')
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
    if !name_ok {
        return Err(format!(
            "name {name:?} must match [A-Za-z0-9._-]{{1,128}} and not start with '.'"
        ));
    }
    Ok(())
}

/// An http(s) URL with a host, at most [`MAX_URL_BYTES`], not at a literal
/// non-public address unless `allow_private`. Errors start with `label` and
/// never carry the URL.
fn check_url(label: &str, url: &str, allow_private: bool) -> Result<(), String> {
    if url.len() > MAX_URL_BYTES {
        return Err(format!("{label}: URL longer than {MAX_URL_BYTES} bytes"));
    }
    let url = Url::parse(url).map_err(|e| format!("{label}: invalid URL: {e}"))?;
    if !matches!(url.scheme(), "http" | "https") || url.host().is_none() {
        return Err(format!("{label}: URL must be http(s) with a host"));
    }
    if !allow_private && literal_non_public(&url) {
        return Err(format!("{label}: URL points at a non-public address"));
    }
    Ok(())
}

/// The URL without its query string or credentials (presigned URLs carry
/// their signature in the query), and its path cut to its first 200 bytes,
/// for logs and error messages.
pub fn redact(url: &str) -> String {
    match Url::parse(url) {
        Ok(u) => {
            let port = u.port().map(|p| format!(":{p}")).unwrap_or_default();
            let mut path = u.path();
            let cut = path.len() > SHOWN_PATH_BYTES;
            if cut {
                let mut end = SHOWN_PATH_BYTES;
                while !path.is_char_boundary(end) {
                    end -= 1;
                }
                path = &path[..end];
            }
            format!(
                "{}://{}{port}{path}{}",
                u.scheme(),
                u.host_str().unwrap_or("?"),
                if cut { "…" } else { "" }
            )
        }
        Err(_) => "<invalid url>".into(),
    }
}

/// Download every input into `root/dir` (an existing directory), writing
/// progress to `root/progress` (best effort). Both are paths below `root`,
/// the scratch dir, created through `safefs` with `perms`. `limit` caps the
/// total bytes (0 = none). The bytes fetched, or a failure with its code
/// (`jobcell.input.*`).
pub async fn fetch_all(
    client: &reqwest::Client,
    inputs: &[Input],
    (root, perms): (&Path, safefs::Perms),
    dir: &Path,
    limit: u64,
    progress: &Path,
) -> Result<u64, Cause> {
    let progress = (root, progress, perms);
    let mut total = 0u64;
    for (i, input) in inputs.iter().enumerate() {
        let label = format!("fetching input {}/{} ({})", i + 1, inputs.len(), input.name);
        write_progress(progress, &label, 0, None).await;
        let mut attempt = 0;
        let got = loop {
            attempt += 1;
            match fetch_one(
                client,
                input,
                (root, &dir.join(&input.name), perms),
                limit,
                total,
                progress,
                &label,
            )
            .await
            {
                Ok(n) => break n,
                Err(Failure::Permanent(e)) => return Err(e),
                Err(Failure::Transient(e)) if attempt >= ATTEMPTS => return Err(e),
                Err(Failure::Transient(e)) => {
                    tracing::warn!("{e} (attempt {attempt}, retrying)");
                    tokio::time::sleep(Duration::from_secs(2u64.pow(attempt))).await;
                }
            }
        };
        total += got;
        tracing::info!(
            "fetched input {} ({got} bytes) from {}",
            input.name,
            redact(&input.url)
        );
    }
    Ok(total)
}

/// A delivered output: its size, and the parts of a multipart one.
pub struct Delivered {
    pub size: u64,
    pub parts: Option<u64>,
}

/// How an output goes up: `UPLOAD_CONCURRENCY` parts at once, and no
/// request longer than `UPLOAD_IDLE_TIMEOUT_SECS` without a byte sent or
/// received.
#[derive(Clone, Copy)]
pub struct Pace {
    pub concurrency: usize,
    pub idle: Duration,
}

/// Upload a finished output, already open: one `PUT` to its `url` (at most
/// 5 GiB), or its `multipart` upload's parts, `pace.concurrency` at once,
/// and the completion. Every request is retried on network errors, `5xx`,
/// `429` and a stall (`pace.idle` without a byte sent or received). A
/// failed multipart output is not aborted here: the job's end does that,
/// for every multipart output it didn't complete. A failure carries its
/// code (`jobcell.upload.*`).
pub async fn deliver(
    client: &reqwest::Client,
    file: std::fs::File,
    output: &Output,
    pace: Pace,
) -> Result<Delivered, Cause> {
    match (&output.url, &output.multipart) {
        (_, Some(mp)) => deliver_parts(client, file, &output.name, mp, pace).await,
        (Some(url), None) => put_output(client, file, &output.name, url, pace.idle)
            .await
            .map(|size| Delivered { size, parts: None }),
        (None, None) => Err(Code::Internal.because(format!("output {} has no URL", output.name))),
    }
}

/// One `PUT` of the whole file to `url`.
async fn put_output(
    client: &reqwest::Client,
    file: std::fs::File,
    name: &str,
    url: &str,
    idle: Duration,
) -> Result<u64, Cause> {
    let what = format!("output {name} ({})", redact(url));
    let len = file
        .metadata()
        .map_err(|e| Code::Internal.because(format!("{what}: {e}")))?
        .len();
    if len > crate::s3::MAX_PUT_BYTES {
        return Err(Code::UploadTooLarge
            .because(format!("{what} is larger than a single PUT allows (5 GiB)")));
    }
    let file = Arc::new(file);
    let mut attempt = 0;
    loop {
        attempt += 1;
        let progress = multipart::Progress::new();
        let request = client
            .put(url)
            .header("content-length", len)
            .body(multipart::body(&file, 0, len, &progress))
            .send();
        let sent = multipart::unless_idle(&progress, idle, request).await;
        let failure = match sent {
            None => format!("delivering {what}: stalled for {idle:?}"),
            Some(Ok(resp)) if resp.status().is_success() => return Ok(len),
            Some(Ok(resp)) => {
                let status = resp.status();
                let msg = format!("delivering {what}: HTTP {status}");
                if !(status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS) {
                    return Err(Code::UploadRefused.because(msg));
                }
                msg
            }
            Some(Err(e)) => {
                let refused = refused_by_guard(&e);
                let msg = format!("delivering {what}: {}", error_chain(&e.without_url()));
                if refused {
                    return Err(Code::UploadRefused.because(msg));
                }
                msg
            }
        };
        if attempt >= ATTEMPTS {
            return Err(Code::UploadUnreachable.because(failure));
        }
        tracing::warn!("{failure} (attempt {attempt}, retrying)");
        tokio::time::sleep(Duration::from_secs(2u64.pow(attempt))).await;
    }
}

/// The parts of `file` to a caller's multipart upload, then its completion.
/// Fails before sending anything if the file needs more parts than `mp`
/// has URLs for.
async fn deliver_parts(
    client: &reqwest::Client,
    file: std::fs::File,
    name: &str,
    mp: &MultipartOutput,
    pace: Pace,
) -> Result<Delivered, Cause> {
    let idle = pace.idle;
    let what = format!("output {name} ({})", redact(&mp.complete_url));
    let len = file
        .metadata()
        .map_err(|e| Code::Internal.because(format!("{what}: {e}")))?
        .len();
    if len > multipart::MAX_OBJECT {
        return Err(Code::UploadTooLarge.because(format!(
            "{what}: {len} bytes is more than one object may hold (5 TiB)"
        )));
    }
    let count = multipart::part_count(len, mp.part_size);
    if count > mp.part_urls.len() as u64 {
        return Err(Code::UploadTooLarge.because(format!(
            "{what}: {len} bytes need {count} parts of {} bytes, but {} part URLs were given",
            mp.part_size,
            mp.part_urls.len()
        )));
    }
    let file = Arc::new(file);
    let etags = multipart::each_part(count, pace.concurrency, |n| {
        let (offset, part_len) = multipart::part_range(n, mp.part_size, len);
        let url = mp.part_urls[(n - 1) as usize].as_str();
        let file = &file;
        async move {
            let part = format!("output {name}: part {n} of {count} ({})", redact(url));
            multipart::retry(&part, Attempt::transient, || async {
                let progress = multipart::Progress::new();
                let request = client
                    .put(url)
                    .header("content-length", part_len)
                    .body(multipart::body(file, offset, part_len, &progress))
                    .send();
                let resp = multipart::unless_idle(&progress, idle, request)
                    .await
                    .ok_or_else(|| Attempt::stalled(&part, idle))?
                    .map_err(|e| Attempt::network(&part, e))?;
                let resp = Attempt::check(&part, resp, idle).await?;
                multipart::etag(&resp).map_err(|e| Attempt::permanent(format!("{part}: {e}")))
            })
            .await
        }
    })
    .await
    .map_err(Attempt::cause)?;
    let xml = multipart::complete_xml(&etags);
    let completing = format!("completing {what}");
    multipart::retry(&completing, Attempt::transient, || async {
        let request = client
            .post(&mp.complete_url)
            .header("content-type", "application/xml")
            .body(xml.clone())
            .send();
        let resp = multipart::unless_idle(&multipart::Progress::new(), idle, request)
            .await
            .ok_or_else(|| Attempt::stalled(&completing, idle))?
            .map_err(|e| Attempt::network(&completing, e))?;
        let resp = Attempt::check(&completing, resp, idle).await?;
        let body = multipart::read_body(resp, COMPLETE_BODY_MAX, idle, multipart::ANSWER_DEADLINE)
            .await
            .map_err(|e| Attempt(format!("{completing}: {e}"), true))?
            .ok_or_else(|| {
                Attempt::permanent(format!("{completing}: the answer is larger than 1 MiB"))
            })?;
        let body = String::from_utf8_lossy(&body);
        multipart::check_complete(&body)
            .map_err(|f| Attempt(format!("{completing}: {}", f.detail), f.transient))
    })
    .await
    .map_err(Attempt::cause)?;
    Ok(Delivered {
        size: len,
        parts: Some(count),
    })
}

/// Abort a caller's multipart upload through `url`, output `name`'s
/// `abort_url`: retried (network errors, `5xx`, `429`, a timeout), and
/// logged. Each attempt has `deadline` in all, to its answer's head, and
/// only the answer's status counts: its body is never read. An upload that
/// is already gone (`404`) is fine.
pub async fn abort(client: &reqwest::Client, name: &str, url: &str, deadline: Duration) {
    let what = format!("aborting output {name} ({})", redact(url));
    let aborted = multipart::retry(&what, Attempt::transient, || async {
        let resp = client
            .delete(url)
            .timeout(deadline)
            .send()
            .await
            .map_err(|e| Attempt::network(&what, e))?;
        // Dropped unread: the connection goes with it.
        let status = resp.status();
        drop(resp);
        if status.is_success() || status == StatusCode::NOT_FOUND {
            return Ok(());
        }
        let transient = status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS;
        Err(Attempt(format!("{what}: HTTP {status}"), transient))
    })
    .await;
    match aborted {
        Ok(()) => tracing::info!("aborted output {name}"),
        Err(a) => tracing::warn!("{}", a.0),
    }
}

/// A failed request of a multipart output: what went wrong (no URL in it),
/// and whether another attempt may help.
struct Attempt(String, bool);

impl std::fmt::Display for Attempt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl Attempt {
    fn transient(&self) -> bool {
        self.1
    }

    /// A delivery's last failed attempt, as the job's failure: a transient
    /// one outlasted its retries; any other was refused.
    fn cause(self) -> Cause {
        let code = if self.1 {
            Code::UploadUnreachable
        } else {
            Code::UploadRefused
        };
        code.because(self.0)
    }

    fn permanent(msg: String) -> Self {
        Attempt(msg, false)
    }

    /// No answer: worth another attempt, unless the guard refused it.
    fn network(what: &str, e: reqwest::Error) -> Self {
        let transient = !refused_by_guard(&e);
        Attempt(
            format!("{what}: {}", error_chain(&e.without_url())),
            transient,
        )
    }

    fn stalled(what: &str, idle: Duration) -> Self {
        Attempt(format!("{what}: stalled for {idle:?}"), true)
    }

    /// The response if it is a `2xx`; otherwise its status, and the S3 error
    /// code from its body if there is one (only the code: an error body can
    /// echo the request, presigned query and all).
    async fn check(
        what: &str,
        resp: reqwest::Response,
        idle: Duration,
    ) -> Result<reqwest::Response, Attempt> {
        let status = resp.status();
        if status.is_success() {
            return Ok(resp);
        }
        let body = multipart::read_body(resp, ERROR_BODY_MAX, idle, idle)
            .await
            .ok()
            .flatten()
            .map(|b| String::from_utf8_lossy(&b).into_owned())
            .unwrap_or_default();
        let code = multipart::s3_code(&body)
            .map(|c| format!(" ({c})"))
            .unwrap_or_default();
        let transient = status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS;
        Err(Attempt(format!("{what}: HTTP {status}{code}"), transient))
    }
}

enum Failure {
    /// Retrying won't help (a 4xx: expired link, missing object; a limit;
    /// an address the guard refuses).
    Permanent(Cause),
    Transient(Cause),
}

async fn fetch_one(
    client: &reqwest::Client,
    input: &Input,
    (root, dest, perms): (&Path, &Path, safefs::Perms),
    limit: u64,
    already: u64,
    progress: (&Path, &Path, safefs::Perms),
    label: &str,
) -> Result<u64, Failure> {
    let what = format!("input {} ({})", input.name, redact(&input.url));
    let resp = client
        .get(&input.url)
        .send()
        .await
        // `without_url`: reqwest's errors embed the full URL, signature and all.
        .map_err(|e| {
            let refused = refused_by_guard(&e);
            let msg = format!("fetching {what}: {}", error_chain(&e.without_url()));
            if refused {
                Failure::Permanent(Code::InputRefused.because(msg))
            } else {
                Failure::Transient(Code::InputUnreachable.because(msg))
            }
        })?;
    let status = resp.status();
    if !status.is_success() {
        let msg = format!("fetching {what}: HTTP {status}");
        return Err(
            if status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS {
                Failure::Transient(Code::InputUnreachable.because(msg))
            } else if matches!(status, StatusCode::NOT_FOUND | StatusCode::GONE) {
                Failure::Permanent(Code::InputNotFound.because(msg))
            } else {
                Failure::Permanent(Code::InputRefused.because(msg))
            },
        );
    }
    let length = resp.content_length();
    let over = |n: u64| limit > 0 && already + n > limit;
    let too_large = || {
        Failure::Permanent(
            Code::InputTooLarge.because(format!("{what} is larger than MAX_INPUT_BYTES ({limit})")),
        )
    };
    if length.is_some_and(over) {
        return Err(too_large());
    }

    let io = |e: std::io::Error| {
        Failure::Transient(Code::Internal.because(format!("writing {what}: {e}")))
    };
    let (root_dir, dest_rel) = (root.to_path_buf(), dest.to_path_buf());
    let mut file = safefs::blocking(move || safefs::create_file(&root_dir, &dest_rel, perms))
        .await
        .map(tokio::fs::File::from_std)
        .map_err(io)?;
    let mut stream = resp.bytes_stream();
    let mut got = 0u64;
    let mut reported = Instant::now();
    loop {
        let chunk = match tokio::time::timeout(IDLE_TIMEOUT, stream.next()).await {
            Err(_) => {
                return Err(Failure::Transient(
                    Code::InputUnreachable
                        .because(format!("fetching {what}: stalled for {IDLE_TIMEOUT:?}")),
                ));
            }
            Ok(None) => break,
            Ok(Some(Err(e))) => {
                return Err(Failure::Transient(Code::InputUnreachable.because(format!(
                    "fetching {what}: {}",
                    error_chain(&e.without_url())
                ))));
            }
            Ok(Some(Ok(chunk))) => chunk,
        };
        got += chunk.len() as u64;
        if over(got) {
            return Err(too_large());
        }
        file.write_all(&chunk).await.map_err(io)?;
        if reported.elapsed() >= Duration::from_secs(1) {
            reported = Instant::now();
            write_progress(progress, label, got, length).await;
        }
    }
    file.flush().await.map_err(io)?;
    if length.is_some_and(|l| l != got) {
        return Err(Failure::Transient(Code::InputUnreachable.because(format!(
            "fetching {what}: got {got} of {} bytes",
            length.unwrap_or(0)
        ))));
    }
    Ok(got)
}

/// An input's progress, in bytes: `done` of `total` (its length, when it
/// has one; the server works out the fraction).
fn progress_body(message: &str, done: u64, total: Option<u64>) -> serde_json::Value {
    let mut body = serde_json::json!({ "message": message, "done": done, "unit": "bytes" });
    // A body that runs past its declared length fails its fetch; until it
    // does, it has no total, rather than a `done` over it.
    if let Some(total) = total.filter(|&t| done <= t) {
        body["total"] = total.into();
    }
    body
}

/// Write an input's progress ([`progress_body`]) to the job's progress file
/// `root/rel`, atomically (temp file + rename) so a reader never sees half a
/// file, and never through a link.
async fn write_progress(
    (root, rel, perms): (&Path, &Path, safefs::Perms),
    message: &str,
    done: u64,
    total: Option<u64>,
) {
    let body = serde_json::to_vec(&progress_body(message, done, total)).expect("json");
    let (root, rel) = (root.to_path_buf(), rel.to_path_buf());
    let shown = rel.display().to_string();
    let written = safefs::blocking(move || safefs::replace_file(&root, &rel, &body, perms)).await;
    if let Err(e) = written {
        tracing::debug!("writing progress {shown}: {e}");
    }
}

/// reqwest's top-level errors hide the cause ("error sending request").
pub(crate) fn error_chain(e: &dyn std::error::Error) -> String {
    let mut out = e.to_string();
    let mut source = e.source();
    while let Some(s) = source {
        out.push_str(": ");
        out.push_str(&s.to_string());
        source = s.source();
    }
    out
}

/// Which resolved addresses a [`GuardedResolver`] hands to the connector.
#[derive(Clone)]
pub(crate) enum AddrPolicy {
    /// Inputs and outputs: public addresses only, unless `INPUT_ALLOW_PRIVATE`.
    Inputs { allow_private: bool },
    /// Webhooks: public addresses, plus what `CALLBACK_ALLOW` lists.
    Callbacks(crate::webhook::Targets),
}

/// Resolves names like the system resolver, minus the addresses its policy
/// refuses. The connection is made to the addresses it returns, so what was
/// checked is what is connected to (a DNS answer can't change in between).
pub(crate) struct GuardedResolver {
    policy: AddrPolicy,
}

impl GuardedResolver {
    pub(crate) fn new(policy: AddrPolicy) -> Self {
        GuardedResolver { policy }
    }
}

impl Resolve for GuardedResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let policy = self.policy.clone();
        Box::pin(async move {
            let host = name.as_str().to_owned();
            let found = tokio::net::lookup_host((host.as_str(), 0)).await?;
            let addrs: Vec<SocketAddr> = match &policy {
                AddrPolicy::Inputs { allow_private } => found
                    .filter(|a| *allow_private || is_public(a.ip()))
                    .collect(),
                AddrPolicy::Callbacks(targets) => {
                    let listed = targets.host_listed(&host);
                    found
                        .filter(|a| targets.addr_allowed(listed, a.ip()))
                        .collect()
                }
            };
            if addrs.is_empty() {
                return Err(Box::new(Refused(match policy {
                    AddrPolicy::Inputs { .. } => format!(
                        "{host} resolves only to non-public addresses (INPUT_ALLOW_PRIVATE is off)"
                    ),
                    // No host name: errors about callbacks never carry any part of the URL.
                    AddrPolicy::Callbacks(_) => "the callback host resolves only to refused \
                                                 addresses (non-public and not in CALLBACK_ALLOW)"
                        .to_string(),
                }))
                    as Box<dyn std::error::Error + Send + Sync>);
            }
            Ok(Box::new(addrs.into_iter()) as Addrs)
        })
    }
}

fn literal_non_public(url: &Url) -> bool {
    match url.host() {
        Some(url::Host::Ipv4(ip)) => !is_public(IpAddr::V4(ip)),
        Some(url::Host::Ipv6(ip)) => !is_public(IpAddr::V6(ip)),
        _ => false,
    }
}

/// Globally reachable unicast: a stable stand-in for `IpAddr::is_global`,
/// stricter where in doubt. The one check for inputs, outputs (and webhook
/// callbacks): an address is public only if IANA's special-purpose registries
/// call it globally reachable.
///
/// - IPv4: not private, loopback, link-local, shared (CGNAT), "this
///   network", IETF protocol assignments (`192.0.0.0/24`, which holds a
///   legacy cloud metadata address), the retired 6to4 relay anycast
///   (`192.88.99.0/24`), benchmarking, documentation, multicast, reserved or
///   broadcast.
/// - IPv6 forms that carry an IPv4 address are judged by that address:
///   IPv4-mapped (`::ffff:a.b.c.d`), IPv4-compatible (`::a.b.c.d`),
///   IPv4-translated (`::ffff:0:a.b.c.d`, SIIT), NAT64 (`64:ff9b::/96`) and
///   6to4 (`2002::/16`).
/// - Other IPv6: only global unicast (`2000::/3`), minus the IETF protocol
///   assignments (`2001::/23`: Teredo, benchmarking, ORCHID, …) and the
///   documentation blocks (`2001:db8::/32`, `3fff::/20`). So loopback,
///   unspecified, unique local, link-local, site-local, multicast,
///   discard-only, local-use NAT64 and every unassigned block are not.
pub(crate) fn is_public(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            let [a, b, c, _] = v4.octets();
            !(v4.is_private()
                || v4.is_loopback()
                || v4.is_link_local()
                || v4.is_unspecified()
                || v4.is_broadcast()
                || v4.is_documentation()
                || v4.is_multicast()
                || a == 0
                || (a == 100 && (64..128).contains(&b)) // shared address space (CGNAT)
                || (a == 192 && b == 0 && c == 0) // IETF protocol assignments
                || (a == 192 && b == 88 && c == 99) // 6to4 relay anycast (retired)
                || (a == 198 && (b == 18 || b == 19)) // benchmarking
                || a >= 240) // reserved
        }
        IpAddr::V6(v6) => {
            let s = v6.segments();
            let v4 = |hi: u16, lo: u16| {
                IpAddr::V4(std::net::Ipv4Addr::from(
                    (u32::from(hi) << 16) | u32::from(lo),
                ))
            };
            match s {
                // IPv4-mapped and IPv4-translated (SIIT).
                [0, 0, 0, 0, 0, 0xffff, hi, lo] | [0, 0, 0, 0, 0xffff, 0, hi, lo] => {
                    is_public(v4(hi, lo))
                }
                // IPv4-compatible (deprecated), but not `::` or `::1`.
                [0, 0, 0, 0, 0, 0, hi, lo] => (hi, lo) > (0, 1) && is_public(v4(hi, lo)),
                // NAT64, well-known prefix.
                [0x64, 0xff9b, 0, 0, 0, 0, hi, lo] => is_public(v4(hi, lo)),
                // 6to4.
                [0x2002, hi, lo, ..] => is_public(v4(hi, lo)),
                // IETF protocol assignments (Teredo, benchmarking, …).
                [0x2001, b, ..] if b < 0x200 => false,
                // Documentation.
                [0x2001, 0x0db8, ..] => false,
                [0x3fff, b, ..] if b < 0x1000 => false,
                // Global unicast is 2000::/3; nothing outside it is public.
                [first, ..] => first & 0xe000 == 0x2000,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An input's progress counts its bytes: `done`, `total` once its
    /// length is known (never under `done`), and the server's reading of it
    /// gives the fraction.
    #[test]
    fn an_input_s_progress_is_in_bytes() {
        use serde_json::json;
        let read = |v: serde_json::Value| crate::progress::read(&serde_json::to_vec(&v).unwrap());
        assert_eq!(
            progress_body("fetching input 1/2 (a.bin)", 0, None),
            json!({"message": "fetching input 1/2 (a.bin)", "done": 0, "unit": "bytes"})
        );
        let mid = progress_body("fetching input 1/2 (a.bin)", 25, Some(100));
        assert_eq!(
            read(mid),
            Some(
                json!({"message": "fetching input 1/2 (a.bin)", "done": 25, "total": 100,
                        "unit": "bytes", "fraction": 0.25})
            )
        );
        assert_eq!(
            progress_body("x", 101, Some(100)),
            json!({"message": "x", "done": 101, "unit": "bytes"})
        );
    }

    #[test]
    fn public_addresses() {
        for ip in ["8.8.8.8", "1.1.1.1", "2606:4700:4700::1111"] {
            assert!(is_public(ip.parse().unwrap()), "{ip}");
        }
        for ip in [
            "127.0.0.1",
            "10.1.2.3",
            "172.16.0.1",
            "192.168.1.1",
            "169.254.169.254",
            "100.64.0.1",
            "0.0.0.0",
            "::1",
            "fd00::1",
            "fe80::1",
            "::ffff:127.0.0.1",
            "::ffff:10.0.0.1",
        ] {
            assert!(!is_public(ip.parse().unwrap()), "{ip}");
        }
    }

    /// M2 (review test R6): 192.0.0.0/24 (IETF protocol assignments, RFC
    /// 6890) is not globally reachable, and 192.0.0.192 is a legacy cloud
    /// metadata address. 192.88.99.0/24 is the retired 6to4 relay anycast.
    #[test]
    fn special_purpose_ipv4_blocks_are_not_public() {
        let open: Vec<&str> = ["192.0.0.192", "192.0.0.1", "192.0.0.170", "192.88.99.1"]
            .into_iter()
            .filter(|ip| is_public(ip.parse().unwrap()))
            .collect();
        assert!(open.is_empty(), "public for inputs: {open:?}");
        for ip in ["192.0.1.1", "192.31.196.1", "192.88.98.1", "192.169.0.1"] {
            assert!(is_public(ip.parse().unwrap()), "{ip}");
        }
    }

    /// L2 (review test R7) and I2 (R8): IPv6 forms that carry an IPv4
    /// address (NAT64, 6to4, IPv4-compatible, SIIT's IPv4-translated) are
    /// judged by that address, and only global unicast (`2000::/3`) outside
    /// the special-purpose blocks is public.
    #[test]
    fn ipv6_forms_that_carry_ipv4_and_special_blocks() {
        let open: Vec<&str> = [
            "64:ff9b::a9fe:a9fe", // NAT64 of 169.254.169.254
            "64:ff9b::a00:1",     // NAT64 of 10.0.0.1
            "64:ff9b:1::a00:1",   // local-use NAT64
            "2002:a9fe:a9fe::1",  // 6to4 of 169.254.169.254
            "2002:7f00:1::1",     // 6to4 of 127.0.0.1
            "::a00:1",            // IPv4-compatible 10.0.0.1
            "::ffff:0:7f00:1",    // IPv4-translated 127.0.0.1
            "::ffff:0:a9fe:a9fe", // IPv4-translated 169.254.169.254
            "2001::1",            // Teredo
            "2001:2::1",          // benchmarking
            "3fff::1",            // documentation (RFC 9637)
            "100::1",             // discard-only
            "100:0:0:1::1",       // dummy prefix (RFC 9780)
            "fec0::1",            // site-local
            "5f00::1",            // SRv6 SIDs
            "::2",                // reserved
        ]
        .into_iter()
        .filter(|ip| is_public(ip.parse().unwrap()))
        .collect();
        assert!(open.is_empty(), "public for input fetching: {open:?}");
        for ip in [
            "2606:4700:4700::1111",
            "2a00:1450:4001::1",
            "64:ff9b::808:808", // NAT64 of 8.8.8.8
            "2002:808:808::1",  // 6to4 of 8.8.8.8
            "::ffff:0:808:808", // IPv4-translated 8.8.8.8
        ] {
            assert!(is_public(ip.parse().unwrap()), "{ip}");
        }
    }

    #[test]
    fn input_validation() {
        assert!(
            validate(
                "audio.flac",
                "https://example.com/a?X-Amz-Signature=s",
                false
            )
            .is_ok()
        );
        assert!(validate("../x", "https://example.com/a", false).is_err());
        assert!(validate(".hidden", "https://example.com/a", false).is_err());
        assert!(validate("a", "file:///etc/passwd", false).is_err());
        assert!(validate("a", "http://169.254.169.254/latest", false).is_err());
        assert!(validate("a", "http://127.0.0.1:9000/b/k", true).is_ok());
    }

    /// Review N1: a redacted URL kept its whole path, up to 8 MB of it,
    /// into every log line and job error that named it. The path is cut.
    #[test]
    fn n1_redaction_bounds_the_path() {
        let long = format!(
            "https://store.example.com/b/{}?X-Amz-Signature=s",
            "a".repeat(8000)
        );
        let shown = redact(&long);
        assert!(shown.len() <= 300, "{} bytes", shown.len());
        assert!(
            shown.starts_with("https://store.example.com/b/aaaa") && shown.ends_with('…'),
            "{shown}"
        );
        assert_eq!(
            redact("https://h.example.com/short"),
            "https://h.example.com/short"
        );
    }

    #[test]
    fn redaction_drops_the_query() {
        assert_eq!(
            redact("https://user:pw@r2.example.com/bucket/key.flac?X-Amz-Signature=secret"),
            "https://r2.example.com/bucket/key.flac"
        );
        assert_eq!(
            redact("http://127.0.0.1:9000/b/k?sig=1"),
            "http://127.0.0.1:9000/b/k"
        );
    }
}
