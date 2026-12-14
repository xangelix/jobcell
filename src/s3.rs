//! The little S3 this server needs: put, get, delete and list objects,
//! multipart uploads for large files, and presign downloads. Requests are
//! signed with AWS Signature Version 4 (aws-lc-rs for SHA-256 and HMAC) and
//! sent path-style (`/{bucket}/{key}`), which RustFS, R2, MinIO and AWS all
//! accept.
//!
//! A file larger than the configured part size goes up as a multipart
//! upload (see `multipart.rs`): every part signed with its SHA-256, which
//! the store checks. The client keeps the uploads it has open, so a sweep
//! ([`Client::abort_stale_uploads`]) aborts only the ones nothing here owns:
//! a crash's leftovers, and uploads whose job was cancelled.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use aws_lc_rs::{digest, hmac};
use reqwest::{Method, StatusCode, Url};

use crate::multipart;

/// SHA-256 of an empty body, the payload hash of every bodiless request.
const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
/// The payload hash of a presigned URL: its body is the caller's.
const UNSIGNED_PAYLOAD: &str = "UNSIGNED-PAYLOAD";
/// The largest object a single PUT may create.
pub const MAX_PUT_BYTES: u64 = multipart::MAX_PART;
/// Uploads per ListMultipartUploads page (S3's own maximum).
const LIST_PAGE: usize = 1000;

#[derive(Debug)]
pub enum Error {
    /// The store answered with an error status.
    Status(StatusCode, String),
    /// The request didn't get an answer (connection, timeout, ...).
    Transport(String),
    Io(std::io::Error),
    /// A response that isn't what S3 sends.
    Protocol(String),
    /// A `2xx` whose body reports an error (`CompleteMultipartUpload` can
    /// answer so), and whether S3 says a retry may help.
    InBody(String, bool),
    /// Refused before anything was sent: a file larger than S3 stores.
    TooLarge(String),
    /// Failed here, not at the store (a task that didn't finish).
    Local(String),
}

impl Error {
    /// Worth another attempt: no answer, a `5xx`, a `429`, or an error in a
    /// `2xx` body that S3 calls transient.
    pub fn is_transient(&self) -> bool {
        match self {
            Error::Transport(_) => true,
            Error::Status(status, _) => {
                status.is_server_error() || *status == StatusCode::TOO_MANY_REQUESTS
            }
            Error::InBody(_, transient) => *transient,
            Error::Io(_) | Error::Protocol(_) | Error::TooLarge(_) | Error::Local(_) => false,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Status(status, body) => write!(f, "HTTP {status}: {}", body.trim()),
            Error::Transport(e) => write!(f, "request failed: {e}"),
            Error::Io(e) => write!(f, "{e}"),
            Error::Protocol(e) => write!(f, "unexpected response: {e}"),
            Error::InBody(e, _) => write!(f, "the store answered with an error: {e}"),
            Error::TooLarge(e) | Error::Local(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for Error {}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Error::Io(e)
    }
}

pub type Result<T> = std::result::Result<T, Error>;

/// One entry of a listing.
pub struct Object {
    pub key: String,
}

/// An incomplete multipart upload, as ListMultipartUploads shows it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Upload {
    pub key: String,
    pub id: String,
}

/// How the server's own uploads are split.
#[derive(Clone, Copy, Debug)]
pub struct Parts {
    /// `S3_PART_SIZE_MIB`, in bytes: a larger file goes up in parts of at
    /// least this size (see [`multipart::part_size`]).
    pub size: u64,
    /// `UPLOAD_CONCURRENCY`: parts of one file in flight at once.
    pub concurrency: usize,
    /// `UPLOAD_IDLE_TIMEOUT_SECS`: the longest any request may go without
    /// sending or receiving a byte.
    pub idle: std::time::Duration,
}

/// The multipart uploads this process has open, which a sweep leaves alone.
#[derive(Default)]
struct Live {
    /// Keys whose `CreateMultipartUpload` is in flight (no id known yet).
    creating: HashMap<String, usize>,
    /// (key, upload id) of each upload created and not yet completed or
    /// aborted.
    open: HashSet<(String, String)>,
}

pub struct Client {
    http: reqwest::Client,
    /// Where requests go (`http://rustfs:9000`).
    endpoint: Url,
    /// Where clients fetch presigned URLs from; signed into them.
    public_endpoint: Url,
    bucket: String,
    region: String,
    access_key: String,
    secret_key: String,
    parts: Parts,
    live: Mutex<Live>,
    /// Tests only: called with the key between hashing a payload and
    /// sending it, to change the file in that window.
    #[cfg(test)]
    after_hash: Mutex<Option<AfterHash>>,
}

impl Client {
    pub fn new(
        endpoint: &str,
        public_endpoint: &str,
        bucket: &str,
        region: &str,
        (access_key, secret_key): (&str, &str),
        parts: Parts,
    ) -> std::result::Result<Self, String> {
        if !(multipart::MIN_PART..=multipart::MAX_PART).contains(&parts.size) {
            return Err("the part size must be 5 MiB to 5 GiB".into());
        }
        let parse = |name: &str, raw: &str| -> std::result::Result<Url, String> {
            let url = Url::parse(raw).map_err(|e| format!("{name} {raw:?}: {e}"))?;
            if !matches!(url.scheme(), "http" | "https") || url.host().is_none() {
                return Err(format!("{name} must be an http(s) URL"));
            }
            if url.path() != "/" || url.query().is_some() {
                return Err(format!(
                    "{name} must be just scheme://host[:port], got {raw:?}"
                ));
            }
            Ok(url)
        };
        Ok(Client {
            http: reqwest::Client::builder()
                .connect_timeout(std::time::Duration::from_secs(10))
                .build()
                .map_err(|e| format!("http client: {e}"))?,
            endpoint: parse("S3_ENDPOINT", endpoint)?,
            public_endpoint: parse("S3_PUBLIC_ENDPOINT", public_endpoint)?,
            bucket: bucket.to_string(),
            region: region.to_string(),
            access_key: access_key.to_string(),
            secret_key: secret_key.to_string(),
            parts,
            live: Mutex::default(),
            #[cfg(test)]
            after_hash: Mutex::default(),
        })
    }

    pub async fn put_bytes(&self, key: &str, body: Vec<u8>, content_type: &str) -> Result<()> {
        let hash = hex(digest::digest(&digest::SHA256, &body).as_ref());
        self.send(
            Method::PUT,
            key,
            &[],
            &hash,
            &[("content-type", content_type)],
            Some(Payload::Bytes(body)),
        )
        .await
        .map(drop)
    }

    /// Upload an open file, from its start, into `key`; returns its size.
    /// Up to the part size, one PUT; larger, a multipart upload in parts of
    /// [`multipart::part_size`], up to 5 TiB. Either way every request is
    /// signed with the SHA-256 of the bytes it carries, which the store
    /// checks: the file is read once to hash it and again as it is sent, so
    /// bytes that change in between are refused rather than stored.
    pub async fn put_file(
        self: &Arc<Self>,
        key: &str,
        file: std::fs::File,
        content_type: &str,
    ) -> Result<u64> {
        let len = file.metadata()?.len();
        if len > self.parts.size {
            self.put_parts(key, file, len, content_type).await?;
            return Ok(len);
        }
        let file = Arc::new(file);
        let hash = multipart::sha256(&file, 0, len).await?;
        #[cfg(test)]
        self.hashed(key);
        self.send(
            Method::PUT,
            key,
            &[],
            &hash,
            &[("content-type", content_type)],
            Some(Payload::File(&file, 0, len)),
        )
        .await?;
        Ok(len)
    }

    /// The first `len` bytes of `file` into `key` as a multipart upload:
    /// uniform parts (R2 requires it; the last may be shorter), a few at a
    /// time, each retried; then the completion. Any failure aborts the
    /// upload. Returns the number of parts.
    async fn put_parts(
        self: &Arc<Self>,
        key: &str,
        file: std::fs::File,
        len: u64,
        content_type: &str,
    ) -> Result<u64> {
        let size = multipart::part_size(len, self.parts.size)
            .map_err(|e| Error::TooLarge(format!("{key}: {e}")))?;
        let count = multipart::part_count(len, size);
        let upload = self.create_upload(key, content_type).await?;
        let file = Arc::new(file);
        let sent = async {
            let etags = multipart::each_part(count, self.parts.concurrency, |n| {
                let (offset, part_len) = multipart::part_range(n, size, len);
                let (file, id) = (&file, upload.id.as_str());
                async move {
                    let what = format!("uploading part {n} of {count} of {key}");
                    multipart::retry(&what, Error::is_transient, || {
                        self.upload_part(key, id, n, file, (offset, part_len))
                    })
                    .await
                }
            })
            .await?;
            let what = format!("completing the upload of {key}");
            multipart::retry(&what, Error::is_transient, || {
                self.complete_upload(key, &upload.id, &etags)
            })
            .await
        };
        match sent.await {
            Ok(()) => {
                upload.close();
                Ok(count)
            }
            Err(e) => {
                upload.abort().await;
                Err(e)
            }
        }
    }

    /// `CreateMultipartUpload`, the upload recorded as this process's own
    /// from before the request is sent (by key, until its id is known), so a
    /// sweep never takes it for a leftover. It runs as a task of its own, to
    /// the end even if the upload is given up meanwhile (its job cancelled):
    /// then nothing takes the open upload, and dropping it aborts it.
    async fn create_upload(self: &Arc<Self>, key: &str, content_type: &str) -> Result<OpenUpload> {
        let (client, key, content_type) = (self.clone(), key.to_string(), content_type.to_string());
        let what = format!("starting the upload of {key}");
        let task = tokio::spawn(async move {
            let _creating = Creating::new(&client, &key);
            let query = [("uploads", String::new())];
            let xml = multipart::retry(&what, Error::is_transient, || async {
                let headers = [("content-type", content_type.as_str())];
                let resp = client
                    .send(Method::POST, &key, &query, EMPTY_SHA256, &headers, None)
                    .await?;
                client.text(resp).await
            })
            .await?;
            let id = tag(&xml, "UploadId")
                .filter(|id| !id.is_empty())
                .ok_or_else(|| {
                    Error::Protocol("CreateMultipartUpload answered no UploadId".into())
                })?;
            client
                .live
                .lock()
                .unwrap()
                .open
                .insert((key.clone(), id.clone()));
            Ok(OpenUpload {
                client: client.clone(),
                key,
                id,
                closed: false,
            })
        });
        task.await
            .map_err(|e| Error::Local(format!("starting an upload: {e}")))?
    }

    /// `UploadPart`: `range` (offset, length) of `file` as part `n`, signed
    /// with its SHA-256 (the store checks it, so a file that changed between
    /// hashing and sending is refused). Returns the part's ETag.
    async fn upload_part(
        &self,
        key: &str,
        upload_id: &str,
        n: u64,
        file: &Arc<std::fs::File>,
        (offset, len): (u64, u64),
    ) -> Result<String> {
        let hash = multipart::sha256(file, offset, len).await?;
        #[cfg(test)]
        self.hashed(key);
        let query = [
            ("partNumber", n.to_string()),
            ("uploadId", upload_id.to_string()),
        ];
        let body = Payload::File(file, offset, len);
        let resp = self
            .send(Method::PUT, key, &query, &hash, &[], Some(body))
            .await?;
        etag(&resp)
    }

    /// `CompleteMultipartUpload`. A `200` whose body is an `<Error>` (or
    /// isn't a result) is a failure.
    async fn complete_upload(&self, key: &str, upload_id: &str, etags: &[String]) -> Result<()> {
        let xml = multipart::complete_xml(etags);
        let hash = hex(digest::digest(&digest::SHA256, xml.as_bytes()).as_ref());
        let query = [("uploadId", upload_id.to_string())];
        let resp = self
            .send(
                Method::POST,
                key,
                &query,
                &hash,
                &[("content-type", "application/xml")],
                Some(Payload::Bytes(xml.into_bytes())),
            )
            .await?;
        multipart::check_complete(&self.text(resp).await?)
            .map_err(|f| Error::InBody(f.detail, f.transient))
    }

    /// `AbortMultipartUpload`, retried; an upload that is already gone (an
    /// earlier abort, or one completed after all) is not an error.
    pub async fn abort_upload(&self, key: &str, upload_id: &str) -> Result<()> {
        let query = [("uploadId", upload_id.to_string())];
        let what = format!("aborting the upload of {key}");
        multipart::retry(&what, Error::is_transient, || async {
            match self
                .send(Method::DELETE, key, &query, EMPTY_SHA256, &[], None)
                .await
            {
                Ok(_) | Err(Error::Status(StatusCode::NOT_FOUND, _)) => Ok(()),
                Err(e) => Err(e),
            }
        })
        .await
    }

    /// Every incomplete multipart upload under `prefix`
    /// (ListMultipartUploads, all pages of `page` uploads).
    pub async fn list_uploads(&self, prefix: &str, page: usize) -> Result<Vec<Upload>> {
        let mut out = Vec::new();
        let mut marker: Option<(String, Option<String>)> = None;
        loop {
            let mut query = vec![
                ("uploads", String::new()),
                ("prefix", prefix.to_string()),
                ("max-uploads", page.to_string()),
            ];
            if let Some((key, id)) = &marker {
                query.push(("key-marker", key.clone()));
                if let Some(id) = id {
                    query.push(("upload-id-marker", id.clone()));
                }
            }
            let resp = self
                .send(Method::GET, "", &query, EMPTY_SHA256, &[], None)
                .await?;
            let listed = parse_uploads(&self.text(resp).await?)?;
            out.extend(listed.uploads);
            match listed.next {
                None => return Ok(out),
                Some(next) if marker.as_ref() == Some(&next) => {
                    return Err(Error::Protocol(
                        "ListMultipartUploads: a truncated page that doesn't move on".into(),
                    ));
                }
                Some(next) => marker = Some(next),
            }
        }
    }

    /// Abort every incomplete multipart upload under `prefix` whose key
    /// `ours` accepts, except the ones this process has open (or is
    /// opening): what a crash left behind, and the uploads of jobs cancelled
    /// mid-upload. Returns how many it aborted.
    pub async fn abort_stale_uploads(
        &self,
        prefix: &str,
        ours: impl Fn(&str) -> bool,
    ) -> Result<usize> {
        let mut aborted = 0;
        for upload in self.list_uploads(prefix, LIST_PAGE).await? {
            if !upload.key.starts_with(prefix) || !ours(&upload.key) || self.is_live(&upload) {
                continue;
            }
            tracing::info!("aborting an incomplete upload of {}", upload.key);
            // One that can't be aborted keeps no other one: the next sweep
            // tries it again.
            match self.abort_upload(&upload.key, &upload.id).await {
                Ok(()) => aborted += 1,
                Err(e) => tracing::warn!("aborting an incomplete upload of {}: {e}", upload.key),
            }
        }
        Ok(aborted)
    }

    /// Whether this process has the upload open, or is opening one of its key.
    fn is_live(&self, upload: &Upload) -> bool {
        let live = self.live.lock().unwrap();
        live.creating.contains_key(&upload.key)
            || live.open.contains(&(upload.key.clone(), upload.id.clone()))
    }

    /// The object's bytes, or `None` if there is no such object.
    pub async fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        match self
            .send(Method::GET, key, &[], EMPTY_SHA256, &[], None)
            .await
        {
            Ok(resp) => {
                let (idle, total) = (self.parts.idle, multipart::ANSWER_DEADLINE);
                let body = multipart::read_body(resp, usize::MAX, idle, total).await;
                body.map_err(Error::Transport)
            }
            Err(Error::Status(StatusCode::NOT_FOUND, _)) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Delete `key`; deleting a missing object is not an error.
    pub async fn delete(&self, key: &str) -> Result<()> {
        match self
            .send(Method::DELETE, key, &[], EMPTY_SHA256, &[], None)
            .await
        {
            Ok(_) | Err(Error::Status(StatusCode::NOT_FOUND, _)) => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// Every object under `prefix` (ListObjectsV2, all pages).
    pub async fn list(&self, prefix: &str) -> Result<Vec<Object>> {
        let mut out = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let mut query = vec![
                ("list-type", "2".to_string()),
                ("prefix", prefix.to_string()),
            ];
            if let Some(t) = &token {
                query.push(("continuation-token", t.clone()));
            }
            let resp = self
                .send(Method::GET, "", &query, EMPTY_SHA256, &[], None)
                .await?;
            let page = parse_list(&self.text(resp).await?)?;
            out.extend(page.objects);
            match page.next {
                Some(next) => token = Some(next),
                None => return Ok(out),
            }
        }
    }

    /// Fails unless the bucket exists and the credentials can list it.
    pub async fn check_bucket(&self) -> Result<()> {
        let query = [
            ("list-type", "2".to_string()),
            ("max-keys", "1".to_string()),
        ];
        self.send(Method::GET, "", &query, EMPTY_SHA256, &[], None)
            .await
            .map(drop)
    }

    /// Create the bucket (in the endpoint's default region).
    pub async fn create_bucket(&self) -> Result<()> {
        self.send(Method::PUT, "", &[], EMPTY_SHA256, &[], None)
            .await
            .map(drop)
    }

    /// A URL that lets anyone `GET` `key` for `expires_secs` (max 7 days),
    /// addressed to the public endpoint. Signing is local: no request is made.
    pub fn presign_get(&self, key: &str, expires_secs: u32) -> String {
        self.presign(Method::GET, key, &[], expires_secs)
    }

    /// A URL that lets anyone send `method` to `key` with `query` for
    /// `expires_secs` (max 7 days), as a caller presigns its own bucket's
    /// multipart requests for an output (`UploadPart` with `partNumber` and
    /// `uploadId`, say). The payload is unsigned.
    pub fn presign(
        &self,
        method: Method,
        key: &str,
        query: &[(&str, String)],
        expires_secs: u32,
    ) -> String {
        let now = AmzTime::now();
        let host = host_header(&self.public_endpoint);
        let path = self.path(key);
        let creds = Credentials {
            access_key: &self.access_key,
            secret_key: &self.secret_key,
            region: &self.region,
        };
        let request = Presign {
            method: method.as_str(),
            host: &host,
            path: &path,
            query,
        };
        let query = presign_query(&creds, &now, &request, expires_secs.clamp(1, 7 * 24 * 3600));
        format!(
            "{}{}?{query}",
            self.public_endpoint.as_str().trim_end_matches('/'),
            path
        )
    }

    /// A response's body as text, read within the idle timeout.
    async fn text(&self, resp: reqwest::Response) -> Result<String> {
        multipart::read_body(
            resp,
            usize::MAX,
            self.parts.idle,
            multipart::ANSWER_DEADLINE,
        )
        .await
        .map_err(Error::Transport)
        .map(|b| String::from_utf8_lossy(&b.unwrap_or_default()).into_owned())
    }

    fn path(&self, key: &str) -> String {
        if key.is_empty() {
            format!("/{}", self.bucket)
        } else {
            format!("/{}/{}", self.bucket, uri_encode(key, false))
        }
    }

    /// One signed request. `headers` are lowercase names, all signed. It
    /// is given up once it goes `UPLOAD_IDLE_TIMEOUT_SECS` without a chunk of
    /// its body taken to be sent, or without its answer once all of it is.
    async fn send(
        &self,
        method: Method,
        key: &str,
        query: &[(&str, String)],
        payload_hash: &str,
        headers: &[(&str, &str)],
        body: Option<Payload<'_>>,
    ) -> Result<reqwest::Response> {
        let now = AmzTime::now();
        let path = self.path(key);
        let canonical_query = canonical_query(query.iter().map(|(k, v)| (*k, v.as_str())));
        let headers: Vec<(String, String)> = [
            ("host", host_header(&self.endpoint).as_str()),
            ("x-amz-content-sha256", payload_hash),
            ("x-amz-date", now.stamp.as_str()),
        ]
        .iter()
        .chain(headers)
        .map(|(n, v)| (n.to_string(), v.to_string()))
        .collect();
        let creds = Credentials {
            access_key: &self.access_key,
            secret_key: &self.secret_key,
            region: &self.region,
        };
        let authorization = authorization(
            &creds,
            &now,
            method.as_str(),
            &path,
            &canonical_query,
            &headers,
            payload_hash,
        );

        let mut url = format!("{}{path}", self.endpoint.as_str().trim_end_matches('/'));
        if !canonical_query.is_empty() {
            url = format!("{url}?{canonical_query}");
        }
        let mut req = self
            .http
            .request(method, url)
            .header("authorization", authorization);
        for (name, value) in headers.iter().filter(|(n, _)| n != "host") {
            req = req.header(name, value);
        }
        let progress = multipart::Progress::new();
        req = match body {
            None => req,
            Some(Payload::Bytes(bytes)) => req.header("content-length", bytes.len()).body(bytes),
            Some(Payload::File(file, offset, len)) => req
                .header("content-length", len)
                .body(multipart::body(file, offset, len, &progress)),
        };
        let idle = self.parts.idle;
        let resp = multipart::unless_idle(&progress, idle, req.send())
            .await
            .ok_or_else(|| Error::Transport(format!("stalled for {idle:?}")))?
            .map_err(|e| Error::Transport(e.without_url().to_string()))?;
        let status = resp.status();
        if status.is_success() {
            return Ok(resp);
        }
        // S3 errors are XML: <Error><Code>NoSuchBucket</Code><Message>…</Message></Error>.
        let text = multipart::read_body(resp, 64 * 1024, idle, idle)
            .await
            .ok()
            .flatten()
            .map(|b| String::from_utf8_lossy(&b).into_owned())
            .unwrap_or_default();
        let detail = match (tag(&text, "Code"), tag(&text, "Message")) {
            (Some(code), Some(message)) => format!("{code}: {message}"),
            (Some(code), None) => code,
            _ => text.chars().take(256).collect(),
        };
        Err(Error::Status(status, detail))
    }
}

/// See `Client::after_hashing`.
#[cfg(test)]
type AfterHash = Arc<dyn Fn(&str) + Send + Sync>;

#[cfg(test)]
impl Client {
    /// Call `f` with the key whenever a payload has been hashed and is
    /// about to be sent.
    pub fn after_hashing(&self, f: impl Fn(&str) + Send + Sync + 'static) {
        *self.after_hash.lock().unwrap() = Some(Arc::new(f));
    }

    fn hashed(&self, key: &str) {
        let hook = self.after_hash.lock().unwrap().clone();
        if let Some(f) = hook {
            f(key);
        }
    }

    /// `CreateMultipartUpload` as a caller makes it for an output (not one
    /// of this process's own uploads): the upload's id.
    pub async fn start_upload(&self, key: &str) -> Result<String> {
        let query = [("uploads", String::new())];
        let resp = self
            .send(Method::POST, key, &query, EMPTY_SHA256, &[], None)
            .await?;
        tag(&self.text(resp).await?, "UploadId")
            .ok_or_else(|| Error::Protocol("CreateMultipartUpload answered no UploadId".into()))
    }
}

/// Marks a key as being opened (`CreateMultipartUpload` in flight) for as
/// long as it lives.
struct Creating<'a> {
    client: &'a Client,
    key: String,
}

impl<'a> Creating<'a> {
    fn new(client: &'a Client, key: &str) -> Self {
        *client
            .live
            .lock()
            .unwrap()
            .creating
            .entry(key.to_string())
            .or_default() += 1;
        Creating {
            client,
            key: key.to_string(),
        }
    }
}

impl Drop for Creating<'_> {
    fn drop(&mut self) {
        let mut live = self.client.live.lock().unwrap();
        if let Some(n) = live.creating.get_mut(&self.key) {
            *n -= 1;
            if *n == 0 {
                live.creating.remove(&self.key);
            }
        }
    }
}

/// A multipart upload this process opened. It stays this process's own
/// (a sweep leaves it alone) until it is dropped; dropped before it was
/// completed or aborted (its job was cancelled mid-upload), it is aborted in
/// the background.
struct OpenUpload {
    client: Arc<Client>,
    key: String,
    id: String,
    /// Completed or aborted: nothing left to abort.
    closed: bool,
}

impl OpenUpload {
    /// Completed.
    fn close(mut self) {
        self.closed = true;
    }

    /// Failed: abort it now (a failure is logged; the next sweep retries).
    async fn abort(mut self) {
        if let Err(e) = self.client.abort_upload(&self.key, &self.id).await {
            tracing::warn!(
                "aborting the upload of {}: {e} (the janitor retries)",
                self.key
            );
        }
        self.closed = true;
    }
}

impl Drop for OpenUpload {
    fn drop(&mut self) {
        let (key, id) = (std::mem::take(&mut self.key), std::mem::take(&mut self.id));
        self.client
            .live
            .lock()
            .unwrap()
            .open
            .remove(&(key.clone(), id.clone()));
        if self.closed {
            return;
        }
        // Without a runtime (none is shutting down here) the next sweep
        // aborts it.
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            let client = self.client.clone();
            rt.spawn(async move {
                if let Err(e) = client.abort_upload(&key, &id).await {
                    tracing::warn!("aborting the upload of {key}: {e} (the janitor retries)");
                }
            });
        }
    }
}

/// What a request carries.
enum Payload<'a> {
    Bytes(Vec<u8>),
    /// `len` bytes of a file from an offset, read as they are sent.
    File(&'a Arc<std::fs::File>, u64, u64),
}

/// The `ETag` an `UploadPart` answered with.
fn etag(resp: &reqwest::Response) -> Result<String> {
    multipart::etag(resp).map_err(|e| Error::Protocol(format!("UploadPart answered {e}")))
}

struct Credentials<'a> {
    access_key: &'a str,
    secret_key: &'a str,
    region: &'a str,
}

/// What a presigned URL is for.
struct Presign<'a> {
    method: &'a str,
    host: &'a str,
    path: &'a str,
    /// The request's own query parameters (besides the `X-Amz-*` ones).
    query: &'a [(&'a str, String)],
}

/// The request time in SigV4's two formats.
struct AmzTime {
    /// `20130524T000000Z`
    stamp: String,
    /// `20130524`
    date: String,
}

impl AmzTime {
    fn now() -> Self {
        let secs = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        Self::at(secs)
    }

    fn at(unix: u64) -> Self {
        let (days, rem) = (unix / 86_400, unix % 86_400);
        let (y, m, d) = civil_from_days(days as i64);
        let date = format!("{y:04}{m:02}{d:02}");
        let stamp = format!(
            "{date}T{:02}{:02}{:02}Z",
            rem / 3600,
            rem / 60 % 60,
            rem % 60
        );
        AmzTime { stamp, date }
    }
}

/// Days since 1970-01-01 to (year, month, day), proleptic Gregorian
/// (Howard Hinnant's `civil_from_days`).
pub(crate) fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (yoe + era * 400 + i64::from(m <= 2), m, d)
}

fn host_header(url: &Url) -> String {
    match url.port() {
        Some(port) => format!("{}:{port}", url.host_str().unwrap_or_default()),
        None => url.host_str().unwrap_or_default().to_string(),
    }
}

/// SigV4 URI encoding: unreserved characters stay, everything else is
/// `%XX`; `/` stays in paths and is encoded in query components.
fn uri_encode(s: &str, encode_slash: bool) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            b'/' if !encode_slash => out.push('/'),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// Query parameters encoded and sorted, as both the URL and the signature use them.
fn canonical_query<'a>(params: impl Iterator<Item = (&'a str, &'a str)>) -> String {
    let mut pairs: Vec<(String, String)> = params
        .map(|(k, v)| (uri_encode(k, true), uri_encode(v, true)))
        .collect();
    pairs.sort();
    pairs
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&")
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn hmac_sha256(key: &[u8], data: &str) -> Vec<u8> {
    hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, key), data.as_bytes())
        .as_ref()
        .to_vec()
}

fn scope(creds: &Credentials<'_>, time: &AmzTime) -> String {
    format!("{}/{}/s3/aws4_request", time.date, creds.region)
}

/// The SigV4 signature of a canonical request.
fn signature(creds: &Credentials<'_>, time: &AmzTime, canonical_request: &str) -> String {
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{}\n{}\n{}",
        time.stamp,
        scope(creds, time),
        hex(digest::digest(&digest::SHA256, canonical_request.as_bytes()).as_ref())
    );
    let k_date = hmac_sha256(format!("AWS4{}", creds.secret_key).as_bytes(), &time.date);
    let k_region = hmac_sha256(&k_date, creds.region);
    let k_service = hmac_sha256(&k_region, "s3");
    let k_signing = hmac_sha256(&k_service, "aws4_request");
    hex(&hmac_sha256(&k_signing, &string_to_sign))
}

/// The `Authorization` header for a request. `headers` are lowercase names
/// (all of them signed, `host` included).
fn authorization(
    creds: &Credentials<'_>,
    time: &AmzTime,
    method: &str,
    path: &str,
    canonical_query: &str,
    headers: &[(String, String)],
    payload_hash: &str,
) -> String {
    let mut headers: Vec<&(String, String)> = headers.iter().collect();
    headers.sort();
    let canonical_headers: String = headers
        .iter()
        .map(|(n, v)| format!("{n}:{}\n", v.trim()))
        .collect();
    let signed_headers = headers
        .iter()
        .map(|(n, _)| n.as_str())
        .collect::<Vec<_>>()
        .join(";");
    let canonical_request = format!(
        "{method}\n{path}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
    );
    format!(
        "AWS4-HMAC-SHA256 Credential={}/{},SignedHeaders={signed_headers},Signature={}",
        creds.access_key,
        scope(creds, time),
        signature(creds, time, &canonical_request)
    )
}

/// The query string of a presigned request (signature last).
fn presign_query(
    creds: &Credentials<'_>,
    time: &AmzTime,
    request: &Presign<'_>,
    expires: u32,
) -> String {
    let credential = format!("{}/{}", creds.access_key, scope(creds, time));
    let expires = expires.to_string();
    let query = canonical_query(
        [
            ("X-Amz-Algorithm", "AWS4-HMAC-SHA256"),
            ("X-Amz-Credential", credential.as_str()),
            ("X-Amz-Date", time.stamp.as_str()),
            ("X-Amz-Expires", expires.as_str()),
            ("X-Amz-SignedHeaders", "host"),
        ]
        .into_iter()
        .chain(request.query.iter().map(|(k, v)| (*k, v.as_str()))),
    );
    let (method, path, host) = (request.method, request.path, request.host);
    let canonical_request =
        format!("{method}\n{path}\n{query}\nhost:{host}\n\nhost\n{UNSIGNED_PAYLOAD}");
    format!(
        "{query}&X-Amz-Signature={}",
        signature(creds, time, &canonical_request)
    )
}

struct ListPage {
    objects: Vec<Object>,
    /// The continuation token, when the listing is truncated.
    next: Option<String>,
}

/// The few fields of a ListObjectsV2 response we use.
fn parse_list(xml: &str) -> Result<ListPage> {
    let mut objects = Vec::new();
    let mut rest = xml;
    while let Some(start) = rest.find("<Contents>") {
        let after = &rest[start..];
        let end = after
            .find("</Contents>")
            .ok_or_else(|| Error::Protocol("unterminated <Contents>".into()))?;
        let entry = &after[..end];
        let key =
            tag(entry, "Key").ok_or_else(|| Error::Protocol("<Contents> without <Key>".into()))?;
        objects.push(Object { key });
        rest = &after[end..];
    }
    let truncated = tag(xml, "IsTruncated").as_deref() == Some("true");
    let next = if truncated {
        Some(
            tag(xml, "NextContinuationToken")
                .ok_or_else(|| Error::Protocol("truncated listing without a token".into()))?,
        )
    } else {
        None
    };
    Ok(ListPage { objects, next })
}

struct UploadPage {
    uploads: Vec<Upload>,
    /// The key and upload-id markers of the next page, when truncated.
    next: Option<(String, Option<String>)>,
}

/// The few fields of a ListMultipartUploads response we use.
fn parse_uploads(xml: &str) -> Result<UploadPage> {
    let mut uploads = Vec::new();
    let mut rest = xml;
    while let Some(start) = rest.find("<Upload>") {
        let after = &rest[start..];
        let end = after
            .find("</Upload>")
            .ok_or_else(|| Error::Protocol("unterminated <Upload>".into()))?;
        let entry = &after[..end];
        let missing = |what: &str| Error::Protocol(format!("<Upload> without <{what}>"));
        let key = tag(entry, "Key").ok_or_else(|| missing("Key"))?;
        let id = tag(entry, "UploadId").ok_or_else(|| missing("UploadId"))?;
        uploads.push(Upload { key, id });
        rest = &after[end..];
    }
    let next = if tag(xml, "IsTruncated").as_deref() == Some("true") {
        let key = tag(xml, "NextKeyMarker")
            .filter(|k| !k.is_empty())
            .ok_or_else(|| {
                Error::Protocol("truncated upload listing without a NextKeyMarker".into())
            })?;
        Some((
            key,
            tag(xml, "NextUploadIdMarker").filter(|i| !i.is_empty()),
        ))
    } else {
        None
    };
    Ok(UploadPage { uploads, next })
}

/// The unescaped text of the first `<name>…</name>` in `xml`.
pub(crate) fn tag(xml: &str, name: &str) -> Option<String> {
    let open = format!("<{name}>");
    let start = xml.find(&open)? + open.len();
    let len = xml[start..].find(&format!("</{name}>"))?;
    Some(unescape(&xml[start..start + len]))
}

/// XML text with its references decoded, in one pass: the five named ones,
/// and numeric ones (`&#13;`, `&#x0D;`, which S3 uses for characters XML 1.0
/// can't hold as they are). Anything else is left as it is.
fn unescape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find('&') {
        out.push_str(&rest[..at]);
        let after = &rest[at..];
        let decoded = after
            .find(';')
            .filter(|&end| end <= 12)
            .and_then(|end| reference(&after[1..end]).map(|c| (c, end)));
        match decoded {
            Some((c, end)) => {
                out.push(c);
                rest = &after[end + 1..];
            }
            None => {
                out.push('&');
                rest = &after[1..];
            }
        }
    }
    out.push_str(rest);
    out
}

/// The character a reference's name (between `&` and `;`) stands for.
fn reference(name: &str) -> Option<char> {
    match name {
        "lt" => Some('<'),
        "gt" => Some('>'),
        "amp" => Some('&'),
        "quot" => Some('"'),
        "apos" => Some('\''),
        _ => {
            let number = name.strip_prefix('#')?;
            let code = match number.strip_prefix(['x', 'X']) {
                Some(hex) => u32::from_str_radix(hex, 16).ok()?,
                None => number.parse().ok()?,
            };
            char::from_u32(code)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // The examples from AWS's "Signature Version 4 signing" docs for S3.
    const CREDS: Credentials<'static> = Credentials {
        access_key: "AKIAIOSFODNN7EXAMPLE",
        secret_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        region: "us-east-1",
    };

    fn example_time() -> AmzTime {
        AmzTime::at(1_369_353_600) // 2013-05-24T00:00:00Z
    }

    #[test]
    fn dates() {
        let t = example_time();
        assert_eq!(
            (t.stamp.as_str(), t.date.as_str()),
            ("20130524T000000Z", "20130524")
        );
        assert_eq!(AmzTime::at(951_782_400).date, "20000229");
        assert_eq!(AmzTime::at(0).stamp, "19700101T000000Z");
    }

    #[test]
    fn signs_a_get_like_the_aws_example() {
        let headers = vec![
            (
                "host".to_string(),
                "examplebucket.s3.amazonaws.com".to_string(),
            ),
            ("range".to_string(), "bytes=0-9".to_string()),
            ("x-amz-content-sha256".to_string(), EMPTY_SHA256.to_string()),
            ("x-amz-date".to_string(), "20130524T000000Z".to_string()),
        ];
        let auth = authorization(
            &CREDS,
            &example_time(),
            "GET",
            "/test.txt",
            "",
            &headers,
            EMPTY_SHA256,
        );
        assert_eq!(
            auth,
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request,\
             SignedHeaders=host;range;x-amz-content-sha256;x-amz-date,\
             Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
        );
    }

    #[test]
    fn presigns_like_the_aws_example() {
        let request = Presign {
            method: "GET",
            host: "examplebucket.s3.amazonaws.com",
            path: "/test.txt",
            query: &[],
        };
        let query = presign_query(&CREDS, &example_time(), &request, 86_400);
        assert!(
            query.ends_with(
                "&X-Amz-Signature=aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404"
            ),
            "{query}"
        );
    }

    #[test]
    fn encodes_like_sigv4() {
        assert_eq!(
            uri_encode("jobs/a b/c+d~e.f", false),
            "jobs/a%20b/c%2Bd~e.f"
        );
        assert_eq!(uri_encode("a/b", true), "a%2Fb");
        assert_eq!(
            canonical_query([("prefix", "jobs/x/"), ("list-type", "2")].into_iter()),
            "list-type=2&prefix=jobs%2Fx%2F"
        );
    }

    #[test]
    fn parses_a_listing() {
        let xml = "<ListBucketResult><IsTruncated>true</IsTruncated>\
            <Contents><Key>jobs/a&amp;b/manifest.json</Key><Size>12</Size></Contents>\
            <Contents><Key>jobs/c</Key><Size>3</Size></Contents>\
            <NextContinuationToken>tok/1=</NextContinuationToken></ListBucketResult>";
        let page = parse_list(xml).unwrap();
        let keys: Vec<_> = page.objects.iter().map(|o| o.key.as_str()).collect();
        assert_eq!(keys, ["jobs/a&b/manifest.json", "jobs/c"]);
        assert_eq!(page.next.as_deref(), Some("tok/1="));
        let last =
            parse_list("<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>")
                .unwrap();
        assert!(last.objects.is_empty() && last.next.is_none());
    }

    /// Review (info): numeric references were left as they were, so a key
    /// holding a character S3 escapes so (`\r`) never matched its upload.
    #[test]
    fn decodes_numeric_references() {
        let xml = "<Key>a&#13;b&#x41;&lt;&amp;#13;&#;&bogus;&#1114112;&</Key>";
        assert_eq!(
            tag(xml, "Key").as_deref(),
            Some("a\rbA<&#13;&#;&bogus;&#1114112;&")
        );
    }

    #[test]
    fn parses_an_upload_listing() {
        let xml = "<ListMultipartUploadsResult><Bucket>b</Bucket><KeyMarker></KeyMarker>\
            <UploadIdMarker></UploadIdMarker><NextKeyMarker>jobs/c</NextKeyMarker>\
            <NextUploadIdMarker>id-3</NextUploadIdMarker><MaxUploads>2</MaxUploads>\
            <IsTruncated>true</IsTruncated>\
            <Upload><Key>jobs/a&amp;b</Key><UploadId>id-1</UploadId><Initiator><ID>x</ID>\
            </Initiator><StorageClass>STANDARD</StorageClass></Upload>\
            <Upload><Key>jobs/c</Key><UploadId>id-3</UploadId></Upload>\
            </ListMultipartUploadsResult>";
        let page = parse_uploads(xml).unwrap();
        let got: Vec<(&str, &str)> = page
            .uploads
            .iter()
            .map(|u| (u.key.as_str(), u.id.as_str()))
            .collect();
        assert_eq!(got, [("jobs/a&b", "id-1"), ("jobs/c", "id-3")]);
        assert_eq!(page.next, Some(("jobs/c".into(), Some("id-3".into()))));
        let last = parse_uploads(
            "<ListMultipartUploadsResult><IsTruncated>false</IsTruncated></ListMultipartUploadsResult>",
        )
        .unwrap();
        assert!(last.uploads.is_empty() && last.next.is_none());
        assert!(
            parse_uploads("<ListMultipartUploadsResult><IsTruncated>true</IsTruncated></ListMultipartUploadsResult>")
                .is_err()
        );
    }

    /// A presigned `UploadPart` signs its own query parameters too, sorted
    /// in with the `X-Amz-*` ones (checked against an independent SigV4
    /// implementation: Python's hmac and hashlib, by the steps of AWS's
    /// docs).
    #[test]
    fn presigns_an_upload_part() {
        let query = [
            ("partNumber", "7".to_string()),
            ("uploadId", "VXBsb2FkIElE".to_string()),
        ];
        let request = Presign {
            method: "PUT",
            host: "examplebucket.s3.amazonaws.com",
            path: "/big%20file.bin",
            query: &query,
        };
        let got = presign_query(&CREDS, &example_time(), &request, 3600);
        assert!(
            got.starts_with(
                "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20130524\
                 %2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Date=20130524T000000Z&X-Amz-Expires=3600\
                 &X-Amz-SignedHeaders=host&partNumber=7&uploadId=VXBsb2FkIElE&X-Amz-Signature="
            ),
            "{got}"
        );
        assert!(got.ends_with(PRESIGNED_UPLOAD_PART_SIGNATURE), "{got}");
    }

    /// What a real store does with the requests a multipart upload makes:
    /// a part whose signed SHA-256 doesn't match its bytes, the ETags, a
    /// completion naming a wrong ETag, an upload of one empty part, the
    /// paging of ListMultipartUploads and the sweep. Ignored by default; run
    /// like the tests in `engine/real_s3_tests.rs`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "needs a real S3 store: see engine/real_s3_tests.rs"]
    async fn real_s3_multipart_requests() {
        use crate::testutil::{RealStore, TempDir};
        let store = RealStore::from_env();
        let bucket = format!("jc-{}", &uuid::Uuid::now_v7().simple().to_string()[20..]);
        let parts = Parts {
            size: multipart::MIN_PART,
            concurrency: 2,
            idle: std::time::Duration::from_secs(60),
        };
        let keys = (store.access_key.as_str(), store.secret_key.as_str());
        let endpoint = store.endpoint.as_str();
        let client =
            Arc::new(Client::new(endpoint, endpoint, &bucket, "us-east-1", keys, parts).unwrap());
        client.create_bucket().await.unwrap();
        let dir = TempDir::new();
        let file = |name: &str, len: usize| {
            let path = dir.0.join(name);
            std::fs::write(&path, vec![7u8; len]).unwrap();
            Arc::new(std::fs::File::open(path).unwrap())
        };
        let octet = "application/octet-stream";
        let part_query = |id: &str| {
            [
                ("partNumber", "1".to_string()),
                ("uploadId", id.to_string()),
            ]
        };

        // A part whose bytes aren't what its signed hash says.
        let up = client.create_upload("k/hash", octet).await.unwrap();
        let wrong = hex(digest::digest(&digest::SHA256, b"other bytes").as_ref());
        let body = Payload::Bytes(vec![7u8; 1024]);
        let got = client
            .send(
                Method::PUT,
                "k/hash",
                &part_query(&up.id),
                &wrong,
                &[],
                Some(body),
            )
            .await;
        eprintln!("real S3: a part with a wrong signed hash: {got:?}");
        assert!(matches!(&got, Err(Error::Status(s, _)) if *s == StatusCode::BAD_REQUEST));
        up.abort().await;

        // The ETag form, and a completion that names a wrong one.
        let up = client.create_upload("k/etag", octet).await.unwrap();
        let f = file("five", multipart::MIN_PART as usize);
        let etag = client
            .upload_part("k/etag", &up.id, 1, &f, (0, multipart::MIN_PART))
            .await
            .unwrap();
        eprintln!("real S3: a part's ETag: {etag}");
        let got = client
            .complete_upload("k/etag", &up.id, &["\"0123\"".into()])
            .await;
        eprintln!("real S3: a completion naming a wrong ETag: {got:?}");
        assert!(got.is_err());
        up.abort().await;

        // One empty part (an empty output in a caller's multipart upload).
        let up = client.create_upload("k/empty", octet).await.unwrap();
        let f = file("empty", 0);
        let got = async {
            let etag = client.upload_part("k/empty", &up.id, 1, &f, (0, 0)).await?;
            client.complete_upload("k/empty", &up.id, &[etag]).await
        }
        .await;
        let object = client.get("k/empty").await.unwrap().map(|b| b.len());
        eprintln!("real S3: one empty part: {got:?}; the object: {object:?} bytes");
        assert!(got.is_ok() && object == Some(0));
        // A part sent again to the completed upload (a re-run after a crash
        // that followed the completion) is a 404 NoSuchUpload.
        let again = client.upload_part("k/empty", &up.id, 1, &f, (0, 0)).await;
        eprintln!("real S3: a part for a completed upload: {again:?}");
        assert!(
            matches!(&again, Err(Error::Status(s, d)) if *s == StatusCode::NOT_FOUND && d.starts_with("NoSuchUpload"))
        );
        up.close();

        // Paging, and a sweep that leaves an open upload alone.
        let live = client.create_upload("p/0", octet).await.unwrap();
        let mut stale = Vec::new();
        for n in 1..5 {
            let key = format!("p/{}", n % 3);
            let up = client.create_upload(&key, octet).await.unwrap();
            stale.push((key, up.id.clone()));
            // Not aborted when dropped: closed, as if its process had died.
            up.close();
        }
        let listed = client.list_uploads("p/", 2).await.unwrap();
        eprintln!("real S3: 5 uploads listed 2 a page: {} found", listed.len());
        assert_eq!(listed.len(), 5, "{listed:?}");
        assert_eq!(client.abort_stale_uploads("p/", |_| true).await.unwrap(), 4);
        let left = client.list_uploads("p/", 1000).await.unwrap();
        assert_eq!(
            left,
            [Upload {
                key: "p/0".into(),
                id: live.id.clone()
            }]
        );
        live.abort().await;
        assert!(client.list_uploads("", 1000).await.unwrap().is_empty());
    }

    /// Computed outside this crate; see `presigns_an_upload_part`.
    const PRESIGNED_UPLOAD_PART_SIGNATURE: &str =
        "bda084ef47a1ac9edcbb2454f63d387ebbc5f39506add1b9a583d059e63c3ccc";
}
