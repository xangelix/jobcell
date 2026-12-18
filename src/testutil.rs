//! Test doubles, all on loopback: a minimal S3 (path-style PUT, GET, DELETE
//! and ListObjectsV2, no auth) that remembers every object ever written, a
//! webhook receiver that records requests and answers from a script, a log
//! capture, and a config builder. The servers run on their own threads, so
//! they outlive any engine runtime a test starts and drops (a "crash").

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use crate::config::{Config, Endpoint, JobMode, Webhooks, hash_key};
use crate::webhook::{ServerKey, Targets};

pub const TENANT: &str = "tenant-a";
pub const API_KEY: &str = "test-api-key-0123456789";
/// The server webhook key the tests configure.
pub const SERVER_KEY: &[u8] = b"test-server-key-0123456789abcdef0123456789abcdef";

// --------------------------------------------------------------- HTTP server

#[derive(Clone, Debug)]
pub struct Request {
    pub method: String,
    pub path: String,
    pub query: String,
    /// Names lowercase.
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl Request {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

pub struct Response {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl Response {
    pub fn status(status: u16) -> Self {
        Response {
            status,
            headers: vec![],
            body: vec![],
        }
    }

    pub fn header(mut self, name: &str, value: &str) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    pub fn body(mut self, body: impl Into<Vec<u8>>) -> Self {
        self.body = body.into();
        self
    }
}

type Handler = Arc<dyn Fn(&Request) -> Response + Send + Sync>;

/// HTTP/1.1 on 127.0.0.1, one request per connection.
pub struct Server {
    pub addr: SocketAddr,
    connections: Arc<AtomicUsize>,
}

impl Server {
    pub fn start(handler: Handler) -> Server {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
        let addr = listener.local_addr().expect("local addr");
        let connections = Arc::new(AtomicUsize::new(0));
        let counted = connections.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { continue };
                counted.fetch_add(1, Ordering::SeqCst);
                let handler = handler.clone();
                std::thread::spawn(move || {
                    let _ = serve_one(stream, &*handler);
                });
            }
        });
        Server { addr, connections }
    }

    /// TCP connections accepted so far.
    pub fn connections(&self) -> usize {
        self.connections.load(Ordering::SeqCst)
    }
}

fn serve_one(
    stream: TcpStream,
    handler: &(dyn Fn(&Request) -> Response + Send + Sync),
) -> std::io::Result<()> {
    stream.set_read_timeout(Some(Duration::from_secs(10)))?;
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut line = String::new();
    if reader.read_line(&mut line)? == 0 {
        return Ok(());
    }
    let mut parts = line.trim_end().splitn(3, ' ');
    let method = parts.next().unwrap_or_default().to_string();
    let target = parts.next().unwrap_or_default().to_string();
    let (path, query) = match target.split_once('?') {
        Some((p, q)) => (p.to_string(), q.to_string()),
        None => (target, String::new()),
    };
    let mut headers = Vec::new();
    loop {
        line.clear();
        reader.read_line(&mut line)?;
        let l = line.trim_end();
        if l.is_empty() {
            break;
        }
        if let Some((n, v)) = l.split_once(':') {
            headers.push((n.trim().to_ascii_lowercase(), v.trim().to_string()));
        }
    }
    let mut req = Request {
        method,
        path,
        query,
        headers,
        body: vec![],
    };
    if let Some(len) = req
        .header("content-length")
        .and_then(|v| v.parse::<usize>().ok())
    {
        let mut body = vec![0; len];
        reader.read_exact(&mut body)?;
        req.body = body;
    } else if req
        .header("transfer-encoding")
        .is_some_and(|v| v.eq_ignore_ascii_case("chunked"))
    {
        loop {
            line.clear();
            reader.read_line(&mut line)?;
            let size = usize::from_str_radix(line.trim().split(';').next().unwrap_or("0"), 16)
                .unwrap_or(0);
            if size == 0 {
                line.clear();
                reader.read_line(&mut line)?;
                break;
            }
            let mut chunk = vec![0; size];
            reader.read_exact(&mut chunk)?;
            req.body.extend(chunk);
            line.clear();
            reader.read_line(&mut line)?;
        }
    }
    let resp = handler(&req);
    let mut head = format!(
        "HTTP/1.1 {} Test\r\ncontent-length: {}\r\nconnection: close\r\n",
        resp.status,
        resp.body.len()
    );
    for (n, v) in &resp.headers {
        head.push_str(&format!("{n}: {v}\r\n"));
    }
    head.push_str("\r\n");
    let mut stream = stream;
    stream.write_all(head.as_bytes())?;
    stream.write_all(&resp.body)?;
    stream.flush()
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && let Some(b) = s
                .get(i + 1..i + 3)
                .and_then(|h| u8::from_str_radix(h, 16).ok())
        {
            out.push(b);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

// ------------------------------------------------------------------ fake S3

/// Objects by key.
type Objects = Arc<Mutex<BTreeMap<String, Vec<u8>>>>;
/// Every PUT: (key, body).
type Writes = Arc<Mutex<Vec<(String, Vec<u8>)>>>;

/// An incomplete multipart upload: its key, and its parts by number (ETag,
/// bytes).
#[derive(Clone, Debug)]
pub struct FakeUpload {
    pub key: String,
    pub parts: BTreeMap<u32, (String, Vec<u8>)>,
}

/// What the fake's multipart uploads went through.
#[derive(Default)]
struct Multipart {
    /// Open uploads by id (ids sort in creation order).
    uploads: BTreeMap<String, FakeUpload>,
    created: usize,
    /// Completed uploads: key and part sizes, in order.
    completed: Vec<(String, Vec<usize>)>,
    /// Aborted uploads: key and id.
    aborted: Vec<(String, String)>,
    /// ListMultipartUploads' largest page (S3's 1000 by default).
    page: usize,
}

type Inject = Arc<dyn Fn(&Request) -> Option<Response> + Send + Sync>;

/// The S3 subset `s3.rs` uses, with multipart uploads under S3's rules
/// (and R2's, which are stricter), so a wrong upload fails the tests:
///
/// - part numbers 1 to 10,000; `x-amz-content-sha256` checked when it is a
///   hash, and required to be one on every PUT and part the server's own
///   client sends (an `Authorization` header);
/// - each part answered with an ETag, which the completion must repeat;
/// - a completion lists parts 1..N in order, at most 10,000, every one but
///   the last at least 5 MiB, all but the last the same size and the last no
///   larger (R2);
/// - aborting removes the upload; an unknown upload is `404 NoSuchUpload`.
///
/// No auth. Remembers every object ever written. A test can answer any
/// request itself ([`FakeS3::inject`]).
#[derive(Clone)]
pub struct FakeS3 {
    server: Arc<Server>,
    objects: Objects,
    written: Writes,
    multipart: Arc<Mutex<Multipart>>,
    injected: Arc<Mutex<Vec<Inject>>>,
    log: Arc<Mutex<Vec<Request>>>,
}

fn s3_error(status: u16, code: &str) -> Response {
    Response::status(status).body(format!(
        "<Error><Code>{code}</Code><Message>{code}</Message></Error>"
    ))
}

/// A query parameter, decoded (`Some("")` for a bare `uploads`).
pub fn param(query: &str, name: &str) -> Option<String> {
    query.split('&').find_map(|kv| {
        let (k, v) = kv.split_once('=').unwrap_or((kv, ""));
        (percent_decode(k) == name).then(|| percent_decode(v))
    })
}

fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, bytes))
}

/// The unescaped text of each `<name>…</name>` in `xml`.
fn tags(xml: &str, name: &str) -> Vec<String> {
    let (open, close) = (format!("<{name}>"), format!("</{name}>"));
    let mut out = Vec::new();
    let mut rest = xml;
    while let Some(start) = rest.find(&open) {
        let after = &rest[start + open.len()..];
        let Some(end) = after.find(&close) else { break };
        out.push(
            after[..end]
                .replace("&quot;", "\"")
                .replace("&lt;", "<")
                .replace("&gt;", ">")
                .replace("&amp;", "&"),
        );
        rest = &after[end..];
    }
    out
}

impl FakeS3 {
    pub fn start() -> FakeS3 {
        let objects: Objects = Arc::default();
        let written: Writes = Arc::default();
        let multipart = Arc::new(Mutex::new(Multipart {
            page: 1000,
            ..Multipart::default()
        }));
        let injected: Arc<Mutex<Vec<Inject>>> = Arc::default();
        let log: Arc<Mutex<Vec<Request>>> = Arc::default();
        let (objs, writes, mp, inject, seen) = (
            objects.clone(),
            written.clone(),
            multipart.clone(),
            injected.clone(),
            log.clone(),
        );
        let handler: Handler = Arc::new(move |req: &Request| {
            seen.lock().unwrap().push(req.clone());
            // Not under the lock: an injection may hold a request a while.
            let injections = inject.lock().unwrap().clone();
            if let Some(answer) = injections.iter().find_map(|f| f(req)) {
                return answer;
            }
            let path = percent_decode(req.path.trim_start_matches('/'));
            let key = path
                .split_once('/')
                .map(|(_, k)| k.to_string())
                .unwrap_or_default();
            let q = |name: &str| param(&req.query, name);
            match (req.method.as_str(), key.is_empty()) {
                ("GET", true) if q("uploads").is_some() => list_uploads(&mp.lock().unwrap(), req),
                ("GET", true) => {
                    let prefix = q("prefix").unwrap_or_default();
                    let mut xml =
                        String::from("<ListBucketResult><IsTruncated>false</IsTruncated>");
                    for k in objs
                        .lock()
                        .unwrap()
                        .keys()
                        .filter(|k| k.starts_with(&prefix))
                    {
                        let k = k
                            .replace('&', "&amp;")
                            .replace('<', "&lt;")
                            .replace('>', "&gt;");
                        xml.push_str(&format!("<Contents><Key>{k}</Key></Contents>"));
                    }
                    xml.push_str("</ListBucketResult>");
                    Response::status(200).body(xml)
                }
                ("PUT", true) => Response::status(200),
                ("POST", false) if q("uploads").is_some() => {
                    let mut mp = mp.lock().unwrap();
                    mp.created += 1;
                    let id = format!("upload-{:06}", mp.created);
                    mp.uploads.insert(
                        id.clone(),
                        FakeUpload {
                            key: key.clone(),
                            parts: BTreeMap::new(),
                        },
                    );
                    Response::status(200).body(format!(
                        "<InitiateMultipartUploadResult><Bucket>b</Bucket><Key>{key}</Key>\
                         <UploadId>{id}</UploadId></InitiateMultipartUploadResult>"
                    ))
                }
                ("PUT", false) if q("uploadId").is_some() => {
                    let mut mp = mp.lock().unwrap();
                    upload_part(&mut mp, req, &key)
                }
                ("POST", false) if q("uploadId").is_some() => {
                    let mut mp = mp.lock().unwrap();
                    match complete(&mut mp, req, &key) {
                        Ok(body) => {
                            writes.lock().unwrap().push((key.clone(), body.clone()));
                            objs.lock().unwrap().insert(key.clone(), body);
                            Response::status(200).body(format!(
                                "<CompleteMultipartUploadResult><Bucket>b</Bucket>\
                                 <Key>{key}</Key><ETag>\"done\"</ETag>\
                                 </CompleteMultipartUploadResult>"
                            ))
                        }
                        Err(answer) => answer,
                    }
                }
                ("DELETE", false) if q("uploadId").is_some() => {
                    let mut mp = mp.lock().unwrap();
                    let id = q("uploadId").unwrap_or_default();
                    match mp.uploads.get(&id) {
                        Some(u) if u.key == key => {
                            mp.uploads.remove(&id);
                            mp.aborted.push((key, id));
                            Response::status(204)
                        }
                        _ => s3_error(404, "NoSuchUpload"),
                    }
                }
                ("PUT", false) => {
                    if let Err(refused) = check_hash(req) {
                        return refused;
                    }
                    writes.lock().unwrap().push((key.clone(), req.body.clone()));
                    objs.lock().unwrap().insert(key, req.body.clone());
                    Response::status(200)
                }
                ("GET", false) => match objs.lock().unwrap().get(&key) {
                    Some(body) => Response::status(200).body(body.clone()),
                    None => Response::status(404).body(
                        "<Error><Code>NoSuchKey</Code><Message>no such key</Message></Error>",
                    ),
                },
                ("DELETE", false) => {
                    objs.lock().unwrap().remove(&key);
                    Response::status(204)
                }
                _ => Response::status(400),
            }
        });
        FakeS3 {
            server: Arc::new(Server::start(handler)),
            objects,
            written,
            multipart,
            injected,
            log,
        }
    }

    pub fn endpoint(&self) -> String {
        format!("http://{}", self.server.addr)
    }

    pub fn keys(&self) -> Vec<String> {
        self.objects.lock().unwrap().keys().cloned().collect()
    }

    pub fn object(&self, key: &str) -> Option<Vec<u8>> {
        self.objects.lock().unwrap().get(key).cloned()
    }

    /// Every PUT so far, in order: (key, body). A completed multipart
    /// upload counts as one, of the whole object.
    pub fn written(&self) -> Vec<(String, Vec<u8>)> {
        self.written.lock().unwrap().clone()
    }

    /// Answer requests with `f` first: whatever it returns `Some` for is
    /// answered so, and everything else as usual. Injections are asked in
    /// the order they were added.
    pub fn inject(&self, f: impl Fn(&Request) -> Option<Response> + Send + Sync + 'static) {
        self.injected.lock().unwrap().push(Arc::new(f));
    }

    /// Every request so far, in order.
    pub fn requests(&self) -> Vec<Request> {
        self.log.lock().unwrap().clone()
    }

    /// Open an upload of `key` directly (as a caller, or a crashed server,
    /// did); its id.
    pub fn create_upload(&self, key: &str) -> String {
        let mut mp = self.multipart.lock().unwrap();
        mp.created += 1;
        let id = format!("upload-{:06}", mp.created);
        mp.uploads.insert(
            id.clone(),
            FakeUpload {
                key: key.into(),
                parts: BTreeMap::new(),
            },
        );
        id
    }

    /// The open (incomplete) uploads: id and upload.
    pub fn uploads(&self) -> Vec<(String, FakeUpload)> {
        let mp = self.multipart.lock().unwrap();
        mp.uploads
            .iter()
            .map(|(id, u)| (id.clone(), u.clone()))
            .collect()
    }

    /// Completed uploads: key and part sizes.
    pub fn completed(&self) -> Vec<(String, Vec<usize>)> {
        self.multipart.lock().unwrap().completed.clone()
    }

    /// Aborted uploads: key and id.
    pub fn aborted(&self) -> Vec<(String, String)> {
        self.multipart.lock().unwrap().aborted.clone()
    }

    /// List at most `page` uploads per ListMultipartUploads answer.
    pub fn set_upload_page(&self, page: usize) {
        self.multipart.lock().unwrap().page = page;
    }
}

fn upload_part(mp: &mut Multipart, req: &Request, key: &str) -> Response {
    let id = param(&req.query, "uploadId").unwrap_or_default();
    let Some(n) = param(&req.query, "partNumber").and_then(|n| n.parse::<u32>().ok()) else {
        return s3_error(400, "InvalidArgument");
    };
    if !(1..=10_000).contains(&n) {
        return s3_error(400, "InvalidArgument");
    }
    if let Err(refused) = check_hash(req) {
        return refused;
    }
    let Some(upload) = mp.uploads.get_mut(&id).filter(|u| u.key == key) else {
        return s3_error(404, "NoSuchUpload");
    };
    let etag = format!("\"{}\"", &sha256_hex(&req.body)[..32]);
    upload.parts.insert(n, (etag.clone(), req.body.clone()));
    Response::status(200).header("ETag", &etag)
}

/// `x-amz-content-sha256`, checked against the body when it is a hash, and
/// required to be one on what the server's own client sends (an
/// `Authorization` header): it signs every PUT and part with its hash.
fn check_hash(req: &Request) -> Result<(), Response> {
    match req.header("x-amz-content-sha256") {
        Some("UNSIGNED-PAYLOAD") | None if req.header("authorization").is_some() => {
            Err(s3_error(400, "UnsignedPayloadFromTheServer"))
        }
        Some(h) if h != "UNSIGNED-PAYLOAD" && h != sha256_hex(&req.body) => {
            Err(s3_error(400, "XAmzContentSHA256Mismatch"))
        }
        _ => Ok(()),
    }
}

/// A completion: the object's bytes, or the error answer.
fn complete(mp: &mut Multipart, req: &Request, key: &str) -> Result<Vec<u8>, Response> {
    let id = param(&req.query, "uploadId").unwrap_or_default();
    let Some(upload) = mp.uploads.get(&id).filter(|u| u.key == key) else {
        return Err(s3_error(404, "NoSuchUpload"));
    };
    let xml = String::from_utf8_lossy(&req.body);
    let numbers = tags(&xml, "PartNumber");
    let etags = tags(&xml, "ETag");
    if numbers.is_empty() || numbers.len() != etags.len() || numbers.len() > 10_000 {
        return Err(s3_error(400, "MalformedXML"));
    }
    let mut sizes = Vec::new();
    let mut body = Vec::new();
    for (i, (n, etag)) in numbers.iter().zip(&etags).enumerate() {
        // In order and without gaps: jobcell's parts are 1..N.
        if n.parse::<usize>().ok() != Some(i + 1) {
            return Err(s3_error(400, "InvalidPartOrder"));
        }
        match upload.parts.get(&(i as u32 + 1)) {
            Some((tag, bytes)) if tag == etag => {
                sizes.push(bytes.len());
                body.extend_from_slice(bytes);
            }
            _ => return Err(s3_error(400, "InvalidPart")),
        }
    }
    let (last, rest) = sizes.split_last().expect("at least one part");
    if rest
        .iter()
        .any(|&s| s < crate::multipart::MIN_PART as usize)
    {
        return Err(s3_error(400, "EntityTooSmall"));
    }
    // R2: every part but the last the same size, the last no larger.
    if let Some(&first) = rest.first()
        && (rest.iter().any(|&s| s != first) || *last > first)
    {
        return Err(s3_error(400, "InvalidPart"));
    }
    mp.uploads.remove(&id);
    mp.completed.push((key.to_string(), sizes));
    Ok(body)
}

/// ListMultipartUploads: by key, then id; `key-marker`, `upload-id-marker`
/// and `max-uploads` as S3 has them, and pages of at most `mp.page`.
fn list_uploads(mp: &Multipart, req: &Request) -> Response {
    let q = |name: &str| param(&req.query, name);
    let prefix = q("prefix").unwrap_or_default();
    let key_marker = q("key-marker").unwrap_or_default();
    let id_marker = q("upload-id-marker");
    let max = q("max-uploads")
        .and_then(|m| m.parse::<usize>().ok())
        .unwrap_or(1000)
        .min(mp.page);
    let mut all: Vec<(&String, &String)> = mp
        .uploads
        .iter()
        .map(|(id, u)| (&u.key, id))
        .filter(|(k, _)| k.starts_with(&prefix))
        .filter(|(k, id)| match &id_marker {
            Some(m) if !key_marker.is_empty() => **k > key_marker || (**k == key_marker && *id > m),
            _ => key_marker.is_empty() || **k > key_marker,
        })
        .collect();
    all.sort();
    let truncated = all.len() > max;
    all.truncate(max);
    let mut xml = format!(
        "<ListMultipartUploadsResult><Bucket>b</Bucket><Prefix>{prefix}</Prefix>\
         <IsTruncated>{truncated}</IsTruncated>"
    );
    if let (true, Some((k, id))) = (truncated, all.last()) {
        xml.push_str(&format!(
            "<NextKeyMarker>{k}</NextKeyMarker><NextUploadIdMarker>{id}</NextUploadIdMarker>"
        ));
    }
    for (k, id) in all {
        // As S3 does: XML's own escapes, and a numeric reference for a
        // carriage return.
        let k = k
            .replace('&', "&amp;")
            .replace('<', "&lt;")
            .replace('>', "&gt;")
            .replace('\r', "&#13;");
        xml.push_str(&format!(
            "<Upload><Key>{k}</Key><UploadId>{id}</UploadId></Upload>"
        ));
    }
    xml.push_str("</ListMultipartUploadsResult>");
    Response::status(200).body(xml)
}

// ---------------------------------------------------------------- stand-ins

/// How a [`stand_in`] store misbehaves.
pub enum StandIn {
    /// Accepts connections, and never reads or answers.
    Silent,
    /// Reads the request, then sends an answer's head whose promised body
    /// never comes.
    HalfAnswer,
    /// Reads the body `chunk` bytes at a time with `pause` between them for
    /// its first `slow` bytes, then at full speed, and answers `200` with an
    /// ETag: slow, but never still for long.
    Slow {
        chunk: usize,
        pause: Duration,
        slow: usize,
    },
}

/// The requests a stand-in has fully read: request line, body length.
pub type Seen = Arc<Mutex<Vec<(String, usize)>>>;

/// A store that misbehaves as `kind` says, on loopback. Returns its address
/// and the requests it has fully read.
pub fn stand_in(kind: StandIn) -> (SocketAddr, Seen) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
    let addr = listener.local_addr().expect("local addr");
    let seen: Seen = Arc::default();
    let (kind, log) = (Arc::new(kind), seen.clone());
    std::thread::spawn(move || {
        let held = Arc::new(Mutex::new(Vec::new()));
        for stream in listener.incoming().flatten() {
            let (kind, log, held) = (kind.clone(), log.clone(), held.clone());
            std::thread::spawn(move || {
                if let StandIn::Silent = *kind {
                    held.lock().unwrap().push(stream);
                    return;
                }
                let _ = misbehave(stream, &kind, &log, &held);
            });
        }
    });
    (addr, seen)
}

fn misbehave(
    stream: TcpStream,
    kind: &StandIn,
    log: &Mutex<Vec<(String, usize)>>,
    held: &Mutex<Vec<TcpStream>>,
) -> std::io::Result<()> {
    let mut reader = BufReader::new(stream.try_clone()?);
    let (mut line, mut request, mut len) = (String::new(), String::new(), 0usize);
    reader.read_line(&mut request)?;
    loop {
        line.clear();
        reader.read_line(&mut line)?;
        if line.trim_end().is_empty() {
            break;
        }
        if let Some((n, v)) = line.split_once(':')
            && n.trim().eq_ignore_ascii_case("content-length")
        {
            len = v.trim().parse().unwrap_or(0);
        }
    }
    let mut buf = vec![0; 64 * 1024];
    let mut got = 0;
    while got < len {
        let want = match kind {
            StandIn::Slow { chunk, slow, .. } if got < *slow => (*chunk).min(len - got),
            _ => buf.len().min(len - got),
        };
        if buf.len() < want {
            buf.resize(want, 0);
        }
        reader.read_exact(&mut buf[..want])?;
        got += want;
        if let StandIn::Slow { pause, slow, .. } = kind
            && got < *slow
        {
            std::thread::sleep(*pause);
        }
    }
    log.lock()
        .unwrap()
        .push((request.trim_end().to_string(), got));
    let mut stream = stream;
    match kind {
        StandIn::HalfAnswer => {
            stream.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 100\r\n\r\n<Complete")?;
            stream.flush()?;
            held.lock().unwrap().push(stream);
        }
        _ => {
            stream.write_all(
                b"HTTP/1.1 200 OK\r\nETag: \"slow\"\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
            )?;
            stream.flush()?;
        }
    }
    Ok(())
}

/// What a [`trickler`] has seen: connections open now and all accepted, and
/// requests read and waiting for their answer's head, now and at most at
/// once (the requests in flight; a connection may stay open a little after
/// its client went, until a write tells).
#[derive(Default)]
pub struct Trickling {
    pub open: AtomicUsize,
    pub accepted: AtomicUsize,
    pub waiting: AtomicUsize,
    pub max_waiting: AtomicUsize,
}

/// A store that reads a request, waits `head_after`, answers `status` with
/// a chunked body, and trickles that body, a byte every 200 ms, for as long
/// as the connection stays open.
pub fn trickler(status: u16, head_after: Duration) -> (SocketAddr, Arc<Trickling>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
    let addr = listener.local_addr().expect("local addr");
    let counts: Arc<Trickling> = Arc::default();
    let c = counts.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let c = c.clone();
            c.accepted.fetch_add(1, Ordering::SeqCst);
            c.open.fetch_add(1, Ordering::SeqCst);
            std::thread::spawn(move || {
                let _ = trickle(stream, status, head_after, &c);
                c.open.fetch_sub(1, Ordering::SeqCst);
            });
        }
    });
    (addr, counts)
}

fn trickle(
    stream: TcpStream,
    status: u16,
    head_after: Duration,
    counts: &Trickling,
) -> std::io::Result<()> {
    let mut reader = BufReader::new(stream.try_clone()?);
    let (mut line, mut len) = (String::new(), 0usize);
    loop {
        line.clear();
        if reader.read_line(&mut line)? == 0 {
            return Ok(());
        }
        if line.trim_end().is_empty() {
            break;
        }
        if let Some((n, v)) = line.split_once(':')
            && n.trim().eq_ignore_ascii_case("content-length")
        {
            len = v.trim().parse().unwrap_or(0);
        }
    }
    std::io::copy(&mut reader.by_ref().take(len as u64), &mut std::io::sink())?;
    let now = counts.waiting.fetch_add(1, Ordering::SeqCst) + 1;
    counts.max_waiting.fetch_max(now, Ordering::SeqCst);
    std::thread::sleep(head_after);
    counts.waiting.fetch_sub(1, Ordering::SeqCst);
    let mut stream = stream;
    stream.write_all(
        format!("HTTP/1.1 {status} Trickle\r\ntransfer-encoding: chunked\r\n\r\n").as_bytes(),
    )?;
    loop {
        stream.write_all(b"1\r\n \r\n")?;
        stream.flush()?;
        std::thread::sleep(Duration::from_millis(200));
    }
}

// ----------------------------------------------------------------- receiver

type Script = Box<dyn FnMut(&Request) -> Response + Send>;

/// A webhook receiver: records every request and answers from a script
/// (`204` by default).
#[derive(Clone)]
pub struct Receiver {
    server: Arc<Server>,
    requests: Arc<Mutex<Vec<Request>>>,
    script: Arc<Mutex<Script>>,
}

impl Receiver {
    pub fn start() -> Receiver {
        let requests: Arc<Mutex<Vec<Request>>> = Arc::default();
        let script: Arc<Mutex<Script>> = Arc::new(Mutex::new(Box::new(|_| Response::status(204))));
        let (reqs, answer) = (requests.clone(), script.clone());
        let handler: Handler = Arc::new(move |req: &Request| {
            reqs.lock().unwrap().push(req.clone());
            let mut script = answer.lock().unwrap();
            (*script)(req)
        });
        Receiver {
            server: Arc::new(Server::start(handler)),
            requests,
            script,
        }
    }

    pub fn answer(&self, f: impl FnMut(&Request) -> Response + Send + 'static) {
        *self.script.lock().unwrap() = Box::new(f);
    }

    /// `http://127.0.0.1:{port}{path}`.
    pub fn url(&self, path: &str) -> String {
        format!("http://{}{path}", self.server.addr)
    }

    pub fn port(&self) -> u16 {
        self.server.addr.port()
    }

    pub fn requests(&self) -> Vec<Request> {
        self.requests.lock().unwrap().clone()
    }

    pub fn connections(&self) -> usize {
        self.server.connections()
    }
}

// --------------------------------------------------------------------- logs

static LOGS: OnceLock<Arc<Mutex<Vec<u8>>>> = OnceLock::new();

struct LogSink(Arc<Mutex<Vec<u8>>>);

impl Write for LogSink {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Capture everything logged at any level, by any crate, from now on (for
/// the whole test binary). Returns everything captured so far.
pub fn logs() -> String {
    let buf = LOGS.get_or_init(|| {
        let buf: Arc<Mutex<Vec<u8>>> = Arc::default();
        let sink = buf.clone();
        let _ = tracing_subscriber::fmt()
            .with_writer(move || LogSink(sink.clone()))
            .with_max_level(tracing::Level::TRACE)
            .with_ansi(false)
            .try_init();
        buf
    });
    String::from_utf8_lossy(&buf.lock().unwrap()).into_owned()
}

// ------------------------------------------------------------------- config

/// A directory removed when dropped.
pub struct TempDir(pub PathBuf);

impl TempDir {
    pub fn new() -> TempDir {
        let dir = std::env::temp_dir().join(format!("jobcell-test-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&dir).expect("temp dir");
        TempDir(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Webhooks with the test key. `allow`: `CALLBACK_ALLOW`.
pub fn webhooks(allow: &str, allow_http: bool) -> Webhooks {
    Webhooks {
        key: ServerKey::new(SERVER_KEY),
        previous: None,
        targets: Targets::parse(allow, allow_http).expect("allowlist"),
        max_attempts: 25,
        max_age: Duration::from_secs(24 * 3600),
        timeout: Duration::from_secs(5),
        max_pending: None,
        max_pending_per_tenant: None,
    }
}

/// An instance `test` on `s3`, running `command` (looked up in `PATH`) per job.
pub fn config(s3: &FakeS3, scratch: &Path, command: &str, webhooks: Option<Webhooks>) -> Config {
    config_for(&s3.endpoint(), scratch, command, webhooks)
}

/// A real S3 store, for the ignored end-to-end tests: `JOBCELL_TEST_S3` is
/// its endpoint (`http://127.0.0.1:9000`), `JOBCELL_TEST_S3_KEYS` its
/// `access:secret`.
pub struct RealStore {
    pub endpoint: String,
    pub access_key: String,
    pub secret_key: String,
}

impl RealStore {
    pub fn from_env() -> RealStore {
        let need = |name: &str| {
            std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set: see the test's doc"))
        };
        let keys = need("JOBCELL_TEST_S3_KEYS");
        let (access, secret) = keys
            .split_once(':')
            .expect("JOBCELL_TEST_S3_KEYS is access:secret");
        RealStore {
            endpoint: need("JOBCELL_TEST_S3"),
            access_key: access.into(),
            secret_key: secret.into(),
        }
    }

    /// An instance `test` on this store, in a bucket of its own (created at
    /// startup).
    pub fn config(&self, scratch: &Path, command: &str) -> Config {
        let mut cfg = config_for(&self.endpoint, scratch, command, None);
        cfg.s3_bucket = format!("jc-{}", &uuid::Uuid::now_v7().simple().to_string()[20..]);
        cfg.s3_access_key = self.access_key.clone();
        cfg.s3_secret_key = self.secret_key.clone();
        // The store is on loopback, as a caller's would be here.
        cfg.input_allow_private = true;
        cfg.max_output_parts = 1000;
        cfg
    }
}

/// An instance `test` on the S3 at `endpoint`, running `command` per job.
pub fn config_for(
    endpoint: &str,
    scratch: &Path,
    command: &str,
    webhooks: Option<Webhooks>,
) -> Config {
    Config {
        instance: "test".into(),
        listen: "127.0.0.1:0".into(),
        http_workers: 1,
        api_keys: [(hash_key(API_KEY), TENANT.to_string())]
            .into_iter()
            .collect(),
        s3_endpoint: endpoint.into(),
        s3_public_endpoint: endpoint.into(),
        s3_region: "us-east-1".into(),
        s3_bucket: "jobcell".into(),
        s3_access_key: "test-access".into(),
        s3_secret_key: "test-secret".into(),
        s3_part_size: crate::multipart::MIN_PART,
        upload_concurrency: 2,
        upload_idle_timeout: Duration::from_secs(60),
        scratch_dir: scratch.to_path_buf(),
        job_command: command.into(),
        job_mode: JobMode::Oneshot,
        worker_ready_timeout: Duration::from_secs(10),
        job_user: None,
        // The tests' jobs run as the tests' own user (which webhooks require
        // to be explicit, as JOB_USER=server).
        jobs_as_server: true,
        max_concurrent_jobs: 4,
        max_queued_jobs: 16,
        max_queued_jobs_per_tenant: None,
        max_attempts: 3,
        job_timeout: Duration::from_secs(60),
        upload_timeout: Duration::from_secs(60),
        log_max_bytes: 64 * 1024 * 1024,
        max_params_bytes: 64 * 1024,
        max_inputs: 4,
        max_input_bytes: 0,
        input_allow_private: false,
        max_output_parts: 16,
        result_ttl: Duration::from_secs(3600),
        presign_ttl: Duration::from_secs(600),
        janitor_interval: Duration::from_secs(3600),
        max_wait: Duration::from_secs(5),
        openapi_endpoint: Endpoint::Auth,
        metrics_endpoint: Endpoint::Auth,
        ready_cache: Duration::ZERO,
        webhooks,
    }
}
