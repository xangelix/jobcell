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

use crate::config::{Config, JobMode, Webhooks, hash_key};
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

/// The S3 subset `s3.rs` uses. Remembers every object ever written.
#[derive(Clone)]
pub struct FakeS3 {
    server: Arc<Server>,
    objects: Objects,
    written: Writes,
}

impl FakeS3 {
    pub fn start() -> FakeS3 {
        let objects: Objects = Arc::default();
        let written: Writes = Arc::default();
        let (objs, writes) = (objects.clone(), written.clone());
        let handler: Handler = Arc::new(move |req: &Request| {
            let path = percent_decode(req.path.trim_start_matches('/'));
            let key = path
                .split_once('/')
                .map(|(_, k)| k.to_string())
                .unwrap_or_default();
            match (req.method.as_str(), key.is_empty()) {
                ("GET", true) => {
                    let prefix = req
                        .query
                        .split('&')
                        .find_map(|kv| kv.strip_prefix("prefix="))
                        .map(percent_decode)
                        .unwrap_or_default();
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
                ("PUT", false) => {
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

    /// Every PUT so far, in order: (key, body).
    pub fn written(&self) -> Vec<(String, Vec<u8>)> {
        self.written.lock().unwrap().clone()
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
    Config {
        instance: "test".into(),
        listen: "127.0.0.1:0".into(),
        http_workers: 1,
        api_keys: [(hash_key(API_KEY), TENANT.to_string())]
            .into_iter()
            .collect(),
        s3_endpoint: s3.endpoint(),
        s3_public_endpoint: s3.endpoint(),
        s3_region: "us-east-1".into(),
        s3_bucket: "jobcell".into(),
        s3_access_key: "test-access".into(),
        s3_secret_key: "test-secret".into(),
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
        max_attempts: 3,
        job_timeout: Duration::from_secs(60),
        max_params_bytes: 64 * 1024,
        max_inputs: 4,
        max_input_bytes: 0,
        input_allow_private: false,
        result_ttl: Duration::from_secs(3600),
        presign_ttl: Duration::from_secs(600),
        janitor_interval: Duration::from_secs(3600),
        max_wait: Duration::from_secs(5),
        webhooks,
    }
}
