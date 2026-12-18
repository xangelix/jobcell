//! The contract test: the real router and engine (on the fake S3), driven
//! through every operation, with each exchange held to the document.

use std::collections::BTreeSet;
use std::fmt::Debug;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use ntex::http::{Method, Request, Response};
use ntex::service::Pipeline;
use ntex::web::test::{self, TestRequest};
use serde_json::{Value, json};

use crate::config::Endpoint;
use crate::http::Endpoints;
use crate::testutil::{self, API_KEY, FakeS3, Receiver, TempDir};

/// A second tenant's key: the per-tenant queue cap is one, and the queue
/// is filled by two tenants.
const OTHER_KEY: &str = "contract-other-key-0123456789";
/// The W3C recommendation's example `traceparent`.
const TRACEPARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

/// Where the document is, for the validator (never fetched).
const BASE: &str = "https://jobcell.invalid/openapi.json";

/// Declared statuses the run can't produce, each with why.
const UNSEEN: &[(&str, &str, &str, &str)] = &[
    (
        "post",
        "/jobs",
        "408",
        "the body deadline is 60 s; http::tests::r4_a_body_that_stops_coming_is_cut_off covers it",
    ),
    ("get", "/jobs", "500", "only an engine task that panicked"),
    ("post", "/jobs", "500", "only an engine task that panicked"),
    (
        "get",
        "/jobs/{id}",
        "500",
        "only an engine task that panicked",
    ),
    (
        "delete",
        "/jobs/{id}",
        "500",
        "only an engine task that panicked",
    ),
];

/// Headers every answer may have without the document naming them.
const STANDARD: &[&str] = &["content-type", "content-length", "date"];

/// The document, its validator, and what a run has seen of it.
pub(crate) struct Spec {
    doc: Value,
    compiler: boon::Compiler,
    schemas: boon::Schemas,
    seen: BTreeSet<(String, String, String)>,
}

/// One request and its answer.
pub(crate) struct Exchange<'a> {
    pub method: &'a str,
    /// The path as the document spells it (`/jobs/{id}`).
    pub template: &'a str,
    pub query: &'a [&'a str],
    /// The request's headers that aren't `Authorization` or the body's own.
    pub headers: &'a [&'a str],
    pub body: Option<&'a Value>,
    pub status: u16,
    pub answer_headers: &'a [(String, String)],
    pub answer: &'a [u8],
}

fn escape(segment: &str) -> String {
    let pointer = segment.replace('~', "~0").replace('/', "~1");
    let mut out = String::new();
    for b in pointer.bytes() {
        if b.is_ascii_alphanumeric() || b"-._~".contains(&b) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

impl Spec {
    pub fn new(doc: Value) -> Spec {
        let mut compiler = boon::Compiler::new();
        compiler
            .add_resource(BASE, doc.clone())
            .expect("the document is a resource");
        Spec {
            doc,
            compiler,
            schemas: boon::Schemas::new(),
            seen: BTreeSet::new(),
        }
    }

    /// The path of the value at `path`, following the document's own
    /// `$ref`s (to a response, a parameter, a header) on the way.
    fn locate(&self, path: &[&str]) -> Vec<String> {
        let mut at: Vec<String> = Vec::new();
        for segment in path {
            at.push(segment.to_string());
            if let Some(target) = self.value(&at)["$ref"].as_str() {
                at = target
                    .trim_start_matches("#/")
                    .split('/')
                    .map(|s| s.replace("~1", "/").replace("~0", "~"))
                    .collect();
            }
        }
        at
    }

    fn value(&self, path: &[String]) -> &Value {
        path.iter()
            .fold(&self.doc, |v, s| match (v, s.parse::<usize>()) {
                (Value::Array(items), Ok(i)) => items.get(i).unwrap_or(&Value::Null),
                _ => &v[s.as_str()],
            })
    }

    /// Validate `value` against the schema at `path`.
    pub fn validate_at(&mut self, path: &[&str], value: &Value) -> Result<(), String> {
        let at = self.locate(path);
        let pointer: String = at.iter().map(|s| format!("/{}", escape(s))).collect();
        let index = self
            .compiler
            .compile(&format!("{BASE}#{pointer}"), &mut self.schemas)
            .map_err(|e| format!("the schema at {pointer}: {e}"))?;
        self.schemas
            .validate(value, index)
            .map_err(|e| format!("{e:#}"))
    }

    /// Every (method, path, status) the document's paths declare.
    fn declared(&self) -> BTreeSet<(String, String, String)> {
        let mut all = BTreeSet::new();
        for (method, path) in super::operations(&self.doc) {
            let responses = &self.doc["paths"][&path][&method]["responses"];
            for status in responses.as_object().expect("responses").keys() {
                all.insert((method.clone(), path.clone(), status.clone()));
            }
        }
        all
    }

    /// The names of the parameters `location` an operation declares as
    /// required.
    fn required_parameters(&self, op: &[&str], location: &str) -> Vec<String> {
        self.parameters_where(op, location, true)
    }

    /// The names of the parameters `location` an operation declares.
    fn parameters(&self, op: &[&str], location: &str) -> Vec<String> {
        self.parameters_where(op, location, false)
    }

    fn parameters_where(&self, op: &[&str], location: &str, required: bool) -> Vec<String> {
        let mut path: Vec<&str> = op.to_vec();
        path.push("parameters");
        let count = self
            .value(&self.locate(&path))
            .as_array()
            .map_or(0, Vec::len);
        (0..count)
            .filter_map(|i| {
                let i = i.to_string();
                let mut p = path.clone();
                p.push(&i);
                let param = self.value(&self.locate(&p));
                (param["in"] == location && (!required || param["required"] == true))
                    .then(|| param["name"].as_str().unwrap().to_lowercase())
            })
            .collect()
    }

    /// Hold an exchange to the document.
    pub fn check(&mut self, x: &Exchange) -> Result<(), String> {
        let name = format!("{} {} -> {}", x.method.to_uppercase(), x.template, x.status);
        let op = ["paths", x.template, x.method];
        if self.value(&self.locate(&op)).is_null() {
            return Err(format!("{name}: the document has no such operation"));
        }
        for q in x.query {
            if !self.parameters(&op, "query").contains(&q.to_string()) {
                return Err(format!(
                    "{name}: sent query parameter {q:?}, which isn't declared"
                ));
            }
        }
        for h in x.headers {
            if !self.parameters(&op, "header").contains(&h.to_lowercase()) {
                return Err(format!("{name}: sent header {h:?}, which isn't declared"));
            }
        }
        let status = x.status.to_string();
        let response = ["paths", x.template, x.method, "responses", status.as_str()];
        let declared = self.value(&self.locate(&response)).clone();
        if declared.is_null() {
            return Err(format!("{name}: the document declares no {status} for it"));
        }
        self.seen
            .insert((x.method.into(), x.template.into(), status.clone()));

        // Headers: each one the answer has is declared, each required one is there.
        for (header, value) in x.answer_headers {
            let header = header.to_lowercase();
            if STANDARD.contains(&header.as_str()) {
                continue;
            }
            let Some(key) = declared["headers"]
                .as_object()
                .and_then(|h| h.keys().find(|k| k.to_lowercase() == header))
                .cloned()
            else {
                return Err(format!(
                    "{name}: answered header {header:?}, which isn't declared"
                ));
            };
            let mut p = response.to_vec();
            p.extend(["headers", key.as_str(), "schema"]);
            self.validate_at(&p, &json!(value))
                .map_err(|e| format!("{name}: header {header}: {e}"))?;
        }
        for key in declared["headers"]
            .as_object()
            .into_iter()
            .flat_map(|h| h.keys())
        {
            let mut p = response.to_vec();
            p.extend(["headers", key.as_str()]);
            let required = self.value(&self.locate(&p))["required"] == true;
            if required
                && !x
                    .answer_headers
                    .iter()
                    .any(|(n, _)| n.eq_ignore_ascii_case(key))
            {
                return Err(format!(
                    "{name}: no {key} header, which the document requires"
                ));
            }
        }

        // The body: of a declared media type, and valid for its schema.
        match declared["content"].as_object() {
            None if x.answer.is_empty() => {}
            None => {
                return Err(format!(
                    "{name}: has a body, which the document doesn't declare"
                ));
            }
            Some(content) => {
                let media = x
                    .answer_headers
                    .iter()
                    .find(|(n, _)| n.eq_ignore_ascii_case("content-type"))
                    .map(|(_, v)| v.split(';').next().unwrap().trim().to_string())
                    .unwrap_or_default();
                if !content.contains_key(&media) {
                    return Err(format!("{name}: answered {media:?}, which isn't declared"));
                }
                let body = if media == "application/json" {
                    serde_json::from_slice(x.answer)
                        .map_err(|e| format!("{name}: the body isn't JSON: {e}"))?
                } else {
                    Value::String(String::from_utf8_lossy(x.answer).into_owned())
                };
                let mut p = response.to_vec();
                p.extend(["content", media.as_str(), "schema"]);
                self.validate_at(&p, &body)
                    .map_err(|e| format!("{name}: the body: {e}\n  body: {body}"))?;
            }
        }

        // An accepted request matches its schema.
        if let (Some(body), true) = (x.body, (200..300).contains(&x.status)) {
            self.validate_at(
                &[
                    "paths",
                    x.template,
                    x.method,
                    "requestBody",
                    "content",
                    "application/json",
                    "schema",
                ],
                body,
            )
            .map_err(|e| format!("{name}: the request body (accepted): {e}\n  body: {body}"))?;
        }
        Ok(())
    }
}

/// A one-shot job that does what its params ask: `fail`, `slow` (writes
/// progress, typed fields and one of its own, then sleeps), `tick` (counts
/// up its progress every second), and otherwise writes a result (and
/// `out.txt`, a declared output).
const JOB: &str = r#"#!/bin/sh
p=$(cat "$JOB_PARAMS")
case "$p" in
*'"fail"'*)
  printf 'line 3: not a WAV header' > "$JOB_ERROR_FILE"
  printf '{"code":"input.invalid","retryable":false,"message":"line 3: not a WAV header","details":{"line":3}}' > "$JOB_FAILURE"
  exit 3 ;;
*'"slow"'*)
  printf '{"message":"working","done":2,"total":4,"unit":"files","stage":"encode"}' > progress.tmp && mv progress.tmp "$JOB_PROGRESS"
  sleep 60 ;;
*'"tick"'*)
  i=0
  while :; do
    i=$((i+1)); printf '{"done":%d}' "$i" > progress.tmp && mv progress.tmp "$JOB_PROGRESS"; sleep 1
  done ;;
esac
echo result > "$JOB_OUTPUT_DIR/result.txt"
echo delivered > "$JOB_OUTPUT_DIR/out.txt"
echo done
"#;

/// The server the test drives: the engine on its own runtime, as `main`
/// runs it, on a fake S3 that can be made to fail.
struct World {
    s3: FakeS3,
    receiver: Receiver,
    broken: Arc<AtomicBool>,
    _scratch: TempDir,
}

impl World {
    fn start() -> World {
        let s3 = FakeS3::start();
        let broken = Arc::new(AtomicBool::new(false));
        let flag = broken.clone();
        // The server's own bucket answers 403 while `broken`; the caller's
        // (`/caller/…`, same fake) never does.
        s3.inject(move |req| {
            (flag.load(Ordering::SeqCst) && req.path.starts_with("/jobcell")).then(|| {
                testutil::Response::status(403).body("<Error><Code>AccessDenied</Code></Error>")
            })
        });
        let scratch = TempDir::new();
        let job = scratch.0.join("job.sh");
        std::fs::write(&job, JOB).unwrap();
        let mut perms = std::fs::metadata(&job).unwrap().permissions();
        std::os::unix::fs::PermissionsExt::set_mode(&mut perms, 0o755);
        std::fs::set_permissions(&job, perms).unwrap();
        let mut cfg = testutil::config(
            &s3,
            &scratch.0.join("scratch"),
            job.to_str().unwrap(),
            Some(testutil::webhooks("127.0.0.1/32", true)),
        );
        std::fs::create_dir_all(scratch.0.join("scratch")).unwrap();
        // Declared outputs go to the fake caller store on loopback.
        cfg.input_allow_private = true;
        (cfg.max_concurrent_jobs, cfg.max_queued_jobs) = (2, 2);
        cfg.max_queued_jobs_per_tenant = Some(1);
        cfg.api_keys
            .insert(crate::config::hash_key(OTHER_KEY), "tenant-b".into());
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let engine = rt
            .block_on(crate::engine::Engine::start(cfg))
            .expect("engine starts");
        assert!(
            crate::http::RUNTIME.set(rt).is_ok() && crate::http::ENGINE.set(engine).is_ok(),
            "only this test serves the API"
        );
        World {
            s3,
            receiver: Receiver::start(),
            broken,
            _scratch: scratch,
        }
    }
}

/// A request to send.
struct Call<'a> {
    method: Method,
    template: &'a str,
    path: String,
    query: &'a [(&'a str, String)],
    headers: &'a [(&'a str, String)],
    body: Option<Value>,
    raw: Option<&'a [u8]>,
    /// The key sent as `Authorization: Bearer <key>`, if any.
    key: Option<&'a str>,
}

impl<'a> Call<'a> {
    fn new(method: Method, template: &'a str) -> Self {
        Call {
            method,
            template,
            path: template.into(),
            query: &[],
            headers: &[],
            body: None,
            raw: None,
            key: Some(API_KEY),
        }
    }
    fn id(mut self, id: &str) -> Self {
        self.path = self.template.replace("{id}", id);
        self
    }
    fn json(mut self, body: Value) -> Self {
        self.body = Some(body);
        self
    }
}

struct Api<E> {
    app: Pipeline<Request, Response, E>,
    spec: Spec,
    drift: Vec<String>,
}

struct Answer {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
    json: Value,
}

impl Answer {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

/// `openapi.json` as committed, which `GET /openapi.json` must serve byte
/// for byte. A run that rewrites the file (`JOBCELL_WRITE_OPENAPI`) mustn't
/// read it as it is written, and its server has the file as it was built
/// (the next `cargo test` builds with the new one): such a run holds the
/// answer to that.
fn committed() -> Vec<u8> {
    if std::env::var_os("JOBCELL_WRITE_OPENAPI").is_some() {
        crate::http::OPENAPI_JSON.as_bytes().to_vec()
    } else {
        std::fs::read(super::PATH).expect("openapi.json")
    }
}

/// The router as the server builds it with the settings `openapi` and
/// `metrics`.
async fn app(
    openapi: Endpoint,
    metrics: Endpoint,
) -> Pipeline<Request, Response, impl Debug + 'static> {
    let endpoints = Endpoints { openapi, metrics };
    test::init_service(ntex::web::App::new().configure(|c| crate::http::configure(c, endpoints)))
        .await
}

impl<E: Debug + 'static> Api<E> {
    /// Send a request, and read its answer whole, without holding it to
    /// the document.
    async fn send(&self, c: &Call<'_>) -> Answer {
        let mut uri = c.path.clone();
        if !c.query.is_empty() {
            let q: Vec<String> = c.query.iter().map(|(k, v)| format!("{k}={v}")).collect();
            uri = format!("{uri}?{}", q.join("&"));
        }
        let mut req = TestRequest::default().method(c.method.clone()).uri(&uri);
        if let Some(key) = c.key {
            req = req.header("authorization", format!("Bearer {key}"));
        }
        for (name, value) in c.headers {
            req = req.header(*name, value.as_str());
        }
        if let Some(body) = &c.body {
            req = req.json(body);
        }
        if let Some(raw) = c.raw {
            req = req.payload(raw.to_vec());
        }
        let resp = test::call_service(&self.app, req.to_request()).await;
        let status = resp.status().as_u16();
        let headers: Vec<(String, String)> = resp
            .headers()
            .iter()
            .map(|(n, v)| (n.as_str().to_string(), v.to_str().unwrap_or("").to_string()))
            .collect();
        let body = test::read_body(resp).await.to_vec();
        Answer {
            status,
            json: serde_json::from_slice(&body).unwrap_or(Value::Null),
            headers,
            body,
        }
    }

    /// Send a request, and hold the exchange to the document.
    async fn call(&mut self, c: Call<'_>) -> Answer {
        let a = self.send(&c).await;
        let method = c.method.as_str().to_lowercase();
        let query: Vec<&str> = c.query.iter().map(|(k, _)| *k).collect();
        let sent: Vec<&str> = c
            .headers
            .iter()
            .map(|(k, _)| *k)
            .filter(|k| !k.eq_ignore_ascii_case("content-length"))
            .collect();
        let x = Exchange {
            method: &method,
            template: c.template,
            query: &query,
            headers: &sent,
            body: c.body.as_ref(),
            status: a.status,
            answer_headers: &a.headers,
            answer: &a.body,
        };
        if let Err(e) = self.spec.check(&x) {
            self.drift.push(e);
        }
        a
    }

    /// `call`, which must answer `want`; if it doesn't, the drift found so
    /// far is reported with it.
    async fn expect(&mut self, c: Call<'_>, want: u16) -> Answer {
        let what = format!("{} {}", c.method, c.template);
        let a = self.call(c).await;
        if a.status != want {
            self.drift.push(format!(
                "{what} answered {}, where the run expected {want}: {}",
                a.status, a.json
            ));
            panic!(
                "the server and openapi.json differ:\n- {}",
                self.drift.join("\n- ")
            );
        }
        a
    }

    /// Poll a job until `done` holds.
    async fn until(&mut self, id: &str, done: impl Fn(&Value) -> bool) -> Value {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let a = self
                .call(Call {
                    query: &[("wait", "2".into())],
                    ..Call::new(Method::GET, "/jobs/{id}").id(id)
                })
                .await;
            if a.status == 200 && done(&a.json) {
                return a.json;
            }
            assert!(Instant::now() < deadline, "job {id}: {}", a.json);
            ntex::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

/// Wait until no job is queued or running (cancelled ones take a moment
/// to leave).
async fn idle<E: Debug + 'static>(api: &mut Api<E>) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while api.call(Call::new(Method::GET, "/status")).await.json["queued"].as_u64() != Some(0)
        || crate::http::ENGINE.get().unwrap().status().running != 0
    {
        assert!(Instant::now() < deadline, "the cancelled jobs never left");
        ntex::time::sleep(Duration::from_millis(50)).await;
    }
}

fn job_id(a: &Answer) -> String {
    a.json["id"].as_str().expect("a job id").to_string()
}

/// `GET /openapi.json` answered `openapi.json` as committed, byte for
/// byte, as `application/json`.
fn served_the_committed_file(a: &Answer, committed: &[u8], what: &str) {
    assert_eq!(
        a.header("content-type"),
        Some("application/json"),
        "GET /openapi.json ({what}): the content type"
    );
    assert!(
        a.body == committed,
        "GET /openapi.json ({what}) is not openapi.json as committed: {} bytes, the file {}",
        a.body.len(),
        committed.len()
    );
}

#[ntex::test]
async fn the_server_keeps_the_document() {
    let world = std::thread::spawn(World::start).join().unwrap();
    // The default setting: a key is needed.
    let mut api = Api {
        app: app(Endpoint::Auth, Endpoint::Auth).await,
        spec: Spec::new(super::document()),
        drift: Vec::new(),
    };
    use Method as M;
    const WRONG_KEY: &str = "not-a-key-of-this-server";

    api.expect(
        Call {
            key: None,
            ..Call::new(M::GET, "/healthz")
        },
        200,
    )
    .await;
    api.expect(Call::new(M::GET, "/status"), 200).await;
    // Readiness: no key needed, as for `/healthz` (and one sent isn't checked).
    for key in [None, Some(API_KEY)] {
        let a = api
            .expect(
                Call {
                    key,
                    ..Call::new(M::GET, "/readyz")
                },
                200,
            )
            .await;
        assert_eq!(a.json, json!({ "ready": true }));
    }

    // Every authenticated operation without a key, and with a wrong one.
    for (method, template) in [
        (M::GET, "/status"),
        (M::GET, "/jobs"),
        (M::POST, "/jobs"),
        (M::GET, "/jobs/{id}"),
        (M::DELETE, "/jobs/{id}"),
        (M::GET, "/openapi.json"),
        (M::GET, "/metrics"),
    ] {
        for key in [None, Some(WRONG_KEY)] {
            let c = Call {
                key,
                ..Call::new(method.clone(), template).id("test.x")
            };
            api.expect(c, 401).await;
        }
    }

    // The document, with each `OPENAPI_ENDPOINT` setting. `auth`: with a key.
    let committed = committed();
    let a = api.expect(Call::new(M::GET, "/openapi.json"), 200).await;
    served_the_committed_file(&a, &committed, "auth, a good key");
    let auth = std::mem::replace(&mut api.app, app(Endpoint::Public, Endpoint::Auth).await);
    // `public`: without a key, and a key sent isn't checked.
    for (key, what) in [
        (None, "public, no key"),
        (Some(WRONG_KEY), "public, a wrong key"),
    ] {
        let c = Call {
            key,
            ..Call::new(M::GET, "/openapi.json")
        };
        let a = api.expect(c, 200).await;
        served_the_committed_file(&a, &committed, what);
    }
    // `off`: no such route; the path answers exactly what a path the server
    // doesn't know answers, with a key or without.
    api.app = app(Endpoint::Off, Endpoint::Auth).await;
    for key in [None, Some(API_KEY)] {
        let unknown = api
            .send(&Call {
                key,
                ..Call::new(M::GET, "/no-such-path")
            })
            .await;
        let c = Call {
            key,
            ..Call::new(M::GET, "/openapi.json")
        };
        let a = api.expect(c, unknown.status).await;
        assert!(
            (a.status, &a.headers, &a.body) == (404, &unknown.headers, &unknown.body),
            "GET /openapi.json with OPENAPI_ENDPOINT=off: {} {:?} {:?}, an unknown path: {} {:?} {:?}",
            a.status,
            a.headers,
            a.body,
            unknown.status,
            unknown.headers,
            unknown.body
        );
    }
    // The metrics, with each `METRICS_ENDPOINT` setting: `auth`, a key
    // gets them (no key or a wrong one is a 401, above); `public`, anyone;
    // `off`, the path is unknown.
    let a = api.expect(Call::new(M::GET, "/metrics"), 200).await;
    assert_eq!(
        a.header("content-type"),
        Some("text/plain; version=0.0.4; charset=utf-8")
    );
    assert!(String::from_utf8_lossy(&a.body).contains("\njobcell_jobs_queued 0\n"));
    api.app = app(Endpoint::Auth, Endpoint::Public).await;
    for key in [None, Some(WRONG_KEY)] {
        let c = Call {
            key,
            ..Call::new(M::GET, "/metrics")
        };
        api.expect(c, 200).await;
    }
    api.app = app(Endpoint::Auth, Endpoint::Off).await;
    for key in [None, Some(API_KEY)] {
        let unknown = api
            .send(&Call {
                key,
                ..Call::new(M::GET, "/no-such-path")
            })
            .await;
        let a = api
            .expect(
                Call {
                    key,
                    ..Call::new(M::GET, "/metrics")
                },
                unknown.status,
            )
            .await;
        assert!(
            (a.status, &a.headers, &a.body) == (404, &unknown.headers, &unknown.body),
            "GET /metrics with METRICS_ENDPOINT=off: {} {:?}, an unknown path: {} {:?}",
            a.status,
            a.headers,
            unknown.status,
            unknown.headers
        );
    }
    api.app = auth;

    // A job that succeeds, with a declared output delivered to the caller.
    let out = format!("{}/caller/out.txt", world.s3.endpoint());
    let a = api
        .expect(
            Call::new(M::POST, "/jobs").json(json!({
                "params": { "n": 1 }, "outputs": [{ "name": "out.txt", "url": out }],
            })),
            202,
        )
        .await;
    let done_id = job_id(&a);
    let done = api.until(&done_id, |j| j["state"] == "succeeded").await;
    assert!(done["files"][0]["url"].is_string() && done["delivered"][0]["name"] == "out.txt");

    // Idempotency: accepted, replayed, refused for another request.
    let key = [("Idempotency-Key", "contract-1".to_string())];
    let submit = |params: Value| Call {
        headers: &key,
        ..Call::new(M::POST, "/jobs").json(json!({ "params": params }))
    };
    api.expect(submit(json!({ "k": 1 })), 202).await;
    api.expect(submit(json!({ "k": 1 })), 200).await;
    api.expect(submit(json!({ "k": 2 })), 409).await;

    // Refused bodies.
    for raw in [
        &b"{"[..],
        br#"{"param": {}}"#,
        br#"{"callback_events": ["failed"]}"#,
    ] {
        let c = Call {
            raw: Some(raw),
            ..Call::new(M::POST, "/jobs")
        };
        api.expect(c, 400).await;
    }
    // A trace context that isn't valid is ignored, never refused.
    let bad_trace = [("traceparent", "00-not-a-trace-01".to_string())];
    let a = api
        .expect(
            Call {
                headers: &bad_trace,
                ..Call::new(M::POST, "/jobs").json(json!({ "params": {"n": 3} }))
            },
            202,
        )
        .await;
    api.until(&job_id(&a), |j| j["state"] == "succeeded").await;

    // A timeout of its own: above `JOB_TIMEOUT_SECS` (60 s here), a refusal
    // with its code; within it, shown in the job.
    let refused = api
        .expect(
            Call::new(M::POST, "/jobs").json(json!({ "timeout_secs": 61 })),
            400,
        )
        .await;
    assert_eq!(
        refused.json["failure"],
        json!({"by": "jobcell", "code": "jobcell.submit.timeout_secs", "retryable": false})
    );
    let a = api
        .expect(
            Call::new(M::POST, "/jobs").json(json!({ "params": {"n": 2}, "timeout_secs": 30 })),
            202,
        )
        .await;
    assert_eq!(a.json["timeout_secs"], 30);
    api.until(&job_id(&a), |j| j["state"] == "succeeded").await;
    let big = [("content-length", "999999999".to_string())];
    let c = Call {
        raw: Some(b"{}"),
        headers: &big,
        ..Call::new(M::POST, "/jobs")
    };
    api.expect(c, 413).await;

    // A job that fails on its own, with a webhook and a multipart output it
    // never began delivering.
    let upload = world.s3.create_upload("caller/big.bin");
    let url = |q: &str| {
        format!(
            "{}/caller/big.bin?{q}uploadId={upload}",
            world.s3.endpoint()
        )
    };
    let trace = [
        ("Idempotency-Key", "contract-2".to_string()),
        ("traceparent", TRACEPARENT.to_string()),
        (
            "tracestate",
            "congo=t61rcWkgMzE,rojo=00f067aa0ba902b7".to_string(),
        ),
    ];
    let a = api
        .expect(
            Call {
                headers: &trace,
                ..Call::new(M::POST, "/jobs").json(json!({
                    "params": { "mode": "fail" },
                    "outputs": [{ "name": "big.bin", "multipart": {
                        "part_size": crate::multipart::MIN_PART,
                        "part_urls": [url("partNumber=1&")],
                        "complete_url": url(""),
                        "abort_url": url(""),
                    } }],
                    "callback_url": world.receiver.url("/hook"),
                    "callback_events": ["queued", "running", "failed"],
                    "labels": { "run": "contract-2", "stage.name": "fail" },
                }))
            },
            202,
        )
        .await;
    assert!(a.json["callback_secret"].is_string());
    let failed_id = job_id(&a);
    let failed = api
        .until(&failed_id, |j| {
            j["state"] == "failed"
                && j["deliveries"]
                    .as_array()
                    .is_some_and(|d| d.len() == 3 && d.iter().all(|d| d["status"] == "delivered"))
        })
        .await;
    assert_eq!(failed["failure"]["code"], "input.invalid");
    assert_eq!(failed["aborts"][0]["abort"], "not_begun");
    let labels = json!({ "run": "contract-2", "stage.name": "fail" });
    assert_eq!(failed["labels"], labels);

    // Labels that aren't valid: the refusal names the key.
    let bad = api
        .expect(
            Call::new(M::POST, "/jobs").json(json!({ "labels": { "Not Valid": "x" } })),
            400,
        )
        .await;
    assert_eq!(bad.json["failure"]["code"], "jobcell.submit.labels");
    assert_eq!(
        bad.json["error"],
        "label key \"Not Valid\" is not 1 to 63 of a-z, 0-9, _, . and -"
    );

    // A running job's progress; then cancelled.
    let a = api
        .expect(
            Call::new(M::POST, "/jobs").json(json!({ "params": { "mode": "slow" } })),
            202,
        )
        .await;
    let slow_id = job_id(&a);
    let running = api
        .until(&slow_id, |j| j["progress"]["fraction"] == 0.5)
        .await;
    assert_eq!(
        running["progress"],
        json!({"message": "working", "done": 2, "total": 4, "unit": "files",
               "stage": "encode", "fraction": 0.5}),
        "the fraction from done and total, the job's own field passed through"
    );
    assert!(running["progress_updated_at"].is_u64(), "{running}");
    api.expect(Call::new(M::DELETE, "/jobs/{id}").id(&slow_id), 202)
        .await;

    // A long-poll that wakes on progress: back once the count moves, well
    // within the wait; `wake` other than `state` or `progress` is refused.
    let a = api
        .expect(
            Call::new(M::POST, "/jobs").json(json!({ "params": { "mode": "tick" } })),
            202,
        )
        .await;
    let tick_id = job_id(&a);
    let seen = api
        .until(&tick_id, |j| j["progress"]["done"].is_u64())
        .await;
    let started = Instant::now();
    let woken = api
        .expect(
            Call {
                query: &[("wait", "5".into()), ("wake", "progress".into())],
                ..Call::new(M::GET, "/jobs/{id}").id(&tick_id)
            },
            200,
        )
        .await;
    assert!(
        started.elapsed() < Duration::from_secs(4),
        "{:?}",
        started.elapsed()
    );
    assert_ne!(woken.json["progress"], seen["progress"]);
    let bad = api
        .expect(
            Call {
                query: &[("wake", "never".into())],
                ..Call::new(M::GET, "/jobs/{id}").id(&tick_id)
            },
            400,
        )
        .await;
    assert_eq!(bad.json["failure"]["code"], "jobcell.query.invalid");
    assert_eq!(
        bad.json["error"],
        "wake must be state or progress, got \"never\""
    );
    api.expect(Call::new(M::DELETE, "/jobs/{id}").id(&tick_id), 202)
        .await;

    api.expect(Call::new(M::GET, "/jobs"), 200).await;

    // Filtered and paged: the webhook job, by its label and state, as a
    // page of one with a cursor (older jobs may match), then the empty
    // last page; and every refused parameter.
    let filters = [
        ("label", "run:contract-2".to_string()),
        ("state", "failed,succeeded".to_string()),
        ("created_after", "0".to_string()),
        ("limit", "1".to_string()),
    ];
    let page = api
        .expect(
            Call {
                query: &filters,
                ..Call::new(M::GET, "/jobs")
            },
            200,
        )
        .await;
    assert_eq!(
        page.json["jobs"][0]["id"],
        failed_id.as_str(),
        "{}",
        page.json
    );
    let cursor = page.json["next_cursor"]
        .as_str()
        .expect("a cursor")
        .to_string();
    let mut next = filters.to_vec();
    next.push(("cursor", cursor));
    let last = api
        .expect(
            Call {
                query: &next,
                ..Call::new(M::GET, "/jobs")
            },
            200,
        )
        .await;
    assert_eq!(last.json, json!({"jobs": [], "next_cursor": null}));
    for (name, value, code) in [
        ("state", "done", "jobcell.query.invalid"),
        ("limit", "0", "jobcell.query.invalid"),
        ("created_before", "soon", "jobcell.query.invalid"),
        ("label", "no-colon", "jobcell.query.invalid"),
        ("cursor", "not-a-cursor", "jobcell.query.cursor"),
    ] {
        let mut query = vec![(name, value.to_string())];
        if name == "cursor" {
            query.push(("limit", "5".into()));
        }
        let bad = api
            .expect(
                Call {
                    query: &query,
                    ..Call::new(M::GET, "/jobs")
                },
                400,
            )
            .await;
        assert_eq!(
            bad.json["failure"]["code"], code,
            "{name}={value}: {}",
            bad.json
        );
    }

    // Missing jobs.
    let gone = format!("test.{}", uuid::Uuid::now_v7());
    for id in ["nonsense", gone.as_str()] {
        api.expect(Call::new(M::GET, "/jobs/{id}").id(id), 404)
            .await;
    }

    // A tenant's full share of the queue (one job waiting, both slots
    // taken), then the full queue, with the other tenant's job; once the
    // cancelled jobs have left.
    idle(&mut api).await;
    let slow_job = |key| Call {
        key: Some(key),
        ..Call::new(M::POST, "/jobs").json(json!({ "params": { "mode": "slow" } }))
    };
    let mut slow = Vec::new();
    let tenant_full = loop {
        let a = api.call(slow_job(API_KEY)).await;
        if a.status != 202 {
            break a;
        }
        slow.push((API_KEY, job_id(&a)));
        assert!(slow.len() <= 8, "the tenant's queue never filled");
    };
    let other = api.expect(slow_job(OTHER_KEY), 202).await;
    slow.push((OTHER_KEY, job_id(&other)));
    let full = api.call(slow_job(OTHER_KEY)).await;
    for (a, status, code) in [
        (&tenant_full, 429, "jobcell.queue.tenant_full"),
        (&full, 503, "jobcell.queue.full"),
    ] {
        if (a.status, a.json["failure"]["code"].as_str()) != (status, Some(code)) {
            api.drift.push(format!(
                "a full queue answered {} {}, where the run expected {status} {code}",
                a.status, a.json
            ));
            panic!(
                "the server and openapi.json differ:\n- {}",
                api.drift.join("\n- ")
            );
        }
        assert_eq!(a.header("retry-after"), Some("60"));
    }
    assert_eq!(
        slow.len(),
        4,
        "two running and one waiting, and the other tenant's"
    );
    for (key, id) in &slow {
        let c = Call {
            key: Some(key),
            ..Call::new(M::DELETE, "/jobs/{id}").id(id)
        };
        api.expect(c, 202).await;
    }

    // The bucket fails: not ready (it refuses the probe's write), and its
    // operations fail.
    world.broken.store(true, Ordering::SeqCst);
    let not_ready = api
        .expect(
            Call {
                key: None,
                ..Call::new(M::GET, "/readyz")
            },
            503,
        )
        .await;
    assert_eq!(
        not_ready.json,
        json!({ "ready": false, "reason": "store_refused" })
    );
    api.expect(Call::new(M::GET, "/jobs/{id}").id(&done_id), 502)
        .await;
    api.expect(Call::new(M::GET, "/jobs"), 502).await;
    api.expect(Call::new(M::DELETE, "/jobs/{id}").id(&done_id), 502)
        .await;
    world.broken.store(false, Ordering::SeqCst);

    // A finished job's results deleted; then it is gone.
    api.expect(Call::new(M::DELETE, "/jobs/{id}").id(&done_id), 204)
        .await;
    api.expect(Call::new(M::DELETE, "/jobs/{id}").id(&done_id), 404)
        .await;

    // A submit the bucket refuses, once the cancelled jobs have left.
    idle(&mut api).await;
    world.broken.store(true, Ordering::SeqCst);
    api.expect(Call::new(M::POST, "/jobs").json(json!({})), 502)
        .await;
    world.broken.store(false, Ordering::SeqCst);

    // The webhooks the failed job sent, with its trace context.
    let deliveries = world.receiver.requests();
    assert_eq!(deliveries.len(), 3);
    let declared: Vec<String> = api
        .spec
        .required_parameters(&["webhooks", "jobStateChanged", "post"], "header");
    for d in &deliveries {
        assert_eq!(d.header("traceparent"), Some(TRACEPARENT));
        assert_eq!(
            d.header("tracestate"),
            Some("congo=t61rcWkgMzE,rojo=00f067aa0ba902b7")
        );
    }
    for d in &deliveries {
        let body: Value = serde_json::from_slice(&d.body).expect("a JSON delivery");
        assert_eq!(
            body["data"]["labels"], labels,
            "a webhook has the job's labels"
        );
        if let Err(e) = api.spec.validate_at(
            &[
                "webhooks",
                "jobStateChanged",
                "post",
                "requestBody",
                "content",
                "application/json",
                "schema",
            ],
            &body,
        ) {
            api.drift
                .push(format!("webhook {}: {e}\n  body: {body}", body["type"]));
        }
        for h in &declared {
            if d.header(h).is_none() {
                api.drift
                    .push(format!("webhook {}: no {h} header", body["type"]));
            }
        }
    }

    // The run's own counts, in the metrics: no job id, tenant or label in
    // them.
    let a = api.expect(Call::new(M::GET, "/metrics"), 200).await;
    let text = String::from_utf8_lossy(&a.body).into_owned();
    let value = |series: &str| -> u64 {
        text.lines()
            .find_map(|l| {
                l.strip_prefix(series)?
                    .strip_prefix(' ')?
                    .parse::<f64>()
                    .ok()
            })
            .unwrap_or_else(|| panic!("no {series} in the metrics:\n{text}")) as u64
    };
    for (series, at_least) in [
        ("jobcell_jobs_submitted_total", 8),
        ("jobcell_jobs_finished_total{state=\"succeeded\"}", 4),
        ("jobcell_jobs_finished_total{state=\"failed\"}", 1),
        ("jobcell_jobs_finished_total{state=\"cancelled\"}", 4),
        ("jobcell_jobs_failed_total{code=\"job\"}", 1),
        (
            "jobcell_submits_refused_total{code=\"jobcell.queue.full\"}",
            1,
        ),
        (
            "jobcell_submits_refused_total{code=\"jobcell.queue.tenant_full\"}",
            1,
        ),
        ("jobcell_webhook_attempts_total{result=\"delivered\"}", 3),
        ("jobcell_webhook_deliveries_total{status=\"delivered\"}", 3),
        ("jobcell_output_bytes_total{to=\"caller\"}", 1),
        ("jobcell_output_bytes_total{to=\"bucket\"}", 1),
        ("jobcell_job_queue_wait_seconds_count", 8),
        ("jobcell_job_run_seconds_count", 4),
        ("jobcell_job_upload_seconds_count", 4),
    ] {
        assert!(
            value(series) >= at_least,
            "{series} is {}, not {at_least} or more",
            value(series)
        );
    }
    for absent in [
        failed_id.as_str(),
        "tenant-a",
        "contract-2",
        "input.invalid",
    ] {
        assert!(!text.contains(absent), "{absent} is in the metrics");
    }

    // Every declared status was seen, but those UNSEEN names.
    let unseen: BTreeSet<_> = UNSEEN
        .iter()
        .map(|(m, p, s, _)| (m.to_string(), p.to_string(), s.to_string()))
        .collect();
    let declared = api.spec.declared();
    for d in declared.difference(&api.spec.seen) {
        if !unseen.contains(d) {
            api.drift.push(format!(
                "{} {} -> {}: declared, never seen",
                d.0.to_uppercase(),
                d.1,
                d.2
            ));
        }
    }
    for u in &unseen {
        if !declared.contains(u) || api.spec.seen.contains(u) {
            api.drift.push(format!(
                "UNSEEN lists {u:?}, which is {}",
                if declared.contains(u) {
                    "seen"
                } else {
                    "not declared"
                }
            ));
        }
    }
    assert!(
        api.drift.is_empty(),
        "the server and openapi.json differ:\n- {}",
        api.drift.join("\n- ")
    );
}
