//! HTTP API (ntex). Handlers only do auth/parsing; all I/O runs on the engine's
//! tokio runtime (ntex workers are single-threaded runtimes of their own).
//!
//! ```text
//! GET    /healthz                     no auth
//! GET    /readyz                       no auth: 200 ready, 503 {"ready": false, "reason"}
//! GET    /status                       -> capacity (slots, running, queued)
//! POST   /jobs   {"params": <any json>, "inputs": [{"name", "url"}],
//!                 "outputs": [{"name", "url"} | {"name", "multipart": {"part_size", "part_urls",
//!                 "complete_url", "abort_url"}}],
//!                 "callback_url": "https://…", "callback_events": ["succeeded", …]}
//!                [Idempotency-Key: <key>]  -> 202 job (200 if the key replayed a job)
//! GET    /jobs                         -> [job]   (no download URLs)
//! GET    /jobs/{id}?wait=<secs>        -> job     (long-poll; presigned URLs when done)
//! DELETE /jobs/{id}                    -> cancel if running, delete results if finished
//! GET    /openapi.json                 -> the OpenAPI document (OPENAPI_ENDPOINT: auth, public, off)
//! GET    /metrics                      -> Prometheus text (METRICS_ENDPOINT: auth, public, off)
//! ```
//!
//! The API's OpenAPI document is `openapi.json` at the crate root, built
//! and checked by the tests in `openapi.rs`, and served as committed.

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use ntex::http::StatusCode;
use ntex::web::{self, HttpRequest, HttpResponse};
use serde::Deserialize;

use crate::config::{Endpoint, hash_key};
use crate::engine::{CancelResult, Engine, EngineError, Submission, Wake};
use crate::failure::Refusal;

pub static ENGINE: OnceLock<Arc<Engine>> = OnceLock::new();
pub static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();

fn engine() -> &'static Arc<Engine> {
    ENGINE.get().expect("engine initialised before serving")
}

/// Run a future on the engine runtime and await it from the ntex worker.
async fn on_engine<F, T>(f: F) -> Result<T, HttpResponse>
where
    F: Future<Output = Result<T, EngineError>> + Send + 'static,
    T: Send + 'static,
{
    let rt = RUNTIME.get().expect("runtime initialised before serving");
    match rt.spawn(f).await {
        Ok(Ok(v)) => Ok(v),
        Ok(Err(e)) => Err(error_response(e)),
        Err(e) => {
            tracing::error!("engine task failed: {e}");
            Err(err(StatusCode::INTERNAL_SERVER_ERROR, "internal error"))
        }
    }
}

/// An error's body, whatever the status: `{"error": "…"}`, and for a
/// refusal programs can tell apart, its `failure`.
#[derive(serde::Serialize)]
#[cfg_attr(test, derive(schemars::JsonSchema), schemars(rename = "Error"))]
pub(crate) struct ErrorBody<'a> {
    /// What went wrong, for people.
    error: &'a str,
    /// A refusal's code, for programs (see README, Refusals): `by` is
    /// `jobcell`, `code` one of its refusals' (never a job's), and
    /// `retryable` whether the same request may be taken later.
    #[serde(skip_serializing_if = "Option::is_none")]
    failure: Option<crate::failure::Summary<'a>>,
}

fn err(status: StatusCode, msg: &str) -> HttpResponse {
    HttpResponse::builder(status).json(&ErrorBody {
        error: msg,
        failure: None,
    })
}

/// A refusal: its status, its `error`, its `failure`, and its
/// `Retry-After`, if it has one.
fn refused(refusal: Refusal, msg: &str) -> HttpResponse {
    let status = StatusCode::from_u16(refusal.status()).expect("a refusal's status is valid");
    let mut r = HttpResponse::builder(status).json(&ErrorBody {
        error: msg,
        failure: Some(refusal.summary()),
    });
    if let Some(secs) = refusal.retry_after() {
        r.headers_mut().insert(
            ntex::http::header::RETRY_AFTER,
            ntex::http::header::HeaderValue::from_static(secs),
        );
    }
    r
}

/// The answer to `DELETE /jobs/{id}` for a queued or running job: it is
/// being stopped, and ends cancelled.
#[derive(serde::Serialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
pub(crate) struct CancelView {
    status: CancelStatus,
}

#[derive(serde::Serialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
enum CancelStatus {
    Cancelling,
}

fn error_response(e: EngineError) -> HttpResponse {
    match e {
        EngineError::NotFound => err(StatusCode::NOT_FOUND, "job not found"),
        EngineError::BadRequest(msg) => err(StatusCode::BAD_REQUEST, &msg),
        EngineError::Conflict(msg) => err(StatusCode::CONFLICT, &msg),
        EngineError::Refused(refusal, msg) => refused(refusal, &msg),
        EngineError::Storage(e) => {
            tracing::error!("storage error: {e}");
            err(StatusCode::BAD_GATEWAY, "storage unavailable")
        }
    }
}

/// `Authorization: Bearer <key>` -> tenant name.
fn authenticate(req: &HttpRequest) -> Result<String, HttpResponse> {
    let key = req
        .headers()
        .get(ntex::http::header::AUTHORIZATION)
        .and_then(|h| h.to_str().ok())
        .and_then(|h| h.strip_prefix("Bearer "))
        .map(str::trim);
    // Lookup is by SHA-256 of the key, so timing reveals nothing useful about valid keys.
    match key.and_then(|k| engine().cfg.api_keys.get(&hash_key(k))) {
        Some(tenant) => Ok(tenant.clone()),
        None => Err(err(StatusCode::UNAUTHORIZED, "missing or invalid API key")),
    }
}

/// Job IDs are `{instance}.{uuid}`. Enforcing that keeps arbitrary input out
/// of object keys; another instance's job is simply not found here.
fn job_id(req: &HttpRequest) -> Result<String, HttpResponse> {
    req.match_info()
        .get("id")
        .and_then(|raw| crate::job::parse_id(&engine().cfg.instance, raw))
        .ok_or_else(|| err(StatusCode::NOT_FOUND, "job not found"))
}

/// `wake`: what ends a long-poll, `state` (the default) or `progress`
/// (the state or the progress). Any other value is a `400`.
fn wake_param(req: &HttpRequest) -> Result<Wake, HttpResponse> {
    let mut wake = Wake::State;
    for (name, value) in url::form_urlencoded::parse(req.query_string().as_bytes()) {
        if name == "wake" {
            wake = match value.as_ref() {
                "state" => Wake::State,
                "progress" => Wake::Progress,
                other => {
                    return Err(refused(
                        Refusal::Query,
                        &format!("wake must be state or progress, got {other:?}"),
                    ));
                }
            };
        }
    }
    Ok(wake)
}

fn wait_param(req: &HttpRequest) -> Duration {
    let secs = req
        .query_string()
        .split('&')
        .find_map(|kv| kv.strip_prefix("wait="))
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0);
    Duration::from_secs(secs).min(engine().cfg.max_wait)
}

/// A submit's body. Every field is optional, and an unknown one is a `400`.
#[derive(Deserialize, Default)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub(crate) struct SubmitBody {
    /// Any JSON, handed to the job as it is (`$JOB_PARAMS`). At most
    /// `MAX_PARAMS_BYTES`.
    #[serde(default)]
    params: serde_json::Value,
    /// Files to fetch into `$JOB_INPUT_DIR` before the job runs, at most
    /// `MAX_INPUTS`.
    #[serde(default)]
    inputs: Vec<crate::job::Input>,
    /// Results to upload to these URLs instead of the server's bucket.
    #[serde(default)]
    outputs: Vec<crate::job::Output>,
    /// Where to `POST` the job's webhooks, at most 2048 bytes: https (plain
    /// http only to targets the server allows it for). Only when the server
    /// has webhooks on; a `400` otherwise.
    // The rules: `webhook.rs`.
    #[serde(default)]
    callback_url: Option<String>,
    /// The states to notify on; by default the terminal ones (`succeeded`,
    /// `failed`, `cancelled`). An unknown state is a `400`.
    #[serde(default)]
    callback_events: Option<Vec<crate::job::JobState>>,
    /// The job's own timeout, in seconds: how long it may take to fetch its
    /// inputs and run its command, 1 to `JOB_TIMEOUT_SECS` (which a job
    /// without one has). Above that, a `400` (`jobcell.submit.timeout_secs`).
    #[serde(default)]
    #[cfg_attr(test, schemars(range(min = 1)))]
    timeout_secs: Option<u64>,
    /// The caller's labels, kept with the job: shown in its view and in
    /// `GET /jobs`, matched by `GET /jobs?label=key:value`, and sent in its
    /// webhooks. Labels that aren't valid are a `400`
    /// (`jobcell.submit.labels`).
    // Any JSON here, so every way they can be wrong is that refusal.
    #[serde(default)]
    #[cfg_attr(test, schemars(with = "Option<crate::labels::LabelsSchema>"))]
    labels: Option<serde_json::Value>,
}

impl From<SubmitBody> for Submission {
    fn from(b: SubmitBody) -> Self {
        Submission {
            params: b.params,
            inputs: b.inputs,
            outputs: b.outputs,
            callback_url: b.callback_url,
            callback_events: b.callback_events,
            timeout_secs: b.timeout_secs,
            labels: b.labels,
            // From the request's headers (`trace_context`).
            trace: None,
        }
    }
}

macro_rules! tri {
    ($e:expr) => {
        match $e {
            Ok(v) => v,
            Err(resp) => return resp,
        }
    };
}

/// The most a `POST /jobs` body may hold, reckoned from what a submit may
/// give: params, and the most inputs and outputs, each with a name and its
/// URLs (an input's, an output's `url` or a multipart output's completion
/// and abort URLs, and all part URLs together), every URL at most
/// [`crate::fetch::MAX_URL_BYTES`] (checked at submit), and the webhook
/// fields, with room for the JSON around them. With the defaults, about
/// 8.7 MB.
pub(crate) fn body_limit(cfg: &crate::config::Config) -> usize {
    use crate::fetch::{MAX_NAME_BYTES, MAX_URL_BYTES};
    // A URL with its quotes, a comma and its key; an entry's name, keys
    // and braces; a multipart object's keys and part size.
    const URL: usize = MAX_URL_BYTES + 32;
    const ENTRY: usize = MAX_NAME_BYTES + 64;
    const MULTIPART: usize = 128;
    // A label at its longest as JSON may write it: each character of its
    // key escaped (`\u0061`: keys are ASCII), each of its value an escaped
    // surrogate pair (`\ud83d\ude00`), with its quotes, colon and comma.
    const LABEL: usize = 6 * crate::labels::MAX_KEY + 12 * crate::labels::MAX_VALUE + 8;
    cfg.max_params_bytes
        + 4096
        + cfg.max_inputs * (ENTRY + URL)
        + cfg.max_inputs * (ENTRY + MULTIPART + 2 * URL)
        + cfg.max_output_parts * URL
        + crate::webhook::MAX_URL_BYTES
        + crate::labels::MAX_LABELS * LABEL
        + 512
}

/// How long a submit's body may take to arrive, in all: a body at the
/// default limit (8.7 MB) needs about 145 KB/s.
const BODY_DEADLINE: Duration = Duration::from_secs(60);
/// Submit bodies at the limit that may be read and handled at once, all
/// tenants together; a tenant may have one.
const SHARED_BODIES: usize = 4;

/// The bytes of submit bodies being read or handled (in KiB), bounded as
/// webhook requests share their slots: each tenant has a room of its own,
/// for one body at the limit, and a share of a shared room (`SHARED_BODIES`
/// bodies at the limit, divided by the tenants in `API_KEYS`) that it uses
/// once its own is taken. However many bodies some tenants hold, then, any
/// other tenant can still submit; and all bodies together are at most
/// (tenants + `SHARED_BODIES`) bodies at the limit. A body that fits in
/// neither is refused (`503`), not queued, so no one waits behind a slow
/// body.
struct BodyBudget {
    shared: Arc<Semaphore>,
    tenants: Mutex<HashMap<String, Arc<TenantRoom>>>,
    own: usize,
    share: usize,
}

/// A tenant's room of its own, and its share of the shared room.
struct TenantRoom {
    own: Arc<Semaphore>,
    share: Arc<Semaphore>,
}

/// Where a body is held: its tenant's own room (one permit), or the
/// tenant's share and the shared room (two). Released when dropped.
struct Room {
    _held: Vec<OwnedSemaphorePermit>,
}

static BODIES: OnceLock<BodyBudget> = OnceLock::new();

fn kib(bytes: usize) -> usize {
    bytes.div_ceil(1024).max(1)
}

impl BodyBudget {
    /// For bodies of at most `limit` bytes, among `tenants` tenants.
    fn new(limit: usize, tenants: usize) -> Self {
        let shared = kib(limit) * SHARED_BODIES;
        BodyBudget {
            shared: Arc::new(Semaphore::new(shared)),
            tenants: Mutex::default(),
            own: kib(limit),
            share: (shared / tenants.max(1)).max(1),
        }
    }

    /// Room for a body of `bytes` (at most the limit), if there is some now:
    /// the tenant's own first, else its share of the shared room.
    fn take(&self, tenant: &str, bytes: usize) -> Option<Room> {
        let n = u32::try_from(kib(bytes)).unwrap_or(u32::MAX);
        let room = self
            .tenants
            .lock()
            .unwrap()
            .entry(tenant.to_string())
            .or_insert_with(|| {
                Arc::new(TenantRoom {
                    own: Arc::new(Semaphore::new(self.own)),
                    share: Arc::new(Semaphore::new(self.share)),
                })
            })
            .clone();
        if let Ok(own) = room.own.clone().try_acquire_many_owned(n) {
            return Some(Room { _held: vec![own] });
        }
        let share = room.share.clone().try_acquire_many_owned(n).ok()?;
        let shared = self.shared.clone().try_acquire_many_owned(n).ok()?;
        Some(Room {
            _held: vec![share, shared],
        })
    }
}

/// The body's declared length, if it has one.
fn declared_length(req: &HttpRequest) -> Option<usize> {
    req.headers()
        .get(ntex::http::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<usize>().ok())
}

/// The request's body, at most `limit` bytes (`413` past it), all of it
/// within `deadline` (`408` past it). Read only once the caller is
/// authenticated, so no one without a key makes the server hold a body.
async fn read_body(
    req: &HttpRequest,
    mut payload: web::types::Payload,
    limit: usize,
    deadline: Duration,
) -> Result<Vec<u8>, HttpResponse> {
    let too_large = || {
        err(
            StatusCode::PAYLOAD_TOO_LARGE,
            &format!("the body is larger than {limit} bytes"),
        )
    };
    if declared_length(req).is_some_and(|n| n > limit) {
        return Err(too_large());
    }
    let read = async {
        let mut body = Vec::new();
        while let Some(chunk) = payload.recv().await {
            let chunk = chunk
                .map_err(|e| err(StatusCode::BAD_REQUEST, &format!("reading the body: {e}")))?;
            if body.len() + chunk.len() > limit {
                return Err(too_large());
            }
            body.extend_from_slice(&chunk);
        }
        Ok(body)
    };
    match ntex::time::timeout(deadline, read).await {
        Ok(body) => body,
        Err(_) => Err(err(
            StatusCode::REQUEST_TIMEOUT,
            &format!("the body did not arrive within {}s", deadline.as_secs()),
        )),
    }
}

async fn submit(req: HttpRequest, payload: web::types::Payload) -> HttpResponse {
    let tenant = tri!(authenticate(&req));
    let limit = body_limit(&engine().cfg);
    let bodies = BODIES.get_or_init(|| {
        let tenants = engine().cfg.api_keys.values();
        BodyBudget::new(
            limit,
            tenants.collect::<std::collections::HashSet<_>>().len(),
        )
    });
    // Held until the submit is answered: the body, and what is parsed of it.
    let bytes = declared_length(&req).unwrap_or(limit).min(limit);
    let Some(_room) = bodies.take(&tenant, bytes) else {
        let mut r = err(
            StatusCode::SERVICE_UNAVAILABLE,
            "too many submit bodies in flight, retry later",
        );
        r.headers_mut().insert(
            ntex::http::header::RETRY_AFTER,
            ntex::http::header::HeaderValue::from_static("5"),
        );
        return r;
    };
    let body = tri!(read_body(&req, payload, limit, BODY_DEADLINE).await);
    let parsed: SubmitBody = if body.iter().all(u8::is_ascii_whitespace) {
        SubmitBody::default()
    } else {
        match serde_json::from_slice(&body) {
            Ok(b) => b,
            Err(e) => return err(StatusCode::BAD_REQUEST, &format!("invalid JSON body: {e}")),
        }
    };
    let key = match req.headers().get("idempotency-key").map(|h| h.to_str()) {
        None => None,
        Some(Ok(k)) => Some(k.trim().to_string()),
        Some(Err(_)) => return err(StatusCode::BAD_REQUEST, "Idempotency-Key must be ASCII"),
    };
    let mut sub: Submission = parsed.into();
    sub.trace = trace_context(&req);
    let eng = engine().clone();
    let submitted = tri!(on_engine(async move { eng.submit(&tenant, sub, key).await }).await);
    if submitted.replayed {
        let mut r = HttpResponse::Ok().json(&submitted.view);
        r.headers_mut().insert(
            ntex::http::header::HeaderName::from_static("idempotent-replayed"),
            ntex::http::header::HeaderValue::from_static("true"),
        );
        r
    } else {
        HttpResponse::builder(StatusCode::ACCEPTED).json(&submitted.view)
    }
}

/// The request's W3C trace context (`traceparent`, `tracestate`), if a
/// valid one: see `trace::from_headers`. A header line that isn't text
/// makes its header invalid (as a NUL, which neither may hold).
fn trace_context(req: &HttpRequest) -> Option<crate::trace::TraceContext> {
    let lines = |name: &str| -> Vec<&str> {
        req.headers()
            .get_all(name)
            .map(|v| v.to_str().unwrap_or("\0"))
            .collect()
    };
    crate::trace::from_headers(&lines("traceparent"), &lines("tracestate"))
}

/// `GET /readyz`, unauthenticated like `/healthz`: `200` when this
/// instance can take and finish jobs, `503` with why when it can't.
async fn readyz() -> HttpResponse {
    let eng = engine().clone();
    let rt = RUNTIME.get().expect("runtime initialised before serving");
    let ready = match rt.spawn(async move { eng.ready().await }).await {
        Ok(ready) => ready,
        Err(e) => {
            tracing::error!("engine task failed: {e}");
            return err(StatusCode::INTERNAL_SERVER_ERROR, "internal error");
        }
    };
    let status = if ready.ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    HttpResponse::builder(status).json(&ready)
}

async fn status(req: HttpRequest) -> HttpResponse {
    tri!(authenticate(&req));
    HttpResponse::Ok().json(&engine().status())
}

async fn get_job(req: HttpRequest) -> HttpResponse {
    let tenant = tri!(authenticate(&req));
    let id = tri!(job_id(&req));
    let wait = wait_param(&req);
    let wake = tri!(wake_param(&req));
    let eng = engine().clone();
    let view = tri!(on_engine(async move { eng.get_waking(&tenant, &id, wait, wake).await }).await);
    HttpResponse::Ok().json(&view)
}

async fn list_jobs(req: HttpRequest) -> HttpResponse {
    let tenant = tri!(authenticate(&req));
    let query = match crate::listing::parse(req.query_string()) {
        Ok(q) => q,
        Err((refusal, msg)) => return refused(refusal, &msg),
    };
    let eng = engine().clone();
    let listing = tri!(on_engine(async move { eng.list_jobs(&tenant, &query).await }).await);
    match listing {
        crate::listing::Listing::All(jobs) => HttpResponse::Ok().json(&jobs),
        crate::listing::Listing::Page(page) => HttpResponse::Ok().json(&page),
    }
}

async fn delete_job(req: HttpRequest) -> HttpResponse {
    let tenant = tri!(authenticate(&req));
    let id = tri!(job_id(&req));
    let eng = engine().clone();
    match tri!(on_engine(async move { eng.cancel(&tenant, &id).await }).await) {
        CancelResult::Cancelling => HttpResponse::builder(StatusCode::ACCEPTED).json(&CancelView {
            status: CancelStatus::Cancelling,
        }),
        CancelResult::Deleted => HttpResponse::NoContent().build(),
    }
}

/// The API's OpenAPI document: `openapi.json` as committed, built into the
/// binary. The tests hold that file to what the code builds, and the
/// contract run holds what `GET /openapi.json` serves to that file.
pub(crate) const OPENAPI_JSON: &str = include_str!("../openapi.json");

/// `GET /openapi.json`, served unless `OPENAPI_ENDPOINT=off`: with `auth`
/// (the default) for a caller with an API key, as every keyed route is;
/// with `public` for anyone.
fn openapi_json(req: &HttpRequest, setting: Endpoint) -> HttpResponse {
    if setting == Endpoint::Auth {
        tri!(authenticate(req));
    }
    HttpResponse::Ok()
        .content_type("application/json")
        .body(OPENAPI_JSON)
}

/// The routes, as one table: each path with its methods and their handlers,
/// and, for a path only some settings serve, `if` the condition. It makes
/// both the router (`configure`) and the list the OpenAPI document is
/// checked against (`routes`), so the two can't differ. Paths use ntex's
/// `{name}` segments, which OpenAPI spells the same. The table's first
/// word names the [`Endpoints`] settings for its conditions and handlers.
macro_rules! routes {
    (@when) => { true };
    (@when $when:expr) => { $when };
    ($setting:ident; $($path:literal $(if $when:expr)? => { $($method:ident: $handler:expr),+ $(,)? }),+ $(,)?) => {
        /// Every route the server answers with the `*_ENDPOINT` settings
        /// `setting`, as (method, path).
        #[cfg_attr(not(test), allow(dead_code))]
        pub(crate) fn routes($setting: Endpoints) -> Vec<(&'static str, &'static str)> {
            let mut all = Vec::new();
            $(if routes!(@when $($when)?) {
                $(all.push((stringify!($method), $path));)+
            })+
            all
        }

        /// Adds every route to an app (the server's, or a test's), as the
        /// `*_ENDPOINT` settings have them. `POST /jobs` reads its body
        /// itself, after authenticating (`read_body`); no other route takes
        /// one.
        pub(crate) fn configure(cfg: &mut web::ServiceConfig, $setting: Endpoints) {
            $(if routes!(@when $($when)?) {
                cfg.service(web::resource($path)$(.route(web::$method().to($handler)))+);
            })+
        }
    };
}

/// The settings of the routes only some servers serve.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Endpoints {
    /// `OPENAPI_ENDPOINT`: `GET /openapi.json`.
    pub openapi: Endpoint,
    /// `METRICS_ENDPOINT`: `GET /metrics`.
    pub metrics: Endpoint,
}

routes! { endpoints;
    "/healthz" => { get: async || "ok" },
    "/readyz" => { get: readyz },
    "/status" => { get: status },
    "/jobs" => { post: submit, get: list_jobs },
    "/jobs/{id}" => { get: get_job, delete: delete_job },
    "/openapi.json" if endpoints.openapi.served() => {
        get: async move |req: HttpRequest| openapi_json(&req, endpoints.openapi),
    },
    "/metrics" if endpoints.metrics.served() => {
        get: async move |req: HttpRequest| metrics(&req, endpoints.metrics),
    },
}

/// `GET /metrics`, served unless `METRICS_ENDPOINT=off`: this instance's
/// counters as Prometheus text (`metrics.rs`), with `auth` (the default)
/// for a caller with an API key, with `public` for anyone.
fn metrics(req: &HttpRequest, setting: Endpoint) -> HttpResponse {
    if setting == Endpoint::Auth {
        tri!(authenticate(req));
    }
    HttpResponse::Ok()
        .content_type("text/plain; version=0.0.4; charset=utf-8")
        .body(engine().metrics_text())
}

/// Drain on the signals that stop the server (`SIGTERM`, `SIGINT`,
/// `SIGQUIT`), as ntex receives them: `GET /readyz` answers `503` while
/// the server finishes its requests.
async fn drain_on_signals() {
    use ntex::rt::signals::Signal;
    while let Ok(signals) = ntex::rt::signals::signal().await {
        if signals
            .iter()
            .any(|s| matches!(s, Signal::Term | Signal::Int | Signal::Quit))
        {
            engine().drain();
        }
    }
}

pub async fn serve(listen: &str) -> std::io::Result<()> {
    ntex::rt::spawn_detached(drain_on_signals());
    let cfg = &engine().cfg;
    let endpoints = Endpoints {
        openapi: cfg.openapi_endpoint,
        metrics: cfg.metrics_endpoint,
    };
    web::HttpServer::new(async move |_| web::App::new().configure(|c| configure(c, endpoints)))
        .bind(listen, ntex::SharedCfg::default())?
        .workers(cfg.http_workers)
        .run()
        .await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(body: &str) -> Result<SubmitBody, serde_json::Error> {
        serde_json::from_str(body)
    }

    #[test]
    fn submit_body_takes_callback_fields() {
        let b = parse(r#"{"callback_url": "https://hooks.example.com/x", "callback_events": ["queued", "failed"]}"#)
            .unwrap();
        assert_eq!(
            b.callback_url.as_deref(),
            Some("https://hooks.example.com/x")
        );
        assert_eq!(
            b.callback_events,
            Some(vec![
                crate::job::JobState::Queued,
                crate::job::JobState::Failed
            ])
        );
        let b = parse("{}").unwrap();
        assert!(b.callback_url.is_none() && b.callback_events.is_none());
    }

    fn parts(body: &'static [u8], declared: Option<&str>) -> (HttpRequest, web::types::Payload) {
        let mut req = ntex::web::test::TestRequest::post().payload(body);
        if let Some(len) = declared {
            req = req.header("content-length", len);
        }
        let (req, payload, ()) = req.to_http_parts();
        (req, web::types::Payload(payload))
    }

    #[ntex::test]
    async fn a_body_is_read_up_to_its_limit() {
        let minute = Duration::from_secs(60);
        let (req, payload) = parts(b"0123456789", None);
        assert_eq!(
            read_body(&req, payload, 10, minute).await.unwrap(),
            b"0123456789"
        );
        let (req, payload) = parts(b"0123456789", None);
        let refused = read_body(&req, payload, 9, minute).await.unwrap_err();
        assert_eq!(refused.status(), StatusCode::PAYLOAD_TOO_LARGE);
        // A declared length past the limit is refused before reading.
        let (req, payload) = parts(b"", Some("11"));
        let refused = read_body(&req, payload, 10, minute).await.unwrap_err();
        assert_eq!(refused.status(), StatusCode::PAYLOAD_TOO_LARGE);
    }

    /// Review finding 4: a body that stopped coming was waited for forever;
    /// 40 such held ~330 MB with all their connections open. It has a
    /// deadline now. (Before: `while let Some(chunk) = payload.recv().await`
    /// alone.)
    #[ntex::test]
    async fn r4_a_body_that_stops_coming_is_cut_off() {
        use futures_util::StreamExt;
        let first = futures_util::stream::once(async {
            Ok::<_, ntex::http::error::PayloadError>(ntex::util::Bytes::from_static(b"{\"params\""))
        });
        let stalled: ntex::http::PayloadStream =
            Box::pin(first.chain(futures_util::stream::pending()));
        let (req, _, ()) = ntex::web::test::TestRequest::post().to_http_parts();
        let payload = web::types::Payload(ntex::http::Payload::from(stalled));
        let started = std::time::Instant::now();
        let refused = read_body(&req, payload, 1 << 20, Duration::from_millis(500))
            .await
            .unwrap_err();
        assert_eq!(refused.status(), StatusCode::REQUEST_TIMEOUT);
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "{:?}",
            started.elapsed()
        );
    }

    /// Review finding 4: bodies in flight are bounded: a tenant has its own
    /// room for one body at the limit, then its share of the shared room
    /// (here 4 limits among 2 tenants: 2 each); room comes back when a submit
    /// is answered.
    #[test]
    fn r4_body_bytes_in_flight_are_bounded() {
        let full = 8 * 1024 * 1024;
        let budget = BodyBudget::new(full, 2);
        let held: Vec<_> = (0..3)
            .map(|_| {
                budget
                    .take("a", full)
                    .expect("a's own room, then its share")
            })
            .collect();
        assert!(
            held[0]._held.len() == 1 && held[2]._held.len() == 2,
            "own, then shared"
        );
        assert!(
            budget.take("a", full).is_none(),
            "past a's own room and its share"
        );
        assert!(budget.take("a", 1).is_none());
        drop(held);
        // Small bodies share the room: sixteen of 1/16 each in its own.
        let small: Vec<_> = (0..48).map(|_| budget.take("a", full / 16)).collect();
        assert!(small.iter().all(Option::is_some));
        assert!(budget.take("a", full / 16).is_none());
    }

    /// Review N3: four tenants each holding one body at the limit took all
    /// of the room in flight, and every other tenant's submit was a 503
    /// until their bodies' deadline. Each tenant has a room of its own, and
    /// the shared room stays bounded.
    #[test]
    fn n3_no_group_of_tenants_can_deny_another_s_submit() {
        let full = 8 * 1024 * 1024;
        let budget = BodyBudget::new(full, 5);
        // Four tenants take all they can: their own rooms, then their
        // shares (4 limits / 5: six bodies of an eighth of the limit each).
        let mut held = Vec::new();
        for t in ["a", "b", "c", "d"] {
            held.push(budget.take(t, full).expect("its own room"));
            while let Some(r) = budget.take(t, full / 8) {
                held.push(r);
            }
        }
        let shared_held = held.iter().filter(|r| r._held.len() == 2).count();
        assert_eq!(shared_held, 4 * 6);
        // The fifth tenant still submits, a body at the limit.
        assert!(
            budget.take("e", full).is_some(),
            "a fifth tenant was denied"
        );
    }

    /// The largest body the defaults allow fits the body limit: the most
    /// params, inputs and outputs, every name and every URL as long as a
    /// submit allows (`fetch::MAX_NAME_BYTES`, `fetch::MAX_URL_BYTES`: the
    /// one source of both), and the most part URLs, with each multipart
    /// output's completion and abort URLs.
    #[test]
    fn the_body_limit_holds_the_largest_submit() {
        let s3 = crate::testutil::FakeS3::start();
        let mut cfg =
            crate::testutil::config(&s3, std::path::Path::new("/nonexistent"), "true", None);
        (cfg.max_params_bytes, cfg.max_inputs, cfg.max_output_parts) = (65_536, 16, 1000);
        let url = |n: usize| {
            let head = format!("https://store.example.com/{n}/");
            format!(
                "{head}{}",
                "a".repeat(crate::fetch::MAX_URL_BYTES - head.len())
            )
        };
        let name = |kind: &str, n: usize| {
            let head = format!("{kind}-{n}-");
            format!(
                "{head}{}",
                "n".repeat(crate::fetch::MAX_NAME_BYTES - head.len())
            )
        };
        let params = serde_json::json!({ "p": "x".repeat(cfg.max_params_bytes - 8) });
        assert_eq!(
            serde_json::to_vec(&params).unwrap().len(),
            cfg.max_params_bytes
        );
        let inputs: Vec<_> = (0..16)
            .map(|n| serde_json::json!({"name": name("input", n), "url": url(n)}))
            .collect();
        let outputs: Vec<_> = (0..16)
            .map(|n| {
                let part_urls: Vec<String> = (0..1000 / 16 + usize::from(n < 1000 % 16))
                    .map(url)
                    .collect();
                serde_json::json!({"name": name("output", n), "multipart": {
                    "part_size": 5_368_709_120u64, "part_urls": part_urls,
                    "complete_url": url(n), "abort_url": url(n)}})
            })
            .collect();
        let body = serde_json::json!({
            "params": params, "inputs": inputs, "outputs": outputs,
            "callback_url": url(0)[..2048].to_string(),
            "callback_events": ["queued", "running", "uploading", "succeeded", "failed", "cancelled"],
            "timeout_secs": u64::MAX,
        });
        // Every label as long as it may be, as JSON may write it at its
        // longest: each key character escaped, each value character an
        // escaped surrogate pair (as Python's `json.dumps` writes 😀).
        let mut body = serde_json::to_vec(&body).unwrap();
        let labels: Vec<String> = (0..crate::labels::MAX_LABELS)
            .map(|i| {
                let key: String = format!("{i:0>63}")
                    .chars()
                    .map(|c| format!("\\u{:04x}", c as u32))
                    .collect();
                format!(
                    "\"{key}\":\"{}\"",
                    "\\ud83d\\ude00".repeat(crate::labels::MAX_VALUE)
                )
            })
            .collect();
        body.pop();
        body.extend_from_slice(format!(",\"labels\":{{{}}}}}", labels.join(",")).as_bytes());
        let limit = body_limit(&cfg);
        eprintln!("the largest submit: {} bytes, limit {limit}", body.len());
        assert!(body.len() <= limit, "{} > {limit}", body.len());
        let parsed: SubmitBody = serde_json::from_slice(&body).unwrap();
        let labels = crate::labels::parse(parsed.labels.clone()).expect("valid labels");
        assert!(
            labels
                .values()
                .all(|v| v == &"😀".repeat(crate::labels::MAX_VALUE))
        );
        let parts: usize = parsed
            .outputs
            .iter()
            .map(|o| o.multipart.as_ref().unwrap().part_urls.len())
            .sum();
        assert_eq!(parts, 1000);
    }

    #[test]
    fn a_misspelled_multipart_field_is_a_parse_error() {
        let ok = r#"{"outputs": [{"name": "a", "multipart": {"part_size": 5242880,
            "part_urls": ["https://s.example.com/1"], "complete_url": "https://s.example.com/c"}}]}"#;
        assert!(parse(ok).unwrap().outputs[0].multipart.is_some());
        let typo = ok.replace("complete_url\": \"https://s.example.com/c\"",
            "complete_url\": \"https://s.example.com/c\", \"abort_urls\": \"https://s.example.com/x\"");
        let e = parse(&typo).err().expect("an unknown field");
        assert!(e.to_string().contains("unknown field `abort_urls`"), "{e}");
    }

    #[test]
    fn an_unknown_callback_state_is_a_parse_error() {
        // `submit` turns any parse error into a 400 with the message.
        let e = parse(r#"{"callback_url": "https://h.example.com", "callback_events": ["done"]}"#)
            .err()
            .expect("unknown state");
        assert!(e.to_string().contains("unknown variant `done`"), "{e}");
        assert!(parse(r#"{"callback_events": "succeeded"}"#).is_err());
        assert!(parse(r#"{"callback": "https://h.example.com"}"#).is_err());
    }

    #[test]
    fn the_error_and_cancel_bodies_are_their_json() {
        let error = serde_json::to_value(ErrorBody {
            error: "job not found",
            failure: None,
        })
        .unwrap();
        assert_eq!(error, serde_json::json!({ "error": "job not found" }));
        let refusal = crate::failure::Refusal::TimeoutSecs;
        let error = serde_json::to_value(ErrorBody {
            error: "timeout_secs must be 1 to 60",
            failure: Some(refusal.summary()),
        })
        .unwrap();
        assert_eq!(
            error,
            serde_json::json!({ "error": "timeout_secs must be 1 to 60", "failure": {
                "by": "jobcell", "code": "jobcell.submit.timeout_secs", "retryable": false } })
        );
        let cancel = serde_json::to_value(CancelView {
            status: CancelStatus::Cancelling,
        })
        .unwrap();
        assert_eq!(cancel, serde_json::json!({ "status": "cancelling" }));
    }
}
