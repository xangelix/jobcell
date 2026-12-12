//! HTTP API (ntex). Handlers only do auth/parsing; all I/O runs on the engine's
//! tokio runtime (ntex workers are single-threaded runtimes of their own).
//!
//! ```text
//! GET    /healthz                     no auth
//! GET    /status                       -> capacity (slots, running, queued)
//! POST   /jobs   {"params": <any json>, "inputs": [{"name", "url"}],
//!                 "outputs": [{"name", "url"} | {"name", "multipart": {"part_size", "part_urls",
//!                 "complete_url", "abort_url"}}],
//!                 "callback_url": "https://…", "callback_events": ["succeeded", …]}
//!                [Idempotency-Key: <key>]  -> 202 job (200 if the key replayed a job)
//! GET    /jobs                         -> [job]   (no download URLs)
//! GET    /jobs/{id}?wait=<secs>        -> job     (long-poll; presigned URLs when done)
//! DELETE /jobs/{id}                    -> cancel if running, delete results if finished
//! ```

use std::future::Future;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use ntex::http::StatusCode;
use ntex::web::{self, HttpRequest, HttpResponse};
use serde::Deserialize;

use crate::config::hash_key;
use crate::engine::{CancelResult, Engine, EngineError, Submission};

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

fn err(status: StatusCode, msg: &str) -> HttpResponse {
    HttpResponse::builder(status).json(&serde_json::json!({ "error": msg }))
}

fn error_response(e: EngineError) -> HttpResponse {
    match e {
        EngineError::NotFound => err(StatusCode::NOT_FOUND, "job not found"),
        EngineError::BadRequest(msg) => err(StatusCode::BAD_REQUEST, &msg),
        EngineError::Conflict(msg) => err(StatusCode::CONFLICT, &msg),
        EngineError::QueueFull => {
            let mut r = err(StatusCode::SERVICE_UNAVAILABLE, "queue full, retry later");
            r.headers_mut().insert(
                ntex::http::header::RETRY_AFTER,
                ntex::http::header::HeaderValue::from_static("60"),
            );
            r
        }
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

fn wait_param(req: &HttpRequest) -> Duration {
    let secs = req
        .query_string()
        .split('&')
        .find_map(|kv| kv.strip_prefix("wait="))
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0);
    Duration::from_secs(secs).min(engine().cfg.max_wait)
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct SubmitBody {
    #[serde(default)]
    params: serde_json::Value,
    /// Files to fetch into `$JOB_INPUT_DIR` before the job runs.
    #[serde(default)]
    inputs: Vec<crate::job::Input>,
    /// Results to upload to these URLs instead of the server's bucket.
    #[serde(default)]
    outputs: Vec<crate::job::Output>,
    /// Where to POST webhooks (see `webhook.rs`).
    #[serde(default)]
    callback_url: Option<String>,
    /// The states to notify on (default: the terminal ones). An unknown state
    /// fails parsing, so it is a 400.
    #[serde(default)]
    callback_events: Option<Vec<crate::job::JobState>>,
}

impl From<SubmitBody> for Submission {
    fn from(b: SubmitBody) -> Self {
        Submission {
            params: b.params,
            inputs: b.inputs,
            outputs: b.outputs,
            callback_url: b.callback_url,
            callback_events: b.callback_events,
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

/// The most a `POST /jobs` body may hold: params plus headroom for the
/// envelope, 8 KiB for each input and output URL (presigned URLs run to a
/// couple of KB), as much for each of an output's part URLs and for the
/// completion and abort URLs that stand in for its `url`, and the webhook
/// fields. With the defaults, about 8.6 MB.
fn body_limit(cfg: &crate::config::Config) -> usize {
    const URL: usize = 8192;
    cfg.max_params_bytes
        + 4096
        + cfg.max_inputs * 2 * URL
        + (cfg.max_output_parts + cfg.max_inputs) * URL
        + crate::webhook::MAX_URL_BYTES
        + 512
}

/// The request's body, at most `limit` bytes (`413` past it). Read only once
/// the caller is authenticated, so no one without a key makes the server
/// hold a body.
async fn read_body(
    req: &HttpRequest,
    mut payload: web::types::Payload,
    limit: usize,
) -> Result<Vec<u8>, HttpResponse> {
    let too_large = || {
        err(
            StatusCode::PAYLOAD_TOO_LARGE,
            &format!("the body is larger than {limit} bytes"),
        )
    };
    let declared = req
        .headers()
        .get(ntex::http::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<usize>().ok());
    if declared.is_some_and(|n| n > limit) {
        return Err(too_large());
    }
    let mut body = Vec::new();
    while let Some(chunk) = payload.recv().await {
        let chunk =
            chunk.map_err(|e| err(StatusCode::BAD_REQUEST, &format!("reading the body: {e}")))?;
        if body.len() + chunk.len() > limit {
            return Err(too_large());
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

async fn submit(req: HttpRequest, payload: web::types::Payload) -> HttpResponse {
    let tenant = tri!(authenticate(&req));
    let body = tri!(read_body(&req, payload, body_limit(&engine().cfg)).await);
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
    let eng = engine().clone();
    let submitted =
        tri!(on_engine(async move { eng.submit(&tenant, parsed.into(), key).await }).await);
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

async fn status(req: HttpRequest) -> HttpResponse {
    tri!(authenticate(&req));
    HttpResponse::Ok().json(&engine().status())
}

async fn get_job(req: HttpRequest) -> HttpResponse {
    let tenant = tri!(authenticate(&req));
    let id = tri!(job_id(&req));
    let wait = wait_param(&req);
    let eng = engine().clone();
    let view = tri!(on_engine(async move { eng.get(&tenant, &id, wait).await }).await);
    HttpResponse::Ok().json(&view)
}

async fn list_jobs(req: HttpRequest) -> HttpResponse {
    let tenant = tri!(authenticate(&req));
    let eng = engine().clone();
    let jobs = tri!(on_engine(async move { eng.list(&tenant).await }).await);
    HttpResponse::Ok().json(&jobs)
}

async fn delete_job(req: HttpRequest) -> HttpResponse {
    let tenant = tri!(authenticate(&req));
    let id = tri!(job_id(&req));
    let eng = engine().clone();
    match tri!(on_engine(async move { eng.cancel(&tenant, &id).await }).await) {
        CancelResult::Cancelling => HttpResponse::builder(StatusCode::ACCEPTED)
            .json(&serde_json::json!({ "status": "cancelling" })),
        CancelResult::Deleted => HttpResponse::NoContent().build(),
    }
}

pub async fn serve(listen: &str) -> std::io::Result<()> {
    let cfg = &engine().cfg;
    web::HttpServer::new(async move |_| {
        // `POST /jobs` reads its body itself, after authenticating
        // (`read_body`); no other route takes one.
        web::App::new()
            .service(web::resource("/healthz").route(web::get().to(async || "ok")))
            .service(web::resource("/status").route(web::get().to(status)))
            .service(
                web::resource("/jobs")
                    .route(web::post().to(submit))
                    .route(web::get().to(list_jobs)),
            )
            .service(
                web::resource("/jobs/{id}")
                    .route(web::get().to(get_job))
                    .route(web::delete().to(delete_job)),
            )
    })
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

    #[tokio::test]
    async fn a_body_is_read_up_to_its_limit() {
        let (req, payload) = parts(b"0123456789", None);
        assert_eq!(read_body(&req, payload, 10).await.unwrap(), b"0123456789");
        let (req, payload) = parts(b"0123456789", None);
        let refused = read_body(&req, payload, 9).await.unwrap_err();
        assert_eq!(refused.status(), StatusCode::PAYLOAD_TOO_LARGE);
        // A declared length past the limit is refused before reading.
        let (req, payload) = parts(b"", Some("11"));
        let refused = read_body(&req, payload, 10).await.unwrap_err();
        assert_eq!(refused.status(), StatusCode::PAYLOAD_TOO_LARGE);
    }

    /// The largest body the defaults allow fits the body limit: the most
    /// params, inputs and outputs, every URL 8,000 bytes, and the most part
    /// URLs, with each multipart output's completion and abort URLs.
    #[test]
    fn the_body_limit_holds_the_largest_submit() {
        let s3 = crate::testutil::FakeS3::start();
        let mut cfg =
            crate::testutil::config(&s3, std::path::Path::new("/nonexistent"), "true", None);
        (cfg.max_params_bytes, cfg.max_inputs, cfg.max_output_parts) = (65_536, 16, 1000);
        let url = |n: usize| format!("https://store.example.com/{n}/{}", "a".repeat(7960));
        let params = serde_json::json!({ "p": "x".repeat(cfg.max_params_bytes - 8) });
        assert_eq!(
            serde_json::to_vec(&params).unwrap().len(),
            cfg.max_params_bytes
        );
        let inputs: Vec<_> = (0..16)
            .map(|n| serde_json::json!({"name": format!("input-{n}.bin"), "url": url(n)}))
            .collect();
        let outputs: Vec<_> = (0..16)
            .map(|n| {
                let part_urls: Vec<String> = (0..1000 / 16 + usize::from(n < 1000 % 16))
                    .map(url)
                    .collect();
                serde_json::json!({"name": format!("output-{n}.bin"), "multipart": {
                    "part_size": 5_368_709_120u64, "part_urls": part_urls,
                    "complete_url": url(n), "abort_url": url(n)}})
            })
            .collect();
        let body = serde_json::json!({
            "params": params, "inputs": inputs, "outputs": outputs,
            "callback_url": url(0)[..2048].to_string(),
            "callback_events": ["queued", "running", "uploading", "succeeded", "failed", "cancelled"],
        });
        let body = serde_json::to_vec(&body).unwrap();
        let limit = body_limit(&cfg);
        eprintln!("the largest submit: {} bytes, limit {limit}", body.len());
        assert!(body.len() <= limit, "{} > {limit}", body.len());
        let parsed: SubmitBody = serde_json::from_slice(&body).unwrap();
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
}
