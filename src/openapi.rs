//! The HTTP API's OpenAPI 3.1 document, `openapi.json` at the crate root.
//!
//! Built in tests only: the schemas come from the API's own types
//! (schemars, a dev-dependency), and the paths, parameters, responses and
//! security are written here. The server serves the committed file as it
//! is (`GET /openapi.json`, built into the binary). Three checks keep the
//! document true:
//!
//! - [`the_committed_document_is_current`]: `openapi.json` is exactly what
//!   this module builds. `JOBCELL_WRITE_OPENAPI=1 cargo test openapi`
//!   rewrites it.
//! - [`the_routes_are_the_documented_operations`]: the router's routes
//!   ([`crate::http::routes`], from the same table as the router itself) are
//!   exactly the document's operations, both ways, with each pair of
//!   `OPENAPI_ENDPOINT` and `METRICS_ENDPOINT` settings (`off` has no
//!   `GET /openapi.json`, or no `GET /metrics`).
//! - `contract::the_server_keeps_the_document` (in `openapi/contract.rs`):
//!   a run through the API, on the real router and engine, in which every
//!   answer's status, headers and body must be ones the document declares
//!   for its operation, every accepted request must match its schema, every
//!   webhook must match the document's, and every declared status must be
//!   seen (but the few `UNSEEN` names, each with its reason). In it,
//!   `GET /openapi.json` must serve the committed file byte for byte, with
//!   each `OPENAPI_ENDPOINT` setting.

mod contract;

use schemars::generate::{SchemaGenerator, SchemaSettings};
use schemars::transform::RecursiveTransform;
use schemars::{JsonSchema, Schema};
use serde_json::{Map, Value, json};

use crate::http::{CancelView, ErrorBody, SubmitBody};
use crate::job::{JobPage, JobView, ReadyView, StatusView};

/// Where the committed document lives.
const PATH: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/openapi.json");

/// The schemas: requests as they are read, responses as they are written.
struct Schemas {
    request: SchemaGenerator,
    response: SchemaGenerator,
}

impl Schemas {
    fn new() -> Self {
        let settings = || {
            SchemaSettings::draft2020_12()
                .with(|s| {
                    s.definitions_path = "/components/schemas".into();
                    s.meta_schema = None;
                })
                .with_transform(RecursiveTransform(join_lines as fn(&mut Schema)))
        };
        Schemas {
            request: settings().for_deserialize().into_generator(),
            response: settings().for_serialize().into_generator(),
        }
    }

    fn request<T: JsonSchema>(&mut self) -> Value {
        self.request.subschema_for::<T>().to_value()
    }

    fn response<T: JsonSchema>(&mut self) -> Value {
        self.response.subschema_for::<T>().to_value()
    }

    /// Every named schema. A type both read and written has one schema,
    /// the same either way (or this panics).
    fn components(mut self) -> Map<String, Value> {
        let mut all = self.request.take_definitions(true);
        for (name, schema) in self.response.take_definitions(true) {
            match all.get(&name) {
                Some(other) if *other != schema => {
                    panic!("{name} is read and written with different schemas")
                }
                _ => {
                    all.insert(name, schema);
                }
            }
        }
        all.sort_keys();
        all
    }
}

/// A description from a doc comment, its wrapped lines joined: in
/// Markdown a single line break is a space, so it renders the same, and the
/// document reads as it renders. A blank line (a new paragraph) stays, and
/// so does every line break of a paragraph with a list, a table, a heading
/// or code in it.
fn join_lines(schema: &mut Schema) {
    let Some(Value::String(text)) = schema.get_mut("description") else {
        return;
    };
    let block = |line: &str| {
        ["- ", "* ", "+ ", "|", "#", "```", "    "]
            .iter()
            .any(|p| line.starts_with(p))
            || line
                .split_once(". ")
                .is_some_and(|(n, _)| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
    };
    *text = text
        .split("\n\n")
        .map(|para| {
            if para.lines().any(block) {
                para.to_string()
            } else {
                para.lines().map(str::trim).collect::<Vec<_>>().join(" ")
            }
        })
        .collect::<Vec<_>>()
        .join("\n\n");
}

fn json_body(schema: Value) -> Value {
    json!({ "application/json": { "schema": schema } })
}

fn error(description: &str) -> Value {
    json!({
        "description": description,
        "content": json_body(json!({ "$ref": "#/components/schemas/Error" })),
    })
}

/// The shared error responses `codes`, by reference.
fn errors(codes: &[&str]) -> Map<String, Value> {
    codes
        .iter()
        .map(|c| {
            (
                c.to_string(),
                json!({ "$ref": format!("#/components/responses/{c}") }),
            )
        })
        .collect()
}

/// `responses` and `more` together, by status.
fn with(mut responses: Map<String, Value>, more: Value) -> Value {
    let Value::Object(more) = more else {
        unreachable!("responses are an object")
    };
    responses.extend(more);
    let mut sorted: Vec<_> = responses.into_iter().collect();
    sorted.sort_by(|a, b| a.0.cmp(&b.0));
    Value::Object(sorted.into_iter().collect())
}

fn submit(s: &mut Schemas) -> Value {
    let job = s.response::<JobView>();
    json!({
        "operationId": "submitJob",
        "summary": "Submit a job",
        "description": "Queues a job. Every field of the body is optional, and an empty \
            body is the same as `{}`. The body is read only once the request is \
            authenticated, must arrive within 60 s, and is at most a limit reckoned from \
            `MAX_PARAMS_BYTES`, `MAX_INPUTS` and `MAX_OUTPUT_PARTS` (about 8.7 MB with \
            the defaults).",
        "parameters": [
            {
                "name": "Idempotency-Key",
                "in": "header",
                "required": false,
                "description": "Makes retries safe: while a job submitted with the same key \
                    is queued, running or succeeded (and not expired), that job is returned \
                    (`200`) instead of starting another. Reusing a key for a different \
                    request (other `params`, input or output names, `callback_events`, \
                    `timeout_secs` or `labels`) is a `409`. Keys are per tenant and per \
                    instance.",
                "schema": { "type": "string", "minLength": 1, "maxLength": 255 },
            },
            {
                "name": "traceparent",
                "in": "header",
                "required": false,
                "description": "A W3C Trace Context `traceparent`, kept with the job: its \
                    command gets it as `TRACEPARENT` (a worker, in its request), its webhooks \
                    send it, and the server's log lines for the job name its trace id. One \
                    that isn't valid is ignored, as the recommendation says (the job has no \
                    trace context), never refused.",
                "schema": { "type": "string", "pattern": TRACEPARENT_PATTERN },
            },
            {
                "name": "tracestate",
                "in": "header",
                "required": false,
                "description": "The W3C Trace Context `tracestate` that goes with \
                    `traceparent` (at most 512 characters, 32 members): the command's \
                    `TRACESTATE`, and sent with the webhooks. Ignored without a valid \
                    `traceparent`, or if it isn't valid itself.",
                "schema": { "type": "string", "maxLength": crate::trace::MAX_TRACESTATE },
            },
        ],
        "requestBody": {
            "required": false,
            "content": { "application/json": {
                "schema": s.request::<SubmitBody>(),
                "examples": {
                    "params": { "value": { "params": { "size_mb": 100, "files": 3 } } },
                    "files": { "value": {
                        "params": { "lang": "en" },
                        "inputs": [{ "name": "audio.flac", "url": "https://store.example.com/in/audio.flac?X-Amz-Signature=…" }],
                        "outputs": [{ "name": "clip.mp4", "url": "https://store.example.com/out/clip.mp4?X-Amz-Signature=…" }],
                    } },
                    "multipart": { "value": { "outputs": [{ "name": "image.raw", "multipart": {
                        "part_size": 536_870_912,
                        "part_urls": ["https://store.example.com/image.raw?partNumber=1&uploadId=…"],
                        "complete_url": "https://store.example.com/image.raw?uploadId=…",
                        "abort_url": "https://store.example.com/image.raw?uploadId=…",
                    } }] } },
                    "webhook": { "value": {
                        "params": {},
                        "callback_url": "https://hooks.example.com/jobcell",
                        "callback_events": ["running", "succeeded", "failed"],
                    } },
                    "labels": { "value": {
                        "params": { "lang": "en" },
                        "labels": { "customer": "acme-7", "pipeline.stage": "asr" },
                        "timeout_secs": 3600,
                    } },
                },
            } },
        },
        "responses": with(errors(&["400", "401", "408", "409", "413", "429", "500", "502", "503"]), json!({
            "202": { "description": "Accepted: the job, queued. With a `callback_url`, it \
                carries the job's `callback_secret`, which no later call shows again.",
                "content": json_body(job.clone()) },
            "200": {
                "description": "An idempotent replay: the job first submitted with this \
                    `Idempotency-Key` (and its `callback_secret`, if it has one).",
                "headers": { "Idempotent-Replayed": {
                    "required": true,
                    "schema": { "type": "string", "const": "true" },
                } },
                "content": json_body(job),
            },
        })),
    })
}

fn list(s: &mut Schemas) -> Value {
    let query = |name: &str, description: &str, schema: Value| {
        json!({ "name": name, "in": "query", "required": false,
                "description": description, "schema": schema })
    };
    let state = s.response::<crate::job::JobState>();
    json!({
        "operationId": "listJobs",
        "summary": "List the caller's jobs",
        "description": "The caller's unexpired jobs that match the filters, newest first \
            (by id: the order they were created in), without presigned URLs. Without \
            `limit`, every one of them, in an array, as before; with it, a page \
            (`JobPage`), whose `next_cursor` gives the next. A job created after the first \
            page is never on a later one, and one that expires or is deleted meanwhile only \
            leaves its page shorter: every job there throughout is listed once.",
        "parameters": [
            {
                "name": "state", "in": "query", "required": false,
                "style": "form", "explode": false,
                "description": "Only jobs in one of these states, comma-separated (or the \
                    parameter repeated).",
                "schema": { "type": "array", "items": state },
            },
            query("created_after", "Only jobs created after this (unix seconds, \
                exclusive).", json!({ "type": "integer", "minimum": 0 })),
            query("created_before", "Only jobs created before this (unix seconds, \
                exclusive).", json!({ "type": "integer", "minimum": 0 })),
            {
                "name": "label", "in": "query", "required": false,
                "style": "form", "explode": true,
                "description": "Only jobs with this label, `key:value`; repeated, jobs \
                    with every one of them.",
                "schema": { "type": "array", "items": {
                    "type": "string", "pattern": "^[a-z0-9_.-]{1,63}:",
                } },
            },
            query("limit", "A page of at most this many jobs, rather than every one.",
                json!({ "type": "integer", "minimum": 1, "maximum": crate::listing::MAX_LIMIT })),
            query("cursor", "The page after the last: the previous page's `next_cursor`, \
                as it is (with `limit`, and the same filters). One that isn't in the form the \
                server gives is a `400` (`jobcell.query.cursor`).", json!({ "type": "string" })),
        ],
        "responses": with(errors(&["400", "401", "500", "502"]), json!({
            "200": {
                "description": "The jobs: an array without `limit`, a page with it.",
                "content": json_body(json!({ "oneOf": [
                    { "type": "array", "items": s.response::<JobView>() },
                    s.response::<JobPage>(),
                ] })),
            },
        })),
    })
}

fn get(s: &mut Schemas) -> Value {
    json!({
        "operationId": "getJob",
        "summary": "Get a job, long-polling for a change",
        "description": "A job still in progress is held for up to `wait` seconds \
            (capped at `MAX_WAIT_SECS`) until its state changes, or, with `wake=progress`, \
            its state or its progress. A succeeded job has presigned `files[].url`, minted \
            on every call and valid until `urls_expire_at`; a failed one has `error`, and \
            `failure` when it has one.",
        "parameters": [
            { "$ref": "#/components/parameters/JobId" },
            {
                "name": "wait",
                "in": "query",
                "required": false,
                "description": "Seconds to long-poll for a state change (default 0: answer \
                    at once).",
                "schema": { "type": "integer", "minimum": 0, "default": 0 },
            },
            {
                "name": "wake",
                "in": "query",
                "required": false,
                "description": "What ends the long-poll: `state` (the default), a change of \
                    the job's state; or `progress`, a change of its state or of its progress \
                    (`progress_updated_at` moves). Any other value is a `400` \
                    (`jobcell.query.invalid`).",
                "schema": { "type": "string", "enum": ["state", "progress"], "default": "state" },
            },
        ],
        "responses": with(errors(&["400", "401", "404", "500", "502"]), json!({
            "200": { "description": "The job.", "content": json_body(s.response::<JobView>()) },
        })),
    })
}

fn delete(s: &mut Schemas) -> Value {
    json!({
        "operationId": "deleteJob",
        "summary": "Cancel a job, or delete a finished one's results",
        "parameters": [{ "$ref": "#/components/parameters/JobId" }],
        "responses": with(errors(&["401", "404", "500", "502"]), json!({
            "202": {
                "description": "The job was queued or running: it is being stopped and \
                    deleted, and ends cancelled.",
                "content": json_body(s.response::<CancelView>()),
            },
            "204": { "description": "The job had finished: its results are deleted." },
        })),
    })
}

fn status(s: &mut Schemas) -> Value {
    json!({
        "operationId": "getStatus",
        "summary": "This instance's capacity",
        "description": "For clients choosing the least busy of several instances.",
        "responses": with(errors(&["401"]), json!({
            "200": { "description": "Capacity.", "content": json_body(s.response::<StatusView>()) },
        })),
    })
}

fn openapi_json() -> Value {
    json!({
        "operationId": "getOpenApiDocument",
        "summary": "This document",
        "description": "`openapi.json` as committed, built into the server. The server's \
            `OPENAPI_ENDPOINT` says who may get it: callers with an API key (`auth`, the \
            default), anyone (`public`: no key is needed, and a key sent is not checked), \
            or no one (`off`).",
        "responses": with(errors(&["401"]), json!({
            "200": {
                "description": "This document.",
                "content": json_body(json!({ "type": "object" })),
            },
            "404": { "description": "`OPENAPI_ENDPOINT=off`: the server has no such path, \
                and answers as it does any path it doesn't know (no body)." },
        })),
    })
}

fn metrics() -> Value {
    json!({
        "operationId": "getMetrics",
        "summary": "This instance's metrics",
        "description": "Its counters, in the Prometheus text format (0.0.4): the queue's \
            depth, the jobs running and the slots; jobs submitted, refused for want of room \
            (by refusal code), finished (by state) and failed (by failure code: jobcell's \
            own, `job` for any a job gave, `none`); how long jobs waited, ran and uploaded \
            (histograms); webhook attempts (by result) and deliveries (delivered, failed); \
            input and output bytes. No label holds a job's id, tenant or labels, or a code a \
            job gave. The server's `METRICS_ENDPOINT` says who may get it: callers with an \
            API key (`auth`, the default), anyone (`public`: no key is needed, and a key sent \
            is not checked), or no one (`off`).",
        "responses": with(errors(&["401"]), json!({
            "200": {
                "description": "The metrics.",
                "content": { "text/plain": { "schema": { "type": "string" } } },
            },
            "404": { "description": "`METRICS_ENDPOINT=off`: the server has no such path, \
                and answers as it does any path it doesn't know (no body)." },
        })),
    })
}

/// A `traceparent`: version 00, or a later one (that may go on after a
/// `-`); lowercase hex.
const TRACEPARENT_PATTERN: &str = "^[0-9a-f]{2}-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}(-.*)?$";

fn webhook(s: &mut Schemas) -> Value {
    let header = |name: &str, description: &str| {
        json!({ "name": name, "in": "header", "required": true,
                "description": description, "schema": { "type": "string" } })
    };
    let optional = |name: &str, description: &str| {
        json!({ "name": name, "in": "header", "required": false,
                "description": description, "schema": { "type": "string" } })
    };
    json!({ "post": {
        "operationId": "jobStateChanged",
        "summary": "A job reached a state listed in its `callback_events`",
        "description": "Sent to the job's `callback_url`, signed as Standard Webhooks \
            specifies, with the job's `callback_secret`. Delivery is at least once: dedupe by \
            `webhook-id`. Treat a delivery as a cue to `GET /jobs/{id}`, which stays the \
            source of truth.",
        "security": [],
        "parameters": [
            header("webhook-id", "`msg_` + the job id with its `.` turned into `_` + `_` + \
                the state: the same on every attempt."),
            header("webhook-timestamp", "When this attempt was made (unix seconds)."),
            header("webhook-signature", "`v1,<base64 HMAC-SHA256>` of \
                `{webhook-id}.{webhook-timestamp}.{body}`; during a key rotation, two of \
                them, space-separated."),
            optional("traceparent", "The job's W3C trace context, as its submit gave it \
                (not signed), if it gave a valid one."),
            optional("tracestate", "With `traceparent`, the submit's `tracestate`, if it \
                gave a valid one."),
        ],
        "requestBody": { "required": true,
            "content": json_body(s.response::<crate::webhook::Envelope<'static>>()) },
        "responses": {
            "2XX": { "description": "Delivered." },
            "410": { "description": "Stop: this delivery and every later one for the job \
                fail, and nothing more is sent." },
            "default": { "description": "Anything else (another status, a redirect, a \
                timeout) is retried, with exponential backoff, up to `CALLBACK_MAX_ATTEMPTS` \
                attempts or `CALLBACK_MAX_AGE_SECS`." },
        },
    } })
}

/// The document.
pub fn document() -> Value {
    let mut s = Schemas::new();
    let paths = json!({
        "/healthz": { "get": {
            "operationId": "healthz",
            "summary": "Liveness",
            "security": [],
            "responses": { "200": { "description": "Alive.", "content": { "text/plain": {
                "schema": { "type": "string", "const": "ok" } } } } },
        } },
        "/readyz": { "get": {
            "operationId": "readyz",
            "summary": "Readiness",
            "description": "Whether this instance can take jobs and finish them now: it isn't \
                draining (told to stop), its scratch dir is there and writable, and its object \
                store takes a write (checked at most once every 10 s, so probes don't load it). \
                Unauthenticated, like `/healthz`, which stays the liveness check.",
            "security": [],
            "responses": {
                "200": { "description": "Ready.", "content": json_body(s.response::<ReadyView>()) },
                "503": { "description": "Not ready, and why.",
                    "content": json_body(s.response::<ReadyView>()) },
            },
        } },
        "/status": { "get": status(&mut s) },
        "/jobs": { "get": list(&mut s), "post": submit(&mut s) },
        "/jobs/{id}": { "get": get(&mut s), "delete": delete(&mut s) },
        "/openapi.json": { "get": openapi_json() },
        "/metrics": { "get": metrics() },
    });
    let webhooks = json!({ "jobStateChanged": webhook(&mut s) });
    // Before the components: every schema named above is in `s` now.
    let error_schema = s.response::<ErrorBody<'static>>();
    debug_assert_eq!(error_schema["$ref"], "#/components/schemas/Error");
    json!({
        "openapi": "3.1.0",
        "info": {
            "title": env!("CARGO_PKG_NAME"),
            "version": env!("CARGO_PKG_VERSION"),
            "summary": env!("CARGO_PKG_DESCRIPTION"),
            "license": {
                "name": env!("CARGO_PKG_LICENSE"),
                "identifier": env!("CARGO_PKG_LICENSE"),
            },
        },
        "security": [{ "apiKey": [] }],
        "paths": paths,
        "webhooks": webhooks,
        "components": {
            "securitySchemes": { "apiKey": {
                "type": "http",
                "scheme": "bearer",
                "description": "An API key from `API_KEYS`: `Authorization: Bearer <key>`. \
                    The key names the tenant; another tenant's job looks exactly like a \
                    missing one (`404`).",
            } },
            "parameters": { "JobId": {
                "name": "id",
                "in": "path",
                "required": true,
                "description": "`{instance}.{uuid}`: the id says which instance owns the job.",
                "schema": { "type": "string" },
                "example": "default.0193f2a4-7c1e-7b3a-9e55-2f0d4c8b6a11",
            } },
            "headers": { "Retry-After": {
                "required": true,
                "description": "Seconds to wait before trying again.",
                "schema": { "type": "string", "pattern": "^[0-9]+$" },
            } },
            "responses": {
                "400": error("A body that isn't valid JSON or doesn't match the schema, or a \
                    submit the server refuses (an input or output URL it won't fetch from, \
                    duplicate names, webhooks off, a bad `Idempotency-Key`, a `timeout_secs` \
                    above `JOB_TIMEOUT_SECS`, `labels` that aren't valid), or a query \
                    parameter that isn't valid. A refusal programs can tell apart has a \
                    `failure` with its code (`jobcell.submit.timeout_secs`, \
                    `jobcell.submit.labels`, `jobcell.query.invalid`, \
                    `jobcell.query.cursor`)."),
                "401": error("No `Authorization: Bearer <key>`, or a key the server doesn't know."),
                "404": error("No such job: never one, another tenant's or instance's, \
                    expired, cancelled or deleted."),
                "408": error("The body didn't arrive within 60 s."),
                "409": error("The `Idempotency-Key` was used for a different request."),
                "413": error("The body is larger than the server's limit."),
                "500": error("An internal error."),
                "502": error("The server's bucket failed."),
                "429": {
                    "description": "The caller's tenant has `MAX_QUEUED_JOBS_PER_TENANT` jobs \
                        waiting for a slot already (`jobcell.queue.tenant_full`). Retry after \
                        `Retry-After`.",
                    "headers": { "Retry-After": { "$ref": "#/components/headers/Retry-After" } },
                    "content": json_body(json!({ "$ref": "#/components/schemas/Error" })),
                },
                "503": {
                    "description": "No room now: the queue is full (`jobcell.queue.full`), too \
                        many submit bodies are in flight, or too many jobs wait for their \
                        webhooks (`jobcell.queue.webhooks_pending`). Retry after `Retry-After`, \
                        or submit to another instance.",
                    "headers": { "Retry-After": { "$ref": "#/components/headers/Retry-After" } },
                    "content": json_body(json!({ "$ref": "#/components/schemas/Error" })),
                },
            },
            "schemas": s.components(),
        },
    })
}

/// The document as committed: pretty, with a final newline.
fn rendered() -> String {
    let mut text = serde_json::to_string_pretty(&document()).expect("the document serializes");
    text.push('\n');
    text
}

#[test]
fn the_committed_document_is_current() {
    let built = rendered();
    if std::env::var_os("JOBCELL_WRITE_OPENAPI").is_some() {
        std::fs::write(PATH, &built).expect("write openapi.json");
        return;
    }
    let committed = std::fs::read_to_string(PATH).unwrap_or_default();
    if committed != built {
        let line = committed
            .lines()
            .zip(built.lines())
            .position(|(a, b)| a != b)
            .unwrap_or(committed.lines().count().min(built.lines().count()));
        panic!(
            "openapi.json is not what the code builds (first difference at line {}):\n  \
             committed: {}\n  built:     {}\n\
             Run `JOBCELL_WRITE_OPENAPI=1 cargo test openapi` and commit openapi.json.",
            line + 1,
            committed.lines().nth(line).unwrap_or("<end>"),
            built.lines().nth(line).unwrap_or("<end>"),
        );
    }
}

/// The document's operations, as (method, path).
fn operations(doc: &Value) -> Vec<(String, String)> {
    let mut ops = Vec::new();
    for (path, item) in doc["paths"].as_object().expect("paths") {
        for method in item.as_object().expect("a path item").keys() {
            if [
                "get", "put", "post", "delete", "patch", "head", "options", "trace",
            ]
            .contains(&method.as_str())
            {
                ops.push((method.clone(), path.clone()));
            }
        }
    }
    ops.sort();
    ops
}

#[test]
fn the_routes_are_the_documented_operations() {
    use crate::config::Endpoint::{Auth, Off, Public};
    let documented = operations(&document());
    // Every pair of settings.
    for openapi in [Auth, Public, Off] {
        for metrics in [Auth, Public, Off] {
            let setting = crate::http::Endpoints { openapi, metrics };
            // A route whose setting is `off` is the one documented operation
            // the router doesn't have.
            let expected: Vec<_> = documented
                .iter()
                .filter(|(m, p)| match (m.as_str(), p.as_str()) {
                    ("get", "/openapi.json") => openapi.served(),
                    ("get", "/metrics") => metrics.served(),
                    _ => true,
                })
                .cloned()
                .collect();
            let mut routed: Vec<(String, String)> = crate::http::routes(setting)
                .iter()
                .map(|(m, p)| (m.to_string(), p.to_string()))
                .collect();
            routed.sort();
            let undocumented: Vec<_> = routed.iter().filter(|r| !expected.contains(r)).collect();
            let unrouted: Vec<_> = expected.iter().filter(|d| !routed.contains(d)).collect();
            assert!(
                undocumented.is_empty() && unrouted.is_empty(),
                "{setting:?}: routes the document doesn't have: {undocumented:?}; operations \
                 the router doesn't have: {unrouted:?}"
            );
        }
    }
}

#[test]
fn a_description_joins_only_wrapped_lines() {
    let mut schema = schemars::json_schema!({
        "description": "One\nsentence.\n\nA list:\n- one\n- two",
    });
    join_lines(&mut schema);
    assert_eq!(
        schema.get("description"),
        Some(&json!("One sentence.\n\nA list:\n- one\n- two"))
    );
}

/// Every example in the document is valid for its schema, and a submit
/// example is one the server's own type reads.
#[test]
fn the_examples_hold() {
    let doc = document();
    let mut spec = contract::Spec::new(doc.clone());
    let body = &doc["paths"]["/jobs"]["post"]["requestBody"]["content"]["application/json"];
    let examples = body["examples"].as_object().expect("submit examples");
    assert!(!examples.is_empty());
    for (name, example) in examples {
        let value = &example["value"];
        spec.validate_at(
            &[
                "paths",
                "/jobs",
                "post",
                "requestBody",
                "content",
                "application/json",
                "schema",
            ],
            value,
        )
        .unwrap_or_else(|e| panic!("submit example {name}: {e}"));
        serde_json::from_value::<SubmitBody>(value.clone())
            .unwrap_or_else(|e| panic!("submit example {name} doesn't parse: {e}"));
    }
    let id = &doc["components"]["parameters"]["JobId"];
    let canonical = crate::job::parse_id("default", id["example"].as_str().unwrap());
    assert_eq!(canonical.as_deref(), id["example"].as_str());
}
