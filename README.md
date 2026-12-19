# jobcell

jobcell is a small job server, built on ntex. It runs long, IO-heavy jobs on local block storage, uploads the results to RustFS (or any S3, through a small built-in SigV4 client), and gives the caller presigned download URLs. There is no database: the bucket holds all persistent state.

It knows nothing about what a job does. A job is a command with a file contract (params and input files in, output files out), so one jobcell image plus one job command makes one service: see [Building a job image](#building-a-job-image).

```
client ──POST /jobs──────▶ jobcell ──fetch inputs──▶ $JOB_INPUT_DIR
       ◀─202 {id}───────      │──spawn──▶ $JOB_COMMAND (cwd on /scratch volume)
                              │                      │ writes files to $JOB_OUTPUT_DIR
       ──GET /jobs/{id}?wait=60 (long-poll)          ▼
       ◀─{state, files:[{url}]}  ◀──── PUT ──────── RustFS (S3)  ◀── client downloads
                                                              via presigned URL
```

## Quick start

```sh
cp .env.example .env          # then change every value
podman compose up -d --build   # or: docker compose up -d --build

KEY=change-me-0123456789abcdef   # alice's key from .env
curl -s -H "Authorization: Bearer $KEY" -d '{"params":{"size_mb":100,"files":3,"sleep":10}}' localhost:8080/jobs
# {"id":"default.7c0f…","state":"queued","queue_position":1,…}

curl -s -H "Authorization: Bearer $KEY" "localhost:8080/jobs/default.7c0f…?wait=60"
# {"state":"succeeded","files":[{"name":"result-1.bin","size":104857600,"url":"http://localhost:9000/jobcell/jobs/default/alice/default.7c0f…/files/result-1.bin?X-Amz-…"}],
#  "log_url":"…","expires_at":…,"urls_expire_at":…}
```

## API

All endpoints except `/healthz` and `/readyz` require `Authorization: Bearer <api key>` (`/openapi.json` and `/metrics` too, unless `OPENAPI_ENDPOINT` or `METRICS_ENDPOINT` is `public`). The API, its webhook included, is described in [`openapi.json`](openapi.json) (OpenAPI 3.1, also served at `GET /openapi.json`; see [OpenAPI document](#openapi-document)).

| Method | Path | Description |
|---|---|---|
| `POST` | `/jobs` | Body `{"params": <any JSON>, "inputs": [{"name": "audio.flac", "url": "https://…"}], "outputs": [{"name": "clip.mp4", "url": "https://…"}], "callback_url": "https://…", "callback_events": ["succeeded", "failed"], "timeout_secs": 3600, "labels": {"env": "prod"}}`, all optional (params max `MAX_PARAMS_BYTES`, at most `MAX_INPUTS` inputs). An output may carry a `multipart` upload instead of its `url`: see [Large outputs](#large-outputs). `timeout_secs` gives the job a timeout of its own, 1 to `JOB_TIMEOUT_SECS` (the timeout of a job without one), shown in its view; above that it is a `400` (see [Refusals](#refusals)). `labels` are the caller's own (see [Labels](#labels)). Returns `202` with the job, or `503` + `Retry-After` when the queue is full, or `429` + `Retry-After` when the caller's tenant has `MAX_QUEUED_JOBS_PER_TENANT` jobs queued (see [Refusals](#refusals)). With an `Idempotency-Key` header, see [Idempotency](#idempotency); with `traceparent` (and `tracestate`), see [Trace context](#trace-context). With a `callback_url`, see [Webhooks](#webhooks): the response carries the job's `callback_secret`. A body must arrive within 60 s. Bodies being read and handled are bounded the way webhook slots are: each tenant has room of its own for one body at the size limit, and a share of room for four more shared by all tenants, so no tenant or group of tenants can keep another from submitting, and all bodies together are at most (tenants + 4) at the limit. One that doesn't fit now is a `503` with `Retry-After`. |
| `GET` | `/jobs/{id}?wait=N` | Job status. If the job is still in progress, `wait` long-polls for up to N seconds (capped at `MAX_WAIT_SECS`) until the state changes; with `&wake=progress`, until the state or the progress changes (`wake=state` is the default; any other value is a `400`). A running job shows its `progress`, and when that last changed (see [Progress](#progress)). Once `succeeded`, the response contains presigned `files[].url`. A `failed` job has `error`, and `failure` when it has one (see [Failures](#failures)). Both have `log_url`. A job with a `callback_url` shows its `callback_events` and each webhook delivery's status under `deliveries`. |
| `GET` | `/status` | This instance's capacity: `{"instance", "slots", "running", "queued", "max_queued"}`. For clients choosing between instances. |
| `GET` | `/jobs` | The caller's unexpired jobs, newest first. No URLs. Filters (`state`, `created_after`, `created_before`, `label`) and pages (`limit`, `cursor`): see [Listing](#listing). |
| `DELETE` | `/jobs/{id}` | Queued or running: kills the job and deletes it (`202`); the job always ends cancelled, whatever it was doing (uploading its results or its log included). Finished: deletes its results now (`204`), and so for a job just being recorded as finished, once it is. |
| `GET` | `/openapi.json` | The API's OpenAPI document: [`openapi.json`](openapi.json) as committed, as `application/json`. Needs a key by default; `OPENAPI_ENDPOINT` makes it public or turns it off (see [OpenAPI document](#openapi-document)). |
| `GET` | `/metrics` | This instance's metrics, as Prometheus text. Needs a key by default; `METRICS_ENDPOINT` makes it public or turns it off (see [Metrics](#metrics)). |
| `GET` | `/healthz` | Liveness. |
| `GET` | `/readyz` | Readiness: `200 {"ready": true}` when the instance can take and finish jobs, `503 {"ready": false, "reason": …}` when it can't. No key needed. See [Readiness](#readiness). |

States: `queued → running → uploading → succeeded | failed`. A cancelled job is deleted, so it becomes `404`.

Job ids are `{instance}.{uuid}`: any id says which instance owns it (see [Several instances](#several-instances)).

**Inputs.** Each input is fetched (`GET`, following redirects) into `$JOB_INPUT_DIR/{name}` when the job starts, before the command runs, and fetched again if the job is re-run after a restart. Typically the URLs are presigned links into the caller's own bucket, so jobcell never holds the caller's credentials. Names match `[A-Za-z0-9._-]` (at most 128) and don't start with a dot, and a URL is at most 8 KiB. A `4xx` fails the job at once (an expired link, a missing object), and so does an address the check below refuses; network errors, `5xx` and `429` are retried. URLs are never returned by the API, and query strings (where presigned signatures live) are stripped from logs and errors, paths cut to 200 bytes. By default, URLs that are or resolve to loopback, private, link-local and other non-public addresses are refused, so a tenant can't make the server fetch from its own network; set `INPUT_ALLOW_PRIVATE=true` when inputs live on a private object store. "Public" means globally reachable in IANA's special-purpose registries: `192.0.0.0/24` (which holds a cloud metadata address) and the other special blocks are not, IPv6 forms that carry an IPv4 address (NAT64 `64:ff9b::/96`, 6to4 `2002::/16`, IPv4-mapped, -compatible and -translated) are judged by that address, and any other IPv6 address must be global unicast (`2000::/3`, minus Teredo, benchmarking and documentation). The check runs on the resolved addresses, and the connection goes to exactly those: `HTTP_PROXY`, `HTTPS_PROXY` and `ALL_PROXY` are ignored, since a proxy would connect past it.

**Outputs.** By default every file the job writes is kept in the server's bucket and served through presigned `files[].url`. A declared output is delivered instead: when the job succeeds, `$JOB_OUTPUT_DIR/{name}` is uploaded with one `PUT` to its `url` (typically presigned into the caller's bucket, at most 5 GiB), or, for anything larger, as the parts of a multipart upload the caller started (`multipart`, up to 5 TiB; see [Large outputs](#large-outputs)), and listed under `delivered` (name, size, and a multipart output's `parts`) rather than `files`. A declared output the job didn't write fails the job. Output URLs follow the same rules as input URLs: same name charset, never returned by the API, non-public addresses refused unless `INPUT_ALLOW_PRIVATE=true`. So a job can read from and write to the caller's storage while the server never holds the caller's credentials.

### Large outputs

An output larger than one `PUT` allows goes into a multipart upload in the caller's bucket. The caller runs `CreateMultipartUpload` itself, presigns the requests the server will make, and sends them instead of the output's `url` (an output has one or the other):

```json
{"name": "image.raw", "multipart": {
  "part_size": 536870912,
  "part_urls": ["https://…?partNumber=1&uploadId=…&X-Amz-Signature=…", "https://…?partNumber=2&…", "…"],
  "complete_url": "https://…?uploadId=…&X-Amz-Signature=…",
  "abort_url": "https://…?uploadId=…&X-Amz-Signature=…"}}
```

- **`part_size`**: every part's size but the last one's, 5 MiB to 5 GiB.
- **`part_urls`**: presigned `UploadPart` (`PUT`) URLs, part 1 first. The server sends exactly `ceil(size / part_size)` parts (one empty part for an empty file), streamed from the file, to the first ones in order, `UPLOAD_CONCURRENCY` at once; spare URLs are never used, so presign as many as the largest output can need. A file that needs more parts than there are URLs fails the job before anything is sent. An output has 1 to 10,000 of them, and a job's outputs at most `MAX_OUTPUT_PARTS` (1000) in all: 1000 parts of 5 GiB hold 5000 GiB, and S3's largest object, 5 TiB, takes 1024 of them (raise `MAX_OUTPUT_PARTS` for that). A file over 5 TiB fails the job before anything is sent.
- **`complete_url`**: the presigned `CompleteMultipartUpload` (`POST`). The server posts the part numbers and the ETags the store answered with. A `200` whose body is an `<Error>` (S3 can answer so) is a failure.
- **`abort_url`**, optional: the presigned `AbortMultipartUpload` (`DELETE`). A job whose delivery of the output began and didn't complete (a part or the completion failed or was refused, the file needed more parts than there are URLs, the upload timed out, or the job was cancelled meanwhile) aborts the upload through this URL. An upload the job never began delivering is left as you made it: a job that never ran, or failed or was cancelled before its upload phase, or was given up after restarts, sends nothing to its URLs. Without an `abort_url`, aborting is up to you. A tenant's aborts go out one at a time, at most 64 waiting (past that one is dropped, and logged); each attempt has `UPLOAD_IDLE_TIMEOUT_SECS` in all, and only the answer's status counts. A failed job's view lists each multipart output it didn't complete under `aborts`, with what becomes of its upload: `queued` (its abort goes out, though it may still fail at the store), or not sent: `queue_full`, `not_begun` (this run never began delivering it; an earlier run, before a restart, may have sent parts) or `no_abort_url`. So, whatever it says, abort a failed job's uploads yourself: aborting an upload twice is harmless (the second is answered `404 NoSuchUpload`). A job re-run after a restart sends every part again, to the same upload. One case it can't recover: if the server stops after the completion went through but before it recorded the job as succeeded, the re-run finds the upload already completed (its parts are answered `404 NoSuchUpload`) and the job fails, though the object is in your bucket, whole. So before you submit a failed job again, check whether its object is there.

Every request is retried on network errors, `5xx`, `429` and a stall (`UPLOAD_IDLE_TIMEOUT_SECS` without a byte sent or received), like an input, but never on an address the check refuses; an answer is read in at most 15 minutes, however it trickles, and the whole upload phase has `UPLOAD_TIMEOUT_SECS`. An error from the caller's store shows its status and S3 error code, never anything else of its answer (a `200` whose body is an `<Error>` included); like every URL in logs and errors, the request's URL loses its query string. No request to the caller's store follows a redirect: a `3xx` fails it. The URLs are held to the rules of an output's `url`, idempotency compares output names only (fresh URLs, even another `part_size`, replay the job; the replay delivers to the upload the first submit gave it, so an upload you created for the resubmit is never used, completed or aborted: abort it yourself, or create the upload once and resubmit with the same URLs), and each URL is at most 8 KiB, like every input and output URL (a longer one is refused at submit), and `POST /jobs`'s body limit is reckoned from that, so it grows with `MAX_OUTPUT_PARTS` (about 8.7 MB with the defaults; the body is read only once the request is authenticated). A queued or running job's manifest holds all of its URLs, once in memory (shared by every copy the server makes of it; a `GET` copies none of them) and in the bucket, so the jobs in flight hold at most about `MAX_QUEUED_JOBS + MAX_CONCURRENT_JOBS` times the body limit (about 890 MB with the defaults, were every one of them submitted at the limit), plus at most four serialized copies at once while manifests are written (manifest writes go four at a time, across all jobs and their webhooks). `GET /jobs` views live jobs from memory and reads only finished jobs' manifests from the bucket. Once a job is finished, its manifest keeps only its inputs' and outputs' names (each with an empty `url`) and no params. Presign with an expiry that covers the job's time in the queue and its run (up to `JOB_TIMEOUT_SECS`), within SigV4's 7 days. Presigned parts carry no checksum of their own (the server can't have them sign a body the job has yet to write), so if you need one, have the job write a `SHA256SUMS`.

With Python and boto3, as a caller (any SDK's presigner works the same way):

```python
import json
import boto3
from botocore.config import Config

s3 = boto3.client("s3", config=Config(signature_version="s3v4"))  # endpoint_url=… for R2, RustFS, MinIO
bucket, key = "my-bucket", "results/image.raw"
part_size, parts, ttl = 512 * 1024**2, 200, 24 * 3600  # room for 100 GiB, valid for a day

upload = {"Bucket": bucket, "Key": key,
          "UploadId": s3.create_multipart_upload(Bucket=bucket, Key=key)["UploadId"]}
presign = lambda op, **extra: s3.generate_presigned_url(op, Params={**upload, **extra}, ExpiresIn=ttl)
output = {"name": "image.raw", "multipart": {
    "part_size": part_size,
    "part_urls": [presign("upload_part", PartNumber=n) for n in range(1, parts + 1)],
    "complete_url": presign("complete_multipart_upload"),
    "abort_url": presign("abort_multipart_upload"),
}}
print(json.dumps({"params": {}, "outputs": [output]}))  # the body of POST /jobs
```

When the job succeeds, the object is in your bucket and `GET /jobs/{id}` lists `"delivered": [{"name": "image.raw", "size": 87960930222, "parts": 164}]`.

### Idempotency

Send `Idempotency-Key: <any string up to 255 chars>` with `POST /jobs` to make retries safe. If a job submitted with the same key is queued, running, or succeeded (and not expired), that job is returned with `200` and `Idempotent-Replayed: true` instead of starting another. If it failed or was cancelled, the key starts a new job. Reusing a key with different `params`, input or output *names*, `callback_events`, `timeout_secs` or `labels` is a `409` (URLs may differ, since presigned links change on every request, and so may a multipart output's part size). Keys are per tenant and per instance. A replayed job with a webhook carries its `callback_secret` again, from the key it was submitted under: a replay is the same submit (see [rotating the key](#webhooks)).

A typical client derives the key from what the job is for (`video:ABCD:asr:run-3`), so a client that crashes between submitting and recording the job id can simply submit again.

Presigned URLs are minted on every `GET`. They last `PRESIGN_TTL_SECS`, never longer than the job's `expires_at`. If a URL goes stale, call `GET` again for a fresh one. Another tenant's job looks exactly like a missing one (`404`).

### Progress

A running job reports its progress by writing JSON to `$JOB_PROGRESS` (see [The job contract](#the-job-contract)). The server reads that file once a second while the job runs, and shows what it holds as the job's `progress`, with `progress_updated_at`: when the progress last changed (unix seconds), as the server saw it. A job that writes the same progress again hasn't changed it, so a client can tell a slow job (its progress moves, however slowly) from a stalled one (`progress_updated_at` stays where it was).

```json
"progress": {"message": "encoding", "done": 3, "total": 12, "unit": "files", "fraction": 0.25, "stage": "pass 2"},
"progress_updated_at": 1797046860
```

The progress is the job's own JSON, but for these fields of an object, which are typed (`Progress` in [`openapi.json`](openapi.json)):

| Field | |
|---|---|
| `done`, `total` | Non-negative integers (a whole number written as `5.0` reads as `5`), `done` at most `total`. |
| `unit` | What they count: a short token such as `bytes`, `files` or `items` (1 to 32 of `[A-Za-z0-9_.-]`). |
| `fraction` | A number from 0 to 1. With both `done` and `total`, and `total` above 0, the server works it out, `done / total`, and shows that, whatever the job wrote: a client has one number to draw, and there is no `percent`. |
| `message` | A string, for people. |

- Every other field is the job's, passed through as it is (`stage` above), and so is a progress that isn't an object (but `null`, which is no progress).
- A typed field that is `null` counts as absent. One that isn't what its type says is left out (with `done` above `total`, both are), and the server logs one line that says which field and why, never any of the progress. The job never fails over its progress. A file that isn't valid JSON shows no progress.
- `GET /jobs/{id}?wait=60&wake=progress` ends its long-poll as soon as the progress changes (as soon as `progress_updated_at` moves), not only the state, so a client can follow it with one request open at a time. Without `wake`, a long-poll waits for the state, as ever.
- While the server fetches a job's inputs, before its command runs, the progress is the fetch's, in bytes: `{"message": "fetching input 1/2 (audio.flac)", "done": 52428800, "total": 209715200, "unit": "bytes", "fraction": 0.25}` (`total` once the input's length is known).

### Labels

A submit may give the job `labels`, the caller's own short strings by key, to find and tell its jobs apart:

```json
{"params": {}, "labels": {"customer": "acme-7", "pipeline.stage": "asr"}}
```

- At most 16 labels; each key 1 to 63 of `[a-z0-9_.-]`, each value a string of at most 128 characters, none of them a control character. Anything else is a `400` (`jobcell.submit.labels`, see [Refusals](#refusals)) that names the key, never the value.
- They are kept with the job and shown in its view and in `GET /jobs`, and every webhook of the job carries them (`data.labels`). jobcell never reads them otherwise.
- A job without labels has no `labels` key in its view, its manifest or its webhooks, so those are as they were.
- An idempotent replay must give the same labels (see [Idempotency](#idempotency)).

### Listing

`GET /jobs` answers the caller's unexpired jobs, newest first, without presigned URLs. Filters narrow it, and all of them must match:

| Parameter | |
|---|---|
| `state` | Jobs in one of these states: `state=queued,running`, or the parameter repeated. |
| `created_after`, `created_before` | Jobs created after, or before, this unix second (exclusive). |
| `label` | Jobs with this label, `label=key:value`; repeated, jobs with every one (see [Labels](#labels)). |

Without `limit`, the answer is every match in one array, as it always was (and without filters, every job). With `limit` (1 to 1000) it is a page, and `next_cursor` gives the next one:

```sh
curl -s -H "Authorization: Bearer $KEY" "localhost:8080/jobs?state=failed&label=customer:acme-7&limit=50"
# {"jobs":[{"id":"default.0193…","state":"failed",…},…],"next_cursor":"AQGT8qR8Hns6nlUvDUyLahE"}
curl -s -H "Authorization: Bearer $KEY" "localhost:8080/jobs?state=failed&label=customer:acme-7&limit=50&cursor=AQGT8qR8Hns6nlUvDUyLahE"
# {"jobs":[…],"next_cursor":null}
```

- **Order.** Jobs are in the order of their ids, newest first. A job id is a UUIDv7, whose first bits are the time it was made in milliseconds, so that is the order the jobs were made in, and no two jobs tie.
- **Stable pages.** A cursor is the place after a page's last job, and the next page holds the jobs after it. So a job made while you page (newer than every job listed) never shows up on a later page, and one that expires or is deleted meanwhile only leaves its page shorter: every job that is there throughout is listed exactly once, in order. Start again without a cursor to see the new ones.
- **Opaque.** Pass `next_cursor` back as it is, with the same `limit` and filters; its form may change. It holds nothing the page doesn't show: only the place of the page's last job, so a cursor made up to look like one only starts a page at some place among the caller's own jobs. One that isn't in the form the server gives is a `400` (`jobcell.query.cursor`), and a cursor without `limit` is one too (`jobcell.query.invalid`).
- `next_cursor` is `null` on the last page. A page that is full while jobs are left that may match has one, so the page after it may be empty.
- A filter that isn't valid (an unknown state, a bound that isn't a unix second, a `label` that isn't `key:value`), a `limit` out of range, or a parameter that takes one value given twice, is a `400` (`jobcell.query.invalid`, see [Refusals](#refusals)). Other parameters are passed over, as before.

### Trace context

`POST /jobs` takes a [W3C Trace Context](https://www.w3.org/TR/trace-context/) `traceparent` header, and its `tracestate`, so a job joins the trace of whatever submitted it:

```sh
curl -s -H "Authorization: Bearer $KEY" -H "traceparent: 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" \
  -d '{"params": {}}' localhost:8080/jobs
```

- The job keeps it (in its manifest, so a re-run after a restart has it too), and its command gets it as `$TRACEPARENT` and `$TRACESTATE` (a worker, in the job's request), which OpenTelemetry's SDKs read as a parent context.
- Its webhooks send it, as `traceparent` and `tracestate` headers (see [Webhooks](#webhooks)).
- The server's log lines for the job, its webhooks and its restarts carry its `trace_id`.
- jobcell makes no spans and exports nothing: it passes the context on as the caller gave it.

It is checked as the recommendation says: a `traceparent` is one header line, a version of two lowercase hex digits but `ff`, and, for version `00`, exactly `00-<32 hex>-<16 hex>-<2 hex>`, the trace and parent ids not all zeros (a later version is read the same way over its first 55 characters). A `tracestate` (its lines joined) is at most 512 characters and 32 `key=value` members, in the recommendation's grammar, no key twice. Also as the recommendation says, one that isn't valid is ignored, never refused, so tracing can't break a submit: without a valid `traceparent`, the job has no trace context (and its `tracestate` is dropped too); a `tracestate` that isn't valid is dropped alone. The server logs a line that says why, never the value. A job without a trace context gets neither variable, even if the server's own environment has one.

### Failures

A `failed` job's `error` says what went wrong for people. Its `failure`, when it has one, says it for programs, next to `error` in `GET /jobs/{id}` (and `GET /jobs`):

```json
"failure": {"by": "job", "code": "input.invalid", "retryable": false,
            "message": "line 3: not a WAV header", "details": {"line": 3}}
```

- **`by`**: `jobcell` when jobcell ended the job itself, `job` when the job gave it. The server sets it, never the job.
- **`code`**: lowercase ASCII segments joined by dots (`[a-z0-9_]+(\.[a-z0-9_]+)*`), at most 64 characters. Codes that start with `jobcell.` are jobcell's own (below); any other is the job's.
- **`retryable`**: whether the same submit, unchanged, may succeed: `true`, `false`, or `null` when that isn't known.
- **`message`** and **`details`** (any JSON object): the job's, both optional, stored and shown as given, never interpreted. jobcell's own failures have neither: `error` says it.

A failure is informational only: jobcell never retries or resubmits a job because of one (it never runs a failed job again).

**From the job.** A job that fails on its own (a non-zero exit, or `ok: false` from a worker) may give its failure: a one-shot job writes `{"code": "input.invalid", "retryable": false, "message": "…", "details": {…}}` to `$JOB_FAILURE`, and a worker puts the same object in its reply's `failure` (see [Persistent workers](#persistent-workers-job_modeworker)); in worker mode only the reply counts, and a `failure.json` in the work dir isn't read. Only `code` is required; no `retryable` means `null`. The object nests at most 64 levels, so the manifest that stores it always reads back. The file is read like `$JOB_ERROR_FILE`: a regular file of at most 16 KiB, never through a link; a reply's `failure` is held to 16 KiB too. One that isn't valid JSON, has no valid `code` or one under `jobcell.`, or has a field of the wrong type is ignored, like an invalid `$JOB_PROGRESS`: the job has no failure, its `error` is unchanged, and the server logs one line that says why, never with any of its content. `error` is as it ever was: a job that writes both `$JOB_ERROR_FILE` and `$JOB_FAILURE` gets its `error` from the first and its failure from the second.

**From jobcell.** When jobcell ends a job itself, its own failure stands and the job's `$JOB_FAILURE` isn't read: a timeout, a run interrupted past `MAX_ATTEMPTS`, an input it couldn't fetch, a command it couldn't start, a worker that died, an upload that failed after the command succeeded, and so on. A job that failed on its own and gave none has no `failure`, and neither has a cancelled job: `cancelled` is a state of its own. jobcell's codes:

| `code` | `retryable` | When |
|---|---|---|
| `jobcell.timeout` | `null` | The job ran past its `timeout_secs`, or `JOB_TIMEOUT_SECS` without one (fetching its inputs and running the command). |
| `jobcell.interrupted` | `null` | Server restarts interrupted it `MAX_ATTEMPTS` times. |
| `jobcell.start_failed` | `null` | Its command couldn't be started, or its worker couldn't be handed the job. |
| `jobcell.worker_died` | `null` | Its worker exited before answering. |
| `jobcell.params` | `null` | Its params (or its log) couldn't be written to its work dir. |
| `jobcell.input.not_found` | `false` | An input's URL answered `404` or `410`. |
| `jobcell.input.refused` | `false` | An input's URL answered another status that isn't retried (a `4xx` other than `429`), or the address check refused it: a redirect to, or a name that resolves only to, a non-public address. |
| `jobcell.input.too_large` | `false` | Its inputs are larger than `MAX_INPUT_BYTES`. |
| `jobcell.input.unreachable` | `true` | An input still couldn't be fetched after its retries: a network error, a `5xx` or `429`, a stall, or a short body. |
| `jobcell.upload.refused` | `false` | The caller's store refused a declared output: a status that isn't retried (a `4xx` other than `429`, or a `3xx`), or an answer the server can't use; or the address check refused its URL. |
| `jobcell.upload.too_large` | `false` | A result or a declared output is larger than where it goes takes: one `PUT` (5 GiB), the part URLs given, or 5 TiB. |
| `jobcell.upload.unreachable` | `true` | An upload, to the caller's store or the server's bucket, failed for a passing cause, after any retries: a network error, a `5xx` or `429`, a stall. |
| `jobcell.upload.missing_output` | `null` | The command succeeded without writing a declared output. |
| `jobcell.upload.timeout` | `null` | The upload phase ran past `UPLOAD_TIMEOUT_SECS`. |
| `jobcell.internal` | `null` | Anything else on the server's side, such as its scratch volume, or its own bucket refusing a result. |

`false` means the submit itself has to change; `true`, that the cause was passing, so the same submit may well succeed later; `null`, that jobcell can't tell (a timeout, say, may come from the job's size or from the machine's load).

A webhook carries only a failure's `by`, `code` and `retryable` (see [Webhooks](#webhooks)); its `message` and `details` are in `GET /jobs/{id}`.

### Refusals

Some refused requests say why for programs too: beside `error`, the error's body has a `failure`, as a failed job's is written, `by` jobcell and with a code of jobcell's own (one a job's failure never has, since a refused request makes no job):

```json
{"error": "timeout_secs must be 1 to 32400 (JOB_TIMEOUT_SECS), got 86400",
 "failure": {"by": "jobcell", "code": "jobcell.submit.timeout_secs", "retryable": false}}
```

| `code` | Status | `retryable` | When |
|---|---|---|---|
| `jobcell.queue.full` | `503` | `true` | The queue is full: `MAX_QUEUED_JOBS` jobs wait beyond the running ones. With `Retry-After`. |
| `jobcell.queue.tenant_full` | `429` | `true` | The caller's tenant has `MAX_QUEUED_JOBS_PER_TENANT` jobs waiting for a slot already. With `Retry-After`. |
| `jobcell.queue.webhooks_pending` | `503` | `true` | A submit with a `callback_url` while too many jobs wait for their webhooks (`CALLBACK_MAX_PENDING`, or the tenant's share of it). With `Retry-After`. |
| `jobcell.submit.timeout_secs` | `400` | `false` | A submit's `timeout_secs` is 0, or above `JOB_TIMEOUT_SECS`. |
| `jobcell.submit.labels` | `400` | `false` | A submit's `labels` aren't valid (see [Labels](#labels)). |
| `jobcell.query.invalid` | `400` | `false` | A query parameter that isn't valid: `wake` other than `state` or `progress`; a `GET /jobs` filter, `limit` or a parameter given twice that takes one value; a `cursor` without `limit`. |
| `jobcell.query.cursor` | `400` | `false` | A `GET /jobs` `cursor` that isn't in the form the server gives (see [Listing](#listing)). |

`retryable` says whether the same request, unchanged, may be taken later; `false`, that it has to change. Every other error has `error` alone, as before.

### Webhooks

Long-polling stays the source of truth (see [Push vs. pull](#push-vs-pull)), but a server-to-server caller can also be told when a job changes state. Webhooks are opt-in per job, and the server offers them only when it has a signing key (`CALLBACK_KEY_FILE`); without one, a `callback_url` is a `400`.

```sh
curl -s -H "Authorization: Bearer $KEY" localhost:8080/jobs \
  -d '{"params": {}, "callback_url": "https://hooks.example.com/jobcell", "callback_events": ["running", "succeeded", "failed"]}'
# {"id":"default.0193…","state":"queued",…,"callback_secret":"whsec_SOSl…","callback_events":["running","succeeded","failed"]}
```

- **`callback_url`**: where to `POST`. https only (see [Webhook targets](#webhook-targets)), at most 2048 bytes, no `user:password@`.
- **`callback_events`**: the states to notify on, any of `queued`, `running`, `uploading`, `succeeded`, `failed` and `cancelled`. The default is the terminal ones, `["succeeded", "failed", "cancelled"]`. An unknown state is a `400`.
- **`callback_secret`**, in the submit response only (and its idempotent replays): the job's signing secret, `whsec_<base64>`. Keep it; no later call shows it again.

**The request** follows [Standard Webhooks](https://www.standardwebhooks.com/), so any of its libraries verifies it. A worked example, signed with the secret `whsec_SOSl5BoXQTAuIwavhDZE0EUFU05tOgrhp8XiIRPX+bk=` (the body is one line, as sent):

```http
POST /jobcell HTTP/1.1
content-type: application/json
webhook-id: msg_default_0193f2a4-7c1e-7b3a-9e55-2f0d4c8b6a11_succeeded
webhook-timestamp: 1797046900
webhook-signature: v1,ZYYR1niOt83WJp6s+YWFu50XiImg+5wzQKTzKvm7Xz0=

{"type":"job.succeeded","timestamp":"2026-12-12T03:41:40Z","data":{"id":"default.0193f2a4-7c1e-7b3a-9e55-2f0d4c8b6a11","state":"succeeded","error":null,"created_at":1797046800,"updated_at":1797046900}}
```

A job submitted with a trace context also has `traceparent` (and `tracestate`) headers, as the submit gave them (see [Trace context](#trace-context)); they are not signed.

The body is a thin envelope: `type` is `job.<state>`, `timestamp` (RFC 3339) is when the job reached the state, and `data` holds the job's `id`, `state`, `error` (set for `failed`), `failure` (only for `failed`, and only if the job has one: its `by`, `code` and `retryable`, as in `"failure":{"by":"job","code":"input.invalid","retryable":false}`; see [Failures](#failures)), `created_at` and `updated_at` (unix seconds, like the rest of the API), and `labels` (only if the job has some; see [Labels](#labels)). It has no outputs, no URLs, and no failure's message or details: call `GET /jobs/{id}` for those. `webhook-timestamp` is the time of the attempt, so a retry carries a new one; the body and the `webhook-id` stay the same.

**Verifying a delivery** (any Standard Webhooks library does all of this):

1. Decode the secret: base64-decode what follows `whsec_`.
2. Compute `base64(HMAC-SHA256(secret, "{webhook-id}.{webhook-timestamp}.{raw body}"))` over the body exactly as received (before any JSON parsing).
3. Accept if it equals the base64 after `v1,` in any space-separated entry of `webhook-signature`, compared in constant time, and `webhook-timestamp` is within about 5 minutes of your clock.
4. Dedupe by `webhook-id`: delivery is at least once, so the same delivery can arrive twice (a retry after a lost response, or after a server restart).

Each job has its own secret, so a receiver first picks the right one. The simplest way is to put your own reference in the job's `callback_url` (`https://hooks.example.com/jobcell/{your-ref}`) and store the secret under it when the submit returns. Otherwise take the job from `webhook-id`, which is signed: it is `msg_` + the job id with its `.` turned into `_` + `_` + the state, so `msg_default_0193…_succeeded` is job `default.0193…`. A webhook can arrive before the submit response does (a `queued` one, or a job that finishes at once): answer a non-2xx such as `503` while you don't know the secret yet, and the delivery is retried. The secret is only ever in the submit response, so send an `Idempotency-Key` with every submit that has a `callback_url`: if the response is lost, submitting again with the same key returns the same job and its secret (see [Idempotency](#idempotency)); without one, that job's deliveries can't be verified.

**Delivery.**

- The instance that owns the job delivers, one delivery at a time per job, in the order the states were reached: a later state waits until the earlier one is delivered or given up. Each state is notified at most once per job, even if a restart runs the job again.
- A `2xx` is delivered. `410 Gone` stops the job's webhooks: that delivery and every later one fail, and nothing more is sent. Anything else (another status, a `3xx`, a timeout, a refused connection) is retried.
- Retries back off exponentially: about 10 s, 20 s, 40 s and so on, doubling up to 2 h between attempts, each randomized to between half and all of that. A `Retry-After` in seconds (not an HTTP date) on a `429` or `503` lengthens the wait, up to the same 2 h. A delivery gives up after `CALLBACK_MAX_ATTEMPTS` attempts (25) or `CALLBACK_MAX_AGE_SECS` after the state was reached (24 h), whichever comes first.
- Each request is bounded by `CALLBACK_TIMEOUT_SECS` (15 s), connect to last byte; the response body is read up to 64 KiB and thrown away.
- Pending deliveries live in the job's manifest (the state, attempts, next attempt time and last error, never the URL in the error), so they resume after a restart. Requests in flight are bounded: each tenant has one slot of its own, plus a share of 16 shared ones (16 divided by the tenants in `API_KEYS`, at least 1). So however many tenants' receivers are slow or never answer, another tenant's webhook goes out at once, on its own slot.
- Delivery never changes the job's own outcome: a job succeeds or fails on its own, and a failing receiver only shows up under `deliveries`.
- A cancelled job is gone at once (`404`), but its `job.cancelled` webhook, if listed (it is by default), is still delivered. Until then only what the webhook needs is kept, in memory and in the bucket: its params, inputs and outputs (with their presigned URLs), its error, results and log go at once, and the rest when delivery ends. A finished job whose webhooks are still pending likewise drops its params, inputs and outputs, which nothing reads again. A job deleted after it finished stops its pending deliveries.
- **Bounded.** A receiver that never answers keeps its jobs' deliveries pending for up to `CALLBACK_MAX_AGE_SECS`. Jobs that only wait for their webhooks are therefore bounded: while `CALLBACK_MAX_PENDING` of them wait (or `CALLBACK_MAX_PENDING_PER_TENANT` of one tenant's), a submit with a `callback_url` is a `503` (with `Retry-After`), like a full queue; a submit without one is never refused for this. Jobs already accepted still finish and deliver, so the number can pass the bound by at most the jobs that were queued or running. A restart resumes at most as many, oldest first, and gives the rest up (recorded under `deliveries`).

`GET /jobs/{id}` shows each delivery: `{"id": "msg_…", "event": "succeeded", "status": "pending" | "delivered" | "failed", "attempts": 2, "next_attempt_at": 1765510930, "last_error": "HTTP 503 Service Unavailable"}`. `id` is the `webhook-id`. Errors never contain the URL.

**Secrets.** A job's secret is derived, never stored: `HKDF-SHA256` with the server key as input, the fixed salt `jobcell webhook v1`, and the job id as `info`. Every delivery derives it again, so no secret is ever written to the bucket or logged, and deliveries survive restarts. Two consequences:

- **Rotating the key.** Each job's manifest names the key its secret came from, by a public id (16 hex digits from HKDF, which tell nothing about the key). To rotate, move the old key to `CALLBACK_KEY_FILE_PREVIOUS` and the new one to `CALLBACK_KEY_FILE`, and restart. New jobs get secrets from the new key. A job submitted under the old one keeps its secret: every delivery is signed with both keys (`webhook-signature: v1,<its own> v1,<the other>`, as Standard Webhooks lists several), so its receiver verifies, and an idempotent replay returns the secret it was first given. Remove `CALLBACK_KEY_FILE_PREVIOUS` once no job of the old key can still have a delivery pending or be replayed: `CALLBACK_MAX_AGE_SECS` after the last one reached its final state, and `RESULT_TTL_SECS` after it finished. After that, a job whose key is gone gets no secret on a replay, and its deliveries are refused rather than sent with a signature its receiver can't check. One exception: a job submitted by a jobcell from before key ids has no key id, so it counts as the current key's. During a rotation its deliveries are still signed with both keys (so its receiver verifies), but an idempotent replay of it returns the *current* key's secret, not the one it was first given.
- A job's secret is as safe as the server key: anyone with the key can sign for any job. The key file is read once at startup, only HKDF's extracted key is kept in memory, and `CALLBACK_KEY_FILE` is removed from the job command's environment. That doesn't hide the file: its path is no secret (compose mounts it at `/run/secrets/callback.key`), and a job that runs as the server's own user can read it, then sign for any job. So with webhooks on, run jobs as another user (`JOB_USER`, see [Security](#security)) and make the key file the server's only: its owner, mode `0400`, no POSIX ACL that lets the job's user or group read it, and only behind directories the job's user and group can't write (every directory its path is looked up in, the ones holding symlinks met on the way included: links are followed the way the kernel follows them, at most 40), or a job could swap the key, or repoint a link to it, before the next start (a sticky directory like `/tmp` is fine for a file the job user doesn't own). The server refuses to start otherwise, and also when it can't read an ACL to tell. And with a key configured, it refuses to start without `JOB_USER`, unless that is set to `server`: jobs then run as the server's own user and could read the key, by the operator's explicit choice (logged at startup).

#### Webhook targets

Callback URLs come from tenants, so the server guards them more strictly than input URLs:

- **https only**, with the system's CA certificates, and no `user:password@` in the URL.
- **No redirects:** a `3xx` is a failed attempt (update the URL instead).
- **No proxies:** `HTTPS_PROXY` and friends are ignored.
- **Public addresses only:** a URL whose host is, or resolves to, a loopback, private, link-local, shared (CGNAT), metadata or other non-public address is refused. "Public" is the same check input URLs get (see [Inputs](#api)). The check runs on the resolved addresses, and the connection is made to exactly those, so a DNS answer can't change between the check and the connection. Connections aren't reused.
- **Checked twice:** at submit, and again before every attempt (so a changed allowlist applies to pending deliveries after a restart; a refused one fails without being sent).
- **Never echoed:** the URL is never returned by the API, and no error or log line carries it (its path or query may hold a token). A failed TLS handshake is recorded as a fixed text (an expired certificate, one not valid for its host name, one from an unknown authority, and so on) that names neither the host nor the names on the certificate, which against an allowlisted network would tell a tenant its internal names. Other failures (a refused connection, a timeout, an HTTP status) are recorded as they are.

**Internal receivers** need an explicit allowlist, `CALLBACK_ALLOW`, separate from `INPUT_ALLOW_PRIVATE`: comma- or space-separated CIDRs (`10.0.0.0/8`, `fd00::/8`), single addresses (`192.168.1.5`) and host names (`hooks.internal`, matched exactly). A listed CIDR allows those addresses for any host name. A listed host name allows the private addresses it resolves to (RFC 1918, the shared `100.64.0.0/10`, unique local `fc00::/7`), but never loopback, link-local or a cloud metadata address (169.254.169.254, 100.100.100.200, `fd00:ec2::254`, `fd20:ce::254`): a receiver on one of those needs its address or CIDR listed. List only names whose DNS you control. Every entry applies to every tenant, and an attempt's `last_error` (a refused connection, a timeout, an HTTP status) tells the tenant something about what answers there, so list only what any tenant may reach. Listing `0.0.0.0/0` or `::/0` turns the guard off.

**Plain http** goes only to allowlisted targets (a listed host name, or an address literal in a listed CIDR), and only with `CALLBACK_ALLOW_HTTP=true`. The tradeoff: the signature still stops forged or altered deliveries, but anyone on the network path can read them (job ids, states, error text, the URL's token) and replay one within the receiver's timestamp tolerance (dedupe by `webhook-id` defeats that). Use it only on a network you trust, such as the same host or a private overlay.

### Readiness

`GET /healthz` says the server is up (liveness: restart it if not). `GET /readyz` says whether it can take jobs and finish them now (readiness: send it work, or don't). It answers `200 {"ready": true}`, or `503` with one of these reasons:

| `reason` | |
|---|---|
| `draining` | It is stopping: it was sent `SIGTERM`, `SIGINT` or `SIGQUIT`, and finishes the requests it has. |
| `scratch_missing` | `SCRATCH_DIR` isn't there, or isn't a directory. |
| `scratch_not_writable` | The server can't write to `SCRATCH_DIR`. |
| `store_unreachable` | The object store didn't answer the probe: a network error, a `5xx` or `429`, or nothing within 5 s. |
| `store_refused` | The object store answered, but didn't take the probe's write (a `403`, a missing bucket). |

- **The store check** writes one small object, `health/{instance}`, rewritten in place: jobs need a store they can write, not only one that answers. It is made at most once every 10 seconds; probes in between get its answer, and probes that come at once share one check, so however often they come, the store sees at most one write in 10 s. The store's own error goes to the server's log, never to the answer.
- **A full queue is still ready**: a submit then gets its `503` or `429` (see [Refusals](#refusals)), but the instance's jobs must still be reachable by their ids. Use `GET /status` for capacity.
- **No key**, like `/healthz`: probes (a load balancer's, an orchestrator's) carry none, and the answer says nothing but the words above.

### Metrics

`GET /metrics` serves this instance's counters in the Prometheus text format (0.0.4), so Prometheus, or anything that reads its format, scrapes them with a key:

```yaml
scrape_configs:
  - job_name: jobcell
    authorization: { credentials: change-me-0123456789abcdef }   # an API key
    static_configs: [{ targets: ["jobcell:8080"] }]
```

| Series | Type | |
|---|---|---|
| `jobcell_jobs_queued`, `jobcell_jobs_running` | gauge | Jobs waiting for a slot (the queue's depth), and running or uploading. |
| `jobcell_slots`, `jobcell_queue_capacity` | gauge | `MAX_CONCURRENT_JOBS` and `MAX_QUEUED_JOBS`. |
| `jobcell_idle_workers` | gauge | Worker mode only: workers ready for a job. |
| `jobcell_build_info{version}` | gauge | `1`, with the server's version. |
| `jobcell_jobs_submitted_total` | counter | Jobs accepted (idempotent replays aside). |
| `jobcell_submits_refused_total{code}` | counter | Submits refused for want of room: `jobcell.queue.full`, `jobcell.queue.tenant_full`, `jobcell.queue.webhooks_pending` (see [Refusals](#refusals)). |
| `jobcell_jobs_finished_total{state}` | counter | Jobs that reached a final state: `succeeded`, `failed`, `cancelled`. |
| `jobcell_jobs_failed_total{code}` | counter | Failed jobs by their failure's code: one of jobcell's (see [Failures](#failures)), `job` for any code a job gave, `none` for a job that failed without one. |
| `jobcell_job_queue_wait_seconds` | histogram | From a job's submit (or its re-queue after a restart) to its slot. |
| `jobcell_job_run_seconds` | histogram | From its slot to the end of its command: its inputs fetched and its command run (or until its run ended, if that came first: an input it couldn't fetch, a timeout, a cancel). |
| `jobcell_job_upload_seconds` | histogram | From the end of its command to the end of its uploads: results, declared outputs, log. |
| `jobcell_webhook_attempts_total{result}` | counter | Webhook attempts: `delivered`, `failed` (another status, a timeout: retried), `gone` (`410`), `refused` (not sent). |
| `jobcell_webhook_deliveries_total{status}` | counter | Deliveries, each once, when it ends: `delivered`, or `failed` (given up). |
| `jobcell_input_bytes_total` | counter | Bytes of inputs fetched. |
| `jobcell_output_bytes_total{to}` | counter | Bytes uploaded: `bucket` (results, to the server's bucket) or `caller` (declared outputs). |

Histograms have buckets from 1 s to a day. Counters count from the server's start, as Prometheus expects. **No label holds anything a job or a caller chose** (a job's id, its tenant, its labels, a code a job gave): every label takes a few fixed values, so the number of series stays the same however many jobs run.

`METRICS_ENDPOINT` says who may get it, as `OPENAPI_ENDPOINT` does for the document, and a value other than these three refuses to start:

- `auth` (the default): callers with an API key, checked as on every other route.
- `public`: anyone who reaches the port; a key sent is not checked.
- `off`: no one. The path answers `404`, as any path the server doesn't know does.

It needs a key by default because the numbers are the instance's, across all its tenants: how busy it is, how often jobs fail and with which of jobcell's codes. They hold no tenant's data, so `public` suits a server whose port only a scraper on a trusted network reaches.

### OpenAPI document

[`openapi.json`](openapi.json) describes the whole API: the Bearer scheme; every operation, with its parameters (`wait` and `wake`, the listing's filters and pages, `Idempotency-Key`, `traceparent`), each status it answers, and that answer's headers (`Retry-After`, `Idempotent-Replayed`) and body (every error is `{"error": "…"}`, with a `failure` for a refusal: see [Refusals](#refusals)); and the webhook, under `webhooks`, with its signature and trace headers and its body. Generate clients and types, or browse it, with tools that read OpenAPI 3.1: openapi-typescript, openapi-generator, openapi-python-client, Swagger UI, Redoc. It is 3.1 only, so tools that read only 3.0 (progenitor, and others built on the `openapiv3` crate) can't read it. CI keeps each run's file as its `openapi.json` artifact.

The file is built from the code, in tests only: the schemas come from the API's own types (with schemars, a dev-dependency) and the operations are written in `src/openapi.rs`. It is committed, so every change to the API shows up as a diff of `openapi.json` in its pull request. `cargo test` fails, and so does CI, when the committed file isn't what the code builds, when the routes aren't exactly the document's operations, or when a run through the API (`src/openapi/contract.rs`) gets a status, header or body the document doesn't declare, or never sees a status it declares. After changing the API, regenerate it and commit it with the change:

```sh
JOBCELL_WRITE_OPENAPI=1 cargo test openapi
```

`info.version` is the crate's version, so a version bump regenerates the file too, in the same commit (the test fails until it does).

**`GET /openapi.json`** serves the same file: the committed one, built into the binary, so a running server serves exactly the document of its own version (the contract run checks it byte for byte, and each setting below). It is served as `application/json`, which every tool above reads: they tell an OpenAPI document by its `openapi` field, not by a media type. Point a tool at it with a key, or fetch it:

```sh
curl -s -H "Authorization: Bearer $KEY" localhost:8080/openapi.json
```

`OPENAPI_ENDPOINT` says who may get it, and a value other than these three refuses to start:

- `auth` (the default): callers with an API key, checked as on every other route. No key, or a key the server doesn't know, is a `401`.
- `public`: anyone who reaches the port. No key is needed, and a key sent is not checked.
- `off`: no one. The server has no such route, so the path answers `404`, as any path it doesn't know does.

It needs a key by default because the document is a map of the API for whoever reaches the port: every route, parameter and limit, and the server's version (`info.version`), which tells a scanner which release it runs. Keyed, it is no more open than the API it describes. It holds no secret (it is the file in this repository: no key, tenant or instance name), so `public` suits a server whose callers fetch it without a key, such as a browser or a docs page; `off` suits one that keeps its document elsewhere.

## The job contract

`JOB_COMMAND` is executed directly (no shell, no argument interpolation), with:

| | |
|---|---|
| cwd / `$JOB_WORK_DIR` | `/scratch/<job id>/` on the scratch volume. Deleted after the upload. The server never follows a link the job leaves in it (see [Security](#security)). |
| `$JOB_PARAMS` | Path to `params.json` (the request's `params`). |
| `$JOB_INPUT_DIR` | The request's `inputs`, already fetched, as `$JOB_INPUT_DIR/{name}`. |
| `$JOB_OUTPUT_DIR` | Every regular file in here (recursively) is uploaded as a result. Links, FIFOs and devices are skipped, and a directory is entered only if it is one, not a link to one. |
| `$JOB_PROGRESS` | Optional: write JSON here (write a temp file, then rename over it) and `GET /jobs/{id}` shows it as `progress` while the job runs, e.g. `{"message": "transcribing", "done": 4, "total": 10, "unit": "minutes"}` or `{"message": "transcribing", "fraction": 0.4}` (see [Progress](#progress)). A regular file of at most 16 KiB, read once a second; anything else is ignored. |
| `$JOB_ERROR_FILE` | Optional: on failure, write a short reason here and it becomes the job's `error` (instead of just the exit status). A regular file of at most 16 KiB, like `$JOB_PROGRESS`. |
| `$JOB_FAILURE` | Optional: on failure, write JSON here to say what went wrong for programs, e.g. `{"code": "input.invalid", "retryable": false}`, and it becomes the job's `failure` (see [Failures](#failures)). Read only when the job fails on its own. A regular file of at most 16 KiB, like `$JOB_PROGRESS`. |
| `$JOB_ID`, `$JOB_TENANT`, `$JOB_ATTEMPT` | |
| `$TRACEPARENT`, `$TRACESTATE` | The job's W3C trace context, if its submit gave a valid one (see [Trace context](#trace-context)); otherwise neither is set. |
| stdout + stderr | Captured to `job.log` and exposed as `log_url`. A log longer than `LOG_MAX_BYTES` (64 MiB) keeps its first and last halves of that, with a note between them of how much was left out. It is uploaded within the upload phase's deadline (`UPLOAD_TIMEOUT_SECS`): past it, the job keeps no log. |
| exit code | `0` = succeeded; anything else = failed. |
| signals | `SIGTERM` to the whole process group on cancel, timeout, or shutdown. `SIGKILL` 15s later. |

### Persistent workers (`JOB_MODE=worker`)

By default `JOB_COMMAND` runs once per job. For jobs with expensive setup (a model loaded into GPU memory, say), `JOB_MODE=worker` keeps `MAX_CONCURRENT_JOBS` long-lived `JOB_COMMAND` processes instead, each set up once, so a job pays only for its own work. The protocol is JSON lines:

```text
worker -> server  {"ready": true}                                    once, when it can take jobs
server -> worker  {"id": …, "tenant": …, "attempt": 1, "work_dir": …, "params": …,
                   "input_dir": …, "output_dir": …, "progress": …, "error_file": …,
                   "traceparent": …, "tracestate": …}
worker -> server  {"ok": true}  or  {"ok": false, "error": "why", "failure": {…}}   after each job
```

The request's paths mean what the per-job env vars mean, and so do `traceparent` and `tracestate` (only in a request for a job that has them). A failed job's reply may carry its `failure`, the object a one-shot job writes to `$JOB_FAILURE` (see [Failures](#failures)); a worker gives it here, and its work dir's `failure.json` isn't read. A worker gets `$JOB_WORKER_SLOT` (0, 1, …) instead of per-job env vars, runs one job at a time, and should exit when its stdin closes. Stdout lines that aren't protocol messages are logged rather than parsed, and stderr goes to the running job's `job.log` (or the server's log between jobs). Cancelling or timing out a job kills its worker; a worker that dies mid-job fails that job; either way a fresh worker replaces it (with backoff if it keeps failing to start). `GET /status` reports `idle_workers`, and `WORKER_READY_TIMEOUT_SECS` (default 1800) bounds how long a worker may take to say it's ready. [examples/example-job.rs](examples/example-job.rs) speaks both modes.

The job's environment is the server's minus `API_KEYS` and every `S3_*`, `CALLBACK_*` and `RUSTFS_*` variable, and the job can't read the server's own environment through `/proc` either; [Security](#security) says what a job can still reach. A job can be re-run after a server restart, so jobs must be safe to repeat from scratch. [examples/example-job.rs](examples/example-job.rs) is a demo job (the default `JOB_COMMAND` in the image; `cargo build --example example-job`). It writes N random files and logs their SHA-256. Params: `size_mb`, `files`, `sleep`, `fail` (`true`, or a number standing for a tool's exit status, which it maps to a failure code such as `input.invalid`).

**The runtime image is distroless** (`gcr.io/distroless/cc-debian13:nonroot`): glibc, libgcc and CA certs, with no shell, no package manager, and uid 65532. That has two consequences for your real job:

- **Static or self-contained executable:** copy it in with a `COPY --from=<your build stage>` in [Containerfile](Containerfile) and point `JOB_COMMAND` at it. Shared libraries beyond glibc/libgcc must be copied in as well.
- **Needs a shell, Python, or other tooling:** switch the runtime stage to a slim base such as `debian:trixie-slim`. Distroless also offers `python3-debian13`, `java*`, and `nodejs*` bases if a single runtime is all you need.

For debugging, `gcr.io/distroless/cc-debian13:debug-nonroot` adds a busybox shell.

## Building a job image

jobcell stays generic; a job image wires it to one command in its own Containerfile: build jobcell from this repo, add the job command, and set `JOB_COMMAND` (and `JOB_MODE`):

```dockerfile
FROM docker.io/library/rust:1-trixie AS jobcell
RUN git clone --depth 1 https://github.com/xangelix/jobcell /src && \
    cd /src && cargo build --release --locked --bin jobcell

FROM docker.io/library/debian:trixie-slim
COPY --from=jobcell /src/target/release/jobcell /usr/local/bin/jobcell
COPY --from=build /out/my-job /usr/local/bin/my-job          # your command
RUN mkdir /scratch && chown 65532:65532 /scratch
USER 65532:65532
ENV JOB_COMMAND=/usr/local/bin/my-job JOB_MODE=worker LISTEN_ADDR=0.0.0.0:8080 SCRATCH_DIR=/scratch
HEALTHCHECK CMD ["/usr/local/bin/jobcell", "healthcheck"]
ENTRYPOINT ["/usr/local/bin/jobcell"]
```

The jobcell binary needs only glibc and libgcc. The job command gets the server's environment minus its secrets (see [Security](#security)), so job-specific settings (model paths, devices) are plain env vars on the container. `jobcell --version` makes a cheap smoke test.

## How the state works without a database

```
jobcell bucket
├── jobs/{instance}/{tenant}/{job id}/
│   ├── manifest.json     job state (webhook deliveries included), rewritten on every transition
│   ├── job.log
│   └── files/{name}      uploaded before the final manifest is written
├── keys/{instance}/{tenant}/{sha256(key)}.json   Idempotency-Key -> job id
└── health/{instance}     GET /readyz's write, rewritten in place
```

- **Auth.** `API_KEYS="tenant:key,…"` comes from the environment and is held in memory as `sha256(key) → tenant`. The object prefix uses the **tenant name, not the key**. Presigned URLs contain the object path, so putting the key in the path would hand it to anyone who receives a download link. Job IDs are UUIDv7s: random, but for their first 48 bits, the time they were made in milliseconds (see [Listing](#listing)).
- **Queue.** The queue is a FIFO semaphore with `MAX_CONCURRENT_JOBS` slots, held in memory. A job's manifest is written *before* the `202` response, so accepted jobs survive a crash. At startup the server scans *its own instance's* manifests in `queued`/`running`/`uploading`, wipes `/scratch`, and re-queues those jobs (inputs are fetched again). After `MAX_ATTEMPTS` interrupted runs, a job is marked failed.
- **What counts as a manifest.** Only `jobs/{instance}/{tenant}/{job id}/manifest.json` itself, with a valid tenant name and job id, and only if it names that tenant and job. A job's result files sit under its own prefix with names it chooses, so a result named `manifest.json` (or `x/manifest.json`) is just a file.
- **Expiry.** Two layers:
  1. **Lazy:** a `GET` on an expired job returns `404` and deletes it. Expired results are never served, even if nothing else has run yet.
  2. **Janitor:** every `JANITOR_INTERVAL_SECS`, the server lists `jobs/{instance}/`, deletes expired jobs (and their idempotency keys), deletes orphaned files with no manifest, and aborts incomplete multipart uploads that no upload in progress owns. Timing is to the second.

  As a safety net for an instance that never comes back, give the bucket a lifecycle rule when you provision it (expire objects a couple of days after `RESULT_TTL_SECS`, and abort incomplete multipart uploads after a day).
- **Rolling back.** Every manifest keeps a `url` for each output (empty for a multipart one, and once a job is finished), so a jobcell from before multipart outputs still reads them all and deletes no job; a queued job with a multipart output fails there rather than delivering. A failed job's `failure` is a key older versions don't know and pass over; and this version reads a later one's leniently: a `by` it doesn't know is kept as it is, and a `failure` it can't read is left out, never the job.
- **Bucket.** Created at startup if it doesn't exist. Results and logs up to `S3_PART_SIZE_MIB` (64 MiB) go up with one PUT each. Larger ones go up as multipart uploads, so one file can be up to 5 TiB: parts of that size (larger past 10,000 of them), the same size but for the last (R2 requires it), `UPLOAD_CONCURRENCY` at once. Every PUT and every part is signed with the SHA-256 of its bytes, which the store checks: a file is read once to hash it and again as it is sent, so bytes that change in between are refused, not stored. A request that goes `UPLOAD_IDLE_TIMEOUT_SECS` without sending or receiving a byte is given up: a multipart request is then retried like a network error, and a single PUT (never retried) fails, so a store that stops reading or answering can't keep a job's slot. A failed upload is aborted, and so is the upload of a job cancelled mid-upload. A crash leaves its uploads incomplete: at startup, before any job runs, and in every janitor sweep, the server lists its instance's incomplete uploads (`ListMultipartUploads` under `jobs/{instance}/`) and aborts the ones it isn't making. A job re-run after a restart starts its uploads over. The sweep is proven on RustFS; whatever the store, also give the bucket the lifecycle rule that aborts incomplete multipart uploads (see Expiry, above).

## Security

Tenants are API-key holders who may be hostile to each other. The job command is the operator's code, but it processes tenant input, so a crafted input can take it over. What follows is what such a job can and can't reach.

**What a job can't do:**

- **Read the server's environment** (the S3 keys, every tenant's API key). The job's environment is the server's minus `API_KEYS` and every `S3_*`, `CALLBACK_*` and `RUSTFS_*` variable. The server also makes itself non-dumpable at startup (`prctl(PR_SET_DUMPABLE, 0)`), so a process of its own user can't read `/proc/<server>/environ` or `/mem`, `ptrace` it, or get a core dump of it. `execve` resets the flag, so jobs themselves are unaffected.
- **Make the server read or write a file for it.** The work dir is the job's to change, so the server walks every path below the scratch dir one component at a time with `O_NOFOLLOW` (the effect of `openat2`'s `RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS`) and reads only regular files, without blocking. A link, a FIFO or a device in place of `$JOB_PROGRESS`, `$JOB_ERROR_FILE`, `$JOB_FAILURE` or a result is ignored. The log is uploaded from the server's own handle on it, never by path. What the server writes there (params, inputs, progress) it creates new, never through a link.
- **Pass a result off as the server's state.** Result files are never taken for manifests (see [What counts as a manifest](#how-the-state-works-without-a-database)).

**Jobs as another user (`JOB_USER`).** By default a job runs as the server's own user, so it can still read every file the server can read and send the server signals (`kill $PPID`). `JOB_USER=server` says so explicitly: jobs run as the server's own user, as when it is unset, by the operator's choice. Set `JOB_USER=<uid>:<gid>` to run jobs, and workers, as another user instead; then a job can read no file only the server can (mode `0400`), can't get back to the server's user, and can't signal or trace the server. The server then needs:

- `CAP_SETUID` and `CAP_SETGID`, to start jobs as that user;
- `CAP_KILL`, to stop them: a cancel, a timeout and a shutdown signal another user's processes;
- to be in that group (its own group or a supplementary one; `CAP_DAC_OVERRIDE` is no substitute), to read and remove what jobs write, and so the work dirs it makes for jobs keep their setgid bit;
- to own the scratch dir (or hold `CAP_CHOWN`, to take it over); it gives the dir to the job group, setgid, mode `2750`.

It refuses to start without them. The job itself holds **no capabilities**, whatever the server holds (ambient ones included, which `setuid` from a non-root user would pass on): between `fork` and `exec`, after its uid and gid are set, every capability set is cleared (the bounding set too, where the server may) and `NO_NEW_PRIVS` is set, so no program the job runs can gain any (file capabilities, set-user-ID binaries). The child checks that every set reads zero before it `exec`s, and the server checks the running job again and stops it if not. If the server ever fails to signal a job, it logs that and counts the job as still running (it keeps its slot) rather than as stopped. The job's umask is `007`, and what the server creates for it (each work dir `2770`, the files in it `660`) gets exactly those modes whatever the server's own umask, so what either side writes the other can read, and no one else. If a job takes the group's access to its own files away, its work dir is still removed, as the job's user. A persistent worker's cwd (the scratch dir) is not writable by it: it should write in each job's `work_dir`. With the distroless image (whose user is `65532`), one way is to run the server as root without root's powers:

```yaml
  jobcell:
    user: "0:65533"          # the server: uid 0, in the job group
    cap_drop: [ALL]
    cap_add: [SETUID, SETGID, CHOWN, KILL]
    environment:
      JOB_USER: "65533:65533"
```

Any other way to give the server those capabilities works too (file capabilities on the binary, ambient capabilities, a user namespace): the job gets none of them. When an existing deployment switches to `JOB_USER`, start it once on an empty scratch volume: the old work dirs belong to the old user.

**What a job can still do, with or without `JOB_USER`:**

- **Reach other jobs.** Jobs share one user (the server's, or `JOB_USER`), so a job can read and change the scratch dirs (params, inputs, results) of other jobs running at the same time, which may be other tenants'. Give tenants that must not see each other's data separate instances.
- **Use the network.** The address guard covers only the server's own fetches and deliveries. A job connects wherever its container may: restrict that (and cloud metadata endpoints) with the container's network policy.
- **Use up shared resources:** fill the scratch volume, or use CPU and memory up to the container's limits.
- **Without `JOB_USER`,** read any file the server's user can read, and signal (stop) the server.

## Configuration (env)

| Var | Default | |
|---|---|---|
| `API_KEYS` | required | `tenant:key,…`. Tenants match `[A-Za-z0-9_-]`; keys must be ≥ 16 chars. |
| `INSTANCE_ID` | `default` | This instance's name (`[A-Za-z0-9_-]`, max 32). Prefixes job ids and object keys; unique per instance sharing a bucket. |
| `S3_ENDPOINT` | required | Internal address, e.g. `http://rustfs:9000`. |
| `S3_PUBLIC_ENDPOINT` | `S3_ENDPOINT` | Address clients use; it is signed into the URLs. |
| `S3_ACCESS_KEY` / `S3_SECRET_KEY` | required | |
| `S3_BUCKET` / `S3_REGION` | `jobcell` / `us-east-1` | |
| `S3_PART_SIZE_MIB` | `64` | Results and logs larger than this go up as multipart uploads, in parts of this size (or larger, to stay within 10,000 parts). 5 to 5120. |
| `UPLOAD_IDLE_TIMEOUT_SECS` | `60` | The longest an upload request, to the server's bucket (any request there) or to a declared output, may go without sending or receiving a byte; then it is given up, and retried like a network error. It counts from the last byte, so a slow upload that keeps moving is never cut off. |
| `UPLOAD_CONCURRENCY` | `4` | Parts of one file uploaded at once: results, logs and multipart outputs. A job uploads its files one at a time while it holds its slot, so at most `MAX_CONCURRENT_JOBS` × this many parts are in flight. Each is read from the scratch volume 256 KiB at a time (twice for the server's bucket: once to hash it), never held in memory. |
| `JOB_COMMAND` | required | Executable to run per job (or as each persistent worker). |
| `JOB_MODE` | `oneshot` | `oneshot`: one process per job. `worker`: persistent workers (see above). |
| `WORKER_READY_TIMEOUT_SECS` | `1800` | Worker mode: how long a worker may take to report ready. |
| `SCRATCH_DIR` | `/scratch` | Wiped at startup. |
| `JOB_USER` | unset | `<uid>:<gid>`: run jobs (and workers) as this user and group instead of the server's own. `server`: run them as the server's own user, explicitly. See [Security](#security). |
| `MAX_CONCURRENT_JOBS` | `2` | Also bounds scratch usage: a slot is held through the upload. In worker mode, the number of workers. |
| `MAX_QUEUED_JOBS` | `100` | Beyond this, `POST` returns `503`. |
| `MAX_QUEUED_JOBS_PER_TENANT` | unset | The most jobs one tenant may have waiting for a slot (running ones aside): past it, that tenant's submits are a `429` with `Retry-After` (`jobcell.queue.tenant_full`), while other tenants' go on, so no tenant can fill the queue for the rest. At least 1. Unset, a tenant may take the whole queue, as before. Per tenant, not per API key: a tenant with several keys has one share. |
| `MAX_ATTEMPTS` | `3` | Runs interrupted by restarts before giving up. |
| `JOB_TIMEOUT_SECS` | `32400` (9h) | Covers fetching the inputs and running the command. Also the most a submit's `timeout_secs` (a job's own timeout) may be: above it, a submit is a `400`. A job keeps its own across a restart, but never past this, if it is lowered. |
| `UPLOAD_TIMEOUT_SECS` | `JOB_TIMEOUT_SECS` | The upload phase's own deadline, from the command's end: results, declared outputs and the log. Past it the job fails, what it was uploading is aborted, and a log not yet up is left out (the job keeps none), so a job holds its slot at most `JOB_TIMEOUT_SECS` (and the 15 s a stopped job gets to exit) + `UPLOAD_TIMEOUT_SECS`, besides two steps of the server's own: writing the job's running state to its bucket before, and removing the job's scratch dir after. The slot is free before the job is recorded as finished. |
| `LOG_MAX_BYTES` | `67108864` (64 MiB) | A longer `job.log` is uploaded as its first and last halves of this, with a note between them of what was left out. At least 64 KiB. |
| `RESULT_TTL_SECS` | `259200` (3d) | Counted from when the job finishes. |
| `PRESIGN_TTL_SECS` | `3600` | Max 7 days (SigV4 limit). |
| `JANITOR_INTERVAL_SECS` | `900` | |
| `MAX_WAIT_SECS` | `60` | Long-poll cap. |
| `MAX_PARAMS_BYTES` | `65536` | |
| `MAX_INPUTS` | `16` | Inputs per job (and, separately, outputs). |
| `MAX_INPUT_BYTES` | `68719476736` (64 GiB) | Total input bytes per job; `0` = no limit. Inputs live on the scratch volume while the job runs. |
| `MAX_OUTPUT_PARTS` | `1000` | Part URLs a job's [multipart outputs](#large-outputs) may give, in all (1 to 10000). Each adds 8 KiB (a URL's most) to `POST /jobs`'s body limit, and a queued or running job holds them in memory (see [Large outputs](#large-outputs) for the bound). |
| `INPUT_ALLOW_PRIVATE` | `false` | Allow input and output URLs on loopback, private and link-local addresses: inputs are fetched from them, and outputs sent to them (a `PUT`, or a multipart output's `PUT`s, `POST` and `DELETE`). |
| `CALLBACK_KEY_FILE` | unset | Path to the webhook signing key, at least 32 bytes of text (`openssl rand -hex 32 > key`; surrounding whitespace is ignored). Unset: webhooks are off and a `callback_url` is a `400`. Needs `JOB_USER` (another user, or `server`). See [Webhooks](#webhooks). |
| `CALLBACK_KEY_FILE_PREVIOUS` | unset | During a key rotation, the key before `CALLBACK_KEY_FILE`: jobs submitted under it keep their secret, and every delivery is signed with both. See [Webhooks](#webhooks). |
| `CALLBACK_ALLOW` | empty | Internal webhook receivers: CIDRs, addresses and host names. See [Webhook targets](#webhook-targets). |
| `CALLBACK_ALLOW_HTTP` | `false` | Allow plain http to `CALLBACK_ALLOW` targets (never to anything else). |
| `CALLBACK_MAX_ATTEMPTS` | `25` | Attempts per webhook delivery before it is given up. |
| `CALLBACK_MAX_AGE_SECS` | `86400` (24h) | How long after the state was reached a delivery is still tried. |
| `CALLBACK_TIMEOUT_SECS` | `15` | Bound on one webhook request, connect to last byte (1 to 300). |
| `CALLBACK_MAX_PENDING` | `MAX_QUEUED_JOBS` + `MAX_CONCURRENT_JOBS` | Finished or cancelled jobs whose webhooks are still being delivered, at most; past it, a submit with a `callback_url` is a `503`. |
| `CALLBACK_MAX_PENDING_PER_TENANT` | `CALLBACK_MAX_PENDING` divided by the tenants in `API_KEYS` | The same, per tenant: by default each tenant's fair share, so no group of tenants smaller than all of them can take all the room. |
| `OPENAPI_ENDPOINT` | `auth` | Who may `GET /openapi.json`: `auth` (callers with an API key), `public` (anyone, no key) or `off` (no one: the path is unknown, `404`). See [OpenAPI document](#openapi-document). |
| `METRICS_ENDPOINT` | `auth` | Who may `GET /metrics`: `auth`, `public` or `off`, as for `OPENAPI_ENDPOINT`. A key by default: the numbers are the instance's, across tenants. See [Metrics](#metrics). |
| `HTTP_WORKERS` | `2` | ntex worker threads. Request handling is light; all I/O runs on a separate runtime. |
| `LISTEN_ADDR` | `0.0.0.0:8080` | |
| `RUST_LOG` | `info` | |

## Push vs. pull

Polling is implemented as **long-polling** (`?wait=60`). A client in a loop gets notified within milliseconds of a state change, with at most one open request at a time; with `&wake=progress`, within about a second of a progress change too. It works through any proxy, needs no reconnect or resume logic, and the server keeps no per-client state.

WebSockets (ntex has them behind the `ws` feature) would be about 100 more lines. For jobs that take 10 minutes to 8 hours, they add problems without making anything faster:

- Proxies and load balancers drop idle connections (often after 60s), so you need heartbeats and reconnects.
- Every deploy or restart drops all connections at once.
- A client that was disconnected when the job finished misses the event, so it needs a "catch-up" `GET` anyway. Pull is still required, and push only adds a second path.

For real push there are **[webhooks](#webhooks)**: an optional `callback_url` on submit, POSTed with a Standard Webhooks signature when the job reaches the states you ask for. They hold no connections, survive restarts (pending deliveries live in the manifest), and suit server-to-server callers. They complement polling rather than replace it: a delivery can be late, repeated or given up, so treat one as a cue to `GET /jobs/{id}`, which stays the source of truth. Server-Sent Events would be the middle option: one-way, plain HTTP, and `EventSource` reconnects automatically.

## Several instances

Run one instance per machine (each with its own scratch volume and a unique `INSTANCE_ID`), against one shared bucket or one each. An instance only ever sees, recovers and cleans up its own `jobs/{instance}/` and `keys/{instance}/` prefixes, and a job runs on the instance that accepted it, which also delivers its webhooks. Give instances the same `CALLBACK_KEY_FILE` or different ones: each job's secret comes from the key of the instance that owns it.

Clients route: keep the list of instance URLs, ask each `GET /status` for free capacity, submit to the least busy, move on to the next on a `503`, and remember which URL holds each job id (or read the instance from the id). If an instance is gone for good, its unfinished jobs stay unfinished: resubmit them elsewhere.

## Limitations / next steps

- **No takeover of a dead instance's jobs** (or of their pending webhook deliveries). The key layout is ready for it: an instance could write a heartbeat object, and a peer could adopt a stale instance's unfinished jobs by rewriting their manifests with a conditional PUT (`If-Match` on the ETag), which R2, S3 and RustFS (1.0.7, tested) all enforce atomically.
- The janitor `GET`s every manifest, and `GET /jobs` lists every key of the tenant's (though it reads only the manifests a page needs, and live jobs from memory). That's fine up to thousands of jobs; past that, encode expiry into the key or keep an index.
- No end-to-end checksum is stored with results. If you need one, have the job write a `SHA256SUMS` file (the example job logs checksums).
- In production, give jobcell a RustFS IAM user limited to its bucket instead of the root credentials (it puts, gets, deletes and lists objects, and lists and aborts multipart uploads), and put TLS in front of both ports.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT) at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in
this project by you, as defined in the Apache-2.0 license, shall be dual licensed as above,
without any additional terms or conditions.
