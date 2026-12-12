# jobcell

jobcell is a small job server (ntex, ~2.5k lines of Rust including comments). It runs long, IO-heavy jobs on local block storage, uploads the results to RustFS (or any S3, through a small built-in SigV4 client), and gives the caller presigned download URLs. There is no database: the bucket holds all persistent state.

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

All endpoints except `/healthz` require `Authorization: Bearer <api key>`.

| Method | Path | Description |
|---|---|---|
| `POST` | `/jobs` | Body `{"params": <any JSON>, "inputs": [{"name": "audio.flac", "url": "https://…"}], "outputs": [{"name": "clip.mp4", "url": "https://…"}]}`, all optional (params max `MAX_PARAMS_BYTES`, at most `MAX_INPUTS` inputs). Returns `202` with the job, or `503` + `Retry-After` when the queue is full. With an `Idempotency-Key` header, see [Idempotency](#idempotency). |
| `GET` | `/jobs/{id}?wait=N` | Job status. If the job is still in progress, `wait` long-polls for up to N seconds (capped at `MAX_WAIT_SECS`) until the state changes. A running job shows its latest `progress`. Once `succeeded`, the response contains presigned `files[].url`. A `failed` job has `error`. Both have `log_url`. |
| `GET` | `/status` | This instance's capacity: `{"instance", "slots", "running", "queued", "max_queued"}`. For clients choosing between instances. |
| `GET` | `/jobs` | The caller's unexpired jobs, newest first. No URLs. |
| `DELETE` | `/jobs/{id}` | Queued or running: kills the job and deletes it (`202`). Finished: deletes its results now (`204`). |
| `GET` | `/healthz` | Liveness. |

States: `queued → running → uploading → succeeded | failed`. A cancelled job is deleted, so it becomes `404`.

Job ids are `{instance}.{uuid}`: any id says which instance owns it (see [Several instances](#several-instances)).

**Inputs.** Each input is fetched (`GET`, following redirects) into `$JOB_INPUT_DIR/{name}` when the job starts, before the command runs, and fetched again if the job is re-run after a restart. Typically the URLs are presigned links into the caller's own bucket, so jobcell never holds the caller's credentials. Names match `[A-Za-z0-9._-]` and don't start with a dot. A `4xx` fails the job at once (an expired link, a missing object); network errors, `5xx` and `429` are retried. URLs are never returned by the API, and query strings (where presigned signatures live) are stripped from logs and errors. By default, URLs that are or resolve to loopback, private, link-local and other non-public addresses are refused, so a tenant can't make the server fetch from its own network; set `INPUT_ALLOW_PRIVATE=true` when inputs live on a private object store. "Public" means globally reachable in IANA's special-purpose registries: `192.0.0.0/24` (which holds a cloud metadata address) and the other special blocks are not, IPv6 forms that carry an IPv4 address (NAT64 `64:ff9b::/96`, 6to4 `2002::/16`, IPv4-mapped, -compatible and -translated) are judged by that address, and any other IPv6 address must be global unicast (`2000::/3`, minus Teredo, benchmarking and documentation). The check runs on the resolved addresses, and the connection goes to exactly those: `HTTP_PROXY`, `HTTPS_PROXY` and `ALL_PROXY` are ignored, since a proxy would connect past it.

**Outputs.** By default every file the job writes is kept in the server's bucket and served through presigned `files[].url`. A declared output is delivered instead: when the job succeeds, `$JOB_OUTPUT_DIR/{name}` is uploaded with one `PUT` to its URL (typically presigned into the caller's bucket, at most 5 GiB) and listed under `delivered` (name and size) rather than `files`. A declared output the job didn't write fails the job. Output URLs follow the same rules as input URLs: same name charset, never returned by the API, non-public addresses refused unless `INPUT_ALLOW_PRIVATE=true`. So a job can read from and write to the caller's storage while the server never holds the caller's credentials.

### Idempotency

Send `Idempotency-Key: <any string up to 255 chars>` with `POST /jobs` to make retries safe. If a job submitted with the same key is queued, running, or succeeded (and not expired), that job is returned with `200` and `Idempotent-Replayed: true` instead of starting another. If it failed or was cancelled, the key starts a new job. Reusing a key with different `params` or input or output *names* is a `409` (URLs may differ, since presigned links change on every request). Keys are per tenant and per instance.

A typical client derives the key from what the job is for (`video:ABCD:asr:run-3`), so a client that crashes between submitting and recording the job id can simply submit again.

Presigned URLs are minted on every `GET`. They last `PRESIGN_TTL_SECS`, never longer than the job's `expires_at`. If a URL goes stale, call `GET` again for a fresh one. Another tenant's job looks exactly like a missing one (`404`).

## The job contract

`JOB_COMMAND` is executed directly (no shell, no argument interpolation), with:

| | |
|---|---|
| cwd / `$JOB_WORK_DIR` | `/scratch/<job id>/` on the scratch volume. Deleted after the upload. The server never follows a link the job leaves in it (see [Security](#security)). |
| `$JOB_PARAMS` | Path to `params.json` (the request's `params`). |
| `$JOB_INPUT_DIR` | The request's `inputs`, already fetched, as `$JOB_INPUT_DIR/{name}`. |
| `$JOB_OUTPUT_DIR` | Every regular file in here (recursively) is uploaded as a result. Links, FIFOs and devices are skipped, and a directory is entered only if it is one, not a link to one. |
| `$JOB_PROGRESS` | Optional: write JSON here (write a temp file, then rename over it) and `GET /jobs/{id}` shows it as `progress` while the job runs, e.g. `{"message": "transcribing", "fraction": 0.4}`. A regular file of at most 16 KiB; anything else is ignored. |
| `$JOB_ERROR_FILE` | Optional: on failure, write a short reason here and it becomes the job's `error` (instead of just the exit status). A regular file of at most 16 KiB, like `$JOB_PROGRESS`. |
| `$JOB_ID`, `$JOB_TENANT`, `$JOB_ATTEMPT` | |
| stdout + stderr | Captured to `job.log` and exposed as `log_url`. |
| exit code | `0` = succeeded; anything else = failed. |
| signals | `SIGTERM` to the whole process group on cancel, timeout, or shutdown. `SIGKILL` 15s later. |

### Persistent workers (`JOB_MODE=worker`)

By default `JOB_COMMAND` runs once per job. For jobs with expensive setup (a model loaded into GPU memory, say), `JOB_MODE=worker` keeps `MAX_CONCURRENT_JOBS` long-lived `JOB_COMMAND` processes instead, each set up once, so a job pays only for its own work. The protocol is JSON lines:

```text
worker -> server  {"ready": true}                                    once, when it can take jobs
server -> worker  {"id": …, "tenant": …, "attempt": 1, "work_dir": …, "params": …,
                   "input_dir": …, "output_dir": …, "progress": …, "error_file": …}
worker -> server  {"ok": true}  or  {"ok": false, "error": "why"}    after each job
```

The request's paths mean what the per-job env vars mean. A worker gets `$JOB_WORKER_SLOT` (0, 1, …) instead of per-job env vars, runs one job at a time, and should exit when its stdin closes. Stdout lines that aren't protocol messages are logged rather than parsed, and stderr goes to the running job's `job.log` (or the server's log between jobs). Cancelling or timing out a job kills its worker; a worker that dies mid-job fails that job; either way a fresh worker replaces it (with backoff if it keeps failing to start). `GET /status` reports `idle_workers`, and `WORKER_READY_TIMEOUT_SECS` (default 1800) bounds how long a worker may take to say it's ready. [examples/example-job.rs](examples/example-job.rs) speaks both modes.

The job's environment is the server's minus `API_KEYS` and every `S3_*`, `CALLBACK_*` and `RUSTFS_*` variable, and the job can't read the server's own environment through `/proc` either; [Security](#security) says what a job can still reach. A job can be re-run after a server restart, so jobs must be safe to repeat from scratch. [examples/example-job.rs](examples/example-job.rs) is a demo job (the default `JOB_COMMAND` in the image; `cargo build --example example-job`). It writes N random files and logs their SHA-256. Params: `size_mb`, `files`, `sleep`, `fail`.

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
│   ├── manifest.json     job state, rewritten on every transition
│   ├── job.log
│   └── files/{name}      uploaded before the final manifest is written
└── keys/{instance}/{tenant}/{sha256(key)}.json   Idempotency-Key -> job id
```

- **Auth.** `API_KEYS="tenant:key,…"` comes from the environment and is held in memory as `sha256(key) → tenant`. The object prefix uses the **tenant name, not the key**. Presigned URLs contain the object path, so putting the key in the path would hand it to anyone who receives a download link. Job IDs are random UUIDv4s.
- **Queue.** The queue is a FIFO semaphore with `MAX_CONCURRENT_JOBS` slots, held in memory. A job's manifest is written *before* the `202` response, so accepted jobs survive a crash. At startup the server scans *its own instance's* manifests in `queued`/`running`/`uploading`, wipes `/scratch`, and re-queues those jobs (inputs are fetched again). After `MAX_ATTEMPTS` interrupted runs, a job is marked failed.
- **What counts as a manifest.** Only `jobs/{instance}/{tenant}/{job id}/manifest.json` itself, with a valid tenant name and job id, and only if it names that tenant and job. A job's result files sit under its own prefix with names it chooses, so a result named `manifest.json` (or `x/manifest.json`) is just a file.
- **Expiry.** Two layers:
  1. **Lazy:** a `GET` on an expired job returns `404` and deletes it. Expired results are never served, even if nothing else has run yet.
  2. **Janitor:** every `JANITOR_INTERVAL_SECS`, the server lists `jobs/{instance}/`, deletes expired jobs (and their idempotency keys), and deletes orphaned files with no manifest. Timing is to the second.

  As a safety net for an instance that never comes back, give the bucket a lifecycle rule when you provision it (expire objects a couple of days after `RESULT_TTL_SECS`).
- **Bucket.** Created at startup if it doesn't exist. Result files are uploaded with a single PUT each, so one file can be at most 5 GiB (have a job split anything larger).

## Security

Tenants are API-key holders who may be hostile to each other. The job command is the operator's code, but it processes tenant input, so a crafted input can take it over. What follows is what such a job can and can't reach.

**What a job can't do:**

- **Read the server's environment** (the S3 keys, every tenant's API key). The job's environment is the server's minus `API_KEYS` and every `S3_*`, `CALLBACK_*` and `RUSTFS_*` variable. The server also makes itself non-dumpable at startup (`prctl(PR_SET_DUMPABLE, 0)`), so a process of its own user can't read `/proc/<server>/environ` or `/mem`, `ptrace` it, or get a core dump of it. `execve` resets the flag, so jobs themselves are unaffected.
- **Make the server read or write a file for it.** The work dir is the job's to change, so the server walks every path below the scratch dir one component at a time with `O_NOFOLLOW` (the effect of `openat2`'s `RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS`) and reads only regular files, without blocking. A link, a FIFO or a device in place of `$JOB_PROGRESS`, `$JOB_ERROR_FILE` or a result is ignored. The log is uploaded from the server's own handle on it, never by path. What the server writes there (params, inputs, progress) it creates new, never through a link.
- **Pass a result off as the server's state.** Result files are never taken for manifests (see [What counts as a manifest](#how-the-state-works-without-a-database)).

**Jobs as another user (`JOB_USER`).** By default a job runs as the server's own user, so it can still read every file the server can read and send the server signals (`kill $PPID`). `JOB_USER=server` says so explicitly: jobs run as the server's own user, as when it is unset, by the operator's choice. Set `JOB_USER=<uid>:<gid>` to run jobs, and workers, as another user instead; then a job can read no file only the server can (mode `0400`), can't get back to the server's user, and can't signal or trace the server. The server then needs:

- `CAP_SETUID` and `CAP_SETGID`, to start jobs as that user;
- `CAP_KILL`, to stop them: a cancel, a timeout and a shutdown signal another user's processes;
- to be in that group (or hold `CAP_DAC_OVERRIDE`), to read and remove what jobs write;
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
| `JOB_COMMAND` | required | Executable to run per job (or as each persistent worker). |
| `JOB_MODE` | `oneshot` | `oneshot`: one process per job. `worker`: persistent workers (see above). |
| `WORKER_READY_TIMEOUT_SECS` | `1800` | Worker mode: how long a worker may take to report ready. |
| `SCRATCH_DIR` | `/scratch` | Wiped at startup. |
| `JOB_USER` | unset | `<uid>:<gid>`: run jobs (and workers) as this user and group instead of the server's own. `server`: run them as the server's own user, explicitly. See [Security](#security). |
| `MAX_CONCURRENT_JOBS` | `2` | Also bounds scratch usage: a slot is held through the upload. In worker mode, the number of workers. |
| `MAX_QUEUED_JOBS` | `100` | Beyond this, `POST` returns `503`. |
| `MAX_ATTEMPTS` | `3` | Runs interrupted by restarts before giving up. |
| `JOB_TIMEOUT_SECS` | `32400` (9h) | |
| `RESULT_TTL_SECS` | `259200` (3d) | Counted from when the job finishes. |
| `PRESIGN_TTL_SECS` | `3600` | Max 7 days (SigV4 limit). |
| `JANITOR_INTERVAL_SECS` | `900` | |
| `MAX_WAIT_SECS` | `60` | Long-poll cap. |
| `MAX_PARAMS_BYTES` | `65536` | |
| `MAX_INPUTS` | `16` | Inputs per job (and, separately, outputs). |
| `MAX_INPUT_BYTES` | `68719476736` (64 GiB) | Total input bytes per job; `0` = no limit. Inputs live on the scratch volume while the job runs. |
| `INPUT_ALLOW_PRIVATE` | `false` | Allow input URLs on loopback/private/link-local addresses. |
| `HTTP_WORKERS` | `2` | ntex worker threads. Request handling is light; all I/O runs on a separate runtime. |
| `LISTEN_ADDR` | `0.0.0.0:8080` | |
| `RUST_LOG` | `info` | |

## Push vs. pull

Polling is implemented as **long-polling** (`?wait=60`). A client in a loop gets notified within milliseconds of a state change, with at most one open request at a time. It works through any proxy, needs no reconnect or resume logic, and the server keeps no per-client state.

WebSockets (ntex has them behind the `ws` feature) would be about 100 more lines. For jobs that take 10 minutes to 8 hours, they add problems without making anything faster:

- Proxies and load balancers drop idle connections (often after 60s), so you need heartbeats and reconnects.
- Every deploy or restart drops all connections at once.
- A client that was disconnected when the job finished misses the event, so it needs a "catch-up" `GET` anyway. Pull is still required, and push only adds a second path.

If you want real push, add a **webhook**: an optional `callback_url` on submit, POSTed with an HMAC signature when the job finishes. It holds no connections, survives restarts if you persist pending deliveries in the manifest, and suits server-to-server callers. Server-Sent Events are the middle option: one-way, plain HTTP, and `EventSource` reconnects automatically.

## Several instances

Run one instance per machine (each with its own scratch volume and a unique `INSTANCE_ID`), against one shared bucket or one each. An instance only ever sees, recovers and cleans up its own `jobs/{instance}/` and `keys/{instance}/` prefixes, and a job runs on the instance that accepted it.

Clients route: keep the list of instance URLs, ask each `GET /status` for free capacity, submit to the least busy, move on to the next on a `503`, and remember which URL holds each job id (or read the instance from the id). If an instance is gone for good, its unfinished jobs stay unfinished: resubmit them elsewhere.

## Limitations / next steps

- **No takeover of a dead instance's jobs.** The key layout is ready for it: an instance could write a heartbeat object, and a peer could adopt a stale instance's unfinished jobs by rewriting their manifests with a conditional PUT (`If-Match` on the ETag), which R2, S3 and RustFS (1.0.7, tested) all enforce atomically.
- `GET /jobs` and the janitor `GET` every manifest. That's fine up to thousands of jobs; past that, encode expiry into the key or keep an index.
- No end-to-end checksum is stored with results. If you need one, have the job write a `SHA256SUMS` file (the example job logs checksums).
- In production, give jobcell a RustFS IAM user limited to its bucket instead of the root credentials, and put TLS in front of both ports.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT) at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in
this project by you, as defined in the Apache-2.0 license, shall be dual licensed as above,
without any additional terms or conditions.
