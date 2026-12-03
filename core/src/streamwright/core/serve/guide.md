# serve guide

## serve.yaml
`streamwright serve SERVE_YAML` is the job CLI as a REST API: `POST /v1/jobs/JOB/runs` with `{"set": {...},
"input": [...]}` is `duckdb run --set ... --input ...`; `streamwright worker SERVE_YAML --processes N` runs what it
queues, N at once (sw_requests in the state store, created at start; `pip install "streamwright[serve]"`).
`streamwright queue purge SERVE_YAML --older-than 30d` deletes ended runs (cron); `queue migrate` upgrades the tables.
`sudo streamwright systemd install` writes the systemd units of serve, worker and a daily purge (`/etc/systemd/system`).

```yaml
# serve.yaml: nothing is reachable unless it is listed
kind: serve                                 # what the file is (required)
bind: 127.0.0.1:8080                        # a non-loopback address needs `auth`
state: {url: "postgresql://sw:{{ secrets.state_password }}@pg/streamwright"}   # optional on loopback: queue.db
# or state: {connection: {provider: postgres, host: pg, database: streamwright, user: sw,
#                         password: "{{ secrets.state_password }}"}, schema: sw}
metrics: {enabled: true}                    # Prometheus text at /metrics (an authenticated caller's jobs)
cors: {origins: ["https://ui.example.com"]} # browser pages of these origins may call the API (no wildcard)
response: {inline_rows: 10000, ttl: 1h}     # response outputs: their max_rows' ceiling; rows cleared after ttl
include: [networks/*.yaml]                  # more job entries: files of `jobs:` (paths relative to each)
auth:
  api_keys: [{id: crm_prod, sha256_env: SW_KEY_CRM_SHA256, claims: {tenant: t1}}]   # digests only
  jwt: {issuer: https://idp.example.com, audience: streamwright, jwks_url: https://idp.example.com/jwks}
jobs:
  client_feed_upload:
    manifest: jobs/client_feed_upload.yaml
    principals: [crm_prod]                  # API key ids or JWT subjects
    set: {tenant_id: {from_claim: tenant}}  # bound (or {value: ...}); every other spec.config input is settable
    payload: {max_bytes: 5MB}
    server_options: {fan_out_concurrency: 4}   # the operator's run flags; never a request's
    limits: {concurrency: 4, rate: {requests: 10, per: 1m}, timeout: 2h, wait_seconds: 30}
    on_busy: reject                         # a run of the same scope is active: 409, or queue
  keywords_export:
    manifest: jobs/keywords_export.yaml
    principals: [crm_prod]
    limits: {timeout: 30m, wait_seconds: 0}  # 0: always 202 at once; callers poll the run
    downloads:                              # file outputs the caller may download (their file_name has {run_id})
      outputs: [keywords_file]
      via: stream                           # stream (default) | url (a pre-signed S3 URL) | location (the path)
      expires: 15m                          # via url: each URL's life (a new one on every GET /v1/runs/ID)
      available_for: 24h                    # then 410; keep the store's own retention at least this long
```

`kind: serve` says what the file is (there is no guessing: without it, it is not a serve.yaml). `streamwright
validate serve.yaml` checks it, its included files and every job it serves (no secret is needed).

## What a request may set
- **Never settable by a request:** inputs bound in serve.yaml, inputs with a `lookup:` (a value would skip the
  lookup), secrets. A request body has only `set`, `input` and `options.async`; anything else is `422`.
- **Refused at start:** a settable text input used in SQL (`sql`, an apply output's `log.sql`, a read `query`, an
  operation's `arguments.query`, a lookup `query`) needs an `enum` or `pattern` of letters, digits and `_ - . : @ +`;
  one used in a connection, `path`, `file_name`, `layout`, `table`, an operation's `arguments.path`/`destination` or
  request `path`, or a lookup `command`/`secret_id`, letters, digits and `_ - : @ + = ,` (no `/ . * ? [ { %`).
  Numbers, booleans and dates are always safe. Also refused: a response output whose `max_rows` is not a fixed
  number or exceeds `response.inline_rows`; a `downloads` output that is not a file output, lacks `{run_id}` in its
  file name (with `runtime.fan_out`, also `{batch_id}`), writes a folder (`partition_by`, `file_size_bytes`), has
  templated `roots`, or is on a store serve cannot read (S3 and local folders; others: `via: location`).

## Run results and downloads
- **A run's result** (`GET /v1/runs/ID`, 200 or 202 with `Location` and `Retry-After`) has each output's counts,
  `responses` (their rows until `response.ttl`, then `expired: true`; workers clear them from the queue) and
  `downloads`: per output its `format`, `compression`, `rows` and `files`, each with `name`, `bytes` (local files)
  and, by `via`, a `url` - serve's own `GET /v1/runs/ID/downloads/OUTPUT/N` (the caller's token; serve streams the
  file), or a pre-signed S3 URL with `expires_at` - or the `location`. After `available_for`: `expired: true`, no
  links, 410. serve reads the files with its own access, never the job's secrets: S3 through the AWS default chain
  (`AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY`, or botocore's chain: profiles, instance and pod roles); a NAS folder
  mounted at the same path as on the workers. `GET /v1/jobs/JOB/status` lists runs without rows or links.

## Included files
- **`include`** splits serve.yaml by network: serve.yaml keeps the service (bind, state, auth, cors, response) and
  each included file only `jobs:` (one level; a name declared twice, a missing file or a glob matching none is an
  error, naming the file), and `kind: serve` if you like: then it validates on its own too. `streamwright validate`
  of a folder checks included files through the serve.yaml naming them. serve and workers read them at start;
  restart both after a change.

## Workers, idempotency and endpoints
- **Idempotency-Key** (required for jobs with apply outputs) is per caller and job, bound to the body (another body:
  `422`), and is the run's job key: a run a worker takes over resumes its batches.
- A worker claims one run per scope at once, renews its claim, runs it in a child process (killed past
  `limits.timeout`); a dead worker's runs are taken over after its claim (a minute) ends. Callers see an error code;
  the cause is in the worker's log and the run's row. Endpoints: `GET /v1/jobs` (each job's inputs, responses and
  downloads), `POST /v1/jobs/JOB/runs|validate`, `GET /v1/jobs/JOB/plan|status`, `GET /v1/runs/ID`,
  `GET /v1/runs/ID/downloads/OUTPUT/N`, `/healthz`, `/readyz`, `/openapi.json` (jobs grouped by the name before their
  first `.`), `/metrics`. Several
  hosts behind a load balancer share one `state` database; `limits.rate` and `concurrency` hold across them.
