# streamwright serve example

`serve.yaml` serves the Google Ads jobs of [`examples/google_ads/jobs`](../../examples/google_ads/jobs) as a REST API
on `127.0.0.1:8080`, with Swagger UI at `/docs` and Prometheus metrics at `/metrics`. Callers authenticate with an API
key whose SHA-256 digest is in the environment; the manager account a job goes through comes from the key's claims,
never from a request. The service is `serve.yaml` (`kind: serve`); the job entries are in `networks/google_ads.yaml`
(`include: [networks/*.yaml]`: a file per network). Commands below run from the repository root.

```bash
pip install "streamwright[serve]" streamwright-google-ads
export API_KEY=$(openssl rand -hex 32)
export SW_KEY_OPS_SHA256=$(echo -n "$API_KEY" | shasum -a 256 | cut -d' ' -f1)
streamwright validate services/serve/serve.yaml          # without the environment: structure, jobs, manifests
streamwright serve services/serve/serve.yaml
# another terminal, with the jobs' secrets: STREAMWRIGHT_SECRET_DEVELOPER_TOKEN, _CLIENT_ID, _CLIENT_SECRET, _REFRESH_TOKEN
streamwright worker services/serve/serve.yaml --processes 4
```

A dry run of a conversion upload (Google checks the rows, records none):

```bash
curl -H "Authorization: Bearer $API_KEY" -H "Content-Type: application/json" -H "Idempotency-Key: upload-0001" \
     -d "{\"set\": {\"customer_id\": \"1234567890\", \"validate_only\": true},
          \"input\": $(cat examples/google_ads/payloads/conversions/clicks.json)}" \
     http://127.0.0.1:8080/v1/jobs/google_ads.conversions.upload/runs
```

Creating campaigns returns a row per campaign of the request (created, failed or skipped) in the run's
`result.responses.campaigns`. A quick read returns its rows the same way; a large one answers 202 at once, and its
run, once it has succeeded, lists the file to download:

```bash
H=(-H "Authorization: Bearer $API_KEY" -H "Content-Type: application/json")
curl "${H[@]}" -d '{"set": {"customer_id": "1234567890", "name_contains": "Brand"}}' \
     http://127.0.0.1:8080/v1/jobs/google_ads.campaigns.list/runs           # result.responses.campaigns.rows
curl "${H[@]}" -d '{"set": {"customer_id": "1234567890", "start_date": "2026-10-01", "end_date": "2026-10-31"}}' \
     http://127.0.0.1:8080/v1/jobs/google_ads.keywords.performance/runs     # 202: {"run_id": "run_...", ...}
curl "${H[@]}" http://127.0.0.1:8080/v1/runs/RUN_ID                           # poll: result.downloads...files[0].url
curl "${H[@]}" -o keywords.jsonl.gz http://127.0.0.1:8080/v1/runs/RUN_ID/downloads/keywords_export/0
```

The run queue is `queue.db` beside `serve.yaml` (loopback only). For several hosts, set `state: {url: ...}` to a
network database and bind another address; `streamwright systemd install` installs the systemd units. The full
reference is the serve documentation (`docs/jobs/serve`).

To watch the runs and the batches of the jobs they ran, use the console (`pip install streamwright-console`): list
`queue.db` as one of a client's stores ([docs](https://docs.streamwright.net/console/)).
