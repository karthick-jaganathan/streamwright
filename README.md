<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://docs.streamwright.net/img/readme/logo-dark-mode.svg">
    <source media="(prefers-color-scheme: light)" srcset="https://docs.streamwright.net/img/readme/logo.svg">
    <img alt="StreamWright" src="https://docs.streamwright.net/img/readme/logo-tile.svg" height="92">
  </picture>
</div>
<p align="center">
  <a href="https://opensource.org/licenses/Apache-2.0"><img src="https://img.shields.io/badge/License-Apache%202.0-blue.svg" alt="License"></a>
  <a href="https://www.python.org/downloads/"><img src="https://img.shields.io/badge/python-3.12+-blue.svg" alt="Python"></a>
</p>
<p align="center">
  <a href="https://streamwright.net">streamwright.net</a>
  ·
  <a href="https://docs.streamwright.net/">Documentation</a>
  ·
  <a href="https://docs.streamwright.net/quickstart/">Quickstart</a>
  ·
  <a href="https://pypi.org/project/streamwright/">PyPI</a>
</p>

# StreamWright

**Extract data from APIs, files and databases with YAML source configurations, shape it with SQL, and write it to
files or a warehouse.**

## Overview

A source is described by a folder: `source.yaml` with its inputs (`spec`), sign-in (`auth`) and HTTP defaults, and one
file per stream (campaigns, ad groups, daily performance, ...) in `streams/`. Each stream's requests fetch records,
its `transform` steps shape them with SQL (DuckDB), and its exports are written by the chosen output. The format is
described in [the source format design](docs/design/source-format.md); the examples are in
[`examples/sources/`](examples/sources/).

- **`streamwright`** (or shorthand **`sw`**) ([streamwright](core/README.md)) runs sources: built-in auth, partitions, pagination, async
  report jobs, incremental state, retries and rate limits, SQL transform steps; output as Singer messages, JSONL, CSV,
  TSV or Parquet files, or DuckDB or DuckLake tables.
- **`streamwright validate`** (or **`sw validate`**) checks sources without running them; every finding has its file, line
  and YAML path. JSON Schemas for editor autocomplete are in [`docs/schemas/`](docs/schemas/).
- **`streamwright mcp`** (or **`sw mcp`**) runs the Model Context Protocol (MCP) server for AI coding assistants.
- **Connectors** add APIs that need a vendor SDK, and read files and databases:

| Connector | Package | Reads |
|---|---|---|
| `google_ads` | [streamwright-google-ads](connectors/ads/google_ads/README.md) | Google Ads (SDK, GAQL query builder) |
| `microsoft_ads` | [streamwright-microsoft-ads](connectors/ads/microsoft_ads/README.md) | Microsoft Advertising (SDK, async reports) |
| `meta_ads` | [streamwright-meta-ads](connectors/ads/meta_ads/README.md) | Meta Marketing API (SDK) |
| `files` | [streamwright-files](connectors/readers/files/README.md) | local CSV, TSV, JSON, JSONL and Parquet files |
| `s3` | [streamwright-s3](connectors/readers/s3/README.md) | Amazon S3 and S3-compatible object storage |
| `gcs` | [streamwright-gcs](connectors/readers/gcs/README.md) | Google Cloud Storage |
| `postgres` | [streamwright-postgres](connectors/readers/postgres/README.md) | PostgreSQL (read-only queries) |

See [connectors/README.md](connectors/README.md) for the connector layout and how to write one.

## Installation

```bash
git clone https://github.com/karthick-jaganathan/streamwright.git
cd streamwright
make install                # streamwright: the `streamwright` command (run, validate, connectors)
make install-connectors        # optional: every connector (or e.g. make install-google-ads)
streamwright connectors               # lists the installed connectors
```

`MODE=dev` installs in editable mode. See [INSTALLATION.md](INSTALLATION.md) for every option.

## Quick start

```bash
streamwright validate examples/sources                       # exit status 1 when there are errors
streamwright run examples/sources/readers/files_demo --set data_root=examples/sources/readers/files_demo/data --output jsonl:out/
streamwright run examples/sources/ads/google_ads --set customer_ids=... --secrets ~/.streamwright/google-secrets.yaml
streamwright run examples/sources/ads/google_ads --config clients/acme/google_ads.yaml --output duckdb:acme.duckdb
```

`--config` takes one client's settings (`config` values and the `streams` to run, never secrets), so one source
folder serves every client. Secrets come from `--secrets FILE` or `STREAMWRIGHT_SECRET_<NAME>` environment variables, and are
redacted from every log line. Records go to stdout as Singer messages by default; `--output` writes files
(`jsonl:DIR`, `csv:DIR`, `tsv:DIR`, `parquet:DIR`), or loads DuckDB or DuckLake (`duckdb:PATH`, `ducklake:CATALOG`).

See the [streamwright documentation](https://docs.streamwright.net/) — the [command line](https://docs.streamwright.net/cli/), [outputs](https://docs.streamwright.net/concepts/outputs/) and [logging](https://docs.streamwright.net/cli/#logging-options) — for every option.

## Architecture

StreamWright is layered so that **what to extract** (a customer's YAML source), **how to reach an API** (a connector) and
**when and for whom to run** (orchestration) stay independent:

- **Sources** — declarative extraction (`spec`, `auth`, requests, SQL transforms, exports); no code.
- **streamwright** — the `streamwright` CLI, validation, the run engine, the DuckDB transform and the outputs.
- **Connectors** — vendor access (ad-API SDKs + file/object/db readers), each registered under `streamwright.connectors`.
- **Orchestration** — Dagster pipelines that run `streamwright` per user and network (one shared pipeline across many ad
  networks) locally, in Docker, or as Kubernetes Jobs writing to an object-storage warehouse.

The layers, the `streamwright run` flow and the orchestration flow — with sequence diagrams — are in
[the architecture page](https://docs.streamwright.net/architecture/). Orchestration details are in the
[orchestration documentation](https://github.com/karthick-jaganathan/streamwright-orchestration).

## Repository layout

```
core/          streamwright: the `streamwright` CLI, the runtime and streamwright validate
connectors/<name>/        one distribution per connector, with its own tests and README
examples/sources/        example source folders, validated in CI
examples/<system>/       example jobs per system (DuckDBJob), validated in CI
services/                example configs of the long-running processes: serve (REST API)
docs/                  design documents (connector contract, source format) and the JSON Schemas
tests/                 the core test suite
```

The Dagster orchestration of `streamwright run` (per user and network; subprocess, Docker or Kubernetes) is its own
repository: [streamwright-orchestration](https://github.com/karthick-jaganathan/streamwright-orchestration).

## Docker

```bash
docker compose build                                  # streamwright and the connectors
docker compose run --rm streamwright streamwright validate examples/sources
docker compose run --rm streamwright streamwright run examples/sources/readers/files_demo --set data_root=examples/sources/readers/files_demo/data
```

The orchestration image `streamwright-pipeline:local` (streamwright with the ad and reader connectors, one container per
pipeline node) is built in [streamwright-orchestration](https://github.com/karthick-jaganathan/streamwright-orchestration) — see its
[docker/README.md](https://github.com/karthick-jaganathan/streamwright-orchestration/blob/main/docker/README.md).

## Development

```bash
make install MODE=dev EXTRAS=serve && make install-connectors MODE=dev
pip install pytest jsonschema responses httpx ruff
make test                   # lint, then core, reader and http connector tests (make test-all: every test)
make validate               # streamwright validate --strict examples
make check                  # what CI checks
```

Adding a connector: see [connectors/README.md](connectors/README.md) and the
[connector contract](docs/design/connector-contract.md). User documentation:
<https://docs.streamwright.net/>.

## License

Apache License 2.0 - see [LICENSE](LICENSE).
