<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://docs.streamwright.net/img/readme/logo-dark-mode.svg">
    <source media="(prefers-color-scheme: light)" srcset="https://docs.streamwright.net/img/readme/logo.svg">
    <img alt="StreamWright" src="https://docs.streamwright.net/img/readme/logo-tile.svg" height="92">
  </picture>
</div>
<p align="center">
  <a href="https://pypi.org/project/streamwright/"><img src="https://img.shields.io/pypi/v/streamwright.svg" alt="PyPI"></a>
  <a href="https://pypi.org/project/streamwright/"><img src="https://img.shields.io/pypi/pyversions/streamwright.svg" alt="Python"></a>
  <a href="https://github.com/karthick-jaganathan/streamwright/blob/master/LICENSE"><img src="https://img.shields.io/pypi/l/streamwright.svg" alt="License"></a>
  <a href="https://docs.streamwright.net/"><img src="https://img.shields.io/badge/docs-streamwright.net-brightgreen.svg" alt="Docs"></a>
</p>
<p align="center">
  <a href="https://streamwright.net">streamwright.net</a>
  ·
  <a href="https://docs.streamwright.net/">Documentation</a>
  ·
  <a href="https://docs.streamwright.net/quickstart/">Quickstart</a>
  ·
  <a href="https://github.com/karthick-jaganathan/streamwright">GitHub</a>
</p>

# StreamWright

Declarative data pipelines in YAML: read from APIs, files, databases and ads platforms, shape with DuckDB SQL,
write to files, DuckDB, DuckLake or Singer.

- **No per-connector code**: authentication, paging, retries, rate limits and incremental state are configuration.
- **Connectors on demand** from the StreamWright hub: `sw connectors -i <name>`.
- **Jobs**: `kind: DuckDBJob` SQL pipelines with replay-safe writes; `kind: SparkJob` with
  [streamwright-spark](https://pypi.org/project/streamwright-spark/).

## Install

```bash
pip install streamwright
sw connectors -i restapi
```

## Example

A source is a folder: `source.yaml` and one file per stream.

```yaml
# my_api/source.yaml
kind: source
name: my_api
spec:
  secrets:
    api_token: {type: string}
auth:
  provider: restapi
  type: bearer
  token: "{{ secrets.api_token }}"
http:
  base_url: https://api.example.com
```

```yaml
# my_api/streams/items.yaml
requests:
  - name: raw_items
    operation: {path: /v1/items}
transform:
  mode: page
  steps:
    - name: items
      select: SELECT record->>'id' AS id, record->>'name' AS name FROM raw_items
export:
  items: {step: items, primary_key: [id]}
```

```bash
sw validate my_api
STREAMWRIGHT_SECRET_API_TOKEN=... sw run my_api --output jsonl:out
```

## Links

[Documentation](https://docs.streamwright.net/) ·
[Quickstart](https://docs.streamwright.net/quickstart/) ·
[Source code](https://github.com/karthick-jaganathan/streamwright)
