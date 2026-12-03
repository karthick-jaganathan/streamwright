# Orders Harmonization (`kind: DuckDBJob`)

An end-to-end, multi-source DuckDB job: read local Parquet, CSV and JSON files, join and normalize them in SQL, then
merge into a DuckDB warehouse table and export one Parquet file per country.

## What it shows
- **Typed inputs**: `spec.config.min_amount_usd` is a `number` with a default; `--set min_amount_usd=200` is
  converted and checked like any source input (unknown names are rejected).
- **File reads** through a `files` connection whose `roots` are relative to the job's folder (`../../data`: this folder's `data/`).
- **SQL steps**: a materialized temp table (`harmonized_orders`) reused by two consumers, and a view filtered with
  `{{ config.min_amount_usd }}`.
- **Outputs**: a `merge` on `primary_key` into the `fact_orders` table, and a `split_by` export named by the
  `file_name` template (`orders_{country}_{today}.parquet`, `{today}` being the batch date, so a replay overwrites
  the same files).

## Commands
```bash
streamwright validate examples/files/jobs/orders/sync.yaml --graph   # no secrets needed
streamwright plan examples/files/jobs/orders/sync.yaml
streamwright run examples/files/jobs/orders/sync.yaml
streamwright run examples/files/jobs/orders/sync.yaml \
  --overlay examples/files/jobs/orders/sync.local.yaml --set min_amount_usd=200
streamwright state list --url sqlite:///state.db   # the batches, with a runtime.state sqlite (see the DuckDBJob guide)
```

The warehouse (`/tmp/orders_analytics.duckdb`) and the export folder (`/tmp/orders_lake`) are set in `jobs/orders/sync.yaml`;
change them with an overlay. Without `runtime.state` a run keeps no bookkeeping between runs; add
`runtime: {state: {connection: analytics_warehouse}}` to keep batches, receipts and leases in the warehouse's
`streamwright` schema.

## Your own codes with macros

`jobs/campaigns/standardize.yaml` reads `data/campaigns.json`, campaigns of three ad networks, and writes them to
`/tmp/standard_campaigns/campaigns.csv` with the business's own status, channel and bid strategy codes. The codes are
macros in `macros/ad_codes.sql`, which the job lists under `macros:`; any other job can list the same file. A status
without a code fails the run, naming it.

```bash
streamwright run examples/files/jobs/campaigns/standardize.yaml
```
