<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img src="https://query.farm/media-kit/logo/wordmark-light.svg" alt="Query.Farm" width="300">
    </picture>
  </a>
</p>

<h1 align="center">Query Grafana Loki Logs With LogQL and SQL in DuckDB</h1>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-loki/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-loki/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Query-farm/vgi-loki/releases/latest"><img src="https://img.shields.io/github/v/release/Query-farm/vgi-loki?sort=semver&color=45632F" alt="Latest release"></a>
  <a href="https://query.farm/products/orchard/connectors/loki/"><img src="https://img.shields.io/badge/docs-Orchard-D9A441" alt="Documentation on Orchard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-0BSD-blue" alt="License: 0BSD"></a>
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/shields/vgi-worker.svg" alt="vgi worker: query.farm" height="20"></a>
</p>

<p align="center"><b>vgi-loki</b> · a <a href="https://query.farm/vgi/">VGI</a> worker by <a href="https://query.farm">Query.Farm</a></p>

Loki answers LogQL, but the answer is a JSON tree that Grafana draws and nothing else can join.
This worker turns the **Grafana Loki HTTP API** into SQL tables in DuckDB: run LogQL and get
typed log rows or metric rows, filter log lines with a `WHERE` clause that becomes a LogQL
stream selector and line filters, audit streams, volume, fields and ruler state, and join it
all with your Parquet, CSV or warehouse tables.

<p align="center">
  <a href="https://query.farm/products/orchard/connectors/loki/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/products/orchard/orchard-banner-dark.png">
      <img src="https://query.farm/media-kit/products/orchard/orchard-banner-light.png" alt="Documentation and hosting on Orchard: every function and table with runnable examples; run it yourself or let Query.Farm host it" width="640">
    </picture>
  </a>
</p>

## Quick start

```sql
SET allow_extension_repositories = 'allowed';

CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';

INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'loki' AS loki (
  TYPE vgi,
  LOCATION 'github-auto://Query-farm/vgi-loki'
);

-- Log lines per level for the checkout app in the hour before 01:00 UTC
SELECT labels['level'] AS level, value AS lines
FROM loki.main.query(
  'sum by (level) (count_over_time({app="checkout"}[1h]))',
  time := TIMESTAMPTZ '2026-01-01 01:00:00+00'
)
ORDER BY level;

-- Current log volume per app in one namespace
SELECT labels['app'] AS app, round(value, 3) AS lines_per_second
FROM loki.main.query('sum by (app) (rate({namespace="shop"}[5m]))')
ORDER BY lines_per_second DESC;

-- Checkout error lines mentioning a timeout in a two-hour window
SELECT ts, pod, line
FROM loki.main.query_range(
  '{app="checkout", level="error"} |= "timeout"',
  TIMESTAMPTZ '2026-01-01 00:00:00+00',
  TIMESTAMPTZ '2026-01-01 02:00:00+00'
)
ORDER BY ts;
```

## Secrets and configuration

Every function that calls a server reads a DuckDB secret of type `loki`:

| Field | Meaning |
|---|---|
| `BASE_URL` | Server root; `/loki/api/v1/...` (and `/prometheus/api/v1/...` for the ruler) is appended. `http://loki:3100`, `http://loki-gateway.monitoring`, `https://logs-prod-012.grafana.net`. |
| `BEARER_TOKEN` | Sent as `Authorization: Bearer …`. Redacted. |
| `USERNAME` / `PASSWORD` | Basic auth (Grafana Cloud Logs: the numeric instance id and an access-policy token with `logs:read`). Password redacted. |
| `TENANT_ID` | Sent as `X-Scope-OrgID` (multi-tenant Loki). |
| `EXTRA_HEADERS` | JSON object of extra request headers, e.g. `'{"X-Custom": "v"}'`. Redacted. |

```sql
-- Grafana Cloud Logs
CREATE SECRET grafana (TYPE loki, BASE_URL 'https://logs-prod-012.grafana.net',
                       USERNAME '123456', PASSWORD 'glc_...');
-- Self-hosted, one tenant
CREATE SECRET team_a (TYPE loki, BASE_URL 'http://loki-gateway:80', TENANT_ID 'team-a');

SELECT * FROM loki.main.build_info(secret_name := 'team_a');
```

With several secrets, pick one per call with `secret_name := '...'` (the worker asks DuckDB for
that secret by name at bind time). Credentials never enter table-function state or logs.
Requests that get 429, 502, 503 or 504 are retried with exponential backoff, honouring
`Retry-After`; other errors carry the HTTP status and Loki's message. Every request asks for
`X-Loki-Response-Encoding-Flags: categorize-labels`, so stream labels, structured metadata and
parsed labels come back separately instead of merged.

## Documentation

- **[Orchard: Query Grafana Loki Logs With LogQL and SQL](https://query.farm/products/orchard/connectors/loki/)**: every function and table, with examples you can run, and setup for each way to run the worker (release binary, signed Docker image, or your own server).
- [Catalog reference](https://query.farm/products/orchard/connectors/loki/#catalog): the full list of functions and tables with their arguments and columns.
- [What is VGI?](https://query.farm/vgi/): the protocol that connects workers like this one to DuckDB.

<p align="center">
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/products/vgi/vgi-logo.png" alt="VGI: Vector Gateway Interface" width="160"></a>
</p>

## Development

```sh
make check   # everything CI runs: lint, unit tests, SQL tests, metadata lint
```

## License

0BSD, see [LICENSE](LICENSE). Written by [Query.Farm](https://query.farm).

Copyright 2026 Query Farm LLC - https://query.farm
