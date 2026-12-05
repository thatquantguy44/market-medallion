# NAAIM outbound network settings

NAAIM remains paused. These settings do not resume it or start its schedule.
Copy `network.example.yml` to ignored `network.local.yml`, then edit its `network`
section. See the [shared contract](../../docs/development/outbound_http.md).
Paths such as `ca_bundle` resolve relative to this configuration file.

After explicit resumption, pass this file to the existing CLI with
`--network-config config/naaim_exposure_public_delayed/network.local.yml`, or set
Dagster asset config `network_config_path` to the same path. The stopped schedule
can pass the path from `NAAIM_NETWORK_CONFIG`. The existing root and permission
reference remain required; health/export commands do not load or probe this file.

For a named proxy, use `proxy_url_env: NAAIM_PROXY_URL` and supply that environment
variable from your trusted local `.env` or worker environment. Otherwise standard
HTTP_PROXY/HTTPS_PROXY/ALL_PROXY variables apply, with lowercase preferred.
Keep URLs with credentials outside YAML. No `.env` is executed by the library.
Use `mode: direct` where proxy use is prohibited, or `mode: proxy` where direct
fallback is prohibited. In auto mode, `preferred_route` chooses which route is
tested first and `fallback: false` pins it. Explicit NO_PROXY rules always select
direct for excluded hosts, including redirects.

## Optional Slack alerts

`alerts.example.yml` is independent of acquisition/runtime settings. Copy it to
ignored `alerts.local.yml` when needed; see the
[Slack setup/runbook](../../docs/deployment/slack_alerts.md). Absent or disabled
settings make no request; credentials stay in the named environment variable.
The pipeline's success/failure sensors default stopped. Set `slack.on_success` and
`slack.on_failure` independently; defaults are false/true respectively.

## PostgreSQL primary

The retained operative root `data/naaim-exposure-public-delayed` is bound to
`additional_market_data.naaim_exposure_public_delayed`, role `naaim_writer`.
Copy/use `postgres.example.yml` as ignored `postgres.local.yml`; supply its
password environment variable to CLI/workers. The existing launcher exports this
project's private `.env`. NAAIM remains paused.

```bash
.venv/bin/python -m market_data_pipeline.pipelines.naaim_exposure_public_delayed --root data/naaim-exposure-public-delayed --migrate-postgres config/naaim_exposure_public_delayed/postgres.local.yml
```

This migration is offline and retryable, preserves raw/recovery files and activates
no capture/schedule. Reads, writes, health, export and retention use native PG
after binding and refuse without it. `silver/versions.json` is retained recovery
evidence. `gold/latest.json` is a derivative; a failed file publication can be
retried while PG remains authoritative. Applied retention commits the PG retained
state before removing expired files; a crash may leave extra held files.
See [native contract](../../specs/spec007/postgres_primary_contract.md).

## Additional directory exports

Optional automatic copies are independently configured for this pipeline. See
[the common setup guide](../../docs/development/additional_exports.md) and
[disabled example](exports.example.yml). Parquet is the default; CSV and JSONL
are available. Existing native publications and activation/use gates still apply.
