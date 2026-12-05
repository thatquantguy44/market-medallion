# AAII optional alerts

`alerts.example.yml` configures optional Slack run alerts independently of
AAII's existing runtime YAML. Copy it to ignored `alerts.local.yml` only when
needed; see the [Slack setup/runbook](../../docs/deployment/slack_alerts.md).
Missing or disabled settings make no network request. Secrets remain in the
named environment variable; the success/failure sensors default stopped. Set `slack.on_success` and
`slack.on_failure` independently; defaults are false/true respectively.

## Additional directory exports

Optional automatic copies are independently configured for this pipeline. See
[the common setup guide](../../docs/development/additional_exports.md) and
[disabled example](exports.example.yml). Parquet is the default; CSV and JSONL
are available. Existing native publications and activation/use gates still apply.
