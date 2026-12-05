# Final additional-export implementation delta from staged OTC-T09

```diff
diff --git a/DAGSTER.md b/DAGSTER.md
index afe69ed..daebb4a 100644
--- a/DAGSTER.md
+++ b/DAGSTER.md
@@ -58,6 +58,26 @@ status is separate from these job definitions and stored activation states. A FI
 explicitly bound to PostgreSQL requires its configured password environment
 variable in the worker and fails closed rather than using retained SQLite/JSON files.
 
+## Optional additional directory exports
+
+Each pipeline can opt into automatic copies after a successful native run or
+research publication. [Setup and format contract](docs/development/additional_exports.md)
+cover independent `exports.enabled`, multiple directories and `file_type`
+(default parquet; csv/jsonl also supported). AAII, SEC, Reg SHO, FINRA short
+volume and FOMC use the `exports` block in their existing runtime YAML. NAAIM and
+both Presidential jobs accept optional `exports_config_path` pointing to that
+pipeline's exports-only YAML. OTC exposes its fixture CLI option and has no job.
+FINRA acquisition-only commands remain ingestion-only; the job exports after
+its verified publication. No stopped schedule or live/access gate is changed.
+
+Each destination has an independent atomic current pointer and immutable export
+generations. A failed copy is reported as the additional_exports phase, with
+Dagster retries disabled for that failure; native committed data and audit remain
+successful. Inspect the returned export report before retrying delivery. Missing
+or disabled settings preserve the current job behavior. Examples stay disabled;
+NAAIM remains paused and ICI remains permission-gated. No private runtime config
+or instance activation state was changed to implement this option.
+
 ## Schedules
 
 These are **code defaults**, checked against the definitions. Cron uses the
diff --git a/MANIFEST.in b/MANIFEST.in
index fd497e6..f767d14 100644
--- a/MANIFEST.in
+++ b/MANIFEST.in
@@ -49,3 +49,5 @@ recursive-include specs/spec021/evidence *.json
 
 include .claude/settings.json
 recursive-include agents/egm-native-marketplace *.json
+
+recursive-include specs/spec022/evidence *.json
diff --git a/config/aaii/README.md b/config/aaii/README.md
index 79c4aa4..c50b1c4 100644
--- a/config/aaii/README.md
+++ b/config/aaii/README.md
@@ -6,3 +6,10 @@ needed; see the [Slack setup/runbook](../../docs/deployment/slack_alerts.md).
 Missing or disabled settings make no network request. Secrets remain in the
 named environment variable; the success/failure sensors default stopped. Set `slack.on_success` and
 `slack.on_failure` independently; defaults are false/true respectively.
+
+## Additional directory exports
+
+Optional automatic copies are independently configured for this pipeline. See
+[the common setup guide](../../docs/development/additional_exports.md) and
+[disabled example](exports.example.yml). Parquet is the default; CSV and JSONL
+are available. Existing native publications and activation/use gates still apply.
diff --git a/config/finra_otc_transparency/README.md b/config/finra_otc_transparency/README.md
index 4550c35..2255c9f 100644
--- a/config/finra_otc_transparency/README.md
+++ b/config/finra_otc_transparency/README.md
@@ -13,3 +13,10 @@ Fixture stores can explicitly use `migrate-postgres --invented-fixture` with the
 same two arguments after the existing v1-to-v2 migration. Bound roots always use
 PostgreSQL; the original SQLite file is retained only for recovery. Missing PG
 fails closed. This command does not activate jobs or schedules.
+
+## Additional directory exports
+
+Optional automatic copies are independently configured for this pipeline. See
+[the common setup guide](../../docs/development/additional_exports.md) and
+[disabled example](exports.example.yml). Parquet is the default; CSV and JSONL
+are available. Existing native publications and activation/use gates still apply.
diff --git a/config/finra_short_sale_volume/README.md b/config/finra_short_sale_volume/README.md
index b9bf4c8..c512963 100644
--- a/config/finra_short_sale_volume/README.md
+++ b/config/finra_short_sale_volume/README.md
@@ -199,3 +199,10 @@ their contracts; the internal native attempt ordinal is excluded from logical
 replay state. Health stays DEGRADED as before migration and PRESERVE_ALL deletion
 is disabled. Explicit replay can still build a separate SQLite recovery artifact;
 select PG for that rebuilt root only through a separate verified migration.
+
+## Additional directory exports
+
+Optional automatic copies are independently configured for this pipeline. See
+[the common setup guide](../../docs/development/additional_exports.md) and
+[disabled example](exports.example.yml). Parquet is the default; CSV and JSONL
+are available. Existing native publications and activation/use gates still apply.
diff --git a/config/finra_short_sale_volume/acquisition.example.yml b/config/finra_short_sale_volume/acquisition.example.yml
index 45f9b1f..d0216ca 100644
--- a/config/finra_short_sale_volume/acquisition.example.yml
+++ b/config/finra_short_sale_volume/acquisition.example.yml
@@ -28,3 +28,11 @@ limits:
   max_attempts: 3
   max_wait_seconds: 60
   max_duration_seconds: 300
+
+# Optional additional local copies; disabled until paths and source use are configured.
+exports:
+  enabled: false
+  directories:
+    - ../../exports/research
+    - ../../exports/secondary
+  file_type: parquet  # parquet (default), csv, or jsonl
diff --git a/config/finra_short_sale_volume/pipeline.example.yml b/config/finra_short_sale_volume/pipeline.example.yml
index b133be6..05ebe1d 100644
--- a/config/finra_short_sale_volume/pipeline.example.yml
+++ b/config/finra_short_sale_volume/pipeline.example.yml
@@ -12,3 +12,11 @@ approved_use:
 limits:
   max_bytes: 20971520
   max_rows: 5000
+
+# Optional additional local copies; disabled until paths and source use are configured.
+exports:
+  enabled: false
+  directories:
+    - ../../exports/research
+    - ../../exports/secondary
+  file_type: parquet  # parquet (default), csv, or jsonl
diff --git a/config/fomc_meeting_minutes/README.md b/config/fomc_meeting_minutes/README.md
index b8c3202..ee22b49 100644
--- a/config/fomc_meeting_minutes/README.md
+++ b/config/fomc_meeting_minutes/README.md
@@ -283,3 +283,10 @@ access; plan/record/check/assessment read local artifacts without connecting.
 See the [runbook](../../docs/deployment/fomc_runbook.md#offline-extraction-quality-workflow)
 for commands and acceptance links. A no-native-fix assessment is scoped to its
 completed review batch; it does not certify all text or change chunk eligibility.
+
+## Additional directory exports
+
+Optional automatic copies are independently configured for this pipeline. See
+[the common setup guide](../../docs/development/additional_exports.md) and
+[disabled example](exports.example.yml). Parquet is the default; CSV and JSONL
+are available. Existing native publications and activation/use gates still apply.
diff --git a/config/fomc_meeting_minutes/pipeline.example.yml b/config/fomc_meeting_minutes/pipeline.example.yml
index 3bc843f..3cdb55c 100644
--- a/config/fomc_meeting_minutes/pipeline.example.yml
+++ b/config/fomc_meeting_minutes/pipeline.example.yml
@@ -17,3 +17,11 @@ network:
   mode: auto
   preferred_route: proxy
   fallback: true
+
+# Optional additional local copies; disabled until paths and source use are configured.
+exports:
+  enabled: false
+  directories:
+    - ../../exports/research
+    - ../../exports/secondary
+  file_type: parquet  # parquet (default), csv, or jsonl
diff --git a/config/naaim_exposure_public_delayed/README.md b/config/naaim_exposure_public_delayed/README.md
index ba8978a..7be80ec 100644
--- a/config/naaim_exposure_public_delayed/README.md
+++ b/config/naaim_exposure_public_delayed/README.md
@@ -48,3 +48,10 @@ evidence. `gold/latest.json` is a derivative; a failed file publication can be
 retried while PG remains authoritative. Applied retention commits the PG retained
 state before removing expired files; a crash may leave extra held files.
 See [native contract](../../specs/spec007/postgres_primary_contract.md).
+
+## Additional directory exports
+
+Optional automatic copies are independently configured for this pipeline. See
+[the common setup guide](../../docs/development/additional_exports.md) and
+[disabled example](exports.example.yml). Parquet is the default; CSV and JSONL
+are available. Existing native publications and activation/use gates still apply.
diff --git a/config/postgres.example.yml b/config/postgres.example.yml
index 2704390..7515176 100644
--- a/config/postgres.example.yml
+++ b/config/postgres.example.yml
@@ -28,3 +28,11 @@ operations:
   # Set true only after verifying your permission for recurring acquisition.
   # Dagster's live schedule also remains STOPPED until explicitly enabled.
   scheduled_live_access: false
+
+# Optional additional local copies; disabled until paths and source use are configured.
+exports:
+  enabled: false
+  directories:
+    - ../../exports/research
+    - ../../exports/secondary
+  file_type: parquet  # parquet (default), csv, or jsonl
diff --git a/config/presidential_research/README.md b/config/presidential_research/README.md
index 701c1a2..3e4a143 100644
--- a/config/presidential_research/README.md
+++ b/config/presidential_research/README.md
@@ -16,3 +16,10 @@ Migration is explicit, locked, transactional and retryable. Backup/restore build
 a verified separate SQLite recovery artifact from admitted captures; it never
 copies stale recovery data as current primary state. The command activates no
 provider access, job or schedule. See the [native contract](../../specs/spec016/postgres_primary_contract.md).
+
+## Additional directory exports
+
+Optional automatic copies are independently configured for this pipeline. See
+[the common setup guide](../../docs/development/additional_exports.md) and
+[disabled example](exports.example.yml). Parquet is the default; CSV and JSONL
+are available. Existing native publications and activation/use gates still apply.
diff --git a/config/reg_sho_thresholds/README.md b/config/reg_sho_thresholds/README.md
index be5c947..bbad844 100644
--- a/config/reg_sho_thresholds/README.md
+++ b/config/reg_sho_thresholds/README.md
@@ -94,3 +94,10 @@ ignored `alerts.local.yml` when needed; see the
 settings make no request; credentials stay in the named environment variable.
 The pipeline's success/failure sensors default stopped. Set `slack.on_success` and
 `slack.on_failure` independently; defaults are false/true respectively.
+
+## Additional directory exports
+
+Optional automatic copies are independently configured for this pipeline. See
+[the common setup guide](../../docs/development/additional_exports.md) and
+[disabled example](exports.example.yml). Parquet is the default; CSV and JSONL
+are available. Existing native publications and activation/use gates still apply.
diff --git a/config/reg_sho_thresholds/pipeline.example.yml b/config/reg_sho_thresholds/pipeline.example.yml
index 374c671..e5442e0 100644
--- a/config/reg_sho_thresholds/pipeline.example.yml
+++ b/config/reg_sho_thresholds/pipeline.example.yml
@@ -48,3 +48,11 @@ partitions:
     manifest: ../../manifests/reg-sho-nyse.yml
     input: ../../data/reg_sho_thresholds/NYSEAMEXth20261103.txt
     source_url: https://www.nyse.com/api/regulatory/threshold-securities/download?selectedDate=2026-11-03&market=NYSE%20American
+
+# Optional additional local copies; disabled until paths and source use are configured.
+exports:
+  enabled: false
+  directories:
+    - ../../exports/research
+    - ../../exports/secondary
+  file_type: parquet  # parquet (default), csv, or jsonl
diff --git a/config/sec_fails_to_deliver/README.md b/config/sec_fails_to_deliver/README.md
index 7e56d17..a8a7b48 100644
--- a/config/sec_fails_to_deliver/README.md
+++ b/config/sec_fails_to_deliver/README.md
@@ -183,3 +183,10 @@ ignored `alerts.local.yml` when needed; see the
 settings make no request; credentials stay in the named environment variable.
 The pipeline's success/failure sensors default stopped. Set `slack.on_success` and
 `slack.on_failure` independently; defaults are false/true respectively.
+
+## Additional directory exports
+
+Optional automatic copies are independently configured for this pipeline. See
+[the common setup guide](../../docs/development/additional_exports.md) and
+[disabled example](exports.example.yml). Parquet is the default; CSV and JSONL
+are available. Existing native publications and activation/use gates still apply.
diff --git a/config/sec_fails_to_deliver/pipeline.example.yml b/config/sec_fails_to_deliver/pipeline.example.yml
index f85e4b9..972a08c 100644
--- a/config/sec_fails_to_deliver/pipeline.example.yml
+++ b/config/sec_fails_to_deliver/pipeline.example.yml
@@ -55,3 +55,11 @@ partitions:
     input: ../../data/sec_ftd/cnsfails202609b.zip
     coverage_evidence: null
     source_url: https://www.sec.gov/files/data/other/fails-deliver-data/cnsfails202609b.zip
+
+# Optional additional local copies; disabled until paths and source use are configured.
+exports:
+  enabled: false
+  directories:
+    - ../../exports/research
+    - ../../exports/secondary
+  file_type: parquet  # parquet (default), csv, or jsonl
diff --git a/src/market_data_pipeline/pipelines/aaii/backfill.py b/src/market_data_pipeline/pipelines/aaii/backfill.py
index dc60015..297bcec 100644
--- a/src/market_data_pipeline/pipelines/aaii/backfill.py
+++ b/src/market_data_pipeline/pipelines/aaii/backfill.py
@@ -20,6 +20,7 @@ def backfill(
     quarantine=False,
     dsn=None,
     captured_at=None,
+    exports=None,
 ) -> dict:
     manifest = load_manifest(manifest_path)
     if manifest.format != "xls":
@@ -46,4 +47,4 @@ def backfill(
                 "on_invalid": "quarantine" if quarantine else "error",
             },
         )
-        return promote_capture(root, envelope, payload, manifest, directory, dsn)
+        return promote_capture(root, envelope, payload, manifest, directory, dsn, exports=exports)
diff --git a/src/market_data_pipeline/pipelines/aaii/cli.py b/src/market_data_pipeline/pipelines/aaii/cli.py
index a769fad..9d9e5e3 100644
--- a/src/market_data_pipeline/pipelines/aaii/cli.py
+++ b/src/market_data_pipeline/pipelines/aaii/cli.py
@@ -10,6 +10,7 @@ from market_data_pipeline.pipelines.aaii.io.warehouse import Warehouse
 from market_data_pipeline.pipelines.aaii.manifest import load_manifest
 from market_data_pipeline.pipelines.aaii.pipeline import export, run
 from market_data_pipeline.pipelines.aaii.replay import replay
+from market_data_pipeline.shared.exports import failed_exports
 from market_data_pipeline.shared.files import utc_timestamp
 
 
@@ -95,10 +96,17 @@ def main(argv=None) -> int:
                         dsn=dsn,
                         max_attempts=runtime.operations.http_attempts,
                         network=runtime.network,
+                        exports=runtime.exports,
                     )
                 else:
                     result = run(
-                        args.input, args.manifest, root, dsn=dsn, start=args.start, end=args.end
+                        args.input,
+                        args.manifest,
+                        root,
+                        dsn=dsn,
+                        start=args.start,
+                        end=args.end,
+                        exports=runtime.exports,
                     )
             elif args.command == "weekly":
                 from market_data_pipeline.pipelines.aaii.operations import weekly_window
@@ -118,6 +126,7 @@ def main(argv=None) -> int:
                     dsn=dsn,
                     max_attempts=runtime.operations.http_attempts,
                     network=runtime.network,
+                    exports=runtime.exports,
                 )
             elif args.command == "backfill":
                 from market_data_pipeline.pipelines.aaii.backfill import backfill
@@ -130,6 +139,7 @@ def main(argv=None) -> int:
                     end=args.end,
                     quarantine=args.quarantine_invalid,
                     dsn=dsn,
+                    exports=runtime.exports,
                 )
             elif args.command == "replay":
                 result = replay(args.source_root, root, dsn=dsn)
@@ -171,6 +181,8 @@ def main(argv=None) -> int:
                     with Warehouse(root, dsn) as warehouse:
                         result = warehouse.gold(cutoff)
         print(json.dumps(result, indent=2))
+        if failed_exports(result):
+            return 2
         if args.command == "replay" and (result["rejected"] or result.get("partial")):
             return 1
         if args.command == "check" and not result["healthy"]:
diff --git a/src/market_data_pipeline/pipelines/aaii/config.py b/src/market_data_pipeline/pipelines/aaii/config.py
index 0319001..1e21d8e 100644
--- a/src/market_data_pipeline/pipelines/aaii/config.py
+++ b/src/market_data_pipeline/pipelines/aaii/config.py
@@ -7,6 +7,7 @@ from pathlib import Path
 
 import yaml
 
+from market_data_pipeline.shared.exports import ExportSettings, parse_exports
 from market_data_pipeline.shared.http import NetworkConfig, parse_network
 from market_data_pipeline.shared.yaml import UniqueLoader
 
@@ -62,6 +63,7 @@ class RuntimeConfig:
     postgres: PostgresConfig | None = None
     operations: AaiiOperations = field(default_factory=AaiiOperations)
     network: NetworkConfig = field(default_factory=NetworkConfig)
+    exports: ExportSettings = field(default_factory=ExportSettings)
 
 
 def load_config(path: Path) -> RuntimeConfig:
@@ -75,6 +77,7 @@ def load_config(path: Path) -> RuntimeConfig:
         "postgres",
         "operations",
         "network",
+        "exports",
     }:
         raise ValueError(
             "runtime config fields must be warehouse, root, postgres, operations, network"
@@ -146,6 +149,7 @@ def load_config(path: Path) -> RuntimeConfig:
         postgres,
         operations,
         parse_network(value.get("network", {}), base=path.resolve().parent),
+        parse_exports(value.get("exports", {}), base_dir=path.resolve().parent),
     )
 
 
diff --git a/src/market_data_pipeline/pipelines/aaii/dagster_defs.py b/src/market_data_pipeline/pipelines/aaii/dagster_defs.py
index 9601e56..febc2d3 100644
--- a/src/market_data_pipeline/pipelines/aaii/dagster_defs.py
+++ b/src/market_data_pipeline/pipelines/aaii/dagster_defs.py
@@ -13,6 +13,7 @@ from market_data_pipeline.orchestration.slack_alerts import slack_alert_sensors
 from market_data_pipeline.pipelines.aaii.config import load_config, resolve_runtime
 from market_data_pipeline.pipelines.aaii.operations import weekly_window
 from market_data_pipeline.pipelines.aaii.pipeline import run
+from market_data_pipeline.shared.exports import failed_exports
 
 
 class AaiiConfig(dg.Config):
@@ -48,6 +49,7 @@ def aaii_sentiment(context: dg.AssetExecutionContext, config: AaiiConfig) -> dg.
                 start=config.start,
                 end=config.end,
                 dsn=dsn,
+                exports=runtime.exports if runtime else None,
                 max_attempts=runtime.operations.http_attempts if runtime else 3,
                 network=runtime.network if runtime else None,
             )
@@ -57,16 +59,28 @@ def aaii_sentiment(context: dg.AssetExecutionContext, config: AaiiConfig) -> dg.
                 Path(config.manifest_path),
                 root,
                 dsn=dsn,
+                exports=runtime.exports if runtime else None,
                 start=config.start,
                 end=config.end,
             )
     except ValueError as exc:
         raise dg.Failure(str(exc), allow_retries=False) from exc
+    if failed_exports(result):
+        raise dg.Failure(
+            "AAII additional exports failed; native snapshot remains committed",
+            allow_retries=False,
+            metadata={"phase": "additional_exports"},
+        )
     context.log.info(
         "AAII capture %s committed %s versions", result["run_id"], result["inserted_versions"]
     )
     return dg.MaterializeResult(
         metadata={
+            **(
+                {"additional_exports": dg.MetadataValue.json(result["additional_exports"])}
+                if "additional_exports" in result
+                else {}
+            ),
             "run_id": result["run_id"],
             "rows": result["row_count"],
             "new_versions": result["inserted_versions"],
diff --git a/src/market_data_pipeline/pipelines/aaii/pipeline.py b/src/market_data_pipeline/pipelines/aaii/pipeline.py
index c4340c6..eb80cb7 100644
--- a/src/market_data_pipeline/pipelines/aaii/pipeline.py
+++ b/src/market_data_pipeline/pipelines/aaii/pipeline.py
@@ -14,7 +14,7 @@ logger = logging.getLogger(__name__)
 MAX_INPUT_BYTES = 20 * 1024 * 1024
 
 
-def promote_capture(root, envelope, payload, manifest, bronze_path, dsn=None):
+def promote_capture(root, envelope, payload, manifest, bronze_path, dsn=None, exports=None):
     run_id = envelope["run_id"]
     with Warehouse(root, dsn) as warehouse:
         warehouse.record_run(envelope, str(bronze_path))
@@ -121,7 +121,9 @@ def promote_capture(root, envelope, payload, manifest, bronze_path, dsn=None):
         len(rows),
         inserted,
     )
-    return result
+    from market_data_pipeline.pipelines.aaii.exports import after_run
+
+    return after_run(result, exports, root=root)
 
 
 def run(
@@ -133,6 +135,7 @@ def run(
     captured_at: datetime | None = None,
     start: str | None = None,
     end: str | None = None,
+    exports=None,
 ) -> dict:
     manifest = load_manifest(manifest_path)
     if manifest.format == "xls":
@@ -153,7 +156,7 @@ def run(
             captured_at or datetime.now(UTC),
             date_selection={"start": start, "end": end} if start else None,
         )
-        return promote_capture(root, envelope, payload, manifest, directory, dsn)
+        return promote_capture(root, envelope, payload, manifest, directory, dsn, exports=exports)
 
 
 def export(root: Path, *, dsn: str | None = None) -> str:
diff --git a/src/market_data_pipeline/pipelines/aaii/source.py b/src/market_data_pipeline/pipelines/aaii/source.py
index e2a1607..29c9e77 100644
--- a/src/market_data_pipeline/pipelines/aaii/source.py
+++ b/src/market_data_pipeline/pipelines/aaii/source.py
@@ -46,6 +46,7 @@ def run_live(
     sleeper=None,
     max_attempts=1,
     network: NetworkConfig | None = None,
+    exports=None,
 ):
     clock, sleeper = clock or utc_now, sleeper or time.sleep
     network = network or NetworkConfig()
@@ -131,7 +132,9 @@ def run_live(
             )
             if status in {429, 500, 502, 503, 504}:
                 try:
-                    promote_capture(root, envelope, payload, manifest, directory, dsn)
+                    promote_capture(
+                        root, envelope, payload, manifest, directory, dsn, exports=exports
+                    )
                 except ValueError:
                     pass
                 delay = _retry_delay(headers, attempt, clock())
@@ -139,5 +142,7 @@ def run_live(
                     sleeper(delay)
                     continue
                 raise ValueError(f"AAII download returned HTTP {status}; retry limit reached")
-            return promote_capture(root, envelope, payload, manifest, directory, dsn)
+            return promote_capture(
+                root, envelope, payload, manifest, directory, dsn, exports=exports
+            )
     raise ValueError("AAII retry limit reached")
diff --git a/src/market_data_pipeline/pipelines/finra_otc_transparency/cli.py b/src/market_data_pipeline/pipelines/finra_otc_transparency/cli.py
index 23cbe9c..50d05ed 100644
--- a/src/market_data_pipeline/pipelines/finra_otc_transparency/cli.py
+++ b/src/market_data_pipeline/pipelines/finra_otc_transparency/cli.py
@@ -14,6 +14,7 @@ from market_data_pipeline.pipelines.finra_otc_transparency.catalog import (
 from market_data_pipeline.pipelines.finra_otc_transparency.io.bronze import _read
 from market_data_pipeline.pipelines.finra_otc_transparency.io.receipts import DEFAULT_BYTES, limits
 from market_data_pipeline.pipelines.finra_otc_transparency.manifest import load_manifest
+from market_data_pipeline.shared.exports import failed_exports, load_exports
 
 
 def fixture_use():
@@ -59,6 +60,8 @@ def main(argv=None):
             required=True,
             help="Acknowledge invented data only; this cannot admit real observations",
         )
+        if name in ("run", "ingest-capture"):
+            command.add_argument("--exports-config", type=Path)
         if name == "run":
             command.add_argument("--manifest", type=Path, required=True)
             command.add_argument("--input", type=Path, required=True)
@@ -98,6 +101,11 @@ def main(argv=None):
             command.add_argument("--as-of-sequence", type=int)
     args = parser.parse_args(argv)
     try:
+        exports = (
+            load_exports(args.exports_config, pipeline="finra-otc-transparency")
+            if getattr(args, "exports_config", None)
+            else None
+        )
         if args.command == "validate":
             manifest = load_manifest(args.manifest)
             value = {
@@ -137,10 +145,15 @@ def main(argv=None):
                 capture_id=args.capture_id,
                 max_bytes=args.max_bytes,
                 max_rows=args.max_rows,
+                exports=exports,
             )
         elif args.command == "ingest-capture":
             value = pipeline.publish_capture(
-                args.root, args.capture_id, approved_use=fixture_use(), max_bytes=args.max_bytes
+                args.root,
+                args.capture_id,
+                approved_use=fixture_use(),
+                max_bytes=args.max_bytes,
+                exports=exports,
             )
         elif args.command == "migrate-warehouse":
             value = pipeline.migrate_warehouse(
@@ -182,6 +195,8 @@ def main(argv=None):
         )
         return 1
     print(json.dumps(value, ensure_ascii=False, sort_keys=True))
+    if failed_exports(value):
+        return 2
     return (
         0
         if value["status"]
diff --git a/src/market_data_pipeline/pipelines/finra_otc_transparency/pipeline.py b/src/market_data_pipeline/pipelines/finra_otc_transparency/pipeline.py
index f82b62c..38d9dd0 100644
--- a/src/market_data_pipeline/pipelines/finra_otc_transparency/pipeline.py
+++ b/src/market_data_pipeline/pipelines/finra_otc_transparency/pipeline.py
@@ -32,7 +32,12 @@ def _fixture(approved_use):
 
 
 def publish_capture(
-    root: Path | str, capture_id: str, *, approved_use: object, max_bytes: int = DEFAULT_BYTES
+    root: Path | str,
+    capture_id: str,
+    *,
+    approved_use: object,
+    max_bytes: int = DEFAULT_BYTES,
+    exports=None,
 ) -> dict:
     from market_data_pipeline.pipelines.finra_otc_transparency.io.warehouse import (
         persist,
@@ -44,7 +49,10 @@ def publish_capture(
     result = validate_capture(root, capture_id, approved_use=approved_use, max_bytes=max_bytes)
     capture = read_capture(root, capture_id, approved_use=approved_use, max_bytes=max_bytes)
     status, reason, coverage, rows = prepare(capture, result)
-    return persist(root, result, status=status, reason=reason, coverage=coverage, rows=rows)
+    committed = persist(root, result, status=status, reason=reason, coverage=coverage, rows=rows)
+    from market_data_pipeline.pipelines.finra_otc_transparency.exports import after_run
+
+    return after_run(committed, exports, root=root, approved_use=approved_use)
 
 
 def run_fixture(
@@ -60,6 +68,7 @@ def run_fixture(
     body_complete: bool = True,
     max_bytes: int = DEFAULT_BYTES,
     max_rows: int = 10000,
+    exports=None,
 ) -> dict:
     """Import explicitly invented bytes; expected_rows is a synthetic assertion.
 
@@ -98,7 +107,7 @@ def run_fixture(
         max_rows=max_rows,
     )
     return publish_capture(
-        root, receipt["capture_id"], approved_use=approved_use, max_bytes=max_bytes
+        root, receipt["capture_id"], approved_use=approved_use, max_bytes=max_bytes, exports=exports
     )
 
 
diff --git a/src/market_data_pipeline/pipelines/finra_short_sale_volume/acquisition_config.py b/src/market_data_pipeline/pipelines/finra_short_sale_volume/acquisition_config.py
index 094ef0f..ffca5ed 100644
--- a/src/market_data_pipeline/pipelines/finra_short_sale_volume/acquisition_config.py
+++ b/src/market_data_pipeline/pipelines/finra_short_sale_volume/acquisition_config.py
@@ -9,6 +9,7 @@ import yaml
 from market_data_pipeline.pipelines.finra_short_sale_volume.data.acquisition import Limits
 from market_data_pipeline.pipelines.finra_short_sale_volume.io.bronze import _admit
 from market_data_pipeline.pipelines.finra_short_sale_volume.manifest import Manifest, load_manifest
+from market_data_pipeline.shared.exports import ExportSettings, parse_exports
 from market_data_pipeline.shared.http import NetworkConfig, parse_network
 from market_data_pipeline.shared.yaml import UniqueLoader
 
@@ -24,6 +25,7 @@ class AcquisitionConfig:
     client_secret_env: str = "FINRA_PASSWORD_SECRET"
     network: NetworkConfig = NetworkConfig()
     limits: Limits = Limits()
+    exports: ExportSettings = ExportSettings()
 
     def validate(self):
         _admit(self.manifest, self.approved_use, self.operation, {"acquire", "fixture"})
@@ -72,7 +74,7 @@ def load_config(path):
         }
         if (
             not isinstance(value, dict)
-            or set(value) != required
+            or (set(value) - {"exports"}) != required
             or value["schema_id"] != "finra-ssv-acquisition-config/1"
         ):
             raise ValueError
@@ -96,6 +98,7 @@ def load_config(path):
             **credentials,
             limits=Limits(**value["limits"]),
             network=parse_network(value["network"], base=path.parent.resolve()),
+            exports=parse_exports(value.get("exports", {}), base_dir=path.parent.resolve()),
         )
         result.validate()
         return result
diff --git a/src/market_data_pipeline/pipelines/finra_short_sale_volume/cli.py b/src/market_data_pipeline/pipelines/finra_short_sale_volume/cli.py
index aeac394..2d48f8f 100644
--- a/src/market_data_pipeline/pipelines/finra_short_sale_volume/cli.py
+++ b/src/market_data_pipeline/pipelines/finra_short_sale_volume/cli.py
@@ -19,6 +19,7 @@ from market_data_pipeline.pipelines.finra_short_sale_volume.acquisition_config i
     load_config as load_acquisition_config,
 )
 from market_data_pipeline.pipelines.finra_short_sale_volume.config import load_config
+from market_data_pipeline.shared.exports import failed_exports
 
 
 def _read(path, limit):
@@ -224,6 +225,7 @@ def main(argv=None):
                     lookback_days=args.lookback_days,
                     max_symbols=args.max_symbols,
                     generation_id=args.generation_id,
+                    exports=config.exports,
                 )
             elif args.command == "published":
                 result = publication.read(
@@ -287,6 +289,8 @@ def main(argv=None):
         else:
             result = pipeline.audit(config.root, config.manifest, **shared, limit=args.limit)
         print(json.dumps(result, sort_keys=True, allow_nan=False))
+        if failed_exports(result):
+            return 2
         return (
             2
             if isinstance(result, dict)
diff --git a/src/market_data_pipeline/pipelines/finra_short_sale_volume/config.py b/src/market_data_pipeline/pipelines/finra_short_sale_volume/config.py
index a6607e2..32d32b0 100644
--- a/src/market_data_pipeline/pipelines/finra_short_sale_volume/config.py
+++ b/src/market_data_pipeline/pipelines/finra_short_sale_volume/config.py
@@ -8,6 +8,7 @@ import yaml
 from market_data_pipeline.pipelines.finra_short_sale_volume.data.capture import settings
 from market_data_pipeline.pipelines.finra_short_sale_volume.manifest import Manifest, load_manifest
 from market_data_pipeline.pipelines.finra_short_sale_volume.pipeline import _operation
+from market_data_pipeline.shared.exports import ExportSettings, parse_exports
 from market_data_pipeline.shared.yaml import UniqueLoader
 
 
@@ -19,6 +20,7 @@ class LocalConfig:
     approved_use: dict
     max_bytes: int
     max_rows: int
+    exports: ExportSettings = ExportSettings()
 
     @property
     def transform_operation(self):
@@ -35,7 +37,7 @@ def load_config(path):
         value = yaml.load(raw, Loader=UniqueLoader)
         if (
             not isinstance(value, dict)
-            or set(value)
+            or (set(value) - {"exports"})
             != {"schema_id", "root", "manifest", "operation", "approved_use", "limits"}
             or value["schema_id"] != "finra-ssv-local-config/1"
         ):
@@ -55,6 +57,7 @@ def load_config(path):
             value["operation"],
             value["approved_use"],
             **limits,
+            exports=parse_exports(value.get("exports", {}), base_dir=path.resolve().parent),
         )
     except (
         OSError,
diff --git a/src/market_data_pipeline/pipelines/finra_short_sale_volume/dagster_defs.py b/src/market_data_pipeline/pipelines/finra_short_sale_volume/dagster_defs.py
index b2b0714..ff4c3f2 100644
--- a/src/market_data_pipeline/pipelines/finra_short_sale_volume/dagster_defs.py
+++ b/src/market_data_pipeline/pipelines/finra_short_sale_volume/dagster_defs.py
@@ -17,6 +17,7 @@ from market_data_pipeline.pipelines.finra_short_sale_volume.data.release import
 )
 from market_data_pipeline.pipelines.finra_short_sale_volume.registry import select_scopes
 from market_data_pipeline.pipelines.finra_short_sale_volume.source import acquire
+from market_data_pipeline.shared.exports import failed_exports
 
 
 class SsvConfig(dg.Config):
@@ -75,9 +76,13 @@ def finra_short_sale_volume(
             **shared,
             trade_date=config.end_date,
             scopes=config.scopes,
+            exports=settings.exports,
         )
         if published["state"] != "PUBLISHED" or published["recovery_required"]:
             raise ValueError("FINRA publication requires recovery")
+        if failed_exports(published):
+            phase = "additional_exports"
+            raise ValueError("additional exports failed")
         exported = None
         if config.export_destination:
             _enabled(config)
@@ -102,6 +107,11 @@ def finra_short_sale_volume(
         )
     return dg.MaterializeResult(
         metadata={
+            **(
+                {"additional_exports": dg.MetadataValue.json(published["additional_exports"])}
+                if "additional_exports" in published
+                else {}
+            ),
             "acquisition_status": result["status"],
             "complete_partitions": result["complete_partitions"],
             "request_budget_used": result["request_budget_used"],
diff --git a/src/market_data_pipeline/pipelines/finra_short_sale_volume/publication.py b/src/market_data_pipeline/pipelines/finra_short_sale_volume/publication.py
index c0793e0..b817c27 100644
--- a/src/market_data_pipeline/pipelines/finra_short_sale_volume/publication.py
+++ b/src/market_data_pipeline/pipelines/finra_short_sale_volume/publication.py
@@ -255,7 +255,7 @@ def _recover(root, db, max_rows, max_bytes, clock, fault):
     return head
 
 
-def publish(
+def _publish(
     root,
     manifest,
     *,
@@ -414,3 +414,19 @@ def recover(
                 if head
                 else dict(state="NO_PUBLICATION", recovery_required=False)
             )
+
+
+def publish(root, manifest, *, approved_use, operation, exports=None, **options):
+    """Native publication followed by optional independently admitted delivery."""
+    from market_data_pipeline.pipelines.finra_short_sale_volume.exports import after_run, validate
+
+    validate(exports, manifest, approved_use, operation)
+    result = _publish(root, manifest, approved_use=approved_use, operation=operation, **options)
+    return after_run(
+        result,
+        exports,
+        root=root,
+        manifest=manifest,
+        approved_use=approved_use,
+        operation=operation,
+    )
diff --git a/src/market_data_pipeline/pipelines/fomc_meeting_minutes/cli.py b/src/market_data_pipeline/pipelines/fomc_meeting_minutes/cli.py
index 7d4838c..1b9914e 100644
--- a/src/market_data_pipeline/pipelines/fomc_meeting_minutes/cli.py
+++ b/src/market_data_pipeline/pipelines/fomc_meeting_minutes/cli.py
@@ -42,6 +42,7 @@ from market_data_pipeline.pipelines.fomc_meeting_minutes.operations import (
     run_operation,
     validate_run,
 )
+from market_data_pipeline.shared.exports import failed_exports
 
 
 def _local_review(cfg, args):
@@ -220,6 +221,8 @@ def main(argv=None):
                         "request_performed": False,
                     }
         print(json.dumps(result, sort_keys=True, ensure_ascii=False))
+        if failed_exports(result):
+            return 2
         return (
             2
             if result.get("status")
diff --git a/src/market_data_pipeline/pipelines/fomc_meeting_minutes/config.py b/src/market_data_pipeline/pipelines/fomc_meeting_minutes/config.py
index 7d06bf5..4be1499 100644
--- a/src/market_data_pipeline/pipelines/fomc_meeting_minutes/config.py
+++ b/src/market_data_pipeline/pipelines/fomc_meeting_minutes/config.py
@@ -1,11 +1,12 @@
 """FOMC-owned runtime configuration; loading reads no secrets and opens no service."""
 
 import re
-from dataclasses import dataclass
+from dataclasses import dataclass, field
 from pathlib import Path
 
 import yaml
 
+from market_data_pipeline.shared.exports import ExportSettings, parse_exports
 from market_data_pipeline.shared.http import NetworkConfig, parse_network
 from market_data_pipeline.shared.yaml import UniqueLoader
 
@@ -30,6 +31,7 @@ class Config:
     postgres: PostgresConfig
     network: NetworkConfig
     start_year: int = 1990
+    exports: ExportSettings = field(default_factory=ExportSettings)
 
 
 def _text(value: object) -> str:
@@ -66,7 +68,7 @@ def config_from_dict(value: object, *, base_dir: Path) -> Config:
     if (
         not isinstance(value, dict)
         or not required.issubset(value)
-        or set(value) - required - {"start_year"}
+        or set(value) - required - {"start_year", "exports"}
     ):
         raise ValueError(
             "FOMC config requires root, manifest, warehouse, postgres, network "
@@ -82,6 +84,7 @@ def config_from_dict(value: object, *, base_dir: Path) -> Config:
         settings,
         parse_network(value["network"], base=base_dir),
         start_year,
+        parse_exports(value.get("exports", {}), base_dir=base_dir),
     )
 
 
diff --git a/src/market_data_pipeline/pipelines/fomc_meeting_minutes/dagster_defs.py b/src/market_data_pipeline/pipelines/fomc_meeting_minutes/dagster_defs.py
index efd4693..5f86d99 100644
--- a/src/market_data_pipeline/pipelines/fomc_meeting_minutes/dagster_defs.py
+++ b/src/market_data_pipeline/pipelines/fomc_meeting_minutes/dagster_defs.py
@@ -18,6 +18,7 @@ from market_data_pipeline.pipelines.fomc_meeting_minutes.operations import (
     run_operation,
     validate_run,
 )
+from market_data_pipeline.shared.exports import failed_exports
 
 
 class FomcConfig(dg.Config):
@@ -88,7 +89,7 @@ def fomc_meeting_minutes_refresh(
         phase = "operation"
         with PostgresInventoryStore(cfg.postgres) as store:
             result = run_operation(cfg, settings, inventory_store=store, **options)
-            if result["status"] == "completed":
+            if result["status"] == "completed" and not failed_exports(result):
                 phase = "health"
                 report = health(cfg, settings, inventory_store=store)
     except Exception:
@@ -113,6 +114,14 @@ def fomc_meeting_minutes_refresh(
             metadata={**metadata, "phase": "operation", "error_code": result["error_code"]},
             allow_retries=False,
         )
+    if "additional_exports" in result:
+        metadata["additional_exports"] = dg.MetadataValue.json(result["additional_exports"])
+    if failed_exports(result):
+        raise dg.Failure(
+            "FOMC additional exports failed; completed primary audit remains unchanged",
+            allow_retries=False,
+            metadata={**metadata, "phase": "additional_exports"},
+        )
     metadata.update(
         start_year=start,
         end_year=end,
diff --git a/src/market_data_pipeline/pipelines/fomc_meeting_minutes/operations.py b/src/market_data_pipeline/pipelines/fomc_meeting_minutes/operations.py
index f8e623e..8e8096e 100644
--- a/src/market_data_pipeline/pipelines/fomc_meeting_minutes/operations.py
+++ b/src/market_data_pipeline/pipelines/fomc_meeting_minutes/operations.py
@@ -144,7 +144,6 @@ def run_operation(
                 audit.append(run_id, completed, root=cfg.root, kind="result")
 
             batch.publish(before, finalize)
-            return completed
         except Exception as exc:
             code = (
                 str(exc)
@@ -162,6 +161,9 @@ def run_operation(
             except Exception:
                 failed["audit_recovery_required"] = True
             return failed
+        from market_data_pipeline.pipelines.fomc_meeting_minutes.exports import after_run
+
+        return after_run(completed, getattr(cfg, "exports", None), batch=batch, manifest=manifest)
     finally:
         try:
             store.connection.execute("SELECT pg_advisory_unlock(hashtextextended(%s,0))", (lock,))
diff --git a/src/market_data_pipeline/pipelines/naaim_exposure_public_delayed/cli.py b/src/market_data_pipeline/pipelines/naaim_exposure_public_delayed/cli.py
index 9743cf8..0fee34b 100644
--- a/src/market_data_pipeline/pipelines/naaim_exposure_public_delayed/cli.py
+++ b/src/market_data_pipeline/pipelines/naaim_exposure_public_delayed/cli.py
@@ -9,6 +9,7 @@ from market_data_pipeline.pipelines.naaim_exposure_public_delayed.pipeline impor
 from market_data_pipeline.pipelines.naaim_exposure_public_delayed.research_export import (
     export_research_artifact,
 )
+from market_data_pipeline.shared.exports import failed_exports, load_exports
 from market_data_pipeline.shared.http import load_network_config
 
 
@@ -47,9 +48,15 @@ def main(argv=None) -> int:
         metavar="CONFIG",
         help="offline explicit PG primary migration",
     )
+    parser.add_argument("--exports-config", type=Path)
     arguments = parser.parse_args(argv)
     if arguments.migrate_postgres:
-        if arguments.check or arguments.export_research or arguments.permission_reference:
+        if (
+            arguments.check
+            or arguments.export_research
+            or arguments.permission_reference
+            or arguments.exports_config
+        ):
             parser.error("--migrate-postgres cannot be combined with capture/check/export")
         from market_data_pipeline.shared.postgres import load_settings
 
@@ -61,6 +68,8 @@ def main(argv=None) -> int:
             )
         )
         return 0
+    if arguments.exports_config and (arguments.check or arguments.export_research):
+        parser.error("--exports-config applies only to successful captures")
     if arguments.check and arguments.export_research:
         parser.error("--check and --export-research cannot be combined")
     if arguments.check:
@@ -83,8 +92,16 @@ def main(argv=None) -> int:
     if not arguments.permission_reference:
         parser.error("--permission-reference is required unless --check is used")
     network = load_network_config(arguments.network_config) if arguments.network_config else None
+    exports = (
+        load_exports(arguments.exports_config, pipeline="naaim-exposure-index-public-delayed")
+        if arguments.exports_config
+        else None
+    )
     result = run_live(
-        arguments.root, permission_reference=arguments.permission_reference, network=network
+        arguments.root,
+        permission_reference=arguments.permission_reference,
+        network=network,
+        exports=exports,
     )
     print(json.dumps(result, sort_keys=True))
-    return 0
+    return 2 if failed_exports(result) else 0
diff --git a/src/market_data_pipeline/pipelines/naaim_exposure_public_delayed/dagster_defs.py b/src/market_data_pipeline/pipelines/naaim_exposure_public_delayed/dagster_defs.py
index 48b29a4..15f2c1a 100644
--- a/src/market_data_pipeline/pipelines/naaim_exposure_public_delayed/dagster_defs.py
+++ b/src/market_data_pipeline/pipelines/naaim_exposure_public_delayed/dagster_defs.py
@@ -10,6 +10,7 @@ from market_data_pipeline.pipelines.naaim_exposure_public_delayed.operations imp
     retain_captures,
 )
 from market_data_pipeline.pipelines.naaim_exposure_public_delayed.pipeline import run_live
+from market_data_pipeline.shared.exports import failed_exports, load_exports
 from market_data_pipeline.shared.http import load_network_config
 
 RETENTION_DAYS = 365
@@ -19,6 +20,7 @@ class NaaimDelayedConfig(dg.Config):
     root: str
     permission_reference: str
     network_config_path: str | None = None
+    exports_config_path: str | None = None
 
 
 @dg.asset(
@@ -37,9 +39,23 @@ def naaim_delayed_capture(
             if config.network_config_path
             else None
         )
+        exports = (
+            load_exports(config.exports_config_path, pipeline="naaim-exposure-index-public-delayed")
+            if config.exports_config_path
+            else None
+        )
         result = run_live(
-            Path(config.root), permission_reference=config.permission_reference, network=network
+            Path(config.root),
+            permission_reference=config.permission_reference,
+            network=network,
+            exports=exports,
         )
+        if failed_exports(result):
+            raise dg.Failure(
+                "NAAIM additional exports failed; native capture remains committed",
+                allow_retries=False,
+                metadata={"phase": "additional_exports"},
+            )
         retention = retain_captures(Path(config.root), retention_days=RETENTION_DAYS, apply=True)
     except ValueError as exc:
         raise dg.Failure(str(exc), allow_retries=False) from exc
@@ -50,6 +66,11 @@ def naaim_delayed_capture(
     )
     return dg.MaterializeResult(
         metadata={
+            **(
+                {"additional_exports": dg.MetadataValue.json(result["additional_exports"])}
+                if "additional_exports" in result
+                else {}
+            ),
             "display_name": result["display_name"],
             "delayed_public_display": result["delayed_public_display"],
             "provider_delay_months": result["provider_delay_months"],
diff --git a/src/market_data_pipeline/pipelines/naaim_exposure_public_delayed/pipeline.py b/src/market_data_pipeline/pipelines/naaim_exposure_public_delayed/pipeline.py
index be7039f..bbec471 100644
--- a/src/market_data_pipeline/pipelines/naaim_exposure_public_delayed/pipeline.py
+++ b/src/market_data_pipeline/pipelines/naaim_exposure_public_delayed/pipeline.py
@@ -114,8 +114,15 @@ def ingest(
     captured_at: str,
     network_route: str = "local-file",
     network_fallback_used: bool = False,
+    exports=None,
 ) -> dict[str, str | int]:
     """Archive a permitted capture and publish a local, delayed research snapshot."""
+    from market_data_pipeline.pipelines.naaim_exposure_public_delayed.exports import (
+        after_run,
+        validate,
+    )
+
+    validate(exports)
     if not isinstance(permission_reference, str) or not permission_reference.strip():
         raise ValueError("permission_reference is required for a NAAIM capture")
     if (
@@ -205,14 +212,15 @@ def ingest(
         gold.mkdir(parents=True, exist_ok=True)
         atomic_json(gold / "latest.json", gold_value)
 
-    return {
-        **DELAY_METADATA,
-        "latest_as_of_date": latest.as_of_date,
-        "capture_id": capture_id,
-        "inserted_versions": inserted_versions,
-        "row_count": len(observations),
-        "run_id": run_id,
-    }
+        result = {
+            **DELAY_METADATA,
+            "latest_as_of_date": latest.as_of_date,
+            "capture_id": capture_id,
+            "inserted_versions": inserted_versions,
+            "row_count": len(observations),
+            "run_id": run_id,
+        }
+        return after_run(result, exports, root=root)
 
 
 def run_live(
@@ -222,8 +230,12 @@ def run_live(
     transport=None,
     captured_at: str | None = None,
     network: NetworkConfig | None = None,
+    exports=None,
 ) -> dict[str, str | int]:
     """Perform one explicitly permission-gated table fetch and local ingestion."""
+    from market_data_pipeline.pipelines.naaim_exposure_public_delayed.exports import validate
+
+    validate(exports)
     response = fetch_table(
         permission_reference=permission_reference, transport=transport, network=network
     )
@@ -234,4 +246,5 @@ def run_live(
         captured_at=captured_at or utc_timestamp(datetime.now(UTC)),
         network_route=response.network_route,
         network_fallback_used=response.network_fallback_used,
+        exports=exports,
     )
diff --git a/src/market_data_pipeline/pipelines/presidential_research/cli.py b/src/market_data_pipeline/pipelines/presidential_research/cli.py
index 8d91047..97082b6 100644
--- a/src/market_data_pipeline/pipelines/presidential_research/cli.py
+++ b/src/market_data_pipeline/pipelines/presidential_research/cli.py
@@ -12,6 +12,7 @@ from datetime import UTC, datetime, timedelta
 from importlib.resources import files
 from pathlib import Path
 
+from market_data_pipeline.shared.exports import failed_exports, load_exports
 from market_data_pipeline.shared.http import load_network_config
 
 from .backup import backup_selected_snapshot, restore_backup
@@ -163,11 +164,13 @@ def _parser():
     single.add_argument("--capture-id", required=True)
     single.add_argument("--review-id", required=True)
     single.add_argument("--profile", required=True)
+    single.add_argument("--exports-config", type=Path)
     publish = commands.add_parser("publish", help="atomically select a complete validated bundle")
     workspace(publish)
     publish.add_argument("--capture", action="append", required=True)
     publish.add_argument("--review-id", required=True)
     publish.add_argument("--profile", required=True)
+    publish.add_argument("--exports-config", type=Path)
     check = commands.add_parser("check", help="verify the selected snapshot")
     workspace(check)
     for name in ("replay", "backup", "restore"):
@@ -414,26 +417,33 @@ def main(argv=None):
                     "datasets": len(built["datasets"]),
                 }
             )
-        elif command == "publish-baseline":
-            _print(
-                publish_baseline(
+        elif command in ("publish-baseline", "publish"):
+            exports = (
+                load_exports(args.exports_config, pipeline="presidential-research")
+                if args.exports_config
+                else None
+            )
+            if command == "publish-baseline":
+                result = publish_baseline(
                     args.workspace,
                     args.capture_id,
                     args.review_id,
                     profile_id=args.profile,
                     created_at=_now(),
+                    exports=exports,
                 )
-            )
-        elif command == "publish":
-            _print(
-                publish_full_bundle(
+            else:
+                result = publish_full_bundle(
                     args.workspace,
                     _selection(args.capture),
                     args.review_id,
                     profile_id=args.profile,
                     created_at=_now(),
+                    exports=exports,
                 )
-            )
+            _print(result)
+            if failed_exports(result):
+                return 2
         elif command == "check":
             current = read_current(args.workspace)
             _print(
diff --git a/src/market_data_pipeline/pipelines/presidential_research/dagster_defs.py b/src/market_data_pipeline/pipelines/presidential_research/dagster_defs.py
index 57e7030..63cce0e 100644
--- a/src/market_data_pipeline/pipelines/presidential_research/dagster_defs.py
+++ b/src/market_data_pipeline/pipelines/presidential_research/dagster_defs.py
@@ -6,6 +6,7 @@ from pathlib import Path
 
 import dagster as dg
 
+from market_data_pipeline.shared.exports import failed_exports, load_exports
 from market_data_pipeline.shared.http import load_network_config
 
 from .config import load_config
@@ -22,6 +23,7 @@ class PresidentialRebuildConfig(dg.Config):
     fedfunds_capture_id: str
     review_id: str
     profile_id: str
+    exports_config_path: str | None = None
 
 
 class PresidentialFetchConfig(dg.Config):
@@ -30,27 +32,45 @@ class PresidentialFetchConfig(dg.Config):
     source_ids: list[str]
     review_id: str
     profile_id: str
+    exports_config_path: str | None = None
     network_config: str | None = None
 
 
+def _published(result):
+    if failed_exports(result):
+        raise dg.Failure(
+            "Presidential additional exports failed; reviewed native generation remains committed",
+            allow_retries=False,
+            metadata={"phase": "additional_exports"},
+        )
+    return result
+
+
 @dg.op
 def presidential_offline_rebuild(config: PresidentialRebuildConfig):
     """Rebuild solely from selected captures and reviewed controls; no network."""
-    return publish_full_bundle(
-        Path(config.workspace),
-        {
-            "FF_MKT_001": config.ff_capture_id,
-            "SHILLER_001": config.shiller_capture_id,
-            "FEDFUNDS_001": config.fedfunds_capture_id,
-        },
-        config.review_id,
-        profile_id=config.profile_id,
-        created_at=datetime.now(UTC),
+    return _published(
+        publish_full_bundle(
+            Path(config.workspace),
+            {
+                "FF_MKT_001": config.ff_capture_id,
+                "SHILLER_001": config.shiller_capture_id,
+                "FEDFUNDS_001": config.fedfunds_capture_id,
+            },
+            config.review_id,
+            profile_id=config.profile_id,
+            created_at=datetime.now(UTC),
+            exports=load_exports(config.exports_config_path, pipeline="presidential-research")
+            if config.exports_config_path
+            else None,
+        )
     )
 
 
 @dg.op
 def presidential_live_fetch(config: PresidentialFetchConfig):
+    if config.exports_config_path:
+        load_exports(config.exports_config_path, pipeline="presidential-research")
     required = {"FF_MKT_001", "FEDFUNDS_001", "SHILLER_001"}
     if set(config.source_ids) != required or len(config.source_ids) != len(required):
         raise dg.Failure("Select exactly the three required market sources.", allow_retries=False)
@@ -73,11 +93,17 @@ def presidential_live_fetch(config: PresidentialFetchConfig):
         "workspace": config.workspace,
         "review_id": config.review_id,
         "profile_id": config.profile_id,
+        "exports_config_path": config.exports_config_path,
     }
 
 
 @dg.op
 def presidential_live_publish(selection: dict):
+    exports = (
+        load_exports(selection["exports_config_path"], pipeline="presidential-research")
+        if selection.get("exports_config_path")
+        else None
+    )
     sources = selection["fetch"]["sources"]
     required = {"FF_MKT_001", "FEDFUNDS_001", "SHILLER_001"}
     if (
@@ -96,12 +122,15 @@ def presidential_live_publish(selection: dict):
             raise dg.Failure(
                 "Source normalization failed; publication was not advanced.", allow_retries=False
             )
-    return publish_full_bundle(
-        Path(selection["workspace"]),
-        captures,
-        selection["review_id"],
-        profile_id=selection["profile_id"],
-        created_at=datetime.now(UTC),
+    return _published(
+        publish_full_bundle(
+            Path(selection["workspace"]),
+            captures,
+            selection["review_id"],
+            profile_id=selection["profile_id"],
+            created_at=datetime.now(UTC),
+            exports=exports,
+        )
     )
 
 
diff --git a/src/market_data_pipeline/pipelines/presidential_research/publication.py b/src/market_data_pipeline/pipelines/presidential_research/publication.py
index 7c0ac3e..59ef9fc 100644
--- a/src/market_data_pipeline/pipelines/presidential_research/publication.py
+++ b/src/market_data_pipeline/pipelines/presidential_research/publication.py
@@ -308,7 +308,9 @@ def build_baseline(root, capture_id, review_id, *, profile_id):
     return dataset, manifest, capture, review, config
 
 
-def publish_baseline(root, capture_id, review_id, *, profile_id, created_at: datetime, fault=None):
+def publish_baseline(
+    root, capture_id, review_id, *, profile_id, created_at: datetime, fault=None, exports=None
+):
     """Validate explicit archived inputs and publish one baseline generation."""
     dataset, manifest, capture, review, config = build_baseline(
         root, capture_id, review_id, profile_id=profile_id
@@ -376,7 +378,14 @@ def publish_baseline(root, capture_id, review_id, *, profile_id, created_at: dat
         **semantic,
         "semanticInventory": semantic,
     }
-    return _publish(root, catalog, {_DATA: data_bytes, _MANIFEST: manifest_bytes}, {}, fault=fault)
+    return _publish(
+        root,
+        catalog,
+        {_DATA: data_bytes, _MANIFEST: manifest_bytes},
+        {},
+        fault=fault,
+        exports=exports,
+    )
 
 
 def _warehouse_journal(root, snapshot_id, status, *, only_existing=False):
@@ -409,7 +418,16 @@ def _warehouse_journal(root, snapshot_id, status, *, only_existing=False):
         connection.close()
 
 
-def _publish(root, catalog, dataset_files, evidence_files, *, fault=None, warehouse_journal=False):
+def _publish(
+    root,
+    catalog,
+    dataset_files,
+    evidence_files,
+    *,
+    fault=None,
+    warehouse_journal=False,
+    exports=None,
+):
     """Stage, verify and atomically select one immutable generation."""
     snapshot_id = catalog["snapshotId"]
     root = Path(root)
@@ -470,11 +488,20 @@ def _publish(root, catalog, dataset_files, evidence_files, *, fault=None, wareho
         finally:
             if staging.exists():
                 shutil.rmtree(staging)
-    return {"snapshotId": snapshot_id, "catalogSha256": catalog_sha}
+    from market_data_pipeline.pipelines.presidential_research.exports import after_run
+
+    return after_run({"snapshotId": snapshot_id, "catalogSha256": catalog_sha}, exports, root=root)
 
 
 def publish_full_bundle(
-    root, selected_captures, review_id, *, profile_id, created_at: datetime, fault=None
+    root,
+    selected_captures,
+    review_id,
+    *,
+    profile_id,
+    created_at: datetime,
+    fault=None,
+    exports=None,
 ):
     """Publish all five datasets and their required evidence as one generation."""
     built = build_full_bundle(root, selected_captures, review_id, profile_id=profile_id)
@@ -591,7 +618,13 @@ def publish_full_bundle(
         "semanticInventory": semantic,
     }
     return _publish(
-        root, catalog, dataset_files, built["artifacts"], fault=fault, warehouse_journal=True
+        root,
+        catalog,
+        dataset_files,
+        built["artifacts"],
+        fault=fault,
+        warehouse_journal=True,
+        exports=exports,
     )
 
 
diff --git a/src/market_data_pipeline/pipelines/reg_sho_thresholds/cli.py b/src/market_data_pipeline/pipelines/reg_sho_thresholds/cli.py
index 5fb509b..75625b0 100644
--- a/src/market_data_pipeline/pipelines/reg_sho_thresholds/cli.py
+++ b/src/market_data_pipeline/pipelines/reg_sho_thresholds/cli.py
@@ -9,6 +9,7 @@ from pathlib import Path
 
 from market_data_pipeline.pipelines.reg_sho_thresholds.config import load_config
 from market_data_pipeline.pipelines.reg_sho_thresholds.pipeline import acquire_and_run, gold, run
+from market_data_pipeline.shared.exports import failed_exports
 
 
 def _date(value):
@@ -137,6 +138,8 @@ def main(argv=None):
         print(json.dumps({"error": str(exc)}), file=sys.stderr)
         return 1
     print(json.dumps(result, sort_keys=True, default=_json))
+    if failed_exports(result):
+        return 2
     if arguments.command in ("run", "acquire-run"):
         return 0 if result["status"] == "SUCCEEDED" else 1
     return 0
diff --git a/src/market_data_pipeline/pipelines/reg_sho_thresholds/config.py b/src/market_data_pipeline/pipelines/reg_sho_thresholds/config.py
index 03ce089..15ace39 100644
--- a/src/market_data_pipeline/pipelines/reg_sho_thresholds/config.py
+++ b/src/market_data_pipeline/pipelines/reg_sho_thresholds/config.py
@@ -10,6 +10,7 @@ from urllib.parse import parse_qs, unquote, urlsplit
 
 import yaml
 
+from market_data_pipeline.shared.exports import ExportSettings, parse_exports
 from market_data_pipeline.shared.http import NetworkConfig, parse_network
 from market_data_pipeline.shared.yaml import UniqueLoader
 
@@ -126,6 +127,7 @@ class RuntimeConfig:
     partitions: MappingProxyType
     network: NetworkConfig = field(default_factory=NetworkConfig)
     databricks: DatabricksConfig = field(default_factory=DatabricksConfig)
+    exports: ExportSettings = field(default_factory=ExportSettings)
 
 
 def _source_url(value, provider, market, list_date):
@@ -162,7 +164,7 @@ def load_config(path: Path) -> RuntimeConfig:
         value = yaml.load(path.read_text(), Loader=UniqueLoader)
     except (OSError, UnicodeError, yaml.YAMLError) as exc:
         raise ValueError("invalid threshold runtime YAML") from exc
-    if not isinstance(value, dict) or set(value) - {"databricks"} != {
+    if not isinstance(value, dict) or set(value) - {"databricks", "exports"} != {
         "config_version",
         "pipeline",
         "root",
@@ -266,4 +268,5 @@ def load_config(path: Path) -> RuntimeConfig:
         MappingProxyType(partitions),
         parse_network(value["network"], base=path.parent),
         databricks,
+        parse_exports(value.get("exports", {}), base_dir=path.parent),
     )
diff --git a/src/market_data_pipeline/pipelines/reg_sho_thresholds/dagster_defs.py b/src/market_data_pipeline/pipelines/reg_sho_thresholds/dagster_defs.py
index 191c63b..477bed6 100644
--- a/src/market_data_pipeline/pipelines/reg_sho_thresholds/dagster_defs.py
+++ b/src/market_data_pipeline/pipelines/reg_sho_thresholds/dagster_defs.py
@@ -7,6 +7,7 @@ import dagster as dg
 
 from market_data_pipeline.orchestration.slack_alerts import slack_alert_sensors
 from market_data_pipeline.pipelines.reg_sho_thresholds.pipeline import acquire_and_run
+from market_data_pipeline.shared.exports import failed_exports
 
 
 class ThresholdConfig(dg.Config):
@@ -26,6 +27,12 @@ def reg_sho_threshold_list(
         result = acquire_and_run(Path(config.config_path), config.partition)
     except ValueError as exc:
         raise dg.Failure(str(exc), allow_retries=False) from exc
+    if failed_exports(result):
+        raise dg.Failure(
+            "Additional exports failed; primary data remains committed",
+            allow_retries=False,
+            metadata={"phase": "additional_exports"},
+        )
     if result["status"] != "SUCCEEDED":
         raise dg.Failure(
             f"threshold capture ended {result['status']}: {result['error_code']}",
@@ -39,6 +46,11 @@ def reg_sho_threshold_list(
     )
     return dg.MaterializeResult(
         metadata={
+            **(
+                {"additional_exports": dg.MetadataValue.json(result["additional_exports"])}
+                if "additional_exports" in result
+                else {}
+            ),
             "provider": result["provider"],
             "market": result["market"],
             "list_date": result["list_date"],
diff --git a/src/market_data_pipeline/pipelines/reg_sho_thresholds/pipeline.py b/src/market_data_pipeline/pipelines/reg_sho_thresholds/pipeline.py
index b278655..c3eca19 100644
--- a/src/market_data_pipeline/pipelines/reg_sho_thresholds/pipeline.py
+++ b/src/market_data_pipeline/pipelines/reg_sho_thresholds/pipeline.py
@@ -183,7 +183,7 @@ def run(config_path: Path, partition: str, *, clock=None, acquired=None):
             "error_code": error_code,
         }
         inserted = warehouse.promote_partition(members, coverage, audit)
-        return {
+        result = {
             "pipeline": "reg-sho-thresholds",
             "provider": selected.provider,
             "market": selected.market,
@@ -198,6 +198,9 @@ def run(config_path: Path, partition: str, *, clock=None, acquired=None):
             "error_code": error_code,
             "transport": receipt["transport"],
         }
+        from market_data_pipeline.pipelines.reg_sho_thresholds.exports import after_run
+
+        return after_run(result, config, warehouse=warehouse, captured_at=captured_at)
 
 
 def acquire_and_run(config_path: Path, partition: str, *, transport=None, clock=None):
diff --git a/src/market_data_pipeline/pipelines/sec_fails_to_deliver/cli.py b/src/market_data_pipeline/pipelines/sec_fails_to_deliver/cli.py
index b6a3df4..56d0b7a 100644
--- a/src/market_data_pipeline/pipelines/sec_fails_to_deliver/cli.py
+++ b/src/market_data_pipeline/pipelines/sec_fails_to_deliver/cli.py
@@ -17,6 +17,7 @@ from market_data_pipeline.pipelines.sec_fails_to_deliver.manifest import (
 )
 from market_data_pipeline.pipelines.sec_fails_to_deliver.pipeline import acquire_and_run, gold, run
 from market_data_pipeline.pipelines.sec_fails_to_deliver.warehouse import is_database_error
+from market_data_pipeline.shared.exports import failed_exports
 
 
 def _json_value(value):
@@ -131,6 +132,8 @@ def main(argv: list[str] | None = None) -> int:
                     include_withdrawn=arguments.include_withdrawn,
                 )
             print(json.dumps(result, sort_keys=True, default=_json_value))
+            if failed_exports(result):
+                return 2
             return (
                 0
                 if arguments.command in ("gold", "publish", "health", "export-research")
@@ -209,4 +212,6 @@ def main(argv: list[str] | None = None) -> int:
         print(json.dumps({"error": "configured SEC FTD warehouse is unavailable"}), file=sys.stderr)
         return 1
     print(json.dumps(result, sort_keys=True))
+    if failed_exports(result):
+        return 2
     return 0
diff --git a/src/market_data_pipeline/pipelines/sec_fails_to_deliver/config.py b/src/market_data_pipeline/pipelines/sec_fails_to_deliver/config.py
index 91986ab..a6f0338 100644
--- a/src/market_data_pipeline/pipelines/sec_fails_to_deliver/config.py
+++ b/src/market_data_pipeline/pipelines/sec_fails_to_deliver/config.py
@@ -12,6 +12,7 @@ from urllib.parse import urlsplit
 
 import yaml
 
+from market_data_pipeline.shared.exports import ExportSettings, parse_exports
 from market_data_pipeline.shared.http import NetworkConfig, parse_network
 from market_data_pipeline.shared.yaml import UniqueLoader
 
@@ -152,6 +153,7 @@ class RuntimeConfig:
     storage: StorageConfig
     partitions: Mapping[str, PartitionConfig]
     network: NetworkConfig = field(default_factory=NetworkConfig)
+    exports: ExportSettings = field(default_factory=ExportSettings)
 
 
 def load_config(path: Path) -> RuntimeConfig:
@@ -170,8 +172,13 @@ def load_config(path: Path) -> RuntimeConfig:
         if isinstance(value, dict)
         else NetworkConfig()
     )
+    exports = (
+        parse_exports(value.get("exports", {}), base_dir=path.parent)
+        if isinstance(value, dict)
+        else ExportSettings()
+    )
     if isinstance(value, dict):
-        value = {key: item for key, item in value.items() if key != "network"}
+        value = {key: item for key, item in value.items() if key not in ("network", "exports")}
     value = _object(
         value,
         {
@@ -282,4 +289,5 @@ def load_config(path: Path) -> RuntimeConfig:
         StorageConfig(**storage),
         MappingProxyType(partitions),
         network,
+        exports,
     )
diff --git a/src/market_data_pipeline/pipelines/sec_fails_to_deliver/dagster_defs.py b/src/market_data_pipeline/pipelines/sec_fails_to_deliver/dagster_defs.py
index d1bf33f..e1e0c01 100644
--- a/src/market_data_pipeline/pipelines/sec_fails_to_deliver/dagster_defs.py
+++ b/src/market_data_pipeline/pipelines/sec_fails_to_deliver/dagster_defs.py
@@ -7,6 +7,7 @@ import dagster as dg
 
 from market_data_pipeline.orchestration.slack_alerts import slack_alert_sensors
 from market_data_pipeline.pipelines.sec_fails_to_deliver.pipeline import acquire_and_run
+from market_data_pipeline.shared.exports import failed_exports
 
 
 class SecFtdConfig(dg.Config):
@@ -26,6 +27,12 @@ def sec_fails_to_deliver(
         result = acquire_and_run(Path(config.config_path), config.partition)
     except ValueError as exc:
         raise dg.Failure(str(exc), allow_retries=False) from exc
+    if failed_exports(result):
+        raise dg.Failure(
+            "Additional exports failed; primary data remains committed",
+            allow_retries=False,
+            metadata={"phase": "additional_exports"},
+        )
     if result["status"] != "SUCCEEDED":
         raise dg.Failure(
             f"SEC FTD capture ended {result['status']}: {result['error_code']}",
@@ -34,6 +41,11 @@ def sec_fails_to_deliver(
     context.log.info("SEC FTD capture %s published %s rows", result["run_id"], result["row_count"])
     return dg.MaterializeResult(
         metadata={
+            **(
+                {"additional_exports": dg.MetadataValue.json(result["additional_exports"])}
+                if "additional_exports" in result
+                else {}
+            ),
             "run_id": result["run_id"],
             "capture_sequence": result["capture_sequence"],
             "rows": result["row_count"],
diff --git a/src/market_data_pipeline/pipelines/sec_fails_to_deliver/pipeline.py b/src/market_data_pipeline/pipelines/sec_fails_to_deliver/pipeline.py
index 35e6005..dc53398 100644
--- a/src/market_data_pipeline/pipelines/sec_fails_to_deliver/pipeline.py
+++ b/src/market_data_pipeline/pipelines/sec_fails_to_deliver/pipeline.py
@@ -255,7 +255,7 @@ def run(config_path: Path, partition: str, *, clock=None, acquired=None) -> dict
                 ),
             )
         publication = publish_new(config.root, warehouse)
-        return {
+        result = {
             "pipeline": "sec-fails-to-deliver",
             "run_id": run_id,
             "capture_sequence": sequence,
@@ -270,6 +270,9 @@ def run(config_path: Path, partition: str, *, clock=None, acquired=None) -> dict
             "snapshot_id": publication["snapshot_id"],
             "transport": receipt["transport"] if receipt is not None else None,
         }
+        from market_data_pipeline.pipelines.sec_fails_to_deliver.exports import after_run
+
+        return after_run(result, config)
 
 
 def acquire_and_run(config_path: Path, partition: str, *, transport=None, clock=None) -> dict:

diff --git a/config/aaii/exports.example.yml b/config/aaii/exports.example.yml
new file mode 100644
--- /dev/null
+++ b/config/aaii/exports.example.yml
@@ -0,0 +1,9 @@
+# Copy the exports block into this pipeline runtime YAML.
+
+# Optional additional local copies; disabled until paths and source use are configured.
+exports:
+  enabled: false
+  directories:
+    - ../../exports/research
+    - ../../exports/secondary
+  file_type: parquet  # parquet (default), csv, or jsonl

diff --git a/config/finra_otc_transparency/exports.example.yml b/config/finra_otc_transparency/exports.example.yml
new file mode 100644
--- /dev/null
+++ b/config/finra_otc_transparency/exports.example.yml
@@ -0,0 +1,9 @@
+pipeline: finra-otc-transparency
+
+# Optional additional local copies; disabled until paths and source use are configured.
+exports:
+  enabled: false
+  directories:
+    - ../../exports/research
+    - ../../exports/secondary
+  file_type: parquet  # parquet (default), csv, or jsonl

diff --git a/config/finra_short_sale_volume/exports.example.yml b/config/finra_short_sale_volume/exports.example.yml
new file mode 100644
--- /dev/null
+++ b/config/finra_short_sale_volume/exports.example.yml
@@ -0,0 +1,9 @@
+# Copy the exports block into this pipeline runtime YAML.
+
+# Optional additional local copies; disabled until paths and source use are configured.
+exports:
+  enabled: false
+  directories:
+    - ../../exports/research
+    - ../../exports/secondary
+  file_type: parquet  # parquet (default), csv, or jsonl

diff --git a/config/fomc_meeting_minutes/exports.example.yml b/config/fomc_meeting_minutes/exports.example.yml
new file mode 100644
--- /dev/null
+++ b/config/fomc_meeting_minutes/exports.example.yml
@@ -0,0 +1,9 @@
+# Copy the exports block into this pipeline runtime YAML.
+
+# Optional additional local copies; disabled until paths and source use are configured.
+exports:
+  enabled: false
+  directories:
+    - ../../exports/research
+    - ../../exports/secondary
+  file_type: parquet  # parquet (default), csv, or jsonl

diff --git a/config/naaim_exposure_public_delayed/exports.example.yml b/config/naaim_exposure_public_delayed/exports.example.yml
new file mode 100644
--- /dev/null
+++ b/config/naaim_exposure_public_delayed/exports.example.yml
@@ -0,0 +1,10 @@
+pipeline: naaim-exposure-index-public-delayed
+
+# Optional additional local copies; disabled until paths and source use are configured.
+exports:
+  enabled: false
+  directories:
+    - ../../exports/research
+    - ../../exports/secondary
+  file_type: parquet  # parquet (default), csv, or jsonl
+  research_use_reference: null  # Existing nonsecret export permission reference required when enabled.

diff --git a/config/presidential_research/exports.example.yml b/config/presidential_research/exports.example.yml
new file mode 100644
--- /dev/null
+++ b/config/presidential_research/exports.example.yml
@@ -0,0 +1,9 @@
+pipeline: presidential-research
+
+# Optional additional local copies; disabled until paths and source use are configured.
+exports:
+  enabled: false
+  directories:
+    - ../../exports/research
+    - ../../exports/secondary
+  file_type: parquet  # parquet (default), csv, or jsonl

diff --git a/config/reg_sho_thresholds/exports.example.yml b/config/reg_sho_thresholds/exports.example.yml
new file mode 100644
--- /dev/null
+++ b/config/reg_sho_thresholds/exports.example.yml
@@ -0,0 +1,9 @@
+# Copy the exports block into this pipeline runtime YAML.
+
+# Optional additional local copies; disabled until paths and source use are configured.
+exports:
+  enabled: false
+  directories:
+    - ../../exports/research
+    - ../../exports/secondary
+  file_type: parquet  # parquet (default), csv, or jsonl

diff --git a/config/sec_fails_to_deliver/exports.example.yml b/config/sec_fails_to_deliver/exports.example.yml
new file mode 100644
--- /dev/null
+++ b/config/sec_fails_to_deliver/exports.example.yml
@@ -0,0 +1,9 @@
+# Copy the exports block into this pipeline runtime YAML.
+
+# Optional additional local copies; disabled until paths and source use are configured.
+exports:
+  enabled: false
+  directories:
+    - ../../exports/research
+    - ../../exports/secondary
+  file_type: parquet  # parquet (default), csv, or jsonl

diff --git a/src/market_data_pipeline/pipelines/aaii/exports.py b/src/market_data_pipeline/pipelines/aaii/exports.py
new file mode 100644
--- /dev/null
+++ b/src/market_data_pipeline/pipelines/aaii/exports.py
@@ -0,0 +1,49 @@
+"""Additional exports of the immutable AAII snapshot returned by this run."""
+
+import json
+from pathlib import Path
+
+import pyarrow.parquet as pq
+
+from market_data_pipeline.pipelines.aaii.io.parquet import (
+    GOLD_COLUMNS,
+    RUN_COLUMNS,
+    SILVER_COLUMNS,
+    _table,
+)
+from market_data_pipeline.shared.exports import deliver
+
+
+def tables(root, result):
+    snapshot = Path(result["snapshot"]).resolve()
+    if not snapshot.is_relative_to((Path(root) / "parquet/snapshots").resolve()):
+        raise ValueError("AAII export snapshot outside source")
+    manifest = json.loads((snapshot / "manifest.json").read_text())
+    output = {}
+    for name, columns in (
+        ("silver", SILVER_COLUMNS),
+        ("gold", GOLD_COLUMNS),
+        ("audit", RUN_COLUMNS),
+    ):
+        path = snapshot / f"{name}.parquet"
+        if path.is_symlink():
+            raise ValueError("unsafe AAII export snapshot")
+        table = pq.read_table(path)
+        if table.schema != _table([], columns).schema or (
+            name + "_rows" in manifest and table.num_rows != manifest[name + "_rows"]
+        ):
+            raise ValueError("AAII snapshot schema or count mismatch")
+        output[name] = table
+    return output, dict(manifest=manifest, snapshot_id=snapshot.name, run_id=result["run_id"])
+
+
+def after_run(result, settings, *, root):
+    if result.get("status") != "succeeded":
+        return result
+    return deliver(
+        result,
+        settings,
+        pipeline="aaii-investor-sentiment",
+        root=root,
+        load_tables=lambda: tables(root, result),
+    )

diff --git a/src/market_data_pipeline/pipelines/finra_otc_transparency/exports.py b/src/market_data_pipeline/pipelines/finra_otc_transparency/exports.py
new file mode 100644
--- /dev/null
+++ b/src/market_data_pipeline/pipelines/finra_otc_transparency/exports.py
@@ -0,0 +1,42 @@
+"""Exact T09 research records at the successful triggering capture cutoff only."""
+
+from market_data_pipeline.pipelines.finra_otc_transparency.catalog import select_partitions
+from market_data_pipeline.pipelines.finra_otc_transparency.pipeline import gold_panel
+from market_data_pipeline.shared.exports import deliver, json_records
+
+
+def tables(root, result, approved_use):
+    selection = [{k: result[k] for k in ("reporting_week_start", "product", "tier")}]
+    value = gold_panel(
+        root,
+        partitions=select_partitions(selection),
+        approved_use=approved_use,
+        as_of=result["captured_at"],
+        as_of_sequence=result["capture_sequence"],
+    )
+    if value["partitions"][0]["publication"]["capture_id"] != result["capture_id"]:
+        raise ValueError("OTC additional export selected another publication")
+    participants = [r for p in value["populations"] for r in p["participants"]]
+    populations = [
+        {k: v for k, v in p.items() if k != "participants"} for p in value["populations"]
+    ]
+    return dict(
+        participants=json_records(participants),
+        populations=json_records(populations),
+        combined=json_records(value["combined"]),
+    ), dict(
+        **{k: v for k, v in value.items() if k not in ("populations", "combined")},
+        triggering_capture_id=result["capture_id"],
+    )
+
+
+def after_run(result, settings, *, root, approved_use):
+    if result["status"] != "PUBLISHED":
+        return result
+    return deliver(
+        result,
+        settings,
+        pipeline="finra-otc-transparency",
+        root=root,
+        load_tables=lambda: tables(root, result, approved_use),
+    )

diff --git a/src/market_data_pipeline/pipelines/finra_short_sale_volume/exports.py b/src/market_data_pipeline/pipelines/finra_short_sale_volume/exports.py
new file mode 100644
--- /dev/null
+++ b/src/market_data_pipeline/pipelines/finra_short_sale_volume/exports.py
@@ -0,0 +1,48 @@
+"""Additional FINRA copies retain the native internal-export admission boundary."""
+
+from market_data_pipeline.pipelines.finra_short_sale_volume import publication, research_export
+from market_data_pipeline.pipelines.finra_short_sale_volume.io.parquet import table
+from market_data_pipeline.shared.exports import deliver
+
+
+def validate(settings, manifest, approved_use, operation):
+    if settings is not None and settings.enabled:
+        research_export._gate(
+            manifest,
+            approved_use,
+            operation,
+            "invented_fixture" if operation == "fixture" else research_export.PURPOSE,
+        )
+
+
+def tables(root, result, manifest, approved_use, operation):
+    rights = research_export._gate(
+        manifest,
+        approved_use,
+        operation,
+        "invented_fixture" if operation == "fixture" else research_export.PURPOSE,
+    )
+    selected = publication.read(root, manifest, approved_use=approved_use, operation=operation)
+    if (
+        selected["generation_id"] != result["generation_id"]
+        or selected["state"] != "PUBLISHED"
+        or selected["recovery_required"]
+    ):
+        raise ValueError("FINRA additional export selected another generation")
+    value = research_export._project(selected, rights)
+    return {
+        "research": table("research", value["rows"]),
+        "silver": table("silver", value["versions"]),
+    }, {k: v for k, v in value.items() if k not in ("rows", "versions")}
+
+
+def after_run(result, settings, *, root, manifest, approved_use, operation):
+    if result.get("state") != "PUBLISHED" or result["recovery_required"]:
+        return result
+    return deliver(
+        result,
+        settings,
+        pipeline="finra-short-sale-volume",
+        root=root,
+        load_tables=lambda: tables(root, result, manifest, approved_use, operation),
+    )

diff --git a/src/market_data_pipeline/pipelines/fomc_meeting_minutes/exports.py b/src/market_data_pipeline/pipelines/fomc_meeting_minutes/exports.py
new file mode 100644
--- /dev/null
+++ b/src/market_data_pipeline/pipelines/fomc_meeting_minutes/exports.py
@@ -0,0 +1,44 @@
+"""Pinned catalog delivery after the primary FOMC audit handler has completed."""
+
+from market_data_pipeline.shared.exports import deliver, json_records
+
+
+def tables(result, batch, manifest):
+    pointers = result["pointers_after"]
+    root = batch.cfg.root
+    if not pointers["text"] or not pointers["chunk"]:
+        raise ValueError("FOMC operation has no selected research catalogs")
+    text = batch.text_catalog.read(manifest, root=root, catalog_id=pointers["text"])
+    chunk = batch.chunk_catalog.read(manifest, root=root, catalog_id=pointers["chunk"])
+    if (
+        text["catalog_id"] != pointers["text"]
+        or chunk["catalog_id"] != pointers["chunk"]
+        or chunk["text_catalog_id"] != text["catalog_id"]
+    ):
+        raise ValueError("FOMC export catalog binding mismatch")
+    chunks = []
+    for selection in chunk["selections"]:
+        selected = batch.chunks.read_set(selection["set_id"], root=root)
+        chunks.extend(selected["chunks"])
+    return dict(
+        representations=json_records(text["representations"]),
+        gaps=json_records(text["gaps"]),
+        selections=json_records(chunk["selections"]),
+        chunks=json_records(chunks),
+    ), dict(
+        text_catalog={k: v for k, v in text.items() if k not in ("representations", "gaps")},
+        chunk_catalog={k: v for k, v in chunk.items() if k != "selections"},
+        operation={k: result[k] for k in ("run_id", "status", "pointers_after")},
+    )
+
+
+def after_run(result, settings, *, batch, manifest):
+    if result["status"] != "completed":
+        return result
+    return deliver(
+        result,
+        settings,
+        pipeline="fomc-meeting-minutes",
+        root=batch.cfg.root,
+        load_tables=lambda: tables(result, batch, manifest),
+    )

diff --git a/src/market_data_pipeline/pipelines/naaim_exposure_public_delayed/exports.py b/src/market_data_pipeline/pipelines/naaim_exposure_public_delayed/exports.py
new file mode 100644
--- /dev/null
+++ b/src/market_data_pipeline/pipelines/naaim_exposure_public_delayed/exports.py
@@ -0,0 +1,49 @@
+"""Additional delayed NAAIM research copies; caller holds the source writer lock."""
+
+import pyarrow as pa
+
+from market_data_pipeline.pipelines.naaim_exposure_public_delayed.pipeline import (
+    ATTRIBUTION,
+    DELAY_METADATA,
+)
+from market_data_pipeline.pipelines.naaim_exposure_public_delayed.research_export import (
+    _current_versions,
+    _verify_gold,
+)
+from market_data_pipeline.shared.exports import deliver
+
+
+def validate(settings):
+    if settings is not None and settings.enabled and not settings.research_use_reference:
+        raise ValueError("NAAIM additional exports require research_use_reference")
+
+
+def tables(root, result, settings):
+    validate(settings)
+    observations = _current_versions(root)
+    _verify_gold(root, observations)
+    table = pa.Table.from_pylist(
+        observations,
+        schema=pa.schema(
+            [(name, pa.string()) for name in ("as_of_date", "capture_id", "first_seen_at", "value")]
+        ),
+    )
+    return {"observations": table}, dict(
+        dataset="naaim-exposure-index-public-delayed",
+        attribution=ATTRIBUTION,
+        knowledge_basis="CURRENT_VINTAGE",
+        authorized_research_use_reference=settings.research_use_reference,
+        run_id=result["run_id"],
+        capture_id=result["capture_id"],
+        **DELAY_METADATA,
+    )
+
+
+def after_run(result, settings, *, root):
+    return deliver(
+        result,
+        settings,
+        pipeline="naaim-exposure-index-public-delayed",
+        root=root,
+        load_tables=lambda: tables(root, result, settings),
+    )

diff --git a/src/market_data_pipeline/pipelines/presidential_research/exports.py b/src/market_data_pipeline/pipelines/presidential_research/exports.py
new file mode 100644
--- /dev/null
+++ b/src/market_data_pipeline/pipelines/presidential_research/exports.py
@@ -0,0 +1,32 @@
+"""Delivery of a specific reviewed immutable presidential research generation."""
+
+from market_data_pipeline.pipelines.presidential_research.publication import _read_generation
+from market_data_pipeline.shared.exports import deliver, json_records
+
+
+def tables(root, result):
+    selected = _read_generation(root, result["snapshotId"], result["catalogSha256"])
+    output, datasets, bindings = {}, {}, {}
+    for entry, view in zip(selected["catalog"]["datasets"], selected["datasets"], strict=True):
+        key = entry["selectionKey"]
+        name = key.replace("-", "_")
+        if name in output:
+            raise ValueError("duplicate presidential export table")
+        output[name] = json_records(view["dataset"]["windows"])
+        bindings[key] = name
+        datasets[name] = dict(
+            native_manifest=view["manifest"],
+            **{k: v for k, v in view["dataset"].items() if k != "windows"},
+        )
+    output["artifacts"] = json_records(selected["catalog"]["artifacts"])
+    return output, dict(catalog=selected["catalog"], datasets=datasets, table_bindings=bindings)
+
+
+def after_run(result, settings, *, root):
+    return deliver(
+        result,
+        settings,
+        pipeline="presidential-research",
+        root=root,
+        load_tables=lambda: tables(root, result),
+    )

diff --git a/src/market_data_pipeline/pipelines/reg_sho_thresholds/exports.py b/src/market_data_pipeline/pipelines/reg_sho_thresholds/exports.py
new file mode 100644
--- /dev/null
+++ b/src/market_data_pipeline/pipelines/reg_sho_thresholds/exports.py
@@ -0,0 +1,60 @@
+"""Capture-cutoff bound threshold records read in one coherent transaction."""
+
+from market_data_pipeline.pipelines.reg_sho_thresholds.episodes import derive_episodes
+from market_data_pipeline.pipelines.reg_sho_thresholds.research_export import _episode_table
+from market_data_pipeline.pipelines.reg_sho_thresholds.storage import storage_schemas
+from market_data_pipeline.shared.exports import deliver
+
+
+def tables(config, result, warehouse, captured_at):
+    with warehouse.transaction():
+        if warehouse.backend == "postgres":
+            warehouse.connection.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
+        cutoff = dict(as_of=captured_at, as_of_sequence=result["capture_sequence"])
+        membership = warehouse.select_membership(include_withdrawn=False, **cutoff)
+        coverage = warehouse.select_coverage(**cutoff)
+    dates = sorted(
+        {p.list_date for p in config.partitions.values()} | {r["list_date"] for r in coverage}
+    )
+    episodes = derive_episodes(membership, coverage, dates)
+    schemas = storage_schemas()
+    return dict(
+        membership=schemas["membership"].arrow_table(membership),
+        coverage=schemas["coverage"].arrow_table(coverage),
+        episodes=_episode_table(episodes),
+    ), dict(
+        dataset="reg-sho-thresholds",
+        knowledge_basis="OBSERVED_AS_OF",
+        run_id=result["run_id"],
+        capture_sequence=result["capture_sequence"],
+        capture_cutoff=captured_at,
+        calendar_basis="configured-and-observed-list-dates/1",
+        unit="list membership",
+        missing_list_behavior="UNKNOWN_NOT_EMPTY",
+        episode_exit_requires_next_complete_expected_date=True,
+        identity_basis="provider-market-native-symbol-rule-family",
+        sources=[
+            dict(
+                provider=provider,
+                market=market,
+                source_page=(
+                    "https://www.nasdaqtrader.com/Trader.aspx?id=RegSHOThreshold"
+                    if provider == "nasdaq"
+                    else "https://www.nyse.com/regulation/regulation-sho"
+                ),
+            )
+            for provider, market in sorted({(r["provider"], r["market"]) for r in coverage})
+        ],
+    )
+
+
+def after_run(result, config, *, warehouse, captured_at):
+    if result["status"] != "SUCCEEDED":
+        return result
+    return deliver(
+        result,
+        config.exports,
+        pipeline="reg-sho-thresholds",
+        root=config.root,
+        load_tables=lambda: tables(config, result, warehouse, captured_at),
+    )

diff --git a/src/market_data_pipeline/pipelines/sec_fails_to_deliver/exports.py b/src/market_data_pipeline/pipelines/sec_fails_to_deliver/exports.py
new file mode 100644
--- /dev/null
+++ b/src/market_data_pipeline/pipelines/sec_fails_to_deliver/exports.py
@@ -0,0 +1,52 @@
+"""Additional exports use this run's immutable, checksummed SEC generation."""
+
+import json
+from pathlib import Path
+
+import pyarrow.parquet as pq
+
+from market_data_pipeline.pipelines.sec_fails_to_deliver.research_export import SOURCE_PAGE, _digest
+from market_data_pipeline.shared.exports import deliver
+
+
+def tables(config, result):
+    snapshot = Path(result["snapshot"]).resolve()
+    if not snapshot.is_relative_to((config.root / "parquet/snapshots").resolve()):
+        raise ValueError("SEC export snapshot outside source")
+    manifest = json.loads((snapshot / "manifest.json").read_text())
+    if manifest["snapshot_id"] != result["snapshot_id"]:
+        raise ValueError("SEC export generation mismatch")
+    output = {}
+    for name in ("gold", "coverage"):
+        path = snapshot / f"{name}.parquet"
+        if path.is_symlink() or _digest(path) != manifest["files"][name]:
+            raise ValueError("SEC export file checksum mismatch")
+        output[name] = pq.read_table(path)
+    return output, dict(
+        provider="U.S. Securities and Exchange Commission",
+        dataset="sec-fails-to-deliver",
+        source_page=SOURCE_PAGE,
+        knowledge_basis="CURRENT_VINTAGE",
+        source_coverage="NOT_CERTIFIED",
+        unit="shares outstanding as of settlement date",
+        price_basis="provider previous close",
+        missing_rows="UNKNOWN_NOT_ZERO",
+        interpretation=(
+            "outstanding balances, not daily flows; no inferred fail age or short-sale cause"
+        ),
+        publication=manifest,
+        run_id=result["run_id"],
+        snapshot_id=result["snapshot_id"],
+    )
+
+
+def after_run(result, config):
+    if result["status"] != "SUCCEEDED":
+        return result
+    return deliver(
+        result,
+        config.exports,
+        pipeline="sec-fails-to-deliver",
+        root=config.root,
+        load_tables=lambda: tables(config, result),
+    )

diff --git a/src/market_data_pipeline/shared/exports.py b/src/market_data_pipeline/shared/exports.py
new file mode 100644
--- /dev/null
+++ b/src/market_data_pipeline/shared/exports.py
@@ -0,0 +1,379 @@
+"""Opt-in additional file delivery. Producers own selection, schemas and admission."""
+
+import base64
+import csv
+import hashlib
+import io
+import json
+import math
+import os
+import re
+import shutil
+from dataclasses import dataclass
+from datetime import date, datetime
+from decimal import Decimal
+from pathlib import Path
+from tempfile import TemporaryDirectory
+from uuid import uuid4
+
+import yaml
+
+from market_data_pipeline.shared.files import writer_lock
+from market_data_pipeline.shared.yaml import UniqueLoader
+
+FORMATS = ("parquet", "csv", "jsonl")
+ENCODING = dict(
+    text_encoding="UTF-8",
+    csv_null="\\N",
+    csv_escape="backslash-prefix",
+    csv_nested="canonical-json",
+    csv_header=True,
+    csv_delimiter="comma",
+    csv_quoting="minimal-doublequote",
+    newline="LF",
+    jsonl_decimals="strings",
+    jsonl_dates="ISO-8601",
+    jsonl_binary="base64",
+    jsonl_nonfinite="reject",
+)
+
+
+@dataclass(frozen=True)
+class ExportSettings:
+    enabled: bool = False
+    directories: tuple[Path, ...] = ()
+    file_type: str = "parquet"
+    research_use_reference: str | None = None
+    max_rows: int = 1_000_000
+    max_bytes: int = 256 * 1024 * 1024
+
+    def __post_init__(self):
+        if (
+            type(self.enabled) is not bool
+            or self.file_type not in FORMATS
+            or not isinstance(self.directories, tuple)
+            or len(self.directories) > 16
+            or (self.enabled and not self.directories)
+            or any(not isinstance(p, Path) or not p.is_absolute() for p in self.directories)
+            or len(set(self.directories)) != len(self.directories)
+            or any(
+                a != b and a.is_relative_to(b) for a in self.directories for b in self.directories
+            )
+            or type(self.max_rows) is not int
+            or not 1 <= self.max_rows <= 10_000_000
+            or type(self.max_bytes) is not int
+            or not 1 <= self.max_bytes <= 512 * 1024 * 1024
+            or (
+                self.research_use_reference is not None
+                and (
+                    not isinstance(self.research_use_reference, str)
+                    or not self.research_use_reference.strip()
+                    or len(self.research_use_reference) > 1024
+                    or any(ord(c) < 32 for c in self.research_use_reference)
+                )
+            )
+        ):
+            raise ValueError("invalid additional export settings")
+
+
+def parse_exports(value, *, base_dir):
+    if not isinstance(value, dict) or set(value) - set(ExportSettings.__dataclass_fields__):
+        raise ValueError("unknown or invalid additional export settings")
+    directories = value.get("directories", [])
+    if not isinstance(directories, list) or any(
+        not isinstance(p, str) or not p.strip() or "://" in p or any(ord(c) < 32 for c in p)
+        for p in directories
+    ):
+        raise ValueError("exports.directories requires a list of local paths")
+    try:
+        paths = tuple(
+            Path(os.path.abspath(Path(base_dir) / Path(p).expanduser())) for p in directories
+        )
+    except (ValueError, RuntimeError, OSError):
+        raise ValueError("invalid additional export path") from None
+    return ExportSettings(**{**value, "directories": paths})
+
+
+def load_exports(path, *, pipeline):
+    path = Path(path)
+    try:
+        with path.open("rb") as stream:
+            body = stream.read(65537)
+        if len(body) > 65536:
+            raise ValueError
+        value = yaml.load(body, Loader=UniqueLoader)
+        if (
+            not isinstance(value, dict)
+            or set(value) != {"pipeline", "exports"}
+            or value["pipeline"] != pipeline
+        ):
+            raise ValueError
+        return parse_exports(value["exports"], base_dir=path.absolute().parent)
+    except (OSError, ValueError, TypeError, UnicodeError, yaml.YAMLError):
+        raise ValueError("invalid pipeline additional export configuration") from None
+
+
+def _json_value(value):
+    if isinstance(value, dict):
+        return {k: _json_value(v) for k, v in value.items()}
+    if isinstance(value, (list, tuple)):
+        return [_json_value(v) for v in value]
+    if isinstance(value, Decimal):
+        if not value.is_finite():
+            raise ValueError("nonfinite export decimal")
+        return str(value)
+    if isinstance(value, (datetime, date)):
+        return value.isoformat()
+    if isinstance(value, bytes):
+        return base64.b64encode(value).decode("ascii")
+    if isinstance(value, float) and not math.isfinite(value):
+        raise ValueError("nonfinite export number")
+    return value
+
+
+def _json(value):
+    return json.dumps(
+        _json_value(value),
+        ensure_ascii=False,
+        sort_keys=True,
+        separators=(",", ":"),
+        allow_nan=False,
+    )
+
+
+def json_records(rows):
+    """Explicit lossless projection for rich native JSON records, including empty."""
+    import pyarrow as pa
+
+    return pa.Table.from_pylist(
+        [{"row_index": i, "record_json": _json(row)} for i, row in enumerate(rows)],
+        schema=pa.schema(
+            [pa.field("row_index", pa.int64(), False), pa.field("record_json", pa.string(), False)]
+        ),
+    )
+
+
+class _LimitedWriter(io.BufferedWriter):
+    def __init__(self, path, limit):
+        super().__init__(open(path, "xb", buffering=0))
+        self.limit = limit
+
+    def write(self, data):
+        if self.tell() + len(data) > self.limit:
+            raise ValueError("additional export byte budget exceeded")
+        return super().write(data)
+
+
+def _csv_value(value):
+    if value is None:
+        return "\\N"
+    if isinstance(value, str):
+        return "\\" + value if value.startswith("\\") else value
+    if isinstance(value, (dict, list, tuple)):
+        return _json(value)
+    if isinstance(value, bool):
+        return "true" if value else "false"
+    return str(_json_value(value))
+
+
+def _write_table(table, path, kind, limit):
+    with _LimitedWriter(path, limit) as stream:
+        if kind == "parquet":
+            import pyarrow.parquet as pq
+
+            pq.write_table(table, stream, compression="zstd")
+        else:
+            with io.TextIOWrapper(stream, encoding="utf-8", newline="", write_through=True) as text:
+                writer = csv.writer(text, lineterminator="\n") if kind == "csv" else None
+                if writer:
+                    writer.writerow(table.column_names)
+                for batch in table.to_batches(max_chunksize=2048):
+                    for row in batch.to_pylist():
+                        if writer:
+                            writer.writerow([_csv_value(row[k]) for k in table.column_names])
+                        else:
+                            text.write(_json(row) + "\n")
+
+
+def _digest(path):
+    result = hashlib.sha256()
+    with path.open("rb") as stream:
+        while block := stream.read(1024 * 1024):
+            result.update(block)
+    return result.hexdigest()
+
+
+def _write_json(path, value, limit):
+    encoder = json.JSONEncoder(
+        ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
+    )
+    with _LimitedWriter(path, limit) as stream:
+        for chunk in encoder.iterencode(_json_value(value)):
+            stream.write(chunk.encode("utf-8"))
+
+
+def _prepare(folder, tables, metadata, settings, pipeline, identity):
+    import pyarrow as pa
+
+    if (
+        not isinstance(tables, dict)
+        or not 1 <= len(tables) <= 32
+        or not isinstance(metadata, dict)
+        or any(
+            not isinstance(k, str)
+            or not re.fullmatch(r"[a-z][a-z0-9_]{0,63}", k)
+            or not isinstance(t, pa.Table)
+            for k, t in tables.items()
+        )
+        or sum(t.num_rows for t in tables.values()) > settings.max_rows
+        or sum(t.nbytes for t in tables.values()) > settings.max_bytes
+    ):
+        raise ValueError("invalid or oversized additional export tables")
+    files, remaining = [], settings.max_bytes
+    for name, table in sorted(tables.items()):
+        path = folder / f"{name}.{settings.file_type}"
+        _write_table(table, path, settings.file_type, remaining)
+        remaining -= path.stat().st_size
+        files.append(
+            dict(
+                path=path.name,
+                rows=table.num_rows,
+                bytes=path.stat().st_size,
+                sha256=_digest(path),
+                arrow_schema=base64.b64encode(table.schema.serialize().to_pybytes()).decode(
+                    "ascii"
+                ),
+            )
+        )
+    manifest = dict(
+        schema_version="additional-export/1",
+        pipeline=pipeline,
+        export_id=identity,
+        file_type=settings.file_type,
+        source=metadata,
+        encoding=ENCODING,
+        files=files,
+    )
+    _write_json(folder / "manifest.json", manifest, remaining)
+    remaining -= (folder / "manifest.json").stat().st_size
+    pointer = dict(
+        schema_version="additional-export-pointer/1",
+        pipeline=pipeline,
+        export_id=identity,
+        generation=f"generations/{identity}",
+        manifest_sha256=_digest(folder / "manifest.json"),
+    )
+    _write_json(folder / "current.json", pointer, remaining)
+
+
+def _safe(path):
+    if any(p.is_symlink() for p in (path, *path.parents)):
+        raise ValueError("symlink additional export destination")
+
+
+def _sync(path):
+    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
+    try:
+        os.fsync(descriptor)
+    finally:
+        os.close(descriptor)
+
+
+def _copy(source, target):
+    with source.open("rb") as src, target.open("xb") as dst:
+        shutil.copyfileobj(src, dst, 1024 * 1024)
+        dst.flush()
+        os.fsync(dst.fileno())
+
+
+def _publish(prepared, directory, pipeline, identity, root):
+    _safe(directory)
+    resolved = directory.resolve()
+    source = Path(root).resolve()
+    if resolved.is_relative_to(source) or source.is_relative_to(resolved):
+        raise ValueError("additional export destination overlaps source storage")
+    namespace = directory / pipeline
+    for path in (
+        namespace,
+        namespace / ".writer.lock",
+        namespace / "generations",
+        namespace / "current.json",
+    ):
+        _safe(path)
+    namespace.mkdir(parents=True, exist_ok=True)
+    with writer_lock(namespace):
+        for path in (namespace, namespace / "generations", namespace / "current.json"):
+            _safe(path)
+        generations = namespace / "generations"
+        generations.mkdir(exist_ok=True)
+        stage = namespace / (".staging-" + identity)
+        final = generations / identity
+        pointer_stage = namespace / (".pointer-" + identity)
+        stage.mkdir()
+        try:
+            for path in sorted(prepared.iterdir()):
+                if path.name != "current.json":
+                    _copy(path, stage / path.name)
+            _sync(stage)
+            os.rename(stage, final)
+            _sync(generations)
+            _copy(prepared / "current.json", pointer_stage)
+            os.replace(pointer_stage, namespace / "current.json")
+            # The complete generation is selected at the atomic rename. A later
+            # durability-sync error must not misreport an already selected copy.
+            try:
+                _sync(namespace)
+            except OSError:
+                pass
+        finally:
+            if stage.exists():
+                shutil.rmtree(stage)
+            pointer_stage.unlink(missing_ok=True)
+    return f"generations/{identity}"
+
+
+def deliver(result, settings, *, pipeline, root, load_tables):
+    """One prepared source, independent atomic destinations, no primary status rewrite."""
+    if settings is None or not settings.enabled:
+        return result
+    identity = uuid4().hex
+    outcomes = [
+        dict(directory=str(p), status="FAILED", generation=None, error_code="SOURCE_READ_FAILED")
+        for p in settings.directories
+    ]
+    try:
+        if not re.fullmatch(r"[a-z][a-z0-9_-]{0,63}", pipeline):
+            raise ValueError("invalid additional export namespace")
+        with TemporaryDirectory(prefix="market-export-") as work:
+            prepared = Path(work)
+            tables, metadata = load_tables()
+            _prepare(prepared, tables, metadata, settings, pipeline, identity)
+            for directory, outcome in zip(settings.directories, outcomes, strict=True):
+                try:
+                    outcome["generation"] = _publish(prepared, directory, pipeline, identity, root)
+                    outcome.update(status="SUCCESS", error_code=None)
+                except Exception:
+                    outcome["error_code"] = "DESTINATION_WRITE_FAILED"
+    except Exception:
+        pass
+    succeeded = sum(v["status"] == "SUCCESS" for v in outcomes)
+    return {
+        **result,
+        "additional_exports": dict(
+            status="SUCCESS"
+            if succeeded == len(outcomes)
+            else "PARTIAL"
+            if succeeded
+            else "FAILED",
+            export_id=identity,
+            file_type=settings.file_type,
+            destinations=outcomes,
+        ),
+    }
+
+
+def failed_exports(result):
+    return (
+        isinstance(result, dict)
+        and result.get("additional_exports", {}).get("status", "SUCCESS") != "SUCCESS"
+    )

diff --git a/tests/test_additional_exports.py b/tests/test_additional_exports.py
new file mode 100644
--- /dev/null
+++ b/tests/test_additional_exports.py
@@ -0,0 +1,355 @@
+"""EXP-AC01/02/03: opt-in configuration, exact interchange and atomic fan-out."""
+
+import base64
+import csv
+import hashlib
+import json
+from datetime import UTC, date, datetime
+from decimal import Decimal
+
+import pyarrow as pa
+import pyarrow.parquet as pq
+import pytest
+
+from market_data_pipeline.shared.exports import deliver, load_exports, parse_exports
+
+
+def settings(tmp_path, **kw):
+    return parse_exports(
+        {"enabled": True, "directories": ["first", "second"], **kw}, base_dir=tmp_path
+    )
+
+
+def sample():
+    return pa.Table.from_pylist(
+        [
+            {
+                "symbol": "Café",
+                "quantity": Decimal("12345678901234567890123456789012345678"),
+                "ratio": '{"numerator":"1","denominator":"3"}',
+                "blank": "",
+                "nullable": None,
+                "literal": "\\N",
+                "date": date(2026, 12, 2),
+                "clock": datetime(2026, 12, 2, tzinfo=UTC),
+            },
+        ],
+        schema=pa.schema(
+            [
+                ("symbol", pa.string()),
+                ("quantity", pa.decimal128(38, 0)),
+                ("ratio", pa.string()),
+                ("blank", pa.string()),
+                ("nullable", pa.string()),
+                ("literal", pa.string()),
+                ("date", pa.date32()),
+                ("clock", pa.timestamp("us", tz="UTC")),
+            ]
+        ),
+    )
+
+
+def selected(directory, pipeline="demo"):
+    folder = directory / pipeline
+    pointer = json.loads((folder / "current.json").read_text())
+    generation = folder / pointer["generation"]
+    manifest = json.loads((generation / "manifest.json").read_text())
+    assert (
+        hashlib.sha256((generation / "manifest.json").read_bytes()).hexdigest()
+        == pointer["manifest_sha256"]
+    )
+    return generation, manifest
+
+
+def test_missing_exports_are_disabled_and_do_not_load_or_create(tmp_path):
+    original = {"status": "SUCCEEDED", "run_id": "unchanged"}
+
+    def forbidden():
+        raise AssertionError("disabled export read source")
+
+    value = deliver(
+        original,
+        parse_exports({}, base_dir=tmp_path),
+        pipeline="demo",
+        root=tmp_path / "source",
+        load_tables=forbidden,
+    )
+    assert value is original and list(tmp_path.iterdir()) == []
+
+
+def test_paths_defaults_and_pipeline_identity_are_independent(tmp_path):
+    config = tmp_path / "one.yml"
+    config.write_text("pipeline: aaii\nexports:\n  enabled: true\n  directories: [first, second]\n")
+    value = load_exports(config, pipeline="aaii")
+    assert value.file_type == "parquet" and value.directories == (
+        tmp_path / "first",
+        tmp_path / "second",
+    )
+    with pytest.raises(ValueError):
+        load_exports(config, pipeline="fomc-meeting-minutes")
+    assert parse_exports({}, base_dir=tmp_path).enabled is False
+    assert not (tmp_path / "first").exists()
+
+
+@pytest.mark.parametrize(
+    "patch",
+    [
+        {"enabled": "true"},
+        {"enabled": True, "directories": []},
+        {"directories": "first"},
+        {"directories": [""]},
+        {"directories": ["https://example.test/export"]},
+        {"directories": ["first", "./first"]},
+        {"directories": ["first", "first/nested"]},
+        {"directories": [str(i) for i in range(17)]},
+        {"file_type": "xlsx"},
+        {"file_type": None},
+        {"unknown": True},
+        {"max_rows": True},
+        {"max_rows": 0},
+        {"max_bytes": 536870913},
+        {"research_use_reference": ""},
+    ],
+)
+def test_invalid_export_settings_fail_before_writes(tmp_path, patch):
+    with pytest.raises(ValueError):
+        settings(tmp_path, **patch)
+    assert list(tmp_path.iterdir()) == []
+
+
+@pytest.mark.parametrize("file_type", ["parquet", "csv", "jsonl"])
+def test_all_formats_keep_exact_values_and_identical_multiple_copies(tmp_path, file_type):
+    calls = []
+    table = sample()
+
+    def source():
+        calls.append(1)
+        return {"observations": table}, {
+            "origin": "INVENTED_FIXTURE",
+            "coverage": {"status": "COMPLETE_FIXTURE"},
+        }
+
+    result = deliver(
+        {"status": "SUCCEEDED"},
+        settings(tmp_path, file_type=file_type),
+        pipeline="demo",
+        root=tmp_path / "source",
+        load_tables=source,
+    )
+    report = result["additional_exports"]
+    assert result["status"] == "SUCCEEDED" and report["status"] == "SUCCESS"
+    assert calls == [1] and len(report["destinations"]) == 2
+    copies = []
+    for directory in (tmp_path / "first", tmp_path / "second"):
+        generation, manifest = selected(directory)
+        info = manifest["files"][0]
+        content = (generation / info["path"]).read_bytes()
+        assert info["sha256"] == hashlib.sha256(content).hexdigest()
+        assert info["rows"] == 1 and info["bytes"] == len(content)
+        schema = pa.ipc.read_schema(pa.BufferReader(base64.b64decode(info["arrow_schema"])))
+        assert schema == table.schema
+        assert manifest["source"]["coverage"]["status"] == "COMPLETE_FIXTURE"
+        if file_type == "parquet":
+            assert pq.read_table(generation / info["path"]) == table
+        elif file_type == "jsonl":
+            value = json.loads(content)
+            assert value["quantity"] == "12345678901234567890123456789012345678"
+            assert value["nullable"] is None and value["blank"] == "" and value["literal"] == "\\N"
+        else:
+            with (generation / info["path"]).open(newline="") as stream:
+                value = next(csv.DictReader(stream))
+            assert value["quantity"] == "12345678901234567890123456789012345678"
+            assert (
+                value["nullable"] == "\\N" and value["blank"] == "" and value["literal"] == "\\\\N"
+            )
+        copies.append(content)
+    assert copies[0] == copies[1]
+
+
+def test_one_destination_failure_is_reported_and_previous_pointer_survives(tmp_path):
+    config = settings(tmp_path)
+
+    def source():
+        return {"observations": sample()}, {"source_capture_id": "original"}
+
+    old = deliver(
+        {"status": "SUCCEEDED"},
+        config,
+        pipeline="demo",
+        root=tmp_path / "source",
+        load_tables=source,
+    )
+    assert old["additional_exports"]["status"] == "SUCCESS"
+    pointer = tmp_path / "second/demo/current.json"
+    original = pointer.read_bytes()
+    (tmp_path / "second/demo/generations").rename(tmp_path / "second/demo/saved-generations")
+    (tmp_path / "second/demo/generations").write_text("blocked")
+    result = deliver(
+        {"status": "SUCCEEDED"},
+        config,
+        pipeline="demo",
+        root=tmp_path / "source",
+        load_tables=source,
+    )
+    assert result["status"] == "SUCCEEDED"
+    assert result["additional_exports"]["status"] == "PARTIAL"
+    assert [v["status"] for v in result["additional_exports"]["destinations"]] == [
+        "SUCCESS",
+        "FAILED",
+    ]
+    assert pointer.read_bytes() == original
+    assert "DESTINATION_WRITE_FAILED" in json.dumps(result)
+    assert not list((tmp_path / "second/demo").glob(".staging-*"))
+
+
+@pytest.mark.parametrize("failure", ["source", "rows", "bytes", "name"])
+def test_preparation_failure_has_no_output_or_private_error(tmp_path, failure):
+    def source():
+        if failure == "source":
+            raise RuntimeError("SECRET-password-private-root")
+        return {"../escape" if failure == "name" else "rows": sample()}, {"capture_id": "fixture"}
+
+    options = (
+        {"max_rows": 1} if failure == "rows" else {"max_bytes": 1} if failure == "bytes" else {}
+    )
+    if failure == "rows":
+        table = pa.concat_tables([sample(), sample()])
+
+        def source():
+            return {"rows": table}, {}
+
+    value = deliver(
+        {"status": "SUCCEEDED"},
+        settings(tmp_path, **options),
+        pipeline="demo",
+        root=tmp_path / "source",
+        load_tables=source,
+    )
+    assert value["additional_exports"]["status"] == "FAILED"
+    assert all(
+        d["error_code"] == "SOURCE_READ_FAILED" for d in value["additional_exports"]["destinations"]
+    )
+    assert "SECRET" not in json.dumps(value) and list(tmp_path.iterdir()) == []
+
+
+def test_symlink_and_source_overlap_cannot_write_into_pipeline(tmp_path):
+    root = tmp_path / "source"
+    root.mkdir()
+    link = tmp_path / "link"
+    link.symlink_to(root, target_is_directory=True)
+    for directory in (link, root / "nested"):
+        config = settings(tmp_path, directories=[str(directory)])
+        value = deliver(
+            {"status": "SUCCEEDED"},
+            config,
+            pipeline="demo",
+            root=root,
+            load_tables=lambda: ({"rows": sample()}, {}),
+        )
+        assert value["additional_exports"]["status"] == "FAILED"
+        assert list(root.iterdir()) == []
+
+
+def test_metadata_is_part_of_the_prepublication_byte_budget(tmp_path):
+    result = deliver(
+        {"status": "SUCCEEDED"},
+        settings(tmp_path, max_bytes=16384),
+        pipeline="demo",
+        root=tmp_path / "source",
+        load_tables=lambda: ({"rows": sample()}, {"too_large": "x" * 20000}),
+    )
+    assert result["additional_exports"]["status"] == "FAILED"
+    assert list(tmp_path.iterdir()) == []
+
+
+def test_pointer_failure_keeps_prior_selected_generation(tmp_path, monkeypatch):
+    from market_data_pipeline.shared import exports
+
+    config = settings(tmp_path)
+
+    def source():
+        return {"rows": sample()}, {}
+
+    original = deliver({}, config, pipeline="demo", root=tmp_path / "source", load_tables=source)
+    assert original["additional_exports"]["status"] == "SUCCESS"
+    pointer = tmp_path / "first/demo/current.json"
+    old = pointer.read_bytes()
+    replace = exports.os.replace
+
+    def fail(source, destination):
+        if destination == pointer:
+            raise OSError("private pointer failure")
+        return replace(source, destination)
+
+    monkeypatch.setattr(exports.os, "replace", fail)
+    current = deliver({}, config, pipeline="demo", root=tmp_path / "source", load_tables=source)
+    assert current["additional_exports"]["status"] == "PARTIAL"
+    assert pointer.read_bytes() == old
+
+
+def test_selected_complete_copy_is_not_misreported_after_final_sync_error(tmp_path, monkeypatch):
+    from market_data_pipeline.shared import exports
+
+    sync = exports._sync
+
+    def unavailable(path):
+        if path.name == "demo":
+            raise OSError("directory sync unavailable after pointer commit")
+        sync(path)
+
+    monkeypatch.setattr(exports, "_sync", unavailable)
+    value = deliver(
+        {},
+        settings(tmp_path),
+        pipeline="demo",
+        root=tmp_path / "source",
+        load_tables=lambda: ({"rows": sample()}, {}),
+    )
+    assert value["additional_exports"]["status"] == "SUCCESS"
+    selected(tmp_path / "first")
+    selected(tmp_path / "second")
+
+
+@pytest.mark.parametrize("kind", ["csv", "jsonl"])
+def test_text_files_reconstruct_typed_values_using_only_manifest(tmp_path, kind):
+    table = sample().append_column("blob", pa.array([b"\x00\xff"], type=pa.binary()))
+    value = deliver(
+        {},
+        settings(tmp_path, file_type=kind),
+        pipeline="demo",
+        root=tmp_path / "source",
+        load_tables=lambda: ({"rows": table}, {}),
+    )
+    assert value["additional_exports"]["status"] == "SUCCESS"
+    directory, meta = selected(tmp_path / "first")
+    info = meta["files"][0]
+    schema = pa.ipc.read_schema(pa.BufferReader(base64.b64decode(info["arrow_schema"])))
+    path = directory / info["path"]
+    if kind == "jsonl":
+        rows = [json.loads(line) for line in path.read_text().splitlines()]
+    else:
+        with path.open(newline="") as stream:
+            rows = list(csv.DictReader(stream))
+        for row in rows:
+            for key, cell in row.items():
+                row[key] = (
+                    None
+                    if cell == meta["encoding"]["csv_null"]
+                    else cell[1:]
+                    if cell.startswith("\\\\")
+                    else cell
+                )
+    for row in rows:
+        for field in schema:
+            cell = row[field.name]
+            if cell is None:
+                continue
+            if pa.types.is_decimal(field.type):
+                row[field.name] = Decimal(cell)
+            elif pa.types.is_date(field.type):
+                row[field.name] = date.fromisoformat(cell)
+            elif pa.types.is_timestamp(field.type):
+                row[field.name] = datetime.fromisoformat(cell)
+            elif pa.types.is_binary(field.type):
+                row[field.name] = base64.b64decode(cell)
+    assert pa.Table.from_pylist(rows, schema=schema) == table

diff --git a/tests/test_additional_exports_boundaries.py b/tests/test_additional_exports_boundaries.py
new file mode 100644
--- /dev/null
+++ b/tests/test_additional_exports_boundaries.py
@@ -0,0 +1,166 @@
+"""Every automatic native boundary keeps its committed state on export failure."""
+
+import hashlib
+import importlib
+from datetime import UTC, datetime
+from pathlib import Path
+
+import pytest
+import yaml
+from test_pipeline_additional_exports import export_base as export_base
+from test_pipeline_additional_exports import fomc_runner, settings
+from test_ssv_gold_query import load as load
+from test_ssv_parser import manifest as manifest
+
+from market_data_pipeline.shared import exports as delivery
+
+__all__ = ["export_base", "load", "manifest"]
+PACKAGES = (
+    "aaii",
+    "sec_fails_to_deliver",
+    "reg_sho_thresholds",
+    "naaim_exposure_public_delayed",
+    "finra_otc_transparency",
+    "finra_short_sale_volume",
+    "presidential_research",
+    "fomc_meeting_minutes",
+)
+
+
+def fingerprint(root):
+    return {
+        str(p.relative_to(root)): (hashlib.sha256(p.read_bytes()).hexdigest(), p.stat().st_mtime_ns)
+        for p in root.rglob("*")
+        if p.is_file()
+    }
+
+
+def configured(path, options):
+    raw = yaml.safe_load(path.read_text())
+    raw["exports"] = dict(
+        enabled=options.enabled,
+        directories=[str(p) for p in options.directories],
+        file_type=options.file_type,
+        research_use_reference=options.research_use_reference,
+    )
+    path.write_text(yaml.safe_dump(raw))
+
+
+def runner(package, root, options, monkeypatch, load, manifest):
+    if package == "aaii":
+        from market_data_pipeline.pipelines.aaii.pipeline import run
+
+        return lambda: run(
+            Path("tests/fixtures/aaii/sentiment.csv"),
+            Path("manifests/aaii-investor-sentiment.yml"),
+            root,
+            exports=options,
+        )
+    if package == "sec_fails_to_deliver":
+        from test_sec_ftd_pipeline import configured as config
+        from test_sec_ftd_pipeline import invoke
+
+        path, _ = config(root.parent)
+        configured(path, options)
+        return lambda: invoke(path)
+    if package == "reg_sho_thresholds":
+        from test_reg_sho_pipeline import _config
+
+        from market_data_pipeline.pipelines.reg_sho_thresholds.pipeline import run
+
+        path, _ = _config(root.parent)
+        configured(path, options)
+        return lambda: run(path, "fixture", clock=lambda: datetime(2026, 11, 4, 1, tzinfo=UTC))
+    if package == "naaim_exposure_public_delayed":
+        from market_data_pipeline.pipelines.naaim_exposure_public_delayed.pipeline import ingest
+
+        return lambda: ingest(
+            Path("tests/fixtures/naaim/delayed_table.html").read_bytes(),
+            root,
+            permission_reference="invented-fixture",
+            captured_at="2026-11-01T12:00:00Z",
+            exports=options,
+        )
+    if package == "finra_otc_transparency":
+        from test_otc_pipeline import run
+
+        return lambda: run(root, exports=options)
+    if package == "finra_short_sale_volume":
+        from test_ssv_publication import publish
+
+        load()
+        return lambda: publish(root, manifest, exports=options)
+    if package == "presidential_research":
+        from test_presidential_publication import NOW, setup_fixture
+
+        from market_data_pipeline.pipelines.presidential_research.publication import (
+            publish_baseline,
+        )
+
+        source, capture, review = setup_fixture(root.parent)
+        assert source == root
+        return lambda: publish_baseline(
+            source,
+            capture["capture_id"],
+            review["review_id"],
+            profile_id="fixture-v1",
+            created_at=NOW,
+            exports=options,
+        )
+    run, _, _ = fomc_runner(root.parent, options, monkeypatch)
+    return run
+
+
+@pytest.mark.parametrize("package", PACKAGES)
+@pytest.mark.parametrize("mode", ["disabled", "source_failure", "destination_failure"])
+def test_each_native_success_boundary_preserves_evidence(
+    tmp_path, export_base, monkeypatch, package, mode, load, manifest
+):
+    module = importlib.import_module("market_data_pipeline.pipelines." + package + ".exports")
+    options = settings(
+        export_base, enabled=mode != "disabled", research_use_reference="invented-fixture-research"
+    )
+    root = tmp_path if package == "finra_short_sale_volume" else tmp_path / "root"
+    if package == "fomc_meeting_minutes":
+        root = tmp_path / "source"
+    # The fixture's reviewed presidential workspace has its own native folder.
+    if package == "presidential_research":
+        root = tmp_path / "store"
+    calls = []
+    original = module.after_run
+
+    def audited(result, *args, **kwargs):
+        before = fingerprint(root)
+        value = original(result, *args, **kwargs)
+        assert fingerprint(root) == before
+        assert {k: v for k, v in value.items() if k != "additional_exports"} == result
+        calls.append(value)
+        return value
+
+    monkeypatch.setattr(module, "after_run", audited)
+    if mode in ("disabled", "source_failure"):
+
+        def forbidden(*args, **kwargs):
+            raise AssertionError("SECRET source read forbidden")
+
+        monkeypatch.setattr(module, "tables", forbidden)
+    else:
+
+        def fail(*args, **kwargs):
+            raise OSError("SECRET directory write failure")
+
+        monkeypatch.setattr(delivery, "_publish", fail)
+    run = runner(package, root, options, monkeypatch, load, manifest)
+    value = run()
+    assert len(calls) == 1
+    if mode == "disabled":
+        assert "additional_exports" not in value
+    else:
+        assert value["additional_exports"]["status"] == "FAILED"
+        assert all(
+            d["error_code"]
+            == ("SOURCE_READ_FAILED" if mode == "source_failure" else "DESTINATION_WRITE_FAILED")
+            for d in value["additional_exports"]["destinations"]
+        )
+    assert not list(export_base.iterdir())
+    assert "SECRET" not in str(value)

diff --git a/tests/test_additional_exports_dagster.py b/tests/test_additional_exports_dagster.py
new file mode 100644
--- /dev/null
+++ b/tests/test_additional_exports_dagster.py
@@ -0,0 +1,207 @@
+"""Enabled copy failures are surfaced without provider retries in Dagster."""
+
+from types import SimpleNamespace
+
+import dagster as dg
+import pytest
+
+
+@pytest.mark.parametrize(
+    "package,asset_name,class_name",
+    [
+        ("sec_fails_to_deliver", "sec_fails_to_deliver", "SecFtdConfig"),
+        ("reg_sho_thresholds", "reg_sho_threshold_list", "ThresholdConfig"),
+    ],
+)
+def test_config_driven_assets_report_additional_export_phase(
+    monkeypatch, package, asset_name, class_name
+):
+    from importlib import import_module
+
+    module = import_module("market_data_pipeline.pipelines." + package + ".dagster_defs")
+    result = {"status": "SUCCEEDED", "additional_exports": {"status": "FAILED"}}
+    monkeypatch.setattr(module, "acquire_and_run", lambda *a: result)
+    config = getattr(module, class_name)(config_path="unused.yml", partition="fixture")
+    with pytest.raises(dg.Failure) as error:
+        getattr(module, asset_name).op.compute_fn.decorated_fn(SimpleNamespace(), config)
+    assert error.value.allow_retries is False
+    assert error.value.metadata["phase"].value == "additional_exports"
+    assert result["status"] == "SUCCEEDED"
+
+
+def test_presidential_op_surfaces_copy_failure_after_native_commit(monkeypatch):
+    from market_data_pipeline.pipelines.presidential_research import dagster_defs as module
+
+    result = {"snapshotId": "fixture", "additional_exports": {"status": "PARTIAL"}}
+    monkeypatch.setattr(module, "publish_full_bundle", lambda *a, **kw: result)
+    config = module.PresidentialRebuildConfig(
+        workspace="unused",
+        ff_capture_id="a",
+        shiller_capture_id="b",
+        fedfunds_capture_id="c",
+        review_id="r",
+        profile_id="fixture",
+    )
+    with pytest.raises(dg.Failure) as error:
+        module.presidential_offline_rebuild.compute_fn.decorated_fn(config)
+    assert error.value.allow_retries is False
+    assert error.value.metadata["phase"].value == "additional_exports"
+
+
+def test_aaii_asset_forwards_runtime_exports_and_stops_retries(monkeypatch, tmp_path):
+    from market_data_pipeline.pipelines.aaii import dagster_defs as module
+    from market_data_pipeline.shared.exports import ExportSettings
+
+    marker = ExportSettings()
+    result = {"status": "succeeded", "additional_exports": {"status": "FAILED"}}
+    monkeypatch.setattr(module, "load_config", lambda *a: SimpleNamespace(exports=marker))
+    monkeypatch.setattr(module, "resolve_runtime", lambda **kw: (tmp_path, "sqlite", None))
+
+    def run(*a, **kw):
+        assert kw["exports"] is marker
+        return result
+
+    monkeypatch.setattr(module, "run", run)
+    with pytest.raises(dg.Failure) as error:
+        module.aaii_sentiment.op.compute_fn.decorated_fn(
+            SimpleNamespace(), module.AaiiConfig(config_path="fixture.yml")
+        )
+    assert error.value.allow_retries is False
+    assert error.value.metadata["phase"].value == "additional_exports"
+    assert result["status"] == "succeeded"
+
+
+def test_naaim_asset_forwards_export_file_without_retry_or_retention(monkeypatch, tmp_path):
+    from market_data_pipeline.pipelines.naaim_exposure_public_delayed import dagster_defs as module
+    from market_data_pipeline.shared.exports import ExportSettings
+
+    marker = ExportSettings()
+    monkeypatch.setattr(module, "load_exports", lambda *a, **kw: marker)
+
+    def run(*a, **kw):
+        assert kw["exports"] is marker
+        return {"additional_exports": {"status": "FAILED"}}
+
+    monkeypatch.setattr(module, "run_live", run)
+    monkeypatch.setattr(
+        module, "retain_captures", lambda *a, **kw: pytest.fail("retention after copy failure")
+    )
+    with pytest.raises(dg.Failure) as error:
+        module.naaim_delayed_capture.op.compute_fn.decorated_fn(
+            SimpleNamespace(),
+            module.NaaimDelayedConfig(
+                root=str(tmp_path),
+                permission_reference="invented",
+                exports_config_path="fixture.yml",
+            ),
+        )
+    assert error.value.allow_retries is False
+    assert error.value.metadata["phase"].value == "additional_exports"
+
+
+def test_ssv_job_forwards_acquisition_settings_to_publication(monkeypatch, tmp_path):
+    from market_data_pipeline.pipelines.finra_short_sale_volume import dagster_defs as module
+    from market_data_pipeline.shared.exports import ExportSettings
+
+    marker = ExportSettings()
+    settings = SimpleNamespace(
+        root=tmp_path, manifest=None, approved_use={}, operation="fixture", exports=marker
+    )
+    monkeypatch.setattr(module, "_enabled", lambda *a: None)
+    monkeypatch.setattr(module, "load_config", lambda *a: settings)
+    monkeypatch.setattr(module, "acquire", lambda *a, **kw: {"status": "COMPLETE"})
+
+    def publish(*a, **kw):
+        assert kw["exports"] is marker
+        return {
+            "state": "PUBLISHED",
+            "recovery_required": False,
+            "additional_exports": {"status": "FAILED"},
+        }
+
+    monkeypatch.setattr(module.publication, "publish", publish)
+    with pytest.raises(dg.Failure) as error:
+        module.finra_short_sale_volume.op.compute_fn.decorated_fn(
+            SimpleNamespace(),
+            module.SsvConfig(
+                config_path="fixture.yml",
+                start_date="2026-11-09",
+                end_date="2026-11-09",
+                scopes=["nyse_trf"],
+            ),
+        )
+    assert error.value.allow_retries is False
+    assert error.value.metadata["phase"].value == "additional_exports"
+
+
+@pytest.mark.parametrize("health_raises", [False, True])
+def test_fomc_job_forwards_runtime_and_enforces_after_completed_operation(
+    monkeypatch, health_raises
+):
+    from contextlib import nullcontext
+
+    from market_data_pipeline.pipelines.fomc_meeting_minutes import dagster_defs as module
+    from market_data_pipeline.shared.exports import ExportSettings
+
+    cfg = SimpleNamespace(postgres=None, exports=ExportSettings())
+    result = {"status": "completed", "additional_exports": {"status": "FAILED"}}
+    monkeypatch.setattr(module, "load_config", lambda *a: cfg)
+    monkeypatch.setattr(module, "load_operations", lambda *a: object())
+    monkeypatch.setattr(module, "_run_years", lambda *a: (1990, 1990))
+    monkeypatch.setattr(module, "validate_run", lambda *a, **kw: None)
+    monkeypatch.setattr(module, "PostgresInventoryStore", lambda *a: nullcontext(object()))
+
+    def run(selected, *a, **kw):
+        assert selected.exports is cfg.exports
+        return result
+
+    monkeypatch.setattr(module, "run_operation", run)
+    health_calls = []
+
+    def health(*a, **kw):
+        health_calls.append(True)
+        if health_raises:
+            raise ValueError("private catalog fault")
+        return {"status": "healthy"}
+
+    monkeypatch.setattr(module, "health", health)
+    monkeypatch.setattr(module, "_operation_metadata", lambda *a: {})
+    with pytest.raises(dg.Failure) as error:
+        module.fomc_meeting_minutes_refresh.op.compute_fn.decorated_fn(
+            SimpleNamespace(),
+            module.FomcConfig(config_path="fixture.yml", operations_path="unused.yml"),
+        )
+    assert error.value.allow_retries is False
+    assert error.value.metadata["phase"].value == "additional_exports"
+    assert result["status"] == "completed"
+    assert health_calls == []
+
+
+@pytest.mark.parametrize("phase", ["fetch", "publish"])
+def test_presidential_invalid_export_config_precedes_source_work(monkeypatch, tmp_path, phase):
+    from market_data_pipeline.pipelines.presidential_research import dagster_defs as module
+
+    config_file = tmp_path / "exports.yml"
+    config_file.write_text("pipeline: wrong-pipeline\nexports:\n  enabled: false\n")
+
+    def forbidden(*a, **kw):
+        pytest.fail("source work before export configuration validation")
+
+    for name in ("fetch_selected", "ingest_capture", "load_review_version"):
+        monkeypatch.setattr(module, name, forbidden)
+    with pytest.raises(ValueError, match="pipeline"):
+        if phase == "fetch":
+            module.presidential_live_fetch.compute_fn.decorated_fn(
+                module.PresidentialFetchConfig(
+                    workspace=str(tmp_path),
+                    source_config="unused.yml",
+                    source_ids=["FF_MKT_001", "FEDFUNDS_001", "SHILLER_001"],
+                    review_id="r",
+                    profile_id="local-fixture",
+                    exports_config_path=str(config_file),
+                )
+            )
+        else:
+            module.presidential_live_publish.compute_fn.decorated_fn(
+                {"exports_config_path": str(config_file)}
+            )

diff --git a/tests/test_additional_exports_entrypoints.py b/tests/test_additional_exports_entrypoints.py
new file mode 100644
--- /dev/null
+++ b/tests/test_additional_exports_entrypoints.py
@@ -0,0 +1,212 @@
+"""Pipeline-specific config and CLI forwarding for optional automatic delivery."""
+
+import importlib
+import json
+from contextlib import nullcontext
+from pathlib import Path
+from types import SimpleNamespace
+
+import pytest
+import yaml
+
+from market_data_pipeline.shared.exports import ExportSettings
+
+
+@pytest.mark.parametrize(
+    "package,example",
+    [
+        ("aaii", "config/postgres.example.yml"),
+        ("sec_fails_to_deliver", "config/sec_fails_to_deliver/pipeline.example.yml"),
+        ("reg_sho_thresholds", "config/reg_sho_thresholds/pipeline.example.yml"),
+        ("fomc_meeting_minutes", "config/fomc_meeting_minutes/pipeline.example.yml"),
+        ("finra_short_sale_volume", "config/finra_short_sale_volume/pipeline.example.yml"),
+        (
+            "finra_short_sale_volume.acquisition",
+            "config/finra_short_sale_volume/acquisition.example.yml",
+        ),
+    ],
+)
+def test_runtime_configs_independently_parse_export_block(tmp_path, package, example):
+    value = yaml.safe_load(Path(example).read_text())
+    value["exports"] = {"enabled": True, "directories": ["first", "second"]}
+    if package.startswith("finra_short_sale_volume"):
+        from test_ssv_bronze import fixture_grant
+
+        value.update(
+            operation="fixture",
+            approved_use=fixture_grant(),
+            manifest=str(Path("manifests/finra-short-sale-volume.yml").resolve()),
+        )
+    path = tmp_path / "pipeline.yml"
+    path.write_text(yaml.safe_dump(value))
+    module = (
+        "finra_short_sale_volume.acquisition_config"
+        if package.endswith(".acquisition")
+        else package + ".config"
+    )
+    settings = importlib.import_module("market_data_pipeline.pipelines." + module).load_config(path)
+    assert settings.exports.enabled is True and settings.exports.file_type == "parquet"
+    assert settings.exports.directories == (tmp_path / "first", tmp_path / "second")
+    assert not (tmp_path / "first").exists() and not (tmp_path / "second").exists()
+
+
+@pytest.mark.parametrize("package", ["sec_fails_to_deliver", "reg_sho_thresholds"])
+def test_inline_config_clis_keep_native_success_and_report_failed_copy(
+    monkeypatch, capsys, package
+):
+    module = importlib.import_module("market_data_pipeline.pipelines." + package + ".cli")
+    result = {"status": "SUCCEEDED", "additional_exports": {"status": "FAILED"}}
+
+    def run(path, partition):
+        assert path == Path("unused.yml") and partition == "fixture"
+        return result
+
+    monkeypatch.setattr(module, "run", run)
+    assert module.main(["run", "--config", "unused.yml", "--partition", "fixture"]) == 2
+    assert json.loads(capsys.readouterr().out)["status"] == "SUCCEEDED"
+
+
+def test_naaim_cli_loads_separate_pipeline_delivery_settings(tmp_path, monkeypatch, capsys):
+    from market_data_pipeline.pipelines.naaim_exposure_public_delayed import cli
+
+    cfg = tmp_path / "exports.yml"
+    cfg.write_text(
+        yaml.safe_dump(
+            {
+                "pipeline": "naaim-exposure-index-public-delayed",
+                "exports": {
+                    "enabled": True,
+                    "directories": ["one"],
+                    "file_type": "csv",
+                    "research_use_reference": "invented-research",
+                },
+            }
+        )
+    )
+
+    def run(*a, **kw):
+        assert kw["exports"].enabled and kw["exports"].file_type == "csv"
+        assert kw["exports"].research_use_reference == "invented-research"
+        return {"run_id": "fixture", "additional_exports": {"status": "FAILED"}}
+
+    monkeypatch.setattr(cli, "run_live", run)
+    assert (
+        cli.main(
+            [
+                "--root",
+                str(tmp_path / "source"),
+                "--permission-reference",
+                "invented-fixture",
+                "--exports-config",
+                str(cfg),
+            ]
+        )
+        == 2
+    )
+    assert json.loads(capsys.readouterr().out)["run_id"] == "fixture"
+    assert not (tmp_path / "source").exists()
+
+
+def test_presidential_cli_loads_its_own_delivery_settings(tmp_path, monkeypatch, capsys):
+    from market_data_pipeline.pipelines.presidential_research import cli
+
+    cfg = tmp_path / "exports.yml"
+    cfg.write_text(
+        yaml.safe_dump(
+            {
+                "pipeline": "presidential-research",
+                "exports": {"enabled": True, "directories": ["one"], "file_type": "jsonl"},
+            }
+        )
+    )
+
+    def publish(*a, **kw):
+        assert kw["exports"].enabled and kw["exports"].file_type == "jsonl"
+        return {"snapshotId": "fixture", "additional_exports": {"status": "FAILED"}}
+
+    monkeypatch.setattr(cli, "publish_baseline", publish)
+    assert (
+        cli.main(
+            [
+                "publish-baseline",
+                "--workspace",
+                str(tmp_path / "source"),
+                "--capture-id",
+                "fixture",
+                "--review-id",
+                "fixture",
+                "--profile",
+                "fixture-v1",
+                "--exports-config",
+                str(cfg),
+            ]
+        )
+        == 2
+    )
+    assert json.loads(capsys.readouterr().out)["snapshotId"] == "fixture"
+    assert not (tmp_path / "source").exists()
+
+
+def test_ssv_cli_forwards_delivery_settings_only_to_publication(tmp_path, monkeypatch, capsys):
+    from market_data_pipeline.pipelines.finra_short_sale_volume import cli
+
+    marker = ExportSettings()
+    cfg = SimpleNamespace(
+        root=tmp_path, manifest=None, approved_use={}, transform_operation="fixture", exports=marker
+    )
+    monkeypatch.setattr(cli, "load_config", lambda *a: cfg)
+
+    def publish(*a, **kw):
+        assert kw["exports"] is marker
+        return {"state": "PUBLISHED", "additional_exports": {"status": "FAILED"}}
+
+    monkeypatch.setattr(cli.publication, "publish", publish)
+    assert (
+        cli.main(
+            [
+                "publish",
+                "--config",
+                "unused.yml",
+                "--trade-date",
+                "2026-11-09",
+                "--scope",
+                "nyse_trf",
+            ]
+        )
+        == 2
+    )
+    assert json.loads(capsys.readouterr().out)["state"] == "PUBLISHED"
+
+
+def test_fomc_cli_forwards_runtime_exports_and_retains_completed_result(monkeypatch, capsys):
+    from market_data_pipeline.pipelines.fomc_meeting_minutes import cli
+
+    cfg = SimpleNamespace(postgres=None, exports=ExportSettings())
+    monkeypatch.setattr(cli, "load_config", lambda *a: cfg)
+    monkeypatch.setattr(cli, "load_operations", lambda *a: object())
+    monkeypatch.setattr(cli, "validate_run", lambda *a, **kw: None)
+    monkeypatch.setattr(cli, "PostgresInventoryStore", lambda *a: nullcontext(object()))
+
+    def run(selected, *a, **kw):
+        assert selected.exports is cfg.exports
+        return {"status": "completed", "additional_exports": {"status": "FAILED"}}
+
+    monkeypatch.setattr(cli, "run_operation", run)
+    assert (
+        cli.main(
+            [
+                "run",
+                "--config",
+                "unused.yml",
+                "--operations",
+                "unused.yml",
+                "--start-year",
+                "1990",
+                "--end-year",
+                "1990",
+                "--live",
+            ]
+        )
+        == 2
+    )
+    assert json.loads(capsys.readouterr().out)["status"] == "completed"

diff --git a/tests/test_pipeline_additional_exports.py b/tests/test_pipeline_additional_exports.py
new file mode 100644
--- /dev/null
+++ b/tests/test_pipeline_additional_exports.py
@@ -0,0 +1,392 @@
+"""EXP-AC04 automatic exports at source-owned offline success boundaries."""
+
+import json
+from datetime import UTC, datetime
+from pathlib import Path
+from types import SimpleNamespace
+
+import pyarrow.parquet as pq
+import pytest
+import yaml
+from test_additional_exports import selected
+from test_ssv_gold_query import load as load
+from test_ssv_parser import manifest as manifest
+
+from market_data_pipeline.shared.exports import parse_exports
+
+__all__ = ["load", "manifest"]
+
+
+@pytest.fixture
+def export_base(tmp_path_factory):
+    return tmp_path_factory.mktemp("additional-export-destinations")
+
+
+def settings(base, **options):
+    return parse_exports({"enabled": True, "directories": ["one", "two"], **options}, base_dir=base)
+
+
+def add_settings(path, base):
+    value = yaml.safe_load(path.read_text())
+    value["exports"] = {"enabled": True, "directories": [str(base / "one"), str(base / "two")]}
+    path.write_text(yaml.safe_dump(value))
+
+
+def report(result):
+    assert result["additional_exports"]["status"] == "SUCCESS", result
+    assert len(result["additional_exports"]["destinations"]) == 2
+
+
+def test_aaii_success_exports_its_returned_snapshot(tmp_path, export_base):
+    from market_data_pipeline.pipelines.aaii.pipeline import run
+
+    result = run(
+        Path("tests/fixtures/aaii/sentiment.csv"),
+        Path("manifests/aaii-investor-sentiment.yml"),
+        tmp_path / "source",
+        exports=settings(export_base),
+    )
+    report(result)
+    directory, meta = selected(export_base / "one", "aaii-investor-sentiment")
+    assert [f["path"] for f in meta["files"]] == ["audit.parquet", "gold.parquet", "silver.parquet"]
+    assert pq.read_table(directory / "gold.parquet").num_rows == result["row_count"]
+    assert meta["source"]["run_id"] == result["run_id"]
+
+
+def test_sec_success_and_failed_run_preserve_export_pointer(tmp_path, export_base):
+    from test_sec_ftd_pipeline import configured, invoke
+
+    path, source = configured(tmp_path)
+    add_settings(path, export_base)
+    value = invoke(path)
+    report(value)
+    _, meta = selected(export_base / "one", "sec-fails-to-deliver")
+    assert meta["source"]["snapshot_id"] == value["snapshot_id"]
+    assert meta["source"]["source_coverage"] == "NOT_CERTIFIED"
+    pointer = export_base / "one/sec-fails-to-deliver/current.json"
+    before = pointer.read_bytes()
+    source.write_bytes(b"broken fixture")
+    rejected = invoke(path)
+    assert rejected["status"] != "SUCCEEDED" and "additional_exports" not in rejected
+    assert pointer.read_bytes() == before
+
+
+def test_thresholds_export_one_capture_cutoff_and_native_types(tmp_path, export_base):
+    from test_reg_sho_pipeline import _config
+
+    from market_data_pipeline.pipelines.reg_sho_thresholds.pipeline import run
+
+    path, _ = _config(tmp_path)
+    add_settings(path, export_base)
+    result = run(path, "fixture", clock=lambda: datetime(2026, 11, 4, 1, tzinfo=UTC))
+    report(result)
+    directory, meta = selected(export_base / "one", "reg-sho-thresholds")
+    assert {f["path"] for f in meta["files"]} == {
+        "membership.parquet",
+        "coverage.parquet",
+        "episodes.parquet",
+    }
+    assert meta["source"]["capture_sequence"] == result["capture_sequence"]
+    assert meta["source"]["sources"][0]["source_page"].startswith("https://www.nasdaqtrader.com/")
+    assert pq.read_table(directory / "membership.parquet").num_rows == result["row_count"]
+
+
+def test_naaim_requires_reference_and_retains_delay(tmp_path, export_base):
+    from market_data_pipeline.pipelines.naaim_exposure_public_delayed.pipeline import ingest
+
+    raw = Path("tests/fixtures/naaim/delayed_table.html").read_bytes()
+    root = tmp_path / "source"
+    with pytest.raises(ValueError, match="research_use_reference"):
+        ingest(
+            raw,
+            root,
+            permission_reference="invented-fixture",
+            captured_at="2026-11-01T12:00:00Z",
+            exports=settings(export_base),
+        )
+    assert not root.exists()
+    result = ingest(
+        raw,
+        root,
+        permission_reference="invented-fixture",
+        captured_at="2026-11-01T12:00:00Z",
+        exports=settings(export_base, research_use_reference="invented-fixture-research"),
+    )
+    report(result)
+    _, meta = selected(export_base / "one", "naaim-exposure-index-public-delayed")
+    assert meta["source"]["provider_delay_months"] == 3
+
+
+def test_otc_preserves_exact_records_and_never_exports_unverified(tmp_path, export_base):
+    from test_otc_pipeline import run
+
+    result = run(tmp_path / "source", exports=settings(export_base))
+    report(result)
+    directory, meta = selected(export_base / "one", "finra-otc-transparency")
+    assert meta["source"]["triggering_capture_id"] == result["capture_id"]
+    rows = [
+        json.loads(r["record_json"])
+        for r in pq.read_table(directory / "participants.parquet").to_pylist()
+    ]
+    assert any(r["weekly_shares"] == "12345678901234567890" for r in rows)
+    assert all(isinstance(r["weekly_shares"], str) for r in rows)
+    value = run(tmp_path / "source", expected_rows=None, exports=settings(export_base))
+    assert value["status"] == "UNVERIFIED" and "additional_exports" not in value
+
+
+def test_ssv_export_preserves_fixture_admission_and_schema(tmp_path, export_base, load, manifest):
+    from test_ssv_publication import publish
+
+    load()
+    result = publish(tmp_path, manifest, exports=settings(export_base))
+    report(result)
+    directory, meta = selected(export_base / "one", "finra-short-sale-volume")
+    assert meta["source"]["publication"]["generation_id"] == result["generation_id"]
+    assert meta["source"]["rights"]["data_kind"] == "INVENTED_FIXTURE"
+    assert pq.read_table(directory / "research.parquet").num_rows > 0
+
+
+def test_presidential_baseline_table_mapping(tmp_path, export_base):
+    from test_presidential_publication import NOW, setup_fixture
+
+    from market_data_pipeline.pipelines.presidential_research.publication import publish_baseline
+
+    root, capture, review = setup_fixture(tmp_path)
+    result = publish_baseline(
+        root,
+        capture["capture_id"],
+        review["review_id"],
+        profile_id="fixture-v1",
+        created_at=NOW,
+        exports=settings(export_base),
+    )
+    report(result)
+    directory, meta = selected(export_base / "one", "presidential-research")
+    assert meta["source"]["catalog"]["snapshotId"] == result["snapshotId"]
+    for original, name in meta["source"]["table_bindings"].items():
+        assert name == original.replace("-", "_") and (directory / (name + ".parquet")).is_file()
+
+
+def test_presidential_full_bundle_retains_five_datasets_and_artifact_inventory(
+    tmp_path, export_base, monkeypatch
+):
+    from test_presidential_bundle_assembly import NOW, fixture
+
+    from market_data_pipeline.pipelines.presidential_research.publication import publish_full_bundle
+
+    root, ids, review = fixture(tmp_path, monkeypatch)
+    value = publish_full_bundle(
+        root,
+        ids,
+        review["review_id"],
+        profile_id="fixture-complete",
+        created_at=NOW,
+        exports=settings(export_base),
+    )
+    report(value)
+    directory, meta = selected(export_base / "one", "presidential-research")
+    assert len(meta["source"]["table_bindings"]) == 5 and len(meta["files"]) == 6
+    assert pq.read_table(directory / "artifacts.parquet").num_rows == 7
+
+
+def fomc_runner(tmp_path, export_settings, monkeypatch, source_failure=False):
+    from market_data_pipeline.pipelines.fomc_meeting_minutes import operations
+
+    before = {"inventory": None, "text": None, "chunk": None}
+    after = {"inventory": "i1", "text": "t1", "chunk": "c1"}
+    audits = []
+    cfg = SimpleNamespace(root=tmp_path / "source", manifest="invented", exports=export_settings)
+    store = SimpleNamespace(
+        config=SimpleNamespace(schema="fomc_meeting_minutes_test_exports"),
+        connection=SimpleNamespace(execute=lambda *a: SimpleNamespace(fetchone=lambda: [True])),
+    )
+
+    class Audit:
+        def __init__(self, store):
+            pass
+
+        def pointers(self):
+            return before
+
+        def begin(self, value, **kw):
+            return "run-fixture"
+
+        def append(self, identity, value, **kw):
+            audits.append(dict(value))
+
+    class Batch:
+        def __init__(self, cfg, *args, **kwargs):
+            self.cfg = cfg
+            self.run = None
+            self.unknown_capture_bytes = False
+            self.received = 0
+            self.startup_attempt_id = "fixture"
+            self.selected_documents = 1
+            self.outcomes = {}
+            self.source_outcomes = {}
+            self.excluded = []
+
+            def text_read(*args, **kwargs):
+                if source_failure:
+                    raise ValueError("SECRET source fault")
+                return {
+                    "catalog_id": "t1",
+                    "representations": [{"source_url": "https://example.invalid/invented"}],
+                    "gaps": [],
+                }
+
+            self.text_catalog = SimpleNamespace(read=text_read)
+            self.chunk_catalog = SimpleNamespace(
+                read=lambda *a, **kw: {
+                    "catalog_id": "c1",
+                    "text_catalog_id": "t1",
+                    "selections": [{"set_id": "s1"}],
+                }
+            )
+            self.chunks = SimpleNamespace(
+                read_set=lambda *a, **kw: {
+                    "chunks": [{"text": "invented fixture", "eligible": True}]
+                }
+            )
+
+        def load_cache(self):
+            pass
+
+        def start(self):
+            pass
+
+        def inventories(self):
+            return []
+
+        def publish(self, previous, finalize):
+            finalize(after)
+
+    monkeypatch.setattr(operations, "validate_run", lambda *a, **kw: (1990,))
+    monkeypatch.setattr(operations, "load_manifest", lambda *a: SimpleNamespace(to_dict=lambda: {}))
+    monkeypatch.setattr(operations, "OperationStore", Audit)
+    monkeypatch.setattr(operations, "Batch", Batch)
+
+    def run():
+        return operations.run_operation(
+            cfg,
+            SimpleNamespace(to_dict=lambda: {}),
+            inventory_store=store,
+            start_year=1990,
+            end_year=1990,
+            live=True,
+        )
+
+    return run, audits, after
+
+
+@pytest.mark.parametrize("source_failure", [False, True])
+def test_fomc_export_failure_does_not_rewrite_completed_audit(
+    tmp_path, export_base, monkeypatch, source_failure
+):
+    run, audits, after = fomc_runner(tmp_path, settings(export_base), monkeypatch, source_failure)
+    result = run()
+    assert result["status"] == "completed" and result["pointers_after"] == after
+    assert [a["status"] for a in audits] == ["completed"]
+    assert result["additional_exports"]["status"] == ("FAILED" if source_failure else "SUCCESS")
+    assert "SECRET" not in json.dumps(result)
+
+
+def test_aaii_cli_config_is_opt_in_and_copy_failure_is_nonzero(tmp_path, export_base, capsys):
+    from market_data_pipeline.pipelines.aaii.cli import main
+
+    path = tmp_path / "runtime.yml"
+    path.write_text(
+        yaml.safe_dump(
+            {
+                "warehouse": "sqlite",
+                "root": str(tmp_path / "source"),
+                "exports": {
+                    "enabled": True,
+                    "directories": [str(export_base / "one"), str(export_base / "two")],
+                    "file_type": "jsonl",
+                },
+            }
+        )
+    )
+    (export_base / "one").write_text("blocked directory")
+    code = main(["run", "--input", "tests/fixtures/aaii/sentiment.csv", "--config", str(path)])
+    value = json.loads(capsys.readouterr().out)
+    assert code == 2 and value["status"] == "succeeded"
+    assert value["additional_exports"]["status"] == "PARTIAL"
+    assert Path(value["snapshot"]).is_dir()
+    _, meta = selected(export_base / "two", "aaii-investor-sentiment")
+    assert meta["file_type"] == "jsonl"
+
+
+def test_otc_cli_reads_its_own_export_config(tmp_path, export_base, capsys):
+    from test_otc_cli import FIXTURE, MANIFEST
+
+    from market_data_pipeline.pipelines.finra_otc_transparency.cli import main
+
+    path = tmp_path / "exports.yml"
+    path.write_text(
+        yaml.safe_dump(
+            {
+                "pipeline": "finra-otc-transparency",
+                "exports": {
+                    "enabled": True,
+                    "directories": [str(export_base / "one")],
+                    "file_type": "csv",
+                },
+            }
+        )
+    )
+    code = main(
+        [
+            "run",
+            "--root",
+            str(tmp_path / "source"),
+            "--invented-fixture",
+            "--manifest",
+            str(MANIFEST),
+            "--input",
+            str(FIXTURE),
+            "--week",
+            "2026-10-19",
+            "--product",
+            "ATS_WEEKLY_DETAIL",
+            "--tier",
+            "T1",
+            "--expected-rows",
+            "3",
+            "--exports-config",
+            str(path),
+        ]
+    )
+    value = json.loads(capsys.readouterr().out)
+    assert code == 0 and value["status"] == "PUBLISHED"
+    _, meta = selected(export_base / "one", "finra-otc-transparency")
+    assert meta["file_type"] == "csv"
+
+
+def test_ssv_changed_publication_identity_writes_no_destinations(
+    tmp_path, export_base, load, manifest, monkeypatch
+):
+    from test_ssv_bronze import fixture_grant
+    from test_ssv_publication import publish
+
+    from market_data_pipeline.pipelines.finra_short_sale_volume import exports, publication
+
+    load()
+    value = publish(tmp_path, manifest)
+    read = publication.read
+
+    def changed(*args, **kw):
+        return {**read(*args, **kw), "generation_id": "changed-generation"}
+
+    monkeypatch.setattr(publication, "read", changed)
+    result = exports.after_run(
+        value,
+        settings(export_base),
+        root=tmp_path,
+        manifest=manifest,
+        approved_use=fixture_grant(),
+        operation="fixture",
+    )
+    assert result["state"] == "PUBLISHED" and result["additional_exports"]["status"] == "FAILED"
+    assert list(export_base.iterdir()) == []
```
