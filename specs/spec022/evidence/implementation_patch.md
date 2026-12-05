# Additional exports implementation delta

Against the staged OTC-T09 baseline, before final review. New modules/tests are
read in full separately; this records existing native/config/entrypoint edits.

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
index efd4693..9ae1162 100644
--- a/src/market_data_pipeline/pipelines/fomc_meeting_minutes/dagster_defs.py
+++ b/src/market_data_pipeline/pipelines/fomc_meeting_minutes/dagster_defs.py
@@ -18,6 +18,7 @@ from market_data_pipeline.pipelines.fomc_meeting_minutes.operations import (
     run_operation,
     validate_run,
 )
+from market_data_pipeline.shared.exports import failed_exports
 
 
 class FomcConfig(dg.Config):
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
index 57e7030..744f839 100644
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
@@ -30,22 +32,38 @@ class PresidentialFetchConfig(dg.Config):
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
 
 
@@ -73,6 +91,7 @@ def presidential_live_fetch(config: PresidentialFetchConfig):
         "workspace": config.workspace,
         "review_id": config.review_id,
         "profile_id": config.profile_id,
+        "exports_config_path": config.exports_config_path,
     }
 
 
@@ -96,12 +115,17 @@ def presidential_live_publish(selection: dict):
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
+            exports=load_exports(selection["exports_config_path"], pipeline="presidential-research")
+            if selection.get("exports_config_path")
+            else None,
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
index b6a3df4..4d3f0d6 100644
--- a/src/market_data_pipeline/pipelines/sec_fails_to_deliver/cli.py
+++ b/src/market_data_pipeline/pipelines/sec_fails_to_deliver/cli.py
@@ -17,6 +17,7 @@ from market_data_pipeline.pipelines.sec_fails_to_deliver.manifest import (
 )
 from market_data_pipeline.pipelines.sec_fails_to_deliver.pipeline import acquire_and_run, gold, run
 from market_data_pipeline.pipelines.sec_fails_to_deliver.warehouse import is_database_error
+from market_data_pipeline.shared.exports import failed_exports
 
 
 def _json_value(value):
@@ -209,4 +210,6 @@ def main(argv: list[str] | None = None) -> int:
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
```
