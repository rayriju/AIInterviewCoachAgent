# Topic 1: Ingestion and Orchestration — Scenario Questions

### Q1. You are migrating 400+ legacy on-premises SQL Server and Oracle ingestion pipelines into Azure/Microsoft Fabric. The DBA team refuses to allow heavy `SELECT` queries during business hours. How do you architect the ingestion and orchestration?

Short answer (30 seconds):
Replace polling `SELECT` queries with **log-based CDC** (Fabric Mirroring / Azure SQL CDC / Oracle GoldenGate or Debezium -> Event Hubs) for high-churn tables, and use **metadata-driven ADF/Fabric pipelines** over an **HA Self-Hosted Integration Runtime (SHIR)** scheduled during off-peak windows for low-churn tables. Never build 400 separate pipelines; build 2–3 parameterized, metadata-driven templates.

Detailed answer:
1. **Metadata-Driven Framework:** Store source table names, watermark columns, target paths, and load types (Full vs. Watermark vs. CDC) in a control database (Azure SQL / Fabric SQL DB). A single parent pipeline reads the control table and invokes parameterized child pipelines using `ForEach` with controlled batch concurrency (e.g., max 10–15 concurrent connections per source DB).
2. **Protect the OLTP Source:**
   - Enable **CDC** on high-volume tables so reads happen from transaction logs rather than table scans.
   - For Oracle/SQL Server tables without CDC, route `SELECT` queries to a **Read Replica** (Always On Availability Group secondary / Oracle Active Data Guard) instead of the primary OLTP node.
3. **Network & Compute:** Deploy a 2–4 node **SHIR** cluster close to the on-prem DBs (or in an ExpressRoute-connected VNet) to handle compression and Parquet conversion before sending data over ExpressRoute to ADLS Gen2 / OneLake.

How AI can speed this up (and what a human must check):
- AI can parse legacy SSIS `.dtsx` XML packages or ADF JSONs to extract source-to-target mappings and populate the metadata control table automatically.
- A human must verify DBA constraints (max concurrent connections, read-replica lag SLAs, and whether CDC log retention impacts on-prem disk space).

Trade-offs and when NOT to use it:
- Do not enable CDC on 400 tables if 350 of them are tiny (<10 MB) static lookup tables—full-load them once a night to avoid CDC log overhead.

Azure / GCP / AWS equivalents (say where they are not equivalent):
- Azure: Metadata-driven ADF/Fabric Pipelines + HA SHIR + Fabric Mirroring / Debezium.
- GCP: Datastream (serverless CDC for Oracle/SQL Server/MySQL/PostgreSQL) + Cloud Composer for metadata-driven batch loads.
- AWS: AWS DMS (CDC for Oracle/SQL Server) + AWS Glue / Step Functions metadata-driven pipelines.

Likely follow-up question:
How do you handle a failed batch in a 400-table metadata-driven pipeline without re-running the 390 tables that succeeded?

Design judgement:
Log per-table execution status (`Success`, `Failed`, `InProgress`) and high-watermarks in the control table after each table completes; on retry, the parent pipeline queries `WHERE status != 'Success'` so only the 10 failed tables re-run.

Source: https://learn.microsoft.com/en-us/azure/data-factory/solution-template-metadata-driven-copy
Verified: 2026-12-28

---

### Q2. A partner system starts dropping 100,000 tiny JSON files (5 KB each) per hour into ADLS Gen2/S3. Your event-triggered ingestion pipeline is timing out, hitting orchestrator concurrency limits, and creating a massive small-file problem in Bronze. How do you fix it?

Short answer (30 seconds):
Decouple file arrival from pipeline execution. Stop triggering one pipeline run per file. Instead, route storage events (`BlobCreated` / `S3 PutObject`) into a **queue** (Azure Queue Storage / SQS) or use **Databricks Auto Loader** (`cloudFiles` in file-notification mode) / **Spark Structured Streaming** with `availableNow` micro-batches to ingest thousands of files in a single Spark job and compact them into 128 MB–1 GB Parquet/Delta files.

Detailed answer:
1. **Stop Per-File Orchestration:** ADF/Step Functions have concurrency limits and per-run orchestration overhead. Triggering 100,000 runs/hour will throttle the control plane and cost a fortune.
2. **File Notification + Micro-Batching:**
   - **Option A (Spark/Databricks):** Use Auto Loader (`cloudFiles.useNotifications = true`), which automatically subscribes to Event Grid (Azure) or SNS/SQS (AWS) or Pub/Sub (GCP), tracks processed files in RocksDB state, and ingests them in scheduled `Trigger.AvailableNow` or continuous micro-batches.
   - **Option B (Serverless Compaction):** Use Event Grid -> Azure Queue -> a scheduled (every 5–15 min) Spark/Fabric notebook or Azure Function batch that dequeues 10,000 file paths, reads them in parallel, and writes compacted Delta/Iceberg files.
3. **Table Maintenance:** Enable **Auto-Compaction** / `OPTIMIZE` on the Bronze Delta/Iceberg table so downstream Silver readers don't suffer from small-file metadata overhead.

How AI can speed this up (and what a human must check):
- AI can generate the Terraform/Bicep for Event Grid -> Storage Queue -> Auto Loader notification setup and `OPTIMIZE` scheduling.
- A human must check queue visibility timeouts, dead-letter queue (DLQ) alerting, and whether JSON files have schema drift across the 100,000 files.

Trade-offs and when NOT to use it:
- Do not use continuous 24/7 Spark streaming if a 15-minute `Trigger.AvailableNow` batch meets the business SLA—continuous streaming keeps a cluster running 24/7 at much higher cost.

Azure / GCP / AWS equivalents (say where they are not equivalent):
- Azure: Event Grid + Azure Queue Storage + Databricks Auto Loader / Fabric Spark.
- GCP: GCS Pub/Sub Notifications + Dataflow / Dataproc Spark Structured Streaming.
- AWS: S3 Event Notifications + SQS + AWS Glue Streaming / EMR Spark / Databricks Auto Loader.

Likely follow-up question:
Why is Auto Loader's file-notification mode preferred over directory-listing mode at 100,000+ files per hour?

Design judgement:
Directory-listing mode (`ListBlobs` / `ListObjectsV2`) scales poorly and incurs high storage API transaction costs as the directory grows into millions of files; file-notification mode reads only newly arrived file events from the queue in O(new files) time.

Source: https://learn.microsoft.com/en-us/azure/databricks/ingestion/cloud-object-storage/auto-loader/file-notification-mode
Verified: 2026-12-28

---

### Q3. An upstream SaaS vendor silently renames `customer_id` to `client_id` and changes `order_total` from `DECIMAL` to `STRING` in their API payload, breaking your Monday morning Silver/Gold pipelines. How do you redesign ingestion to prevent silent breakage?

Short answer (30 seconds):
Implement **schema-on-read in Bronze** (with `_rescued_data`), **automated schema-contract validation** at the Bronze-to-Silver boundary, and a **quarantine/circuit-breaker pattern**. When a breaking change (rename/type change) is detected, the pipeline halts promotion to Silver/Gold, alerts the data engineering team, and preserves the raw payload in Bronze so data is never lost.

Detailed answer:
1. **Bronze Layer (Immutable Raw):** Store raw JSON/Parquet with permissive schema evolution or `_rescued_data` so ingestion never drops incoming data.
2. **Contract Validation Gate:** Before promoting Bronze -> Silver, run a lightweight schema/data-quality check (e.g., dbt tests, Great Expectations, Delta Live Tables `@dlt.expect_or_fail`, or Glue Schema Registry).
   - *Additive nullable column:* Auto-evolve Silver.
   - *Breaking change (missing required `customer_id`, type mismatch on `order_total`):* Trip the **circuit breaker**—stop the Silver/Gold update so dashboards aren't corrupted with `NULL`s, and send a Slack/Teams/PagerDuty alert with the exact schema diff.
3. **Recovery:** Once an engineer updates the Silver mapping (`COALESCE(customer_id, client_id)` and `CAST(order_total AS DECIMAL)`), replay from Bronze without re-calling the SaaS API.

How AI can speed this up (and what a human must check):
- AI can inspect the schema diff between yesterday's and today's Bronze payloads and draft the Silver `COALESCE`/cast transformation PR.
- A human must confirm with the business/vendor whether `client_id` is semantically identical to `customer_id` and whether `order_total` strings include currency symbols (e.g., `"$100.00"`).

Trade-offs and when NOT to use it:
- Do not set `expect_or_drop` on critical financial columns—silently dropping rows with bad types causes revenue discrepancies. Use `expect_or_fail` (circuit breaker) or quarantine to a dead-letter table.

Azure / GCP / AWS equivalents (say where they are not equivalent):
- Azure: Databricks DLT Expectations / Auto Loader `_rescued_data` + Purview/dbt.
- GCP: Dataplex Data Quality / Dataform assertions + BigQuery schema evolution.
- AWS: AWS Glue Data Quality + Glue Schema Registry + Iceberg.

Likely follow-up question:
How do you handle a breaking schema change if the business still demands partial/unbroken data in Gold while the fix is being deployed?

Design judgement:
Keep the previous day's Gold snapshot intact (via Delta/Iceberg time-travel or atomic `MERGE` only after validation passes) rather than publishing corrupted `NULL`s, and communicate the SLA delay via automated status alerts.

Source: https://learn.microsoft.com/en-us/azure/databricks/delta-live-tables/expectations
Verified: 2026-12-28
