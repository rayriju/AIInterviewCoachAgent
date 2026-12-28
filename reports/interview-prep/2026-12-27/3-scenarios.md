# Scenario-Based Design Questions: Ingestion and Orchestration (8 Scenarios)

> **Date:** 2026-12-27 | **Topic:** 1. Ingestion and orchestration
> **Verification note (`Unconfirmed`):** External documentation links and limits are marked **Unconfirmed** pending direct browser verification. No public interview-report pages were opened directly, so `Reported interview company:` is `None found`.

---

### S1. Your nightly ADF watermark pipeline reports "Succeeded" every night for 3 weeks, yet Finance discovers $1.2M of orders are missing or wrong. What caused this and how do you fix it permanently?

**Short answer (what I say in the first 30 seconds):**
Green orchestrator status only means "no uncaught exception," **not** "data is accurate." The top three culprits are: (1) **in-flight transactions committed after the watermark read** (missing inserts/updates), (2) **hard deletes invisible to `WHERE updated_at > @watermark`**, and (3) **timezone/NULL `updated_at` bugs**. I fix it by moving critical financial tables to **log-based CDC** (or overlap watermark + soft/delete reconciliation), adding **row-count + financial-sum reconciliation** as a pipeline gate, and alerting on anomalies.

**Detailed answer:**
- **Immediate triage (first 2 hours):**
  1. Compare source vs target `COUNT(*)`, `SUM(order_amount)`, `MIN/MAX(updated_at)` grouped by day to pinpoint *exact* missing dates and whether rows are missing (inserts), stale (updates), or extra in target (hard deletes).
  2. Check for long-running OLTP transactions whose `updated_at` was stamped before commit.
  3. Check UTC vs IST/local clock drift on the watermark column and whether any app batch updated rows without touching `updated_at`.
  4. Verify pipeline logs for silent pagination caps, retry truncation, or ignored `_rescued_data`.
- **Permanent architectural fix:**
  - Switch Tier-1 finance tables to **log-based CDC** (captures inserts, updates, *and* hard deletes in commit order).
  - If CDC isn't allowed yet: add a **lookback overlap window** (e.g., 2 hours or 24 hours) + **idempotent `MERGE`** guarded by `source.updated_at >= target.updated_at`, **plus** a nightly PK-hash diff to catch hard deletes.
  - Add a **post-load reconciliation gate** (`ABS(src_sum - tgt_sum) <= tolerance` and row-count check) *before* refreshing Gold/Finance BI—fail loud instead of publishing wrong numbers!
  - Log **run stats** (bytes, rows read/written/merged/quarantined) and alert on sudden drops.

**How AI can speed this up:**
- *Speed up:* Auto-generate daily source-vs-target SQL reconciliation queries (count, sum, min/max, hash diff) and pinpoint exact drift patterns from diff logs.
- *Human check:* Finance must confirm acceptable rounding tolerance (e.g., $0.00 vs $0.01 rounding) and approve the restatement/adjustment process for already-closed accounting periods.
- *Risks:* Letting an AI script automatically overwrite closed historical finance partitions without CFO/audit sign-off breaks audit controls.

**Trade-offs and when NOT to use it:**
- Running full PK-hash reconciliation every hour on a 10B-row table hammers the source OLTP DB—reserve full diffs for **nightly/weekly off-peak windows** or read replicas, and use lightweight per-day counts/sums per run.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**
- **Azure:** ADF / Fabric Copy + SQL reconciliation gate; **Lakeflow Connect CDC / Fabric Mirroring**; **Lakewatch** observability.
- **GCP:** **Datastream** CDC + **Knowledge Catalog** data quality/contracts + BigQuery assertions.
- **AWS:** **AWS DMS** CDC + **Glue Data Quality** / CloudWatch anomaly checks.

**Likely follow-up question:**
If the source app uses `updated_at` generated on *app servers* whose clocks drift by 4 minutes, why does a 2-minute overlap window still lose rows—and what should you use instead?

**Source link:** Unconfirmed — `site:learn.microsoft.com/en-us/azure/data-factory/tutorial-incremental-copy-overview`
**Reported interview company:** None found

---

### S2. Migrate 180 on-prem Oracle RAC tables (largest: 12 TB) over a 500 Mbps ExpressRoute into Azure Databricks Unity Catalog with <5-minute freshness, zero daytime ERP slowdown, and no public internet access.

**Short answer (what I say in the first 30 seconds):**
First check bandwidth math: **12 TB at 500 Mbps (~62.5 MB/s theoretical, ~40–45 MB/s usable) takes ~75–85 hours nonstop**—so do **not** run a daytime full scan! I stage the initial snapshot off-peak/from a **read-only standby (or Data Pump/Data Box)**, record the exact **Oracle SCN (System Change Number)**, then switch **Lakeflow Connect Oracle integrated CDC (LogMiner, GA Dec 2026)** over **private networking** to catch up and stay under 5-minute freshness—throttling concurrency so the ERP stays untouched.

**Detailed answer:**
- **Step-by-step execution:**
  1. *Network & Security:* ExpressRoute private peering + Azure Private Endpoints for ADLS Gen2 / Databricks workspace; disable public network access; **no** raw credentials in code (Key Vault + least-privilege Oracle LogMiner account).
  2. *Tier tables:* Small 150 tables (<50 GB) first to validate pipeline/types; huge 12 TB table seeded **from standby replica / RMAN clone / Data Pump export** (or **Azure Data Box** if total estate is 50+ TB and link is shared with live business traffic!).
  3. *Zero-gap cutover:* Enable supplemental logging & confirm Oracle **archive log retention** covers **at least 2× the full-load window** (so logs don't expire during the 4-day seed!). Start CDC from the snapshot **SCN**.
  4. *Target landing:* Unity Catalog managed Delta tables with **idempotent apply**, schema-evolution alerting, and automated reconciliation of row counts + sample hashes against Oracle standby.
  5. *Observability:* Lakewatch alerts to Teams (warning: lag > 5 min) and PagerDuty (critical: lag > 30 min or archive-log space > 75%!).

**How AI can speed this up:**
- *Speed up:* Convert Oracle data types (`NUMBER(38,10)`, `DATE` which includes time in Oracle!) to exact Delta/Spark types, generate pre-flight DBA SQL checks, and calculate transfer-time vs ExpressRoute saturation curves.
- *Human check:* Oracle DBAs must sign off on **LogMiner CPU/redo overhead**, RAC node affinity, Oracle licensing rules (LogMiner vs GoldenGate), LOB column limitations, and standby lag.
- *Risks:* Archive logs getting purged mid-seed forces starting the 80-hour snapshot over from scratch; Oracle `DATE` accidentally mapped to Spark `DATE` **truncates hours/minutes/seconds**!

**Trade-offs and when NOT to use it:**
- If redo volume is extreme or DBAs forbid LogMiner on RAC, swap the capture tool for **Oracle GoldenGate** or **Qlik Replicate** streaming into Kafka/Event Hubs → Databricks—higher license cost, lower Oracle coupling.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**
- **Azure:** ExpressRoute + Private Link + **Azure Databricks Lakeflow Connect Oracle CDC** (GA Dec 2026); **Azure Data Box** for offline seed.
- **GCP:** Cloud Interconnect + **Datastream** (Oracle LogMiner/Binary Reader) + **Transfer Appliance**.
- **AWS:** Direct Connect + **AWS DMS** (Oracle LogMiner/Binary Reader) + **Snow Family** (note DMS writes files to S3; you need Glue/Flink/Iceberg apply job separately).

**Likely follow-up question:**
You mentioned Oracle `DATE` includes time while Spark `DATE` drops it—what other two Oracle-to-Delta data-type traps burn teams in production migrations?

**Source link:** Unconfirmed (redirect) — https://vertexaisearch.cloud.google.com/grounding-api-redirect/AUZIYQGEzqSoUQ45Hq-WywpxhdxHk_vs1Zh4nucl1wXi8399NomxeyhDmOUDLnQaA-k8ozfrI_VPPan4FPZYwauu_TVrfug1Sz3wHUg-nRIeIwGW5J2QWlxiBhN8LQeA-w8lTc6ihdOFyUiMMXMV2PmP3N4XRZhQkZYQVJtsOyg7
**Reported interview company:** None found

---

### S3. You ingest support/ticket data from 250 B2B SaaS customers via webhooks + REST polling. Tokens rotate weekly, APIs throttle aggressively (`HTTP 429`), and one giant tenant generates 60% of all events. How do you architect it?

**Short answer (what I say in the first 30 seconds):**
Decouple **push webhooks**, **pull polling**, and **tenant fairness**. Authenticate webhooks at **API Management / API Gateway (native JWT/HMAC)** and drop straight onto a **partitioned queue/event bus** so bursts never fail callers. Run polling workers from a **metadata-driven queue** with **per-tenant token buckets** (respecting `Retry-After` + jitter), **isolated Gold/Standard worker pools** (so the giant tenant cannot starve the other 249), **vaulted OAuth refresh**, and a **daily pull reconciliation** for dropped webhooks.

**Detailed answer:**
- **Webhook path:** Edge Gateway validates signature/JWT → attaches metadata attributes (`tenant_id`, `event_type`, `schema_version`, `received_at`) → enqueues immediately and returns `202 Accepted` in <100 ms (never process heavy JSON inline!).
- **Polling path:** One control table holding `tenant_id`, `tier`, `cursor_token`, `secret_ref`, `rate_limit_rpm`, `next_run_at`. Workers use **per-tenant leases/semaphores** so two workers never poll the same tenant concurrently and trigger `429` storms.
- **Noisy neighbor protection:** Separate **Enterprise/High-volume queue** from **Standard queue** (weighted fair scheduling); partition downstream storage/dedup safely by `tenant_id` (siloed containers + CMEK if a bank demands BYOK, pooled + RLS for SMBs).
- **Token rotation handling:** Refresh OAuth tokens proactively before expiry via a centralized token broker; on unexpected `401`, attempt **1 refresh** under a distributed lock, then quarantine that tenant's polling job *without* blocking the other 249 tenants!

**How AI can speed this up:**
- *Speed up:* Generate OpenAPI-based extractor code, rate-limiter backoff simulators, and automated tenant-leak integration tests.
- *Human check:* Security review webhook signature checks, **no tenant ID trusted purely from JSON body without matching token claim!**, and per-tenant SLA guarantees.
- *Risks:* A single global retry queue lets the 60% noisy tenant consume all worker threads while 249 customers miss SLAs; trusting body `tenant_id` lets Tenant A inject fake events into Tenant B's lakehouse partition!

**Trade-offs and when NOT to use it:**
- Don't spin up 250 dedicated Azure Data Factories or 250 Airflow deployments—too costly to operate and patch. Only silo compute/storage for contractual enterprise/regulated tenants.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**
- **Azure:** **APIM** (`validate-jwt`) → **Event Hubs / Service Bus** (sessions by `tenant_id`) → **Container Apps / Functions** → **ADLS Gen2 / OneLake**.
- **GCP:** **API Gateway / Cloud Run** → **Pub/Sub** (ordering keys + attributes) → **Cloud Run Jobs / Dataflow** → **GCS / BigQuery**.
- **AWS:** **API Gateway REST APIs (native JWT, Dec 2026)** → **SQS** (up to **100 attributes**, Dec 2026; FIFO group IDs or fair-queue patterns) → **ECS/Lambda** → **S3 / Iceberg**.

**Likely follow-up question:**
If a customer webhook payload says `"tenant_id": "acme"`, how do you verify it really belongs to Acme before landing it in the lake?

**Source link:** Unconfirmed — `site:learn.microsoft.com/en-us/azure/architecture/guide/multitenant/approaches/messaging`
**Reported interview company:** None found

---

### S4. IoT sensors drop 150,000 tiny JSON files (2 KB each) per hour into ADLS Gen2 / S3. Listing scans time out, storage API bills exploded, BI crawls, and ~1% of JSON files are malformed. Fix it end-to-end.

**Short answer (what I say in the first 30 seconds):**
First, fix the **root cause upstream** if possible—stop writing 2 KB files and **buffer events through Event Hubs / Kinesis / Firehose / `PutRows`** into 64–256 MB Parquet/Avro batches! If you *cannot* change the edge devices, immediately switch from `LIST` scanning to **event-notification ingestion (Databricks Auto Loader notification mode)**, route the 1% malformed payloads to a **`_rescued_data`/quarantine table** (halting if error rate spikes >5%), and **compact Bronze→Silver into 128–512 MB Delta/Iceberg files**.

**Detailed answer:**
- **Math check:** 150,000 files/hr = **3.6 million files/day = ~1.3 billion tiny files/year**, even though total volume is only ~7.2 GB/day! Storage capacity costs almost nothing; **API requests (`LIST`/`PUT`/`GET`), metadata overhead, and driver scheduling** explode cost and kill query latency!
- **Two-track fix:**
  - *Short term (no device firmware change):* Enable **ADLS BlobCreated Event Grid → Storage Queue → Databricks Auto Loader** (`cloudFiles.useNotifications = true`, `trigger(availableNow=True)` every 5–15 min for low cost, or continuous streaming if seconds needed). Parse with `PERMISSIVE` + `_rescued_data` → invalid rows routed to quarantine table with raw path + reason. Run Delta `OPTIMIZE` + `ZORDER` / **Liquid Clustering** on Silver (`device_id`, `event_date`) to hit ~128–512 MB Parquet files.
  - *Long term (fix producer):* Put **IoT Hub / Event Hubs Capture** (or **AWS Data Firehose / S3 Tables `PutRows`**) in front of sensors so devices never write tiny object-store blobs directly—cuts `PUT` API cost dramatically!
- **Lifecycle rule:** Archive raw tiny JSONs to Cool/Cold/Glacier after compaction + verification (e.g., 30 days) or delete once immutable compacted Bronze Parquet is verified!

**How AI can speed this up:**
- *Speed up:* Analyze file-size histograms + API-call billing lines to quantify exact savings from batching/compaction, and cluster the 1% malformed JSON payloads to spot broken firmware versions instantly.
- *Human check:* Confirm firmware safety, **Event Grid / SQS retry + DLQ retention**, and verify raw-file deletion lifecycle doesn't break compliance audit retention!
- *Risks:* Blindly running `OPTIMIZE` every 5 minutes causes unnecessary rewrite compute burn—schedule compaction thoughtfully (e.g., hourly/daily on hot partition, or enable **Predictive Optimization**).

**Trade-offs and when NOT to use it:**
- Do **not** trigger one ADF Pipeline run *per file* via Event Grid (150k pipeline runs/hour hits concurrency limits and destroys your budget!). Always aggregate file notifications through a **queue + micro-batch**.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**
- **Azure:** **IoT Hub / Event Hubs Capture** (batches to Avro/Parquet automatically) OR **Event Grid → Queue → Databricks Auto Loader** → Delta + Predictive Optimization.
- **GCP:** **Pub/Sub → Dataflow / BigQuery Storage Write API** (or GCS Pub/Sub notifications → Auto Loader/Dataflow).
- **AWS:** **IoT Core → Kinesis / Amazon Data Firehose** (buffered Parquet directly to S3) OR **S3 Tables `PutRows`** (batches rows to ~512 MB Parquet; **watch out:** 1 bad row rejects whole `PutRows` request, so validate/quarantine 1% malformed JSON *before* calling `PutRows`!).

**Likely follow-up question:**
You move 150,000 files/hour into Event Hubs Capture instead of direct blob writes. Why is a 1% malformed-payload rate actually *easier* to isolate after Bronze Parquet capture than in `PutRows`?

**Source link:** Unconfirmed — `site:learn.microsoft.com/en-us/azure/databricks/ingestion/cloud-object-storage/auto-loader/`
**Reported interview company:** None found


---

### S5. Your company moved 80 ADF pipelines and executive Power BI dashboards into a single F64 Microsoft Fabric capacity. An analyst runs an 18-month historical backfill at 9 AM, triggering capacity throttling that stalls CEO reports. Redesign isolation and orchestration.

**Short answer (what I say in the first 30 seconds):**
**Microsoft Fabric pools Pipelines, Copy jobs, Spark, Warehouses, and Power BI into one shared Capacity Unit (CU) budget**—unlike standalone ADF PaaS. To stop backfills from killing live BI, **split capacities by workload/SLA** (separate Interactive BI / Prod capacity vs Heavy ETL & Backfill capacity, with OneLake Shortcuts for zero-copy sharing), shift heavy ingestion/backfills off-peak using **time-gated orchestration + slice caps**, and monitor via **Fabric Capacity Metrics App** with alert thresholds on smoothing/throttling.

**Detailed answer:**
- **Root cause:** Fabric allows bursting and **smooths** background CU consumption over time (interactive vs background operations). A giant 18-month Spark/pipeline backfill exhausts the 24-hour smoothing window, pushing the capacity into **interactive delay → interactive rejection → background rejection**—freezing dashboards even *after* the backfill finishes!
- **Architectural fix:**
  1. *Capacity isolation:* Dedicated **Prod BI / Serving capacity** (read-only Gold/Semantic models) separated from **Ingestion / ETL / Backfill capacity** (and a separate **Dev/Sandbox** capacity—paused outside working hours!). Share Delta tables via **OneLake Shortcuts** with zero data duplication.
  2. *Keep ADF where appropriate:* If heavy COPY/SSIS/private-network pipelines already run cleanly in standalone **ADF** with isolated PaaS billing, keep them in ADF writing Delta/Parquet to OneLake rather than forcing everything onto a single tight F64!
  3. *Backfill guardrails:* Orchestrate backfills via **monthly/weekly sliced parameters**, restricted to off-peak windows (`10 PM–5 AM`) with `max_concurrency = 1`, pausing/cancelling automatically if Capacity Metrics CU% crosses 80%.
  4. *Check ADF→Fabric gaps:* Remember Fabric lacks native **SSIS** and full **ADF tumbling-window backfill triggers**—verify those before decommissioning ADF!

**How AI can speed this up:**
- *Speed up:* Export Fabric Capacity Metrics logs to detect top CU-consuming pipelines/notebooks/DAX queries, spot peak-hour overlap, and forecast SKU sizing vs split-capacity costs.
- *Human check:* FinOps + Platform owners must check total license cost (e.g., two smaller capacities vs one larger F-SKU—note **Power BI Pro/Free viewer rules** historically tied to F64+; **verify current Microsoft Fabric licensing thresholds before promising cost savings!** `Unconfirmed`).
- *Risks:* Splitting an F64 into two F32s could accidentally break Power BI free-viewer entitlements if licensing requires F64+! Always verify current licensing terms first.

**Trade-offs and when NOT to use it:**
- Do **not** split into 10 tiny capacities (wastes unused headroom per team and multiplies admin work). Usually **2–3 tiers** (Serving/BI, Heavy ETL/Backfill, Dev/Test) hit the sweet spot.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**
- **Azure:** **Fabric Multi-Capacity** + OneLake Shortcuts (or standalone **ADF** + Fabric); **Databricks Serverless/Job Clusters** (naturally isolated per workload!).
- **GCP:** **BigQuery separate Reservations** (BI reservation vs batch ETL/backfill reservation—no forced shared CU pool!).
- **AWS:** **Redshift separate serverless workgroups / WLM queues** or separate **Glue/EMR** jobs against shared Iceberg/S3.

**Likely follow-up question:**
Why might splitting one F64 capacity into two F32 capacities *unexpectedly raise* your Power BI licensing bill—and how can you avoid that trap?

**Source link:** Unconfirmed — `site:learn.microsoft.com/en-us/fabric/enterprise/throttling`
**Reported interview company:** None found

---

### S6. Classic "split-brain" enterprise: Data team runs ADF at 02:00, Analytics runs dbt Cloud at 03:00, ML runs Databricks Jobs at 04:00, Finance runs Power BI refresh at 05:00. Twice a week a slow source shifts finish times and the CEO sees stale mixed-day numbers. Fix it cleanly.

**Short answer (what I say in the first 30 seconds):**
**Replace guessed clock offsets with event/asset-driven handoffs under one top-level control plane.** Either (a) keep **ADF/Fabric Pipeline** or **Apache Airflow 3 (asset-oriented)** as the *single* coordinator that triggers Bronze ingest → waits for success + reconciliation gate → calls dbt run/test → triggers ML features → refreshes Power BI semantic model via REST API—**never** advancing if yesterday's freshness or quality gate fails, and emitting **SLA-miss alerts** at 04:30 if upstream runs late.

**Detailed answer:**
- **What's broken today:** There is zero completion handshake between 4 tools, no end-to-end lineage, and "mixed-day" state (e.g., `orders` updated to Today while `customers` or `FX rates` stayed at Yesterday!).
- **Target architecture:**
  1. *Single outer control plane:* Choose **one** (e.g., **Airflow 3** with `@asset` / `&` AND operators for engineering teams, or **ADF/Fabric Pipelines** for Microsoft-centric teams). Child engines keep owning their *internal* logic (dbt owns SQL DAG, Databricks owns Spark DAG).
  2. *Publish readiness signal (`_ready` asset/event):* Only after ingest + **DQ/reconciliation check passes** does the platform trigger downstream consumers. Use **AND semantics** (`orders_ready & fx_rates_ready & customers_ready`) so Power BI never refreshes half-baked mixed-day numbers!
  3. *Observability & SLAs:* Track **critical-path duration** (p50/p95/p99) and fire a Teams warning at 04:15 (risk of missing 06:00 SLA) and PagerDuty if breached.
  4. *Metadata/UI:* Emit **OpenLineage** events to Purview / Knowledge Catalog / Unity Catalog so anyone sees the exact root cause in 30 seconds.

**How AI can speed this up:**
- *Speed up:* Parse existing ADF JSON, dbt `manifest.json`, Databricks Job specs, and Power BI refresh schedules to draw the true hidden dependency graph and flag every fragile clock dependency.
- *Human check:* Domain leads must agree on **control-plane ownership**, service-principal permissions across tools, and **graceful degradation** (e.g., if non-critical marketing table is late, should Finance still refresh with yesterday's marketing flag or wait?).
- *Risks:* Combining all 4 teams into one giant monolithic repo/DAG slows deploys—keep **domain-owned child jobs**, linked strictly by **versioned asset signals**!

**Trade-offs and when NOT to use it:**
- Do **not** force ML teams with streaming or ad-hoc GPU training runs inside the nightly BI batch window—trigger only *production scheduled feature refresh & batch scoring* off the data-ready asset.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**
- **Azure:** **ADF/Fabric Pipelines** (calling Databricks Job / dbt API / Power BI Enhanced Refresh API) OR **Databricks Lakeflow Jobs** OR **Airflow 3** (running on Astronomer/AKS/self-managed).
- **GCP:** **Cloud Composer (Airflow 3)** + BigQuery Unified Pipelines & connections hub + Dataform.
- **AWS:** **Amazon MWAA (Airflow 3)** or **Step Functions** orchestrating DMS/Glue/dbt/SageMaker/QuickSight.

**Likely follow-up question:**
Power BI only allows a limited number of scheduled refreshes per day on some tiers, and you want refreshes triggered immediately after ETL finishes. What API do you call—and how do you guard against triggering refreshes mid-update?

**Source link:** Unconfirmed — `site:learn.microsoft.com/en-us/power-bi/connect-data/asynchronous-refresh`
**Reported interview company:** None found

---

### S7. A retailer stores 40 TB of historical Parquet orders in AWS S3 and points Azure Fabric OneLake Shortcuts + Databricks + Power BI DirectQuery straight across clouds. Monthly egress bills spike to $35k and dashboards take 25 seconds. Fix it without losing multi-cloud flexibility.

**Short answer (what I say in the first 30 seconds):**
**Zero-copy shortcuts are great for occasional exploration—not hot, repeated cross-cloud BI queries!** Every Power BI DirectQuery click re-scans remote S3 files, paying **AWS internet egress fees** (~$0.09/GB band varies by tier/region — verify current AWS pricing! `Unconfirmed`) over and over. Fix it with a **hybrid materialize-once architecture**: keep raw 40 TB archive in S3, run an **incremental daily/hourly compressed copy (or compute-to-data)** to bring *only hot active partitions / aggregated Gold tables* (e.g., 1–2 TB!) into Azure OneLake/Delta, and switch Power BI to **Direct Lake / Import** against local Azure Gold.

**Detailed answer:**
- **Cost & math intuition (illustrative example — check exact live pricing before quoting!):** Re-scanning just 20 TB/day of Parquet across clouds = 600 TB/month of egress! Copying only 50 GB/day of new partitions (1.5 TB/month) **once** reduces egress by **~99%** while cutting BI latency from 25 s → <2 s!
- **Three-part fix:**
  1. *Stop DirectQuery over S3 immediately:* Switch Power BI semantic models to **scheduled Import / Direct Lake** over local Azure Delta Gold tables.
  2. *Tier data by temperature:* Keep 40 TB cold 5-year raw archive in S3 (accessible via Shortcuts strictly for rare ad-hoc analyst audits!). **Incrementally ingest** only recent/needed partitions (or push pre-aggregated daily facts computed **inside AWS** using EMR/Athena/Glue/BigQuery Omni before transferring tiny Gold summaries to Azure!).
  3. *Optimize network path:* Evaluate **private interconnect** (Azure ExpressRoute + AWS Direct Connect via Megaport/Equinix cloud router) for lower egress rates and higher security if sustained multi-TB cross-cloud movement stays permanent.
  4. *Add FinOps guardrails:* Tag Shortcuts/clusters, alert on daily egress anomaly (>X TB/day), enforce partition pruning!

**How AI can speed this up:**
- *Speed up:* Parse query-audit logs (Spark/Power BI/S3 `GET` logs) to identify the exact 10 tables and un-pruned dashboards driving 90% of egress bytes, and build a break-even calculator (copy once + storage vs remote scan).
- *Human check:* Confirm data residency/governance (are you legally permitted to copy EU/US customer slices into Azure?), verify cross-cloud **incremental watermark/delete sync**, and review AWS/Azure egress contract discounts.
- *Risks:* Moving to a copied Gold layer introduces a **second copy to reconcile**—add automated row-count/checksum parity checks so Azure Gold never drifts silently from S3 source of truth!

**Trade-offs and when NOT to use it:**
- Do **not** physically copy all 40 TB if analysts only touch 5% of historical cold rows once a quarter—keep cold history behind Shortcuts/federation and copy **only hot Gold + recent window**!

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**
- **Azure:** **OneLake Shortcuts** (zero-copy pointer) vs **ADF / Fabric Copy / AzCopy** (incremental materialize); **Direct Lake** in Fabric.
- **GCP:** **BigQuery Omni** (unique advantage: *moves BigQuery SQL compute into AWS/Azure* to aggregate **before** transferring tiny results out!).
- **AWS:** **S3** + **Athena/Glue/EMR** (pre-aggregate locally before cross-cloud export) + **Direct Connect** private interconnect.

**Likely follow-up question:**
Why is "push compute to AWS first, then copy aggregated Gold summaries to Azure" often better than copying raw Bronze across clouds—even when raw Bronze is compressed Parquet?

**Source link:** Unconfirmed — `site:learn.microsoft.com/en-us/fabric/onelake/onelake-shortcuts`
**Reported interview company:** None found

---

### S8. An 11-hour regional storage outage hits East US (similar to the Dec 13–14, 2026 Azure Storage incident YG6T-SK8). Your team fails over ingestion to West US—but restarting CDC pipelines produces duplicate invoices and drops 2 hours of events. Redesign DR and recovery safety.

**Short answer (what I say in the first 30 seconds):**
Failover failed because **compute failed over faster than consistent state**. To survive a multi-hour regional storage outage with zero silent loss or duplicate invoices: (1) make every write/merge **strictly idempotent** (unique business keys + `updated_at`/LSN guards), (2) **replicate control/watermark tables, deletion ledgers, and Delta/Iceberg snapshots** asynchronously to Secondary with explicit **RPO lag tracking**, (3) **never run Primary and Secondary orchestrators active simultaneously** (distributed lease/active-flag lock!), and (4) **overlap rewind CDC offsets deliberately** on failover (safe because writes are idempotent!) instead of guessing the exact cutoff timestamp.

**Detailed answer:**
- **Why both duplicates *and* gaps happened:**
  - *Duplicates:* Secondary restarted from an older replicated watermark/checkpoint without idempotent `MERGE` / unique-key dedup (append-only target doubled invoices!).
  - *2-hour gap:* Some producers/Event Hubs pushed to East US where storage writes failed or weren't replicated (**Event Hubs Geo-DR replicates metadata/namespace alias ONLY—NOT event payloads!**), so West US had no replayable copy of those 2 hours!
- **Resilient redesign:**
  1. *Producer-side resilience:* Use **zone-redundant** + **client-side durable outbox / regional failover queue** (or Kafka MirrorMaker 2 active-passive replication for Tier-1 streams—not just namespace alias!).
  2. *CDC rewind rule:* Record `last_committed_lsn_or_scn` inside the **same transactional commit** as the target write (or rewind **conservatively by 2× RPO**, e.g., 4 hours back, letting idempotent `MERGE` discard duplicates safely while guaranteeing **zero missed events**!).
  3. *Fix Spark checkpoint coupling:* Document scripted re-seeding of checkpoints because `abfss://primary...` paths stored inside checkpoints don't auto-rewrite to secondary storage!
  4. *Control-plane fencing:* Single global feature flag / lock prevents East US pipelines from waking up mid-recovery and double-writing (*split-brain*!).
  5. *Quota & Key Vault readiness:* Pre-allocate **Key Vault replication/secrets, SHIR standby VMs, DNS, and Databricks/Fabric capacity quota** in West US, verified by semi-annual **Game Day** drills.

**How AI can speed this up:**
- *Speed up:* Audit IaC/ARM/Terraform to uncover hidden single-region dependencies (hardcoded East US endpoints, un-replicated Key Vaults, Event Hubs Geo-DR misconceptions), generate step-by-step failover runbooks, and run post-failover diff checks comparing invoice totals against OLTP source.
- *Human check:* Architects and Business Owners must **accept real RPO/RTO trade-offs** (true zero-loss multi-region costs multiples more!), approve legal **data-residency boundaries** for failover regions, and lead live Game Day drills.
- *Risks:* Assuming "GRS + Geo-DR enabled" guarantees zero data loss without testing **actual failback**—restarting Primary later without syncing back Secondary writes corrupts everything!

**Trade-offs and when NOT to use it:**
- Do **not** build active-active dual-region streaming replication for non-critical Tier-3 marketing tables—use a simple replay-from-source pilot-light rebuild (cheaper, simpler). Reserve active-passive replicated Kafka/outbox + strict rewind drills for **Tier-1 revenue/billing/fraud** pipelines!

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**
- **Azure:** **ADLS Gen2 GRS/RA-GRS** + Delta **Deep Clone**; **Event Hubs Geo-DR** (metadata-only—pair with dual-write/MM2 for messages!); **Azure Site Recovery** for SHIR VMs.
- **GCP:** **Multi-region GCS / BigQuery cross-region dataset replication**; **Pub/Sub** regional persistence (global namespace, regional storage—verify multi-region failover config!).
- **AWS:** **S3 CRR** + **Kafka MM2 / dual-region Kinesis producer** + **Route 53 ARC (Application Recovery Controller)** routing controls to prevent split-brain.

**Likely follow-up question:**
After East US recovers 11 hours later, walk me through **failback**—how do you move production back to East US without overwriting the 11 hours of invoices processed in West US?

**Source link:** Unconfirmed — `site:learn.microsoft.com/en-us/azure/event-hubs/event-hubs-geo-dr` & news summary of Incident YG6T-SK8 (verify official Microsoft Azure Status History PIR before citing exact outage duration/root cause!)
**Reported interview company:** None found
