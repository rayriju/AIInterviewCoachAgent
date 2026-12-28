# Part 3: Scenario-Based Design Questions (Topic 1: Ingestion & Orchestration)

---

### Q1: Ingesting 400 on-prem SQL Server tables into Azure Lakehouse with zero OLTP impact
**Q:** A retail company has 400 tables in an on-premises SQL Server 2019 database (15 TB total, 50 GB/day changes). They want near-real-time analytics in Microsoft Fabric / Azure Databricks without impacting store checkout performance. How do you design the ingestion?

**Short answer (what I say in the first 30 seconds):**  
Point ingestion at a **Read Replica** (Always On Availability Group), not the primary OLTP node. Use **Fabric Mirroring** or **Debezium/ADF CDC** via a **High-Availability Self-Hosted Integration Runtime (2+ SHIR nodes)** or ExpressRoute to stream changes into OneLake/ADLS Delta tables.

**Detailed answer:**  
1. **Source Isolation:** Route all analytical reads to an asynchronous Read Replica.
2. **Initial Load:** Bulk-copy the 15 TB historical snapshot in parallel batches during off-peak hours using SHIR -> ADLS Gen2 (Parquet).
3. **Incremental CDC:** Enable SQL Server CDC or Change Tracking; stream deltas every 1–5 minutes into Bronze Delta tables, then `MERGE` into Silver.
4. **Networking:** ExpressRoute + Private Endpoints so no data traverses the public internet.

**How AI can speed this up:**  
AI can generate the metadata-driven control table for all 400 tables from `INFORMATION_SCHEMA` and classify tables into Tier-1 (CDC) vs. Tier-3 (daily snapshot).

**Trade-offs and when NOT to use it:**  
Do not enable SQL Server CDC on all 400 tables if 300 of them are small static lookup tables—use daily full overwrites for small tables to minimize transaction log overhead.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** SHIR + ADF CDC / Fabric Mirroring + ADLS Gen2.
- **GCP:** Datastream (via Cloud VPN/Interconnect) + BigQuery/GCS.
- **AWS:** AWS DMS (via Direct Connect) + S3/Iceberg.

**Likely follow-up question:**  
What happens if the Read Replica lags behind during Black Friday?

**Source:**  
https://learn.microsoft.com/en-us/azure/data-factory/concepts-change-data-capture

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q2: Vendor drops 50,000 tiny JSON files per hour into ADLS Gen2
**Q:** An IoT/partner vendor drops 50,000 small (5 KB) nested JSON files per hour into ADLS Gen2, with occasional schema changes. Your current ADF Copy + Spark batch job is timing out on directory listing. How do you fix it?

**Short answer (what I say in the first 30 seconds):**  
Replace directory-listing batch reads with **Databricks Auto Loader (`cloudFiles`) in File Notification mode** (backed by Azure Event Grid + Queue Storage), enable `rescuedDataColumn` for schema drift, and compact into 128 MB–1 GB Delta files using `optimizeWrite` + `autoCompact`.

**Detailed answer:**  
Listing 50k files/hour scales poorly. File Notification mode subscribes to BlobCreated events via Event Grid, so Spark only reads new files. Using `Trigger.ProcessingTime("5 minutes")` batches those ~4,000 files into clean, compacted Delta files in Bronze, eliminating the small-files problem.

**How AI can speed this up:**  
AI can infer the initial Spark `StructType` schema from sample JSONs and generate the Auto Loader notebook with `rescuedDataColumn`.

**Trade-offs and when NOT to use it:**  
If you don't have permissions to provision Event Grid subscriptions, use Auto Loader Directory Listing mode with `cloudFiles.useIncrementalListing = "auto"` and lexical date-partitioned folders.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Event Grid + Databricks Auto Loader.
- **GCP:** GCS Pub/Sub Notifications + Dataflow.
- **AWS:** S3 Event Notifications + SQS + Auto Loader / Glue Streaming.

**Likely follow-up question:**  
How do you reprocess a specific day's JSON files if a downstream bug is discovered 2 weeks later?

**Source:**  
https://learn.microsoft.com/en-us/azure/databricks/ingestion/cloud-object-storage/auto-loader/

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q3: Orchestrating a multi-cloud pipeline (AWS S3 -> Azure Fabric)
**Q:** Your company's clickstream lands in AWS S3, while Finance and ERP data live in Azure. Leadership wants unified reporting in Power BI / Fabric without paying massive cross-cloud egress fees. What do you design?

**Short answer (what I say in the first 30 seconds):**  
Aggregate and filter the raw clickstream *inside AWS* (Glue/EMR/Athena) first to reduce volume by 90%+, then either expose the curated S3 Iceberg/Delta tables via **Fabric OneLake Shortcuts** (for low-volume reads) or incrementally sync only the curated Gold aggregates to Azure.

**Detailed answer:**  
Never copy raw clickstream across clouds.
- **In AWS:** Run Glue/EMR to deduplicate, sessionize, and aggregate raw logs into S3 Parquet/Delta.
- **Cross-Cloud:** Use OneLake Shortcuts to S3 for ad-hoc exploration, or schedule an incremental ADF/Fabric Copy of only the daily aggregated tables to OneLake for high-concurrency Power BI Direct Lake.

**How AI can speed this up:**  
AI can model the egress vs. storage cost trade-off and generate the IAM role/trust policy for OneLake Shortcuts to S3.

**Trade-offs and when NOT to use it:**  
Do not use OneLake Shortcuts to S3 for high-concurrency Power BI dashboards—every visual query will trigger cross-cloud S3 egress and add latency.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Microsoft Fabric OneLake Shortcuts (to S3).
- **GCP:** BigQuery Omni (queries S3 in-place).
- **AWS:** No native cross-cloud shortcut to ADLS/BigQuery.

**Likely follow-up question:**  
How do you authenticate Fabric to AWS S3 securely without long-lived AWS access keys?

**Source:**  
https://learn.microsoft.com/en-us/fabric/onelake/onelake-shortcuts

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q4: Handling a breaking upstream API schema change without failing production
**Q:** A third-party SaaS API silently renames `customer_id` to `cust_uuid` and changes `amount` from `decimal` to `string` ("$100.00"). How do you prevent your nightly pipeline from corrupting Gold tables?

**Short answer (what I say in the first 30 seconds):**  
Isolate layers: let **Bronze** absorb the raw JSON as-is (`rescuedDataColumn` / `PERMISSIVE`), enforce a **Data Contract / Circuit Breaker** at the Bronze-to-Silver boundary that quarantines non-conforming records, keeps yesterday's Gold intact, and alerts the team.

**Detailed answer:**  
1. **Bronze:** Always succeeds—raw payload is preserved.
2. **Silver Gate:** Validates schema expectations (`customer_id IS NOT NULL`, `amount` castable to decimal). When 100% of rows fail, the circuit breaker trips, halts Silver->Gold, and sends a PagerDuty/Teams alert.
3. **Recovery:** Update the Silver mapping (`COALESCE(customer_id, cust_uuid)`, strip `$` from `amount`) and replay from Bronze without re-calling the SaaS API.

**How AI can speed this up:**  
AI can diff yesterday's vs. today's Bronze schema, identify the exact column rename/type change, and propose the Silver SQL fix.

**Trade-offs and when NOT to use it:**  
Do not silently drop rows into quarantine without alerting—if `customer_id` is missing on all rows, you want an immediate failure/alert, not an empty Gold table.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Databricks DLT Expectations / Auto Loader `rescuedDataColumn`.
- **GCP:** Dataplex Auto Data Quality / Dataform assertions.
- **AWS:** AWS Glue Data Quality / Glue Schema Registry.

**Likely follow-up question:**  
How do you communicate and enforce Data Contracts with external vendors who don't use your Schema Registry?

**Source:**  
https://learn.microsoft.com/en-us/azure/databricks/delta-live-tables/expectations

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q5: Migrating 200 legacy SSIS packages to Azure
**Q:** You inherit 200 on-prem SSIS packages that run nightly. Leadership wants to decommission the on-prem SQL Server SSISDB within 6 months. Do you lift-and-shift to Azure-SSIS IR or rewrite?

**Short answer (what I say in the first 30 seconds):**  
Use a **two-phase hybrid approach**: lift-and-shift complex/low-priority packages to **Azure-SSIS IR** immediately to hit the 6-month server decommission deadline, while rewriting high-value/high-maintenance ELT packages into **Fabric/ADF Pipelines + Spark/dbt**.

**Detailed answer:**  
Rewriting 200 SSIS packages from scratch in 6 months is high-risk.
- **Phase 1 (Months 1–3):** Provision Azure-SSIS IR in ADF, migrate `.dtsx` packages using Azure Data Migration Assistant, and decommission on-prem hardware.
- **Phase 2 (Months 4–12):** Gradually retire Azure-SSIS IR by replacing packages with native ADF Copy + Databricks/Fabric Spark, starting with the slowest/most brittle packages.

**How AI can speed this up:**  
AI can parse `.dtsx` XML files to document source-to-target mappings and generate equivalent PySpark or T-SQL ELT scripts.

**Trade-offs and when NOT to use it:**  
Do not stay on Azure-SSIS IR long-term—it requires managing dedicated VM clusters and lacks modern lakehouse/Delta capabilities.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Azure-SSIS IR (unique to Azure) -> ADF / Fabric / Databricks.
- **GCP:** No SSIS IR; must rewrite to Dataflow/BigQuery/Cloud Composer.
- **AWS:** No SSIS IR; must rewrite to Glue/EMR/Step Functions.

**Likely follow-up question:**  
How do you validate that a rewritten Spark pipeline produces the exact same output as the legacy SSIS package?

**Source:**  
https://learn.microsoft.com/en-us/azure/data-factory/concepts-integration-runtime

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q6: Late-arriving financial transactions in a daily regulatory report
**Q:** A bank's daily regulatory report runs at 6:00 AM UTC for `T-1`, but mobile payment settlements can arrive up to 48 hours late. How do you ensure accuracy without rewriting the entire history every day?

**Short answer (what I say in the first 30 seconds):**  
Use a **3-day rolling lookback window** (`T-3` to `T-1`) in your Silver/Gold `MERGE` or partition-overwrite pipeline, and tag records with both `event_date` (business date) and `processed_date` (audit date) so regulators can see what changed.

**Detailed answer:**  
Never use `WHERE event_date = YESTERDAY` for ingestion. Instead:
1. Ingest continuously into Bronze.
2. In Silver/Gold, reprocess partitions for `[T-3, T-2, T-1]` using `MERGE INTO` on `transaction_id` (or `replaceWhere` on `event_date >= T-3`).
3. Maintain an immutable snapshot/version (Delta Time Travel) for the 6:00 AM regulatory submission.

**How AI can speed this up:**  
AI can analyze historical settlement lag to prove whether a 48-hour or 72-hour lookback window covers 99.99% of late arrivals.

**Trade-offs and when NOT to use it:**  
If regulators require *zero* restatement of previously filed daily numbers, append adjustment entries in `T` rather than mutating `T-2` partitions.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Delta Lake `MERGE` / `replaceWhere` + Time Travel.
- **GCP:** BigQuery Partitioned Tables + `MERGE`.
- **AWS:** Apache Iceberg `MERGE` + Time Travel.

**Likely follow-up question:**  
How do you handle a transaction that arrives 10 days late (outside the 3-day window)?

**Source:**  
https://learn.microsoft.com/en-us/azure/databricks/delta/merge

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q7: Preventing a single slow table from breaking 50 downstream SLAs
**Q:** You have a monolithic nightly ADF pipeline with 50 tables. One non-critical HR table hangs for 3 hours, causing the entire executive sales dashboard to miss its 7:00 AM SLA. How do you redesign the orchestration?

**Short answer (what I say in the first 30 seconds):**  
Decouple the monolith into **SLA-tiered domains** (Tier-1 Sales vs. Tier-3 HR), add **activity timeouts** and **circuit breakers**, and use **asset-based/event-driven triggers** so Sales Gold refreshes as soon as Sales Silver finishes.

**Detailed answer:**  
1. **Domain & SLA Separation:** Never put Tier-1 and Tier-3 tables in the same sequential dependency chain.
2. **Timeouts:** Set explicit `timeout` values (e.g., 30 mins) on Copy/Notebook activities so a hung query fails fast instead of blocking for 3 hours.
3. **Isolation:** Use separate `ForEach` / Airflow DAGs per domain.

**How AI can speed this up:**  
AI can parse your existing pipeline dependency graph to identify critical-path bottlenecks and suggest domain splits.

**Trade-offs and when NOT to use it:**  
Do not over-fragment into 500 tiny independent schedules if they share a single small database—you'll overwhelm the source DB with concurrent connections.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Fabric Pipelines / ADF (Timeout + Domain DAGs).
- **GCP:** Cloud Composer (Airflow Pools & Priority Weights).
- **AWS:** Step Functions / MWAA.

**Likely follow-up question:**  
How do you implement automated SLA alerting when a Tier-1 pipeline is still running at 6:30 AM?

**Source:**  
https://learn.microsoft.com/en-us/azure/data-factory/concepts-pipelines-activities

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q8: Ingesting sensitive PII + unstructured PDFs for an enterprise RAG assistant
**Q:** Legal and HR want an internal GenAI assistant over 500,000 PDFs in SharePoint/ADLS, but employees must only see answers from documents they have permission to read. How do you design the ingestion pipeline?

**Short answer (what I say in the first 30 seconds):**  
Build an event-driven unstructured ingestion pipeline that extracts text (Document Intelligence), chunks it, generates embeddings, and **syncs document-level ACLs (Entra ID group/user IDs)** into the vector index metadata so every RAG query filters by the user's identity.

**Detailed answer:**  
1. **Incremental Sync:** Track file hashes/ETags so only new/updated PDFs are re-chunked and re-embedded.
2. **ACL Preservation:** Extract SharePoint/ADLS ACLs during ingestion and store `allowed_groups` as a filterable array in Azure AI Search / Databricks Vector Search.
3. **Query-Time Filtering:** Pass the user's Entra ID token to filter vector search results *before* sending chunks to the LLM.

**How AI can speed this up:**  
Document Intelligence / Multimodal LLMs extract clean markdown from complex tables/headers in PDFs, dramatically improving RAG retrieval quality.

**Trade-offs and when NOT to use it:**  
Never skip ACL syncing and rely on "prompt instructions" to hide confidential HR docs—LLMs can be prompt-injected. Security must be enforced at the retrieval/index layer.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** ADLS/SharePoint + Document Intelligence + Azure AI Search (with ACL security filters).
- **GCP:** GCS + Document AI + Vertex AI Search (with ACLs).
- **AWS:** S3 + Textract + Amazon Kendra / OpenSearch (with document-level security).

**Likely follow-up question:**  
How do you handle near-real-time permission revocations when an employee leaves a department?

**Source:**  
https://learn.microsoft.com/en-us/azure/search/search-security-trimming-for-azure-search

**Reported interview company:**  
None found

**Verified:** 2026-12-28
