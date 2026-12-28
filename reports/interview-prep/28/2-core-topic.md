# Part 2: Core Topic 1 — Ingestion and Orchestration (32 Questions)

> **AI & Human-in-the-Loop Summary for Topic 1:**  
> AI speeds up ingestion and orchestration by generating boilerplate pipeline JSON/Terraform, writing PySpark Auto Loader or Airflow DAGs, mapping source-to-target schemas, and triaging failure logs. **Humans must still check** idempotency keys, watermark/CDC boundary conditions, network/firewall rules (SHIR/Private Endpoints), and cost/concurrency limits. **Key risks** include AI-generated pipelines that silently drop late-arriving data, overwrite partitions non-idempotently, or expose credentials in pipeline parameters.

---

### Q1 (Basic): What is the difference between ETL and ELT, and when do you use each?
**Short answer (what I say in the first 30 seconds):**  
ETL transforms data in-flight before loading it into the target, while ELT loads raw data into the lakehouse/warehouse first and transforms it using the target's compute. In modern cloud architectures, ELT is the default because cloud storage is cheap and distributed engines (Fabric, Databricks, BigQuery, Snowflake) scale compute on demand.

**Detailed answer:**  
- **ETL (Extract, Transform, Load):** Useful when you must mask/drop PII before it ever lands in the cloud, or when target storage/compute is expensive or constrained (e.g., legacy on-prem appliances).
- **ELT (Extract, Load, Transform):** Land raw data in Bronze (ADLS Gen2 / OneLake / GCS / S3) as-is, then transform to Silver/Gold using Spark, dbt, or SQL. This preserves raw history for reprocessing if business logic changes.

**How AI can speed this up:**  
AI can convert legacy ETL transformation logic (e.g., Informatica/SSIS) into modern ELT SQL or dbt models.

**Trade-offs and when NOT to use it:**  
Do not use pure ELT if regulatory compliance (e.g., PCI-DSS, HIPAA) forbids landing unmasked sensitive fields in the data lake—mask or tokenize during ingestion (EtLT).

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** ADF / Fabric Copy Activity (EL) + Databricks / Fabric Spark / T-SQL (T).
- **GCP:** Cloud Storage / BigQuery Data Transfer (EL) + BigQuery / Dataform / Dataflow (T).
- **AWS:** AWS Glue / DMS (EL) + Redshift / EMR / dbt (T).

**Likely follow-up question:**  
What is EtLT, and where do you place lightweight transformations?

**Source:**  
https://learn.microsoft.com/en-us/azure/architecture/data-guide/relational-data/etl

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q2 (Basic): What is Change Data Capture (CDC), and what are the main ways to implement it?
**Short answer (what I say in the first 30 seconds):**  
CDC captures only inserts, updates, and deletes from a source database instead of doing full table reloads. The three main patterns are log-based CDC (reading transaction logs—lowest impact), timestamp/version-column polling, and trigger-based CDC.

**Detailed answer:**  
1. **Log-based CDC (e.g., Debezium, Azure SQL CDC, DMS, Datastream):** Reads the database's WAL/transaction log asynchronously. Near-zero impact on OLTP performance and captures hard deletes.
2. **Query/Watermark-based:** Polls `WHERE updated_at > last_watermark`. Simple, but misses hard deletes unless soft-delete flags exist, and adds read load to OLTP.
3. **Trigger-based:** Writes changes to an audit table via DB triggers. High OLTP overhead; avoid at scale.

**How AI can speed this up:**  
AI can generate Debezium/DMS connector configs and Spark `MERGE INTO` statements to apply CDC events to Delta/Iceberg tables.

**Trade-offs and when NOT to use it:**  
Do not use CDC for small lookup tables (<100k rows) that change rarely—a full daily overwrite is simpler and cheaper to maintain.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Fabric Mirroring, ADF CDC, Azure SQL CDC, Debezium on Event Hubs.
- **GCP:** Datastream (serverless log-based CDC).
- **AWS:** AWS DMS (Database Migration Service).

**Likely follow-up question:**  
How do you handle out-of-order CDC events (e.g., an update arriving before an insert) in your Silver layer?

**Source:**  
https://learn.microsoft.com/en-us/azure/data-factory/concepts-change-data-capture

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q3 (Basic): What is the difference between Control Flow and Data Flow in Azure Data Factory / Fabric Pipelines?
**Short answer (what I say in the first 30 seconds):**  
Control Flow orchestrates *what* runs and *when* (loops, conditions, executing notebooks or Copy activities), whereas Data Flow (Mapping Data Flows) is a visual, Spark-backed engine for row-level data transformations.

**Detailed answer:**  
Control Flow handles orchestration: `ForEach`, `If Condition`, `Lookup`, `Wait`, and `Web` activities. Data Flow spins up a managed Spark cluster to perform joins, aggregations, and schema drift handling without writing code.

**How AI can speed this up:**  
AI can generate ADF pipeline JSON for complex Control Flow loops and parameter expressions.

**Trade-offs and when NOT to use it:**  
Avoid Mapping Data Flows if your team already writes PySpark/SQL in Databricks or Fabric Notebooks—Data Flows have cluster startup overhead and are harder to unit-test in CI/CD.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** ADF / Fabric Pipelines (Control Flow) + Mapping Data Flows (Data Flow).
- **GCP:** Cloud Composer / Workflows (Control Flow) + Cloud Data Fusion / Dataflow (Data Flow).
- **AWS:** AWS Step Functions / Glue Workflows (Control Flow) + AWS Glue Studio (Data Flow).

**Likely follow-up question:**  
How do you pass dynamic outputs from a `Lookup` activity into a `ForEach` loop?

**Source:**  
https://learn.microsoft.com/en-us/azure/data-factory/concepts-pipelines-activities

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q4 (Basic): What are Integration Runtimes (IR) in Azure Data Factory, and when do you use each type?
**Short answer (what I say in the first 30 seconds):**  
Integration Runtime is the compute infrastructure ADF uses to move and transform data. There are three types: Azure IR (public cloud-to-cloud), Self-Hosted IR (on-prem or private VNet), and Azure-SSIS IR (lift-and-shift SSIS packages).

**Detailed answer:**  
- **Azure IR:** Fully managed, serverless. Use for cloud sources/sinks (ADLS, Azure SQL, Snowflake). Can be configured with a **Managed Virtual Network** to use Managed Private Endpoints.
- **Self-Hosted IR (SHIR):** Installed on Windows VMs inside your on-prem network or private VNet. Initiates outbound HTTPS/TLS connections to ADF—no inbound firewall ports needed.
- **Azure-SSIS IR:** Dedicated VM cluster for running legacy `.dtsx` SSIS packages.

**How AI can speed this up:**  
AI can size SHIR VM specs based on concurrent copy activities and generate PowerShell scripts to automate SHIR node registration.

**Trade-offs and when NOT to use it:**  
Do not use Azure-SSIS IR for new greenfield pipelines; it is a migration bridge. Also, do not run a single SHIR node in production—always deploy at least 2 nodes in High Availability mode.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Azure IR / SHIR / Azure-SSIS IR.
- **GCP:** Serverless Dataflow/Datastream + Cloud VPN/Interconnect (no direct "SHIR" agent; uses network peering/VPN).
- **AWS:** AWS Glue Connections + Direct Connect / VPC Peering.

**Likely follow-up question:**  
How do you scale a Self-Hosted Integration Runtime when copying terabytes from on-prem?

**Source:**  
https://learn.microsoft.com/en-us/azure/data-factory/concepts-integration-runtime

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q5 (Basic): What is idempotency in data pipelines, and why is it critical?
**Short answer (what I say in the first 30 seconds):**  
Idempotency means running a pipeline multiple times with the same input produces the exact same output without duplicates or corruption. It is critical because distributed systems fail and retry—if a pipeline isn't idempotent, retries create duplicate rows.

**Detailed answer:**  
You achieve idempotency by:
1. Using `MERGE INTO` (upsert) on a deterministic primary key.
2. Using `INSERT OVERWRITE` / `replaceWhere` on a specific partition (e.g., `date = '2026-12-28'`).
3. Deduplicating in Silver using `ROW_NUMBER() OVER (PARTITION BY id ORDER BY updated_at DESC)`.

**How AI can speed this up:**  
AI can review SQL/PySpark scripts to flag non-idempotent `INSERT INTO` or `append` patterns and rewrite them into partition-overwrites or `MERGE` statements.

**Trade-offs and when NOT to use it:**  
Append-only immutable event logs (like raw Bronze audit trails) may intentionally keep every delivery, relying on downstream Silver deduplication rather than Bronze overwrites.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Delta Lake `MERGE` / `replaceWhere` in Databricks/Fabric.
- **GCP:** BigQuery `MERGE` / partition decorators (`table$20261228`).
- **AWS:** Iceberg / Delta `MERGE` on EMR/Glue; Redshift `MERGE`.

**Likely follow-up question:**  
How do you make a REST API ingestion pipeline idempotent if the API doesn't support pagination cursors?

**Source:**  
https://learn.microsoft.com/en-us/azure/databricks/delta/merge

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q6 (Intermediate): How does Databricks Auto Loader (`cloudFiles`) work, and why use it over `spark.readStream`?
**Short answer (what I say in the first 30 seconds):**  
Auto Loader (`cloudFiles`) incrementally and efficiently processes new files landing in cloud storage (ADLS, S3, GCS) using either directory listing or cloud file-notification events, with built-in schema inference, schema evolution, and RocksDB state tracking.

**Detailed answer:**  
Standard `spark.readStream` lists the entire directory on every micro-batch, which becomes slow and expensive at millions of files. Auto Loader solves this by:
- Using **File Notification mode** (Event Grid/Queue on Azure, SNS/SQS on AWS, Pub/Sub on GCP) so it only processes newly arrived files.
- Tracking processed files in a scalable RocksDB checkpoint.
- Supporting `rescuedDataColumn` so malformed or unexpected columns don't crash the pipeline.

**How AI can speed this up:**  
AI can generate Auto Loader boilerplate with `cloudFiles.schemaLocation`, `rescuedDataColumn`, and `Trigger.AvailableNow` for cost-effective batch-like streaming.

**Trade-offs and when NOT to use it:**  
Do not use File Notification mode if you don't have permissions to create Event Grid/SQS/Pub/Sub subscriptions—use Directory Listing mode (with lexical ordering if files are date-partitioned).

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Databricks Auto Loader / Fabric Spark Structured Streaming.
- **GCP:** Dataflow / BigQuery Storage Write API / GCS Pub/Sub notifications.
- **AWS:** AWS Glue Streaming / EMR Auto Loader (on Databricks) / Snowpipe.

**Likely follow-up question:**  
What is `Trigger.AvailableNow`, and why is it preferred over `Trigger.Once`?

**Source:**  
https://learn.microsoft.com/en-us/azure/databricks/ingestion/cloud-object-storage/auto-loader/

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q7 (Intermediate): How do you design a metadata-driven ingestion framework in Azure Data Factory or Microsoft Fabric?
**Short answer (what I say in the first 30 seconds):**  
Instead of building 500 separate pipelines for 500 tables, you build 1–2 generic parameterized pipelines that read a control table (in Azure SQL / Fabric Warehouse) containing source, sink, watermark column, and schedule metadata.

**Detailed answer:**  
A metadata-driven framework has:
1. **Control/Config Table:** Stores `source_schema`, `source_table`, `watermark_col`, `last_watermark_value`, `target_path`, `is_active`, `batch_group`.
2. **Master Pipeline:** Looks up active tables, loops via `ForEach` (with controlled `batchCount` concurrency), and invokes a generic Child Copy Pipeline.
3. **Logging Table:** Records `run_id`, `rows_read`, `rows_written`, `status`, and `error_message` for observability.

**How AI can speed this up:**  
AI can generate the SQL DDL for the control/logging tables, the ADF dynamic expressions (`@item().source_table`), and Python scripts to populate metadata from `INFORMATION_SCHEMA`.

**Trade-offs and when NOT to use it:**  
Do not force complex, multi-step API or XML/JSON flattening logic into a generic Copy-Activity framework—keep those as dedicated pipelines or Spark notebooks.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** ADF / Fabric Pipelines + Azure SQL Control DB.
- **GCP:** Cloud Composer (dynamic DAG generation from YAML/JSON config).
- **AWS:** AWS Step Functions + DynamoDB config table + Glue.

**Likely follow-up question:**  
How do you handle a single table failing inside a `ForEach` loop without failing the entire batch or losing the watermark?

**Source:**  
https://learn.microsoft.com/en-us/azure/data-factory/solution-template-metadata-driven-copy

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q8 (Intermediate): What is schema drift / schema evolution, and how do you handle it safely in ingestion?
**Short answer (what I say in the first 30 seconds):**  
Schema drift occurs when upstream sources add, rename, or change column types without warning. You handle it by capturing unexpected fields in a rescued-data column or allowing additive evolution (`mergeSchema`) in Bronze/Silver while enforcing strict data contracts in Gold.

**Detailed answer:**  
Strategies by layer:
- **Bronze:** Never fail on extra columns. Use `rescuedDataColumn` (Auto Loader) or `mergeSchema = true` (Delta/Iceberg) so raw data is never lost.
- **Silver:** Validate against a schema registry or expectations (e.g., DLT expectations / Great Expectations). Quarantine breaking type changes (e.g., `string` -> `int` failure).
- **Gold:** Strict schema enforcement—breaking changes require a versioned view or coordinated deployment.

**How AI can speed this up:**  
AI can compare old and new JSON/Avro schemas and automatically generate schema-migration `ALTER TABLE` scripts or Pydantic/Data Contract definitions.

**Trade-offs and when NOT to use it:**  
Never enable blind `mergeSchema = true` on Gold tables—downstream BI dashboards and ML models will break or silently misinterpret columns.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Databricks Auto Loader (`rescuedDataColumn`) / ADF Mapping Data Flow (Allow Schema Drift).
- **GCP:** BigQuery `schema_update_options` (`ALLOW_FIELD_ADDITION`).
- **AWS:** AWS Glue Schema Registry + Iceberg/Delta schema evolution.

**Likely follow-up question:**  
How do you alert downstream consumers when a breaking schema change is quarantined?

**Source:**  
https://learn.microsoft.com/en-us/azure/databricks/delta/update-schema

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q9 (Intermediate): Explain at-least-once, at-most-once, and exactly-once delivery semantics in ingestion.
**Short answer (what I say in the first 30 seconds):**  
- **At-most-once:** Fire and forget; data may be lost, never duplicated.
- **At-least-once:** Retries on failure; no data loss, but duplicates can occur (the most common default).
- **Exactly-once:** Each record affects the final state once, achieved via idempotent writes or transactional commits (e.g., Kafka/Event Hubs + Spark checkpoints + Delta ACID).

**Detailed answer:**  
True end-to-end "exactly-once" across distributed networks is impossible without coordination; instead, systems combine **at-least-once delivery** with **idempotent/transactional sinks** (like Delta Lake or Iceberg's atomic `_delta_log` commits) so the *observable outcome* is exactly-once.

**How AI can speed this up:**  
AI can audit streaming checkpoint configurations and sink write modes to identify where duplicates could leak in.

**Trade-offs and when NOT to use it:**  
Do not pay the latency/complexity cost of exactly-once for approximate telemetry (e.g., website clickstream counts where 0.01% variance is acceptable).

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Event Hubs + Databricks Structured Streaming + Delta Lake.
- **GCP:** Pub/Sub (exactly-once delivery subscription) + Dataflow + BigQuery Storage Write API.
- **AWS:** Kinesis/MSK + Flink/Spark + Iceberg/Delta.

**Likely follow-up question:**  
What happens if a Spark streaming job crashes *after* writing to Delta but *before* updating its checkpoint?

**Source:**  
https://learn.microsoft.com/en-us/azure/databricks/structured-streaming/

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q10 (Intermediate): How do you ingest data from SaaS APIs (REST/GraphQL) with pagination, rate limits, and OAuth2?
**Short answer (what I say in the first 30 seconds):**  
Use managed connectors (ADF/Fabric, Fivetran, Glue SaaS connectors) when available. For custom APIs, use a Python/Spark or Azure Function/Cloud Run extractor that handles OAuth2 token refresh, exponential backoff on HTTP 429, and cursor-based pagination, landing raw JSON to Bronze.

**Detailed answer:**  
Key design points:
1. **Rate Limiting:** Respect `Retry-After` headers and implement exponential backoff with jitter on `429 Too Many Requests` and `503`.
2. **Checkpointing:** Persist the last successful pagination cursor/timestamp after each page or batch so failures don't restart from page 1.
3. **Secrets:** Store OAuth2 client secrets/refresh tokens in Key Vault / Secret Manager / Secrets Manager—never in pipeline parameters.

**How AI can speed this up:**  
AI can read an OpenAPI/Swagger spec and generate a complete Python pagination + retry + schema-validation extractor in minutes.

**Trade-offs and when NOT to use it:**  
Do not use ADF Copy Activity's REST connector for complex nested GraphQL or multi-step OAuth2 flows—a lightweight Python script in Azure Functions, Databricks, or Cloud Run is far easier to debug.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** ADF/Fabric REST Connector or Azure Functions / Databricks Python.
- **GCP:** Cloud Run / Cloud Functions + Cloud Workflows.
- **AWS:** AWS Glue 100+ SaaS Connectors or AWS Lambda + Step Functions.

**Likely follow-up question:**  
How do you handle a SaaS API that only provides full snapshots and no `updated_at` filter?

**Source:**  
https://learn.microsoft.com/en-us/azure/data-factory/connector-rest

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q11 (Intermediate): What is a Dead-Letter Queue (DLQ) / Quarantine pattern in data ingestion?
**Short answer (what I say in the first 30 seconds):**  
A DLQ (or quarantine table) isolates malformed, unparseable, or schema-violating records so they don't block or crash the entire pipeline, while allowing engineers to inspect, fix, and replay them later.

**Detailed answer:**  
In batch/streaming, one bad JSON record shouldn't halt 10 million good ones.
- **Streaming:** Route failed messages from Event Hubs/Pub/Sub/Kafka to a DLQ topic or Blob/S3 path with error metadata (`error_reason`, `timestamp`, `raw_payload`).
- **Batch/Lakehouse:** Use Spark's `PERMISSIVE` mode with `_corrupt_record` or DLT `@dlt.expect_or_drop` / quarantine tables.

**How AI can speed this up:**  
AI can cluster DLQ error messages to identify root causes (e.g., "80% of failures are due to date format `MM/DD/YYYY` from vendor X") and suggest parser fixes.

**Trade-offs and when NOT to use it:**  
Do not silently drop records into a DLQ without alerting—if 100% of records go to the DLQ due to an upstream change, you need an immediate PagerDuty/Teams alert.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Event Hubs / Service Bus DLQ; Databricks `badRecordsPath` / `rescuedDataColumn`.
- **GCP:** Pub/Sub Dead-Letter Topics; Dataflow dead-letter BigQuery table.
- **AWS:** SQS/SNS DLQ; Kinesis Firehose S3 error prefix.

**Likely follow-up question:**  
How do you build a safe replay mechanism for records fixed in the DLQ?

**Source:**  
https://learn.microsoft.com/en-us/azure/databricks/ingestion/

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q12 (Intermediate): Compare Azure Data Factory, Microsoft Fabric Pipelines, and Apache Airflow (Cloud Composer / MWAA).
**Short answer (what I say in the first 30 seconds):**  
ADF and Fabric Pipelines are low-code, PaaS/SaaS orchestrators tightly integrated with Azure/OneLake. Airflow is code-first (Python DAGs), cloud-agnostic, and excels at complex dependencies, custom operators, and CI/CD—at the cost of managing Python environments.

**Detailed answer:**  
- **ADF:** Best for hybrid (SHIR) and Azure-native ELT with 100+ built-in connectors.
- **Fabric Pipelines:** SaaS evolution of ADF inside Fabric, sharing OneLake and capacity billing.
- **Airflow (Cloud Composer on GCP, MWAA on AWS, Managed Airflow in ADF):** Best when engineers prefer Python-as-code, dynamic DAGs, and cross-cloud orchestration.

**How AI can speed this up:**  
AI can translate ADF pipeline JSON into Airflow Python DAGs (or vice versa) and write unit tests for Airflow operators.

**Trade-offs and when NOT to use it:**  
Do not run Airflow for simple "copy table A to B every night" jobs—managed Fabric/ADF pipelines have zero cluster/scheduler maintenance overhead.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** ADF / Fabric Pipelines / Managed Airflow in ADF.
- **GCP:** Cloud Composer (managed Airflow) / Workflows.
- **AWS:** Amazon MWAA (managed Airflow) / Step Functions.

**Likely follow-up question:**  
How do you handle Airflow's scheduler scaling bottleneck when you have 5,000+ DAGs?

**Source:**  
https://learn.microsoft.com/en-us/fabric/data-factory/data-factory-overview

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q13 (Intermediate): What is Backpressure in ingestion, and how do you handle it?
**Short answer (what I say in the first 30 seconds):**  
Backpressure happens when an upstream producer sends data faster than the downstream consumer/sink can process it. You handle it by buffering (Event Hubs/Kafka/Pub/Sub), rate-limiting (`maxFilesPerTrigger` / `maxOffsetsPerTrigger`), and autoscaling consumers.

**Detailed answer:**  
Without backpressure controls, a sudden spike in source traffic can OOM (Out-Of-Memory) your Spark executors or overwhelm your target warehouse with too many small concurrent writes.
- **Spark Streaming:** Set `maxOffsetsPerTrigger` or `maxBytesPerTrigger` to cap micro-batch size.
- **Warehouse sinks:** Buffer in object storage/queues and micro-batch `COPY` / `MERGE` operations.

**How AI can speed this up:**  
AI can analyze consumer lag metrics and executor memory profiles to recommend optimal `maxOffsetsPerTrigger` and autoscale bounds.

**Trade-offs and when NOT to use it:**  
Setting `maxOffsetsPerTrigger` too low causes growing consumer lag during peak hours; pair it with autoscaling so the cluster scales out to catch up.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Event Hubs (buffering) + Databricks/Spark (`maxOffsetsPerTrigger`).
- **GCP:** Pub/Sub + Dataflow (built-in autoscaling & backpressure).
- **AWS:** Kinesis/MSK + Flink/Spark.

**Likely follow-up question:**  
How do you alert on growing consumer lag before retention expires in Event Hubs or Kafka?

**Source:**  
https://learn.microsoft.com/en-us/azure/databricks/structured-streaming/

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q14 (Intermediate): How do you handle Small Files Problem during high-frequency ingestion?
**Short answer (what I say in the first 30 seconds):**  
High-frequency ingestion creates thousands of tiny Parquet/JSON files, which kills read performance due to metadata/listing overhead. You solve it by buffering before writing, enabling `autoOptimize` / `optimizeWrite`, and running periodic `OPTIMIZE` (compaction) jobs.

**Detailed answer:**  
1. **At write time:** Enable Delta `optimizeWrite` (coarsens partitions before writing) and `autoCompact`.
2. **Post-write:** Schedule `OPTIMIZE` (bin-packing to ~128MB–1GB files) and `VACUUM` to clean old files.
3. **Ingestion frequency:** Don't trigger micro-batches every 5 seconds if 1-minute or 5-minute `Trigger.ProcessingTime` meets the SLA.

**How AI can speed this up:**  
AI can scan Delta/Iceberg table metadata (`DESCRIBE DETAIL`) to identify tables with high file-count-to-size ratios and schedule targeted compaction.

**Trade-offs and when NOT to use it:**  
Do not run `OPTIMIZE` synchronously inside a low-latency streaming job if it blocks micro-batch SLAs—run compaction asynchronously on a separate job/cluster.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Delta Lake `OPTIMIZE` / `autoCompact` in Databricks & Fabric.
- **GCP:** BigQuery managed storage (automatic compaction); Iceberg `rewrite_data_files` on Dataproc.
- **AWS:** Iceberg compaction in Glue/EMR/Athena; S3 Tables (managed Iceberg compaction).

**Likely follow-up question:**  
What is the difference between `OPTIMIZE` and `ZORDER` / Liquid Clustering?

**Source:**  
https://learn.microsoft.com/en-us/azure/databricks/delta/optimize

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q15 (Intermediate): How do you securely ingest data from on-premises databases into Azure without exposing them to the public internet?
**Short answer (what I say in the first 30 seconds):**  
Deploy an ADF Self-Hosted Integration Runtime (SHIR) or On-Premises Data Gateway inside the on-prem network (which only makes outbound HTTPS calls), or connect via ExpressRoute / Site-to-Site VPN with an Azure IR using Managed Virtual Network and Private Endpoints.

**Detailed answer:**  
- **Option 1 (SHIR):** Zero inbound firewall rules; SHIR pulls jobs from ADF over outbound port 443 and pushes data directly to ADLS Gen2 via Private Endpoint.
- **Option 2 (ExpressRoute + Managed VNet IR):** Fully private network path from on-prem through ExpressRoute to Azure Private Endpoints.

**How AI can speed this up:**  
AI can generate Terraform/Bicep templates for Private Endpoints, DNS zones, and NSG rules.

**Trade-offs and when NOT to use it:**  
Do not use SHIR over public internet for multi-terabyte daily transfers—use ExpressRoute for predictable bandwidth and lower egress latency.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** SHIR + Private Endpoints / ExpressRoute.
- **GCP:** Cloud Interconnect / VPN + Private Service Connect.
- **AWS:** AWS Direct Connect / Site-to-Site VPN + PrivateLink.

**Likely follow-up question:**  
How does DNS resolution work when a SHIR writes to an ADLS Gen2 account with a Private Endpoint?

**Source:**  
https://learn.microsoft.com/en-us/azure/data-factory/create-self-hosted-integration-runtime

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q16 (Advanced): How do you design a DAG / Orchestration strategy for 1,000+ interdependent tables?
**Short answer (what I say in the first 30 seconds):**  
Avoid monolithic, hardcoded DAGs. Use data-aware / asset-based orchestration (e.g., Dagster assets, dbt `ref()`, or event-driven triggers) grouped by domain/SLA tier, with dynamic concurrency limits to protect source systems.

**Detailed answer:**  
1. **Asset-based / Lineage-driven:** Let dbt or Dagster resolve the dependency graph automatically rather than manually wiring 1,000 `Wait` activities.
2. **SLA Tiering:** Separate Tier-1 (hourly/executive) from Tier-3 (daily/ad-hoc) so a Tier-3 failure never blocks Tier-1.
3. **Backfill & Partial Rerun:** Design tasks to be atomic per partition so you can rerun a single failed branch without rerunning all 1,000 tables.

**How AI can speed this up:**  
AI can analyze SQL/dbt lineage to automatically group tables into optimal parallel execution waves and detect circular dependencies.

**Trade-offs and when NOT to use it:**  
Do not use event-driven triggers for every single table if it creates a "thundering herd" of 1,000 simultaneous cluster startups—batch or pool compute.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Fabric Pipelines + dbt / Databricks Workflows.
- **GCP:** Cloud Composer + Dataform / BigQuery Pipelines.
- **AWS:** Step Functions / MWAA + dbt.

**Likely follow-up question:**  
How do you prevent a slow upstream table from causing cascading SLA misses?

**Source:**  
https://learn.microsoft.com/en-us/azure/databricks/workflows/

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q17 (Advanced): How do you implement Watermarking for late-arriving data in batch vs. streaming?
**Short answer (what I say in the first 30 seconds):**  
In streaming, a watermark defines how long the engine waits for late events based on event time before finalizing state. In batch, you use a lookback window (e.g., re-reading `T - 3 days`) combined with idempotent `MERGE` or partition overwrite.

**Detailed answer:**  
- **Streaming:** `df.withWatermark("event_time", "2 hours")` tells Spark to drop state older than `max_event_time - 2 hours`. Events arriving after 2 hours are dropped (or routed to a late-data sink).
- **Batch:** Never assume `created_at` = `event_time`. Always query `WHERE updated_at >= last_watermark - INTERVAL 1 HOUR` (overlap window) and `MERGE` to catch in-flight transactions.

**How AI can speed this up:**  
AI can analyze historical event-time vs. processing-time lag distributions to recommend the 99th-percentile watermark threshold.

**Trade-offs and when NOT to use it:**  
Setting a huge streaming watermark (e.g., 7 days) bloats state-store memory/RocksDB; for very late data (>24h), use a batch reconciliation job instead.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Spark Structured Streaming / Azure Stream Analytics watermarks.
- **GCP:** Dataflow / Apache Beam watermarks.
- **AWS:** Apache Flink / Spark Structured Streaming watermarks.

**Likely follow-up question:**  
What is the difference between event time, ingestion time, and processing time?

**Source:**  
https://learn.microsoft.com/en-us/azure/databricks/structured-streaming/

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q18 (Advanced): How do you handle Data Contracts at the ingestion boundary?
**Short answer (what I say in the first 30 seconds):**  
A Data Contract is a formal agreement (schema, types, SLAs, ownership) between producers and consumers, enforced in CI/CD and at runtime using tools like Schema Registry, Pydantic, or Delta/DLT expectations.

**Detailed answer:**  
1. **Producer-side:** Define schemas in Protobuf/Avro/JSON Schema in a Schema Registry. Block breaking PRs in producer CI/CD.
2. **Consumer-side (Ingestion):** Validate incoming payloads against the contract. Non-compliant rows go to a Quarantine/DLQ table; compliant rows proceed to Silver.

**How AI can speed this up:**  
AI can generate Data Contract YAML/JSON schemas from sample payloads and write automated contract-validation tests.

**Trade-offs and when NOT to use it:**  
Do not enforce rigid blocking contracts on exploratory/raw Bronze landing zones—enforce them at the Bronze-to-Silver boundary.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Azure Schema Registry (Event Hubs) + Purview / DLT Expectations.
- **GCP:** Pub/Sub Schemas + Dataplex Data Quality.
- **AWS:** AWS Glue Schema Registry + AWS Glue Data Quality.

**Likely follow-up question:**  
How do you handle a producer who refuses to adopt a formal Schema Registry?

**Source:**  
https://learn.microsoft.com/en-us/azure/event-hubs/schema-registry-overview

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q19 (Advanced): What is the Medallion Architecture (Bronze/Silver/Gold) in the context of ingestion?
**Short answer (what I say in the first 30 seconds):**  
Medallion Architecture structures ingestion into three layers: **Bronze** (raw, immutable landing), **Silver** (cleansed, deduplicated, conformed), and **Gold** (business-ready star schemas/aggregates).

**Detailed answer:**  
- **Bronze:** Append-only raw data + ingestion metadata (`_ingested_at`, `_source_file`). Enables full replay without re-hitting source systems.
- **Silver:** Deduplication, type casting, PII masking, and `MERGE` into Delta/Iceberg.
- **Gold:** Dimensional models (facts/dimensions) or feature tables optimized for BI and AI.

**How AI can speed this up:**  
AI can scaffold Bronze-to-Silver-to-Gold SQL/PySpark notebooks from a source schema and business glossary.

**Trade-offs and when NOT to use it:**  
Do not blindly force 3 physical copies of every dataset if a simple, clean SaaS export only needs 2 hops (Raw -> Gold) or if Zero-Copy Mirroring/Shortcuts already expose Silver-quality data.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Microsoft Fabric OneLake / Azure Databricks Medallion.
- **GCP:** BigQuery / GCS Lakehouse (Raw -> Curated -> Consumption).
- **AWS:** S3 + Glue/EMR/Redshift Medallion.

**Likely follow-up question:**  
When would you use Fabric Shortcuts or Zero-Copy instead of physically copying data into Bronze?

**Source:**  
https://learn.microsoft.com/en-us/azure/databricks/lakehouse/medallion

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q20 (Advanced): How do you implement Circuit Breakers in data orchestration?
**Short answer (what I say in the first 30 seconds):**  
A circuit breaker automatically halts downstream pipelines when an upstream data quality check fails (e.g., 0 rows ingested, >20% nulls, or duplicate primary keys), preventing bad data from reaching executive dashboards or ML models.

**Detailed answer:**  
Implement a validation gate between Bronze->Silver and Silver->Gold:
- Check row-count variance (e.g., +/- 30% vs. 7-day average), null rates, and referential integrity.
- If a critical check fails, trip the circuit breaker: fail the pipeline, keep the previous Gold snapshot intact, and alert the on-call engineer.

**How AI can speed this up:**  
AI can learn historical row-count seasonality (e.g., lower volume on weekends) to set dynamic anomaly thresholds instead of static ones.

**Trade-offs and when NOT to use it:**  
Do not trip a hard circuit breaker for minor, non-critical column warnings—use soft alerts for warnings and hard stops only for P0 business-critical metrics.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Databricks DLT Expectations (`ON VIOLATION FAIL UPDATE`) / ADF `If Condition` gates.
- **GCP:** Dataplex Auto Data Quality / BigQuery assertions in Dataform.
- **AWS:** AWS Glue Data Quality / Deequ.

**Likely follow-up question:**  
How do you safely resume a pipeline after a circuit breaker trips?

**Source:**  
https://learn.microsoft.com/en-us/azure/databricks/delta-live-tables/expectations

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q21 (Advanced): Compare Event-Driven vs. Schedule-Driven (Cron) orchestration.
**Short answer (what I say in the first 30 seconds):**  
Schedule-driven runs on a fixed clock (e.g., 2:00 AM), which is simple but wastes compute if data isn't ready or adds latency if data arrives early. Event-driven triggers immediately when data lands (e.g., Blob Created), reducing latency and idle polling.

**Detailed answer:**  
- **Event-Driven:** Uses Azure Event Grid / GCS Pub/Sub / S3 Event Notifications to trigger pipelines on file arrival. Best for unpredictable vendor drops and low-latency SLAs.
- **Schedule-Driven:** Best for predictable batch windows, cost-controlled nightly runs, and when downstream BI refreshes are only needed once a day.

**How AI can speed this up:**  
AI can analyze file arrival timestamps over 90 days to recommend whether a pipeline should be event-driven or scheduled.

**Trade-offs and when NOT to use it:**  
Do not use pure event-driven triggers if 10,000 tiny files arrive per minute—use a queue/Auto Loader with `Trigger.ProcessingTime` to batch them.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** ADF Storage Event Trigger (Event Grid) vs. Schedule Trigger.
- **GCP:** Eventarc / Pub/Sub triggers vs. Cloud Scheduler.
- **AWS:** EventBridge / S3 Events vs. EventBridge Scheduler.

**Likely follow-up question:**  
How do you handle a "missing file" SLA if you only use event-driven triggers? (Hint: You still need a scheduled SLA-check).

**Source:**  
https://learn.microsoft.com/en-us/azure/data-factory/how-to-create-event-trigger

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q22 (Advanced): How do you handle PII masking and tokenization during ingestion?
**Short answer (what I say in the first 30 seconds):**  
For strict compliance, mask or tokenize PII in-flight (EtLT) before it lands in Bronze, or land raw data in a locked-down "Restricted Raw" zone with short TTL and immediately write tokenized/hashed data to Silver.

**Detailed answer:**  
- **Deterministic Tokenization / Hashing (SHA-256 + salt):** Allows joins across tables without exposing raw PII (e.g., SSN, email).
- **Dynamic Data Masking / CLS:** Keeps data encrypted at rest and masks it at query time based on Entra ID / IAM roles.

**How AI can speed this up:**  
AI/NLP classifiers (like Microsoft Purview or Cloud DLP) can automatically scan newly ingested Bronze tables to detect unmasked PII columns.

**Trade-offs and when NOT to use it:**  
Do not use unsalted MD5/SHA-256 hashes for low-cardinality PII (like phone numbers or SSNs)—they are vulnerable to rainbow-table reversal. Always use a secret salt or format-preserving encryption.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Microsoft Purview + Azure Key Vault + Databricks/Fabric Dynamic Masking.
- **GCP:** Sensitive Data Protection (Cloud DLP) + BigQuery Policy Tags.
- **AWS:** Amazon Macie + Lake Formation + KMS.

**Likely follow-up question:**  
How do you handle GDPR "Right to be Forgotten" (delete user X) across immutable Bronze/Silver Delta tables?

**Source:**  
https://learn.microsoft.com/en-us/azure/purview/overview

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q23 (Advanced): What is the difference between ADF Copy Activity, Databricks, and Fabric Mirroring for database ingestion?
**Short answer (what I say in the first 30 seconds):**  
- **ADF Copy Activity:** Best for scheduled bulk/watermark copies across 100+ diverse sources.
- **Databricks (Spark/JDBC):** Best when you need custom partitioning, complex transformations, or unified Lakehouse ingestion.
- **Fabric Mirroring:** Zero-ETL, near-real-time log-based replication directly into OneLake Delta tables without building pipelines.

**Detailed answer:**  
Choose **Fabric Mirroring** for supported sources (Azure SQL, Cosmos DB, Snowflake, SQL Server) when you want low-latency replicas in OneLake with minimal engineering. Choose **ADF/Fabric Copy** for heterogeneous SaaS/on-prem sources. Choose **Databricks** when you need fine-grained Spark tuning.

**How AI can speed this up:**  
AI can evaluate source DB size, latency SLA, and team skills to recommend the right ingestion tool.

**Trade-offs and when NOT to use it:**  
Do not use Spark JDBC for 500 small tables if ADF/Mirroring can do it with zero cluster-management overhead.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** ADF Copy / Databricks / Fabric Mirroring.
- **GCP:** Datastream (closest to Mirroring) / Dataflow / BigQuery Data Transfer.
- **AWS:** AWS DMS / Zero-ETL (Aurora/RDS to Redshift) / Glue.

**Likely follow-up question:**  
What are the limitations of Zero-ETL / Fabric Mirroring compared to custom CDC pipelines?

**Source:**  
https://learn.microsoft.com/en-us/fabric/database/mirrored-database/overview

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q24 (Architect): How do you optimize JDBC / relational database ingestion to avoid impacting production OLTP?
**Short answer (what I say in the first 30 seconds):**  
Never point heavy analytical ingestion at the primary OLTP node—use a **Read Replica** or log-based CDC. If you must use JDBC, partition reads on an indexed integer/date column, tune `fetchsize`, and cap `numPartitions` so you don't exhaust DB connections.

**Detailed answer:**  
- **Read Replica:** Isolates analytical I/O from transactional users.
- **Parallel JDBC:** In Spark/ADF, specify `partitionColumn`, `lowerBound`, `upperBound`, and `numPartitions` (e.g., 4–8, not 200) to avoid connection-pool exhaustion.
- **Snapshot Isolation:** Use `READ UNCOMMITTED` (if dirty reads are acceptable) or `SNAPSHOT` isolation to prevent read locks.

**How AI can speed this up:**  
AI can inspect `EXPLAIN` plans and index metadata on the source DB to pick the optimal `partitionColumn` and `numPartitions`.

**Trade-offs and when NOT to use it:**  
Do not use parallel JDBC on a non-indexed `partitionColumn`—it will trigger 8 full table scans simultaneously and crash the OLTP database.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** ADF Copy (Parallelism) / Databricks Spark JDBC.
- **GCP:** Datastream / Dataflow JDBC.
- **AWS:** AWS DMS / Glue JDBC.

**Likely follow-up question:**  
What do you do if the source table has no numeric or date column suitable for `partitionColumn`?

**Source:**  
https://learn.microsoft.com/en-us/azure/data-factory/connector-sql-server

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q25 (Architect): How do you design a multi-region or disaster-recovery (DR) strategy for data ingestion?
**Short answer (what I say in the first 30 seconds):**  
Deploy active-passive or active-active ingestion pipelines using Infrastructure-as-Code (Terraform/Bicep), replicate landing storage (GRS/RA-GRS), and externalize state (watermarks, checkpoints) so the secondary region can resume without duplicating or losing data.

**Detailed answer:**  
- **Orchestration:** Parameterize region-specific endpoints in Key Vault; deploy identical ADF/Airflow/Databricks assets to Primary and DR regions.
- **Storage:** Use Geo-Redundant Storage (GRS) for Bronze/Silver.
- **Streaming:** Mirror Event Hubs/Kafka topics or use multi-region producers.

**How AI can speed this up:**  
AI can audit Terraform/Bicep modules to verify no hardcoded region strings or single-region dependencies exist.

**Trade-offs and when NOT to use it:**  
Do not run active-active ingestion writing to the *same* Delta table from two regions simultaneously—it causes write conflicts and high cross-region egress costs.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** ADLS GRS + Azure Site Recovery / Multi-region ADF.
- **GCP:** Multi-region GCS buckets + Cloud Composer DR.
- **AWS:** S3 Cross-Region Replication (CRR) + Multi-region Step Functions/Glue.

**Likely follow-up question:**  
What is your RTO and RPO for an ingestion pipeline during a full Azure region outage?

**Source:**  
https://learn.microsoft.com/en-us/azure/data-factory/disaster-recovery

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q26 (Architect): How do you implement observability, lineage, and SLA monitoring across an enterprise ingestion platform?
**Short answer (what I say in the first 30 seconds):**  
Centralize pipeline logs into Log Analytics / Datadog, emit OpenLineage events for end-to-end column lineage (Purview / Dataplex / Glue Catalog), and track business-facing SLA metrics (freshness, completeness, latency) rather than just "job succeeded."

**Detailed answer:**  
A green pipeline checkmark means nothing if 0 rows were loaded.
- **Technical Metrics:** Duration, rows read/written, DBU/slot cost.
- **Business SLAs:** Data freshness (`NOW() - MAX(event_time)`), completeness, and schema-drift alerts.
- **Lineage:** OpenLineage / Purview so when a source breaks, you immediately know which Gold tables and Power BI reports are impacted.

**How AI can speed this up:**  
AI can correlate pipeline failure logs with recent Git commits and upstream schema changes to cut Mean Time to Resolution (MTTR).

**Trade-offs and when NOT to use it:**  
Do not alert on every transient retry—only alert when retries are exhausted or an SLA threshold is breached.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Azure Monitor / Log Analytics + Microsoft Purview.
- **GCP:** Cloud Monitoring + Dataplex Lineage.
- **AWS:** CloudWatch + AWS Glue Data Catalog (OpenLineage).

**Likely follow-up question:**  
How do you measure "data freshness" end-to-end from source OLTP to Power BI?

**Source:**  
https://learn.microsoft.com/en-us/azure/data-factory/monitor-visually

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q27 (Architect): How do you handle CI/CD and environment promotion (Dev -> Test -> Prod) for ingestion pipelines?
**Short answer (what I say in the first 30 seconds):**  
Store all pipeline definitions (ADF JSON, Databricks Asset Bundles, dbt, Airflow DAGs) in Git, parameterize environment-specific URLs/secrets, run automated unit/integration tests on PRs, and deploy via GitHub Actions or Azure DevOps.

**Detailed answer:**  
- **ADF/Fabric:** Use Git integration + `arm_template_parameters` (or Fabric Deployment Pipelines) to swap Dev/Prod Linked Services.
- **Databricks:** Use **Databricks Asset Bundles (DABs)** to package notebooks, workflows, and cluster configs as code.
- **Testing:** Run unit tests on transformation logic and smoke tests on small synthetic datasets in Test before Prod.

**How AI can speed this up:**  
AI can generate GitHub Actions / Azure DevOps YAML pipelines and write pytest unit tests for PySpark ingestion helpers.

**Trade-offs and when NOT to use it:**  
Never allow manual edits in the Prod ADF/Fabric/Airflow UI—it causes configuration drift that gets wiped out on the next deployment.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Azure DevOps / GitHub Actions + ADF ARM Templates / Fabric Deployment Pipelines / DABs.
- **GCP:** Cloud Build + Terraform + Composer/Dataform Git sync.
- **AWS:** CodePipeline / GitHub Actions + AWS SAM / Terraform.

**Likely follow-up question:**  
How do you test an ingestion pipeline that connects to an on-prem SHIR in a CI/CD environment?

**Source:**  
https://learn.microsoft.com/en-us/azure/data-factory/continuous-integration-delivery

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q28 (Architect): How do you optimize cost for high-volume ingestion (e.g., 10 TB/day)?
**Short answer (what I say in the first 30 seconds):**  
Compress data at the source (Parquet/Zstd), use incremental/CDC instead of full loads, avoid unnecessary cross-region/egress transfers, use Spot/Preemptible VMs for stateless batch ingestion, and right-size micro-batch intervals.

**Detailed answer:**  
1. **Format:** Land in compressed Parquet/Avro instead of raw CSV/JSON where possible (5–10x storage & network savings).
2. **Compute:** Use Databricks Job Clusters (not All-Purpose) with Spot instances for Bronze/Silver batch.
3. **ADF:** Avoid Mapping Data Flows for simple copies; use Copy Activity or Spark.

**How AI can speed this up:**  
AI can analyze billing/usage tables (`system.billing.usage` in Databricks, `Cost Management` in Azure) to pinpoint the top 10 most expensive ingestion pipelines.

**Trade-offs and when NOT to use it:**  
Do not use 100% Spot instances for stateful streaming drivers or time-critical SLA jobs—use On-Demand for the driver and Spot for workers.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Azure Spot VMs + Databricks Job Clusters + ADLS Lifecycle Management.
- **GCP:** Spot VMs + Dataflow FlexRS + GCS Autoclass.
- **AWS:** EC2 Spot + EMR/Glue Flex + S3 Intelligent-Tiering.

**Likely follow-up question:**  
How do you decide between 1-minute streaming vs. 15-minute micro-batching from a cost perspective?

**Source:**  
https://learn.microsoft.com/en-us/azure/databricks/compute/spot-instances

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q29 (Architect): How do you ingest unstructured data (PDFs, images, audio) for GenAI/RAG alongside structured data?
**Short answer (what I say in the first 30 seconds):**  
Land raw unstructured files in object storage (ADLS/OneLake/S3/GCS), trigger an event-driven pipeline (Document Intelligence / Bedrock / Vertex) to extract text, chunk it, generate embeddings, and store both the metadata/lineage in the Lakehouse and vectors in a vector index.

**Detailed answer:**  
Treat unstructured ingestion with the same rigor as structured:
- **Bronze:** Raw PDFs/docs with hash-based deduplication.
- **Silver:** Extracted text, OCR, metadata (author, date, ACLs/permissions), and chunks.
- **Gold:** Vector embeddings synced to Azure AI Search / Databricks Vector Search / Vertex AI Vector Search.

**How AI can speed this up:**  
Multimodal LLMs and Document Intelligence APIs automate layout-aware parsing (tables, charts) that traditional regex/OCR failed on.

**Trade-offs and when NOT to use it:**  
Do not re-embed an entire 1M-document corpus every night—use file-hash change detection so only new or modified documents are re-processed.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** ADLS + Azure AI Document Intelligence + Azure AI Search.
- **GCP:** GCS + Document AI + Vertex AI Vector Search.
- **AWS:** S3 + Amazon Textract / Bedrock Data Automation + OpenSearch / S3 Vectors.

**Likely follow-up question:**  
How do you preserve document-level access control (ACLs) during unstructured ingestion for RAG?

**Source:**  
https://learn.microsoft.com/en-us/azure/search/search-howto-indexing-azure-blob-storage

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q30 (Architect): What are the pitfalls of multi-cloud ingestion (e.g., AWS S3 -> Azure Fabric/Databricks), and how do you architect it?
**Short answer (what I say in the first 30 seconds):**  
The biggest pitfall is **egress fees** and cross-cloud latency. Architect it by filtering/aggregating at the source before transfer, using incremental/CDC, or using **Zero-Copy Shortcuts** (e.g., Fabric OneLake Shortcuts to S3/GCS) when read patterns allow.

**Detailed answer:**  
- **Avoid:** Copying 100 TB of raw S3 logs to Azure every night.
- **Prefer:** Cross-cloud Shortcuts (OneLake Shortcuts to S3) for ad-hoc/low-volume reads, or compress + incrementally sync only curated Silver/Gold datasets via ExpressRoute/Interconnect.

**How AI can speed this up:**  
AI can model cross-cloud egress vs. storage-duplication costs to determine the break-even point for Zero-Copy Shortcuts vs. physical replication.

**Trade-offs and when NOT to use it:**  
Do not use cross-cloud Shortcuts for high-concurrency, low-latency Power BI Direct Lake queries—network latency and egress costs will spike.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Microsoft Fabric OneLake Shortcuts (to S3/GCS) / ADF.
- **GCP:** BigQuery Omni (query S3/Azure Blob in-place).
- **AWS:** Redshift Spectrum / Athena (S3-centric; no native cross-cloud BigQuery/ADLS shortcut).

**Likely follow-up question:**  
How do you handle authentication securely between Azure Fabric and AWS S3 without static IAM keys?

**Source:**  
https://learn.microsoft.com/en-us/fabric/onelake/onelake-shortcuts

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q31 (Architect): How do you handle a "thundering herd" or sudden 100x spike in ingestion volume?
**Short answer (what I say in the first 30 seconds):**  
Decouple producers from consumers using durable buffers (Event Hubs, Kafka, Pub/Sub), cap downstream concurrency (`maxOffsetsPerTrigger`, warehouse workload management), and use autoscaling compute with graceful degradation for non-critical tiers.

**Detailed answer:**  
If 100x traffic hits a warehouse directly, it locks up. With a buffer + lakehouse pattern:
1. Event Hubs/S3 absorbs the spike.
2. Ingestion workers autoscale up to a configured ceiling.
3. Tier-1 pipelines get priority; Tier-3 pipelines are throttled until the spike subsides.

**How AI can speed this up:**  
AI can run chaos/load-test simulations and tune autoscaling cooldowns to prevent thrashing.

**Trade-offs and when NOT to use it:**  
Do not set uncapped autoscaling—a runaway upstream bug can otherwise burn your entire monthly cloud budget in hours.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Event Hubs (Auto-Inflate) + Databricks Autoscaling.
- **GCP:** Pub/Sub + Dataflow Autoscaling.
- **AWS:** Kinesis On-Demand + EMR/Glue Autoscaling.

**Likely follow-up question:**  
How do you set hard budget/compute guardrails so an autoscaling spike doesn't cause bill shock?

**Source:**  
https://learn.microsoft.com/en-us/azure/event-hubs/event-hubs-auto-inflate

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q32 (Architect): When should you build a custom ingestion framework vs. buying a managed tool (Fivetran, Airbyte, Informatica)?
**Short answer (what I say in the first 30 seconds):**  
Buy (Fivetran/Airbyte/ADF) for standard SaaS and database connectors where maintenance is undifferentiated heavy lifting. Build custom (Spark/Python) only for proprietary internal systems, ultra-low-latency streaming, or when per-row SaaS pricing becomes prohibitive at massive scale.

**Detailed answer:**  
SaaS connectors break constantly when vendors update APIs. Paying Fivetran/Airbyte saves engineering headcount. However, at billions of rows/month, Monthly Active Rows (MAR) pricing can exceed the cost of a dedicated engineering team—at that point, custom CDC (Debezium/Datastream) or Spark is cheaper.

**How AI can speed this up:**  
AI lowers the cost of "building" by generating and maintaining custom API connectors, shifting the build-vs-buy break-even point slightly toward build for niche APIs.

**Trade-offs and when NOT to use it:**  
Never build custom connectors for Salesforce, Workday, or NetSuite unless you have a dedicated team to maintain API version deprecations.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** ADF / Fabric Connectors (built-in) vs. Fivetran/Airbyte on Azure.
- **GCP:** Cloud Data Fusion / BigQuery Data Transfer vs. Fivetran.
- **AWS:** AWS Glue SaaS Connectors / AppFlow vs. Fivetran.

**Likely follow-up question:**  
How do you govern a hybrid setup where Fivetran lands some tables and custom Spark lands others?

**Source:**  
https://learn.microsoft.com/en-us/azure/data-factory/connector-overview

**Reported interview company:**  
None found

**Verified:** 2026-12-28
