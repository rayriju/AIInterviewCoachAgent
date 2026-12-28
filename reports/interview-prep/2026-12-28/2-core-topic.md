# Topic 1: Ingestion and Orchestration — Core Concepts (Basic to Architect)

### Q1. How do you choose between full load, watermark-based incremental load, and Change Data Capture (CDC) when ingesting from operational databases?

Short answer (30 seconds):
Use **full load** only for small, slowly changing dimension tables (<100 MB) where simplicity beats cost. Use **watermark-based incremental load** when the source table has a reliable, monotonically increasing `updated_at` or `id` column and hard deletes are rare or handled via soft-delete flags. Use **CDC** when you need low-latency replication, capture of hard `DELETE`s, or minimal load on the operational OLTP database.

Detailed answer:
1. **Full Load:** Truncate-and-reload (or overwrite partition). Simple and self-healing, but wastes bandwidth and source DB I/O as tables grow.
2. **Watermark-based Incremental Load:** Stores a high-watermark (e.g., `max(updated_at)`) in a control table/metadata store and queries `WHERE updated_at > @last_watermark`.
   - *Pitfall:* Misses hard `DELETE`s unless the source uses soft deletes (`is_deleted = true`). Also, if `updated_at` has coarse granularity (e.g., seconds) or out-of-order commits, you must use an overlap window (`>= @last_watermark - 5 min`) + `MERGE` downstream.
3. **Change Data Capture (CDC):** Reads the database transaction log (SQL Server CDC/Change Tracking, PostgreSQL WAL, MySQL binlog) rather than running `SELECT` queries against tables. Captures `INSERT`, `UPDATE`, and `DELETE` with minimal OLTP impact.

How AI can speed this up (and what a human must check):
- AI can generate parameterized ADF/Fabric metadata-driven copy pipelines, watermark control tables, and `MERGE` SQL statements.
- A human must verify whether the source table has an indexed watermark column (without an index, incremental `SELECT` causes a full table scan on the OLTP DB) and confirm whether hard deletes occur.

Trade-offs and when NOT to use it:
- Do not use CDC if the source database is a third-party SaaS/managed DB that restricts transaction log access, or if the table only receives append-only batches once a day.
- Do not use watermark incremental loads on tables where `updated_at` is nullable or not updated by bulk/legacy stored procedures.

Azure / GCP / AWS equivalents (say where they are not equivalent):
- Azure: Azure Data Factory Copy Activity (watermark) / ADF Mapping Data Flows CDC / Azure SQL CDC / Fabric Mirroring.
- GCP: Datastream (serverless CDC for MySQL/PostgreSQL/Oracle/SQL Server into BigQuery/GCS) or Dataflow/Cloud Composer for watermark loads.
- AWS: AWS DMS (Database Migration Service) for CDC, or AWS Glue Job Bookmarks / Step Functions for watermarked batch loads.

Likely follow-up question:
How do you handle late-arriving or out-of-order commits in a watermark-based incremental pipeline?

Design judgement:
Always apply a safety lookback window (e.g., 5–15 minutes) on the watermark query and perform an idempotent `MERGE` (upsert) into the Bronze/Silver Delta or Iceberg table rather than raw `APPEND`.

Source: https://learn.microsoft.com/en-us/azure/data-factory/tutorial-incremental-copy-overview
Verified: 2026-12-28

---

### Q2. Compare schedule-driven (time-based) orchestration versus event-driven orchestration in data platforms. When should you combine them?

Short answer (30 seconds):
Schedule-driven orchestration (cron/tumbling windows) is predictable and easy to reason about for SLA-bound batch reporting, but wastes compute polling when upstream data is late. Event-driven orchestration (file arrival, message queue, webhook) minimizes end-to-end latency and eliminates idle polling, but can cause micro-batch storms if thousands of small files arrive. In practice, architects combine them: event-driven ingestion into Raw/Bronze, and schedule-driven or dependency-triggered batching into Silver/Gold.

Detailed answer:
1. **Schedule-driven:** Runs at fixed intervals (e.g., hourly, daily at 02:00 UTC). Works well for downstream aggregations, finance closes, and ML training where consumers expect a consistent snapshot.
2. **Event-driven:** Triggered by storage events (BlobCreated, GCS Object Finalize, S3 PutObject) via Event Grid, Pub/Sub, or EventBridge.
   - *Small-file problem:* If an upstream system drops 10,000 tiny JSON files in 5 minutes, triggering a Spark job per file will overwhelm the orchestrator and cluster.
3. **Hybrid pattern:** Use event-driven triggers to land/queue file paths (e.g., Auto Loader / SQS / Event Grid + Queue), and a micro-batch or scheduled orchestrator to process accumulated files in optimal batch sizes.

How AI can speed this up (and what a human must check):
- AI can generate Event Grid / EventBridge / Pub/Sub Terraform rules and dead-letter queue (DLQ) alerting templates.
- A human must check concurrency limits, max-active-runs settings, and DLQ retention policies so a burst of events doesn't exhaust pipeline concurrency or drop failed events silently.

Trade-offs and when NOT to use it:
- Do not use pure event-driven per-file orchestration for high-frequency IoT/clickstream files without a buffering queue or streaming auto-loader.
- Do not use pure schedule-driven polling (e.g., "check SFTP every 5 minutes") when native storage events are available.

Azure / GCP / AWS equivalents (say where they are not equivalent):
- Azure: ADF Schedule Trigger / Tumbling Window Trigger vs Storage Event Trigger (Azure Event Grid).
- GCP: Cloud Scheduler / Cloud Composer (time-based) vs Eventarc / Pub/Sub + Cloud Workflows (event-driven).
- AWS: Amazon EventBridge Scheduler vs S3 Event Notifications -> EventBridge / SQS -> AWS Step Functions.

Likely follow-up question:
What is the difference between a Schedule Trigger and a Tumbling Window Trigger in Azure Data Factory?

Design judgement:
Use Tumbling Window Triggers when you need strict sequential dependency between time slices (e.g., hour 2 waits for hour 1), built-in retry policies per slice, and easy historical backfills. Use Schedule Triggers for simple independent cron jobs.

Source: https://learn.microsoft.com/en-us/azure/data-factory/concepts-pipeline-execution-triggers
Verified: 2026-12-28

---

### Q3. Explain the three types of Integration Runtimes (IR) in Azure Data Factory and when to use each.

Short answer (30 seconds):
ADF has three Integration Runtimes: **Azure IR** (serverless Microsoft-managed compute for public cloud-to-cloud movement), **Managed VNet Azure IR** (Microsoft-managed compute inside a managed VNet using Private Endpoints for secure PaaS access), and **Self-Hosted IR (SHIR)** (customer-managed Windows VM/agent for on-premises or private-network sources).

Detailed answer:
1. **Azure IR (Public):** Fully serverless, auto-scales, zero infrastructure to patch. Used when both source and sink are public cloud endpoints (or accessible over Azure backbone).
2. **Managed VNet Azure IR:** Runs in an ADF-managed virtual network and connects to Azure SQL, ADLS Gen2, or Synapse via **Managed Private Endpoints**, eliminating public internet exposure without managing VMs.
   - *Trade-off:* Longer cold-start/provisioning time (~1–3 minutes) compared to public Azure IR, and higher cost per DIU-hour.
3. **Self-Hosted IR (SHIR):** Installed on Windows VMs on-premises or inside a customer VNet. Required when accessing on-premises databases, file shares, or private IPs over ExpressRoute/VPN. Supports up to 4 nodes in an HA cluster.

How AI can speed this up (and what a human must check):
- AI can generate Bicep/Terraform templates for Managed Private Endpoints and SHIR VM scale-set/HA deployment scripts.
- A human must verify Private DNS zone resolution, NSG/firewall rules, and SHIR node memory/CPU sizing (especially for Parquet/ORC serialization which is CPU/RAM intensive).

Trade-offs and when NOT to use it:
- Do not use SHIR for cloud-to-cloud transfers (e.g., ADLS Gen2 to Snowflake) when Managed VNet Azure IR works—SHIR forces data to hair-pin through your VM.
- Do not use a single-node SHIR in production; a Windows reboot or patch will break all hybrid pipelines.

Azure / GCP / AWS equivalents (say where they are not equivalent):
- Azure: Azure IR, Managed VNet Azure IR, Self-Hosted IR.
- GCP: Serverless Dataflow / Datastream with Private Service Connect or VPC peering (no Windows-based SHIR equivalent; GCP uses VPC-native workers or Cloud VPN/Interconnect).
- AWS: AWS Glue VPC Connections (ENI inside your VPC) and AWS DataSync Agent (VM-based agent for on-prem file/object transfer).

Likely follow-up question:
How do you avoid the 1–3 minute cold-start delay of Managed VNet Azure IR for short, frequent metadata-driven pipelines?

Design judgement:
Configure the Managed VNet Azure IR with a **Time-To-Live (TTL)** (e.g., 10–30 minutes) for Data Flows or batch multiple small copy activities into a single pipeline execution window, balancing warm-pool cost against latency SLA.

Source: https://learn.microsoft.com/en-us/azure/data-factory/concepts-integration-runtime
Verified: 2026-12-28

---

### Q4. How should an architect handle schema drift and schema evolution in an enterprise ingestion pipeline?

Short answer (30 seconds):
In the **Raw/Bronze** layer, embrace schema-on-read or permissive schema evolution (e.g., Delta Lake `mergeSchema`, Parquet/JSON with rescued data columns) so upstream column additions never break ingestion. In **Silver/Gold**, enforce strict **schema contracts**—allowing safe additive changes (nullable columns) automatically while quarantining or alerting on breaking changes (type narrowing, column drops, renames).

Detailed answer:
1. **Detection:** Compare incoming schema against a registered contract (e.g., Unity Catalog, Glue Data Catalog, Purview, or Great Expectations/dbt tests).
2. **Safe vs. Breaking Changes:**
   - *Safe:* Adding a new nullable column.
   - *Breaking:* Changing `STRING` to `INT`, dropping a required column, or renaming a column.
3. **Rescued Data Pattern:** In Databricks Auto Loader / Delta Lake, use `_rescued_data` to capture unexpected columns or malformed types without failing the batch, then alert data stewards.

How AI can speed this up (and what a human must check):
- AI can diff incoming JSON/Parquet schemas against target DDL and propose backward-compatible `ALTER TABLE` or `MERGE` migrations.
- A human must decide whether a semantic change (e.g., `amount` changing from cents to dollars) is a breaking business-logic change—schema tools only catch structural types, not unit/semantic shifts.

Trade-offs and when NOT to use it:
- Do not enable `mergeSchema = true` blindly on Gold/curated tables consumed by Power BI or executive dashboards; unexpected columns or type widening can break semantic models.

Azure / GCP / AWS equivalents (say where they are not equivalent):
- Azure: Databricks Auto Loader (`cloudFiles.schemaEvolutionMode`), ADF Mapping Data Flows (Allow Schema Drift), Fabric Lakehouse Delta schema evolution.
- GCP: BigQuery `schema_update_options` (`ALLOW_FIELD_ADDITION`), Datastream automatic schema evolution into BigQuery.
- AWS: AWS Glue Crawlers + Glue Schema Registry (for streaming Avro/JSON/Protobuf), Iceberg schema evolution.

Likely follow-up question:
What happens when an upstream source changes a column from `INT` to `STRING` in a Delta/Iceberg Bronze table?

Design judgement:
Do not overwrite the Bronze table's column type in-place if historical queries expect `INT`; either cast to `STRING` in a new versioned Bronze table or route the incompatible records to `_rescued_data` / dead-letter storage for controlled backfill.

Source: https://learn.microsoft.com/en-us/azure/databricks/ingestion/cloud-object-storage/auto-loader/schema
Verified: 2026-12-28

---

### Q5. What are the key architectural considerations when ingesting from rate-limited SaaS/REST APIs at scale?

Short answer (30 seconds):
Design for **pagination**, **exponential backoff with jitter** on HTTP 429/503 responses, **checkpointing** (saving cursor/page tokens so failures don't restart from page 1), and **concurrency throttling** so parallel workers don't exhaust the tenant's global API rate limit.

Detailed answer:
1. **Pagination:** Support cursor-based, keyset, or link-header pagination; avoid `OFFSET/LIMIT` on large datasets as it degrades linearly and skips/duplicates rows if data mutates mid-pull.
2. **Rate Limiting & Retries:** Respect `Retry-After` headers. Implement exponential backoff with jitter to avoid thundering-herd retries.
3. **Checkpointing:** Persist the last successful cursor/page token externally (e.g., Azure Table Storage, DynamoDB, GCS) after every N pages so a failure at page 900 resumes at 901.
4. **Compute Choice:** Do not tie up a heavy Spark cluster waiting on slow REST APIs; use lightweight serverless compute (Azure Functions, AWS Lambda, Cloud Run, or ADF Copy REST connector with controlled parallelism) to land raw JSON, then process with Spark.

How AI can speed this up (and what a human must check):
- AI can generate OpenAPI-driven Python/ADF REST connector templates with `tenacity` exponential backoff and cursor checkpointing.
- A human must verify the SaaS vendor's **global vs. per-endpoint** rate limits, OAuth token refresh behavior during long-running pulls, and PII/secret handling in logs.

Trade-offs and when NOT to use it:
- Do not use ADF Copy Activity's built-in REST connector if the API requires complex multi-step OAuth2 signing, HMAC headers, or GraphQL cursor logic—use Azure Functions / Python in Fabric/Databricks instead.

Azure / GCP / AWS equivalents (say where they are not equivalent):
- Azure: ADF REST Connector / Azure Functions / Logic Apps.
- GCP: Cloud Run / Cloud Functions + Cloud Workflows + Cloud Tasks (built-in rate-limiting queues).
- AWS: AWS Lambda + Step Functions + Amazon AppFlow (managed SaaS connectors) / SQS.

Likely follow-up question:
Why is it an anti-pattern to call external REST APIs inside a Spark `map()` transformation?

Design judgement:
Spark executors scale horizontally and will DDoS the API or hit 429s, while holding expensive JVM/memory resources idle during network I/O. Decouple API extraction into lightweight serverless workers, land raw JSON to object storage, and use Spark only for downstream parsing.

Source: https://learn.microsoft.com/en-us/azure/data-factory/connector-rest
Verified: 2026-12-28

---

### Q6. When should you use a visual/low-code orchestrator (ADF / Fabric Pipelines / Step Functions) versus a code-first orchestrator (Airflow / Cloud Composer)?

Short answer (30 seconds):
Use **ADF / Fabric Pipelines** for straightforward Azure/Fabric-native ELT, metadata-driven copy, and teams with SQL/low-code skills. Use **Airflow (Cloud Composer / MWAA / ADF Managed Airflow)** when you need complex Python-based DAGs, dynamic task generation, cross-cloud/multi-system dependencies, and Git-first CI/CD with unit testing. Use **Step Functions** for serverless, event-driven microservice/data workflows on AWS.

Detailed answer:
1. **ADF / Fabric Data Factory:** Great native connectors, zero cluster management, built-in integration runtimes. Weaknesses: JSON-based Git diffs are hard to code-review, complex looping/branching is clunky, and unit testing pipelines locally is limited.
2. **Apache Airflow (Composer / MWAA):** Python-as-code DAGs, rich ecosystem of operators, easy Git PR reviews and pytest unit tests. Weaknesses: Higher operational/cost overhead (scheduler/worker sizing, Airflow version upgrades, dependency conflicts).
3. **AWS Step Functions:** Serverless state machine, pay-per-state-transition (Standard) or duration (Express), native AWS SDK integrations. Weaknesses: 256 KB payload limit between states (must pass S3 pointers), JSON/ASL definition verbosity.

How AI can speed this up (and what a human must check):
- AI can translate ADF JSON pipelines into Airflow Python DAGs (or vice versa) and generate pytest DAG validation tests.
- A human must check cost models (e.g., Step Functions Standard charges per state transition—high-frequency loops can get expensive), retry/idempotency semantics, and team operational maturity.

Trade-offs and when NOT to use it:
- Do not deploy Airflow/Composer just to run 5 simple daily BigQuery SQL scripts—use Dataform or BigQuery scheduled queries.
- Do not use ADF for complex, deeply nested dynamic DAGs with custom Python libraries—use Airflow or Databricks Workflows.

Azure / GCP / AWS equivalents (say where they are not equivalent):
- Azure: Azure Data Factory / Fabric Pipelines (low-code) vs ADF Managed Airflow / Databricks Workflows (code-first).
- GCP: Cloud Workflows (serverless orchestration) vs Cloud Composer (Airflow) vs Dataform (SQL ELT).
- AWS: AWS Step Functions (serverless state machine) vs Amazon MWAA (Airflow) vs Glue Workflows (basic Glue-only DAGs).

Likely follow-up question:
How do you handle the 256 KB state payload limit in AWS Step Functions when orchestrating data pipelines?

Design judgement:
Follow the **Claim Check pattern**: never pass raw data rows between orchestrator states—only pass metadata (S3/ADLS/GCS URIs, run IDs, row counts, and status).

Source: https://docs.aws.amazon.com/step-functions/latest/dg/welcome.html
Verified: 2026-12-28

---

### Q7. Explain at-least-once vs. exactly-once delivery in ingestion, and how you achieve end-to-end idempotency.

Short answer (30 seconds):
Distributed ingestion systems (Event Hubs, Kafka, Pub/Sub, SQS, ADF retries) almost always provide **at-least-once** delivery, meaning network timeouts or worker restarts can produce duplicate records. True **end-to-end idempotency** is achieved not by relying on the transport alone, but by assigning deterministic **idempotency keys** (event IDs/composite keys) and using atomic **deduplication/`MERGE`** at the sink (Delta Lake, Iceberg, BigQuery).

Detailed answer:
1. **At-least-once:** Transport guarantees no data loss, but duplicates can occur on retry.
2. **Exactly-once:** Only possible within tightly coupled, transactional boundaries (e.g., Kafka Streams `read_committed` + transactional sink, or Delta Lake/Iceberg ACID commits with checkpointed offsets).
3. **Achieving Idempotency in Batch & Streaming:**
   - **Batch:** Partition-level `REPLACE WHERE` / `INSERT OVERWRITE` for full-partition reloads, or `MERGE INTO` on a deterministic primary key + `event_timestamp`.
   - **Streaming:** Spark Structured Streaming tracks offsets in a checkpoint directory and pairs them with Delta/Iceberg transaction logs (`txn` metadata) so replayed micro-batches are ignored or merged cleanly.

How AI can speed this up (and what a human must check):
- AI can write idempotent `MERGE INTO` SQL statements with `ROW_NUMBER()` deduplication CTEs.
- A human must verify what the true business primary key is (e.g., `order_id` + `updated_at` vs `event_id`) and ensure that `MERGE` doesn't accidentally overwrite newer records with older replayed records.

Trade-offs and when NOT to use it:
- Do not use `MERGE` on massive append-only event tables (e.g., billions of raw clickstream events/day) without partitioning/Z-Ordering/Liquid Clustering, as `MERGE` requires scanning target files to check for matches. Instead, append to Bronze and deduplicate in Silver using a rolling time window.

Azure / GCP / AWS equivalents (say where they are not equivalent):
- Azure: Event Hubs / ADF + Delta Lake `MERGE` / `REPLACE WHERE`.
- GCP: Pub/Sub (at-least-once, with optional exactly-once delivery within a region) + Dataflow + BigQuery Storage Write API.
- AWS: Kinesis / SQS (Standard = at-least-once; FIFO = exactly-once processing within 5-min deduplication window) + Glue/EMR + Iceberg `MERGE`.

Likely follow-up question:
If a Bronze table receives duplicate events from at-least-once delivery, should you deduplicate in Bronze or Silver?

Design judgement:
Keep Bronze as an immutable, append-only audit log (including duplicates if they arrived) for replayability, and perform deterministic deduplication when promoting from Bronze to Silver.

Source: https://learn.microsoft.com/en-us/azure/databricks/delta/merge
Verified: 2026-12-28

---

### Q8. How do you design a secure, private-network ingestion landing zone for hybrid and multi-cloud data?

Short answer (30 seconds):
Route on-premises traffic over **ExpressRoute / Cloud Interconnect / Direct Connect** (or VPN) with **Private Link / Private Service Connect / VPC Endpoints** so data never traverses the public internet. Land raw data in a dedicated **Ingestion/Landing Zone** storage account with strict RBAC, encryption (CMK), and automated malware/DLP scanning before promoting it to the Bronze/Raw zone.

Detailed answer:
1. **Network Isolation:** Disable public network access on ADLS Gen2 / GCS / S3 buckets. Use Private Endpoints (Azure), Private Service Connect (GCP), or Gateway/Interface VPC Endpoints (AWS) with Private DNS.
2. **Landing Zone vs. Bronze:** External vendors or SFTP/partner drops land in an isolated **Landing Zone** (short retention, e.g., 7–14 days). Automated validation (schema check, virus scan, PII classification) promotes valid files to **Bronze**.
3. **Identity:** Use Managed Identities (Azure), Service Accounts with Workload Identity (GCP), or IAM Roles (AWS)—never static storage account keys or long-lived SAS tokens.

How AI can speed this up (and what a human must check):
- AI can generate Terraform/Bicep modules for Private Endpoints, Private DNS zones, and storage firewall rules.
- A human must verify DNS forwarding between on-premises DNS and cloud Private DNS zones, check IPCIDR overlap, and test that data exfiltration controls (e.g., Azure Storage Resource Instance rules or VPC Service Controls) don't block legitimate orchestrators.

Trade-offs and when NOT to use it:
- Do not over-engineer ExpressRoute + Private Link for non-sensitive, public open-data ingestion (e.g., public weather/census APIs) where HTTPS + TLS 1.3 is sufficient.

Azure / GCP / AWS equivalents (say where they are not equivalent):
- Azure: ExpressRoute + Private Link + ADLS Gen2 + Managed Identity.
- GCP: Cloud Interconnect + Private Service Connect + VPC Service Controls + GCS + Workload Identity.
- AWS: AWS Direct Connect + VPC Endpoints (S3 Gateway Endpoint) + S3 + IAM Roles.

Likely follow-up question:
What is the difference between an S3 Gateway Endpoint and an S3 Interface Endpoint (PrivateLink) on AWS, and when do you need the Interface Endpoint?

Design judgement:
Use an S3 Gateway Endpoint (free) for traffic originating inside the AWS VPC. Use an S3 Interface Endpoint (paid per hour/GB) when on-premises servers over Direct Connect/VPN need to reach S3 via a private IP.

Source: https://learn.microsoft.com/en-us/azure/storage/common/storage-private-endpoints
Verified: 2026-12-28
