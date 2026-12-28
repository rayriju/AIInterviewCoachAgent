# Visual Study Sheet: Core Topic 1 — Ingestion and Orchestration

> **CHECK:** Source URLs and specific numeric limits in this file are marked `Unconfirmed` in the source pack. Verify primary docs before citing.

---

### Q1. Ingestion vs Orchestration
```mermaid
flowchart LR
  A["Source Systems"] --> B["Ingestion: Move Data"]
  B --> C["ADLS Gen2 / OneLake"]
  D["Orchestration: Control Plane"] -. "Schedules & Retries" .-> B
```
![Q1 diagram](images/2-core-topic-Q1.png)
Remember: Ingestion moves data; orchestration coordinates when, in what order, and how jobs retry.
Common mistake: Running heavy Spark/Pandas transforms directly inside an orchestrator worker node.

---

### Q2. ETL vs ELT in Modern Lakehouses
```mermaid
flowchart LR
  A["Raw Source"] --> B["ETL: Transform First"]
  B --> C["Target Warehouse"]
  A --> D["ELT: Land Raw in ADLS"]
  D --> E["Transform in Spark / SQL"]
```
![Q2 diagram](images/2-core-topic-Q2.png)
Remember: Lakehouses favour ELT so raw data stays replayable when business rules change.
Common mistake: Dumping unmasked regulated PII into broad-access Bronze storage without redaction.

---

### Q3. Full Load vs Incremental Watermark vs CDC
```mermaid
flowchart TD
  A["Extraction Pattern (CHECK)"] --> B["Full Load: Tiny Tables"]
  A --> C["Watermark: updated_at + Overlap"]
  A --> D["CDC: Transaction Log"]
```
![Q3 diagram](images/2-core-topic-Q3.png)
Remember: CDC captures inserts, updates, and hard deletes with minimal load on OLTP databases.
Common mistake: Polling `updated_at > @last_run` without an overlap window, skipping in-flight commits.

---

### Q4. Idempotency in Data Ingestion
```mermaid
flowchart LR
  A["Retry / Backfill Run"] --> B["Overwrite Partition or MERGE"]
  B --> C["Check updated_at Guard"]
  C --> D["Same Final Table State"]
```
![Q4 diagram](images/2-core-topic-Q4.png)
Remember: Running a pipeline once or ten times must produce the exact same final table state.
Common mistake: Using `MERGE` without a timestamp guard, letting replayed old events overwrite newer state.

---

### Q5. Metadata-Driven Ingestion Framework
```mermaid
flowchart LR
  A["Control Table Config"] --> B["1 Generic Pipeline"]
  B --> C["ForEach Table Loop"]
  C --> D["Dynamic Copy to Bronze"]
```
![Q5 diagram](images/2-core-topic-Q5.png)
Remember: A metadata-driven framework onboards new tables with 1 config row instead of new pipelines.
Common mistake: Building a complex custom framework for 5–10 tables when managed Mirroring suffices.

---

### Q6. ADF Integration Runtimes vs Fabric
```mermaid
flowchart TD
  A["ADF Integration Runtimes"] --> B["Azure IR: Cloud + Managed VNet"]
  A --> C["SHIR: Private On-Prem / VNet"]
  A --> D["Azure-SSIS IR: Lift & Shift"]
```
![Q6 diagram](images/2-core-topic-Q6.png)
Remember: SHIR reaches private networks (use 2+ nodes for HA); Fabric uses Data Gateways instead.
Common mistake: Putting SHIR inside an ADF Managed VNet or routing cloud-to-cloud copies through on-prem SHIR.

---

### Q7. Batch vs Micro-Batch vs Real-Time Streaming
```mermaid
flowchart TD
  A["Action Latency Needed?"] --> B["Daily / Hourly: Batch"]
  A --> C["1-10 Min: Micro-Batch"]
  A --> D["Sub-Second Auto Action: Streaming"]
```
![Q7 diagram](images/2-core-topic-Q7.png)
Remember: Match ingestion mode to automated action latency, not hype—micro-batch covers most near-real-time needs.
Common mistake: Paying 24x7 streaming costs for a dashboard that humans only read once a morning.

---

### Q8. Core Orchestration Trigger Types
```mermaid
flowchart TD
  A["Trigger Types"] --> B["Schedule: Cron Clock"]
  A --> C["Tumbling Window: Fixed Slices"]
  A --> D["Event / Storage: File Lands"]
  A --> E["Data-Aware: Upstream Asset"]
```
![Q8 diagram](images/2-core-topic-Q8.png)
Remember: Tumbling windows and data-aware triggers pass exact slice boundaries for safe backfills.
Common mistake: Using `datetime.now()` in SQL instead of the trigger window start/end, breaking backfills.

---

### Q9. Ingesting Millions of Small Files
```mermaid
flowchart LR
  A["New Blob Event"] --> B["Event Grid + Queue"]
  B --> C["Auto Loader Notification Mode"]
  C --> D["Delta OPTIMIZE Compaction"]
```
![Q9 diagram](images/2-core-topic-Q9.png)
Remember: Use file-notification mode instead of `LIST` scans, then compact tiny files into 128–512 MB Parquet.
Common mistake: Skipping dead-letter queues or periodic reconciliation sweeps when notifications expire.

---

### Q10. Resilient REST API Ingestion
```mermaid
flowchart LR
  A["Cursor Pagination"] --> B["Backoff + Jitter on 429"]
  B --> C["Key Vault Token Refresh"]
  C --> D["Raw JSON to Bronze"]
```
![Q10 diagram](images/2-core-topic-Q10.png)
Remember: Use cursor pagination, exponential backoff with jitter, and raw JSON landing with per-page checkpoints.
Common mistake: Using `OFFSET` pagination on live APIs or writing infinite `while next_url` loops without caps.

---

### Q11. Four Strategies for Schema Drift
```mermaid
flowchart TD
  A["Schema Drift Strategy"] --> B["Fail Fast: Strict Contract"]
  A --> C["mergeSchema: Add Nullable"]
  A --> D["_rescued_data: JSON Column"]
  A --> E["Raw Bronze -> Typed Silver"]
```
![Q11 diagram](images/2-core-topic-Q11.png)
Remember: Land flexibly in Bronze (with alerts) and enforce strict data contracts at Silver/Gold.
Common mistake: Silently rescuing or merging renamed columns without alerting, leaving Gold metrics `NULL`.

---

### Q12. Dead-Letter Queue (DLQ) & Safe Replay
```mermaid
flowchart LR
  A["Bad Row + Threshold Check"] --> B["Quarantine Table + Reason"]
  B --> C["Fix Upstream / Parser"]
  C --> D["Idempotent MERGE Replay"]
```
![Q12 diagram](images/2-core-topic-Q12.png)
Remember: Quarantine bad rows with full error metadata, halt if error % spikes, and replay idempotently.
Common mistake: Letting DLQs become unmonitored graveyards or forgetting GDPR deletes inside quarantine tables.

---

### Q13. Late-Arriving & Out-of-Order Data
```mermaid
flowchart LR
  A["Separate event_time vs ingestion_time"] --> B["Streaming Watermark"]
  B --> C["Drop Ultra-Late from State"]
  C --> D["Batch Lookback Reconciliation"]
```
![Q13 diagram](images/2-core-topic-Q13.png)
Remember: Keep streaming watermarks bounded and let batch lookback sweeps absorb ultra-late tail records.
Common mistake: Holding streaming state open for 30 days (OOM) or overwriting closed financial ledgers.

---

### Q14. ADF/Fabric vs Airflow 3 vs Dagster vs Step Functions
```mermaid
flowchart TD
  A["Choose Orchestrator"] --> B["Azure Low-Code: ADF / Fabric"]
  A --> C["Portable Python Assets: Airflow 3 / Dagster"]
  A --> D["Millisecond Events: Step Functions"]
```
![Q14 diagram](images/2-core-topic-Q14.png)
Remember: Airflow 3 adds `@asset` scheduling and a Task Execution API so workers don't touch the metadata DB.
Common mistake: Using Airflow for sub-second microservice orchestration or mixing Airflow 2 syntax into Airflow 3.

---

### Q15. Secrets, Auth & Least Privilege
```mermaid
flowchart TD
  A["Auth Hierarchy"] --> B["1. Managed Identity (Best)"]
  B --> C["2. Short-Lived Tokens / mTLS"]
  C --> D["3. Key Vault Rotated Secrets"]
```
![Q15 diagram](images/2-core-topic-Q15.png)
Remember: Prefer passwordless Managed Identities; keep any legacy secrets in Key Vault, never in Git or logs.
Common mistake: Sharing one over-privileged service principal across all domains or logging URL query-string keys.

---

### Q16. Ingesting Legacy On-Prem DBs & SFTP Safely
```mermaid
flowchart LR
  A["Read Replica / CDC"] --> B["ExpressRoute + SHIR"]
  C["SFTP .tmp -> Rename"] --> D["Manifest + Checksum"]
  B --> E["Off-Peak Capped Load"]
  D --> E
```
![Q16 diagram](images/2-core-topic-Q16.png)
Remember: Protect OLTP primaries with replicas/CDC, private links, and atomic `.tmp` renames or `_SUCCESS` manifests.
Common mistake: Launching 20 parallel `ForEach` table copies against a live primary during peak business hours.

---

### Q17. Push vs Pull vs Hybrid Ingestion
```mermaid
flowchart LR
  A["Push: Webhook -> Event Hubs"] --> B["Durable Lakehouse"]
  C["Pull: Nightly API Diff"] --> B
```
![Q17 diagram](images/2-core-topic-Q17.png)
Remember: Combine fast push webhooks (buffered in Event Hubs) with a nightly pull sweep to catch dropped events.
Common mistake: Exposing public push webhooks directly to a database without queue buffering or HMAC/JWT auth.

---

### Q18. Unstructured & Multimodal Ingestion for GenAI/RAG
```mermaid
flowchart LR
  A["PDFs + SHA-256 Hash"] --> B["Layout / OCR Extract"]
  B --> C["Semantic Chunk + ACLs"]
  C --> D["Embed to Foundry IQ"]
```
![Q18 diagram](images/2-core-topic-Q18.png)
Remember: Hash files to skip unchanged PDFs, preserve table layout, and capture document ACLs for retrieval.
Common mistake: Re-embedding unchanged docs nightly or leaving deleted docs as zombie chunks in the vector index.

---

### Q19. Transactional Outbox Pattern (No Dual Writes)
```mermaid
flowchart LR
  A["Single DB Transaction"] --> B["Write Business + Outbox Row"]
  B --> C["CDC Relay (Debezium)"]
  C --> D["Event Hubs + event_id Dedup"]
```
![Q19 diagram](images/2-core-topic-Q19.png)
Remember: Write business state and the outbox event in one atomic DB transaction, then relay via CDC.
Common mistake: Writing to DB and Kafka separately (dual write) or forgetting to prune old outbox rows.

---

### Q20. Log-Based CDC vs Trigger CDC vs Snapshot Diff
```mermaid
flowchart TD
  A["CDC Method"] --> B["Log-Based: Low Impact + Full History"]
  A --> C["Trigger-Based: Slows OLTP Writes"]
  A --> D["Snapshot Diff: High I/O, Misses Mid-States"]
```
![Q20 diagram](images/2-core-topic-Q20.png)
Remember: Log-based CDC captures full state transitions with minimal OLTP impact.
Common mistake: Letting a stalled CDC replication slot fill up the production database's WAL/transaction-log disk.

---

### Q21. Petabyte-Scale Historical Backfills
```mermaid
flowchart LR
  A["Separate Compute Pool"] --> B["Slice by Date Partition"]
  B --> C["Reprocess Immutable Bronze"]
  C --> D["Atomic Swap + GDPR Check"]
```
![Q21 diagram](images/2-core-topic-Q21.png)
Remember: Isolate backfills from live SLAs, chunk by partition, and reprocess from Bronze—never re-query OLTP.
Common mistake: Resurrecting GDPR-deleted PII by replaying old Bronze snapshots without re-applying the deletion ledger.

---

### Q22. CI/CD & Testing for Ingestion Platforms
```mermaid
flowchart LR
  A["Git PR + Parameterised Config"] --> B["Unit + Contract Tests"]
  B --> C["DABs / ADF npm / Fabric Deploy"]
  C --> D["Test -> Prod"]
```
![Q22 diagram](images/2-core-topic-Q22.png)
Remember: Parameterise all environment values and deploy via automated CI/CD (DABs, ADF npm tool, Fabric pipelines).
Common mistake: Clicking manual "Publish" in ADF Studio or copying unmasked Prod PII into Dev for testing.

---

### Q23. Data Contracts, OpenLineage & 5 Pillars
```mermaid
flowchart TD
  A["Data Contract + OpenLineage"] --> B["Freshness & Volume"]
  A --> C["Schema & Distribution"]
  A --> D["Downstream Lineage Impact"]
```
![Q23 diagram](images/2-core-topic-Q23.png)
Remember: A green "Succeeded" job can still output 0 rows—monitor freshness, volume, schema, distribution, and lineage.
Common mistake: Writing data contracts in a wiki without CI/CD or runtime enforcement.

---

### Q24. Private Networking & Exfiltration Protection
```mermaid
flowchart LR
  A["On-Prem ExpressRoute"] --> B["Private Endpoint + DNS"]
  B --> C["No Public Inbound"]
  C --> D["Outbound Access Protection"]
```
![Q24 diagram](images/2-core-topic-Q24.png)
Remember: Block both public inbound access *and* outbound exfiltration paths (Fabric OAP, VPC-SC, firewall allowlists).
Common mistake: Disabling public inbound access on ADLS Gen2 while leaving outbound internet writes open from notebooks.

---

### Q25. Hard Deletes & GDPR / DPDP Erasure
```mermaid
flowchart LR
  A["Deletion Ledger"] --> B["Delete Bronze/Silver/Gold/RAG"]
  B --> C["VACUUM / Expire Snapshots"]
  D["Crypto-Shredding"] -. "Delete Per-User Key" .-> B
```
![Q25 diagram](images/2-core-topic-Q25.png)
Remember: Propagate deletes everywhere—including DLQs, vector indexes, and time travel—then `VACUUM` old files.
Common mistake: Running `DELETE` on Gold only while leaving PII in Bronze, Delta history, and RAG chunks.

---

### Q26. Parallelism, Throttling & Backpressure
```mermaid
flowchart LR
  A["Per-Source Concurrency Cap"] --> B["Bounded Streaming Batch"]
  B --> C["Separate Tier-1 CU Pool"]
  C --> D["Protect OLTP & BI"]
```
![Q26 diagram](images/2-core-topic-Q26.png)
Remember: Cap concurrency per source system and isolate Tier-1 workloads so backfills don't throttle live BI or OLTP.
Common mistake: Running 50 parallel `ForEach` table copies against one small SQL Server.

---

### Q27. Orchestrating Mixed Engines Without Split-Brain
```mermaid
flowchart TD
  A["Single Top Control Plane"] --> B["ADF / Airflow 3 / Lakeflow"]
  B --> C["Trigger dbt / Spark"]
  C --> D["Callback -> BI Refresh"]
```
![Q27 diagram](images/2-core-topic-Q27.png)
Remember: Use one primary control plane with event/asset callbacks—never chain independent cron jobs by guessing times.
Common mistake: Setting "magic clock offsets" (02:00 ingest, 02:30 Spark, 03:00 BI) that silently serve stale data.

---

### Q28. Multi-Tenant SaaS Ingestion & Orchestration
```mermaid
flowchart TD
  A["Tenant Metadata Dispatcher"] --> B["Per-Tenant Rate Limits"]
  B --> C["Silo: Dedicated Storage/KMS"]
  B --> D["Pool: tenant_id + RLS"]
```
![Q28 diagram](images/2-core-topic-Q28.png)
Remember: Isolate per-tenant watermarks/DLQs and enforce fair-scheduling queues so one giant tenant never starves others.
Common mistake: Cross-tenant data leakage in shared RAG vector indexes, caches, or DLQ tables.

---

### Q29. Zero-Copy Shortcuts vs Physical Ingestion
```mermaid
flowchart TD
  A["Copy or Zero-Copy?"] --> B["Zero-Copy: Open Format + Low Scan"]
  A --> C["Physical Copy: High-QPS BI / Cross-Cloud"]
  A --> D["Physical Copy: Audit History Needed"]
```
![Q29 diagram](images/2-core-topic-Q29.png)
Remember: Use OneLake Shortcuts / federation for open formats, but materialize locally for hot BI or cross-cloud egress.
Common mistake: Running high-concurrency cross-cloud DirectQuery over shortcuts and triggering huge egress bills.

---

### Q30. Disaster Recovery & Regional Failover
```mermaid
flowchart LR
  A["IaC Compute in Region 2"] --> B["Replicate Watermarks + Bronze"]
  B --> C["Single Active Scheduler Lock"]
  C --> D["Tested Failover Drill"]
```
![Q30 diagram](images/2-core-topic-Q30.png)
Remember: Replicate watermarks/state alongside data, and never leave both primary and secondary schedulers active.
Common mistake: Assuming Event Hubs Geo-DR replicates in-flight messages (it only replicates metadata!).

---

### Q31. FinOps Cost Optimization for Ingestion
```mermaid
flowchart TD
  A["Top 5 Cost Killers"] --> B["Always-On Idle Compute"]
  A --> C["Full Loads vs CDC"]
  A --> D["Cross-Region Egress / Small Files"]
  A --> E["Re-Embedding Unchanged Docs"]
```
![Q31 diagram](images/2-core-topic-Q31.png)
Remember: Switch continuous streaming to `availableNow` micro-batch where 15-min freshness works, and kill zombie tables.
Common mistake: Spending weeks micro-optimizing a \$40/month job instead of fixing the top 10% spend drivers.

---

### Q32. Build vs Buy (Managed SaaS vs Native vs Custom)
```mermaid
flowchart TD
  A["Ingestion Tool Choice"] --> B["Managed SaaS: Standard CRMs"]
  A --> C["Cloud Native: DB CDC / Mirroring"]
  A --> D["Custom Code: Niche APIs / High MAR"]
```
![Q32 diagram](images/2-core-topic-Q32.png)
Remember: Buy/use native for commodity sources; build custom only for niche APIs, strict residency, or runaway MAR costs.
Common mistake: Underestimating year 2–3 maintenance of custom connectors or ignoring MAR cost explosions on noisy tables.
