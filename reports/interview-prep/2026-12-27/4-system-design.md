# Full System Design Cases: Ingestion and Orchestration (3 Cases)

> **Date:** 2026-12-27 | **Topic:** 1. Ingestion and orchestration
> **Verification note (`Unconfirmed`):** External URLs, exact throughput limits, and regional prices are marked **Unconfirmed** pending direct browser verification. All preview/beta features are labelled explicitly. No public interview-report pages were opened directly, so `Reported interview company:` is `None found`.

---

## Case 1: Global Enterprise Hybrid Ingestion & Orchestration Hub

### Q:
Design an enterprise data ingestion and orchestration platform for a global manufacturer running **on-prem Oracle & SQL Server ERPs (500+ tables, largest 8 TB)**, **40 SaaS APIs (Salesforce, SAP, ServiceNow, custom REST)**, **partner SFTP drops (daily CSV/ZIP)**, and **factory IoT telemetry (100k events/sec)** across **EU and North America**. Requirements: **strict data residency (EU stays in EU)**, **no public DB access**, **<5 min freshness for ERP & IoT**, **daily batch for SFTP/SaaS**, **zero mixed-day BI refreshes**, **Tier-1 DR**, and predictable FinOps cost.

### Short answer (what I say in the first 30 seconds):
Deploy **two regional landing-zone hubs** (EU + North America—**strict residency boundary, metadata federated later**) built on a **metadata-driven ingestion architecture** with **one primary control plane per region** (**Databricks Lakeflow / Airflow 3** or **ADF + Lakeflow**). Use the *right ingestion lane for each source*: **log-based CDC** (Lakeflow Connect / Mirroring) for ERP, **Event Hubs → Spark Structured Streaming** for IoT, **metadata-driven `dlt`/ADF/managed SaaS connectors** for APIs, and **Blob SFTP + Event Grid → Queue → Auto Loader** for partner files—all landing into **Unity Catalog Delta / OneLake** with reconciliation gates, private networking, and zero-trust identities.

### Text Architecture Diagram

```text
  [EU On-Prem / Factory]              [SaaS APIs]               [Partners]
  +---------------------+       +--------------------+      +--------------+
  | Oracle / SQL Server |       | Salesforce / SAP / |      | Daily CSV /  |
  | ERP (500+ tables)   |       | Custom REST (40)   |      | ZIP + SHA256 |
  +----------+----------+       +---------+----------+      |  Manifest    |
             |                            |                 +------+-------+
    ExpressRoute (Private)         HTTPS via Allowlist             | SFTP (mTLS/SSH)
             |                        Egress Proxy                 v
  +----------v----------+       +---------v----------+      +------+-------+
  | 2-node HA SHIR /    |       | Managed Connectors |      | ADLS Gen2    |
  | VNet Gateway +      |       | OR Container Apps  |      | SFTP Landing |
  | Log CDC (LogMiner)  |       | (dlt + Vault OAuth |      +------+-------+
  +----------+----------+       |  + 429 Backoff)    |             | BlobCreated
             |                  +---------+----------+             v
             |     [Factory IoT]          |                 +------+-------+
             |     100k evt/s MQTT        |                 | Event Grid ->|
             |            |               |                 | Storage Queue|
             |     +------v------+        |                 +------+-------+
             |     | Azure IoT / |        |                        |
             |     | Event Hubs  |        |                        v
             |     +------+------+        |                 +------+-------+
             |            |               |                 | Auto Loader  |
             |     Spark Streaming        |                 | (availableNow|
             |     (watermark +           |                 | + _rescued)  |
             |      quarantine)           |                 +------+-------+
             v            v               v                        v
  +------------------------------------------------------------------------+
  |   REGIONAL ADLS GEN2 / ONELAKE (EU Region; mirrored stack in NA)       |
  |   [Bronze: Immutable Raw Delta] -> [Quarantine/DLQ Table + Alerts]     |
  |            |  (Data Contracts + DQ Gate + Recon vs Source!)            |
  |            v                                                           |
  |   [Silver: Idempotent MERGE, Dedup, SCD2, PII Masked/Tagged, Liquid]   |
  |            |  (AND Asset Gate: erp & saas & fx_rates ready)            |
  |            v                                                           |
  |   [Gold: Star Schema / Data Products] ---> Power BI Direct Lake / API  |
  +------------------------------------------------------------------------+
        ^                     ^                        ^
        |                     |                        |
  +-----+----------+  +-------+----------+  +----------+-------------------+
  | Control Plane  |  | Governance & Sec |  | Observability & DR           |
  | Single Top-Lvl |  | Unity Catalog +  |  | OpenLineage -> Purview       |
  | Orchestrator + |  | Microsoft Purview|  | Lakewatch -> Teams/PagerDuty |
  | Metadata DB    |  | Entra Managed ID |  | Key Vault + Private Link/OAP |
  | (control tbls, |  | Key Vault + CMK  |  | Secondary EU Region (ZRS/GRS |
  | watermarks,    |  | (EU != NA keys!) |  | + Deep Clone + Fencing Lock) |
  | per-src caps)  |  +------------------+  +------------------------------+
  +----------------+
```

### Detailed answer:
1. **Residency & Isolation Boundary:** Stand up **physically separate EU (e.g., West Europe / North Europe pair) and NA (e.g., East US 2 / Central US pair)** data planes—no raw EU customer/employee PII ever crosses into NA. Global executive KPIs pull **anonymized Gold aggregates only** (tiny row counts, low egress).
2. **Four Purpose-Built Ingestion Lanes (don't force one hammer on everything!):**
   - *ERP Lane (CDC):* Seed large tables (8 TB) from **standby replica / Data Box** capturing exact SCN/LSN; then switch to **Lakeflow Connect Oracle/SQL CDC** (Oracle LogMiner GA Dec 2026) or **Fabric Mirroring** with archive-log retention monitoring (>2× outage buffer).
   - *SaaS Lane:* Use **managed connectors** (Fivetran/Lakeflow SaaS) for commodities (Salesforce/ServiceNow) where MAR cost is sane; use **metadata-driven Python `dlt` on Azure Container Apps** for custom REST APIs (cursor pagination, `429` exponential backoff + jitter, OAuth token broker, per-source semaphore).
   - *Partner SFTP Lane:* **ADLS Gen2 native SFTP** with SSH keys + manifest validation (SHA-256 + row count) → **Event Grid → Queue → Auto Loader** (`rescue` schema mode, batched every 15 min via `availableNow=True`—zero `LIST` storms!).
   - *IoT Lane:* **Azure IoT Hub / Event Hubs** (partitioned by `device_id`) → **Spark Structured Streaming** (event-time watermark, side-output quarantine for malformed firmware JSON, auto-compaction/Liquid Clustering).
3. **Single Control Plane & Data-Ready Handoffs:**
   - Control DB stores `entity_config`, `watermark_state`, `source_concurrency_cap`, `sla_tier`, `pii_classification`.
   - **AND-gate asset scheduling** prevents mixed-day BI (`erp_ready & saas_ready & fx_ready` → refresh Gold & Power BI Enhanced Refresh API).
   - Heavy historical backfills run on a **separate compute pool / Fabric ETL capacity** (never sharing interactive BI CUs!).
4. **Security & Networking:**
   - Zero public access on Storage/DB/Key Vault; **Private Endpoints + Private DNS**; **SHIR (2+ node HA in peered customer VNet)** for ExpressRoute ERP traffic; **Outbound Access Protection (OAP)** + FQDN allowlist proxy for approved SaaS endpoints only.
   - **Managed Identities** everywhere cloud-side; Key Vault secret refs for legacy Oracle/SFTP/SaaS keys.
5. **Reliability, Deletes & DR:**
   - Every Silver write uses **idempotent `MERGE` with `source_ts >= target_ts` guard** + explicit CDC tombstone deletes + **deletion ledger** (so EU GDPR erasure survives Bronze backfills!).
   - **Recon gate:** Automated row-count + financial-sum checks run *before* Gold publish.
   - **Tier-1 DR:** Secondary paired region inside the **same residency zone** (`EU→EU`, `NA→NA`), Delta **Deep Clone** + replicated control DB, active-passive **orchestrator fencing lock** (never dual-running crons!), conservative **CDC rewind overlap** on failover, tested via semi-annual Game Days.
6. **Observability & FinOps:**
   - **OpenLineage → Microsoft Purview**; **Lakewatch** run-stats (rows, bytes, write trends, parsed counts) routed to **Teams** (warnings) / **PagerDuty** (Tier-1 SLA breach or archive-log >75%).
   - Cost tags per `domain` / `lane` / `source_system`; quarterly zombie-table cleanup; `availableNow=True` micro-batch wherever 15-min freshness suffices instead of 24×7 streaming clusters.

### How AI can speed this up:
- *Speed up:* Auto-generate `entity_config` rows for 500 ERP tables from `INFORMATION_SCHEMA`, draft OpenAPI/`dlt` REST extractors, convert Oracle DDL types (catching `DATE` time-truncation traps!), generate reconciliation SQL, and cluster quarantine JSON errors.
- *Human check:* DBAs verify LogMiner/CDC redo impact & archive-log sizing; Network/InfoSec approve ExpressRoute, Private DNS, OAP allowlists, and EU residency boundaries; Finance signs off reconciliation tolerances and DR RPO/RTO budget.
- *Risks:* AI generating unthrottled 500-table parallel loads (crashing ERP), forgetting EU/NA cross-region data residency in failover configs, or hardcoding `updated_at` without delete/overlap logic.

### Trade-offs and when NOT to use it:
- **Complexity vs scale:** Overkill for a startup with 10 cloud tables—use a single Fabric workspace + Mirroring or Fivetran + BigQuery instead!
- **Dual-region residency hubs cost ~2× baseline infra** for control plane & DR, accepted strictly because of EU/NA legal mandates and Tier-1 SLA.
- **Mirroring vs Shortcuts vs Lakeflow CDC:** Check exact license/Fabric CU competition before consolidating 500+ ERP tables + BI onto one capacity.

### Azure / GCP / AWS equivalent services (say where they are not equivalent):
- **Azure:** ExpressRoute, SHIR (note: **not** inside ADF Managed VNet), Event Hubs / IoT Hub, ADF + Databricks Lakeflow Connect / Auto Loader / Jobs, Unity Catalog + Purview, OneLake/ADLS Gen2, Fabric Direct Lake.
- **GCP:** Cloud Interconnect, **Datastream** (Oracle/SQL/MySQL/Postgres CDC), **Pub/Sub → Dataflow**, **Storage Transfer / GCS Pub/Sub notifications**, **Cloud Composer (Airflow 3)**, **BigQuery + Knowledge Catalog** (VPC-SC provides stronger native exfiltration perimeter than standard subnet rules!).
- **AWS:** Direct Connect, **AWS DMS** (lands files to S3; needs separate Iceberg/Delta apply job unlike Lakeflow integrated CDC), **Kinesis/MSK + Flink** (or **S3 Tables `PutRows`** for simple HTTP row push), **AWS Transfer Family** (managed SFTP on S3), **MWAA (Airflow 3) / Step Functions**, **Glue Data Catalog + AWS Context**, **Redshift / Athena**.

### Likely follow-up question:
How do you handle **global customer ID matching and anonymized cross-region KPIs** between the EU hub and NA hub without violating EU data residency?

### Source link:
- Unconfirmed — `site:learn.microsoft.com/en-us/azure/architecture/analytics/architecture/enterprise-data-analytics` & `site:learn.microsoft.com/en-us/azure/databricks/ingestion/lakeflow-connect/`
### Reported interview company: None found


---

## Case 2: Enterprise Multi-Tenant Unstructured + Structured GenAI / RAG Ingestion Platform

### Q:
Design an incremental ingestion and orchestration pipeline that feeds a **multi-tenant enterprise AI copilot (RAG + agent triage)** across **50,000 SharePoint/Confluence policy PDFs (many scanned with complex tables), 2M SQL support tickets, and daily policy updates/deletions**. Requirements: **strict tenant & user ACL enforcement** (no unauthorized document leakage!), **updates & deletes reflected within 15 minutes**, **cost-controlled re-embedding** (never re-embed unchanged PDFs), **model-swap safety** (survive 60-day model retirements!), and **automated retrieval quality gating**.

### Short answer (what I say in the first 30 seconds):
Build an **event-driven, content-hash-gated incremental RAG pipeline** separate from your real-time query path. Track **two independent signals** per document: **`content_hash`** (only re-OCR/re-chunk/re-embed when bytes change!) and **`acl_hash`** (when SharePoint permissions change, update *only* ACL metadata in seconds—zero re-embedding!). Orchestrate layout-aware extraction, semantic chunking, **batch async AI classification (`ai_decide` / Foundry Batch)**, versioned embeddings, and **soft-delete + hard-purge tombstones** into **Foundry IQ (formerly Azure AI Search)**—plus optional native **`VECTOR`** storage in **Azure SQL** for ticket-joined OLTP queries—gated by an automated **golden-set eval** before switching embedding or extraction models.

### Text Architecture Diagram

```text
  [SharePoint / Confluence]             [SQL Support Tickets (2M)]
  PDFs, DOCX, Scanned Images            (OLTP + RBAC + Status)
            |                                       |
   Graph Delta API / Webhook              CDC / Lakeflow Connect
   (content changes + ACLs +              (incl. hard deletes!)
    DELETE events!)                                 |
            v                                       v
  +---------+---------------------------------------+------------------+
  |           CHANGE GATE & ORCHESTRATION (Airflow 3 / Lakeflow)       |
  |  Event Bus (Event Hubs / Service Bus) + Per-Tenant Fair Queues     |
  |                                                                    |
  |  Metadata State Table (per doc_id, tenant_id):                     |
  |   [content_hash | acl_hash | parser_ver | embed_model_ver | status]|
  +----+------------------------+------------------------+-------------+
       |                        |                        |
   content changed          ONLY ACL changed         DELETED doc
   (or new doc)             (fast metadata path!)    (tombstone!)
       v                        |                        |
  +----+---------------------+  |                        |
  | 1. Malware & PII Scan +  |  |                        |
  |    Prompt-Injection Flag |  |                        |
  | 2. Layout OCR Parsing    |  |                        |
  |    (Doc Intel / ai_parse)|  |                        |
  | 3. Semantic + Table      |  |                        |
  |    Chunking (parent/chd) |  |                        |
  | 4. Async LLM Tagging     |  |                        |
  |    (ai_decide/ai_extract |  |                        |
  |     via Batch Async API) |  |                        |
  | 5. Model-Gateway Embed   |  |                        |
  |    (v2 float16/float32)  |  |                        |
  +----+---------------------+  |                        |
       |                        |                        |
       +------------+-----------+------------+-----------+
                    v                        v
  +-----------------+----------+   +---------+-------------------------+
  | Foundry IQ (Azure AI Search|   | Azure SQL DB (Native VECTOR v1/v2)|
  | Hybrid Index: BM25 + Vector|   | via tedious v20.6 / mssql-python  |
  | + Semantic Ranker + ACL    |   | (ticket-joined live SQL + vector) |
  | Filter (tenant_id, groups) |   +-----------------------------------+
  | *Blue/Green Index Swap!*   |
  +-----------------+----------+
                    ^
                    |  [Quarantine / DLQ: OCR fails, corrupt PDFs]
  +-----------------+--------------------------------------------------+
  | EVAL & GOVERNANCE GATE (before promoting new model/parser/index!)  |
  | Golden QA Set -> Recall@k, MRR, Citation Groundedness, ACL Leak    |
  | Test (Tenant A must get 0 docs from Tenant B / Restricted HR!)     |
  +--------------------------------------------------------------------+
```

### Detailed answer:
1. **Why Incremental Hashing Cuts 95%+ of Cost:**
   - Re-running OCR + embeddings on 50,000 PDFs nightly burns tens of thousands of dollars needlessly. Storing `content_hash` (SHA-256) ensures unchanged PDFs are skipped completely.
   - **Critical split path:** Storing `acl_hash` separately means when HR removes Finance's access to a 200-page PDF, you push a **tiny metadata-only update** to the index in **<1 minute** with **zero OCR or embedding bill!**
2. **Layout-Aware Extraction & Chunking (garbage in = garbage RAG):**
   - Route native digital files vs scanned/table-heavy PDFs to layout OCR (**Azure AI Document Intelligence** / Databricks `ai_parse_document`), keeping Markdown tables intact alongside `page_number`, `section_path`, `doc_id`, `tenant_id`, `effective_date`, and `acl_groups`.
   - Use **parent-child chunking**: embed small focused child chunks (high precision search) while returning the parent section/table to the LLM (full context!).
3. **Async Batch AI Enrichment (leveraging Dec 2026 updates):**
   - Use **Azure Databricks AI Functions Asynchronous API (GA Dec 2026, `/api/2.0/ai-functions/batches`, up to 50k requests/batch)** with `ai_decide` / `ai_classify` / `ai_extract` (or Microsoft Foundry Batch API) to tag policy category, expiry date, and urgency on incoming tickets/docs—avoiding fragile synchronous HTTP timeouts!
   - Route through a **Model Gateway / stable alias** (e.g., `embed-prod-v1`, `classifier-prod`)—never hardcode dated snapshots like `1017` inside 30 notebooks (lesson from **DeepSeek V4.1 Flash 1017 retirement notice Dec 22, 2026**!).
4. **Dual Serving Strategy (Know When to Pick Which!):**
   - **Foundry IQ (formerly Azure AI Search):** Primary index for 50k PDFs + hybrid BM25 keyword + vector + semantic reranking + pre-query **OData ACL security trimming** (`tenant_id eq X and search.in(allowed_groups, ...)`).
   - **Azure SQL DB native `VECTOR` (`tedious` v20.6.0 GA Dec 21 / `mssql-python` v1.20.0):** Optional serving path strictly for **ticket-joined transactional similarity** (e.g., "find 5 similar open tickets with exact customer SQL filters in 1 ACID query")—saving binary `float32`/`float16` without JSON serialization bloat!
5. **Deletion, GDPR & Prompt-Injection Defense:**
   - Capture SharePoint/Confluence **delete tombstones** AND run a **nightly manifest diff** (catches missed webhooks!)—delete *all* orphan chunks (`DELETE WHERE doc_id = X`) plus **quarantine/raw extraction caches** inside the 15-minute SLA (deletes take priority queue!).
   - Scan extracted text for **indirect prompt-injection patterns** ("ignore previous instructions…") and treat ALL retrieved chunk text as **untrusted data**, never system instructions!
6. **Zero-Downtime Model Migration (Blue/Green Indexing):**
   - Never mix vectors from `embed-model-A` and `embed-model-B` in the same index field! When upgrading models (or switching `float32` → `float16`), build **`index_v2` in shadow mode**, run the **golden eval set** (Recall@5, citation faithfulness, **ACL zero-leak security test**), then atomically flip the **index alias** from `v1` → `v2`!

### How AI can speed this up:
- *Speed up:* Layout OCR + `ai_parse_document` parse complex scanned tables; `ai_decide`/`ai_extract` auto-tag metadata/topics; LLM-as-a-judge helps score retrieval groundedness at scale on golden QA datasets.
- *Human check:* Humans must curate the golden QA benchmark (especially tricky multi-page tables/footnotes), audit **ACL trimming & cross-tenant leak tests**, review prompt-injection defences, and approve cutovers from `index_v1` → `index_v2`.
- *Risks:* **Zombie deleted chunks** leaking confidential or expired policies; **ACL drift** exposing executive HR docs to interns; **mixed embedding spaces** silently collapsing recall; **indirect prompt injection** from external vendor PDFs hijacking agent tool calls!

### Trade-offs and when NOT to use it:
- **Cost vs latency:** If users only query a small 500-PDF static handbook once a day, skip complex Event Grid + ACL-hash CDC infra—a simple nightly rebuild into **Foundry IQ** or **Bedrock Knowledge Bases** is 10× simpler.
- **Avoid duplicating vectors into *both* Foundry IQ and Azure SQL** unless you genuinely need SQL transactional joins on tickets—every extra index adds sync drift risk and cost.
- **`float16` (`v2`) halves vector storage/RAM**, yet verify recall drop on your exact domain benchmark before switching from `float32` (`v1`)!

### Azure / GCP / AWS equivalent services (say where they are not equivalent):
- **Azure:** SharePoint Graph Delta API + Event Hubs + Document Intelligence / `ai_parse_document` + Databricks Async AI Functions (`ai_decide`) + **Foundry IQ (formerly Azure AI Search)** + **Microsoft Foundry** + Azure SQL `VECTOR` (`tedious`/`mssql-python`).
- **GCP:** Drive/GCS Pub/Sub + **Document AI** + **Vertex AI Batch Prediction** + **AlloyDB / Cloud SQL `pgvector`** (note Dec 2026 **AlloyDB optimized AI functions GA** with proxy-model distillation for cheaper SQL classification!) + **Vertex AI Vector Search / Search**.
- **AWS:** S3/SharePoint connector + **Amazon Textract / Bedrock Data Automation** + **Bedrock Batch Inference** + **Bedrock Knowledge Bases** / **OpenSearch Serverless** / **Aurora `pgvector`** (note **Bedrock Knowledge Bases** handles managed S3 chunking/sync out of the box, though complex custom enterprise ACL-hash fast paths and multi-tenant isolation still need careful engineering!).

### Likely follow-up question:
A user belongs to 1,200 Entra ID nested security groups, and your search index ACL filter hits query-size/latency limits. How do you handle high-cardinality group trimming without dropping security?

### Source link:
- Unconfirmed — `site:learn.microsoft.com/en-us/azure/search/search-security-trimming-for-azure-search` (renamed to **Foundry IQ**) & Azure Databricks AI Functions Async API redirect from Part 1 Q3
### Reported interview company: None found


---

## Case 3: Near-Real-Time Cross-Cloud Payment & Financial Reconciliation Platform

### Q:
Design a **multi-cloud ingestion and orchestration platform** for a fintech whose **payment checkout microservices run on AWS** (50,000 TPS peak, webhook partners pushing settlements), while its **core risk/analytics lakehouse runs on Azure** (Databricks Unity Catalog + Fabric BI). Requirements: **zero lost or double-counted transactions** (dual-write proof!), **sub-second fraud decisioning inside AWS**, **~1-minute analytical visibility in Iceberg/Delta**, **exact daily triple-reconciliation** (App DB ↔ Payment Processor ↔ Lakehouse), **cross-cloud FinOps control**, and **multi-region failover safety**.

### Short answer (what I say in the first 30 seconds):
**Never dual-write to DB and stream, and never stream raw 50,000 TPS blindly over the public internet to Azure!** Use the **Transactional Outbox pattern** on AWS Aurora/RDS so every payment and event commits atomically. Keep **sub-second fraud scoring local in AWS** (Kinesis/MSK + Flink). Land near-real-time analytical rows in **Amazon S3 Tables (`PutRows` / Iceberg)** with **schema-validation wrapper + SQS DLQ** (since `PutRows` rejects whole batches on 1 bad row!). Transfer **compacted, deduplicated micro-batches (or pre-aggregated summaries + ledger proofs)** across clouds to **Azure ADLS Gen2 / Unity Catalog** (or read cold history via **BigQuery Omni / Glue federation**), enforced by **idempotent double-entry ledger keys** and **daily 3-way reconciliation** with alerting.

### Text Architecture Diagram

```text
  [Partner Settlement Webhooks]       [AWS Checkout Microservices (50k TPS)]
                 |                                      |
      API Gateway REST API                 SINGLE Atomic DB Transaction:
      (Native JWT Auth, Dec 2026)          1) INSERT payments
                 |                         2) INSERT outbox_events (event_id)
                 v                                      |
      +----------+-----------+               CDC Relay (DMS / Debezium)
      | Amazon SQS (up to    |                          |
      | 100 attrs: trace_id, |<-----(fan-out/route)-----+
      | schema_ver, tenant)  |                          |
      +----------+-----------+               +----------v--------------+
                 |                           | Amazon MSK / Kinesis    |
        +--------+--------+                  | (Partitioned: acct_id)  |
        |                 |                  +----+---------------+----+
        v                 |                       |               |
  [Validator Lambda/ECS]  |               [HOT PATH: <500ms]  [WARM PATH: ~1m]
  - Split invalid rows -> |               Managed Flink       S3 Tables PutRows
    SQS DLQ (NO poison    |               Fraud Scoring &     (Apache Iceberg,
    pill killing batch!)  |               Real-Time Block     <=50MiB / 500k r)
        |                 |                       |           ~512MB Parquet
        +-----------------+-----------------------+               |
                                                                  v
                 +------------------------------------------------+
                 | AWS Glue Data Catalog / Iceberg (Source Truth) |
                 | Daily 3-Way Recon Checksum: Aurora <-> PSP <-> |
                 | S3 Iceberg (Counts, Gross/Fee/Net, Hash Diff!) |
                 +-----------------------+------------------------+
                                         |
            Private Interconnect (Direct Connect <-> ExpressRoute)
            ONLY compacted delta slices / Gold (NOT DirectQuery!)
            + Manifest (SHA-256, watermark LSN, row_count, batch_id)
                                         v
  +-------------------------------------------------------------------+
  |  AZURE ANALYTICS & RISK LAKEHOUSE (Unity Catalog / OneLake)       |
  |  [Bronze: Immutable Verified Slices]                              |
  |      |  (Idempotent MERGE on payment_id + event_seq; NO double!)  |
  |      v                                                            |
  |  [Silver: Double-Entry Ledger + Late PSP Adjustments (NOT mutating|
  |           closed accounting months!)]                             |
  |      |  (Recon Gate PASS & SLA Asset AND-gate -> Publish!)        |
  |      v                                                            |
  |  [Gold: Risk Features, Regulatory Reports, Fabric Direct Lake BI] |
  +-------------------------------------------------------------------+
        |                                                |
  [AWS + Azure Regional DR]                      [Observability/FinOps]
  - Fencing lock (NO active-active dual crons!)  - CloudWatch + Lakewatch
  - Outbox + MSK MM2 + S3 CRR / Delta Deep Clone   (Teams warn / PD crit)
  - Conservative rewind overlap + idempotent     - Egress budget alarm
    MERGE on failover (0 dupes, 0 gaps!)         - OpenLineage end-to-end
```

### Detailed answer:
1. **Solving Dual Writes & Zero Lost Events:**
   - Checkout microservices write `payments` + `outbox_events` (`event_id`, `payment_id`, `event_seq`, `event_time`, `amount_minor_units`, `currency`) inside **one ACID transaction**.
   - **Partner webhooks** hit **Amazon API Gateway REST APIs (native JWT authorizers, GA Dec 2026)** → validate HMAC/JWT + write rich routing headers (`schema_version`, `tenant_id`, `psp_name`, `trace_id`, leveraging **SQS 100 message attributes, GA Dec 2026**—never log raw card PANs in headers!) → return `202` immediately.
2. **Keeping Hot vs Warm Paths Separate (Right Latency, Right Cost):**
   - *Hot fraud path (<500 ms):* Stays **100% inside AWS** (MSK/Kinesis → Managed Apache Flink). Never introduce cross-cloud latency into card authorization!
   - *Warm analytics path (~1 min inside AWS):* Write valid micro-batched NDJSON/Avro rows to **Amazon S3 Tables via `PutRows` API (expanded to 9 more regions Dec 22, 2026)**.
     - **Critical production guard:** Respect **`50 MiB` / `500,000 rows`** per call *and* remember **`PutRows` rejects the ENTIRE request if 1 row fails Iceberg schema validation**! Put a lightweight validator in front that splits/quarantines bad rows to **SQS DLQ** (never drops valid transactions!).
     - *(If this platform instead lived natively on Azure without AWS S3 Iceberg, **Azure Databricks Zerobus Ingest persistent streams [Beta Dec 2026]** targets direct exactly-once table push via stream IDs/watermarks—wait for GA for Tier-1 finance!)*
3. **Cross-Cloud Transfer & FinOps Control (AWS → Azure):**
   - **Never run Power BI DirectQuery across clouds** against S3 Iceberg!
   - Every 5–15 minutes (or hourly for non-urgent ledgers), ship **compacted, Zstd/Parquet incremental slices + SHA-256 manifest** over **private interconnect** (Direct Connect ↔ ExpressRoute via carrier cloud router) — OR pre-aggregate high-volume click/telemetry inside AWS before sending small Gold summaries!
   - Keep **closed-month ledger immutability:** Late PSP chargebacks arriving on April 7 for March 28 **never overwrite closed March partitions**—append a **March-reference adjustment entry posted in April's accounting period!**
4. **Triple-Reconciliation Orchestration (Financial Integrity Gate):**
   - Daily orchestrated job (single control plane per cloud + asset manifest handshake!) reconciles **3 sources**: (1) **AWS Aurora Core Ledger**, (2) **PSP Settlement SFTP/API**, (3) **S3 Iceberg & Azure Silver Delta**—checking `row_count`, `gross_amount`, `fees`, `net_amount`, and **unmatched `payment_id` list** (alerting PagerDuty on even **$0.01 unexplained variance**!).
5. **PCI-DSS Security & Privacy:**
   - **Tokenise PAN/card data inside AWS** *before* outbox/analytics! Zero raw PAN ever enters SQS attributes, S3 Iceberg, cross-cloud wire, or Azure Bronze/AI logs.
   - All encryption with KMS/Key Vault CMKs; **no secrets in DAGs**; cross-cloud transfer uses short-lived federated credentials (**Workload Identity / OIDC**), zero long-lived IAM access keys!
6. **Multi-Region DR (Zero Dupe, Zero Gap):**
   - Primary + Secondary regions in **both** clouds with **fencing locks** (no dual active schedules).
   - **Conservative rewind:** Upon failover, replay outbox/MSK from **2× measured RPO lag** back—safe because Azure Silver/AWS ledger writes `MERGE` idempotently on `(payment_id, event_seq)` and `INSERT` ignores already-committed `event_id`s!
   - Semi-annual **Game Day** validates both failover *and* failback (syncing secondary-written rows back before flipping Primary!).

### How AI can speed this up:
- *Speed up:* Triage unmatched daily reconciliation exceptions (clustering PSP fee mismatches, FX rounding, timezone cutoffs vs real missing payments), generate contract/schema validators matching `PutRows` Iceberg specs, and review IaC for accidental raw-PII/PAN logging in SQS attributes or CloudWatch.
- *Human check:* **Treasury/Finance** must approve accounting adjustment logic (never auto-post journal fixes via AI!); **QSA/PCI Security** audits tokenization scope & cross-cloud IAM; **Architects** verify live DR failback and exact AWS `PutRows`/egress pricing (never rely on marketing "up to 80% savings" without benchmarking your payload mix!).
- *Risks:* AI suggesting **float64** instead of **`DECIMAL(18,2)` / integer minor units (cents/paise)** for money (classic silent rounding bug!); relying on a **Beta** streaming API (`Zerobus persistent streams`) for regulated card settlement before GA; unencrypted metadata headers leaking sensitive fields.

### Trade-offs and when NOT to use it:
- **Do NOT run multi-cloud** unless forced by M&A, regulatory diversification, or best-of-breed mandates—running both AWS and Azure adds egress charges, dual IaC, dual DR drills, and extra security surface!
- **When NOT to use `PutRows`:** Do not use `PutRows` for sub-second fraud blocking (it has ~1-minute freshness!) or raw messy partner webhooks without a schema guard/DLQ.
- **When NOT to drop MSK/Kafka:** If 5+ independent AWS teams need replayable real-time subscriptions, keep MSK/Kinesis as the central bus alongside `PutRows`.

### Azure / GCP / AWS equivalent services (say where they are not equivalent):
- **AWS (edge/hot/warm here):** API Gateway REST (native JWT), SQS (100 attrs), Aurora + DMS/Debezium, MSK/Kinesis + Managed Flink, **S3 Tables `PutRows`** (~1 min Iceberg), Glue Data Catalog + AWS Context.
- **Azure (analytics/lakehouse here):** APIM (`validate-jwt`), Service Bus / Event Hubs (**no built-in DLQ on Event Hubs; Geo-DR is metadata-only!**), Azure SQL/Postgres + CDC, Stream Analytics / Spark, **Databricks Zerobus Ingest** (persistent streams **Beta** Dec 2026; Delta, not Iceberg `PutRows`), Unity Catalog / OneLake / Fabric Direct Lake.
- **GCP (alternative single- or multi-cloud):** API Gateway/Apigee, Pub/Sub (native DLQ topics + ordering keys), Spanner/AlloyDB + Datastream, Dataflow (Apache Beam), **BigQuery Storage Write API** (committed/exactly-once streams—warehouse-managed, not open Iceberg S3 Tables), **BigQuery Omni** (runs SQL inside AWS without shipping raw TB out!).

### Likely follow-up question:
Why must payment amounts **always** be stored as **`DECIMAL(p,s)` or integer minor units (cents/paise)**—never `FLOAT`/`DOUBLE`—and how does a `PutRows` retry interact with duplicate prevention?

### Source link:
- Unconfirmed — `site:aws.amazon.com/about-aws/whats-new/2026/12/` (`PutRows`, API Gateway JWT, SQS 100 attrs redirects from File 1) & `site:learn.microsoft.com/en-us/azure/architecture/patterns/transactional-outbox`
### Reported interview company: None found
