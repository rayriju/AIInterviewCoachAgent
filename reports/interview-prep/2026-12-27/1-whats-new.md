# What's New: Data & AI Updates (2026-12-20 to 2026-12-27)

> **Verification note (`Unconfirmed`):** This draft was compiled using `search_web` summaries only, because direct browser/page-opening tools were unavailable in the research subagent. All publication dates, limits, prices, and redirect URLs are marked **Unconfirmed** until you open and verify the primary documentation pages. Features in preview/beta are explicitly labelled **Preview** / **Beta** / **Gated Preview**.
>
> **Window:** 2026-12-20 to 2026-12-27 (India time date: 2026-12-27). Priority: Azure (8) → GCP (2) → AWS (5). Total: **15 real updates** (holiday week had no BigQuery/Fabric/Spanner/Cloud Storage entries inside this window).
>
> **Excluded as outside window (< 2026-12-20):** Microsoft Fabric Dec 2026 Feature Summary (published 2026-12-15), On-Premises Data Gateway 3000.346 (2026-12-18), BigQuery `gemini-helium` & lineage default (2026-12-18), Knowledge Catalog data contracts (2026-12-18), Cloud Storage `object_live_metadata_catalog_view` (2026-12-18), Cloud SQL MySQL blue-green (2026-12-18), Spanner Graph Algorithms GA (2026-12-15) & default isolation (2026-12-16), Cloud Composer `composer-3-airflow-3.3.1-build.16` (2026-12-17).
>
> **Other notable in-window items not given a full Q (minor/infra):** Amazon EC2 M9g (Graviton5) expanded to Stockholm, London, Paris (2026-12-23); Amazon RDS for SQL Server CU/GDR updates (2026-12-24); AWS Organizations multi-party approval for management account email updates (2026-12-22); Azure Databricks `mssql-python` note below under Q7.
>
> **Current product names & renames observed:**
> - **Microsoft Foundry** (formerly Azure AI Foundry)
> - **Foundry IQ** (formerly Azure AI Search; underlying resource type `Microsoft.Search` unchanged)
> - **Knowledge Catalog** (GCP, formerly Dataplex / Dataplex Universal Catalog)
> - **Managed Service for Apache Spark** (GCP, formerly Dataproc on Compute Engine)
> - **Amazon Data Firehose** (AWS, formerly Kinesis Data Firehose)
> - **Microsoft Entra ID** (formerly Azure Active Directory)

---

## Azure Updates (Q1–Q8)

### Q1. What changed in Azure Databricks Zerobus Ingest on December 23, 2026, and why do persistent streams matter for streaming ingestion?
- **Status:** Beta (Preview) | **Reported date:** 2026-12-23 (Unconfirmed)

**Short answer (what I say in the first 30 seconds):**
On December 23, 2026, Azure Databricks put **persistent streams** for **Zerobus Ingest** (part of Lakeflow Connect) into **Beta**. Unlike standard streams that only guarantee at-least-once delivery and end when a client disconnects, persistent streams keep their stream ID and offset watermark across crashes or network drops, giving **exactly-once** direct ingestion into lakehouse tables without running a message broker in the middle.

**Detailed answer:**
- **Jargon explained:**
  - *At-least-once delivery:* A message can arrive more than once after a retry, so you must deduplicate later.
  - *Exactly-once semantics:* Each record is committed to the target table once, even if the network drops or the client retries.
  - *Offset watermark:* A marker showing the last record position confirmed as written so the sender knows where to resume.
  - *Zerobus Ingest:* A Databricks Lakeflow Connect feature that lets applications push events directly into Delta/Unity Catalog tables without standing up a separate Kafka/Event Hubs bus.
- **What changed:** Persistent streams retain identity and progress using unique stream IDs and offset watermarks across client, network, or server failures. When a client reconnects, it resumes from the last acknowledged offset instead of creating duplicates or gaps.
- **Why architects care:** For simple producer-to-lakehouse telemetry where you do not need multi-consumer pub/sub fan-out, removing a broker lowers operational work and cost—while persistent streams close the biggest reliability gap (duplicate writes on reconnect).

**How AI can speed this up:**
- *Speed up:* AI coding assistants can scaffold the client retry/reconnect loop, offset persistence check, and chaos tests simulating dropped connections.
- *Human check:* Engineers must verify idempotency boundaries end-to-end (what happens if the upstream app itself crashes before recording the offset?) and validate Beta SLA limits before putting critical financial events on it.
- *Risks:* Relying on a **Beta** ingestion feature for regulated or revenue-critical streams risks breaking API changes, limited support, or edge-case data loss if failover is untested.

**Trade-offs and when NOT to use it:**
- Do **not** replace Event Hubs or Kafka when multiple independent downstream consumers (fraud service, billing, notifications, lakehouse) all need to read the same event stream with different replay positions.
- Wait for GA (or keep an outbox/dedup fallback) for mission-critical production pipelines because this feature is **Beta**.
- **Pricing / limits:** Exact throughput limits and pricing for persistent streams were not returned in search summaries (`Unconfirmed`).

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**
- **Azure:** Azure Databricks Zerobus Ingest (direct push into Unity Catalog); **Azure Event Hubs** + Stream Analytics / Spark Structured Streaming (adds a durable broker for multi-consumer fan-out—not equivalent to brokerless push).
- **GCP:** **BigQuery Storage Write API** (supports committed/exactly-once streams directly into BigQuery tables without Pub/Sub, closest conceptual match for direct table push, though BigQuery is warehouse-first rather than Unity Catalog Delta).
- **AWS:** **Amazon S3 Tables `PutRows` API** (direct HTTP streaming into Apache Iceberg tables without Kinesis/Kafka; note `PutRows` is stateless per-request atomic batch write rather than stateful persistent stream IDs/watermarks—not strictly identical in reconnect semantics).

**Likely follow-up question:**
If a producer writes both to an operational database and to Zerobus Ingest, how do you stop them from drifting apart if the network fails between the two writes?

**Source link:**
- Unconfirmed (redirect only; verify directly): https://vertexaisearch.cloud.google.com/grounding-api-redirect/AUZIYQGgtKJhhqb_Tv0R712xK0dhcoEKpshSMNA4LoHSaCb81vYx18uXUAgr7_YiIxZCBzbkObu2pMbSYQ8RG7MWsPjABaDAFwa1vaoNUS_G2kiF_nXTQFqJZE5VQaqwjt8jc14p62b39eJanCFRjxU8osSq-jbJ89xSwXfbysWo2eFfjfqN1l_wTkiaBqMDRQ==
- Search query to verify: `site:learn.microsoft.com/en-us/azure/databricks/release-notes "Zerobus Ingest" "persistent streams"`

**Reported interview company:** None found

---

### Q2. What reached GA on December 22, 2026 for Oracle ingestion in Azure Databricks Lakeflow Connect?
- **Status:** GA | **Reported date:** 2026-12-22 (Unconfirmed)

**Short answer (what I say in the first 30 seconds):**
The **Oracle integrated CDC connector** in Azure Databricks **Lakeflow Connect** became **Generally Available** on December 22, 2026. It reads row-level changes directly from Oracle using **Oracle LogMiner** and applies them into Unity Catalog tables inside a single managed pipeline—removing the need to glue together a separate third-party CDC tool plus an ingestion job.

**Detailed answer:**
- **Jargon explained:**
  - *CDC (Change Data Capture):* Tracking inserts, updates, and deletes from a database's transaction log instead of running heavy full-table queries.
  - *Oracle LogMiner:* Oracle's built-in tool for reading redo/archive logs to reconstruct data changes.
  - *Integrated CDC:* Databricks manages both the extraction from Oracle logs and the merge/apply into Delta/Unity Catalog tables in one pipeline lifecycle.
- **Why it matters:** Oracle estates are common in banking, telecom, and ERP migrations. Previously teams ran Debezium + Kafka + Spark, GoldenGate, or Fivetran/Qlik Replicate just to land changes in ADLS and then wrote separate `MERGE` jobs. Consolidating into Lakeflow Connect cuts moving parts, schema-drift failures, and glue code.

**How AI can speed this up:**
- *Speed up:* AI can draft Oracle pre-flight SQL checks (supplemental logging, archive log retention, privileges), compare source Oracle DDL to target Unity Catalog types, and generate reconciliation row-count/checksum queries.
- *Human check:* DBAs must review LogMiner CPU/redo overhead on production Oracle RAC/Exadata systems, license terms (especially Oracle GoldenGate vs LogMiner), and network egress/Private Link routing.
- *Risks:* AI-generated CDC setup scripts might miss Oracle supplemental logging columns or underestimate archive log cleanup timing, causing silent pipeline stalls when logs expire before ingestion catches up.

**Trade-offs and when NOT to use it:**
- LogMiner adds read load on the Oracle database and can struggle with ultra-high redo volume or certain LOB/encrypted column types (`Unconfirmed` exact connector limits—check docs before promising throughput).
- Do **not** use if your Oracle license/DBA policy forbids LogMiner or requires Oracle GoldenGate, or if you must replicate Oracle changes to *many* non-Databricks targets simultaneously (where a shared event bus or dedicated replication hub fits better).

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**
- **Azure:** Azure Databricks Lakeflow Connect Oracle CDC (GA); **Microsoft Fabric Mirroring** / **Azure Data Factory CDC** (check current Oracle connector support before claiming parity—ADF has historically had different connector mechanisms than Lakeflow integrated LogMiner).
- **GCP:** **Google Cloud Datastream** (serverless CDC from Oracle using LogMiner or Binary Reader into BigQuery/Cloud Storage; managed separately from Spark/lakehouse).
- **AWS:** **AWS DMS (Database Migration Service)** (CDC from Oracle using LogMiner or Binary Reader into S3/Redshift/RDS; DMS lands raw change files and requires a separate consumer/Glue/Iceberg job to apply merges—not always a single Unity-Catalog-style pipeline).

**Likely follow-up question:**
How do you handle a source Oracle table schema change (like adding a column or changing numeric precision) and archive-log retention during a 6-hour network outage?

**Source link:**
- Unconfirmed (redirect only; verify directly): https://vertexaisearch.cloud.google.com/grounding-api-redirect/AUZIYQFMAsk6a6ZfPQ9Wtv9fvSgituVii62qQO7bHnZDkHAxr0YAPRjsAsFUEPONUEXiawwl_w9m7iYyqLvzL8OwLECwieGaj91zsX8tl1ZJa-FCc7I3gNfEXtL6Z6HYos9atFjQ_VjdLwIN-tmerZ22ReFV4JC-sp4sINkLKsLjStf0F0JsljkIu7Yb1k6HIA==
- Also seen: https://vertexaisearch.cloud.google.com/grounding-api-redirect/AUZIYQGEzqSoUQ45Hq-WywpxhdxHk_vs1Zh4nucl1wXi8399NomxeyhDmOUDLnQaA-k8ozfrI_VPPan4FPZYwauu_TVrfug1Sz3wHUg-nRIeIwGW5J2QWlxiBhN8LQeA-w8lTc6ihdOFyUiMMXMV2PmP3N4XRZhQkZYQVJtsOyg7
- Search query to verify: `site:learn.microsoft.com/en-us/azure/databricks/release-notes "Oracle integrated CDC"`

**Reported interview company:** None found

---

### Q3. How does the Azure Databricks AI Functions Asynchronous API (GA Dec 22, 2026) with `ai_decide` help batch orchestration?
- **Status:** GA | **Reported date:** 2026-12-22 (Unconfirmed)

**Short answer (what I say in the first 30 seconds):**
On December 22, 2026, the **AI Functions Asynchronous API** reached GA in Azure Databricks, including support for **`ai_decide`**. External apps and orchestrators (like Airflow or Azure Data Factory) can submit up to **50,000 requests per batch** from JSONL files in Unity Catalog volumes via REST (`/api/2.0/ai-functions/batches`), without holding open a synchronous HTTP connection.

**Detailed answer:**
- **Jargon explained:**
  - *Asynchronous batch API:* You submit a file of jobs, get a job ID back immediately, and poll/receive results later—ideal when latency can be minutes or hours instead of milliseconds.
  - *JSONL (JSON Lines):* One JSON object per line, easy to split and stream.
  - *`ai_decide`:* A structured decision-making AI function (scoring, routing, or choosing options) alongside `ai_classify`, `ai_extract`, and `ai_parse_document`.
- **Why it matters:** Calling LLMs synchronously row-by-row from an external orchestrator hits HTTP timeouts, wastes idle workers, and breaks on transient rate limits (429 errors). The async batch endpoint pushes retry/scheduling onto Databricks while keeping inputs and outputs governed in Unity Catalog volumes.
- **Alternative inside Databricks:** Search summaries note that for pipelines already *inside* Databricks, Databricks recommends **AI Function tasks (Beta) in Lakeflow Jobs** (reads/writes Delta tables directly).

**How AI can speed this up:**
- *Speed up:* `ai_decide` / `ai_classify` / `ai_extract` directly automate unstructured triage (support ticket routing, invoice parsing, contract tagging), while coding assistants can generate the JSONL builder and polling state machine in ADF/Airflow.
- *Human check:* Humans must evaluate a labelled golden test set for precision/recall, inspect edge-case/low-confidence decisions, and verify prompt versioning so a model update does not silently shift routing rules.
- *Risks:* Non-deterministic or drifted outputs can misroute compliance tickets or corrupt downstream tables; batch-submitting PII without checking residency/data-classification rules can violate governance policies.

**Trade-offs and when NOT to use it:**
- Do **not** use an async batch API for interactive user requests needing sub-second answers (use real-time model serving instead).
- Do **not** send simple deterministic rules (like regex/threshold checks) to an LLM batch API—SQL/Python is faster, cheaper, and 100% repeatable.
- **Limits/pricing:** Reported limit of **50,000 requests per batch** (`Unconfirmed`—verify primary doc for max file size, retention, and per-token pricing).

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**
- **Azure:** Azure Databricks AI Functions Async API; **Azure OpenAI / Microsoft Foundry Batch API** (raw LLM JSONL batch inference, without Databricks-specific `ai_decide` / Unity Catalog volume integration).
- **GCP:** **Vertex AI Batch Prediction** (and BigQuery `AI.*` functions for in-warehouse batch calls—not equivalent to an external Unity Catalog REST endpoint, though BigQuery SQL removes file staging).
- **AWS:** **Amazon Bedrock Batch Inference** (reads/writes JSONL in S3; no built-in `ai_decide` operator name out of the box—you supply your own prompts/structured output schema).

**Likely follow-up question:**
If a 50,000-row batch fails on 200 malformed JSON lines halfway through, how should your orchestrator handle partial failures without paying to re-run the other 49,800 rows?

**Source link:**
- Unconfirmed (redirect only; verify directly): https://vertexaisearch.cloud.google.com/grounding-api-redirect/AUZIYQHMRyEVi5VOoFMD3ZWCJSuXRVQbMNvZ2YkBihWL9mEjrSOWc2oS0FQ7ku6A4hQWUzo6kmGjXyQrnwpb1HuIFj2XmlaoeX5otEhWw_AsrkgAgMcBak98oT6UtTnSexOp0BMinJPaIpsSYDZVKKn1uwjLYHc0HfO0SXktjsjYFGg809k5C9gUeFexQC93-g==
- Companion doc redirect: https://vertexaisearch.cloud.google.com/grounding-api-redirect/AUZIYQEi9xZky2pbZH4F1xpOlrNi4Ll4clTtQTVHFYqakWxD0FW1oNxLt2KreR0BK1bPfSDABwf7Ed-ozDg1_Emm6f0csh8UyNG2V7sm9J9g6ya9DskxFOMlP54PZGukvYrz8njA5SzSsF7BNBYftQ==
- Search query to verify: `site:learn.microsoft.com/en-us/azure/databricks/release-notes "AI Functions Asynchronous API" "ai_decide"`

**Reported interview company:** None found

---

### Q4. What governance problem does the account-level `RestrictWorkspaceAdmins` setting in Azure Databricks (Dec 22, 2026) solve?
- **Status:** GA (domain-creation restriction in Public Preview) | **Reported date:** 2026-12-22 (Unconfirmed)

**Short answer (what I say in the first 30 seconds):**
On December 22, 2026, Azure Databricks allowed **account admins** to enforce **`RestrictWorkspaceAdmins`** across **every existing and newly created workspace** from one place—rather than configuring it workspace by workspace. In **Public Preview**, it can also block workspace admins from creating domains, stopping rogue privilege changes or shadow governance boundaries.

**Detailed answer:**
- **Jargon explained:**
  - *Workspace admin vs Account admin:* A workspace admin controls a single Databricks workspace (jobs, clusters, users inside it); an account admin governs the entire tenant/account across all workspaces and Unity Catalog metastores.
  - *Least privilege:* Giving each role only the permissions it needs to avoid accidental or malicious damage.
- **Why it matters:** Previously, if a central platform team spun up dozens of workspaces per business unit, forgetting to flip `RestrictWorkspaceAdmins` on even one workspace left a gap where a local workspace admin could override ownership, transfer assets, or weaken controls. Central account-level enforcement makes it **secure by default**, including for future workspaces.

**How AI can speed this up:**
- *Speed up:* AI can audit exported Terraform/ARM/Bicep states and Databricks account JSON configs to highlight workspaces with overly broad admin grants or missing policy baselines.
- *Human check:* Security architects must review break-glass procedures (how do you recover if an account admin is unavailable?) and test exceptions before locking down active production workspaces where automated CI/CD service principals act as workspace admins.
- *Risks:* Turning on account-level restrictions abruptly can break legacy CI/CD pipelines or automation scripts that relied on workspace-admin privileges, causing production deployment outages.

**Trade-offs and when NOT to use it:**
- Do **not** blindly enforce strict workspace-admin restrictions on sandbox/R&D accounts before confirming which automation principals need ownership transfer permissions—use staged rollout and service-principal scoping first.
- Keep separate break-glass account admin access audited in Microsoft Entra ID (formerly Azure AD) Privileged Identity Management.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**
- **Azure:** Databricks account-level settings; analogous in concept to **Azure Policy** at Management Group level (central guardrail for all current/future subscriptions).
- **GCP:** **Organization Policy Service** (central constraints inherited by all folders/projects).
- **AWS:** **AWS Organizations Service Control Policies (SCPs)** (account-wide permission boundaries across all accounts, including newly created ones). *(Note: SCPs/Org Policies operate at cloud IAM level, not inside Databricks workspaces—Databricks account settings operate inside the Databricks control plane.)*

**Likely follow-up question:**
How do you combine Azure Policy, Microsoft Entra ID groups, and Databricks account-level settings so that a business unit can self-serve workspaces without weakening enterprise governance?

**Source link:**
- Unconfirmed (redirect only; verify directly): https://vertexaisearch.cloud.google.com/grounding-api-redirect/AUZIYQFMAsk6a6ZfPQ9Wtv9fvSgituVii62qQO7bHnZDkHAxr0YAPRjsAsFUEPONUEXiawwl_w9m7iYyqLvzL8OwLECwieGaj91zsX8tl1ZJa-FCc7I3gNfEXtL6Z6HYos9atFjQ_VjdLwIN-tmerZ22ReFV4JC-sp4sINkLKsLjStf0F0JsljkIu7Yb1k6HIA==
- Search query to verify: `site:learn.microsoft.com/en-us/azure/databricks/release-notes "RestrictWorkspaceAdmins"`

**Reported interview company:** None found

---

### Q5. What new alerting integrations were added to Azure Databricks Lakewatch on December 22, 2026?
- **Status:** Check exact preview/GA label on release notes (`Unconfirmed`) | **Reported date:** 2026-12-22 (Unconfirmed)

**Short answer (what I say in the first 30 seconds):**
On December 22, 2026, **Azure Databricks Lakewatch** added routing for alerts and system errors to **Microsoft Teams** and **PagerDuty** through workspace notification destinations—posting at most one Teams card per alert and opening one PagerDuty incident per alert to reduce duplicate alert noise.

**Detailed answer:**
- **Jargon explained:**
  - *Alert deduplication ("at most one card/incident per alert"):* Grouping repeated triggers for the same issue into a single notification/incident so on-call engineers are not flooded during an outage.
  - *Workspace notification destination:* A reusable webhook/integration target configured once in the workspace (e.g., an on-call Teams channel or PagerDuty escalation policy) instead of pasting secrets into every alert.
- **Why it matters:** Data observability alerts fail when they sit in a dashboard nobody opens or spam email lists until engineers mute them. Routing directly into Teams (low-urgency triage) and PagerDuty (severity-1 paging) fits modern SRE/DataOps workflows and avoids custom webhook glue code.

**How AI can speed this up:**
- *Speed up:* AI can summarize incoming alert payloads, correlate a Lakewatch alert with recent pipeline commits or upstream schema changes, and suggest a first-pass runbook step inside the incident ticket.
- *Human check:* Humans must define alert severity routing (what wakes someone at 3 AM vs waits for Teams chat in the morning) and verify webhook secret rotation and escalation ownership.
- *Risks:* Sending raw sample error rows to external chat tools like Teams or PagerDuty can accidentally leak PII/customer payloads into lower-trust SaaS systems.

**Trade-offs and when NOT to use it:**
- Do **not** route every warning or noisy data-quality drift alert to PagerDuty—that causes alert fatigue and engineers miss real SLA breaches.
- If your enterprise centralizes all incidents through **Azure Monitor / ServiceNow / SIEM**, keep a single source of truth instead of creating siloed notification paths across multiple tools.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**
- **Azure:** Databricks Lakewatch destinations; **Azure Monitor Action Groups** (routes Azure platform/ADF/Synapse alerts to Teams, webhooks, ITSM, PagerDuty—broader infra scope).
- **GCP:** **Cloud Monitoring Notification Channels** (PagerDuty, Slack/chat webhooks, Pub/Sub, email).
- **AWS:** **Amazon CloudWatch Alarms + Amazon SNS / EventBridge** (routes to PagerDuty, AWS Chatbot/Teams via Amazon Q Developer in chat apps—not equivalent to built-in data-observability alert objects).

**Likely follow-up question:**
How would you design a severity tiering policy between Microsoft Teams, email digests, and PagerDuty for 200 production ingestion pipelines?

**Source link:**
- Unconfirmed (redirect only; verify directly): https://vertexaisearch.cloud.google.com/grounding-api-redirect/AUZIYQEGIAzkwRVbHkzikzpGWDVklqebb86KXi9aU2cv-OISvl4BTBUTs4xhoA5hBo5TdUujJ9Z0MeqrzjZSF-_0_I70th2Ei8KPSl9JYIKpBnm56oVfmmCFNgD7fJARPFeYlpRsXBdykVUFZPjDLipC-YfOwmPBIVzT1Q3foPZ7c7H1x_o=
- Search query to verify: `site:learn.microsoft.com/en-us/azure/databricks/release-notes "Lakewatch" "PagerDuty"`

**Reported interview company:** None found

---

### Q6. What Lakewatch ingestion observability improvements shipped on December 21, 2026 for Cribl logs and datasource run history?
- **Status:** Check exact preview/GA label (`Unconfirmed`) | **Reported date:** 2026-12-21 (Unconfirmed)

**Short answer (what I say in the first 30 seconds):**
On December 21, 2026, Azure Databricks Lakewatch added two practical ingestion features: (1) **Cribl Text unwrapping** for records where the `_raw` field is a single line of plain text, and (2) a **Stats column / Run Stats panel** inside the **Run history** tab for cloud storage and existing-table datasources showing row/byte totals, write trends, and parsed record counts.

**Detailed answer:**
- **Jargon explained:**
  - *Cribl:* An observability/telemetry pipeline tool that routes and wraps logs before sending them to cloud storage or SIEM/lakehouse platforms.
  - *Log unwrapping:* Stripping the outer wrapper envelope (like JSON framing) to extract the inner `_raw` event payload for parsing and analysis.
- **Why it matters:** Raw telemetry pipelines often break silently—a job reports "Succeeded" even when zero rows parsed or byte volume dropped by 90% because an upstream wrapper format changed. Surfacing **parsed row counts vs total rows/bytes and write trends** per run cuts mean time to detect (MTTD) silent data loss.

**How AI can speed this up:**
- *Speed up:* AI can inspect run-stat time series to flag anomalous drops (e.g., sudden 0 parsed rows despite normal byte totals, signaling a format change) and propose parser rules for unwrapped single-line `_raw` text logs.
- *Human check:* Engineers must validate that parsed counts reconcile with upstream source volume and confirm multi-line stack traces or escaped delimiters aren't truncated by single-line text parsing.
- *Risks:* Assuming "single-line `_raw`" works for multi-line logs silently drops or splits events, corrupting security audit trails.

**Trade-offs and when NOT to use it:**
- Do **not** rely on single-line Text unwrapping for multi-line JSON/XML/stack-trace logs—preserve structured envelopes or use multi-line framing.
- Do **not** treat run-level stats alone as a replacement for row-level checksums or business-key reconciliation on financial data.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**
- **Azure:** Lakewatch ingestion stats; **Microsoft Sentinel / Azure Monitor Logs (DCR transformations)** for log ingestion and parsing (security/SIEM focus rather than general Delta table observability).
- **GCP:** **Cloud Logging log-based metrics / Log Router + Dataplex/Knowledge Catalog Data Quality** (split across logging and data-quality tools).
- **AWS:** **Amazon CloudWatch Logs + Amazon Data Firehose (formerly Kinesis Data Firehose) transformation metrics + AWS Glue Data Quality** (modular services rather than a single Lakewatch pane).

**Likely follow-up question:**
Why can an ingestion job report "Succeeded" in an orchestrator while still causing a business outage—and what metrics detect that fastest?

**Source link:**
- Unconfirmed (redirect only; verify directly): https://vertexaisearch.cloud.google.com/grounding-api-redirect/AUZIYQEGIAzkwRVbHkzikzpGWDVklqebb86KXi9aU2cv-OISvl4BTBUTs4xhoA5hBo5TdUujJ9Z0MeqrzjZSF-_0_I70th2Ei8KPSl9JYIKpBnm56oVfmmCFNgD7fJARPFeYlpRsXBdykVUFZPjDLipC-YfOwmPBIVzT1Q3foPZ7c7H1x_o=
- Search query to verify: `site:learn.microsoft.com/en-us/azure/databricks/release-notes "Cribl" "Run Stats"`

**Reported interview company:** None found

---

### Q7. How do the December 21, 2026 Azure SQL driver updates (`tedious` v20.6.0 GA, plus companion `mssql-python` v1.20.0) change GenAI/RAG ingestion pipelines?
- **Status:** `tedious` v20.6.0 GA (2026-12-21, Unconfirmed); `mssql-python` v1.20.0 native vector support **opt-in**, `float16` (`v2`) **Preview** (2026-12-18 to 2026-12-21 date range Unconfirmed)

**Short answer (what I say in the first 30 seconds):**
On December 21, 2026, Microsoft made native binary **`VECTOR`** data type support GA in the Node.js/TypeScript **`tedious` v20.6.0** driver for Azure SQL Database and SQL Server 2025 (joining Python's `mssql-python` v1.20.0 rollout around Dec 18–21). Apps and ingestion workers can now send and read AI embeddings natively in `v1` (`float32`) or `v2` (`float16`) binary format instead of slow, bloated JSON strings.

**Detailed answer:**
- **Jargon explained:**
  - *Embedding / Vector:* A list of numbers (e.g., 1,536 floats) representing the meaning of text/images for semantic search and RAG (Retrieval-Augmented Generation).
  - *JSON string serialization vs native binary:* Turning 1,536 floats into a text string (`"[0.123456, ...]"`) wastes CPU, network bandwidth, and memory on both the client and database; binary transmits compact raw bytes directly.
  - *`float16` vs `float32`:* `float16` uses half the bytes per number (lower storage/memory) with slightly lower numeric precision.
- **Extra value in `mssql-python` v1.20.0:** Built-in statement retry policies (handling transient deadlocks and Azure SQL throttling), `skip_non_query_results`, and Apache Arrow / bulk-copy vector integrations—very helpful for bulk RAG embedding ingestion! *(Note: exact Dec 18 vs Dec 21 GA date for `mssql-python` is `Unconfirmed`.)*

**How AI can speed this up:**
- *Speed up:* AI coding assistants can migrate legacy JSON-string insert/query code to native `Vector` parameters and update unit tests across Node.js/Python microservices.
- *Human check:* Engineers must benchmark recall/ranking accuracy if switching from `float32` (`v1`) to `float16` (`v2`), and confirm **both** database version (Azure SQL DB / SQL Server 2025) and downstream consumers support `v2` before enabling it.
- *Risks:* Mixing `float16` and `float32` vector representations or silently truncating dimensions causes degraded RAG retrieval accuracy without throwing obvious SQL errors.

**Trade-offs and when NOT to use it:**
- Do **not** assume Azure SQL is automatically the right vector store at billion-vector scale or ultra-high QPS search—dedicated vector engines (Foundry IQ / Azure AI Search, OpenSearch, Qdrant, Vertex AI Vector Search) handle specialized distributed indexing and hybrid retrieval differently.
- Do **not** force `v2` (`float16`) blindly if your embedding model or older ODBC/client tools only accept `v1` (`float32`).

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**
- **Azure:** Azure SQL Database / SQL Server 2025 native `VECTOR` via `tedious` / `mssql-python`.
- **GCP:** **AlloyDB / Cloud SQL for PostgreSQL (`pgvector`)** via standard Postgres binary drivers (`psycopg`, `node-pg` + `pgvector`)—uses Postgres extension ecosystem rather than TDS/SQL Server `VectorTypeSupport`.
- **AWS:** **Amazon RDS / Aurora PostgreSQL (`pgvector`)** or **Amazon S3 Vectors** (note S3 Vectors is object-storage vector indexing, not an OLTP relational driver).

**Likely follow-up question:**
When would you store embeddings directly inside your operational database (Azure SQL / Postgres `pgvector`) instead of syncing them to a dedicated search index like Foundry IQ (formerly Azure AI Search)?

**Source link:**
- Unconfirmed (redirect only; verify directly): https://vertexaisearch.cloud.google.com/grounding-api-redirect/AUZIYQG_Kot05cR9XLsoE0npCfrZzIY-RSYUJPaHzx6aVrgnVn3Jplhp4dEA-7yf-uBaTrdUNze3s6CJITQe3fBd4XlERw3U0UkXjPsswDwC8V8sciEAcZpyMJJ90bhpvHaBAQ5_8_jjQFy0f3RuO8ylDxIqpGceRfnWSyXI2xw5w5ya-DETLOoRZnMjiCLGdJwwTgYzQVjm4hD4R3EL0SjwJ1Kj0By0bWx-0Tv6ZB_0
- Companion `mssql-python` redirect: https://vertexaisearch.cloud.google.com/grounding-api-redirect/AUZIYQHavnIUE7k2dOixpqQ-jLZheHE5prEDMg8WBzFKHDhVr2u7o52kH2HdLKibAP22ncvXd7ZwIaGe1mvtRGDYKBjGvCjQ-so9X92Gsl3EnGq8pov1vUfjlzKGYhBN32ykS1Ch_EPMDEouzp0qoGEQAH7Hwv5SsMJZQGkVPprg_t5Hrioe2TTm9Hy2RTPCE9LOCVGOyM3iNC0Ls7hEFihQCZvGfXLuhOO6Xa80tWdgKEJxOisWmk1ORUXuiUhiuGjb3u8esA==
- Search query to verify: `"tedious" "20.6.0" vector "December 21, 2026"`

**Reported interview company:** None found

---

### Q8. What model-lifecycle risk did Azure Databricks flag on December 22, 2026 regarding DeepSeek V4.1 Flash (1017)?
- **Status:** Retirement notice (retires 2027-02-19) | **Reported date:** 2026-12-22 (Unconfirmed)

**Short answer (what I say in the first 30 seconds):**
On December 22, 2026, Azure Databricks announced that **DeepSeek V4.1 Flash (1017)** will retire on **February 19, 2027**—less than two months later—recommending migration to version **`1214`**. It is a concrete reminder that AI-powered data pipelines must abstract model endpoints and run regression evaluations before swapping pinned versions.

**Detailed answer:**
- **Jargon explained:**
  - *Model retirement:* The provider removes hosted inference access to a specific model snapshot after a cutoff date, causing HTTP errors in pipelines that hardcode that version.
  - *Regression evaluation:* Re-running a saved benchmark dataset of inputs and expected outputs against the new model version to catch quality, latency, or format regressions before cutting over.
- **Architect takeaway:** Data pipelines that embed LLMs (e.g., `ai_extract` or classification jobs) face a **new failure mode** traditional ETL never had: short 60-day deprecation cycles on model weights. Hardcoding a model snapshot inside 40 SQL notebooks creates brittle tech debt.

**How AI can speed this up:**
- *Speed up:* AI can scan repos/Unity Catalog lineage to locate every reference to `1017`, generate side-by-side eval harnesses comparing `1017` vs `1214`, and flag JSON-schema or output-length differences.
- *Human check:* Domain owners must inspect real edge-case differences (hallucinations, tone, JSON parse errors, cost/latency drift) and approve the cutover date.
- *Risks:* Blindly changing a model alias from `1017` to `1214` without an offline eval can silently break downstream parsers or bias business metrics.

**Trade-offs and when NOT to use it:**
- Pinning a dated snapshot (`1017`) improves **reproducibility** (good for regulated audits) at the cost of **mandatory migration sprints** every few months.
- Using a floating alias reduces manual config edits, but should **not** be used without automated eval alerts in pipelines where strict output consistency matters.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**
- **Azure:** Azure Databricks Foundation Model APIs; **Microsoft Foundry** (formerly Azure AI Foundry) enforces model lifecycle/retirement notices and supports swapping deployments behind a stable deployment name.
- **GCP:** **Vertex AI Model Garden / Gemini** (note automatic rerouting occurs on legacy Gemini endpoints—e.g., older model versions redirecting to newer ones—so test pinned vs aliased behavior carefully).
- **AWS:** **Amazon Bedrock** (tracks Active / Legacy / EOL dates per model ID and supports inference profiles for routing).

**Likely follow-up question:**
How do you architect an LLM-powered ingestion pipeline so that a 60-day model retirement notice takes one afternoon to migrate safely instead of a month?

**Source link:**
- Unconfirmed (redirect only; verify directly): https://vertexaisearch.cloud.google.com/grounding-api-redirect/AUZIYQFMAsk6a6ZfPQ9Wtv9fvSgituVii62qQO7bHnZDkHAxr0YAPRjsAsFUEPONUEXiawwl_w9m7iYyqLvzL8OwLECwieGaj91zsX8tl1ZJa-FCc7I3gNfEXtL6Z6HYos9atFjQ_VjdLwIN-tmerZ22ReFV4JC-sp4sINkLKsLjStf0F0JsljkIu7Yb1k6HIA==
- Search query to verify: `site:learn.microsoft.com/en-us/azure/databricks/release-notes "DeepSeek V4.1 Flash" "1017" "1214"`

**Reported interview company:** None found

---

## GCP Updates (Q9–Q10)

### Q9. What reached GA in Google Cloud AlloyDB for PostgreSQL on December 21, 2026 for optimized AI functions?
- **Status:** GA | **Reported date:** 2026-12-21 (Unconfirmed)

**Short answer (what I say in the first 30 seconds):**
On December 21, 2026, **optimized AI functions** in **AlloyDB for PostgreSQL** reached GA with **online (blocking) proxy model training** enabled by default. When a query needs a local proxy model (a small, fast model distilled/trained to mimic a remote LLM for cheaper SQL-scale execution), it waits up to **60 seconds** by default and lets teams tune data sampling (`auto`, `random`, `stratified`, `uncertainty`).

**Detailed answer:**
- **Jargon explained:**
  - *Proxy model:* A lightweight local model trained automatically on a sample of remote LLM responses so you can score millions of rows in SQL cheaply and quickly instead of paying for a frontier LLM on every single row.
  - *Online (blocking) training:* The first query pauses (up to `google_ml_integration.proxy_models_training_wait_timeout`, default 60 s) until the proxy model finishes training, so the query uses it immediately rather than falling back slowly or returning inconsistent paths.
  - *Sampling strategies:* `auto`, `random`, `stratified` (keeps rare classes balanced), and `uncertainty` (active-learning style: focuses training samples on ambiguous rows).
- **Parameters added/changed:**
  - `google_ml_integration.proxy_models_enable_online_training` (enabled by default)
  - `google_ml_integration.proxy_models_training_wait_timeout` (default: 60 seconds)
  - `google_ml_integration.proxy_models_sampling_strategy` (`auto`, `random`, `stratified`, `uncertainty`)

**How AI can speed this up:**
- *Speed up:* Proxy models dramatically accelerate SQL-based bulk text classification/filtering while slashing per-row LLM API spend and latency.
- *Human check:* Humans must verify proxy model accuracy vs the full remote LLM—especially on imbalanced classes (where `random` sampling misses rare cases and `stratified` helps)—and confirm a 60-second block won't trip upstream OLTP query timeouts.
- *Risks:* Blocking an interactive app query for up to 60 seconds during cold-start proxy training can cause thread-pool exhaustion or API gateway 504 timeouts if accidentally left enabled on OLTP endpoints.

**Trade-offs and when NOT to use it:**
- Do **not** leave online blocking training enabled on latency-sensitive OLTP queries with tight timeouts (e.g., 5 s SLA)—pre-train or tune the flag/timeout per workload.
- Do **not** use a proxy model when tasks require deep multi-step reasoning or exact legal wording extraction where a tiny distilled model loses nuance.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**
- **Azure:** **Azure Database for PostgreSQL (`azure_ai` extension)** can call Microsoft Foundry / Azure OpenAI endpoints from SQL, **not equivalent**—it does not provide automatic built-in online proxy-model distillation inside the engine (`Unconfirmed`—verify latest Postgres extension features).
- **GCP:** AlloyDB for PostgreSQL optimized AI functions (GA).
- **AWS:** **Aurora PostgreSQL Machine Learning** (`aws_ml` calling SageMaker/Bedrock endpoints), **not equivalent**—no native automatic online proxy-model distillation with `stratified`/`uncertainty` sampling built in by default.

**Likely follow-up question:**
Why would you choose `stratified` or `uncertainty` sampling instead of `random` when training a proxy model on a fraud or support-escalation table?

**Source link:**
- Unconfirmed (redirect only; verify directly): https://vertexaisearch.cloud.google.com/grounding-api-redirect/AUZIYQHcYEzZeim_24Nmds2CyXaLn2vg0g81f8Tevw5wV0cw_6PnznbDS8CvF3OYabaW7cmbUe8Q3UEVohDOkczzDwLCwYiYNrWbKP5ZGWP_a54gUnpkjxjtTQO4dua28lcbpLpRKwYQKKejjtrk3LjBXw==
- Search query to verify: `site:cloud.google.com/alloydb/docs/release-notes "proxy_models_enable_online_training"`

**Reported interview company:** None found

---

### Q10. What changed on December 24, 2026 in Google Cloud Managed Service for Apache Spark (formerly Dataproc on Compute Engine)?
- **Status:** GA image release | **Reported date:** 2026-12-24 (Unconfirmed)

**Short answer (what I say in the first 30 seconds):**
On December 24, 2026, Google Cloud released new subminor cluster image versions—**`2.3.43`**, **`3.0.9`**, and **`4.0.4`**—for **Managed Service for Apache Spark** (note the rename from *Dataproc on Compute Engine*). Versions `3.0.9` and `4.0.4` became the new default aliases for the `3.0` and `4.0` major/minor tracks, and Conda/Pixi `nodejs` was pinned to the `22.x` line.

**Detailed answer:**
- **Jargon explained:**
  - *Product rename:* **Dataproc on Compute Engine** is now referenced in Google Cloud release notes as **Managed Service for Apache Spark** (important to mention both names in interviews!).
  - *Floating alias vs pinned subminor version:* Selecting image alias `3.0` automatically picks the latest subminor image (`3.0.9`) when a new cluster boots—giving security patches automatically, but risking unexpected library shifts (like Node.js pinning) if you don't test first.
- **Architect implication:** Ephemeral Spark clusters booted via Airflow/Cloud Composer (`DataprocCreateClusterOperator`) using floating aliases like `3.0` silently changed runtime image on December 24. That is why production teams test new subminor versions in staging before promoting, especially when custom Conda/Pixi init actions depend on Node/JS packages.

**How AI can speed this up:**
- *Speed up:* AI can diff package manifests between old/new Spark image versions, flag breaking dependencies (`nodejs` major version pins, Python wheels), and generate smoke-test Spark jobs.
- *Human check:* Platform engineers must run representative staging ETL/Spark jobs and check JVM/Python/connector compatibility (e.g., BigQuery connector, Iceberg/Delta libraries) before updating pinned production templates.
- *Risks:* Using unpinned aliases in production means an overnight image rollover (even during holidays!) can break custom initialization actions or subtle serialization behavior.

**Trade-offs and when NOT to use it:**
- Do **not** blindly pin to an old image forever—you miss CVE/security patches and bug fixes. Use a controlled monthly/quarterly promotion ring (`staging` alias → canary → `prod` pinned subminor).
- Do **not** keep long-running idle clusters on Compute Engine if serverless Spark (**Dataproc Serverless / Spark Serverless** or equivalent) fits bursty ETL jobs with zero cluster patching.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**
- **Azure:** **Azure Databricks Runtime (DBR)** versions & **Azure HDInsight** (or Fabric Spark runtimes)—DBR manages LTS vs current runtimes with explicit workspace pinning.
- **GCP:** Managed Service for Apache Spark (formerly Dataproc on Compute Engine).
- **AWS:** **Amazon EMR** release labels (e.g., `emr-7.x`) and **AWS Glue** versions (e.g., Glue 5/6.x—serverless Spark without VM image pinning overhead).

**Likely follow-up question:**
How do you run safe Spark runtime upgrades across 150 production DAGs without either breaking jobs overnight or staying vulnerable on old CVEs?

**Source link:**
- Unconfirmed (redirect only; verify directly): https://vertexaisearch.cloud.google.com/grounding-api-redirect/AUZIYQH3s8D-h8aYd8ZcsSTSoMFCCn3CSp1p-sfZVbKV0TCglktf0nNJGIX6YUft3osg9WN2Y2i7jnvm5GV3jZrttbjulZrLRX3c6awWveveOPrpBFod9sbOG3rhw5ycCj0UUZfU
- Search query to verify: `site:cloud.google.com/dataproc/docs/release-notes "2.3.43" "3.0.9" "4.0.4"`

**Reported interview company:** None found

---

## AWS Updates (Q11–Q15)

### Q11. What changed for Amazon S3 Tables `PutRows` direct streaming ingestion on December 22, 2026, and what are its limits and trade-offs?
- **Status:** GA regional expansion | **Reported date:** 2026-12-22 (Unconfirmed)

**Short answer (what I say in the first 30 seconds):**
On December 22, 2026, AWS expanded **Amazon S3 Tables direct streaming ingestion (`PutRows` API)** to **9 more regions** (including Hyderabad, N. California, Canada Central, Hong Kong, Malaysia, Osaka, Thailand, Milan, and Spain). Apps can POST JSON or Avro rows straight into **Apache Iceberg** tables—queryable in about a minute—without running Kafka, Firehose, or Flink, with reported pricing around **$0.01/GB uncompressed** (`Unconfirmed`) and AWS claiming up to **80% lower** near-real-time ingestion cost.

**Detailed answer:**
- **Jargon explained:**
  - *Apache Iceberg:* An open table format on object storage adding ACID transactions, schema evolution, snapshots, and time travel.
  - *Compaction & small-file problem:* Writing tiny files every second slows queries drastically. `PutRows` buffers concurrent producers and auto-batches into well-sized Parquet files (targeting ~512 MB default; `Unconfirmed` exact threshold).
- **Verified key limits reported in docs summaries (`Unconfirmed`—verify primary page):**
  - Max request payload: **50 MiB** (52,428,800 bytes), including after gzip decompression.
  - Max rows per request: **500,000 rows**.
  - Formats: Newline-delimited JSON (**NDJSON**) or **Avro Object Container File (OCF)**.
  - Validation: **Atomic per request**—if a single row fails Iceberg schema validation, the entire request is rejected and nothing is written.
  - Channels: Only `default` channel supported (`channelId` must be `default` or omitted).
  - Freshness: ~1 minute typical (reported as fast as ~10 s for high-throughput workloads).
  - Pricing cited: ~$0.01/GB uncompressed ingested (`Unconfirmed` per-region pricing).
  - Query engines: Amazon Athena, Amazon Redshift, Apache Spark, DuckDB.

**How AI can speed this up:**
- *Speed up:* AI can generate producer batching/gzip code respecting the 50 MiB / 500k row ceiling, Iceberg schema alignment tests, and dead-letter-queue (DLQ) splitting logic when a single bad row rejects a batch.
- *Human check:* Architects must check producer retry behavior (duplicates! `PutRows` doesn't mention stateful exactly-once stream IDs like Zerobus persistent streams) and regional availability before committing an architecture.
- *Risks:* Because validation rejects the **entire** request if one row is invalid, a single poison-pill record in a 500,000-row batch blocks all 499,999 valid rows unless the client splits/quarantines bad records!

**Trade-offs and when NOT to use it:**
- Do **not** use `PutRows` when you need **sub-second** event reaction (fraud blocking, live bidding) or **multi-consumer fan-out** (use Kinesis/MSK/Kafka instead).
- Do **not** stream raw dirty/unvalidated third-party JSON straight to `PutRows` without a schema guard or quarantine pattern, or one bad row drops whole batches.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**
- **Azure:** **Azure Databricks Zerobus Ingest** (Delta/Unity Catalog, persistent streams Beta adds exactly-once IDs; **not** Apache Iceberg-native `PutRows` HTTP API directly in ADLS). **Event Hubs Capture** writes Avro/Parquet files, not managed Iceberg compaction.
- **GCP:** **BigQuery Storage Write API** (direct table streaming into BigQuery managed storage; **not** open Iceberg on GCS directly—BigLake Iceberg tables have separate write paths).
- **AWS:** Amazon S3 Tables `PutRows` API.

**Likely follow-up question:**
Because `PutRows` rejects the whole batch if one row fails schema validation, how do you design the client wrapper so bad data never stalls good data?

**Source link:**
- Unconfirmed (redirect only; verify directly): https://vertexaisearch.cloud.google.com/grounding-api-redirect/AUZIYQG_sHkPcOP_hm8JyNLomNgRtVmsxvthljWBEqf4IafQOcIMwVOL_3z2-r1-BWPwfbt11t_p9-UgrXyrUdow1QBFDvqnzIvLPp2k_zQFkmtwD6t-vOoFvbfich6g6oAI25HvRi3pxrxbXZJQ2Rg139oK0_IfAxS9D9J1VGpqLeWLeB4voSs_BzujBtAwa52YxLSZWFhDDK-v0EFhb8KE791P0XhQgcr64UU=
- API limits doc redirect: https://vertexaisearch.cloud.google.com/grounding-api-redirect/AUZIYQH9zMmqquxPfWOtYfgpzBk8Fl_rr_TeUEIFPF1CVSIcJvephcZBnHP62N63EUAu9Y089TAHDQZB9FNnOd9uFObQ9oH5fuosr8kfCB86J-fiZ5aX7_UOJTLwtJkNkaO1lw-9YT61rSbEjRQhmWZMQ6PZmr7hM4I_6wl_XE4RlG9O
- Search query to verify: `site:aws.amazon.com/about-aws/whats-new/2026/12/ "S3 Tables" "PutRows" "9 additional"`

**Reported interview company:** None found


### Q12. What is the OpenAI Voyager program / GPT-Ada announcement on Amazon Bedrock (December 21, 2026)?
- **Status:** Gated Preview | **Reported date:** 2026-12-21 (Unconfirmed)

**Short answer (what I say in the first 30 seconds):**
On December 21, 2026, AWS announced that OpenAI's **Voyager** early-access program is available to eligible AWS customers in **gated preview** on **Amazon Bedrock**, starting with **`GPT-Ada`**. It lets enterprises test unreleased frontier models behind existing AWS IAM, encryption, and governance controls instead of sending sensitive data to external public APIs.

**Detailed answer:**
- **Jargon explained:**
  - *Gated preview:* Access requires approval/allowlisting, typically with strict terms, limited capacity, and no production GA SLA.
  - *Frontier model:* Latest-generation foundation model pushing reasoning/multimodal capabilities, often with higher cost and evolving behavior.
- **Architect takeaway:** Enterprises standardized on AWS (IAM, KMS, CloudTrail, PrivateLink) no longer have to treat OpenAI models as strictly Azure/direct-only for early-access evaluations. Still, gated preview means **never** coupling core production ingestion or customer flows to it yet.

**How AI can speed this up:**
- *Speed up:* Build an internal shadow-evaluation harness comparing `GPT-Ada` against GA models (Claude, Nova, GPT GA, Gemini) on real domain prompts—measuring accuracy, latency, and cost per 1,000 tasks.
- *Human check:* Legal/InfoSec must review gated-preview data-retention, training opt-out, regional residency, and export-control terms before sending **any** production or customer data.
- *Risks:* Unreleased preview models can change behavior silently, carry strict quotas, or lack regional compliance certifications (HIPAA/GDPR/data residency) required for enterprise data platforms.

**Trade-offs and when NOT to use it:**
- Do **not** build production SLAs or regulated data pipelines on a **gated preview** model.
- Do **not** pay frontier-model pricing for routine extraction/classification tasks that small/fast models handle well at a fraction of the cost.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**
- **Azure:** **Microsoft Foundry** (formerly Azure AI Foundry) hosts OpenAI models and early previews inside Azure governance/VNet boundaries.
- **GCP:** **Vertex AI** (hosts Google Gemini previews plus partner models in Model Garden—**not equivalent** for OpenAI Voyager/`GPT-Ada`).
- **AWS:** Amazon Bedrock Voyager gated preview (`GPT-Ada`).

**Likely follow-up question:**
How do you design a model-gateway layer so your teams can safely benchmark a preview model like `GPT-Ada` on shadow traffic without risking production outages or data leaks?

**Source link:**
- Unconfirmed (redirect only; verify directly): https://vertexaisearch.cloud.google.com/grounding-api-redirect/AUZIYQGVemLgGKPWwkxjRh-2uMEbt5w3o2lSEld5hlQfNfvDqUsevVB4QA1M1p49XQxHaYn_dva7cdzRRZ0Fe9QnD7fExyWv7cNU5t7hjEz-zAtDRlekbgV9myTkCXDjqhx9rPuD6Vq2VAeQtFFPpBig31DYYU4e04BQhYyClJlIcZf_bpS7ZVEsRhcKIngdHZ7sRu5IaknQ3yla
- Search query to verify: `site:aws.amazon.com/about-aws/whats-new/2026/12/ "Voyager" "GPT-Ada" "Bedrock"`

**Reported interview company:** None found

---

### Q13. Why does Amazon S3 Files expanding to the AWS European Sovereign Cloud (December 22, 2026) matter for data and AI architects?
- **Status:** GA regional expansion | **Reported date:** 2026-12-22 (Unconfirmed)

**Short answer (what I say in the first 30 seconds):**
On December 22, 2026, **Amazon S3 Files**—which exposes S3 object data as a high-performance shared **POSIX file system** interface built on Amazon EFS—expanded to the **AWS European Sovereign Cloud**. It lets legacy file-based analytics tools and AI agents read/write S3 data directly without copying datasets into separate file servers, while staying strictly inside EU sovereign boundaries.

**Detailed answer:**
- **Jargon explained:**
  - *POSIX file system vs Object storage:* Traditional apps/ML scripts expect folders, byte-range updates, and file locks (`open/seek/write`); object storage (S3) is flat key-value with immutable objects. S3 Files bridges the two so you keep one copy in S3.
  - *Sovereign cloud:* Physically and operationally isolated cloud region(s) designed to satisfy strict European legal, residency, and operator-access requirements.
- **Why it matters:** Regulated EU workloads (public sector, healthcare, finance) often get stuck duplicating terabytes of documents between S3 (data lake) and EFS/on-prem NAS. One underlying S3 copy reduces ETL duplication and sovereignty audit surface.

**How AI can speed this up:**
- *Speed up:* AI agents can inspect/index unstructured PDFs, CAD files, and code repos directly over familiar file paths while data engineers run lakehouse scans over the same S3 objects.
- *Human check:* Compliance officers must verify that metadata, backups, logs, and any LLM inference endpoints connected to the European Sovereign Cloud stay inside the sovereign boundary.
- *Risks:* Giving AI agents broad write access to a shared POSIX mount over S3 risks accidental mass overwrites/deletes unless strict IAM/POSIX permissions and S3 versioning are enforced.

**Trade-offs and when NOT to use it:**
- Do **not** use a file-system abstraction for pure Spark/Athena/Iceberg tabular reads—native S3 object APIs avoid extra file-layer overhead and cost (`Unconfirmed` exact S3 Files pricing/throughput specs).
- Do **not** assume commercial AWS region features or Bedrock models are automatically present inside a Sovereign Cloud boundary.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**
- **Azure:** **ADLS Gen2** (hierarchical namespace with HDFS/ABFS API, not full POSIX) + **Azure Blob NFSv3** / **Azure Files** (separate managed SMB/NFS share, not EFS-over-S3 equivalent). Sovereign options exist via Azure Government / EU Data Boundary / partner sovereign clouds.
- **GCP:** **Cloud Storage FUSE** (client-side mount adapter—**not** a managed server-side shared EFS-backed file system) and **Filestore** (separate NFS service).
- **AWS:** Amazon S3 Files (commercial regions and now European Sovereign Cloud).

**Likely follow-up question:**
When is duplicating data from object storage to a separate NAS/file store still better than using a file-system bridge over object storage?

**Source link:**
- Unconfirmed (redirect only; verify directly): https://vertexaisearch.cloud.google.com/grounding-api-redirect/AUZIYQFA6PtlQycfBJFRU9-nLsdCrt4-MBkdb6Pk4_rneYhxdVwVWoHylpaGL3LWoxHMdsgRMhbgp8NcUKyuTD8UFIRgVvyrnecKurO6KGc68lV05NR6Aoksc4OZBASB0dNHTNo_5ZZy9DfQh9FmgO25BmoXTrdS7O35ZhL9_y-iUBttEU8JseLPO8Uo85TGTVZ25npGw==
- Search query to verify: `site:aws.amazon.com/about-aws/whats-new/2026/12/ "Amazon S3 Files" "European Sovereign Cloud"`

**Reported interview company:** None found

---

### Q14. How does increasing Amazon SQS max message attributes from 10 to 100 (December 22, 2026) affect event-driven data ingestion pipelines?
- **Status:** GA | **Reported date:** 2026-12-22 (Unconfirmed)

**Short answer (what I say in the first 30 seconds):**
On December 22, 2026, **Amazon SQS** raised the maximum number of **message attributes** per message from **10 to 100** for both **Standard** and **FIFO** queues. Producers can now attach rich structured metadata (tenant ID, schema version, trace IDs, data classification, lineage tags, routing keys) separately from the payload—so consumers can filter and inspect messages without parsing large JSON bodies.

**Detailed answer:**
- **Jargon explained:**
  - *Message attributes:* Typed key-value headers attached alongside the main message body (like HTTP headers on a request).
  - *Standard vs FIFO queues:* Standard gives maximum throughput with best-effort ordering and at-least-once delivery; FIFO preserves strict ordering within a message group and adds deduplication.
- **Why it matters:** Previously, hitting the 10-attribute ceiling forced teams to cram metadata inside the payload body (requiring every consumer to deserialize large/encrypted bodies) or drop lineage/governance headers like `pii_flag`, `source_system`, `schema_version`, `contract_id`, and OpenTelemetry trace context.

**How AI can speed this up:**
- *Speed up:* AI can standardize a reusable metadata-header schema across microservices and auto-generate contract tests verifying required attributes (`schema_version`, `trace_id`, `tenant_id`).
- *Human check:* Architects must confirm attributes do **not** contain raw PII/secrets (headers are often logged!) and verify total SQS message size limits (attributes count toward the overall message size cap—check current AWS SQS docs).
- *Risks:* Stuffing 100 bloated attributes onto every message inflates network/storage cost, slows deserialization, and increases sensitive-data exposure in logs.

**Trade-offs and when NOT to use it:**
- Do **not** dump business fields (like line-item arrays) into message attributes instead of the versioned payload body.
- Do **not** use SQS for **streaming replay / time travel / multi-consumer fan-out**—once a consumer deletes an SQS message, it is gone (use Kinesis/MSK/SNS+SQS fan-out instead).

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**
- **Azure:** **Azure Service Bus** (custom `ApplicationProperties` key-value headers with SQL/correlation filters; **not** identical per-attribute count limit—check docs before citing a number).
- **GCP:** **Google Cloud Pub/Sub** (message `attributes` map + subscription filters; not 1-to-1 with SQS FIFO semantics).
- **AWS:** Amazon SQS (100 message attributes, Standard & FIFO).

**Likely follow-up question:**
Why would an ingestion pipeline put `schema_version` and `data_classification` in queue attributes instead of inside an encrypted payload body?

**Source link:**
- Unconfirmed (redirect only; verify directly): https://vertexaisearch.cloud.google.com/grounding-api-redirect/AUZIYQHqfVJww-A7NeirZBMMuwccHZEgqLT-aEn-XHnjXIeW-IUyNkJdC3_5bhYSuxgE28bdvVLMgwhXwNPJ_VyhY7QsYAejWRcCmO_VwX7JEF4hah1uBZTBcz8vsg4r
- Search query to verify: `site:aws.amazon.com/about-aws/whats-new/2026/12/ "SQS" "10" "100" "attributes"`

**Reported interview company:** None found

---

### Q15. How do native JWT authorizers on Amazon API Gateway REST APIs (December 23, 2026) simplify securing data-ingestion and AI-agent APIs?
- **Status:** GA | **Reported date:** 2026-12-23 (Unconfirmed)

**Short answer (what I say in the first 30 seconds):**
On December 23, 2026, **Amazon API Gateway REST APIs** added **native JWT (JSON Web Token) authorizers**, letting the gateway validate **OIDC / OAuth 2.0** tokens directly without writing custom **AWS Lambda authorizers**. That removes cold-start latency, custom crypto code, and extra compute cost in front of webhook ingestion endpoints, data-product APIs, and AI-agent tool endpoints.

**Detailed answer:**
- **Jargon explained:**
  - *JWT (JSON Web Token):* A digitally signed token containing claims (who the caller is, issuer, expiry, scopes/roles).
  - *Lambda authorizer:* Custom serverless code running on API requests (unless cached) to verify tokens—adding operational risk, cold starts, and maintenance.
- **Why it matters:** Data architects expose HTTP webhooks, semantic-layer APIs, and MCP/tool APIs for AI agents. Native JWT validation rejects invalid/expired callers *before* hitting Lambda, queues, warehouses, or expensive LLM backends. *(REST APIs are still chosen over HTTP APIs when you need WAF, usage plans/API keys, or private REST features.)*

**How AI can speed this up:**
- *Speed up:* Generate Terraform/CDK configuring issuer URL, audience, scopes, and negative auth test suites (expired token, wrong `aud`, missing scope).
- *Human check:* Security engineers must validate **issuer (`iss`)**, **audience (`aud`)**, key rotation (JWKS), and **authorization** inside the backend (JWT auth proves *who* called, not which tenant/row they may read!).
- *Risks:* Misconfigured audience or overly broad scope enables *confused deputy* attacks. Native JWT checks cannot look up dynamic fine-grained DB row permissions alone.

**Trade-offs and when NOT to use it:**
- Do **not** rely on native JWT alone for **real-time token revocation checks**, **IP-plus-custom-header lookups**, or **external policy engine (OPA/DB) evaluation**—use a custom authorizer or backend check for those.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**
- **Azure:** **Azure API Management (APIM)** (`validate-jwt` / `validate-azure-ad-token` policy validates OIDC/Entra ID JWTs natively without custom Functions).
- **GCP:** **Apigee** (VerifyJWT policy) or **Cloud Endpoints / API Gateway** (OpenAPI JWT security definitions; **not** identical feature set to AWS REST API usage plans/private integrations).
- **AWS:** Amazon API Gateway REST APIs (now with native JWT authorizers).

**Likely follow-up question:**
If a partner webhook hits API Gateway with a valid JWT, how do you still prevent it from injecting rows into another tenant's partition in your lakehouse?

**Source link:**
- Unconfirmed (redirect only; verify directly): https://vertexaisearch.cloud.google.com/grounding-api-redirect/AUZIYQHqfVJww-A7NeirZBMMuwccHZEgqLT-aEn-XHnjXIeW-IUyNkJdC3_5bhYSuxgE28bdvVLMgwhXwNPJ_VyhY7QsYAejWRcCmO_VwX7JEF4hah1uBZTBcz8vsg4r
- Search query to verify: `site:aws.amazon.com/about-aws/whats-new/2026/12/ "API Gateway" "JWT authorizers" "REST APIs"`

**Reported interview company:** None found
