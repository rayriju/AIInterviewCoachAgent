# Part 4: Full System Design Cases (Topic 1: Ingestion & Orchestration)

---

### Q1: Global Enterprise Metadata-Driven Hybrid Ingestion Platform (Azure / Fabric)
**Q:** Design an enterprise ingestion and orchestration platform for a global manufacturing company with 50+ on-premises ERPs (SQL Server, Oracle), 20 SaaS APIs (Salesforce, SAP), and IoT telemetry, landing into Microsoft Fabric / Azure Databricks with strict governance and <15-minute SLAs for Tier-1 operations.

**Short answer (what I say in the first 30 seconds):**  
I would build a **metadata-driven, dual-path ingestion architecture**: a **batch/CDC path** using High-Availability SHIR + ExpressRoute + Fabric/ADF Pipelines (driven by an Azure SQL Control DB) for ERPs and SaaS, and a **streaming path** using Event Hubs + Spark Structured Streaming / Auto Loader for IoT—all landing into a governed Bronze/Silver/Gold OneLake/ADLS Lakehouse monitored via Azure Monitor and Microsoft Purview.

**Architecture Diagram:**
```text
[On-Prem ERPs] ──(ExpressRoute / HA SHIR)──┐
[SaaS APIs]    ──(Managed Connectors)───────┼──> [ADF / Fabric Pipelines] ──> [Bronze (OneLake/ADLS)]
[Control DB]   ──(Metadata & Watermarks)────┘                                        │
                                                                                     ▼
[IoT Devices]  ──> [Azure Event Hubs] ──> [Databricks / Fabric Spark] ──────> [Silver (Delta/Iceberg)]
                        │                                                            │
                        ▼                                                            ▼
                 [DLQ / Quarantine]                                           [Gold (Star Schema)]
                                                                                     │
                 [Azure Monitor + Purview Lineage] <─────────────────────────────────┘
```

**Detailed answer:**  
1. **Metadata-Driven Batch/CDC:** An Azure SQL Control DB stores table configs, SLA tiers (Tier-1: 15 min, Tier-3: daily), and watermarks. Generic Fabric/ADF pipelines read active configs and run parallel `ForEach` loops.
2. **Hybrid Networking:** 2+ SHIR nodes in HA mode + ExpressRoute Private Endpoints ensure zero public internet exposure.
3. **Streaming Path:** IoT telemetry hits Event Hubs (with Schema Registry), processed by Spark Structured Streaming into Bronze/Silver Delta tables with `optimizeWrite` enabled.
4. **Observability & Governance:** OpenLineage events feed Microsoft Purview; Azure Monitor alerts on SLA breaches and DLQ spikes.

**How AI can speed this up:**  
AI can auto-generate the Control DB entries from `INFORMATION_SCHEMA`, scaffold PySpark Silver `MERGE` notebooks, and triage failed pipeline runs from Log Analytics.

**Trade-offs and when NOT to use it:**  
Do not force complex, multi-step GraphQL SaaS APIs into generic ADF Copy templates—use dedicated Python/Azure Functions extractors for those.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** ADF/Fabric Pipelines + SHIR + Event Hubs + Databricks/OneLake + Purview.
- **GCP:** Cloud Composer + Datastream + Pub/Sub + Dataflow + BigQuery + Dataplex.
- **AWS:** Step Functions/Glue + DMS + Kinesis + EMR + S3/Iceberg + Glue Data Catalog.

**Likely follow-up question:**  
How do you prevent a burst of Tier-3 daily loads from starving Tier-1 15-minute pipelines?

**Source:**  
https://learn.microsoft.com/en-us/azure/architecture/solution-ideas/articles/enterprise-data-warehouse

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q2: Multi-Cloud Event-Driven Lakehouse Ingestion (AWS + Azure)
**Q:** Design an ingestion and orchestration architecture where e-commerce clickstream and order events are generated in AWS (S3 + Kinesis), while financial ERP and customer master data reside in Azure. Both must converge into a unified Lakehouse for near-real-time fraud detection and executive BI, minimizing cross-cloud egress costs.

**Short answer (what I say in the first 30 seconds):**  
Process and aggregate high-volume raw clickstream **locally in AWS** (Kinesis -> EMR/Glue -> S3 Iceberg/Delta) to cut data volume by 90%+, expose curated S3 tables via **Fabric OneLake Shortcuts** for ad-hoc queries, and incrementally sync only compact Gold/fraud-feature tables to Azure over encrypted ExpressRoute/VPN.

**Architecture Diagram:**
```text
AWS Region:
[Clickstream] ──> [Kinesis] ──> [AWS Glue / EMR] ──> [S3 (Curated Delta/Iceberg)]
                                                            │
                                    (90% volume reduction)  │ (OneLake Shortcut / Incremental Sync)
                                                            ▼
Azure Region:                                      [OneLake / ADLS Gen2]
[ERP / Master] ──> [Fabric Mirroring / ADF] ─────────────► [Silver & Gold] ──> [Fraud ML & Power BI]
```

**Detailed answer:**  
1. **Compute-to-Data:** Never ship raw clickstream across clouds. Sessionize and filter in AWS first.
2. **Cross-Cloud Access:** Use **Fabric OneLake Shortcuts** to S3 for low-concurrency exploration, and scheduled incremental syncs for high-concurrency Power BI Direct Lake.
3. **Security:** Use AWS IAM OIDC/role-based federation for OneLake Shortcuts—no static access keys.

**How AI can speed this up:**  
AI can model cross-cloud egress vs. storage costs and generate Terraform for both AWS IAM roles and Azure Fabric/ADF resources.

**Trade-offs and when NOT to use it:**  
Do not use cross-cloud Shortcuts for sub-second fraud scoring—keep fraud feature serving in the same cloud as the checkout application.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Fabric OneLake Shortcuts + ADF + Event Hubs.
- **GCP:** BigQuery Omni (queries S3/Azure Blob in-place).
- **AWS:** S3 + Kinesis + Glue/EMR (no native cross-cloud shortcut to ADLS).

**Likely follow-up question:**  
How do you handle schema evolution on the AWS S3 side without breaking downstream Azure Gold tables?

**Source:**  
https://learn.microsoft.com/en-us/fabric/onelake/onelake-shortcuts

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q3: Unified Structured + Unstructured (GenAI/RAG) Ingestion Pipeline
**Q:** Design an enterprise ingestion pipeline that continuously ingests both structured transactional data (PostgreSQL) and unstructured documents (PDF contracts, support tickets) into a unified platform, enforcing PII masking, document-level ACLs, and automated quality gates.

**Short answer (what I say in the first 30 seconds):**  
Run two parallel Medallion pipelines sharing a unified governance layer: **Structured** uses CDC (Debezium/Datastream/DMS) -> Bronze -> Silver (PII tokenized) -> Gold; **Unstructured** uses event-driven Document Intelligence -> chunking -> embedding -> Vector Index, with **Entra ID ACLs** synced at ingestion time.

**Architecture Diagram:**
```text
Structured:
[PostgreSQL] ──(CDC)──> [Bronze] ──> [Silver (PII Tokenized + DLT/DQ Gate)] ──> [Gold Tables]

Unstructured:
[PDFs / Docs] ──(Event Grid)──> [Doc Intelligence] ──> [Chunk & Embed] ──> [Vector Index (with ACLs)]
                                                                                  │
[Governance: Purview / Key Vault / Entra ID] <────────────────────────────────────┘
```

**Detailed answer:**  
1. **Structured Path:** Log-based CDC captures inserts/updates/deletes. Silver applies deterministic PII tokenization (salted SHA-256) and runs a circuit-breaker Data Quality gate before updating Gold.
2. **Unstructured Path:** Event Grid triggers on new/updated PDFs (checked via ETag/hash). Document Intelligence extracts text/tables; chunks are embedded and pushed to Azure AI Search with `allowed_groups` metadata.
3. **Unified Governance:** Microsoft Purview tracks lineage across both structured tables and unstructured document stores.

**How AI can speed this up:**  
Document Intelligence / Multimodal LLMs automate complex PDF table extraction, and AI classifiers detect unmasked PII in newly ingested columns.

**Trade-offs and when NOT to use it:**  
Never rely on LLM system prompts to enforce document security—always filter by `allowed_groups` in the vector search query before context reaches the LLM.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** ADF/Databricks + Document Intelligence + Azure AI Search + Purview.
- **GCP:** Datastream + Document AI + Vertex AI Search + Dataplex.
- **AWS:** DMS + Textract + OpenSearch/Kendra + Glue Data Catalog.

**Likely follow-up question:**  
How do you handle GDPR "Right to be Forgotten" across both the Delta Lakehouse and the Vector Index?

**Source:**  
https://learn.microsoft.com/en-us/azure/search/search-security-trimming-for-azure-search

**Reported interview company:**  
None found

**Verified:** 2026-12-28
