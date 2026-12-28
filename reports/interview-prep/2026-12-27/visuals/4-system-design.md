# Visual Study Sheet: Full System Design Cases (1–3)

> **CHECK:** Source URLs, exact throughput limits, and regional prices in this file are marked `Unconfirmed` in the source pack. Verify primary docs before citing.

---

### Case 1: Global Enterprise Hybrid Ingestion & Orchestration Hub
```mermaid
flowchart LR
  A["On-Prem ERP (ExpressRoute)"] --> B["Lakeflow CDC (CHECK)"]
  C["SaaS APIs & SFTP"] --> D["dlt / Auto Loader"]
  E["Factory IoT (100k/s)"] --> F["Event Hubs -> Spark"]
  B --> G["Regional Bronze -> Silver"]
  D --> G
  F --> G
  G --> H["AND-Gate -> Gold & BI"]
```
![Q1 diagram](images/4-system-design-Q1.png)
Remember: Use separate EU and NA residency hubs, match each source to its right ingestion lane, and gate Gold with AND-assets.
Common mistake: Forcing one tool on all 4 lanes or letting raw EU PII cross into North America.

---

### Case 2: Enterprise Multi-Tenant Unstructured + Structured GenAI / RAG Platform
```mermaid
flowchart LR
  A["SharePoint PDFs + SQL Tickets"] --> B["Change Gate: content_hash vs acl_hash"]
  B --> C["Layout OCR + Semantic Chunk"]
  C --> D["Async Batch Tagging (CHECK)"]
  D --> E["Foundry IQ + ACL Filter"]
  E --> F["Golden Eval + Blue/Green Swap"]
```
![Q2 diagram](images/4-system-design-Q2.png)
Remember: Split `content_hash` from `acl_hash` so permission changes update in seconds with zero re-embedding cost.
Common mistake: Mixing vectors from two embedding models in one index or leaving deleted docs as zombie chunks.

---

### Case 3: Near-Real-Time Cross-Cloud Payment & Financial Reconciliation Platform
```mermaid
flowchart LR
  A["AWS Checkout (Outbox + CDC)"] --> B["MSK -> Flink Fraud (<500ms)"]
  A --> C["Validator + S3 PutRows (CHECK)"]
  C --> D["Compacted Delta Slices"]
  D --> E["Azure Unity Catalog Silver"]
  E --> F["3-Way Recon Gate -> Gold"]
```
![Q3 diagram](images/4-system-design-Q3.png)
Remember: Never dual-write; keep sub-second fraud in AWS, validate before `PutRows`, and transfer compacted slices to Azure.
Common mistake: Running Power BI DirectQuery across clouds over S3 or storing money as `FLOAT` instead of `DECIMAL`.
