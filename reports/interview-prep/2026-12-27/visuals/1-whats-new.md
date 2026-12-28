# Visual Study Sheet: What's New (2026-12-20 to 2026-12-27)

> **CHECK:** All 15 items in this file have unconfirmed redirect source URLs and `Unconfirmed` dates/limits/pricing. Verify primary docs before citing in interviews.

---

### Q1. Azure Databricks Zerobus Ingest Persistent Streams (Beta)
```mermaid
flowchart LR
  A["App Producer"] --> B["Zerobus Persistent Stream (CHECK)"]
  B --> C["Stream ID + Watermark"]
  C --> D["Drop / Reconnect"]
  D --> E["Resume Last Offset"]
  E --> F["Unity Catalog Table"]
```
![Q1 diagram](images/1-whats-new-Q1.png)
Remember: Persistent streams keep stream IDs and watermarks for exactly-once brokerless ingestion.
Common mistake: Replacing Event Hubs when multiple downstream consumers need independent replay.

---

### Q2. Azure Databricks Lakeflow Connect Oracle Integrated CDC (GA)
```mermaid
flowchart LR
  A["Oracle Redo Logs"] --> B["Oracle LogMiner (CHECK)"]
  B --> C["Lakeflow Connect CDC"]
  C --> D["Managed Merge Pipeline"]
  D --> E["Unity Catalog Tables"]
```
![Q2 diagram](images/1-whats-new-Q2.png)
Remember: Integrated CDC reads Oracle LogMiner and merges into Unity Catalog in one pipeline.
Common mistake: Ignoring LogMiner CPU overhead or archive-log retention during outages.

---

### Q3. Azure Databricks AI Functions Asynchronous API (`ai_decide`) (GA)
```mermaid
flowchart LR
  A["External Orchestrator"] --> B["JSONL in UC Volume"]
  B --> C["Async Batch REST API"]
  C --> D["ai_decide Processing (CHECK)"]
  D --> E["Poll & Read Results"]
```
![Q3 diagram](images/1-whats-new-Q3.png)
Remember: Async batch APIs handle up to 50,000 requests (CHECK) without holding HTTP connections open.
Common mistake: Using async LLM batches for sub-second interactive requests or simple regex rules.

---

### Q4. Account-Level `RestrictWorkspaceAdmins` in Azure Databricks
```mermaid
flowchart TD
  A["Account Admin"] --> B["Account-Level Setting (CHECK)"]
  B --> C["Existing Workspaces"]
  B --> D["New Workspaces"]
  C --> E["Block Admin Overrides"]
  D --> E
```
![Q4 diagram](images/1-whats-new-Q4.png)
Remember: Enforcing `RestrictWorkspaceAdmins` at the account level makes every workspace secure by default.
Common mistake: Turning it on abruptly without checking CI/CD service principals or break-glass access.

---

### Q5. Azure Databricks Lakewatch Alerting Integrations
```mermaid
flowchart LR
  A["Lakewatch Alert"] --> B["Deduplicate by Alert"]
  B --> C["Microsoft Teams Card"]
  B --> D["PagerDuty Incident (CHECK)"]
```
![Q5 diagram](images/1-whats-new-Q5.png)
Remember: Workspace notification destinations route deduplicated alerts to Teams or PagerDuty.
Common mistake: Sending noisy warnings to PagerDuty or leaking PII sample rows into chat.

---

### Q6. Lakewatch Cribl Text Unwrapping & Run Stats
```mermaid
flowchart LR
  A["Cribl _raw Text"] --> B["Text Unwrapping (CHECK)"]
  B --> C["Run History Stats"]
  C --> D["Parsed vs Total Rows"]
  C --> E["Byte & Write Trends"]
```
![Q6 diagram](images/1-whats-new-Q6.png)
Remember: Run Stats expose silent data loss when a job succeeds but parses zero rows.
Common mistake: Using single-line text unwrapping on multi-line stack traces or JSON.

---

### Q7. Azure SQL Native `VECTOR` in `tedious` v20.6.0 & `mssql-python`
```mermaid
flowchart LR
  A["App / RAG Worker"] --> B["Native Binary VECTOR (CHECK)"]
  B --> C["v1 float32 or v2 float16"]
  C --> D["Azure SQL / SQL 2025"]
```
![Q7 diagram](images/1-whats-new-Q7.png)
Remember: Native binary `VECTOR` avoids slow, bloated JSON string serialization for embeddings.
Common mistake: Mixing `float16` and `float32` representations or using OLTP SQL for billion-vector search.

---

### Q8. DeepSeek V4.1 Flash (`1017`) Retirement Notice
```mermaid
flowchart LR
  A["Pinned Model 1017"] --> B["60-Day Notice (CHECK)"]
  B --> C["Offline Eval Harness"]
  C --> D["Migrate to 1214"]
```
![Q8 diagram](images/1-whats-new-Q8.png)
Remember: Abstract model endpoints behind aliases and run regression evals before every version swap.
Common mistake: Hardcoding dated model snapshots in dozens of notebooks without eval tests.

---

### Q9. AlloyDB for PostgreSQL Optimized AI Functions (GA)
```mermaid
flowchart LR
  A["SQL AI Query"] --> B["Online Proxy Training (CHECK)"]
  B --> C["Wait up to 60s"]
  C --> D["Stratified / Uncertainty Sample"]
  D --> E["Fast Local Scoring"]
```
![Q9 diagram](images/1-whats-new-Q9.png)
Remember: Proxy models distill remote LLMs into fast local models for cheap SQL-scale scoring.
Common mistake: Leaving 60-second blocking cold-start training enabled on low-latency OLTP endpoints.

---

### Q10. GCP Managed Service for Apache Spark Image Updates
```mermaid
flowchart LR
  A["Dataproc Rename (CHECK)"] --> B["New Images 2.3.43 / 3.0.9 / 4.0.4"]
  B --> C["Floating Alias 3.0 Shifts"]
  C --> D["Test in Staging First"]
```
![Q10 diagram](images/1-whats-new-Q10.png)
Remember: Dataproc on Compute Engine is now Managed Service for Apache Spark; pin prod images.
Common mistake: Using floating aliases in production and breaking jobs on overnight rollovers.

---

### Q11. Amazon S3 Tables `PutRows` Regional Expansion
```mermaid
flowchart LR
  A["App Producer"] --> B["NDJSON / Avro <= 50 MiB"]
  B --> C["S3 Tables PutRows (CHECK)"]
  C --> D["Atomic Request Check"]
  D --> E["Auto-Compacted Iceberg"]
```
![Q11 diagram](images/1-whats-new-Q11.png)
Remember: `PutRows` streams directly into Iceberg tables, but one bad row rejects the whole batch.
Common mistake: Streaming unvalidated dirty JSON without a client-side quarantine or DLQ.

---

### Q12. OpenAI Voyager (`GPT-Ada`) on Amazon Bedrock (Gated Preview)
```mermaid
flowchart LR
  A["AWS Enterprise"] --> B["Bedrock Gated Preview (CHECK)"]
  B --> C["GPT-Ada Evaluation"]
  C --> D["Shadow Traffic Only"]
```
![Q12 diagram](images/1-whats-new-Q12.png)
Remember: Use gated preview models only for shadow benchmarking under existing IAM and KMS controls.
Common mistake: Building production SLAs or sending regulated PII to uncertified preview models.

---

### Q13. Amazon S3 Files in AWS European Sovereign Cloud
```mermaid
flowchart LR
  A["Legacy File App / AI"] --> B["POSIX S3 Files (CHECK)"]
  B --> C["Single S3 Object Copy"]
  C --> D["EU Sovereign Boundary"]
```
![Q13 diagram](images/1-whats-new-Q13.png)
Remember: S3 Files exposes one S3 dataset as a shared POSIX file system inside EU boundaries.
Common mistake: Using POSIX file mounts for pure Spark/Athena scans instead of native S3 APIs.

---

### Q14. Amazon SQS Max Message Attributes Increased (10 to 100)
```mermaid
flowchart LR
  A["Producer"] --> B["100 Metadata Headers (CHECK)"]
  B --> C["SQS Standard / FIFO"]
  C --> D["Filter Without Body Parse"]
```
![Q14 diagram](images/1-whats-new-Q14.png)
Remember: Up to 100 attributes let consumers route and trace messages without parsing large bodies.
Common mistake: Putting raw PII in headers or using SQS when multi-consumer replay is needed.

---

### Q15. Amazon API Gateway REST APIs Native JWT Authorizers
```mermaid
flowchart LR
  A["Caller + OIDC JWT"] --> B["API Gateway Native Check (CHECK)"]
  B --> C["Valid Token"]
  C --> D["Backend / Agent Tool"]
  B --> E["Reject Before Lambda"]
```
![Q15 diagram](images/1-whats-new-Q15.png)
Remember: Native JWT validation blocks bad callers at the gateway without Lambda cold starts.
Common mistake: Assuming a valid JWT proves tenant-level row authorization in the backend.
