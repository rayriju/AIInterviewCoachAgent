# Visual Study Sheet: Scenario-Based Design (S1–S8)

> **CHECK:** Source URLs and specific numeric limits in this file are marked `Unconfirmed` in the source pack. Verify primary docs before citing.

---

### S1. Nightly ADF Watermark Reports "Succeeded" While Missing \$1.2M
```mermaid
flowchart LR
  A["OLTP Source"] --> B["Log-Based CDC (CHECK)"]
  B --> C["Idempotent MERGE"]
  C --> D["Count & Sum Gate"]
  D --> E["Gold / Finance BI"]
```
![Q1 diagram](images/3-scenarios-Q1.png)
Remember: Green pipeline status only means no crash—add log-based CDC plus a count/sum reconciliation gate.
Common mistake: Using `WHERE updated_at > @watermark` without overlap, missing in-flight commits and hard deletes.

---

### S2. Migrate 180 On-Prem Oracle RAC Tables (12 TB) Over 500 Mbps ExpressRoute
```mermaid
flowchart LR
  A["Oracle Standby / Data Box"] --> B["Seed Snapshot + SCN"]
  B --> C["ExpressRoute + Private Link"]
  C --> D["Lakeflow Oracle CDC (CHECK)"]
  D --> E["Unity Catalog Delta"]
```
![Q2 diagram](images/3-scenarios-Q2.png)
Remember: Seed 12 TB off-peak or via Data Box with an SCN, then resume with Lakeflow Oracle CDC over Private Link.
Common mistake: Running a 12 TB daytime full scan or letting Oracle archive logs expire before the seed finishes.

---

### S3. 250 B2B SaaS Tenants: Webhooks, Polling, 429s & Noisy Neighbor
```mermaid
flowchart LR
  A["Webhook -> APIM JWT"] --> B["Partitioned Event Hubs"]
  C["Metadata Control Table"] --> D["Gold vs Standard Pools"]
  D --> E["Per-Tenant Token Bucket"]
  B --> F["ADLS Gen2 / OneLake"]
  E --> F
```
![Q3 diagram](images/3-scenarios-Q3.png)
Remember: Isolate giant noisy tenants into separate worker pools and buffer webhooks behind APIM + Event Hubs.
Common mistake: Trusting `tenant_id` from the JSON body instead of the verified JWT claim, risking cross-tenant leaks.

---

### S4. 150,000 Tiny JSON Files/Hour (2 KB) Breaking Listing & BI
```mermaid
flowchart LR
  A["Event Hubs Capture"] --> B["64-256 MB Parquet"]
  C["BlobCreated -> Queue"] --> D["Auto Loader Notifications (CHECK)"]
  D --> E["Quarantine 1% Bad JSON"]
  E --> F["Delta OPTIMIZE Silver"]
```
![Q4 diagram](images/3-scenarios-Q4.png)
Remember: Stop `LIST` scans with Auto Loader notifications, quarantine bad JSON, and compact files (or buffer via Event Hubs).
Common mistake: Triggering one ADF pipeline run per file via Event Grid, hitting concurrency limits and huge API bills.

---

### S5. Single F64 Fabric Capacity Throttled by 9 AM Backfill
```mermaid
flowchart TD
  A["Split Fabric Capacities (CHECK)"] --> B["Prod BI / Serving Capacity"]
  A --> C["Heavy ETL / Backfill Capacity"]
  B -. "Zero-Copy Shortcut" .- C
  C --> D["Off-Peak Sliced Backfills"]
```
![Q5 diagram](images/3-scenarios-Q5.png)
Remember: Fabric pools Pipelines, Spark, and Power BI into one CU budget—isolate Serving BI from Heavy ETL/Backfill.
Common mistake: Splitting an F64 into two F32s without checking Power BI free-viewer licensing thresholds.

---

### S6. Fixing "Split-Brain" Cron Schedules Across 4 Tools
```mermaid
flowchart LR
  A["Single Control Plane (ADF / Airflow 3)"] --> B["Ingest + DQ Gate"]
  B --> C["dbt Silver / Gold"]
  C --> D["ML Feature Job"]
  D --> E["Power BI Refresh API"]
```
![Q6 diagram](images/3-scenarios-Q6.png)
Remember: Replace guessed clock offsets with one top-level control plane and event/asset readiness handoffs.
Common mistake: Refreshing Power BI on a fixed 05:00 cron, serving mixed-day stale numbers when upstream runs late.

---

### S7. 40 TB S3 Parquet + Cross-Cloud OneLake Shortcuts Costing \$35k/Month
```mermaid
flowchart TD
  A["40 TB Cold Archive in S3"] --> B["Shortcuts: Rare Ad-Hoc Only"]
  A --> C["Incremental Copy Hot Partitions"]
  C --> D["Local Azure Gold Delta"]
  D --> E["Power BI Direct Lake / Import"]
```
![Q7 diagram](images/3-scenarios-Q7.png)
Remember: Use cross-cloud shortcuts for rare exploration, but materialize hot Gold locally for high-QPS Power BI.
Common mistake: Pointing Power BI DirectQuery across clouds over S3 shortcuts, paying repeated egress fees on every click.

---

### S8. 11-Hour Regional Storage Outage Failover (Duplicates + Gaps)
```mermaid
flowchart LR
  A["Producer Outbox / Dual Stream"] --> B["Secondary Region Storage"]
  B --> C["Single Active Scheduler Lock"]
  C --> D["Rewind CDC 2x RPO (CHECK)"]
  D --> E["Idempotent MERGE Target"]
```
![Q8 diagram](images/3-scenarios-Q8.png)
Remember: Rewind CDC conservatively on failover and rely on idempotent `MERGE`—and never run both schedulers active.
Common mistake: Assuming Event Hubs Geo-DR replicates in-flight messages (it only replicates namespace metadata!).
