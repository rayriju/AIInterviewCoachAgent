# Topic 1: Ingestion and Orchestration — System Design Cases

### Q1. Design an enterprise hybrid ingestion and orchestration platform on Azure / Microsoft Fabric that ingests from on-premises OLTP databases (SQL Server, Oracle), external SaaS REST APIs, and partner SFTP/blob drops with strict network isolation and <15-minute SLA for critical tables.

Short answer (30 seconds):
Use a **three-pattern decoupled ingestion architecture** over **ExpressRoute + Private Endpoints**: (1) **Log-based CDC** (Fabric Mirroring / Debezium -> Event Hubs) for <15-min OLTP tables; (2) **Metadata-driven ADF/Fabric Pipelines** over an **HA SHIR cluster** for batch DBs; and (3) **Azure Functions + Storage Queue + Auto Loader** for rate-limited SaaS APIs and high-volume partner file drops. All raw data lands in **ADLS Gen2 / OneLake Bronze**, gated by schema-contract validation before Silver/Gold.

Detailed answer:
```mermaid
flowchart LR
    subgraph OnPrem["On-Premises Network"]
        SQL["SQL Server / Oracle OLTP"]
        SHIR["HA SHIR Cluster (2-4 Nodes)"]
        CDC["CDC / Debezium"]
    end

    subgraph External["External / SaaS"]
        API["Rate-Limited SaaS APIs"]
        Partner["Partner File Drops"]
    end

    subgraph AzureNet["Azure VNet (ExpressRoute + Private Link)"]
        Func["Azure Functions (Pagination + Backoff)"]
        EH["Azure Event Hubs"]
        EG["Event Grid + Storage Queue"]
        ADF["ADF / Fabric Data Factory (Metadata-Driven)"]
        Ctrl["Metadata Control DB (Watermarks & Status)"]
    end

    subgraph Lakehouse["OneLake / ADLS Gen2"]
        Landing["Landing Zone (7-day TTL)"]
        Bronze["Bronze (Immutable Raw + _rescued_data)"]
        Silver["Silver (Validated + Deduplicated)"]
        Gold["Gold (Curated Star Schema)"]
    end

    SQL --> CDC --> EH --> Bronze
    SQL --> SHIR --> ADF --> Bronze
    ADF <--> Ctrl
    API --> Func --> Landing
    Partner --> Landing --> EG --> Bronze
    Bronze -->|"Schema Contract Gate"| Silver --> Gold
```

1. **Network & Security:** ExpressRoute connects On-Premises to Azure VNet; all PaaS services (ADLS Gen2, Event Hubs, Azure SQL Control DB) have public access disabled and use **Private Endpoints**. Identities use **Managed Identities** (no static keys).
2. **Orchestration:** A single metadata-driven parent pipeline in ADF/Fabric reads `Ctrl` to orchestrate batch tables with per-table status logging for partial-retry recovery.
3. **Resilience:** Partner file drops trigger Event Grid -> Storage Queue -> Auto Loader (`Trigger.AvailableNow`) to prevent per-file orchestration storms.

How AI can speed this up (and what a human must check):
- AI can generate Bicep/Terraform for the Private Endpoints, Event Grid subscriptions, and metadata control DB schema.
- A human must validate ExpressRoute bandwidth sizing, SHIR node HA failover, and that CDC log retention on-prem does not fill transaction log disks.

Trade-offs and when NOT to use it:
- Do not build this full 3-pattern architecture for a small startup with 10 tables and no on-prem footprint—start with managed SaaS connectors (Fivetran/Airbyte) or simple Fabric Dataflows.

Azure / GCP / AWS equivalents (say where they are not equivalent):
- Azure: ADF/Fabric + SHIR + Event Hubs + Auto Loader + OneLake/ADLS Gen2.
- GCP: Datastream (CDC) + Cloud Composer (orchestration) + Cloud Run (APIs) + Pub/Sub + Dataflow/Dataproc + GCS/BigQuery.
- AWS: AWS DMS (CDC) + Step Functions/MWAA + Lambda (APIs) + S3 Event Notifications/SQS + Glue 6.1 + S3/Iceberg.

Likely follow-up question:
How do you prevent a burst of 500 concurrent SaaS API or partner file failures from triggering a PagerDuty alert storm?

Design judgement:
Route failed records/files to a **Dead-Letter Queue (DLQ)** and aggregate alerts at the **pipeline/batch level** (e.g., alert once if >5% of files fail or if the SLA window is breached), rather than alerting per individual file/API call.

Source: https://learn.microsoft.com/en-us/azure/architecture/solution-ideas/articles/enterprise-data-warehouse
Verified: 2026-12-28

---

### Q2. Design a cross-cloud event-driven and batch lakehouse ingestion architecture (AWS + GCP) where raw events land in AWS S3 (Iceberg) and curated analytics run in both AWS (Glue 6.1 / Athena) and GCP (BigQuery / Composer 3) without duplicating raw ingestion pipelines.

Short answer (30 seconds):
Ingest once into **AWS S3 (Apache Iceberg)** using **S3 Event Notifications -> SQS -> AWS Glue 6.1** (with OpenLineage to Glue Data Catalog). Expose the Iceberg tables to GCP **BigQuery** via **BigLake Metastore / BigQuery Omni** (or zero-egress scheduled Iceberg metadata sync), orchestrated by **AWS Step Functions** for S3 ingestion and **Cloud Composer 3** for cross-cloud Gold analytics.

Detailed answer:
```mermaid
flowchart LR
    subgraph Sources["Producers"]
        App["Microservices / Clickstream"]
        SaaS["SaaS Webhooks"]
    end

    subgraph AWS["AWS Ingestion & Lakehouse"]
        S3Raw["S3 Landing Bucket"]
        SQS["S3 Events -> SQS (+ DLQ)"]
        SFN["AWS Step Functions"]
        Glue["AWS Glue 6.1 (Spark 4.1.3 / Graviton)"]
        Iceberg["S3 Bronze/Silver (Apache Iceberg)"]
        Cat["Glue Data Catalog + OpenLineage"]
    end

    subgraph GCP["GCP Analytics & Orchestration"]
        Comp["Cloud Composer 3 (Scheduled Hibernation Dev)"]
        BigLake["BigLake / BigQuery Omni"]
        BQ["BigQuery Gold Marts"]
    end

    App --> S3Raw
    SaaS --> S3Raw
    S3Raw --> SQS --> SFN --> Glue --> Iceberg
    Glue --> Cat
    Iceberg <-->|"Zero-Copy Iceberg Metadata"| BigLake
    Comp --> BigLake --> BQ
```

1. **Single Ingestion Plane (AWS):** Avoids paying twice to ingest and store raw data. S3 Event Notifications push to SQS (with a DLQ for poison pills). Step Functions triggers **AWS Glue 6.1** (Graviton default) to compact and `MERGE` into Apache Iceberg tables on S3.
2. **Cross-Cloud Querying (GCP):** Instead of copying terabytes of raw Bronze data from S3 to GCS (incurring AWS egress fees), use **BigLake / BigQuery Omni** to query Iceberg tables in-place on AWS, materializing only aggregated **Gold** marts into BigQuery.
3. **Cost Control:** Dev/Test **Cloud Composer 3** environments use scheduled hibernation to cut idle GKE costs.

How AI can speed this up (and what a human must check):
- AI can generate the Step Functions ASL state machine, Glue 6.1 PySpark Iceberg `MERGE` script, and Composer 3 DAGs.
- A human must verify cross-cloud IAM federation (AWS IAM Role for BigQuery Omni), S3 egress costs if Gold materializations are large, and Iceberg v2/v3 compatibility between Glue 6.1 and BigLake.

Trade-offs and when NOT to use it:
- Do not use cross-cloud BigQuery Omni if your analytics require sub-second interactive joins between 10 TB S3 tables and 10 TB native BigQuery tables—cross-cloud network/compute overhead will hurt latency; consolidate into one cloud if possible.

Azure / GCP / AWS equivalents (say where they are not equivalent):
- AWS: S3 + SQS + Step Functions + Glue 6.1 + Iceberg.
- GCP: GCS + Pub/Sub + Cloud Composer 3 + Dataflow/Dataproc + BigLake/BigQuery.
- Azure: ADLS Gen2 + Event Grid/Queue + ADF/Fabric + Databricks/Fabric Spark + Delta Lake + OneLake Shortcuts (OneLake Shortcuts can similarly reference S3/GCS without copying data).

Likely follow-up question:
How do you handle schema evolution in Apache Iceberg when Glue 6.1 writes a new column and BigLake reads it?

Design judgement:
Apache Iceberg tracks column IDs (not just names/positions) in its metadata JSON, making additive schema evolution safe; ensure Glue 6.1 updates the Glue Data Catalog and BigLake refreshes its external table metadata before downstream BigQuery Gold queries run.

Source: https://cloud.google.com/bigquery/docs/omni-aws-create-external-table
Verified: 2026-12-28
