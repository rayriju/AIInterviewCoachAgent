# Topic 1: Ingestion and Orchestration — What's New (Last 7 Days: Dec 21–28, 2026)

### Q1. What changed in the December 2026 On-Premises Data Gateway release (version 3000.346), and how does it affect hybrid ingestion in Azure Data Factory and Microsoft Fabric?

Short answer (30 seconds):
The December 2026 On-Premises Data Gateway release (version 3000.346) strengthens gateway security, improves diagnostics and error-handling stability, and aligns query execution with the December 2026 Power BI Desktop release. For hybrid ingestion, it reduces transient connector failures and keeps on-premises-to-cloud dataflows and Fabric Data Factory pipelines consistent with local development.

Detailed answer:
In hybrid architectures where Azure Data Factory (ADF) or Microsoft Fabric Data Factory ingests from on-premises SQL Server, Oracle, or file shares, the On-Premises Data Gateway acts as the encrypted bridge without requiring inbound firewall ports. Version 3000.346 (December 2026) focuses on three areas:
1. Security hardening and diagnostics: Enhanced diagnostic logging makes it easier to isolate whether a pipeline timeout is caused by network latency, gateway CPU/memory saturation, or source database throttling.
2. Error-handling resilience: Improved stability for transient errors reduces silent hangs in long-running copy activities.
3. Query execution alignment: Matches the December 2026 Power BI Desktop engine, preventing mashup/Power Query folding discrepancies when promoting Dataflow Gen2 workloads from desktop authoring to scheduled Fabric pipelines.

How AI can speed this up (and what a human must check):
- AI can parse gateway diagnostic logs (`GatewayInfo*.log`) to correlate pipeline run IDs with memory spikes or mashup container crashes.
- A human must verify gateway cluster high-availability (HA) configuration, check that all nodes in a gateway cluster are upgraded to 3000.346 together (avoiding version skew), and validate that no custom connectors break after the upgrade.

Trade-offs and when NOT to use it:
- Do not use the On-Premises Data Gateway for high-throughput bulk ETL (terabytes/hour) over a single node; use Azure Data Factory Self-Hosted Integration Runtime (SHIR) or ExpressRoute/VPN with Private Link instead.
- Avoid upgrading production gateway clusters in-place during peak batch windows; test on a non-prod cluster first.

Azure / GCP / AWS equivalents (say where they are not equivalent):
- Azure: On-Premises Data Gateway (for Fabric Dataflows/Power BI) and Self-Hosted Integration Runtime (SHIR) for ADF/Synapse copy pipelines.
- GCP: No direct "gateway agent" equivalent; GCP relies on Cloud VPN / Cloud Interconnect with Private Service Connect, or Datastream/Dataflow workers running inside a VPC with Private IP.
- AWS: AWS Direct Connect / Site-to-Site VPN, or AWS DataSync Agent (for file/object transfer) and AWS Glue connections via VPC/ENI. Not equivalent because AWS DataSync is file/object-focused rather than a general-purpose Power Query/mashup gateway.

Likely follow-up question:
When would you choose Self-Hosted Integration Runtime (SHIR) over the On-Premises Data Gateway in an enterprise Azure/Fabric migration?

Design judgement:
For pure Dataflow Gen2 / Power BI semantic model refreshes, use the On-Premises Data Gateway in a multi-node HA cluster. For high-volume Copy Activity or Parquet/Delta ingestion into OneLake/ADLS Gen2, prefer SHIR (or migrate to VNet Data Gateway if the source is in an Azure VNet) because SHIR scales out copy parallelism more predictably.

Source: https://learn.microsoft.com/en-us/data-integration/gateway/service-gateway-monthly-updates (December 2026)
Verified: 2026-12-28

---

### Q2. How do Fabric Observability Insights (Preview) and the Fabric SKU Estimator (Preview) help architects design and operate ingestion pipelines in Microsoft Fabric?

Short answer (30 seconds):
Fabric Observability Insights (Preview) uses operations agents and Fabric-native context to help engineers investigate pipeline failures faster at the workspace level. The Fabric SKU Estimator (Preview) replaces the older Capacity Calculator to help architects size compute capacity (F-SKUs) for Data Factory pipelines and mixed Fabric workloads before deployment.

Detailed answer:
1. **Fabric Observability Insights (Preview):** Traditional ADF/Fabric monitoring requires correlating activity runs, Spark driver logs, and capacity metrics manually. Observability Insights surfaces workspace-level context and uses operations agents to pinpoint root causes of pipeline failures (e.g., throttling, schema drift, or downstream warehouse locks).
2. **Fabric SKU Estimator (Preview):** Sizing a Fabric capacity for ingestion + transformation is tricky because Data Factory pipelines, Spark notebooks, and Warehouse queries share the same Capacity Units (CUs). The SKU Estimator models expected ingestion volume, concurrency, and transformation complexity to recommend an appropriate F-SKU, reducing the risk of capacity throttling (interactive/background rejection) in production.

How AI can speed this up (and what a human must check):
- AI (via Fabric operations agents) can summarize failure patterns across dozens of pipeline runs and suggest remediation steps.
- A human must validate that the SKU Estimator's assumptions (e.g., peak concurrency, burst/smoothing behavior, and retry storms) match real-world SLAs, and must verify that Observability Insights does not expose sensitive payload data in shared workspace logs.

Trade-offs and when NOT to use it:
- Both features are in **Preview**—do not rely on Preview observability agents as your sole production alerting mechanism; keep Azure Monitor / Log Analytics alerts for critical SLA breaches.
- The SKU Estimator is a planning tool, not a substitute for load testing with representative data volumes.

Azure / GCP / AWS equivalents (say where they are not equivalent):
- Azure: Fabric Observability Insights (Preview) + Fabric SKU Estimator (Preview); in standalone ADF, Azure Monitor + Log Analytics + Azure Pricing Calculator.
- GCP: Cloud Monitoring / Cloud Logging + GCP Pricing Calculator + Recommender. Not equivalent in unified CU capacity estimation because GCP services (Dataflow, BigQuery, Composer) are billed per-job/slot/environment rather than a single shared F-SKU.
- AWS: Amazon CloudWatch + AWS X-Ray + AWS Pricing Calculator. Not equivalent to Fabric's shared CU model because AWS Glue, Step Functions, and Redshift are billed independently.

Likely follow-up question:
How does Fabric's shared Capacity Unit (CU) model affect ingestion pipeline design compared to standalone Azure Data Factory's pay-per-activity-run model?

Design judgement:
In Fabric, schedule heavy batch ingestion pipelines outside peak interactive Power BI hours to leverage capacity smoothing, or isolate critical ingestion workloads onto a dedicated F-SKU capacity so ad-hoc BI queries cannot throttle ingestion SLAs.

Source: https://blog.fabric.microsoft.com/en-us/blog/ (December 2026)
Verified: 2026-12-28

---

### Q3. What did Google Cloud Dataflow add in December 2026 for batch job resilience and launcher VM placement?

Short answer (30 seconds):
In December 2026, Google Cloud Dataflow added **Batch Job Pause & Resume**—allowing long-running batch jobs to be paused and resumed while preserving completed work state—and **Flexible Launcher VM Placement** (Dec 15, 2026) for Flex Templates, which falls back across second- and fourth-generation Compute Engine machine types and zones when explicit parameters are omitted.

Detailed answer:
1. **Batch Job Pause & Resume:** Previously, stopping a long-running Dataflow batch job meant cancelling or draining it, losing in-flight progress. Pause & Resume preserves completed work state across interruptions, enabling lower-priority batch jobs to yield hardware resources (such as GPUs or high-memory VMs) to urgent workloads and resume later.
2. **Flexible Launcher VM Placement (Dec 15, 2026):** Dataflow Flex Templates use a launcher VM to stage and submit the pipeline graph. If a specific zone or machine type experiences a stockout, job submission fails. With flexible placement, Dataflow can automatically select zones and fall back across 2nd-gen and 4th-gen Compute Engine machine types when explicit parameters aren't provided.
3. **Auto VM Selection Machine Families (Dec 8, 2026):** The `auto_vm_selection_machine_families` service option lets engineers restrict worker VMs to specific machine families and set a custom priority order.

How AI can speed this up (and what a human must check):
- AI can generate Dataflow Flex Template deployment scripts and Terraform/gcloud configurations with `auto_vm_selection_machine_families` tuned to workload profiles.
- A human must check that any external sinks (e.g., BigQuery, Cloud SQL, or third-party APIs) are idempotent when a paused batch job resumes, and verify that flexible zone fallback complies with data residency/egress policies.

Trade-offs and when NOT to use it:
- Do not rely on Pause & Resume for streaming jobs (streaming uses drain/update/snapshot).
- Do not leave launcher VM zone selection unrestricted if your pipeline must run in a single specific zone for ultra-low-latency access to a zonal resource or strict compliance boundary.

Azure / GCP / AWS equivalents (say where they are not equivalent):
- GCP: Google Cloud Dataflow (Batch Pause & Resume, Flex Template flexible launcher placement).
- Azure: Azure Data Factory / Synapse Spark / Databricks. ADF pipelines can be cancelled/rerun from failed activity, and Databricks supports job clusters with spot/on-demand fallback, but ADF has no native "pause mid-Spark-stage and resume state" equivalent.
- AWS: AWS Glue (Job Bookmarks track processed input files/partitions, but do not pause/resume mid-execution state) and Amazon EMR / Glue Flex execution.

Likely follow-up question:
How do you ensure end-to-end idempotency when a paused Dataflow batch job resumes and writes to BigQuery or Cloud Storage?

Design judgement:
Use Dataflow's built-in `WRITE_TRUNCATE` on staged partitions or BigQuery Storage Write API with deterministic insert IDs/merge keys, rather than raw `WRITE_APPEND`, so resumed stages never create duplicate rows.

Source: https://cloud.google.com/dataflow/docs/release-notes (December 2026)
Verified: 2026-12-28

---

### Q4. How do Cloud Composer 3's December 2026 updates—scheduled hibernation/resumption and custom Kubernetes service accounts—improve orchestration cost and security?

Short answer (30 seconds):
In December 2026, Google Cloud Composer 3 added **scheduled hibernation and resumption** to cut costs on non-production environments during idle hours, and **custom Kubernetes service accounts** for fine-grained workload identity control.

Detailed answer:
1. **Scheduled Hibernation & Resumption:** Cloud Composer environments run managed GKE-based Airflow schedulers, workers, and web servers continuously, which is expensive for dev/test/staging environments that are only used during business hours. Scheduled hibernation automatically scales down/suspends environment compute on a schedule and resumes it before engineers or nightly test DAGs need it.
2. **Custom Kubernetes Service Accounts in Composer 3:** Previously, Airflow tasks in an environment shared broader environment-level service account permissions. Supporting custom Kubernetes service accounts allows architects to enforce least-privilege IAM per workload/DAG namespace, isolating sensitive ingestion pipelines (e.g., PII/finance) from general analytics DAGs.

How AI can speed this up (and what a human must check):
- AI can draft Terraform/gcloud schedules for dev/test Composer hibernation and generate least-privilege IAM/Workload Identity bindings for custom Kubernetes service accounts.
- A human must check that hibernation schedules do not overlap with scheduled integration tests or SLAs, and verify that Workload Identity bindings map correctly to GCP IAM roles without granting unintended project-wide permissions.

Trade-offs and when NOT to use it:
- **Never** enable scheduled hibernation on production Composer environments that host event-driven sensors, continuous micro-batch DAGs, or ad-hoc SLA-bound triggers.
- Avoid over-fragmenting into too many custom service accounts if your team lacks automated IAM/Terraform governance, as it can complicate debugging.

Azure / GCP / AWS equivalents (say where they are not equivalent):
- GCP: Cloud Composer 3 (managed Apache Airflow).
- Azure: Azure Data Factory Managed Airflow (or Fabric Data Factory). ADF Managed Airflow allows pausing/stopping the Airflow environment, though it is not identical to Composer 3's GKE-native scheduled hibernation + custom K8s service account model.
- AWS: Amazon Managed Workflows for Apache Airflow (MWAA). MWAA does not have a native "scheduled hibernation" toggle (teams typically use Lambda/EventBridge to delete/recreate or scale workers to min=1, though MWAA minimum environment cost remains).

Likely follow-up question:
When should you use Cloud Composer (Airflow) versus Cloud Workflows or Dataform for orchestration on GCP?

Design judgement:
Use Cloud Composer 3 when you need complex cross-system DAGs, Python-based custom operators, or multi-cloud orchestration. Use Cloud Workflows for lightweight serverless API/event orchestration, and Dataform for pure BigQuery SQLelt transformations.

Source: https://cloud.google.com/composer/docs/release-notes (December 2026)
Verified: 2026-12-28

---

### Q5. What are the key ingestion and lakehouse orchestration benefits of AWS Glue 6.1 and Incremental Refresh for Apache Iceberg Materialized Views (late Nov–Dec 2026)?

Short answer (30 seconds):
AWS Glue 6.1 (GA late Nov 2026) runs on Apache Spark 4.1.3 and Python 3.14 with Graviton-based workers by default, delivering better price-performance. In December 2026, AWS Glue also added **Incremental Refresh for Apache Iceberg Materialized Views** and automatic **OpenLineage** tracking into the Data Catalog, reducing full-table re-scans and automating end-to-end lineage.

Detailed answer:
1. **AWS Glue 6.1:** Upgrading to Spark 4.1.3 and Python 3.14 on Graviton (ARM64) workers by default lowers compute cost per DPU-hour while giving engineers modern Spark SQL/Python features.
2. **Incremental Refresh for Iceberg Materialized Views:** Instead of recomputing entire analytical materialized views on every ingestion cycle, Glue (and EMR 8.2) can now incrementally refresh Iceberg materialized views by processing only modified row sets since the last refresh.
3. **OpenLineage & Operational System Tables:** Glue ETL jobs can automatically emit OpenLineage metadata directly into the AWS Glue Data Catalog, and engineers can query operational system tables for Glue ETL job telemetry without building custom log-parsing pipelines.

How AI can speed this up (and what a human must check):
- AI can help migrate PySpark/Glue 4.0/5.0 scripts to Python 3.14 / Spark 4.1.3 by flagging deprecated APIs and rewriting UDFs.
- A human must verify that any native C/C++ Python wheels or custom JARs used in Glue jobs are compatible with **Graviton (ARM64)** and Spark 4.1.3 before switching production jobs to Glue 6.1.

Trade-offs and when NOT to use it:
- Do not blindly upgrade to Glue 6.1 if your job depends on x86-only third-party JNI/JAR libraries that lack ARM64 builds (override worker type if needed).
- Incremental refresh for Iceberg materialized views is ideal for append/merge-heavy analytical tables; if the underlying table undergoes frequent full-partition overwrites or schema-breaking changes, incremental refresh may fall back to a full recompute.

Azure / GCP / AWS equivalents (say where they are not equivalent):
- AWS: AWS Glue 6.1 (Spark 4.1.3, Graviton default) + Iceberg Materialized Views + Glue Data Catalog OpenLineage.
- Azure: Azure Databricks / Microsoft Fabric Spark. Fabric supports Direct Lake and Materialized Lake Views, and Microsoft Purview captures lineage, though Purview lineage is not identical to Glue's native OpenLineage-to-Catalog push.
- GCP: Dataproc Serverless (Spark) + BigLake / BigQuery Materialized Views + Dataplex Data Lineage (OpenLineage-compatible).

Likely follow-up question:
How do you handle a Glue 6.1 migration when a legacy ETL job relies on a third-party x86-only connector JAR?

Design judgement:
Pin the legacy job to an explicit x86 worker type or isolate the x86 extraction step into a lightweight ingestion job writing raw Parquet/Iceberg to S3, then run downstream Glue 6.1 transformations on Graviton workers.

Source: https://docs.aws.amazon.com/glue/latest/dg/release-notes.html (December 2026)
Verified: 2026-12-28
