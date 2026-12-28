# Part 1: What's New (December 2026)

> **Note on Sources:** Updates below are compiled from official Microsoft Learn, Google Cloud, and AWS documentation/release notes retrieved via web search for December 2026. Preview/Beta features are explicitly marked.

---

### Q1: What are Data Agent Topics and Schema Object Descriptions in Microsoft Fabric (GA), and why do they matter for enterprise NL2SQL?
**Short answer (what I say in the first 30 seconds):**  
In December 2026, Microsoft Fabric made Data Agent Topics and Schema Object Descriptions Generally Available. Topics let architects group subject-specific business rules and instructions for the AI agent, while Schema Object Descriptions attach explicit business definitions to SQL tables and columns so the agent generates accurate queries without hallucinating joins or metrics.

**Detailed answer:**  
Enterprise databases often use cryptic table names (e.g., `FCT_SLS_01`) and complex business logic. Previously, NL2SQL agents struggled because they lacked domain context. With Topics (GA), you can define scoped instructions—such as how "Net Revenue" is calculated for Finance vs. Sales—and with Schema Object Descriptions (GA), you can annotate tables, views, and columns with plain-English business metadata. Both are supported on the standard Fabric runtime.

**How AI can speed this up:**  
AI can scan existing dbt models, SQL views, or Power BI semantic model descriptions to auto-generate draft Schema Object Descriptions and Topic instructions, which a human data steward then reviews and approves.

**Trade-offs and when NOT to use it:**  
Do not rely on Data Agent Topics to fix a poorly modeled warehouse. If your underlying tables have ambiguous grain or circular joins, prompt instructions alone will still produce inconsistent SQL. Fix the semantic model or gold-layer views first.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Microsoft Fabric Data Agent (Topics & Schema Object Descriptions).
- **GCP:** BigQuery Conversational Analytics / Gemini in BigQuery (uses Data Catalog / Dataplex metadata, though not packaged identically as "Topics").
- **AWS:** Amazon Q in QuickSight / AWS Glue Data Catalog semantic metadata (not a direct 1:1 equivalent to Fabric's Lakehouse/Warehouse Data Agent Topics).

**Likely follow-up question:**  
How do you govern who can edit Data Agent Topics so business definitions don't drift?

**Source:**  
https://learn.microsoft.com/en-us/fabric/fundamentals/whats-new

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q2: What is Fabric Data Warehouse GPU Query Acceleration (Preview), and when would you enable it?
**Short answer (what I say in the first 30 seconds):**  
It is an Early Access Preview feature in Microsoft Fabric Data Warehouse that uses NVIDIA accelerated computing to speed up eligible T-SQL queries—targeting up to 7x faster performance under high concurrency—without requiring any code rewrites.

**Detailed answer:**  
Analytical workloads with heavy aggregations, joins, and scans often bottleneck on CPU under high user concurrency. Fabric Data Warehouse GPU Query Acceleration offloads eligible T-SQL operations to NVIDIA GPUs transparently. Because it requires no T-SQL changes, existing Power BI Direct Lake or T-SQL reporting workloads can benefit automatically once enabled.

**How AI can speed this up:**  
AI can analyze query history (`queryinsights` views) to identify CPU-bound, high-concurrency T-SQL queries that are the best candidates for GPU acceleration before you request Early Access.

**Trade-offs and when NOT to use it:**  
It is currently in **Preview** (Early Access), so do not depend on it for production SLAs yet. Also, simple point lookups or small-table queries won't see meaningful gains; it is meant for heavy analytical scans and high-concurrency BI workloads.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Fabric Data Warehouse GPU Query Acceleration (Preview).
- **GCP:** BigQuery (uses Google's custom Dremel/TPU/hardware-accelerated execution under the hood, not user-toggled NVIDIA GPU acceleration).
- **AWS:** Amazon Redshift (uses Graviton/RA3 instances; no direct NVIDIA GPU T-SQL acceleration toggle).

**Likely follow-up question:**  
How do you benchmark whether a workload actually benefits from GPU acceleration versus just scaling Fabric capacity (F-SKUs)?

**Source:**  
https://learn.microsoft.com/en-us/fabric/fundamentals/whats-new

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q3: What changed in the Improved NL2SQL Engine for Microsoft Fabric Data Agent (Preview)?
**Short answer (what I say in the first 30 seconds):**  
The improved NL2SQL engine (Preview) in Fabric Data Agent adds example-query pattern matching and automated clarifying questions when a user's prompt is ambiguous, improving accuracy across lakehouses, warehouses, and mirrored databases.

**Detailed answer:**  
When users ask vague questions like "Show me top customers," an NL2SQL engine can guess wrong (by revenue? by order count? this year?). The Preview engine addresses this by matching against curated example queries (few-shot SQL patterns) and asking clarifying questions before executing SQL, increasing transparency and trust.

**How AI can speed this up:**  
AI can mine historical BI/SQL query logs to extract the top 50 most common business questions and generate candidate example-query pairs for the Data Agent.

**Trade-offs and when NOT to use it:**  
Because it is in **Preview**, behavior and latency may change. Avoid exposing it to external/unvetted users without strict row-level security (RLS) and column-level security (CLS) enforced at the warehouse/lakehouse layer.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Fabric Data Agent NL2SQL Engine (Preview).
- **GCP:** Gemini in BigQuery / Looker Conversational Analytics.
- **AWS:** Amazon Q Developer / Amazon Q in QuickSight.

**Likely follow-up question:**  
How do you evaluate NL2SQL accuracy in CI/CD before deploying a Data Agent to business users?

**Source:**  
https://learn.microsoft.com/en-us/fabric/fundamentals/whats-new

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q4: What is the significance of Time Series Visualization reaching GA in Fabric Real-Time Dashboards?
**Short answer (what I say in the first 30 seconds):**  
Time Series visualization in Fabric Real-Time Dashboards is now Generally Available, giving operations and IoT teams native, interactive time-window navigation, comparison, and customization on top of Eventhouse/KQL data.

**Detailed answer:**  
Real-Time Intelligence in Fabric relies on Eventhouse (KQL databases) for high-velocity telemetry. Making Time Series visualization GA means teams can build production-grade operational dashboards with zoom, pan, and multi-series comparison out of the box without exporting data to external tools.

**How AI can speed this up:**  
AI can generate KQL queries from natural language to populate Time Series tiles and suggest anomaly thresholds.

**Trade-offs and when NOT to use it:**  
Do not use Real-Time Dashboards for heavy financial/compliance reporting that requires complex star-schema joins and pixel-perfect pagination—use Power BI Semantic Models for that.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Fabric Real-Time Dashboards (Eventhouse / KQL).
- **GCP:** Cloud Monitoring Dashboards / Looker Studio on BigQuery.
- **AWS:** Amazon Managed Grafana / Amazon CloudWatch Dashboards.

**Likely follow-up question:**  
When would you choose Power BI Direct Lake over a Fabric Real-Time Dashboard?

**Source:**  
https://learn.microsoft.com/en-us/fabric/fundamentals/whats-new

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q5: What are the key December 2026 updates in Azure Databricks (Zerobus Ingest & Oracle CDC)?
**Short answer (what I say in the first 30 seconds):**  
Azure Databricks introduced Zerobus Ingest persistent streams in Beta (Preview), an Oracle integrated CDC connector, and account-level controls to restrict workspace admins across all workspaces.

**Detailed answer:**  
Zerobus Ingest (Beta) simplifies high-throughput streaming ingestion directly into Delta tables without managing complex intermediate Kafka/Event Hubs boilerplate. The Oracle integrated CDC connector streamlines replicating transactional Oracle databases into the Lakehouse. Account-level workspace admin restrictions strengthen governance by preventing local workspace admins from bypassing central Unity Catalog or security policies.

**How AI can speed this up:**  
AI can generate Unity Catalog governance policies and automate schema-drift handling rules for CDC pipelines.

**Trade-offs and when NOT to use it:**  
Zerobus Ingest persistent streams are in **Beta (Preview)**—do not use them for mission-critical production SLAs yet; use Event Hubs + Spark Structured Streaming or Auto Loader for GA production workloads.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Azure Databricks (Zerobus Ingest Beta, Oracle CDC).
- **GCP:** Datastream (for Oracle CDC) + Pub/Sub + Dataflow.
- **AWS:** AWS DMS (for Oracle CDC) + Kinesis / MSK + Glue/EMR.

**Likely follow-up question:**  
How does Databricks' integrated Oracle CDC compare to using Azure Data Factory or Debezium?

**Source:**  
https://learn.microsoft.com/en-us/azure/databricks/release-notes/product/2026/december

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q6: What does the December 2026 On-Premises Data Gateway (v3000.346) release bring for hybrid architectures?
**Short answer (what I say in the first 30 seconds):**  
Version 3000.346 of the On-Premises Data Gateway focuses on security, stability, diagnostics, and authentication improvements while aligning gateway query execution with the December 2026 Power BI Desktop release.

**Detailed answer:**  
In hybrid Azure/Fabric architectures, the On-Premises Data Gateway bridges private on-prem SQL Server, Oracle, or file shares to Fabric Dataflows, Pipelines, and Power BI without opening inbound firewall ports. Keeping the gateway updated ensures TLS/authentication compliance and prevents query-folding or connector mismatches between Desktop and the cloud service.

**How AI can speed this up:**  
AI can parse gateway diagnostic logs to pinpoint slow mashup engine steps, memory pressure, or intermittent network drops.

**Trade-offs and when NOT to use it:**  
Do not use an On-Premises Data Gateway for high-volume bulk ELT (terabytes of data); use Azure Data Factory Self-Hosted Integration Runtime (SHIR) or ExpressRoute/VPN with Private Endpoints instead.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** On-Premises Data Gateway (for Fabric/Power BI) / SHIR (for ADF).
- **GCP:** Cloud VPN / Interconnect + Datastream or Data Fusion.
- **AWS:** AWS Direct Connect / Site-to-Site VPN + AWS DataSync or Glue.

**Likely follow-up question:**  
How do you design high availability for the On-Premises Data Gateway?

**Source:**  
https://learn.microsoft.com/en-us/fabric/fundamentals/whats-new

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q7: What is the BigQuery Pipelines & Connections page (GA, Dec 14, 2026), and how does it simplify orchestration?
**Short answer (what I say in the first 30 seconds):**  
On December 14, 2026, BigQuery made the unified *Pipelines & connections* console page Generally Available, merging legacy data transfers, scheduling, and scheduled queries into a single management pane.

**Detailed answer:**  
Previously, BigQuery users had to jump between BigQuery Data Transfer Service, Scheduled Queries, and external connection configs to debug a failed refresh. The unified Pipelines & connections page consolidates these into one operational view, making it faster to trace failed runs, inspect connection health, and manage schedules.

**How AI can speed this up:**  
AI can summarize recurring transfer failure logs and suggest IAM permission or schema-mismatch fixes.

**Trade-offs and when NOT to use it:**  
For complex multi-system DAGs with cross-cloud dependencies, Python operators, or intricate retry/branching logic, still use Cloud Composer (managed Airflow) rather than BigQuery's built-in scheduler.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Microsoft Fabric Pipelines / Azure Data Factory Studio.
- **GCP:** BigQuery Pipelines & Connections (GA).
- **AWS:** Amazon Redshift Query Editor v2 Scheduled Queries / AWS Glue Workflows.

**Likely follow-up question:**  
When do you outgrow BigQuery scheduled queries and move to Cloud Composer or Dataform?

**Source:**  
https://cloud.google.com/bigquery/docs/release-notes

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q8: What are BigQuery's December 2026 updates for SQL Translation Optimization (Preview) and Apache Iceberg V3?
**Short answer (what I say in the first 30 seconds):**  
In December 2026, BigQuery added automated query optimization suggestions to its interactive SQL translator (Preview, Dec 3) to reduce slot and byte consumption, and added native `GEOGRAPHY` data type support for managed Apache Iceberg V3 tables (Dec 10).

**Detailed answer:**  
When migrating from Teradata, Snowflake, or Redshift to BigQuery, literal SQL translations often scan too many bytes. The Preview optimization suggestions flag inefficient patterns (like missing partition filters or suboptimal joins) during translation. Meanwhile, `GEOGRAPHY` support in managed Iceberg V3 tables lets geospatial workloads stay on open Iceberg storage without converting to proprietary BigQuery tables.

**How AI can speed this up:**  
AI accelerates legacy SQL-to-BigQuery migrations by explaining *why* a translated query is expensive and rewriting it to use clustering/partitioning.

**Trade-offs and when NOT to use it:**  
The SQL translation optimizer is in **Preview**—always validate rewritten queries for semantic equivalence (especially `NULL` handling and time-zone logic) before cutting over production.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Microsoft Fabric / Azure Synapse SQL translation & OneLake Delta/Iceberg interoperability.
- **GCP:** BigQuery SQL Translator (Preview) & Managed Apache Iceberg V3.
- **AWS:** AWS Schema Conversion Tool (SCT) & Amazon Redshift / Athena Iceberg tables.

**Likely follow-up question:**  
How do you validate data parity after translating thousands of legacy SQL scripts to BigQuery?

**Source:**  
https://cloud.google.com/bigquery/docs/release-notes

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q9: What changed in Google Cloud Dataflow in December 2026 regarding VM placement and machine families?
**Short answer (what I say in the first 30 seconds):**  
Dataflow added Flexible Launcher VM Placement (Dec 15, 2026) to avoid zone/capacity stockouts for Flex Templates, and Auto VM Selection Machine Family Restrictions (Dec 8, 2026) so teams can restrict and prioritize worker VM families.

**Detailed answer:**  
Flex Template jobs previously failed if the single requested zone lacked capacity for the launcher VM. Now, if no zone is specified, Dataflow dynamically picks an available zone and falls back across compatible 2nd and 4th-gen Compute Engine machine types. Additionally, `auto_vm_selection_machine_families` lets architects enforce cost/compliance rules (e.g., preferring N2D or C3) while still using autoscaling.

**How AI can speed this up:**  
AI can analyze Dataflow job metrics and Compute Engine pricing to recommend the optimal `auto_vm_selection_machine_families` priority list.

**Trade-offs and when NOT to use it:**  
Over-restricting machine families can reintroduce stockout failures during peak regional demand; always include at least 2–3 fallback families.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Azure Databricks / Azure Stream Analytics (Databricks uses instance pools and spot fallback).
- **GCP:** Cloud Dataflow.
- **AWS:** AWS Glue / Amazon EMR / Managed Service for Apache Flink.

**Likely follow-up question:**  
How do you handle Compute Engine stockouts in mission-critical streaming pipelines?

**Source:**  
https://cloud.google.com/dataflow/docs/release-notes

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q10: What are the December 2026 Vertex AI API and Workbench updates architects should know?
**Short answer (what I say in the first 30 seconds):**  
Vertex AI introduced a new `Detector` resource in `v1`/`v1beta1` APIs for managing scanning configs, rolled out breaking schema changes (making `index` mandatory in step schemas and removing `temperature` from `AgentModelConfig`), and ended support for legacy Python 3.10 Agent Platform Workbench images on December 15, 2026.

**Detailed answer:**  
Architects maintaining GenAI agent pipelines on Vertex AI must update client SDKs and Terraform/CI configs to handle the breaking `AgentModelConfig` and step schema changes, and migrate off Python 3.10 Workbench images because they no longer receive CVE security patches.

**How AI can speed this up:**  
AI coding assistants can scan your codebase for deprecated `AgentModelConfig.temperature` references and Python 3.10 Dockerfiles, generating migration PRs automatically.

**Trade-offs and when NOT to use it:**  
Never pin production agent pipelines to unmaintained base images; always automate image-upgrade checks in CI/CD.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Azure AI Foundry (formerly Azure AI Studio).
- **GCP:** Vertex AI.
- **AWS:** Amazon Bedrock / Amazon SageMaker AI.

**Likely follow-up question:**  
How do you manage breaking API/SDK changes in production GenAI platforms without downtime?

**Source:**  
https://cloud.google.com/vertex-ai/docs/release-notes

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q11: What are the key features of Amazon EMR 8.2 LTS (December 2026)?
**Short answer (what I say in the first 30 seconds):**  
Amazon EMR 8.2 LTS brings Apache Spark 4.1.3, Apache Iceberg 1.11.0, and Delta Lake 4.2.0, along with concurrent Delta Lake writes on S3 without DynamoDB, incremental materialized views on Iceberg, and Trusted Identity Propagation to Lake Formation and S3.

**Detailed answer:**  
Two huge architectural wins in EMR 8.2:
1. **Concurrent Delta Lake writes via S3 conditional writes:** Eliminates the need for a separate DynamoDB lock table for multi-cluster Delta writes.
2. **Trusted Identity Propagation:** End-user identities flow from Spark jobs/notebooks all the way to AWS Lake Formation and S3 for fine-grained, audited access control.

**How AI can speed this up:**  
AI can help migrate legacy Spark 3.x jobs to Spark 4.1.3 by flagging deprecated APIs and rewriting PySpark/SQL code.

**Trade-offs and when NOT to use it:**  
If your team has zero Spark/cluster-tuning expertise and runs simple, short-lived ETL jobs, use AWS Glue serverless instead of managing EMR clusters.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Azure Databricks / Microsoft Fabric Spark.
- **GCP:** Cloud Dataproc.
- **AWS:** Amazon EMR 8.2 LTS.

**Likely follow-up question:**  
How does S3 conditional writes eliminate DynamoDB for Delta Lake concurrency?

**Source:**  
https://docs.aws.amazon.com/emr/latest/ReleaseGuide/emr-release-notes.html

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q12: What are the December 2026 AWS Glue updates for SaaS ingestion and data lineage?
**Short answer (what I say in the first 30 seconds):**  
AWS Glue added 100 native SaaS/REST-API connectors (including AI providers, finance, and HR tools), automatic Spark job version upgrades, and built-in column-level lineage (via OpenLineage) in the AWS Glue Data Catalog.

**Detailed answer:**  
The 100 native connectors reduce custom Python/Lambda ingestion boilerplate. Built-in OpenLineage capture in Glue Data Catalog automatically builds queryable column-level dependency graphs across Glue, EMR, and SageMaker, which is critical for impact analysis and regulatory audits.

**How AI can speed this up:**  
AI can query the Glue Data Catalog lineage graph to automatically generate impact-analysis reports before a schema change is deployed.

**Trade-offs and when NOT to use it:**  
For ultra-low-latency (sub-second) SaaS event streaming, use webhooks + EventBridge/Kinesis rather than batch Glue SaaS connectors.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Azure Data Factory / Fabric Data Factory (300+ connectors) + Microsoft Purview (for lineage).
- **GCP:** Cloud Data Fusion / BigQuery Data Transfers + Dataplex (for lineage).
- **AWS:** AWS Glue + Glue Data Catalog.

**Likely follow-up question:**  
How does OpenLineage-based column lineage help during a breaking upstream schema change?

**Source:**  
https://aws.amazon.com/about-aws/whats-new/2026/12/

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q13: What did Amazon Redshift release in late 2026 for Graviton hardware and Apache Iceberg?
**Short answer (what I say in the first 30 seconds):**  
Amazon Redshift launched Graviton-powered RG instances for better price-performance, added `AS OF TIMESTAMP` time-travel queries for Apache Iceberg tables, and expanded result caching to Iceberg tables secured with Lake Formation.

**Detailed answer:**  
RG instances leverage AWS Graviton processors to lower cost-per-vCPU for analytics and AI agent workloads. Supporting `AS OF TIMESTAMP` and result caching on Lake Formation-governed Iceberg tables bridges the gap between open lakehouse storage and traditional warehouse performance.

**How AI can speed this up:**  
AI can analyze Redshift `STL_QUERY` / `SYS_QUERY_HISTORY` logs to identify repetitive Iceberg queries that will benefit most from result caching and RG instance sizing.

**Trade-offs and when NOT to use it:**  
Do not use provisioned Redshift RG clusters for sporadic, spiky workloads; use Redshift Serverless instead.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Microsoft Fabric Data Warehouse / Azure Synapse Dedicated SQL Pool.
- **GCP:** BigQuery.
- **AWS:** Amazon Redshift.

**Likely follow-up question:**  
When would you query Iceberg tables via Redshift Spectrum/native integration versus Amazon Athena?

**Source:**  
https://aws.amazon.com/about-aws/whats-new/2026/12/

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q14: What is new in Amazon Bedrock's console and model lineup (Amazon Ergo) in late 2026?
**Short answer (what I say in the first 30 seconds):**  
Amazon Bedrock rolled out a redesigned console centered on `bedrock-runtime` with OpenAI/Anthropic-compatible APIs, and introduced **Amazon Ergo**, a fast, low-cost frontier open-weight model optimized for agentic software engineering.

**Detailed answer:**  
Unifying the Bedrock console around `bedrock-runtime` simplifies testing, monitoring, and switching between frontier models (like Claude 5.x and Amazon Ergo) using standard APIs. Amazon Ergo targets high-volume agentic workflows where latency and token cost matter.

**How AI can speed this up:**  
AI evaluation frameworks can benchmark Amazon Ergo against frontier closed models on your specific RAG/SQL-generation tasks to optimize cost vs. accuracy.

**Trade-offs and when NOT to use it:**  
Do not use a single model for everything; route simple classification/extraction to smaller/cheaper models like Ergo and reserve frontier models for complex multi-step reasoning.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Azure AI Foundry Model Catalog.
- **GCP:** Vertex AI Model Garden.
- **AWS:** Amazon Bedrock.

**Likely follow-up question:**  
How do you implement model routing and fallback across multiple foundation models in production?

**Source:**  
https://aws.amazon.com/about-aws/whats-new/2026/12/

**Reported interview company:**  
None found


**Verified:** 2026-12-28
---

### Q15: What are the late-2026 updates to Amazon Bedrock AgentCore Runtime V2 and EU Cross-Region Inference?
**Short answer (what I say in the first 30 seconds):**  
Bedrock AgentCore Runtime V2 added GA support for mounting Amazon EFS and S3 file access points in PUBLIC network mode without custom VPCs, and Bedrock expanded EU cross-region inference profiles for strict European data residency.

**Detailed answer:**  
Mounting EFS/S3 access points directly in AgentCore Runtime V2 lets AI agents read/write shared state and documents without complex VPC peering. EU cross-region inference profiles ensure that even when load-balancing across regions for availability, prompts and responses never leave EU boundaries.

**How AI can speed this up:**  
AI can generate IAM policies and Terraform modules for S3/EFS access points with least-privilege scoping for agent runtimes.

**Trade-offs and when NOT to use it:**  
For regulated workloads requiring zero public internet exposure, still deploy AgentCore inside a private VPC with PrivateLink rather than PUBLIC network mode.

**Azure / GCP / AWS equivalent services (say where they are not equivalent):**  
- **Azure:** Azure AI Foundry Agent Service (with Azure Storage / VNet integration).
- **GCP:** Vertex AI Agent Builder / Cloud Run with GCS FUSE.
- **AWS:** Amazon Bedrock AgentCore Runtime V2.

**Likely follow-up question:**  
How do you enforce data residency for multi-region GenAI architectures?

**Source:**  
https://aws.amazon.com/about-aws/whats-new/2026/12/

**Reported interview company:**  
None found

**Verified:** 2026-12-28
