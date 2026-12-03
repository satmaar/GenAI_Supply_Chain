# GoodFoodz (GFZ) Dynamic Supply Chain — Detailed Three-Template Architecture & Technical Flow Explanation

> **Architecture Diagrams:** [`assets/gfz_gcp_architecture.png`](assets/gfz_gcp_architecture.png) | [`assets/gfz_rag_pipeline.png`](assets/gfz_rag_pipeline.png)

---

## 1. Architectural Proposition: Reusable Data Engineering Factory

Instead of developing bespoke, inconsistent ingestion pipelines for every database table, file feed, and document repository, the proposed production architecture establishes a **Reusable Data Engineering Factory**:

> **Three Reusable Ingestion Templates → Centralized GCS Open Lakehouse (Parquet + BigLake Iceberg) → Governed BigQuery Bronze / Silver / Gold → Analytics & Grounded Hybrid RAG**

---

## 2. Detailed Three-Template Architecture Specification

### Template 01 — Parameterized RDBMS Ingestion (SQL Server & Future RDBMS)
- **Purpose:** Standardize extraction from heavily loaded on-premises SQL Server (Orders, Inventory, Distribution, Customer records, Historical relational data) and future relational sources without impacting business-hour OLTP performance.
- **Connectivity:** Private HA Cloud VPN or Cloud Interconnect (TLS 1.3) connecting to a SQL Server AlwaysOn Read-Replica (never the primary OLTP writer during peak hours).
- **Parameterized Configuration Schema:**
  - `db_type`, `host`, `database`, `schema`, `table`
  - `secret_manager_uri` (credentials fetched at runtime via Secret Manager — zero plaintext secrets)
  - `primary_key`, `watermark_column`, `extraction_mode` (`full_batch` | `incremental_watermark` | `cdc`)
  - `partition_column`, `gcs_destination_prefix`
- **Explicit Separation of Batch/Incremental vs. Continuous CDC:**
  - **Batch / Full & Incremental / Watermark Modes:** Executed as **ephemeral Dataproc Serverless PySpark batch jobs** (never represented as continuously running streaming daemons). PySpark performs schema discovery, type normalization, and writes partitioned **Parquet** files to GCS Bronze Landing.
  - **Continuous CDC Mode:** Handled separately by **Datastream** (or approved log-based CDC) reading SQL Server change logs/replica to capture `INSERT`, `UPDATE`, and `DELETE` events with LSN ordering and write change records into GCS / BigQuery Bronze for downstream `MERGE` application in Silver.

### Template 02 — SFTP / Local File Share Ingestion (Logistics, Fleet & POS Feeds)
- **Purpose:** Reliably ingest frequent, high-volume multi-format file drops (`CSV`, `JSON`, `XML`) with silent schema drift and corrupt payloads.
- **Explicit File Detection & Connectivity:**
  - Cloud Run does **not** magically detect files on arbitrary on-premises shares. File detection uses **scheduled Cloud Scheduler polling**, an **on-premises file watcher / Storage Transfer Agent**, or **source-side webhook/notification** over HA VPN / Interconnect.
- **Strict Separation of Cloud Run vs. Dataflow Responsibilities:**
  - **Cloud Run Ingestion Service:** Connects securely to SFTP/transfer endpoint, retrieves newly detected files, computes **SHA-256 checksums for idempotency** (preventing duplicate ingestion), captures source metadata (filename, arrival timestamp, byte size), lands immutable raw files in **GCS Raw Landing**, and emits metadata/triggers downstream processing.
  - **Eventarc / Pub/Sub (Event Trigger — Dashed):** Fires on GCS `OBJECT_FINALIZE` to decouple ingestion from transformation.
  - **Cloud Dataflow (Apache Beam):** Parses `CSV`/`JSON`/`XML`, normalizes nested fields, validates schemas against expected contracts, deduplicates records, executes Data Quality rules, and routes **Accepted records** to GCS Validated Parquet while routing **Invalid/Corrupt records** to **GCS Quarantine + Pub/Sub DLQ** with full error diagnostics.

### Template 03 — Unstructured Document Ingestion & RAG Indexing
- **Purpose:** Ingest supplier SLA contracts (PDFs), operational SOPs (Word), driver free-text logs, and reviews while preserving original legal documents and decoupling storage from vector indexing.
- **Technical Flow:**
  1. **Transfer & Preservation:** Cloud Run / approved ingestion mechanism lands original immutable documents in **GCS Raw Document Zone** (original PDFs/Word documents are always preserved for legal audit).
  2. **Event Trigger & Parsing:** Eventarc triggers **Document AI Layout Parser** (with Cloud DLP PII redaction where classified) to extract clean text, multi-column tables, and nested SLA clauses.
  3. **Semantic Chunking & Metadata Enrichment:** Configurable chunk size and overlap; each chunk is tagged with `document_id`, `page_number`, `section`, `supplier_id`, `effective_date`, and GCS source URI. Extracted text + metadata are persisted in GCS/BigQuery decoupled from the vector index.
  4. **Embeddings & Vector Index:** Selectable **Vertex AI embedding model** (e.g., `text-embedding-004`) generates dense vectors loaded into **BigQuery Vector Search** (supporting full/incremental re-indexing when contracts are amended).

---

## 3. Centralized GCS Open Lakehouse & Parquet vs. Iceberg Distinction

All three templates converge into a single **Centralized GCS Open Lakehouse** containing:
- `raw/` (immutable landing & original documents), `accepted/` (validated Parquet), `quarantine/` (corrupt/rejected records), `archive/` (historical retention), and `audit/` (ingestion manifests & metadata).
- **Critical Technical Distinction:** **Parquet** is a columnar physical *file format*; **Apache Iceberg** is an *open table format* managing table metadata, snapshots, ACID commits, and safe schema evolution. Writing Parquet files to GCS does **not** automatically create an Iceberg table—physical Parquet files are registered and managed through **BigLake + Apache Iceberg Catalog** so BigQuery, Spark, and external engines can query consistent snapshots.

---

## 4. BigQuery Medallion Architecture & Cloud Composer Orchestration

Inside the GCP processing boundary, **Cloud Composer (Apache Airflow)** orchestrates dependent DAGs across:
- **Bronze Layer:** Source-aligned records (queried via BigLake external tables where copy-avoidance is preferred, or native BigQuery tables where low-latency staging is required), retaining ingestion metadata, raw quality state, and CDC history.
- **Silver Layer (BigQuery SQL / Dataform SQLX / Dataproc):** Deduplication, cleansing, entity resolution (`supplier_id`, `sku_id`), schema normalization, CDC `INSERT`/`UPDATE`/`DELETE` application, and data quality assertions.
- **Gold Layer (Semantic Marts):** Business-ready dimensions and facts for Orders & Inventory, Fleet Performance, Cold-Chain Analytics, Supplier Performance, Delivery SLA KPIs, and Customer Satisfaction.

---

## 5. Dataplex Governance, Instrumented Lineage & Observability

- **Dataplex Universal Catalog:** Data discovery, technical & business metadata, sensitive-data classification, and policy-based access governance.
- **Instrumented End-to-End Lineage:** Creating a catalog alone does **not** automatically guarantee end-to-end lineage. Full lineage (`Source → Template → GCS → BigQuery Bronze → Silver → Gold → Consumption`) is achieved through explicit instrumentation via **Dataplex Data Lineage API**, **Cloud Composer OpenLineage integration**, **BigQuery native job lineage**, and **Dataform/Dataflow metadata emitters**.
- **Observability & Security:** **Cloud Logging** & **Data Access Audit Logs**, **Cloud Monitoring** SLOs & alerts (Pub/Sub backlog, DLQ volume, Dataflow watermark lag, FinOps budgets), **Cloud Trace** (end-to-end Copilot latency), **VPC-SC**, **CMEK**, **Secret Manager**, **Cloud DLP**, and **Model Armor**.

---

## 6. Hybrid RAG Execution Flow (Offline Indexing vs. Online Retrieval)

1. **Offline Indexing:** `GCS Docs → Cloud Run + DLP → Document AI → Configurable Semantic Chunking + Metadata Tagging → Selectable Vertex AI Embeddings → BigQuery Vector Search (re-indexable)`.
2. **Online Hybrid Retrieval:** `User Question → Cloud Run API (SSO Auth & Guardrails) → Agent Intent Router` splits into:
   - **Structured Branch:** `BigQuery Gold → SQL Tool → Authoritative KPI & Deterministic Financial Math` (the LLM never invents financial figures).
   - **Unstructured Branch:** `BigQuery Vector Search → Metadata Filtering → Ranking / Reranking → Relevant Contract & SOP Evidence`.
3. **Grounded Synthesis & Action:** `Vertex AI Gemini` synthesizes structured SQL outputs + ranked document evidence into an answer with inline document/page citations; any financial or contractual action (e.g., filing an SLA penalty claim) enforces a **mandatory human approval gate**, logged via **Cloud Logging**, **Cloud Trace**, and **Vertex AI Evaluation**.
