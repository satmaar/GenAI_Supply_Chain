# GoodFoodz (GFZ) — Dynamic Supply Chain Data & GenAI Platform on GCP

End-to-end **Google Cloud Data & GenAI Platform** featuring a Reusable Data Engineering Factory architecture, schema-drift-resilient ingestion with dead-letter quarantine, a **BigQuery Medallion Lakehouse** (`Bronze → Silver → Gold`), a **Hybrid Structured + Unstructured RAG Supply Chain Copilot**, a **Logistics Operations Dashboard**, and an **Automated Daily Executive Digest**.

---

## Architecture Overview

![GoodFoodz Dynamic Supply Chain GCP Architecture](docs/assets/gfz_gcp_architecture.png)

### Hybrid RAG Pipeline (Offline Indexing & Online Retrieval)

![GoodFoodz Hybrid RAG Pipeline](docs/assets/gfz_rag_pipeline.png)

For the full technical design of the three reusable ingestion templates, GCS Parquet vs. BigLake Iceberg management, Cloud Composer orchestration, Dataplex lineage, and observability controls, see [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md).

---

## Implemented PoC vs. Target Production Scope

| Layer | Implemented in This Repository (Live GCP PoC) | Target Production Architecture (`docs/ARCHITECTURE.md`) |
| :--- | :--- | :--- |
| **Multi-Source Data & Ingestion** | Synthetic multi-source generator (`data_generator/generate_gfz_data.py`) + GCS uploader (`gcp_setup/deploy_gfz_gcp.py`) simulating SQL Server CDC, drifted SFTP JSONL, POS CSV, PDF contracts/SOPs, and driver/customer logs | Three reusable ingestion templates: **Template 01** (Dataproc Serverless PySpark batch + Datastream CDC over HA VPN), **Template 02** (Cloud Run SFTP transfer + Eventarc + Dataflow validation/DLQ), **Template 03** (Document AI Layout Parser + Cloud DLP) |
| **Lakehouse & Medallion** | GCS Raw Landing (`gs://gfz-supply-chain-raw-<id>`) + 4 BigQuery datasets (`gfz_bronze`, `gfz_silver`, `gfz_gold`, `gfz_genai`), CDC deduplication (`QUALIFY ROW_NUMBER()`), schema-drift coalescing, and dead-letter quarantine | Centralized GCS Open Lakehouse (`Parquet` + **BigLake Apache Iceberg** catalog), **Dataform SQLX** transformations, and **Cloud Composer** orchestration |
| **Hybrid RAG & GenAI** | PDF semantic chunking (`pypdf`), 768-dim **Vertex AI `text-embedding-004`**, live **BigQuery Vector Search** (`ML.DISTANCE(..., 'COSINE')`), parallel structured SQL + vector retrieval, and **Vertex AI Gemini** synthesis with deterministic fallback | Document AI chunking with metadata filtering, Vertex AI Agent/Model Garden, **Model Armor** guardrails, **Vertex AI Evaluation**, and mandatory human approval gate for financial/SLA actions |
| **Apps & Observability** | **FastAPI** backend (`app/server.py`) with `/health` probe, structured latency logging, and responsive **Tailwind + ECharts** web UI (`app/static/index.html`) | **Cloud Run** deployment, **Looker** enterprise BI, **Dataplex** Universal Catalog & instrumented lineage, **Cloud Logging / Monitoring SLOs / Cloud Trace** |

---

## Live Application Screenshots

### 1. Logistics Operations Dashboard & AI Anomaly Alert Feed
![Logistics Operations Dashboard](docs/assets/demo_ops_dashboard.png)

### 2. Executive Supply Chain Copilot (Hybrid RAG) & Daily Digest
Correlates structured BigQuery telemetry (`SHP-2026-CHI-8841`, 270 min delay, 7.8°C peak, fault `E-402`, Chicago DC `1.4 days` stock) with unstructured PDF contract clauses (`CTR-2025-CCE-01` Sections 4.2, 5.1, 6.1) to compute **\$7,400** in recoverable SLA credits (`$1,850` delay + `$5,550` cold-chain indemnity; mechanical fault excluded from Force Majeure).

![Executive Supply Chain Copilot & Daily Digest](docs/assets/demo_exec_copilot.png)

### 3. Live GCP Lineage, Medallion Tables & Dead-Letter Quarantine
![GCP Lineage & Drift](docs/assets/demo_gcp_lineage.png)

---

## Repository Structure

```text
.
├── README.md                          # Project overview, architecture & local run guide
├── requirements.txt                   # Python runtime dependencies
├── app/
│   ├── server.py                      # FastAPI backend (BigQuery, GCS, Vector Search, Vertex AI Gemini)
│   └── static/
│       └── index.html                 # Operations Dashboard, Executive Copilot & GCP Lineage UI
├── data_generator/
│   └── generate_gfz_data.py           # Multi-source synthetic CDC, drifted SFTP, POS & PDF generator
├── gcp_setup/
│   └── deploy_gfz_gcp.py              # End-to-end GCS, BigQuery Medallion, Vector Store & Gemini deployer
├── sample_data/                       # Pre-generated sample datasets
│   ├── sql_server_cdc/                # Incremental CDC CSV extracts (suppliers, orders, inventory)
│   ├── sftp_logistics/                # Baseline v1 + schema-drifted v2 JSONL (with 1 corrupt row)
│   ├── sftp_pos/                      # Daily retail partner POS transactions CSV
│   ├── contracts_sops/                # Supplier SLA Contract & Cold-Chain Incident SOP PDFs
│   └── driver_logs_feedback/          # Unstructured driver logs & customer feedback JSONL
└── docs/
    ├── ARCHITECTURE.md                # Detailed 3-template GCP architecture & Hybrid RAG design
    └── assets/                        # Architecture diagrams & application screenshots
```

---

## How to Run Locally (Step-by-Step)

### Prerequisites
- **Python 3.11+**
- **Google Cloud SDK (`gcloud`)** installed and authenticated
- A GCP project with the following APIs enabled:
  - `storage.googleapis.com` (Cloud Storage)
  - `bigquery.googleapis.com` (BigQuery)
  - `aiplatform.googleapis.com` (Vertex AI)

### Step 1: Clone the Repository & Create a Virtual Environment
```bash
git clone https://github.com/satmaar/GenAI_Supply_Chain.git
cd GenAI_Supply_Chain

python3 -m venv .venv
source .venv/bin/activate   # On Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

### Step 2: Authenticate with Google Cloud (ADC)
```bash
gcloud auth login
gcloud auth application-default login
gcloud config set project YOUR_GCP_PROJECT_ID
```

### Step 3: Configure Environment Variables
```bash
export GCP_PROJECT_ID="YOUR_GCP_PROJECT_ID"

# Optional overrides (defaults shown):
export GCP_BQ_LOCATION="US"
export GCP_VERTEX_LOCATION="us-central1"
export GCP_GEMINI_LOCATION="global"
export EMBEDDING_MODEL="text-embedding-004"
export GEMINI_MODEL="gemini-3-flash-preview"
```

### Step 4: (Optional) Regenerate Synthetic Multi-Source Data & PDF Contracts
Pre-generated sample files are already committed under `sample_data/`. To regenerate them with fresh timestamps:
```bash
python data_generator/generate_gfz_data.py
```

### Step 5: Provision GCS, BigQuery Medallion, Vector Store & AI Insights on GCP
Run once (or whenever you want to refresh the BigQuery tables and embeddings):
```bash
python gcp_setup/deploy_gfz_gcp.py
```
This script creates:
- **GCS Bucket:** `gs://gfz-supply-chain-raw-<project-hash>` with all 5 source folders uploaded
- **BigQuery Datasets:** `gfz_bronze`, `gfz_silver`, `gfz_gold`, `gfz_genai`
- **Schema-Drift & Quarantine:** Auto-heals 7 drifted v2 logistics records and isolates 1 corrupt payload into `gfz_bronze.logistics_quarantine`
- **Vector Store:** Parses the 4 PDF contracts/SOPs into semantic clauses, embeds them with `text-embedding-004`, and loads `gfz_genai.contract_chunks`
- **AI Feeds:** Populates `gfz_gold.logistics_anomaly_feed` and `gfz_gold.daily_executive_digests`

### Step 6: Start the Local Web Application
```bash
uvicorn app.server:app --host 127.0.0.1 --port 8088 --reload
```

Open **[http://127.0.0.1:8088](http://127.0.0.1:8088)** in your browser.

### Step 7: Verify API Endpoints (Optional CLI Check)
```bash
# Health check
curl http://127.0.0.1:8088/health

# Live BigQuery KPIs, shipments, anomalies & quarantine
curl http://127.0.0.1:8088/api/overview

# Live GCS objects & BigQuery dataset/table row counts
curl http://127.0.0.1:8088/api/gcp-lineage

# Live Hybrid RAG Supply Chain Copilot query
curl -X POST http://127.0.0.1:8088/api/copilot \
  -H "Content-Type: application/json" \
  -d '{"question": "Why was the Chicago shipment delayed and what is the recoverable SLA penalty?"}'
```

---

## Resilience & Troubleshooting

- **ADC Credentials Error:** If you see `DefaultCredentialsError`, re-run `gcloud auth application-default login` and confirm `GCP_PROJECT_ID` is exported in the same shell.
- **Vertex AI Preview Quota / Regional 403:** On GCP trial tiers, Vertex AI preview endpoints (`global`) can intermittently return `403 PERMISSION_DENIED`. `app/server.py` automatically retries Vertex AI, caches verified answers, and falls back gracefully to a deterministic synthesizer grounded strictly in the live BigQuery + Vector Search results retrieved on that request.
