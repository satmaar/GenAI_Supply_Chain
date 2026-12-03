"""
GoodFoodz (GFZ) Dynamic Supply Chain — Live GCP Platform Provisioner
Deploys the end-to-end architecture in GCP project `project-1a56b2fc-e206-4cb3-851`:
  1. Cloud Storage (GCS) Raw Landing & Unstructured Document Zone
  2. BigQuery Medallion Datasets (gfz_bronze, gfz_silver, gfz_gold, gfz_genai)
  3. Schema-Drift Resilient Ingestion + Dead-Letter Quarantine
  4. CDC Deduplication & Gold Analytical Views
  5. Unstructured PDF Parsing -> Vertex AI Embeddings (text-embedding-004) -> BigQuery Vector Store
  6. Vertex AI Gemini Automated Anomaly Explanations & Daily Executive Digest
"""

import io
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path

from google.cloud import bigquery, storage
from google import genai
from google.genai import types
from pypdf import PdfReader

PROJECT_ID = os.environ.get("GCP_PROJECT_ID", "project-1a56b2fc-e206-4cb3-851")
BQ_LOCATION = "US"
VERTEX_LOCATION = "us-central1"
BUCKET_NAME = f"gfz-supply-chain-raw-{PROJECT_ID.split('-')[1]}"
BASE_DATA_DIR = Path(__file__).resolve().parent.parent / "sample_data"

EMBEDDING_MODEL = "text-embedding-004"
GEMINI_MODEL = "gemini-3-flash-preview"
GEMINI_LOCATION = "global"

BQ_LABELS = {
    "datacloud": "antigravity",
    "program": "gfz_dynamic_supply_chain",
    "env": "demo",
}


def get_clients():
    gcs_client = storage.Client(project=PROJECT_ID)
    bq_client = bigquery.Client(project=PROJECT_ID, location=BQ_LOCATION)
    ai_embed_client = genai.Client(vertexai=True, project=PROJECT_ID, location=VERTEX_LOCATION)
    ai_gen_client = genai.Client(vertexai=True, project=PROJECT_ID, location=GEMINI_LOCATION)
    return gcs_client, bq_client, ai_embed_client, ai_gen_client


def setup_gcs_and_upload(gcs_client: storage.Client):
    print(f"\n[1/6] Provisioning GCS bucket gs://{BUCKET_NAME} and uploading raw sources...")
    bucket = gcs_client.lookup_bucket(BUCKET_NAME)
    if bucket is None:
        bucket = gcs_client.bucket(BUCKET_NAME)
        bucket.storage_class = "STANDARD"
        bucket.labels = BQ_LABELS
        bucket = gcs_client.create_bucket(bucket, location=BQ_LOCATION)
        print(f"  Created bucket: gs://{BUCKET_NAME}")
    else:
        print(f"  Using existing bucket: gs://{BUCKET_NAME}")

    uploaded = []
    for path in sorted(BASE_DATA_DIR.rglob("*")):
        if path.is_file():
            rel = path.relative_to(BASE_DATA_DIR).as_posix()
            blob = bucket.blob(rel)
            blob.upload_from_filename(str(path))
            uploaded.append(f"gs://{BUCKET_NAME}/{rel}")
            print(f"  Uploaded -> gs://{BUCKET_NAME}/{rel}")
    return uploaded


def create_datasets(bq_client: bigquery.Client):
    print("\n[2/6] Creating BigQuery Medallion Datasets...")
    for ds_name, desc in [
        ("gfz_bronze", "Raw landing zone (CDC extracts, schema-on-read SFTP JSON, quarantine, raw logs)"),
        ("gfz_silver", "Cleansed, deduplicated CDC & schema-drift-normalized supply chain tables"),
        ("gfz_gold", "Business-ready KPIs, AI anomaly feed, POS risk, and daily executive digests"),
        ("gfz_genai", "Unstructured contract & SOP chunks with Vertex AI embeddings for BigQuery Vector Search"),
    ]:
        ds_id = f"{PROJECT_ID}.{ds_name}"
        ds = bigquery.Dataset(ds_id)
        ds.location = BQ_LOCATION
        ds.description = desc
        ds.labels = BQ_LABELS
        bq_client.create_dataset(ds, exists_ok=True)
        print(f"  Ready dataset: {ds_id}")


def load_bronze_tables(bq_client: bigquery.Client):
    print("\n[3/6] Loading Bronze Raw Tables from GCS...")
    job_labels = {"datacloud": "antigravity"}

    csv_loads = [
        ("sql_suppliers_raw", f"gs://{BUCKET_NAME}/sql_server_cdc/suppliers.csv"),
        ("sql_sales_orders_cdc_raw", f"gs://{BUCKET_NAME}/sql_server_cdc/sales_orders_cdc.csv"),
        ("sql_inventory_cdc_raw", f"gs://{BUCKET_NAME}/sql_server_cdc/inventory_snapshots_cdc.csv"),
        ("sftp_pos_raw", f"gs://{BUCKET_NAME}/sftp_pos/pos_transactions_daily.csv"),
    ]
    for tbl, uri in csv_loads:
        cfg = bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.CSV,
            skip_leading_rows=1,
            autodetect=True,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
            labels=job_labels,
        )
        job = bq_client.load_table_from_uri(uri, f"{PROJECT_ID}.gfz_bronze.{tbl}", job_config=cfg)
        job.result()
        print(f"  Loaded gfz_bronze.{tbl} ({job.output_rows} rows)")

    # JSONL loads for driver logs & feedback
    for tbl, uri in [
        ("driver_logs_raw", f"gs://{BUCKET_NAME}/driver_logs_feedback/driver_logs.jsonl"),
        ("customer_feedback_raw", f"gs://{BUCKET_NAME}/driver_logs_feedback/customer_feedback.jsonl"),
    ]:
        cfg = bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
            autodetect=True,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
            labels=job_labels,
        )
        job = bq_client.load_table_from_uri(uri, f"{PROJECT_ID}.gfz_bronze.{tbl}", job_config=cfg)
        job.result()
        print(f"  Loaded gfz_bronze.{tbl} ({job.output_rows} rows)")

    # Schema-on-read JSON landing for SFTP Logistics (absorbs arbitrary schema drift!)
    logistics_rows = []
    ingest_ts = datetime.now(timezone.utc).isoformat()
    for fname in ["logistics_batch_v1.jsonl", "logistics_batch_v2_drifted.jsonl"]:
        fpath = BASE_DATA_DIR / "sftp_logistics" / fname
        with open(fpath) as f:
            for line_num, line in enumerate(f, 1):
                line = line.strip()
                if line:
                    logistics_rows.append({
                        "source_file": fname,
                        "line_number": line_num,
                        "ingested_at": ingest_ts,
                        "raw_payload": line,
                    })

    schema = [
        bigquery.SchemaField("source_file", "STRING"),
        bigquery.SchemaField("line_number", "INT64"),
        bigquery.SchemaField("ingested_at", "TIMESTAMP"),
        bigquery.SchemaField("raw_payload", "STRING"),
    ]
    cfg = bigquery.LoadJobConfig(
        schema=schema,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        labels=job_labels,
    )
    job = bq_client.load_table_from_json(
        logistics_rows, f"{PROJECT_ID}.gfz_bronze.sftp_logistics_raw_json", job_config=cfg
    )
    job.result()
    print(f"  Loaded gfz_bronze.sftp_logistics_raw_json ({len(logistics_rows)} raw JSON records, including drifted v2)")


def run_bq_sql(bq_client: bigquery.Client, sql: str, label_name: str):
    cfg = bigquery.QueryJobConfig(labels={"datacloud": "antigravity"})
    job = bq_client.query(sql, job_config=cfg)
    job.result()
    print(f"  Executed: {label_name}")


def build_silver_and_gold_sql(bq_client: bigquery.Client):
    print("\n[4/6] Running Silver & Gold Medallion SQL Transformations (CDC Dedup + Schema-Drift Handling)...")

    # 1. Quarantine corrupt records from SFTP logistics
    run_bq_sql(
        bq_client,
        f"""
        CREATE OR REPLACE TABLE `{PROJECT_ID}.gfz_bronze.logistics_quarantine` AS
        SELECT
          source_file,
          line_number,
          ingested_at,
          raw_payload,
          CASE
            WHEN JSON_VALUE(raw_payload, '$.shipment_id') IS NULL THEN 'MISSING_PRIMARY_KEY_SHIPMENT_ID'
            WHEN SAFE_CAST(COALESCE(JSON_VALUE(raw_payload, '$.max_temp_c'), JSON_VALUE(raw_payload, '$.temp_celsius_peak')) AS FLOAT64) IS NULL THEN 'INVALID_TEMPERATURE_SENSOR_VALUE'
            WHEN SAFE_CAST(JSON_VALUE(raw_payload, '$.delay_minutes') AS INT64) IS NULL THEN 'INVALID_DELAY_NUMERIC_TYPE'
            ELSE 'UNKNOWN_CONTRACT_VIOLATION'
          END AS quarantine_reason
        FROM `{PROJECT_ID}.gfz_bronze.sftp_logistics_raw_json`
        WHERE JSON_VALUE(raw_payload, '$.shipment_id') IS NULL
           OR SAFE_CAST(COALESCE(JSON_VALUE(raw_payload, '$.max_temp_c'), JSON_VALUE(raw_payload, '$.temp_celsius_peak')) AS FLOAT64) IS NULL
           OR SAFE_CAST(JSON_VALUE(raw_payload, '$.delay_minutes') AS INT64) IS NULL;
        """,
        "gfz_bronze.logistics_quarantine (Dead-Letter Quarantine)",
    )

    # 2. Silver Suppliers (CDC Dedup)
    run_bq_sql(
        bq_client,
        f"""
        CREATE OR REPLACE TABLE `{PROJECT_ID}.gfz_silver.dim_suppliers` AS
        SELECT
          supplier_id,
          supplier_name,
          region,
          contract_id,
          CAST(sla_max_delay_mins AS INT64) AS sla_max_delay_mins,
          CAST(sla_max_temp_c AS FLOAT64) AS sla_max_temp_c,
          tier
        FROM `{PROJECT_ID}.gfz_bronze.sql_suppliers_raw`
        QUALIFY ROW_NUMBER() OVER (PARTITION BY supplier_id ORDER BY _cdc_lsn DESC) = 1;
        """,
        "gfz_silver.dim_suppliers",
    )

    # 3. Silver Sales Orders (CDC Dedup — handles ORD-9001 INSERT + UPDATE cleanly)
    run_bq_sql(
        bq_client,
        f"""
        CREATE OR REPLACE TABLE `{PROJECT_ID}.gfz_silver.fact_sales_orders` AS
        SELECT
          order_id,
          supplier_id,
          destination_city,
          product_line,
          CAST(units_ordered AS INT64) AS units_ordered,
          CAST(invoice_amount_usd AS FLOAT64) AS invoice_amount_usd,
          order_status,
          CAST(order_date AS DATE) AS order_date,
          _cdc_op AS last_cdc_op,
          _cdc_lsn AS last_cdc_lsn
        FROM `{PROJECT_ID}.gfz_bronze.sql_sales_orders_cdc_raw`
        QUALIFY ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY _cdc_lsn DESC) = 1;
        """,
        "gfz_silver.fact_sales_orders (CDC deduplicated)",
    )

    # 4. Silver Inventory Latest
    run_bq_sql(
        bq_client,
        f"""
        CREATE OR REPLACE TABLE `{PROJECT_ID}.gfz_silver.fact_inventory_latest` AS
        SELECT
          warehouse_id,
          city,
          product_line,
          CAST(on_hand_units AS INT64) AS on_hand_units,
          CAST(reorder_point_units AS INT64) AS reorder_point_units,
          CAST(days_of_supply AS FLOAT64) AS days_of_supply,
          stock_status,
          CAST(snapshot_date AS DATE) AS snapshot_date
        FROM `{PROJECT_ID}.gfz_bronze.sql_inventory_cdc_raw`
        QUALIFY ROW_NUMBER() OVER (PARTITION BY warehouse_id, product_line ORDER BY _cdc_lsn DESC) = 1;
        """,
        "gfz_silver.fact_inventory_latest",
    )

    # 5. Silver Logistics Shipments (Schema-Drift Resilient!)
    run_bq_sql(
        bq_client,
        f"""
        CREATE OR REPLACE TABLE `{PROJECT_ID}.gfz_silver.fact_logistics_shipments` AS
        WITH parsed AS (
          SELECT
            JSON_VALUE(raw_payload, '$.shipment_id') AS shipment_id,
            JSON_VALUE(raw_payload, '$.order_id') AS order_id,
            JSON_VALUE(raw_payload, '$.supplier_id') AS supplier_id,
            JSON_VALUE(raw_payload, '$.origin_dc') AS origin_dc,
            JSON_VALUE(raw_payload, '$.destination_city') AS destination_city,
            SAFE_CAST(JSON_VALUE(raw_payload, '$.delivery_date') AS DATE) AS delivery_date,
            SAFE_CAST(JSON_VALUE(raw_payload, '$.scheduled_ts') AS TIMESTAMP) AS scheduled_ts,
            SAFE_CAST(JSON_VALUE(raw_payload, '$.actual_ts') AS TIMESTAMP) AS actual_ts,
            SAFE_CAST(JSON_VALUE(raw_payload, '$.delay_minutes') AS INT64) AS delay_minutes,
            JSON_VALUE(raw_payload, '$.status') AS status,
            SAFE_CAST(JSON_VALUE(raw_payload, '$.avg_temp_c') AS FLOAT64) AS avg_temp_c,
            -- Coalesce original 'max_temp_c' and drifted 'temp_celsius_peak'!
            COALESCE(
              SAFE_CAST(JSON_VALUE(raw_payload, '$.max_temp_c') AS FLOAT64),
              SAFE_CAST(JSON_VALUE(raw_payload, '$.temp_celsius_peak') AS FLOAT64)
            ) AS max_temp_c,
            JSON_VALUE(raw_payload, '$.route_code') AS route_code,
            -- Capture newly drifted IoT fields without breaking pipeline!
            JSON_VALUE(raw_payload, '$.compressor_fault_code') AS compressor_fault_code,
            SAFE_CAST(JSON_VALUE(raw_payload, '$.reefer_humidity_pct') AS FLOAT64) AS reefer_humidity_pct,
            JSON_VALUE(raw_payload, '$.gps_signal_quality') AS gps_signal_quality,
            CASE
              WHEN JSON_VALUE(raw_payload, '$.temp_celsius_peak') IS NOT NULL THEN TRUE
              ELSE FALSE
            END AS schema_drift_detected,
            source_file
          FROM `{PROJECT_ID}.gfz_bronze.sftp_logistics_raw_json`
          WHERE JSON_VALUE(raw_payload, '$.shipment_id') IS NOT NULL
            AND SAFE_CAST(COALESCE(JSON_VALUE(raw_payload, '$.max_temp_c'), JSON_VALUE(raw_payload, '$.temp_celsius_peak')) AS FLOAT64) IS NOT NULL
            AND SAFE_CAST(JSON_VALUE(raw_payload, '$.delay_minutes') AS INT64) IS NOT NULL
        )
        SELECT
          p.*,
          s.supplier_name,
          s.contract_id,
          s.sla_max_delay_mins,
          s.sla_max_temp_c,
          o.product_line,
          o.invoice_amount_usd,
          (p.delay_minutes > s.sla_max_delay_mins) AS is_sla_delay_breach,
          (p.max_temp_c > s.sla_max_temp_c) AS is_cold_chain_breach,
          -- Contract-aligned estimated SLA penalty USD
          ROUND(
            CASE
              WHEN p.supplier_id = 'SUP-001' THEN
                (CASE WHEN p.delay_minutes >= 480 THEN 0.10 WHEN p.delay_minutes >= 240 THEN 0.05 WHEN p.delay_minutes > 120 THEN 0.03 ELSE 0.0 END
                 + CASE WHEN p.max_temp_c > 6.0 THEN 0.15 WHEN p.max_temp_c > 4.0 THEN 0.05 ELSE 0.0 END) * o.invoice_amount_usd
              WHEN p.supplier_id = 'SUP-004' THEN
                (CASE WHEN p.delay_minutes >= 300 THEN 0.06 WHEN p.delay_minutes > 150 THEN 0.025 ELSE 0.0 END
                 + CASE WHEN p.max_temp_c > 5.5 THEN 0.10 ELSE 0.0 END) * o.invoice_amount_usd
              WHEN p.supplier_id = 'SUP-005' THEN
                (CASE WHEN p.delay_minutes > 120 THEN 0.04 ELSE 0.0 END
                 + CASE WHEN p.max_temp_c > 6.0 THEN 0.12 ELSE 0.0 END) * o.invoice_amount_usd
              ELSE 0.0
            END, 2
          ) AS est_sla_penalty_usd
        FROM parsed p
        LEFT JOIN `{PROJECT_ID}.gfz_silver.dim_suppliers` s USING (supplier_id)
        LEFT JOIN `{PROJECT_ID}.gfz_silver.fact_sales_orders` o USING (order_id);
        """,
        "gfz_silver.fact_logistics_shipments (Schema-Drift Resilient)",
    )

    # 6. Silver POS & Enriched Logs/Feedback
    run_bq_sql(
        bq_client,
        f"""
        CREATE OR REPLACE TABLE `{PROJECT_ID}.gfz_silver.fact_pos_transactions` AS
        SELECT
          pos_batch_id,
          CAST(sale_date AS DATE) AS sale_date,
          retail_partner,
          city,
          product_line,
          CAST(units_sold AS INT64) AS units_sold,
          CAST(gross_sales_usd AS FLOAT64) AS gross_sales_usd,
          CAST(stockout_flag AS INT64) = 1 AS is_stockout,
          partner_notes
        FROM `{PROJECT_ID}.gfz_bronze.sftp_pos_raw`;
        """,
        "gfz_silver.fact_pos_transactions",
    )

    run_bq_sql(
        bq_client,
        f"""
        CREATE OR REPLACE TABLE `{PROJECT_ID}.gfz_silver.enriched_driver_logs` AS
        SELECT
          l.log_id,
          l.shipment_id,
          l.driver_id,
          CAST(l.log_ts AS TIMESTAMP) AS log_ts,
          l.city,
          l.log_text,
          s.supplier_id,
          s.supplier_name,
          s.delay_minutes,
          s.max_temp_c,
          s.compressor_fault_code,
          s.est_sla_penalty_usd
        FROM `{PROJECT_ID}.gfz_bronze.driver_logs_raw` l
        LEFT JOIN `{PROJECT_ID}.gfz_silver.fact_logistics_shipments` s USING (shipment_id);
        """,
        "gfz_silver.enriched_driver_logs",
    )

    run_bq_sql(
        bq_client,
        f"""
        CREATE OR REPLACE TABLE `{PROJECT_ID}.gfz_silver.enriched_customer_feedback` AS
        SELECT
          feedback_id,
          CAST(feedback_date AS DATE) AS feedback_date,
          channel,
          city,
          product_line,
          CAST(rating AS INT64) AS rating,
          sentiment,
          comment_text
        FROM `{PROJECT_ID}.gfz_bronze.customer_feedback_raw`;
        """,
        "gfz_silver.enriched_customer_feedback",
    )

    # 7. Gold KPI View
    run_bq_sql(
        bq_client,
        f"""
        CREATE OR REPLACE VIEW `{PROJECT_ID}.gfz_gold.vw_logistics_ops_kpis` AS
        SELECT
          COUNT(*) AS total_shipments,
          COUNTIF(NOT is_sla_delay_breach) AS on_time_shipments,
          ROUND(SAFE_DIVIDE(COUNTIF(NOT is_sla_delay_breach), COUNT(*)) * 100, 1) AS otd_pct,
          COUNTIF(is_sla_delay_breach) AS delayed_shipments,
          COUNTIF(is_cold_chain_breach) AS cold_chain_breaches,
          ROUND(AVG(delay_minutes), 1) AS avg_delay_mins,
          ROUND(SUM(CASE WHEN is_sla_delay_breach OR is_cold_chain_breach THEN invoice_amount_usd ELSE 0 END), 2) AS at_risk_revenue_usd,
          ROUND(SUM(est_sla_penalty_usd), 2) AS recoverable_sla_penalties_usd,
          COUNTIF(schema_drift_detected) AS schema_drift_records_handled,
          (SELECT COUNT(*) FROM `{PROJECT_ID}.gfz_bronze.logistics_quarantine`) AS quarantined_records
        FROM `{PROJECT_ID}.gfz_silver.fact_logistics_shipments`;
        """,
        "gfz_gold.vw_logistics_ops_kpis",
    )

    # 8. Gold POS & Inventory Risk
    run_bq_sql(
        bq_client,
        f"""
        CREATE OR REPLACE TABLE `{PROJECT_ID}.gfz_gold.pos_inventory_risk` AS
        SELECT
          i.warehouse_id,
          i.city,
          i.product_line,
          i.on_hand_units,
          i.reorder_point_units,
          i.days_of_supply,
          i.stock_status,
          COALESCE(p.latest_pos_units, 0) AS latest_pos_units,
          COALESCE(p.latest_pos_sales_usd, 0.0) AS latest_pos_sales_usd,
          COALESCE(p.stockout_events, 0) AS pos_stockout_events
        FROM `{PROJECT_ID}.gfz_silver.fact_inventory_latest` i
        LEFT JOIN (
          SELECT
            city,
            product_line,
            SUM(units_sold) AS latest_pos_units,
            SUM(gross_sales_usd) AS latest_pos_sales_usd,
            COUNTIF(is_stockout) AS stockout_events
          FROM `{PROJECT_ID}.gfz_silver.fact_pos_transactions`
          WHERE sale_date = (SELECT MAX(sale_date) FROM `{PROJECT_ID}.gfz_silver.fact_pos_transactions`)
          GROUP BY city, product_line
        ) p
        USING (city, product_line);
        """,
        "gfz_gold.pos_inventory_risk",
    )


def build_rag_vector_store(gcs_client: storage.Client, bq_client: bigquery.Client, ai_client: genai.Client):
    print("\n[5/6] Parsing PDF Contracts/SOPs from GCS & Generating Vertex AI Embeddings for BigQuery Vector Search...")
    bucket = gcs_client.bucket(BUCKET_NAME)
    blobs = list(bucket.list_blobs(prefix="contracts_sops/"))

    chunks = []
    for blob in blobs:
        if not blob.name.endswith(".pdf"):
            continue
        pdf_bytes = blob.download_as_bytes()
        reader = PdfReader(io.BytesIO(pdf_bytes))
        full_text = "\n".join(page.extract_text() or "" for page in reader.pages)
        doc_name = Path(blob.name).name

        # Extract metadata from doc name/content
        sup_match = re.search(r"SUP-\d{3}", full_text)
        supplier_id = sup_match.group(0) if sup_match else "ALL_GFZ"
        ctr_match = re.search(r"(CTR-\d{4}-[A-Z]+-\d+|SOP-[A-Z]+-\d+)", full_text)
        contract_id = ctr_match.group(0) if ctr_match else doc_name
        doc_type = "SOP" if doc_name.startswith("SOP_") else "SUPPLIER_CONTRACT"

        # Split by Section / Step headers cleanly
        parts = re.split(r"(?=(?:Section \d+(?:\.\d+)?|Step \d+:))", full_text)
        header_ctx = parts[0].strip().replace("\n", " ")
        for idx, part in enumerate(parts[1:], 1):
            clean_part = re.sub(r"\s+", " ", part).strip()
            if len(clean_part) < 40:
                continue
            first_line = part.strip().split("\n")[0].strip()
            chunks.append({
                "chunk_id": f"{contract_id}_C{idx:02d}",
                "doc_name": doc_name,
                "gcs_uri": f"gs://{BUCKET_NAME}/{blob.name}",
                "doc_type": doc_type,
                "supplier_id": supplier_id,
                "contract_id": contract_id,
                "section_title": first_line[:120],
                "chunk_text": f"[{doc_name} | {contract_id} | Supplier: {supplier_id}] {clean_part}",
            })

    print(f"  Parsed {len(chunks)} semantic clauses from {len(blobs)} PDF documents in GCS.")

    # Generate real embeddings via Vertex AI text-embedding-004
    texts = [c["chunk_text"] for c in chunks]
    resp = ai_client.models.embed_content(
        model=EMBEDDING_MODEL,
        contents=texts,
        config=types.EmbedContentConfig(task_type="RETRIEVAL_DOCUMENT"),
    )
    for c, emb in zip(chunks, resp.embeddings):
        c["embedding"] = list(emb.values)

    schema = [
        bigquery.SchemaField("chunk_id", "STRING"),
        bigquery.SchemaField("doc_name", "STRING"),
        bigquery.SchemaField("gcs_uri", "STRING"),
        bigquery.SchemaField("doc_type", "STRING"),
        bigquery.SchemaField("supplier_id", "STRING"),
        bigquery.SchemaField("contract_id", "STRING"),
        bigquery.SchemaField("section_title", "STRING"),
        bigquery.SchemaField("chunk_text", "STRING"),
        bigquery.SchemaField("embedding", "FLOAT64", mode="REPEATED"),
    ]
    cfg = bigquery.LoadJobConfig(
        schema=schema,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        labels={"datacloud": "antigravity"},
    )
    job = bq_client.load_table_from_json(chunks, f"{PROJECT_ID}.gfz_genai.contract_chunks", job_config=cfg)
    job.result()
    print(f"  Loaded {len(chunks)} embedded vectors (768-dim) into gfz_genai.contract_chunks!")


def generate_ai_anomalies_and_digest(bq_client: bigquery.Client, ai_client: genai.Client):
    print("\n[6/6] Running Vertex AI Gemini for Anomaly Explanations & Automated Daily Executive Digest...")

    # Query anomalous shipments + correlated driver logs
    anom_sql = f"""
    SELECT
      s.shipment_id,
      s.order_id,
      s.supplier_id,
      s.supplier_name,
      s.contract_id,
      s.destination_city,
      CAST(s.delivery_date AS STRING) AS delivery_date,
      s.product_line,
      s.delay_minutes,
      s.sla_max_delay_mins,
      s.max_temp_c,
      s.sla_max_temp_c,
      s.compressor_fault_code,
      s.invoice_amount_usd,
      s.est_sla_penalty_usd,
      s.is_sla_delay_breach,
      s.is_cold_chain_breach,
      COALESCE(l.log_text, 'No driver log submitted.') AS driver_log
    FROM `{PROJECT_ID}.gfz_silver.fact_logistics_shipments` s
    LEFT JOIN `{PROJECT_ID}.gfz_silver.enriched_driver_logs` l USING (shipment_id)
    WHERE s.is_sla_delay_breach OR s.is_cold_chain_breach
    ORDER BY s.est_sla_penalty_usd DESC
    """
    anomalies = [dict(r) for r in bq_client.query(anom_sql, job_config=bigquery.QueryJobConfig(labels={"datacloud": "antigravity"})).result()]

    enriched_anomalies = []
    for a in anomalies:
        severity = "CRITICAL" if (a["is_cold_chain_breach"] and a["max_temp_c"] > 6.0) else "HIGH"
        prompt = (
            "You are GoodFoodz's AI Supply Chain Operations Analyst. In 2 concise sentences, explain WHY this shipment "
            "anomaly occurred by correlating the telemetry with the driver log, and state the immediate operational/SLA action.\n"
            f"Data: {json.dumps(a)}"
        )
        res = ai_client.models.generate_content(model=GEMINI_MODEL, contents=prompt)
        enriched_anomalies.append({
            "shipment_id": a["shipment_id"],
            "destination_city": a["destination_city"],
            "supplier_id": a["supplier_id"],
            "supplier_name": a["supplier_name"],
            "product_line": a["product_line"],
            "delivery_date": a["delivery_date"],
            "severity": severity,
            "delay_minutes": a["delay_minutes"],
            "max_temp_c": a["max_temp_c"],
            "compressor_fault_code": a["compressor_fault_code"] or "N/A",
            "invoice_amount_usd": a["invoice_amount_usd"],
            "est_sla_penalty_usd": a["est_sla_penalty_usd"],
            "driver_log_excerpt": a["driver_log"],
            "ai_root_cause_explanation": res.text.strip(),
            "generated_at": datetime.now(timezone.utc).isoformat(),
        })

    cfg = bigquery.LoadJobConfig(
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        autodetect=True,
        labels={"datacloud": "antigravity"},
    )
    job = bq_client.load_table_from_json(enriched_anomalies, f"{PROJECT_ID}.gfz_gold.logistics_anomaly_feed", job_config=cfg)
    job.result()
    print(f"  Generated {len(enriched_anomalies)} AI-explained anomaly alerts in gfz_gold.logistics_anomaly_feed")

    # Automated Daily Executive Digest
    kpi_row = dict(list(bq_client.query(
        f"SELECT * FROM `{PROJECT_ID}.gfz_gold.vw_logistics_ops_kpis`",
        job_config=bigquery.QueryJobConfig(labels={"datacloud": "antigravity"}),
    ).result())[0])
    pos_risk = [dict(r) for r in bq_client.query(
        f"SELECT * FROM `{PROJECT_ID}.gfz_gold.pos_inventory_risk` WHERE stock_status != 'HEALTHY' OR pos_stockout_events > 0",
        job_config=bigquery.QueryJobConfig(labels={"datacloud": "antigravity"}),
    ).result()]
    fb_neg = [dict(r) for r in bq_client.query(
        f"SELECT city, channel, product_line, rating, comment_text FROM `{PROJECT_ID}.gfz_silver.enriched_customer_feedback` WHERE sentiment = 'NEGATIVE'",
        job_config=bigquery.QueryJobConfig(labels={"datacloud": "antigravity"}),
    ).result()]

    digest_prompt = f"""
    You are GoodFoodz's Chief Supply Chain AI Advisor preparing the automated Daily Executive Summary for the C-Suite.
    Use ONLY the verified BigQuery data below. Be crisp, executive, quantitative, and structured in 4 short markdown bullet sections:
    1. **Executive Headline & KPI Snapshot**
    2. **Top Supply Chain Bottlenecks & Cold-Chain Risk**
    3. **POS Revenue Impact & Customer Sentiment Correlation**
    4. **Immediate Financial Recovery & Prescriptive Actions**

    KPIs: {json.dumps(kpi_row, default=str)}
    Anomalies: {json.dumps(enriched_anomalies, default=str)}
    Inventory & POS Risk: {json.dumps(pos_risk, default=str)}
    Negative Customer Feedback: {json.dumps(fb_neg, default=str)}
    """
    digest_resp = ai_client.models.generate_content(model=GEMINI_MODEL, contents=digest_prompt)
    digest_record = [{
        "digest_date": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "model_used": GEMINI_MODEL,
        "otd_pct": float(kpi_row["otd_pct"]),
        "recoverable_sla_penalties_usd": float(kpi_row["recoverable_sla_penalties_usd"]),
        "summary_markdown": digest_resp.text.strip(),
    }]
    job2 = bq_client.load_table_from_json(digest_record, f"{PROJECT_ID}.gfz_gold.daily_executive_digests", job_config=cfg)
    job2.result()
    print("  Persisted Automated Daily Executive Digest into gfz_gold.daily_executive_digests!")


def main():
    gcs_client, bq_client, ai_embed_client, ai_gen_client = get_clients()
    setup_gcs_and_upload(gcs_client)
    create_datasets(bq_client)
    load_bronze_tables(bq_client)
    build_silver_and_gold_sql(bq_client)
    build_rag_vector_store(gcs_client, bq_client, ai_embed_client)
    generate_ai_anomalies_and_digest(bq_client, ai_gen_client)
    print("\n✅ GoodFoodz Dynamic Supply Chain GCP Platform deployed & verified successfully!")


if __name__ == "__main__":
    main()
