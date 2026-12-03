"""
GoodFoodz (GFZ) Dynamic Supply Chain — Realistic Multi-Source Data Generator
Generates:
  1. On-Premises SQL Server incremental CDC extracts (suppliers, sales_orders, inventory)
  2. SFTP Logistics feeds (v1 baseline + v2 with real schema drift & malformed record)
  3. SFTP POS retail partner feeds
  4. Unstructured Supplier Contracts & Operational SOPs (real PDF documents)
  5. Unstructured Driver Logs & Customer Feedback (JSONL)
"""

import csv
import json
import os
from datetime import datetime, timedelta
from pathlib import Path
from fpdf import FPDF

BASE_DIR = Path(__file__).resolve().parent.parent / "sample_data"


def ensure_dirs():
    for sub in [
        "sql_server_cdc",
        "sftp_logistics",
        "sftp_pos",
        "contracts_sops",
        "driver_logs_feedback",
    ]:
        (BASE_DIR / sub).mkdir(parents=True, exist_ok=True)


def generate_sql_server_cdc(ref_date: datetime):
    out = BASE_DIR / "sql_server_cdc"
    yesterday = (ref_date - timedelta(days=1)).strftime("%Y-%m-%d")
    two_days_ago = (ref_date - timedelta(days=2)).strftime("%Y-%m-%d")
    three_days_ago = (ref_date - timedelta(days=3)).strftime("%Y-%m-%d")

    # 1. Suppliers master (SQL Server CDC)
    suppliers = [
        {
            "supplier_id": "SUP-001",
            "supplier_name": "ColdChain Express LLC",
            "region": "Midwest & Great Lakes",
            "contract_id": "CTR-2025-CCE-01",
            "sla_max_delay_mins": 120,
            "sla_max_temp_c": 4.0,
            "tier": "Tier-1 Strategic",
            "_cdc_op": "INSERT",
            "_cdc_lsn": 1001,
            "_cdc_ts": f"{three_days_ago}T02:00:00Z",
        },
        {
            "supplier_id": "SUP-002",
            "supplier_name": "Midwest Fresh Logistics",
            "region": "Central US",
            "contract_id": "CTR-2025-MFL-02",
            "sla_max_delay_mins": 90,
            "sla_max_temp_c": 4.0,
            "tier": "Tier-1 Strategic",
            "_cdc_op": "INSERT",
            "_cdc_lsn": 1002,
            "_cdc_ts": f"{three_days_ago}T02:00:00Z",
        },
        {
            "supplier_id": "SUP-003",
            "supplier_name": "Pacific Organics Freight",
            "region": "West Coast",
            "contract_id": "CTR-2025-POF-03",
            "sla_max_delay_mins": 120,
            "sla_max_temp_c": 3.5,
            "tier": "Tier-1 Strategic",
            "_cdc_op": "INSERT",
            "_cdc_lsn": 1003,
            "_cdc_ts": f"{three_days_ago}T02:00:00Z",
        },
        {
            "supplier_id": "SUP-004",
            "supplier_name": "Atlantic Green Transport",
            "region": "Northeast",
            "contract_id": "CTR-2025-AGT-04",
            "sla_max_delay_mins": 150,
            "sla_max_temp_c": 4.5,
            "tier": "Tier-2 Regional",
            "_cdc_op": "INSERT",
            "_cdc_lsn": 1004,
            "_cdc_ts": f"{three_days_ago}T02:00:00Z",
        },
        {
            "supplier_id": "SUP-005",
            "supplier_name": "SunBelt Cold Carriers",
            "region": "Southeast & Texas",
            "contract_id": "CTR-2025-SCC-05",
            "sla_max_delay_mins": 120,
            "sla_max_temp_c": 4.0,
            "tier": "Tier-2 Regional",
            "_cdc_op": "INSERT",
            "_cdc_lsn": 1005,
            "_cdc_ts": f"{three_days_ago}T02:00:00Z",
        },
    ]
    with open(out / "suppliers.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(suppliers[0].keys()))
        w.writeheader()
        w.writerows(suppliers)

    # 2. Sales Orders (with CDC UPDATE rows to prove incremental deduplication)
    orders = [
        ("ORD-9001", "SUP-001", "Chicago", "Organic Baby Spinach & Cold-Pressed Juice", 1450, 37000.00, "IN_TRANSIT", three_days_ago, "INSERT", 2001, f"{two_days_ago}T03:00:00Z"),
        ("ORD-9001", "SUP-001", "Chicago", "Organic Baby Spinach & Cold-Pressed Juice", 1450, 37000.00, "DELAYED_QA_HOLD", yesterday, "UPDATE", 2099, f"{yesterday}T14:30:00Z"),
        ("ORD-9002", "SUP-002", "Chicago", "Almond Milk & Plant Protein Packs", 980, 24500.00, "DELIVERED", yesterday, "INSERT", 2010, f"{yesterday}T09:00:00Z"),
        ("ORD-9003", "SUP-003", "Seattle", "Organic Kale & Chia Smoothies", 1120, 28900.00, "DELIVERED", yesterday, "INSERT", 2011, f"{yesterday}T10:15:00Z"),
        ("ORD-9004", "SUP-004", "New York", "Probiotic Kefir & Berry Bowls", 1600, 42400.00, "DELAYED", yesterday, "INSERT", 2012, f"{yesterday}T16:45:00Z"),
        ("ORD-9005", "SUP-005", "Austin", "Organic Matcha & Oat Bars", 850, 19800.00, "DELIVERED", yesterday, "INSERT", 2013, f"{yesterday}T11:30:00Z"),
        ("ORD-9006", "SUP-002", "Denver", "Cold-Pressed Green Elixir Cases", 740, 21200.00, "DELIVERED", two_days_ago, "INSERT", 2004, f"{two_days_ago}T08:00:00Z"),
        ("ORD-9007", "SUP-003", "San Francisco", "Organic Quinoa Salad Kits", 1320, 34100.00, "DELIVERED", two_days_ago, "INSERT", 2005, f"{two_days_ago}T09:20:00Z"),
        ("ORD-9008", "SUP-005", "Atlanta", "Sprouted Grain Wraps & Hummus", 1050, 26750.00, "DELAYED", yesterday, "INSERT", 2014, f"{yesterday}T18:10:00Z"),
        ("ORD-9009", "SUP-001", "Detroit", "Organic Berry Kombucha Cases", 890, 22900.00, "DELIVERED", two_days_ago, "INSERT", 2006, f"{two_days_ago}T13:10:00Z"),
        ("ORD-9010", "SUP-004", "Boston", "Plant-Based Yogurt Multipacks", 1180, 31500.00, "DELIVERED", yesterday, "INSERT", 2015, f"{yesterday}T12:05:00Z"),
        ("ORD-9011", "SUP-002", "Minneapolis", "Organic Avocados & Microgreens", 670, 18400.00, "DELIVERED", three_days_ago, "INSERT", 2002, f"{three_days_ago}T15:00:00Z"),
        ("ORD-9012", "SUP-001", "Chicago", "Organic Oat Milk Barista Blend", 1200, 29400.00, "DELIVERED", two_days_ago, "INSERT", 2007, f"{two_days_ago}T14:00:00Z"),
    ]
    cols = [
        "order_id", "supplier_id", "destination_city", "product_line",
        "units_ordered", "invoice_amount_usd", "order_status", "order_date",
        "_cdc_op", "_cdc_lsn", "_cdc_ts",
    ]
    with open(out / "sales_orders_cdc.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(cols)
        w.writerows(orders)

    # 3. Inventory Levels (SQL Server CDC)
    inventory = [
        ("DC-CHI-01", "Chicago", "Organic Baby Spinach & Cold-Pressed Juice", 420, 1200, 1.4, "CRITICAL_LOW", yesterday, 3001),
        ("DC-CHI-01", "Chicago", "Almond Milk & Plant Protein Packs", 2150, 1000, 6.2, "HEALTHY", yesterday, 3002),
        ("DC-NYC-01", "New York", "Probiotic Kefir & Berry Bowls", 690, 1100, 2.1, "AT_RISK", yesterday, 3003),
        ("DC-SEA-01", "Seattle", "Organic Kale & Chia Smoothies", 1980, 900, 5.8, "HEALTHY", yesterday, 3004),
        ("DC-ATL-01", "Atlanta", "Sprouted Grain Wraps & Hummus", 540, 850, 2.3, "AT_RISK", yesterday, 3005),
        ("DC-AUS-01", "Austin", "Organic Matcha & Oat Bars", 2600, 800, 8.5, "HEALTHY", yesterday, 3006),
        ("DC-DEN-01", "Denver", "Cold-Pressed Green Elixir Cases", 1420, 700, 5.4, "HEALTHY", yesterday, 3007),
        ("DC-BOS-01", "Boston", "Plant-Based Yogurt Multipacks", 1810, 950, 5.1, "HEALTHY", yesterday, 3008),
    ]
    inv_cols = [
        "warehouse_id", "city", "product_line", "on_hand_units",
        "reorder_point_units", "days_of_supply", "stock_status", "snapshot_date", "_cdc_lsn",
    ]
    with open(out / "inventory_snapshots_cdc.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(inv_cols)
        w.writerows(inventory)


def generate_sftp_logistics(ref_date: datetime):
    out = BASE_DIR / "sftp_logistics"
    yesterday = (ref_date - timedelta(days=1)).strftime("%Y-%m-%d")
    two_days_ago = (ref_date - timedelta(days=2)).strftime("%Y-%m-%d")
    three_days_ago = (ref_date - timedelta(days=3)).strftime("%Y-%m-%d")

    # Batch 1: Baseline schema
    batch_v1 = [
        {
            "shipment_id": "SHP-2026-DEN-8810",
            "order_id": "ORD-9006",
            "supplier_id": "SUP-002",
            "origin_dc": "Kansas City DC",
            "destination_city": "Denver",
            "delivery_date": two_days_ago,
            "scheduled_ts": f"{two_days_ago}T09:00:00Z",
            "actual_ts": f"{two_days_ago}T08:50:00Z",
            "delay_minutes": 0,
            "status": "ON_TIME",
            "avg_temp_c": 2.4,
            "max_temp_c": 3.1,
            "route_code": "I-70-W",
            "source_file": "logistics_batch_v1.jsonl",
        },
        {
            "shipment_id": "SHP-2026-SFO-8812",
            "order_id": "ORD-9007",
            "supplier_id": "SUP-003",
            "origin_dc": "Portland Cold Hub",
            "destination_city": "San Francisco",
            "delivery_date": two_days_ago,
            "scheduled_ts": f"{two_days_ago}T11:00:00Z",
            "actual_ts": f"{two_days_ago}T11:25:00Z",
            "delay_minutes": 25,
            "status": "ON_TIME",
            "avg_temp_c": 2.1,
            "max_temp_c": 2.9,
            "route_code": "I-5-S",
            "source_file": "logistics_batch_v1.jsonl",
        },
        {
            "shipment_id": "SHP-2026-DET-8815",
            "order_id": "ORD-9009",
            "supplier_id": "SUP-001",
            "origin_dc": "Milwaukee DC",
            "destination_city": "Detroit",
            "delivery_date": two_days_ago,
            "scheduled_ts": f"{two_days_ago}T13:00:00Z",
            "actual_ts": f"{two_days_ago}T13:15:00Z",
            "delay_minutes": 15,
            "status": "ON_TIME",
            "avg_temp_c": 2.8,
            "max_temp_c": 3.4,
            "route_code": "I-94-E",
            "source_file": "logistics_batch_v1.jsonl",
        },
        {
            "shipment_id": "SHP-2026-CHI-8819",
            "order_id": "ORD-9012",
            "supplier_id": "SUP-001",
            "origin_dc": "Milwaukee DC",
            "destination_city": "Chicago",
            "delivery_date": two_days_ago,
            "scheduled_ts": f"{two_days_ago}T14:00:00Z",
            "actual_ts": f"{two_days_ago}T14:10:00Z",
            "delay_minutes": 10,
            "status": "ON_TIME",
            "avg_temp_c": 2.6,
            "max_temp_c": 3.2,
            "route_code": "I-94-S",
            "source_file": "logistics_batch_v1.jsonl",
        },
        {
            "shipment_id": "SHP-2026-MSP-8802",
            "order_id": "ORD-9011",
            "supplier_id": "SUP-002",
            "origin_dc": "Des Moines DC",
            "destination_city": "Minneapolis",
            "delivery_date": three_days_ago,
            "scheduled_ts": f"{three_days_ago}T15:00:00Z",
            "actual_ts": f"{three_days_ago}T15:05:00Z",
            "delay_minutes": 5,
            "status": "ON_TIME",
            "avg_temp_c": 2.3,
            "max_temp_c": 2.8,
            "route_code": "I-35-N",
            "source_file": "logistics_batch_v1.jsonl",
        },
    ]
    with open(out / "logistics_batch_v1.jsonl", "w") as f:
        for r in batch_v1:
            f.write(json.dumps(r) + "\n")

    # Batch 2: REAL SCHEMA DRIFT (renamed temp field temp_celsius_peak + new IoT fields + 1 malformed record!)
    batch_v2 = [
        {
            "shipment_id": "SHP-2026-CHI-8841",
            "order_id": "ORD-9001",
            "supplier_id": "SUP-001",
            "origin_dc": "Milwaukee DC",
            "destination_city": "Chicago",
            "delivery_date": yesterday,
            "scheduled_ts": f"{yesterday}T09:30:00Z",
            "actual_ts": f"{yesterday}T14:00:00Z",
            "delay_minutes": 270,
            "status": "DELAYED_COLD_BREACH",
            "avg_temp_c": 5.4,
            "temp_celsius_peak": 7.8,  # <-- DRIFTED FIELD NAME (was max_temp_c)
            "compressor_fault_code": "E-402",  # <-- NEW DRIFTED COLUMN
            "reefer_humidity_pct": 84.2,       # <-- NEW DRIFTED COLUMN
            "gps_signal_quality": "GOOD",      # <-- NEW DRIFTED COLUMN
            "route_code": "I-90-S",
            "source_file": "logistics_batch_v2_drifted.jsonl",
        },
        {
            "shipment_id": "SHP-2026-CHI-8842",
            "order_id": "ORD-9002",
            "supplier_id": "SUP-002",
            "origin_dc": "Indianapolis DC",
            "destination_city": "Chicago",
            "delivery_date": yesterday,
            "scheduled_ts": f"{yesterday}T08:45:00Z",
            "actual_ts": f"{yesterday}T08:55:00Z",
            "delay_minutes": 10,
            "status": "ON_TIME",
            "avg_temp_c": 2.5,
            "temp_celsius_peak": 3.2,
            "compressor_fault_code": None,
            "reefer_humidity_pct": 62.0,
            "gps_signal_quality": "EXCELLENT",
            "route_code": "I-65-N",
            "source_file": "logistics_batch_v2_drifted.jsonl",
        },
        {
            "shipment_id": "SHP-2026-SEA-8843",
            "order_id": "ORD-9003",
            "supplier_id": "SUP-003",
            "origin_dc": "Portland Cold Hub",
            "destination_city": "Seattle",
            "delivery_date": yesterday,
            "scheduled_ts": f"{yesterday}T10:00:00Z",
            "actual_ts": f"{yesterday}T10:12:00Z",
            "delay_minutes": 12,
            "status": "ON_TIME",
            "avg_temp_c": 1.9,
            "temp_celsius_peak": 2.6,
            "compressor_fault_code": None,
            "reefer_humidity_pct": 59.5,
            "gps_signal_quality": "EXCELLENT",
            "route_code": "I-5-N",
            "source_file": "logistics_batch_v2_drifted.jsonl",
        },
        {
            "shipment_id": "SHP-2026-NYC-8844",
            "order_id": "ORD-9004",
            "supplier_id": "SUP-004",
            "origin_dc": "Newark Cold Depot",
            "destination_city": "New York",
            "delivery_date": yesterday,
            "scheduled_ts": f"{yesterday}T13:30:00Z",
            "actual_ts": f"{yesterday}T16:40:00Z",
            "delay_minutes": 190,
            "status": "DELAYED",
            "avg_temp_c": 3.4,
            "temp_celsius_peak": 4.2,
            "compressor_fault_code": None,
            "reefer_humidity_pct": 68.0,
            "gps_signal_quality": "FAIR",
            "route_code": "I-95-N",
            "source_file": "logistics_batch_v2_drifted.jsonl",
        },
        {
            "shipment_id": "SHP-2026-AUS-8845",
            "order_id": "ORD-9005",
            "supplier_id": "SUP-005",
            "origin_dc": "Dallas Cold Hub",
            "destination_city": "Austin",
            "delivery_date": yesterday,
            "scheduled_ts": f"{yesterday}T11:15:00Z",
            "actual_ts": f"{yesterday}T11:20:00Z",
            "delay_minutes": 5,
            "status": "ON_TIME",
            "avg_temp_c": 2.7,
            "temp_celsius_peak": 3.5,
            "compressor_fault_code": None,
            "reefer_humidity_pct": 61.1,
            "gps_signal_quality": "EXCELLENT",
            "route_code": "I-35-S",
            "source_file": "logistics_batch_v2_drifted.jsonl",
        },
        {
            "shipment_id": "SHP-2026-ATL-8846",
            "order_id": "ORD-9008",
            "supplier_id": "SUP-005",
            "origin_dc": "Charlotte Cold DC",
            "destination_city": "Atlanta",
            "delivery_date": yesterday,
            "scheduled_ts": f"{yesterday}T15:00:00Z",
            "actual_ts": f"{yesterday}T18:05:00Z",
            "delay_minutes": 185,
            "status": "DELAYED_COLD_BREACH",
            "avg_temp_c": 4.9,
            "temp_celsius_peak": 6.4,
            "compressor_fault_code": "E-210",
            "reefer_humidity_pct": 79.0,
            "gps_signal_quality": "GOOD",
            "route_code": "I-85-S",
            "source_file": "logistics_batch_v2_drifted.jsonl",
        },
        {
            "shipment_id": "SHP-2026-BOS-8847",
            "order_id": "ORD-9010",
            "supplier_id": "SUP-004",
            "origin_dc": "Newark Cold Depot",
            "destination_city": "Boston",
            "delivery_date": yesterday,
            "scheduled_ts": f"{yesterday}T12:00:00Z",
            "actual_ts": f"{yesterday}T12:04:00Z",
            "delay_minutes": 4,
            "status": "ON_TIME",
            "avg_temp_c": 2.2,
            "temp_celsius_peak": 3.0,
            "compressor_fault_code": None,
            "reefer_humidity_pct": 60.4,
            "gps_signal_quality": "EXCELLENT",
            "route_code": "I-95-N",
            "source_file": "logistics_batch_v2_drifted.jsonl",
        },
        # Malformed / corrupt IoT record to demonstrate Dead-Letter Quarantine!
        {
            "shipment_id": None,
            "order_id": "ORD-UNKNOWN",
            "supplier_id": "SUP-001",
            "destination_city": "Chicago",
            "delivery_date": yesterday,
            "delay_minutes": "NaN",
            "temp_celsius_peak": "ERR_SENSOR_OFFLINE",
            "status": "CORRUPT_PAYLOAD",
            "source_file": "logistics_batch_v2_drifted.jsonl",
        },
    ]
    with open(out / "logistics_batch_v2_drifted.jsonl", "w") as f:
        for r in batch_v2:
            f.write(json.dumps(r) + "\n")


def generate_sftp_pos(ref_date: datetime):
    out = BASE_DIR / "sftp_pos"
    yesterday = (ref_date - timedelta(days=1)).strftime("%Y-%m-%d")
    two_days_ago = (ref_date - timedelta(days=2)).strftime("%Y-%m-%d")

    rows = [
        ("POS-1001", yesterday, "FreshMart USA", "Chicago", "Organic Baby Spinach & Cold-Pressed Juice", 190, 4750.00, 1, "Stockout from 15:00 due to delayed replenishment"),
        ("POS-1002", two_days_ago, "FreshMart USA", "Chicago", "Organic Baby Spinach & Cold-Pressed Juice", 610, 15250.00, 0, "Normal demand"),
        ("POS-1003", yesterday, "WholeHarvest Market", "Chicago", "Almond Milk & Plant Protein Packs", 520, 13000.00, 0, "Strong promo lift"),
        ("POS-1004", yesterday, "PureLife Grocers", "New York", "Probiotic Kefir & Berry Bowls", 410, 10865.00, 1, "Evening shelf depletion"),
        ("POS-1005", two_days_ago, "PureLife Grocers", "New York", "Probiotic Kefir & Berry Bowls", 640, 16960.00, 0, "Normal demand"),
        ("POS-1006", yesterday, "WholeHarvest Market", "Seattle", "Organic Kale & Chia Smoothies", 580, 14964.00, 0, "Peak weekend surge"),
        ("POS-1007", yesterday, "NutriStop", "Austin", "Organic Matcha & Oat Bars", 495, 11533.50, 0, "Healthy velocity"),
        ("POS-1008", yesterday, "FreshMart USA", "Atlanta", "Sprouted Grain Wraps & Hummus", 280, 7140.00, 1, "Afternoon stockout - late truck"),
        ("POS-1009", two_days_ago, "FreshMart USA", "Atlanta", "Sprouted Grain Wraps & Hummus", 490, 12495.00, 0, "Normal demand"),
        ("POS-1010", yesterday, "PureLife Grocers", "Boston", "Plant-Based Yogurt Multipacks", 540, 14418.00, 0, "Normal demand"),
    ]
    with open(out / "pos_transactions_daily.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow([
            "pos_batch_id", "sale_date", "retail_partner", "city",
            "product_line", "units_sold", "gross_sales_usd",
            "stockout_flag", "partner_notes",
        ])
        w.writerows(rows)


def _write_pdf(filepath: Path, title: str, subtitle: str, sections: list[tuple[str, str]]):
    pdf = FPDF()
    pdf.set_auto_page_break(auto=True, margin=15)
    pdf.add_page()
    pdf.set_font("Helvetica", "B", 14)
    pdf.multi_cell(pdf.epw, 8, title, new_x="LMARGIN", new_y="NEXT")
    pdf.set_font("Helvetica", "I", 10)
    pdf.multi_cell(pdf.epw, 6, subtitle, new_x="LMARGIN", new_y="NEXT")
    pdf.ln(4)
    for heading, body in sections:
        pdf.set_font("Helvetica", "B", 11)
        pdf.multi_cell(pdf.epw, 7, heading, new_x="LMARGIN", new_y="NEXT")
        pdf.set_font("Helvetica", "", 10)
        pdf.multi_cell(pdf.epw, 5.5, body, new_x="LMARGIN", new_y="NEXT")
        pdf.ln(3)
    pdf.output(str(filepath))


def generate_contracts_and_sops():
    out = BASE_DIR / "contracts_sops"

    _write_pdf(
        out / "CONTRACT_SUP001_ColdChain_Express_SLA.pdf",
        "MASTER LOGISTICS & COLD-CHAIN SLA AGREEMENT - COLDCHAIN EXPRESS LLC",
        "Contract ID: CTR-2025-CCE-01 | Supplier ID: SUP-001 | Effective: Jan 1, 2025 - Dec 31, 2027 | GoodFoodz Corp.",
        [
            (
                "Section 1. Scope & Covered Corridors",
                "ColdChain Express LLC (Supplier ID: SUP-001) provides temperature-controlled refrigerated freight "
                "services for GoodFoodz (GFZ) fresh produce, organic greens, and cold-pressed beverages across the "
                "Midwest & Great Lakes corridor, including Milwaukee DC to Chicago, Detroit, and Minneapolis hubs.",
            ),
            (
                "Section 4.1 On-Time Delivery (OTD) Service Level Agreement",
                "Supplier guarantees a minimum 98.0% monthly On-Time Delivery rate. A shipment is considered delayed "
                "if arrival at the designated GFZ Hub dock exceeds the scheduled delivery window by more than 120 minutes "
                "(2.0 hours). Real-time GPS telemetry and dock check-in timestamps serve as the system of record.",
            ),
            (
                "Section 4.2 Tiered Delay Penalty Schedule",
                "For each shipment exceeding the 2.0-hour grace window without an approved Force Majeure exemption, "
                "ColdChain Express shall issue an automatic invoice credit to GoodFoodz calculated as follows: "
                "(a) Delay of 2.0 to 4.0 hours: 3.0% credit of the shipment invoice value; "
                "(b) Delay of 4.0 to 8.0 hours: 5.0% credit of the shipment invoice value (e.g., on a $37,000 shipment, "
                "the 5% delay penalty equals $1,850); "
                "(c) Delay exceeding 8.0 hours: 10.0% invoice credit plus reimbursement of expedited replacement freight.",
            ),
            (
                "Section 5.1 Cold-Chain Temperature Compliance & Spoilage Indemnity",
                "All refrigerated trailers carrying GFZ perishable goods MUST maintain internal cargo temperature strictly "
                "between 0.0 C and 4.0 C throughout transit. Any continuous excursion above 4.0 C for more than 45 minutes "
                "constitutes a Minor Cold-Chain Breach (5% invoice credit). Any peak temperature excursion exceeding 6.0 C "
                "for more than 30 minutes constitutes a CRITICAL Cold-Chain Breach requiring mandatory GFZ QA Hold and "
                "triggering a 15.0% Spoilage & Risk Indemnity penalty (e.g., $5,550 on a $37,000 load) OR 100% full-batch "
                "replacement credit if QA rejects the lot. Delay penalties and Cold-Chain Breach penalties are cumulative "
                "up to a 25% cap per shipment unless the lot is rejected in full.",
            ),
            (
                "Section 6.1 Force Majeure & Carrier Mechanical Exclusions",
                "Force Majeure applies strictly to severe weather closures, natural disasters, or declared civil emergencies. "
                "Routine highway traffic congestion, carrier scheduling errors, and refrigeration compressor mechanical "
                "failures (including reefer fault codes E-400 series) are EXPLICITLY EXCLUDED from Force Majeure and remain "
                "100% the financial liability of ColdChain Express LLC. Credit claims must be filed within 5 business days.",
            ),
        ],
    )

    _write_pdf(
        out / "CONTRACT_SUP004_Atlantic_Green_SLA.pdf",
        "REGIONAL FREIGHT & SLA AGREEMENT - ATLANTIC GREEN TRANSPORT",
        "Contract ID: CTR-2025-AGT-04 | Supplier ID: SUP-004 | Effective: Mar 1, 2025 - Feb 28, 2027 | GoodFoodz Corp.",
        [
            (
                "Section 3.1 Northeast Delivery SLA & Delay Penalties",
                "Atlantic Green Transport (SUP-004) services Newark Cold Depot to New York City and Boston hubs. "
                "Standard delivery tolerance is 150 minutes (2.5 hours) due to Northeast urban corridor congestion. "
                "Delays between 2.5 and 5.0 hours incur a 2.5% invoice credit; delays over 5.0 hours incur a 6.0% credit.",
            ),
            (
                "Section 4.1 Temperature Band Compliance",
                "Required transit temperature band is 0.5 C to 4.5 C. Peak temperature above 5.5 C triggers a 10% "
                "quality compliance penalty and mandatory QA inspection upon arrival.",
            ),
        ],
    )

    _write_pdf(
        out / "CONTRACT_SUP005_SunBelt_Cold_SLA.pdf",
        "REGIONAL COLD-CHAIN SLA AGREEMENT - SUNBELT COLD CARRIERS",
        "Contract ID: CTR-2025-SCC-05 | Supplier ID: SUP-005 | Effective: Jan 1, 2025 - Dec 31, 2026 | GoodFoodz Corp.",
        [
            (
                "Section 4.1 Delay & Cold-Chain Penalty Clauses",
                "SunBelt Cold Carriers (SUP-005) covers Dallas, Austin, Charlotte, and Atlanta corridors. "
                "Grace period is 120 minutes. Delays of 2.0 to 4.0 hours carry a 4.0% invoice credit. "
                "Refrigeration temperature must stay below 4.0 C; any breach above 6.0 C incurs a 12.0% spoilage credit "
                "plus mandatory reefer maintenance audit prior to next dispatch.",
            ),
        ],
    )

    _write_pdf(
        out / "SOP_GFZ_ColdChain_Incident_Response.pdf",
        "GOODFOODZ OPERATIONAL SOP-CC-09: COLD-CHAIN BREACH & SLA RECOVERY",
        "Document ID: SOP-CC-09 | Owner: VP Supply Chain Operations | Applies To: All US Distribution Hubs",
        [
            (
                "Step 1: Immediate Triage & QA Hold",
                "When IoT fleet telemetry reports peak trailer temperature > 6.0 C or compressor fault codes (e.g. E-402, E-210), "
                "the Hub Dock Supervisor must immediately quarantine the inbound pallet lot under QA Hold and perform pulp "
                "temperature sampling within 20 minutes of dock arrival.",
            ),
            (
                "Step 2: Retail Replenishment Mitigation",
                "If hub inventory drops below 2.0 Days of Supply (CRITICAL_LOW), Operations must trigger emergency "
                "cross-dock transfer from the nearest secondary DC (e.g., Indianapolis DC -> Chicago Hub) within 4 hours "
                "to prevent Tier-1 retail stockouts at FreshMart USA and WholeHarvest Market.",
            ),
            (
                "Step 3: Automated SLA Penalty Claim Filing",
                "Procurement Ops must correlate the verified BigQuery delay/temperature telemetry with the active Supplier "
                "Master Contract and submit the formal SLA Penalty & Spoilage Credit notice within 5 business days.",
            ),
        ],
    )


def generate_driver_logs_and_feedback(ref_date: datetime):
    out = BASE_DIR / "driver_logs_feedback"
    yesterday = (ref_date - timedelta(days=1)).strftime("%Y-%m-%d")
    two_days_ago = (ref_date - timedelta(days=2)).strftime("%Y-%m-%d")

    driver_logs = [
        {
            "log_id": "LOG-7001",
            "shipment_id": "SHP-2026-CHI-8841",
            "driver_id": "DRV-412",
            "log_ts": f"{yesterday}T14:15:00Z",
            "city": "Chicago",
            "log_text": (
                "Departed Milwaukee DC on schedule at 05:15. Hit 95-minute highway construction bottleneck on I-90 Southbound "
                "near O'Hare, followed by Carrier reefer compressor fault E-402 at 08:20. Trailer cargo temp spiked to 7.8 C. "
                "Pulled into Kenosha service bay for 2.5 hrs for emergency coolant recharge. Arrived Chicago Hub 4.5 hrs late "
                "(270 mins); dock supervisor placed entire organic greens & juice load under QA temperature hold."
            ),
        },
        {
            "log_id": "LOG-7002",
            "shipment_id": "SHP-2026-NYC-8844",
            "driver_id": "DRV-209",
            "log_ts": f"{yesterday}T16:50:00Z",
            "city": "New York",
            "log_text": (
                "Severe George Washington Bridge lane closure caused 190-minute delay into NYC hub. "
                "Reefer held steady at 3.4 C avg (peak 4.2 C, within Atlantic Green 4.5 C SLA limit). Unloaded cleanly."
            ),
        },
        {
            "log_id": "LOG-7003",
            "shipment_id": "SHP-2026-ATL-8846",
            "driver_id": "DRV-518",
            "log_ts": f"{yesterday}T18:20:00Z",
            "city": "Atlanta",
            "log_text": (
                "Delayed 185 mins on I-85 Southbound after tire blowout and secondary reefer condenser alarm E-210. "
                "Cabin temp reached 6.4 C for 40 minutes before mobile tech reset unit. QA inspection initiated at Atlanta DC."
            ),
        },
        {
            "log_id": "LOG-7004",
            "shipment_id": "SHP-2026-CHI-8842",
            "driver_id": "DRV-115",
            "log_ts": f"{yesterday}T09:05:00Z",
            "city": "Chicago",
            "log_text": "Smooth run up I-65 North from Indianapolis DC. Arrived Chicago Hub 10 mins past target, temp steady at 2.5 C.",
        },
        {
            "log_id": "LOG-7005",
            "shipment_id": "SHP-2026-SEA-8843",
            "driver_id": "DRV-304",
            "log_ts": f"{yesterday}T10:20:00Z",
            "city": "Seattle",
            "log_text": "Clean I-5 corridor run from Portland Cold Hub. Zero temperature alarms, unloaded ahead of peak dock window.",
        },
    ]
    with open(out / "driver_logs.jsonl", "w") as f:
        for r in driver_logs:
            f.write(json.dumps(r) + "\n")

    feedback = [
        {
            "feedback_id": "FB-501",
            "feedback_date": yesterday,
            "channel": "Retail App Review",
            "city": "Chicago",
            "product_line": "Organic Baby Spinach & Cold-Pressed Juice",
            "rating": 1,
            "sentiment": "NEGATIVE",
            "comment_text": "FreshMart Chicago shelves were completely out of GoodFoodz cold-pressed juice by 3 PM, and the remaining spinach bags felt warm and slightly wilted.",
        },
        {
            "feedback_id": "FB-502",
            "feedback_date": yesterday,
            "channel": "Social Media (X)",
            "city": "Chicago",
            "product_line": "Organic Baby Spinach & Cold-Pressed Juice",
            "rating": 2,
            "sentiment": "NEGATIVE",
            "comment_text": "Second time this month @GoodFoodz organic greens are out of stock in downtown Chicago FreshMart. Please fix your deliveries!",
        },
        {
            "feedback_id": "FB-503",
            "feedback_date": yesterday,
            "channel": "Product Review",
            "city": "Seattle",
            "product_line": "Organic Kale & Chia Smoothies",
            "rating": 5,
            "sentiment": "POSITIVE",
            "comment_text": "Super crisp and ice-cold smoothies at WholeHarvest Seattle. Best shelf freshness of any health brand!",
        },
        {
            "feedback_id": "FB-504",
            "feedback_date": yesterday,
            "channel": "Retail App Review",
            "city": "Atlanta",
            "product_line": "Sprouted Grain Wraps & Hummus",
            "rating": 2,
            "sentiment": "NEGATIVE",
            "comment_text": "Empty cooler section for GoodFoodz hummus at FreshMart Atlanta late afternoon.",
        },
        {
            "feedback_id": "FB-505",
            "feedback_date": yesterday,
            "channel": "Product Review",
            "city": "Austin",
            "product_line": "Organic Matcha & Oat Bars",
            "rating": 5,
            "sentiment": "POSITIVE",
            "comment_text": "Love the new Matcha Oat Bars at NutriStop Austin — always well stocked!",
        },
        {
            "feedback_id": "FB-506",
            "feedback_date": two_days_ago,
            "channel": "Social Media (Instagram)",
            "city": "New York",
            "product_line": "Probiotic Kefir & Berry Bowls",
            "rating": 4,
            "sentiment": "POSITIVE",
            "comment_text": "Great taste on the Probiotic Berry Bowls at PureLife NYC, though evening stock runs low fast.",
        },
    ]
    with open(out / "customer_feedback.jsonl", "w") as f:
        for r in feedback:
            f.write(json.dumps(r) + "\n")


if __name__ == "__main__":
    ensure_dirs()
    # Use current date so "yesterday" in the demo matches the exact live session!
    now = datetime.now()
    generate_sql_server_cdc(now)
    generate_sftp_logistics(now)
    generate_sftp_pos(now)
    generate_contracts_and_sops()
    generate_driver_logs_and_feedback(now)
    print(f"Generated all GoodFoodz sample data in {BASE_DIR}")
