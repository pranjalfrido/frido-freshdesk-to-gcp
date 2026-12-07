import os
import re
import time
import requests
import json
from datetime import datetime, timezone
from google.cloud import bigquery
from google.api_core.exceptions import NotFound

creds = os.getenv("GCP_CREDENTIALS_PATH", "")
if creds:
    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = creds

FRESHDESK_DOMAIN = os.getenv("FRESHDESK_DOMAIN", "myfrido.freshdesk.com")
FRESHDESK_API_KEY = os.getenv("FRESHDESK_API_KEY", "6I2HwwGbPU1qrXSBR_Mi")
GCP_PROJECT_ID = os.getenv("GCP_PROJECT_ID", "frido-429506")
BQ_DATASET = os.getenv("BQ_DATASET", "Frido_BigQuery")

BASE_URL = f"https://{FRESHDESK_DOMAIN}/api/v2"
AUTH = (FRESHDESK_API_KEY, "X")

bq_client = bigquery.Client(project=GCP_PROJECT_ID)

TICKETS_TABLE = "Frido_freshdesk_tickets"
CONV_TABLE    = "Frido_freshdesk_conversations"
CKPT_TABLE    = "Frido_freshdesk_sync_checkpoint"


def log(msg):
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


def safe_col(key):
    key = re.sub(r"[^a-zA-Z0-9_]", "_", key)
    if key and key[0].isdigit():
        key = "col_" + key
    return key[:300]


def flatten(obj, prefix=""):
    items = {}
    if isinstance(obj, dict):
        for k, v in obj.items():
            full_key = f"{prefix}{k}" if not prefix else f"{prefix}_{k}"
            if isinstance(v, dict):
                items.update(flatten(v, full_key))
            elif isinstance(v, list):
                items[full_key] = json.dumps(v, ensure_ascii=False)
            else:
                items[full_key] = v
    return items


def get_existing_columns(table_name):
    full_table_id = f"{GCP_PROJECT_ID}.{BQ_DATASET}.{table_name}"
    try:
        table = bq_client.get_table(full_table_id)
        return {field.name for field in table.schema}
    except NotFound:
        return set()


def ensure_columns(table_name, new_cols):
    existing = get_existing_columns(table_name)
    missing = new_cols - existing
    if not missing:
        return
    full_table_id = f"{GCP_PROJECT_ID}.{BQ_DATASET}.{table_name}"
    table = bq_client.get_table(full_table_id)
    new_schema = list(table.schema) + [
        bigquery.SchemaField(col, "STRING", mode="NULLABLE") for col in sorted(missing)
    ]
    table.schema = new_schema
    bq_client.update_table(table, ["schema"])
    log(f"  Added {len(missing)} new columns to {table_name}")


def upload_rows(rows, table_name):
    if not rows:
        return
    flat = [flatten(r) for r in rows]
    all_keys = set()
    for r in flat:
        all_keys.update(r.keys())
    key_map = {k: safe_col(k) for k in all_keys}
    col_set = set(key_map.values())
    normalized = []
    for r in flat:
        row_out = {}
        for key in all_keys:
            col = key_map[key]
            val = r.get(key)
            row_out[col] = str(val) if val is not None else None
        normalized.append(row_out)

    full_table_id = f"{GCP_PROJECT_ID}.{BQ_DATASET}.{table_name}"
    existing_cols = get_existing_columns(table_name)

    if not existing_cols:
        schema = [bigquery.SchemaField(col, "STRING", mode="NULLABLE") for col in sorted(col_set)]
        job_config = bigquery.LoadJobConfig(
            schema=schema,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
            source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        )
    else:
        ensure_columns(table_name, col_set)
        job_config = bigquery.LoadJobConfig(
            write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
            source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        )

    job = bq_client.load_table_from_json(normalized, full_table_id, job_config=job_config)
    job.result()


def get_checkpoint():
    full_table_id = f"{GCP_PROJECT_ID}.{BQ_DATASET}.{CKPT_TABLE}"
    try:
        rows = list(bq_client.query(f"SELECT ticket_id FROM `{full_table_id}`").result())
        return {str(r.ticket_id) for r in rows}
    except Exception:
        return set()


def save_checkpoint(ticket_ids):
    rows = [{"ticket_id": tid, "synced_at": datetime.now(timezone.utc).isoformat()} for tid in ticket_ids]
    upload_rows(rows, CKPT_TABLE)


def fetch(endpoint):
    url = f"{BASE_URL}{endpoint}"
    resp = requests.get(url, auth=AUTH)
    if resp.status_code == 429:
        log("Rate limited - sleeping 60s...")
        time.sleep(60)
        resp = requests.get(url, auth=AUTH)
    if resp.status_code == 200:
        return resp.json()
    return None


def main():
    log("=== Patching Sep 30, 2026 tickets ===")

    # Pull all tickets created on Sep 30
    url = f"{BASE_URL}/tickets"
    start = "2026-09-30T00:00:00Z"
    end   = "2026-10-01T00:00:00Z"
    tickets = []
    seen = set()
    page = 1

    while True:
        params = {
            "page": page, "per_page": 100,
            "updated_since": start,
            "include": "description,requester,stats,company",
            "order_by": "created_at", "order_type": "asc"
        }
        resp = requests.get(url, auth=AUTH, params=params)
        if resp.status_code == 429:
            log("Rate limited - sleeping 60s...")
            time.sleep(60)
            continue
        if resp.status_code != 200:
            log(f"Error {resp.status_code}: {resp.text[:200]}")
            break
        data = resp.json()
        if not data:
            break
        in_day = [t for t in data if start <= t.get("created_at", "") < end]
        for t in in_day:
            if t["id"] not in seen:
                seen.add(t["id"])
                tickets.append(t)
        if all(t.get("created_at", "") >= end for t in data):
            break
        if len(data) < 100:
            break
        page += 1
        time.sleep(0.5)

    log(f"Found {len(tickets)} tickets for Sep 30")
    if tickets:
        upload_rows(tickets, TICKETS_TABLE)
        log(f"Uploaded {len(tickets)} tickets to BQ")

    # Pull conversations for these tickets
    done_ids = get_checkpoint()
    to_process = [str(t["id"]) for t in tickets if str(t["id"]) not in done_ids]
    log(f"Fetching conversations for {len(to_process)} tickets...")

    conv_batch, ckpt_batch = [], []
    for i, tid in enumerate(to_process):
        data = fetch(f"/tickets/{tid}/conversations")
        if data and isinstance(data, list):
            for d in data:
                d["ticket_id"] = tid
            conv_batch.extend(data)
        ckpt_batch.append(tid)
        time.sleep(0.4)
        if (i + 1) % 100 == 0:
            log(f"  {i+1}/{len(to_process)} | Conv so far: {len(conv_batch)}")

    if conv_batch:
        upload_rows(conv_batch, CONV_TABLE)
    if ckpt_batch:
        save_checkpoint(ckpt_batch)

    log(f"Done. Tickets: {len(tickets)} | Conversations: {len(conv_batch)}")


if __name__ == "__main__":
    main()
