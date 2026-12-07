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

CONV_TABLE  = "Frido_freshdesk_conversations"
TIME_TABLE  = "Frido_freshdesk_time_entries"
CSAT_TABLE  = "Frido_freshdesk_satisfaction_ratings"
CKPT_TABLE  = "Frido_freshdesk_sync_checkpoint"

BATCH_SIZE = 1000  # checkpoint every 1000 tickets
TEST_LIMIT = int(os.getenv("TEST_LIMIT", "0"))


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
    """Return set of existing column names in a BQ table."""
    full_table_id = f"{GCP_PROJECT_ID}.{BQ_DATASET}.{table_name}"
    try:
        table = bq_client.get_table(full_table_id)
        return {field.name for field in table.schema}
    except NotFound:
        return set()


def ensure_columns(table_name, new_cols):
    """Add any missing columns to an existing BQ table (all STRING)."""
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
    """Safely append rows to BQ — adds missing columns first to avoid schema conflicts."""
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
        # Table doesn't exist yet — create with full schema
        schema = [bigquery.SchemaField(col, "STRING", mode="NULLABLE") for col in sorted(col_set)]
        job_config = bigquery.LoadJobConfig(
            schema=schema,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
            source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        )
    else:
        # Table exists — add missing columns first, then append
        ensure_columns(table_name, col_set)
        job_config = bigquery.LoadJobConfig(
            write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
            source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        )

    job = bq_client.load_table_from_json(normalized, full_table_id, job_config=job_config)
    job.result()


def get_checkpoint():
    """Return set of ticket IDs already processed (from checkpoint table)."""
    full_table_id = f"{GCP_PROJECT_ID}.{BQ_DATASET}.{CKPT_TABLE}"
    try:
        rows = list(bq_client.query(f"SELECT ticket_id FROM {full_table_id}").result())
        ids = {str(r.ticket_id) for r in rows}
        log(f"Checkpoint: {len(ids)} tickets already done, resuming from there.")
        return ids
    except Exception:
        log("No checkpoint found — starting fresh.")
        return set()


def save_checkpoint(ticket_ids_done):
    """Append newly completed ticket IDs to checkpoint table."""
    rows = [{"ticket_id": tid, "synced_at": datetime.now(timezone.utc).isoformat()} for tid in ticket_ids_done]
    upload_rows(rows, CKPT_TABLE)


def get_all_ticket_ids():
    log("Fetching all ticket IDs from BigQuery...")
    q = f"SELECT id FROM {GCP_PROJECT_ID}.{BQ_DATASET}.Frido_freshdesk_tickets ORDER BY id"
    rows = list(bq_client.query(q).result())
    log(f"Found {len(rows)} tickets in BigQuery.")
    return [str(row.id) for row in rows]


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
    log("=== Freshdesk Missing Data Sync (Conversations + Time Entries + CSAT) ===")
    start = time.time()

    all_ticket_ids = get_all_ticket_ids()
    done_ids = get_checkpoint()

    # Skip already-processed tickets
    ticket_ids = [tid for tid in all_ticket_ids if tid not in done_ids]
    if TEST_LIMIT > 0:
        ticket_ids = ticket_ids[:TEST_LIMIT]
        log(f"TEST MODE: limiting to {TEST_LIMIT} tickets")

    total_all = len(all_ticket_ids)
    total_remaining = len(ticket_ids)
    log(f"Tickets to process: {total_remaining} (skipping {len(done_ids)} already done)")

    conv_batch, time_batch, csat_batch, ckpt_batch = [], [], [], []
    conv_total = time_total = csat_total = 0
    req_count = 0

    for i, tid in enumerate(ticket_ids):

        # 1. Conversations
        data = fetch(f"/tickets/{tid}/conversations")
        if data and isinstance(data, list):
            for d in data:
                d["ticket_id"] = tid
            conv_batch.extend(data)

        # 2. Time entries
        data = fetch(f"/tickets/{tid}/time_entries")
        if data and isinstance(data, list):
            for d in data:
                d["ticket_id"] = tid
            time_batch.extend(data)

        # 3. CSAT
        data = fetch(f"/tickets/{tid}/satisfaction_ratings")
        if data:
            items = data if isinstance(data, list) else ([data] if isinstance(data, dict) and data.get("id") else [])
            for d in items:
                d["ticket_id"] = tid
                csat_batch.append(d)

        ckpt_batch.append(tid)
        req_count += 3
        time.sleep(0.4)
        if req_count % 600 == 0:
            time.sleep(5)

        if (i + 1) % 100 == 0:
            elapsed = round((time.time() - start) / 60, 1)
            done_so_far = len(done_ids) + i + 1
            pct = round(done_so_far / total_all * 100, 1)
            remaining = round(((time.time() - start) / (i + 1)) * (total_remaining - i - 1) / 60, 1)
            log(f"Progress: {done_so_far}/{total_all} ({pct}%) | {elapsed} min elapsed | ~{remaining} min remaining | Conv:{conv_total + len(conv_batch)} Time:{time_total + len(time_batch)} CSAT:{csat_total + len(csat_batch)}")

        # Checkpoint every BATCH_SIZE tickets — safe even if crash happens after
        if len(ckpt_batch) >= BATCH_SIZE:
            log(f"  Checkpointing {len(ckpt_batch)} tickets...")
            upload_rows(conv_batch, CONV_TABLE)
            upload_rows(time_batch, TIME_TABLE)
            upload_rows(csat_batch, CSAT_TABLE)
            save_checkpoint(ckpt_batch)
            conv_total += len(conv_batch)
            time_total += len(time_batch)
            csat_total += len(csat_batch)
            log(f"  Checkpoint saved. Conv:{conv_total} Time:{time_total} CSAT:{csat_total}")
            conv_batch, time_batch, csat_batch, ckpt_batch = [], [], [], []

    # Final flush
    if ckpt_batch:
        log("  Final upload...")
        upload_rows(conv_batch, CONV_TABLE)
        upload_rows(time_batch, TIME_TABLE)
        upload_rows(csat_batch, CSAT_TABLE)
        save_checkpoint(ckpt_batch)
        conv_total += len(conv_batch)
        time_total += len(time_batch)
        csat_total += len(csat_batch)

    elapsed = round((time.time() - start) / 60, 1)
    log(f"=== Done in {elapsed} minutes ===")
    log(f"Conversations: {conv_total} rows")
    log(f"Time Entries:  {time_total} rows")
    log(f"CSAT Ratings:  {csat_total} rows")


if __name__ == "__main__":
    main()
