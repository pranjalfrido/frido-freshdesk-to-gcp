"""
One-time backfill: fetch conversations (+ time_entries + CSAT) for all
tickets created Oct 1–6 2026 that are missing conversations in BQ.
Resumable — tracks progress via a simple checkpoint in BQ.
"""

import os
import re
import json
import time
import uuid
import logging
from datetime import datetime, timezone

import requests
from dotenv import load_dotenv
from google.cloud import bigquery

load_dotenv()

creds = os.getenv("GCP_CREDENTIALS_PATH", "")
if creds:
    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = creds

FRESHDESK_DOMAIN  = os.getenv("FRESHDESK_DOMAIN",  "myfrido.freshdesk.com")
FRESHDESK_API_KEY = os.getenv("FRESHDESK_API_KEY",  "6I2HwwGbPU1qrXSBR_Mi")
GCP_PROJECT_ID    = os.getenv("GCP_PROJECT_ID",     "frido-429506")
BQ_DATASET        = os.getenv("BQ_DATASET",         "Frido_BigQuery")

BASE_URL = f"https://{FRESHDESK_DOMAIN}/api/v2"
AUTH     = (FRESHDESK_API_KEY, "X")
SYNC_LOAD_ID = f"{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"

CHECKPOINT_TABLE = f"{GCP_PROJECT_ID}.{BQ_DATASET}.Frido_freshdesk_backfill_oct_checkpoint"

logging.basicConfig(level=logging.INFO, format="[%(asctime)s] %(message)s", datefmt="%H:%M:%S")
log = logging.getLogger(__name__).info

bq = bigquery.Client(project=GCP_PROJECT_ID)


def safe_col(key):
    key = re.sub(r"[^a-zA-Z0-9_]", "_", str(key))
    if key and key[0].isdigit():
        key = "col_" + key
    return key[:300]


def flatten(obj, prefix=""):
    out = {}
    if not isinstance(obj, dict):
        return out
    for k, v in obj.items():
        full = f"{prefix}_{k}" if prefix else k
        if isinstance(v, dict):
            out.update(flatten(v, full))
        elif isinstance(v, list):
            out[full] = json.dumps(v, ensure_ascii=False)
        else:
            out[full] = v
    return out


def load_append(table, rows, extra=None):
    if not rows:
        return
    flat = []
    for r in rows:
        row = flatten(r) if isinstance(r, dict) else {"value": str(r)}
        if extra:
            row.update(extra)
        flat.append(row)

    all_keys = set()
    for r in flat:
        all_keys.update(r.keys())
    key_map = {k: safe_col(k) for k in all_keys}
    seen = set()
    schema = []
    for k in sorted(all_keys):
        col = key_map[k]
        if col not in seen:
            seen.add(col)
            schema.append(bigquery.SchemaField(col, "STRING", mode="NULLABLE"))
    normalized = []
    for r in flat:
        row_out = {}
        for k in all_keys:
            col = key_map[k]
            val = r.get(k)
            row_out[col] = None if val is None else (json.dumps(val, ensure_ascii=False) if isinstance(val, (dict, list)) else str(val))
        normalized.append(row_out)

    full_id = f"{GCP_PROJECT_ID}.{BQ_DATASET}.{table}"
    job_config = bigquery.LoadJobConfig(
        schema=schema,
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        ignore_unknown_values=True,
        schema_update_options=[bigquery.SchemaUpdateOption.ALLOW_FIELD_ADDITION],
    )
    bq.load_table_from_json(normalized, full_id, job_config=job_config).result()


def fd_get(endpoint, params=None):
    url = f"{BASE_URL}{endpoint}"
    params = dict(params or {})
    results = []
    page = 1
    while True:
        params["page"] = page
        params["per_page"] = 100
        resp = requests.get(url, auth=AUTH, params=params)
        if resp.status_code == 429:
            log("Rate limited — sleeping 60s...")
            time.sleep(60)
            continue
        if resp.status_code != 200:
            break
        data = resp.json()
        if not data:
            break
        if isinstance(data, list):
            results.extend(data)
            if len(data) < 100:
                break
            page += 1
            time.sleep(0.5)
        else:
            return [data]
    return results


def fd_get_single(endpoint):
    resp = requests.get(f"{BASE_URL}{endpoint}", auth=AUTH)
    return resp.json() if resp.status_code == 200 else None


def get_checkpointed_ids():
    try:
        q = f"SELECT ticket_id FROM `{CHECKPOINT_TABLE}`"
        return {str(row.ticket_id) for row in bq.query(q).result()}
    except Exception:
        return set()


def save_checkpoint(ticket_ids: list):
    rows = [{"ticket_id": str(tid)} for tid in ticket_ids]
    schema = [bigquery.SchemaField("ticket_id", "STRING", mode="NULLABLE")]
    full_id = CHECKPOINT_TABLE
    job_config = bigquery.LoadJobConfig(
        schema=schema,
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
    )
    bq.load_table_from_json(rows, full_id, job_config=job_config).result()


def get_all_oct_ticket_ids():
    """Get ALL ticket IDs created Oct 1-6 — we re-fetch conversations for all of them."""
    q = """
        SELECT DISTINCT id
        FROM `frido-429506.Frido_BigQuery.Frido_freshdesk_tickets`
        WHERE created_at >= '2026-10-01' AND created_at < '2026-10-07'
        ORDER BY id
    """
    return [str(row.id) for row in bq.query(q).result()]


def main():
    log(f"=== Oct Backfill Start | load_id={SYNC_LOAD_ID} ===")

    log("Fetching ALL ticket IDs for Oct 1-6 (full re-fetch of conversations)...")
    all_tickets = get_all_oct_ticket_ids()
    log(f"Found {len(all_tickets):,} total Oct 1-6 tickets.")

    already_done = get_checkpointed_ids()
    todo = [tid for tid in all_tickets if tid not in already_done]
    log(f"After checkpoint: {len(todo):,} tickets still to process.")

    if not todo:
        log("Nothing to do — all Oct 1-6 tickets fully processed. Done.")
        return

    conv_rows, time_rows, csat_rows = [], [], []
    done_batch = []
    req_count = 0

    def flush(force=False):
        if conv_rows and (force or len(conv_rows) >= 2000):
            load_append("Frido_freshdesk_conversations",        conv_rows, extra={"_sync_load_id": SYNC_LOAD_ID})
            conv_rows.clear()
        if time_rows and (force or len(time_rows) >= 2000):
            load_append("Frido_freshdesk_time_entries",         time_rows, extra={"_sync_load_id": SYNC_LOAD_ID})
            time_rows.clear()
        if csat_rows and (force or len(csat_rows) >= 2000):
            load_append("Frido_freshdesk_satisfaction_ratings", csat_rows, extra={"_sync_load_id": SYNC_LOAD_ID})
            csat_rows.clear()
        if done_batch and (force or len(done_batch) >= 500):
            save_checkpoint(done_batch)
            done_batch.clear()

    for i, tid in enumerate(todo):
        data = fd_get(f"/tickets/{tid}/conversations")
        for d in data:
            d["ticket_id"] = tid
        conv_rows.extend(data)

        data = fd_get(f"/tickets/{tid}/time_entries")
        for d in data:
            d["ticket_id"] = tid
        time_rows.extend(data)

        data = fd_get_single(f"/tickets/{tid}/satisfaction_ratings")
        if isinstance(data, list):
            for d in data:
                d["ticket_id"] = tid
            csat_rows.extend(data)
        elif isinstance(data, dict) and data.get("id"):
            data["ticket_id"] = tid
            csat_rows.append(data)

        done_batch.append(tid)
        req_count += 3
        time.sleep(0.26)
        if req_count % 600 == 0:
            time.sleep(3)

        if (i + 1) % 100 == 0:
            pct = round((i + 1) / len(todo) * 100, 1)
            log(f"  {i+1:,}/{len(todo):,} ({pct}%) | convs={len(conv_rows)} time={len(time_rows)} csat={len(csat_rows)}")
            flush()

    flush(force=True)
    log(f"=== Oct Backfill Complete ===")


if __name__ == "__main__":
    main()
