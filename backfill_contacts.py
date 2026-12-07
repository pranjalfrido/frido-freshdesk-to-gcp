"""
Contacts Backfill — One-time Cloud Run Job
==========================================
Finds all requester_id values in Frido_freshdesk_tickets that are NOT
already in Frido_freshdesk_contacts, fetches each one via GET /contacts/{id},
and appends them to the contacts table.

Expected run time: ~13 min for ~155k contacts (1,550 pages of 100).
Deploy as a separate Cloud Run Job; run once.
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

# ── Config ────────────────────────────────────────────────────────────────────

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

BATCH_SIZE  = 2000   # rows per BQ load call
FETCH_BATCH = 100    # contact IDs to fetch per Freshdesk page-by-filter call (we do 1-by-1 fallback)
SLEEP_BULK  = 0.3    # seconds between bulk-filter requests
SLEEP_SINGLE = 0.25  # seconds between individual GET /contacts/{id}

# ── Logging ───────────────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__).info

# ── BQ client ─────────────────────────────────────────────────────────────────

bq = bigquery.Client(project=GCP_PROJECT_ID)

# ── Helpers (copied from pipeline) ────────────────────────────────────────────

def safe_col(key: str) -> str:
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


def _make_schema_and_rows(raw_rows: list, extra_fields: dict = None) -> tuple:
    flat = []
    for r in raw_rows:
        row = flatten(r) if isinstance(r, dict) else {"value": str(r)}
        if extra_fields:
            row.update(extra_fields)
        flat.append(row)

    all_keys: set = set()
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
            if val is None:
                row_out[col] = None
            elif isinstance(val, (dict, list)):
                row_out[col] = json.dumps(val, ensure_ascii=False)
            else:
                row_out[col] = str(val)
        normalized.append(row_out)

    return schema, normalized


def load_to_bq_batched(table: str, rows: list, extra_fields: dict = None):
    if not rows:
        log(f"  {table}: no rows, skipping.")
        return
    for i in range(0, len(rows), BATCH_SIZE):
        chunk = rows[i: i + BATCH_SIZE]
        schema, normalized = _make_schema_and_rows(chunk, extra_fields=extra_fields)
        full_id = f"{GCP_PROJECT_ID}.{BQ_DATASET}.{table}"
        job_config = bigquery.LoadJobConfig(
            schema=schema,
            write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
            source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
            ignore_unknown_values=True,
            schema_update_options=[bigquery.SchemaUpdateOption.ALLOW_FIELD_ADDITION],
        )
        job = bq.load_table_from_json(normalized, full_id, job_config=job_config)
        job.result()
        log(f"  {table}: batch {i // BATCH_SIZE + 1} → {len(normalized)} rows (load_id={SYNC_LOAD_ID})")

# ── Step 1: Find missing contact IDs ─────────────────────────────────────────

def get_missing_contact_ids() -> list:
    log("Querying BQ for requester_ids not yet in contacts table...")
    q = f"""
    SELECT DISTINCT CAST(t.requester_id AS STRING) AS contact_id
    FROM `{GCP_PROJECT_ID}.{BQ_DATASET}.Frido_freshdesk_tickets` t
    WHERE t.requester_id IS NOT NULL
      AND NOT EXISTS (
          SELECT 1
          FROM `{GCP_PROJECT_ID}.{BQ_DATASET}.Frido_freshdesk_contacts` c
          WHERE c.id = CAST(t.requester_id AS STRING)
      )
    """
    rows = list(bq.query(q).result())
    ids = [r.contact_id for r in rows]
    log(f"Found {len(ids):,} missing contact IDs.")
    return ids

# ── Step 2: Fetch contacts from Freshdesk ────────────────────────────────────

def fetch_contact_by_id(contact_id: str) -> dict | None:
    """GET /contacts/{id} — returns dict or None on error."""
    url = f"{BASE_URL}/contacts/{contact_id}"
    while True:
        resp = requests.get(url, auth=AUTH)
        if resp.status_code == 429:
            log(f"  Rate limited on contact {contact_id} — sleeping 60s...")
            time.sleep(60)
            continue
        if resp.status_code == 200:
            return resp.json()
        if resp.status_code == 404:
            return None  # contact deleted in Freshdesk
        log(f"  HTTP {resp.status_code} for contact {contact_id}: {resp.text[:120]}")
        return None

# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    log(f"=== Contacts Backfill started  load_id={SYNC_LOAD_ID} ===")

    missing_ids = get_missing_contact_ids()
    if not missing_ids:
        log("Nothing to backfill. Exiting.")
        return

    total     = len(missing_ids)
    fetched   = 0
    not_found = 0
    errors    = 0
    buffer    = []

    log(f"Starting fetch loop for {total:,} contacts...")

    for i, cid in enumerate(missing_ids, 1):
        contact = fetch_contact_by_id(cid)
        time.sleep(SLEEP_SINGLE)

        if contact is None:
            not_found += 1
            continue

        buffer.append(contact)
        fetched += 1

        # Flush to BQ every BATCH_SIZE contacts
        if len(buffer) >= BATCH_SIZE:
            load_to_bq_batched(
                "Frido_freshdesk_contacts",
                buffer,
                extra_fields={"_sync_load_id": SYNC_LOAD_ID},
            )
            buffer = []

        # Progress log every 500 contacts
        if i % 500 == 0:
            pct = i / total * 100
            log(f"  Progress: {i:,}/{total:,} ({pct:.1f}%) — fetched={fetched:,} not_found={not_found} errors={errors}")

    # Flush remainder
    if buffer:
        load_to_bq_batched(
            "Frido_freshdesk_contacts",
            buffer,
            extra_fields={"_sync_load_id": SYNC_LOAD_ID},
        )

    log(f"=== Backfill complete: fetched={fetched:,}  not_found={not_found}  errors={errors} ===")


if __name__ == "__main__":
    main()
