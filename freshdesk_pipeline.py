"""
Freshdesk → BigQuery Daily Pipeline
=====================================
Runs daily at 06:00 IST via Cloud Scheduler → Cloud Run Job.

How it works
------------
1. Reads MAX(updated_at) cursor from Frido_freshdesk_tickets in BQ.
   If no cursor found (first run) it falls back to INITIAL_SINCE_DATE.
2. Fetches all tickets updated since that cursor (with a LOOKBACK_DAYS
   overlap so transient misses are healed automatically).
3. Every batch of rows gets a _sync_load_id (uuid4 + timestamp) — same
   idea as dlt's _dlt_load_id — so you can deduplicate at query time:
       SELECT * EXCEPT(_sync_load_id)
       FROM Frido_freshdesk_tickets
       QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY _sync_load_id DESC) = 1
4. Config/reference tables (agents, groups, etc.) are always fully
   replaced (WRITE_TRUNCATE) — they are tiny and change rarely.
5. If the pipeline broke for N days it automatically catches up because
   step 2 always reads from the last successful cursor.

Tables written
--------------
  Transactional (WRITE_APPEND, has _sync_load_id, dedup on id):
    Frido_freshdesk_tickets
    Frido_freshdesk_contacts
    Frido_freshdesk_conversations   (has ticket_id)
    Frido_freshdesk_time_entries    (has ticket_id)
    Frido_freshdesk_satisfaction_ratings (has ticket_id)

  Reference (WRITE_TRUNCATE, no dedup needed):
    Frido_freshdesk_agents, _groups, _roles, _companies, _products,
    _business_hours, _sla_policies, _email_configs,
    _ticket_fields, _contact_fields, _company_fields,
    _ticket_forms, _canned_responses, _canned_response_folders,
    _scenario_automations, _tags, _portals, _surveys, _automations

Dedup query pattern (use in Looker Studio / BQ views):
  QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY _sync_load_id DESC) = 1
"""

import os
import re
import json
import time
import uuid
import logging
from datetime import datetime, timezone, timedelta

import argparse
import requests
from dotenv import load_dotenv
from google.cloud import bigquery
from google.api_core.exceptions import NotFound

load_dotenv()

# ── Config ────────────────────────────────────────────────────────────────────

creds = os.getenv("GCP_CREDENTIALS_PATH", "")
if creds:
    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = creds

FRESHDESK_DOMAIN  = os.getenv("FRESHDESK_DOMAIN",  "myfrido.freshdesk.com")
FRESHDESK_API_KEY = os.getenv("FRESHDESK_API_KEY",  "6I2HwwGbPU1qrXSBR_Mi")
GCP_PROJECT_ID    = os.getenv("GCP_PROJECT_ID",     "frido-429506")
BQ_DATASET        = os.getenv("BQ_DATASET",         "Frido_BigQuery")

# How many extra days to re-fetch on top of cursor (heals missed days).
LOOKBACK_DAYS = int(os.getenv("LOOKBACK_DAYS", "1"))

# Absolute earliest date to use when no cursor exists in BQ.
INITIAL_SINCE_DATE = os.getenv("INITIAL_SINCE_DATE", "2024-01-01T00:00:00Z")

BASE_URL = f"https://{FRESHDESK_DOMAIN}/api/v2"
AUTH     = (FRESHDESK_API_KEY, "X")

# One load-id for the entire run — every row in this execution shares it.
SYNC_LOAD_ID = f"{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"

# ── Logging ───────────────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__).info

# ── BQ client ─────────────────────────────────────────────────────────────────

bq = bigquery.Client(project=GCP_PROJECT_ID)

# ── Helpers ───────────────────────────────────────────────────────────────────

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
    """Flatten raw Freshdesk dicts, inject extra_fields, return (schema, normalized_rows)."""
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


def load_to_bq(table: str, rows: list, write_disp=bigquery.WriteDisposition.WRITE_TRUNCATE,
               extra_fields: dict = None):
    if not rows:
        log(f"  {table}: no rows, skipping.")
        return

    schema, normalized = _make_schema_and_rows(rows, extra_fields=extra_fields)
    full_id = f"{GCP_PROJECT_ID}.{BQ_DATASET}.{table}"

    job_config = bigquery.LoadJobConfig(
        schema=schema,
        write_disposition=write_disp,
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        ignore_unknown_values=True,
    )
    # ALLOW_FIELD_ADDITION only valid with WRITE_APPEND — never set it for WRITE_TRUNCATE
    if write_disp == bigquery.WriteDisposition.WRITE_APPEND:
        job_config.schema_update_options = [bigquery.SchemaUpdateOption.ALLOW_FIELD_ADDITION]
    job = bq.load_table_from_json(normalized, full_id, job_config=job_config)
    job.result()
    log(f"  {table}: loaded {len(normalized)} rows (load_id={SYNC_LOAD_ID})")


def load_to_bq_batched(table: str, rows: list, extra_fields: dict = None, batch_size: int = 2000):
    """Stream-upload large lists in batches using WRITE_APPEND throughout."""
    if not rows:
        log(f"  {table}: no rows, skipping.")
        return

    for i in range(0, len(rows), batch_size):
        chunk = rows[i: i + batch_size]
        schema, normalized = _make_schema_and_rows(chunk, extra_fields=extra_fields)
        full_id = f"{GCP_PROJECT_ID}.{BQ_DATASET}.{table}"
        job_config = bigquery.LoadJobConfig(
            schema=schema,
            write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
            source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
            ignore_unknown_values=True,
            schema_update_options=[
                bigquery.SchemaUpdateOption.ALLOW_FIELD_ADDITION,
            ],
        )
        job = bq.load_table_from_json(normalized, full_id, job_config=job_config)
        job.result()
        log(f"  {table}: batch {i // batch_size + 1} → {len(normalized)} rows")

# ── Freshdesk API ─────────────────────────────────────────────────────────────

def fd_get(endpoint: str, params: dict = None) -> list:
    """Paginated GET — returns all pages merged into one list."""
    url = f"{BASE_URL}{endpoint}"
    params = dict(params or {})
    results = []
    page = 1
    while True:
        params["page"] = page
        params["per_page"] = 100
        resp = requests.get(url, auth=AUTH, params=params)
        if resp.status_code == 429:
            log("  Rate limited — sleeping 60s...")
            time.sleep(60)
            continue
        if resp.status_code != 200:
            log(f"  HTTP {resp.status_code} on {endpoint}: {resp.text[:200]}")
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
            return [data] if isinstance(data, dict) else []
    return results


def fd_get_single(endpoint: str):
    """Non-paginated GET — returns the parsed JSON (dict/list/None)."""
    resp = requests.get(f"{BASE_URL}{endpoint}", auth=AUTH)
    if resp.status_code == 200:
        return resp.json()
    return None

# ── Cursor logic ──────────────────────────────────────────────────────────────

def _read_cursor_from_bq() -> str | None:
    """Return MAX(updated_at) from the tickets table, or None if table is empty/missing."""
    query = f"""
        SELECT MAX(updated_at) AS last_updated
        FROM `{GCP_PROJECT_ID}.{BQ_DATASET}.Frido_freshdesk_tickets`
    """
    try:
        rows = list(bq.query(query).result())
        val = rows[0].last_updated if rows else None
        return str(val) if val else None
    except Exception:
        return None


def _compute_since() -> str:
    """
    Cursor = MAX(updated_at) from BQ tickets table.
    We subtract LOOKBACK_DAYS from that cursor so we re-fetch a small
    overlap — this heals any tickets that were missed in a failed run.
    Falls back to INITIAL_SINCE_DATE when the table doesn't exist yet.
    """
    cursor = _read_cursor_from_bq()
    if cursor:
        # Parse the BQ timestamp (ISO format), subtract lookback
        try:
            ts = datetime.fromisoformat(cursor.replace("Z", "+00:00"))
        except ValueError:
            ts = datetime.now(timezone.utc)
        effective = ts - timedelta(days=LOOKBACK_DAYS)
        since_str = effective.strftime("%Y-%m-%dT%H:%M:%SZ")
        log(f"Cursor from BQ: {cursor}  →  fetching since {since_str} (lookback={LOOKBACK_DAYS}d)")
    else:
        since_str = INITIAL_SINCE_DATE
        log(f"No cursor found in BQ — using initial date: {since_str}")
    return since_str

# ── Transactional tables ──────────────────────────────────────────────────────

def sync_tickets(since: str) -> list:
    log(f"Syncing tickets updated since {since} ...")
    rows = fd_get("/tickets", params={
        "updated_since": since,
        "include": "description,requester,stats,company",
        "order_by": "updated_at",
        "order_type": "asc",
    })
    log(f"  Fetched {len(rows)} tickets.")
    load_to_bq_batched(
        "Frido_freshdesk_tickets",
        rows,
        extra_fields={"_sync_load_id": SYNC_LOAD_ID},
    )
    return rows


def sync_contacts(since: str):
    log(f"Syncing contacts updated since {since} ...")
    rows = fd_get("/contacts", params={"_updated_since": since})
    log(f"  Fetched {len(rows)} contacts.")
    load_to_bq_batched(
        "Frido_freshdesk_contacts",
        rows,
        extra_fields={"_sync_load_id": SYNC_LOAD_ID},
    )


def sync_per_ticket_data(tickets: list):
    """
    For each ticket fetch conversations, time entries, and CSAT.
    Uploads in rolling batches of 2000 rows to avoid memory pressure.
    """
    if not tickets:
        log("No tickets — skipping per-ticket data sync.")
        return

    log(f"Syncing per-ticket data for {len(tickets)} tickets ...")
    conv_rows, time_rows, csat_rows = [], [], []
    req_count = 0

    def _flush(force=False):
        if force or len(conv_rows) >= 2000:
            load_to_bq_batched("Frido_freshdesk_conversations",        conv_rows, extra_fields={"_sync_load_id": SYNC_LOAD_ID})
            conv_rows.clear()
        if force or len(time_rows) >= 2000:
            load_to_bq_batched("Frido_freshdesk_time_entries",         time_rows, extra_fields={"_sync_load_id": SYNC_LOAD_ID})
            time_rows.clear()
        if force or len(csat_rows) >= 2000:
            load_to_bq_batched("Frido_freshdesk_satisfaction_ratings", csat_rows, extra_fields={"_sync_load_id": SYNC_LOAD_ID})
            csat_rows.clear()

    for i, t in enumerate(tickets):
        tid = t.get("id")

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

        req_count += 3
        time.sleep(0.26)
        if req_count % 600 == 0:
            time.sleep(3)

        if (i + 1) % 100 == 0:
            log(f"  Per-ticket: {i + 1}/{len(tickets)} done ...")
            _flush()

    _flush(force=True)
    log("  Per-ticket data sync complete.")

# ── Reference tables (full replace every run) ─────────────────────────────────

def _ref(label: str, endpoint: str, table: str):
    log(f"Syncing {label} ...")
    rows = fd_get(endpoint)
    load_to_bq(table, rows, write_disp=bigquery.WriteDisposition.WRITE_TRUNCATE)


def sync_reference_tables():
    _ref("agents",               "/agents",               "Frido_freshdesk_agents")
    _ref("groups",               "/groups",               "Frido_freshdesk_groups")
    _ref("roles",                "/roles",                "Frido_freshdesk_roles")
    _ref("companies",            "/companies",            "Frido_freshdesk_companies")
    _ref("products",             "/products",             "Frido_freshdesk_products")
    _ref("business hours",       "/business_hours",       "Frido_freshdesk_business_hours")
    _ref("SLA policies",         "/sla_policies",         "Frido_freshdesk_sla_policies")
    _ref("email configs",        "/email_configs",        "Frido_freshdesk_email_configs")
    _ref("ticket fields",        "/ticket_fields",        "Frido_freshdesk_ticket_fields")
    _ref("contact fields",       "/contact_fields",       "Frido_freshdesk_contact_fields")
    _ref("company fields",       "/company_fields",       "Frido_freshdesk_company_fields")
    _ref("scenario automations", "/scenario_automations", "Frido_freshdesk_scenario_automations")
    _ref("tags",                 "/tags",                 "Frido_freshdesk_tags")
    _ref("portals",              "/portals",              "Frido_freshdesk_portals")
    _ref("surveys",              "/surveys",              "Frido_freshdesk_surveys")
    _ref("automations",          "/automations",          "Frido_freshdesk_automations")

    # ticket-forms uses a different endpoint format
    log("Syncing ticket forms ...")
    resp = requests.get(f"{BASE_URL}/ticket-forms", auth=AUTH, params={"per_page": 50})
    if resp.status_code == 200:
        data = resp.json()
        load_to_bq("Frido_freshdesk_ticket_forms",
                   data if isinstance(data, list) else [data],
                   write_disp=bigquery.WriteDisposition.WRITE_TRUNCATE)

    # canned responses need folder enumeration
    log("Syncing canned responses ...")
    folders = fd_get("/canned_response_folders")
    all_resp = []
    for folder in folders:
        fid = folder.get("id")
        resps = fd_get(f"/canned_response_folders/{fid}/responses")
        for r in resps:
            r["folder_id"] = fid
            r["folder_name"] = folder.get("name")
        all_resp.extend(resps)
    load_to_bq("Frido_freshdesk_canned_responses",        all_resp,  write_disp=bigquery.WriteDisposition.WRITE_TRUNCATE)
    load_to_bq("Frido_freshdesk_canned_response_folders", folders,   write_disp=bigquery.WriteDisposition.WRITE_TRUNCATE)

# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--since", default=None,
                        help="Override since date (YYYY-MM-DD or full ISO). Skips cursor logic.")
    args = parser.parse_args()

    log(f"=== Freshdesk Pipeline Start | load_id={SYNC_LOAD_ID} ===")
    t0 = time.time()

    # 1. Compute how far back to fetch (cursor - lookback)
    if args.since:
        # Allow plain date like 2026-10-06
        since = args.since if "T" in args.since else f"{args.since}T00:00:00Z"
        log(f"--since override: fetching from {since}")
    else:
        since = _compute_since()

    # 2. Transactional tables — incremental append
    tickets = sync_tickets(since)
    sync_contacts(since)
    sync_per_ticket_data(tickets)

    # 3. Reference tables — full replace (small, fast)
    sync_reference_tables()

    elapsed = round((time.time() - t0) / 60, 1)
    log(f"=== Pipeline Complete in {elapsed} min | load_id={SYNC_LOAD_ID} ===")


if __name__ == "__main__":
    main()
