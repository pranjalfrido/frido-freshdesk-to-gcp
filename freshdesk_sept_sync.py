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

BATCH_SIZE = 1000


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


def load_to_bq_truncate(table_name, rows):
    """Full replace — for config tables."""
    if not rows:
        log(f"  No data for {table_name}, skipping.")
        return
    flat = [flatten(r) if isinstance(r, dict) else {"value": str(r)} for r in rows]
    all_keys = set()
    for r in flat:
        all_keys.update(r.keys())
    key_map = {k: safe_col(k) for k in all_keys}
    seen = set()
    schema = []
    for key in sorted(all_keys):
        col = key_map[key]
        if col not in seen:
            seen.add(col)
            schema.append(bigquery.SchemaField(col, "STRING", mode="NULLABLE"))
    normalized = []
    for r in flat:
        row_out = {}
        for key in all_keys:
            col = key_map[key]
            val = r.get(key)
            row_out[col] = str(val) if val is not None else None
        normalized.append(row_out)
    full_table_id = f"{GCP_PROJECT_ID}.{BQ_DATASET}.{table_name}"
    job_config = bigquery.LoadJobConfig(
        schema=schema,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
    )
    job = bq_client.load_table_from_json(normalized, full_table_id, job_config=job_config)
    job.result()
    log(f"  Loaded {len(normalized)} rows into {table_name}")


def freshdesk_get(endpoint, params=None):
    url = f"{BASE_URL}{endpoint}"
    params = params or {}
    results = []
    page = 1
    while True:
        params["page"] = page
        params["per_page"] = 100
        resp = requests.get(url, auth=AUTH, params=params)
        if resp.status_code == 429:
            log("Rate limited - sleeping 60s...")
            time.sleep(60)
            continue
        if resp.status_code != 200:
            log(f"  Error {resp.status_code} on {endpoint}: {resp.text[:150]}")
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
            return data
    return results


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


def get_checkpoint():
    full_table_id = f"{GCP_PROJECT_ID}.{BQ_DATASET}.{CKPT_TABLE}"
    try:
        rows = list(bq_client.query(f"SELECT ticket_id FROM {full_table_id}").result())
        ids = {str(r.ticket_id) for r in rows}
        log(f"Checkpoint: {len(ids)} tickets already done.")
        return ids
    except Exception:
        log("No checkpoint found — starting fresh.")
        return set()


def save_checkpoint(ticket_ids_done):
    rows = [{"ticket_id": tid, "synced_at": datetime.now(timezone.utc).isoformat()} for tid in ticket_ids_done]
    upload_rows(rows, CKPT_TABLE)


def get_existing_ticket_ids():
    log("Fetching existing ticket IDs from BigQuery...")
    q = f"SELECT id FROM {GCP_PROJECT_ID}.{BQ_DATASET}.Frido_freshdesk_tickets ORDER BY id"
    rows = list(bq_client.query(q).result())
    log(f"Found {len(rows)} tickets in BigQuery.")
    return [str(row.id) for row in rows]


# ── PHASE 1: Refresh all fast/config tables ───────────────────────────────────

def sync_config_tables():
    log("=== PHASE 1: Syncing config + reference tables ===")

    log("Syncing agents..."); load_to_bq_truncate("Frido_freshdesk_agents", freshdesk_get("/agents"))
    log("Syncing groups..."); load_to_bq_truncate("Frido_freshdesk_groups", freshdesk_get("/groups"))
    log("Syncing roles..."); load_to_bq_truncate("Frido_freshdesk_roles", freshdesk_get("/roles"))
    log("Syncing companies..."); load_to_bq_truncate("Frido_freshdesk_companies", freshdesk_get("/companies"))
    log("Syncing products..."); load_to_bq_truncate("Frido_freshdesk_products", freshdesk_get("/products"))
    log("Syncing business hours..."); load_to_bq_truncate("Frido_freshdesk_business_hours", freshdesk_get("/business_hours"))
    log("Syncing SLA policies..."); load_to_bq_truncate("Frido_freshdesk_sla_policies", freshdesk_get("/sla_policies"))
    log("Syncing email configs..."); load_to_bq_truncate("Frido_freshdesk_email_configs", freshdesk_get("/email_configs"))
    log("Syncing ticket fields..."); load_to_bq_truncate("Frido_freshdesk_ticket_fields", freshdesk_get("/ticket_fields"))
    log("Syncing contact fields..."); load_to_bq_truncate("Frido_freshdesk_contact_fields", freshdesk_get("/contact_fields"))
    log("Syncing company fields..."); load_to_bq_truncate("Frido_freshdesk_company_fields", freshdesk_get("/company_fields"))
    log("Syncing scenario automations..."); load_to_bq_truncate("Frido_freshdesk_scenario_automations", freshdesk_get("/scenario_automations"))
    log("Syncing portals..."); load_to_bq_truncate("Frido_freshdesk_portals", freshdesk_get("/portals"))

    # Ticket forms
    log("Syncing ticket forms...")
    resp = requests.get(f"{BASE_URL}/ticket-forms", auth=AUTH, params={"per_page": 50})
    if resp.status_code == 200:
        data = resp.json()
        load_to_bq_truncate("Frido_freshdesk_ticket_forms", data if isinstance(data, list) else [data])

    # Canned responses
    log("Syncing canned responses...")
    folders = freshdesk_get("/canned_response_folders")
    all_responses = []
    for folder in folders:
        fid = folder.get("id")
        responses = freshdesk_get(f"/canned_response_folders/{fid}/responses")
        for r in responses:
            r["folder_id"] = fid
            r["folder_name"] = folder.get("name")
        all_responses.extend(responses)
    load_to_bq_truncate("Frido_freshdesk_canned_responses", all_responses)
    load_to_bq_truncate("Frido_freshdesk_canned_response_folders", folders)

    log("=== PHASE 1 complete ===")


# ── PHASE 2: Pull missing tickets (Sep 29 onwards + Sep 1-19) ────────────────

def sync_tickets_date_range(start_date, end_date, label):
    """Pull tickets in a date range and append to BQ."""
    log(f"Pulling tickets {label} ({start_date} to {end_date})...")
    rows = freshdesk_get("/tickets", params={
        "updated_since": start_date,
        "include": "description,requester,stats,company"
    })
    # filter to only tickets created before end_date
    filtered = [r for r in rows if r.get("created_at", "") <= end_date]
    if filtered:
        upload_rows(filtered, "Frido_freshdesk_tickets")
        log(f"  Added {len(filtered)} tickets for {label}")

    # Also sync contacts updated in this range
    contacts = freshdesk_get("/contacts", params={"_updated_since": start_date})
    if contacts:
        upload_rows(contacts, "Frido_freshdesk_contacts")
        log(f"  Added {len(contacts)} contacts for {label}")

    return filtered


# ── PHASE 3: Conversations/Time/CSAT for all tickets not yet checkpointed ─────

def sync_per_ticket():
    log("=== PHASE 3: Syncing conversations + time entries + CSAT ===")

    all_ticket_ids = get_existing_ticket_ids()
    done_ids = get_checkpoint()
    ticket_ids = [tid for tid in all_ticket_ids if tid not in done_ids]

    log(f"Tickets to process: {len(ticket_ids)} (skipping {len(done_ids)} already done)")

    if not ticket_ids:
        log("All tickets already synced!")
        return

    total = len(ticket_ids)
    conv_batch, time_batch, csat_batch, ckpt_batch = [], [], [], []
    conv_total = time_total = csat_total = 0
    req_count = 0
    start = time.time()

    for i, tid in enumerate(ticket_ids):

        data = fetch(f"/tickets/{tid}/conversations")
        if data and isinstance(data, list):
            for d in data:
                d["ticket_id"] = tid
            conv_batch.extend(data)

        data = fetch(f"/tickets/{tid}/time_entries")
        if data and isinstance(data, list):
            for d in data:
                d["ticket_id"] = tid
            time_batch.extend(data)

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
            pct = round((i + 1) / total * 100, 1)
            remaining = round(((time.time() - start) / (i + 1)) * (total - i - 1) / 60, 1)
            log(f"Progress: {i+1}/{total} ({pct}%) | {elapsed} min elapsed | ~{remaining} min remaining | Conv:{conv_total+len(conv_batch)} Time:{time_total+len(time_batch)} CSAT:{csat_total+len(csat_batch)}")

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

    if ckpt_batch:
        log("  Final upload...")
        upload_rows(conv_batch, CONV_TABLE)
        upload_rows(time_batch, TIME_TABLE)
        upload_rows(csat_batch, CSAT_TABLE)
        save_checkpoint(ckpt_batch)
        conv_total += len(conv_batch)
        time_total += len(time_batch)
        csat_total += len(csat_batch)

    log(f"=== PHASE 3 done. Conv:{conv_total} Time:{time_total} CSAT:{csat_total} ===")


# ── MAIN ─────────────────────────────────────────────────────────────────────

def main():
    log("=== Freshdesk September Sync Started ===")
    start = time.time()

    # Phase 1 — refresh all config/reference tables
    sync_config_tables()

    # Phase 2 — pull missing tickets: Sep 29-30 (recent) + Sep 1-19 (historical gap)
    log("=== PHASE 2: Pulling missing tickets ===")
    sync_tickets_date_range("2026-09-29T00:00:00Z", "2026-09-29T23:59:59Z", "Sep 29")
    sync_tickets_date_range("2026-09-01T00:00:00Z", "2026-09-19T23:59:59Z", "Sep 1-19")

    # Phase 3 — conversations/time/CSAT for all tickets not yet done
    sync_per_ticket()

    elapsed = round((time.time() - start) / 60, 1)
    log(f"=== All done in {elapsed} minutes ===")


if __name__ == "__main__":
    main()
