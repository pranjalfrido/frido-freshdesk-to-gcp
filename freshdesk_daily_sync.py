import os
import re
import time
import requests
import json
from datetime import datetime, timezone, timedelta
from google.cloud import bigquery
from google.api_core.exceptions import NotFound

creds = os.getenv("GCP_CREDENTIALS_PATH", "")
if creds:
    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = creds

FRESHDESK_DOMAIN = os.getenv("FRESHDESK_DOMAIN", "myfrido.freshdesk.com")
FRESHDESK_API_KEY = os.getenv("FRESHDESK_API_KEY", "6I2HwwGbPU1qrXSBR_Mi")
GCP_PROJECT_ID   = os.getenv("GCP_PROJECT_ID", "frido-429506")
BQ_DATASET       = os.getenv("BQ_DATASET", "Frido_BigQuery")

BASE_URL = f"https://{FRESHDESK_DOMAIN}/api/v2"
AUTH     = (FRESHDESK_API_KEY, "X")

bq_client = bigquery.Client(project=GCP_PROJECT_ID)

# Yesterday midnight IST → pull everything updated since then
SINCE = (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%dT00:00:00Z")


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


def load_to_bq(table_name, rows, write_disp=bigquery.WriteDisposition.WRITE_TRUNCATE):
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
        write_disposition=write_disp,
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


def freshdesk_get_single(endpoint):
    url = f"{BASE_URL}{endpoint}"
    resp = requests.get(url, auth=AUTH)
    if resp.status_code == 200:
        return resp.json()
    return None


# ── FULL REPLACE TABLES (small config data) ──────────────────────────────────

def sync_agents():
    log("Syncing agents...")
    load_to_bq("Frido_freshdesk_agents", freshdesk_get("/agents"))

def sync_groups():
    log("Syncing groups...")
    load_to_bq("Frido_freshdesk_groups", freshdesk_get("/groups"))

def sync_roles():
    log("Syncing roles...")
    load_to_bq("Frido_freshdesk_roles", freshdesk_get("/roles"))

def sync_companies():
    log("Syncing companies...")
    load_to_bq("Frido_freshdesk_companies", freshdesk_get("/companies"))

def sync_products():
    log("Syncing products...")
    load_to_bq("Frido_freshdesk_products", freshdesk_get("/products"))

def sync_business_hours():
    log("Syncing business hours...")
    load_to_bq("Frido_freshdesk_business_hours", freshdesk_get("/business_hours"))

def sync_sla_policies():
    log("Syncing SLA policies...")
    load_to_bq("Frido_freshdesk_sla_policies", freshdesk_get("/sla_policies"))

def sync_email_configs():
    log("Syncing email configs...")
    load_to_bq("Frido_freshdesk_email_configs", freshdesk_get("/email_configs"))

def sync_ticket_fields():
    log("Syncing ticket fields...")
    load_to_bq("Frido_freshdesk_ticket_fields", freshdesk_get("/ticket_fields"))

def sync_contact_fields():
    log("Syncing contact fields...")
    load_to_bq("Frido_freshdesk_contact_fields", freshdesk_get("/contact_fields"))

def sync_company_fields():
    log("Syncing company fields...")
    load_to_bq("Frido_freshdesk_company_fields", freshdesk_get("/company_fields"))

def sync_ticket_forms():
    log("Syncing ticket forms...")
    resp = requests.get(f"{BASE_URL}/ticket-forms", auth=AUTH, params={"per_page": 50})
    if resp.status_code == 200:
        data = resp.json()
        load_to_bq("Frido_freshdesk_ticket_forms", data if isinstance(data, list) else [data])

def sync_canned_responses():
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
    load_to_bq("Frido_freshdesk_canned_responses", all_responses)
    load_to_bq("Frido_freshdesk_canned_response_folders", folders)

def sync_scenario_automations():
    log("Syncing scenario automations...")
    load_to_bq("Frido_freshdesk_scenario_automations", freshdesk_get("/scenario_automations"))

def sync_portals():
    log("Syncing portals...")
    load_to_bq("Frido_freshdesk_portals", freshdesk_get("/portals"))

def sync_surveys():
    log("Syncing surveys...")
    load_to_bq("Frido_freshdesk_surveys", freshdesk_get("/surveys"))


# ── INCREMENTAL TABLES (only yesterday's data, appended) ─────────────────────

def sync_contacts_incremental():
    log(f"Syncing contacts updated since {SINCE}...")
    rows = freshdesk_get("/contacts", params={"_updated_since": SINCE})
    load_to_bq("Frido_freshdesk_contacts", rows, bigquery.WriteDisposition.WRITE_APPEND)

def sync_tickets_incremental():
    log(f"Syncing tickets updated since {SINCE}...")
    rows = freshdesk_get("/tickets", params={
        "updated_since": SINCE,
        "include": "description,requester,stats,company"
    })
    load_to_bq("Frido_freshdesk_tickets", rows, bigquery.WriteDisposition.WRITE_APPEND)
    return rows

def sync_per_ticket(tickets):
    """For today's tickets — fetch conversations, time entries, CSAT in one loop."""
    if not tickets:
        log("No new/updated tickets today — skipping per-ticket sync.")
        return

    log(f"Syncing conversations + time entries + CSAT for {len(tickets)} tickets...")
    conv_rows, time_rows, csat_rows = [], [], []
    req_count = 0

    for i, t in enumerate(tickets):
        tid = t.get("id")

        data = freshdesk_get(f"/tickets/{tid}/conversations")
        if data:
            for d in data:
                d["ticket_id"] = tid
            conv_rows.extend(data)

        data = freshdesk_get(f"/tickets/{tid}/time_entries")
        if data:
            for d in data:
                d["ticket_id"] = tid
            time_rows.extend(data)

        data = freshdesk_get_single(f"/tickets/{tid}/satisfaction_ratings")
        if data:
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

        if (i + 1) % 50 == 0:
            log(f"  {i+1}/{len(tickets)} tickets done...")

    load_to_bq("Frido_freshdesk_conversations",        conv_rows, bigquery.WriteDisposition.WRITE_APPEND)
    load_to_bq("Frido_freshdesk_time_entries",         time_rows, bigquery.WriteDisposition.WRITE_APPEND)
    load_to_bq("Frido_freshdesk_satisfaction_ratings", csat_rows, bigquery.WriteDisposition.WRITE_APPEND)


# ── MAIN ─────────────────────────────────────────────────────────────────────

def main():
    log(f"=== Freshdesk Daily Sync Started — pulling data since {SINCE} ===")
    start = time.time()

    # Full replace — config/reference tables (small, fast)
    sync_agents()
    sync_groups()
    sync_roles()
    sync_companies()
    sync_products()
    sync_business_hours()
    sync_sla_policies()
    sync_email_configs()
    sync_ticket_fields()
    sync_contact_fields()
    sync_company_fields()
    sync_ticket_forms()
    sync_canned_responses()
    sync_scenario_automations()
    sync_portals()
    sync_surveys()

    # Incremental — only new/updated since yesterday
    sync_contacts_incremental()
    tickets = sync_tickets_incremental()

    # Per-ticket data for today's tickets only
    sync_per_ticket(tickets)

    elapsed = round((time.time() - start) / 60, 1)
    log(f"=== Daily Sync Complete in {elapsed} minutes ===")


if __name__ == "__main__":
    main()
