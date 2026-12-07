import os
import time
import requests
import json
from datetime import datetime, timezone
from dotenv import load_dotenv
from google.cloud import bigquery
from google.api_core.exceptions import NotFound

load_dotenv()

FRESHDESK_DOMAIN = os.getenv("FRESHDESK_DOMAIN")  # myfrido.freshdesk.com
FRESHDESK_API_KEY = os.getenv("FRESHDESK_API_KEY")
GCP_PROJECT_ID = os.getenv("GCP_PROJECT_ID")
BQ_DATASET = os.getenv("BQ_DATASET")
GCP_CREDENTIALS_PATH = os.getenv("GCP_CREDENTIALS_PATH")

if GCP_CREDENTIALS_PATH:
    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = GCP_CREDENTIALS_PATH

BASE_URL = f"https://{FRESHDESK_DOMAIN}/api/v2"
AUTH = (FRESHDESK_API_KEY, "X")

bq_client = bigquery.Client(project=GCP_PROJECT_ID)


def log(msg):
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


def ensure_dataset():
    dataset_ref = bq_client.dataset(BQ_DATASET)
    try:
        bq_client.get_dataset(dataset_ref)
        log(f"Dataset {BQ_DATASET} exists.")
    except NotFound:
        dataset = bigquery.Dataset(f"{GCP_PROJECT_ID}.{BQ_DATASET}")
        dataset.location = "US"
        bq_client.create_dataset(dataset)
        log(f"Created dataset {BQ_DATASET}.")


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
            log("Rate limited — sleeping 60s...")
            time.sleep(60)
            continue
        if resp.status_code != 200:
            log(f"Error {resp.status_code} on {endpoint}: {resp.text[:200]}")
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
    if resp.status_code != 200:
        log(f"Error {resp.status_code} on {endpoint}: {resp.text[:200]}")
        return None
    return resp.json()


def safe_col(key):
    import re
    key = key.replace("-", "_").replace(".", "_").replace(" ", "_")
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


def load_to_bq(table_name, rows):
    if not rows:
        log(f"No data for {table_name}, skipping.")
        return

    flat_rows = []
    for row in rows:
        if isinstance(row, dict):
            flat_rows.append(flatten(row))
        else:
            flat_rows.append({"value": str(row)})

    all_keys = set()
    for r in flat_rows:
        all_keys.update(r.keys())

    key_map = {k: safe_col(k) for k in all_keys}

    seen_cols = set()
    schema = []
    for key in sorted(all_keys):
        col = key_map[key]
        if col not in seen_cols:
            seen_cols.add(col)
            schema.append(bigquery.SchemaField(col, "STRING", mode="NULLABLE"))

    normalized = []
    for r in flat_rows:
        row_out = {}
        for key in all_keys:
            col = key_map[key]
            val = r.get(key)
            if val is None:
                row_out[col] = None
            elif isinstance(val, (dict, list)):
                row_out[col] = json.dumps(val, ensure_ascii=False)
            else:
                row_out[col] = str(val)
        normalized.append(row_out)

    full_table_id = f"{GCP_PROJECT_ID}.{BQ_DATASET}.{table_name}"

    job_config = bigquery.LoadJobConfig(
        schema=schema,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
    )

    job = bq_client.load_table_from_json(normalized, full_table_id, job_config=job_config)
    job.result()
    log(f"Loaded {len(normalized)} rows into {table_name}")


# ── SYNC FUNCTIONS ────────────────────────────────────────────────────────────

def sync_tickets():
    log("Syncing tickets...")
    rows = freshdesk_get("/tickets", params={"include": "description,requester,stats,company"})
    load_to_bq("Frido_freshdesk_tickets", rows)
    return rows


def per_ticket_sync(tickets, endpoint_fn, label, table_name, batch_size=1000):
    """Fetch per-ticket data for ALL tickets, upload in batches to BQ."""
    log(f"Syncing {label} for ALL {len(tickets)} tickets (rate limit: 700/min)...")
    batch = []
    req_count = 0
    batch_num = 0
    write_disp = bigquery.WriteDisposition.WRITE_TRUNCATE

    for i, t in enumerate(tickets):
        tid = t.get("id")
        data = endpoint_fn(tid)
        if data:
            if isinstance(data, list):
                for d in data:
                    d["ticket_id"] = tid
                batch.extend(data)
            else:
                data["ticket_id"] = tid
                batch.append(data)

        req_count += 1
        # ~85 req/min to stay safe under shared 700/min limit
        time.sleep(0.08)
        if req_count % 60 == 0:
            time.sleep(2)

        if i % 200 == 0:
            log(f"  {label}: {i}/{len(tickets)} tickets done, {len(batch)} records so far...")

        if len(batch) >= batch_size or i == len(tickets) - 1:
            if batch:
                flat = [flatten(r) for r in batch]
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
                batch_num += 1
                log(f"  Batch {batch_num} uploaded: {len(normalized)} rows to {table_name}")
                batch = []
                write_disp = bigquery.WriteDisposition.WRITE_APPEND

    log(f"Done syncing {label}.")


def sync_conversations(tickets):
    per_ticket_sync(
        tickets,
        endpoint_fn=lambda tid: freshdesk_get(f"/tickets/{tid}/conversations"),
        label="conversations",
        table_name="Frido_freshdesk_conversations",
    )


def sync_contacts():
    log("Syncing contacts...")
    rows = freshdesk_get("/contacts")
    load_to_bq("Frido_freshdesk_contacts", rows)


def sync_agents():
    log("Syncing agents...")
    rows = freshdesk_get("/agents")
    load_to_bq("Frido_freshdesk_agents", rows)


def sync_groups():
    log("Syncing groups...")
    rows = freshdesk_get("/groups")
    load_to_bq("Frido_freshdesk_groups", rows)


def sync_companies():
    log("Syncing companies...")
    rows = freshdesk_get("/companies")
    load_to_bq("Frido_freshdesk_companies", rows)


def sync_roles():
    log("Syncing roles...")
    rows = freshdesk_get("/roles")
    load_to_bq("Frido_freshdesk_roles", rows)


def sync_skills():
    log("Syncing skills...")
    rows = freshdesk_get("/skills")
    load_to_bq("Frido_freshdesk_skills", rows)


def sync_ticket_fields():
    log("Syncing ticket fields...")
    rows = freshdesk_get("/ticket_fields")
    load_to_bq("Frido_freshdesk_ticket_fields", rows)


def sync_contact_fields():
    log("Syncing contact fields...")
    rows = freshdesk_get("/contact_fields")
    load_to_bq("Frido_freshdesk_contact_fields", rows)


def sync_company_fields():
    log("Syncing company fields...")
    rows = freshdesk_get("/company_fields")
    load_to_bq("Frido_freshdesk_company_fields", rows)


def sync_products():
    log("Syncing products...")
    rows = freshdesk_get("/products")
    load_to_bq("Frido_freshdesk_products", rows)


def sync_business_hours():
    log("Syncing business hours...")
    rows = freshdesk_get("/business_hours")
    load_to_bq("Frido_freshdesk_business_hours", rows)


def sync_sla_policies():
    log("Syncing SLA policies...")
    rows = freshdesk_get("/sla_policies")
    load_to_bq("Frido_freshdesk_sla_policies", rows)


def sync_email_configs():
    log("Syncing email configs...")
    rows = freshdesk_get("/email_configs")
    load_to_bq("Frido_freshdesk_email_configs", rows)


def sync_time_entries(tickets):
    per_ticket_sync(
        tickets,
        endpoint_fn=lambda tid: freshdesk_get(f"/tickets/{tid}/time_entries"),
        label="time entries",
        table_name="Frido_freshdesk_time_entries",
    )


def sync_satisfaction_ratings(tickets):
    per_ticket_sync(
        tickets,
        endpoint_fn=lambda tid: freshdesk_get_single(f"/tickets/{tid}/satisfaction_ratings"),
        label="CSAT ratings",
        table_name="Frido_freshdesk_satisfaction_ratings",
    )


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
    rows = freshdesk_get("/scenario_automations")
    load_to_bq("Frido_freshdesk_scenario_automations", rows)


def sync_tags():
    log("Syncing tags...")
    rows = freshdesk_get("/tags")
    load_to_bq("Frido_freshdesk_tags", rows)


def sync_ticket_forms():
    log("Syncing ticket forms...")
    url = f"{BASE_URL}/ticket-forms"
    resp = requests.get(url, auth=AUTH, params={"per_page": 50})
    if resp.status_code == 200:
        rows = resp.json() if isinstance(resp.json(), list) else [resp.json()]
        load_to_bq("Frido_freshdesk_ticket_forms", rows)
    else:
        log(f"Error {resp.status_code} on /ticket-forms: {resp.text[:200]}")


def sync_portals():
    log("Syncing portals...")
    rows = freshdesk_get("/portals")
    load_to_bq("Frido_freshdesk_portals", rows)


def sync_surveys():
    log("Syncing surveys...")
    rows = freshdesk_get("/surveys")
    load_to_bq("Frido_freshdesk_surveys", rows)


def sync_automations():
    log("Syncing automations...")
    rows = freshdesk_get("/automations")
    load_to_bq("Frido_freshdesk_automations", rows)


# ── MAIN ─────────────────────────────────────────────────────────────────────

def main():
    log("=== Freshdesk to BigQuery Full Sync Started ===")
    start = time.time()

    ensure_dataset()

    sync_agents()
    sync_groups()
    sync_roles()
    sync_skills()
    sync_contacts()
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
    sync_tags()
    sync_portals()
    sync_surveys()
    sync_automations()

    tickets = sync_tickets()

    if tickets:
        sync_conversations(tickets)
        sync_time_entries(tickets)
        sync_satisfaction_ratings(tickets)

    elapsed = round(time.time() - start, 1)
    log(f"=== Full Sync Complete in {elapsed}s. All tables loaded to BigQuery. ===")


if __name__ == "__main__":
    main()
