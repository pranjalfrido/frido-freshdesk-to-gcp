"""Quick one-time sync of all reference tables."""
import os, re, json, time, requests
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
bq       = bigquery.Client(project=GCP_PROJECT_ID)

from datetime import datetime
def log(msg): print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)

def safe_col(key):
    key = re.sub(r"[^a-zA-Z0-9_]", "_", str(key))
    if key and key[0].isdigit(): key = "col_" + key
    return key[:300]

def flatten(obj, prefix=""):
    out = {}
    if not isinstance(obj, dict): return out
    for k, v in obj.items():
        full = f"{prefix}_{k}" if prefix else k
        if isinstance(v, dict): out.update(flatten(v, full))
        elif isinstance(v, list): out[full] = json.dumps(v, ensure_ascii=False)
        else: out[full] = v
    return out

def load_to_bq(table, rows):
    if not rows:
        log(f"  {table}: no rows, skipping.")
        return
    flat = [flatten(r) if isinstance(r, dict) else {"value": str(r)} for r in rows]
    all_keys = set()
    for r in flat: all_keys.update(r.keys())
    key_map = {k: safe_col(k) for k in all_keys}
    seen = set(); schema = []
    for k in sorted(all_keys):
        col = key_map[k]
        if col not in seen:
            seen.add(col)
            schema.append(bigquery.SchemaField(col, "STRING", mode="NULLABLE"))
    normalized = []
    for r in flat:
        row_out = {}
        for k in all_keys:
            col = key_map[k]; val = r.get(k)
            row_out[col] = None if val is None else (json.dumps(val, ensure_ascii=False) if isinstance(val, (dict, list)) else str(val))
        normalized.append(row_out)
    full_id = f"{GCP_PROJECT_ID}.{BQ_DATASET}.{table}"
    job_config = bigquery.LoadJobConfig(
        schema=schema,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        ignore_unknown_values=True,
    )
    bq.load_table_from_json(normalized, full_id, job_config=job_config).result()
    log(f"  {table}: {len(normalized)} rows loaded.")

def fd_get(endpoint, params=None):
    url = f"{BASE_URL}{endpoint}"
    params = dict(params or {}); results = []; page = 1
    while True:
        params["page"] = page; params["per_page"] = 100
        resp = requests.get(url, auth=AUTH, params=params)
        if resp.status_code == 429: time.sleep(60); continue
        if resp.status_code != 200: log(f"  HTTP {resp.status_code} on {endpoint}"); break
        data = resp.json()
        if not data: break
        if isinstance(data, list):
            results.extend(data)
            if len(data) < 100: break
            page += 1; time.sleep(0.5)
        else:
            return [data]
    return results

def main():
    log("=== Syncing all reference tables now ===")

    refs = [
        ("agents",               "/agents"),
        ("groups",               "/groups"),
        ("roles",                "/roles"),
        ("skills",               "/skills"),
        ("companies",            "/companies"),
        ("products",             "/products"),
        ("business_hours",       "/business_hours"),
        ("sla_policies",         "/sla_policies"),
        ("email_configs",        "/email_configs"),
        ("ticket_fields",        "/ticket_fields"),
        ("contact_fields",       "/contact_fields"),
        ("company_fields",       "/company_fields"),
        ("scenario_automations", "/scenario_automations"),
        ("tags",                 "/tags"),
        ("portals",              "/portals"),
        ("surveys",              "/surveys"),
        ("automations",          "/automations"),
    ]

    for name, endpoint in refs:
        log(f"Syncing {name}...")
        load_to_bq(f"Frido_freshdesk_{name}", fd_get(endpoint))

    # ticket forms
    log("Syncing ticket_forms...")
    resp = requests.get(f"{BASE_URL}/ticket-forms", auth=AUTH, params={"per_page": 50})
    if resp.status_code == 200:
        data = resp.json()
        load_to_bq("Frido_freshdesk_ticket_forms", data if isinstance(data, list) else [data])

    # canned responses
    log("Syncing canned_responses...")
    folders = fd_get("/canned_response_folders")
    all_resp = []
    for folder in folders:
        fid = folder.get("id")
        resps = fd_get(f"/canned_response_folders/{fid}/responses")
        for r in resps:
            r["folder_id"] = fid; r["folder_name"] = folder.get("name")
        all_resp.extend(resps)
    load_to_bq("Frido_freshdesk_canned_responses",        all_resp)
    load_to_bq("Frido_freshdesk_canned_response_folders", folders)

    log("=== All reference tables synced ===")

if __name__ == "__main__":
    main()
