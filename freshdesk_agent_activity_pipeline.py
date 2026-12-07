"""
Freshdesk Agent Activity → BigQuery Pipeline
=============================================
Runs daily at 06:40 IST via Cloud Scheduler → Cloud Run Job.

Flow:
1. Search pranjal.t@myfrido.com inbox for today's Frido_Agent_Activity email
2. Extract S3 download URL from email body
3. Download CSV from S3
4. Filter out dates already loaded in BQ (dedup by start_date)
5. Append new rows to Frido_freshdesk_agent_activity in BQ

Table: Frido_BigQuery.Frido_freshdesk_agent_activity
Columns: agent_name, status_name, duration_seconds, start_time, agent_email,
         agent_group, end_time, start_date, emp_id, _loaded_at
"""

import os, io, re, csv, logging, requests
from datetime import datetime, timezone, timedelta
from dotenv import load_dotenv
from google.cloud import bigquery
from google.api_core.exceptions import NotFound

load_dotenv()

# ── Config ─────────────────────────────────────────────────────────────────────
creds_path = os.getenv("GCP_CREDENTIALS_PATH", "")
if creds_path:
    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = creds_path

GCP_PROJECT_ID = os.getenv("GCP_PROJECT_ID", "frido-429506")
BQ_DATASET     = os.getenv("BQ_DATASET",     "Frido_BigQuery")
BQ_TABLE       = f"{GCP_PROJECT_ID}.{BQ_DATASET}.Frido_freshdesk_agent_activity"

TENANT_ID     = os.environ["OTP_FRIDO_TENANT_ID"]
CLIENT_ID     = os.environ["OTP_FRIDO_CLIENT_ID"]
CLIENT_SECRET = os.environ["OTP_FRIDO_CLIENT_SECRET"]
MAILBOX       = os.getenv("AGENT_ACTIVITY_MAILBOX",  "pranjal.t@myfrido.com")

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

bq = bigquery.Client(project=GCP_PROJECT_ID)

# ── Step 1: Get Graph API token ────────────────────────────────────────────────
def get_graph_token():
    resp = requests.post(
        f"https://login.microsoftonline.com/{TENANT_ID}/oauth2/v2.0/token",
        data={
            "grant_type":    "client_credentials",
            "client_id":     CLIENT_ID,
            "client_secret": CLIENT_SECRET,
            "scope":         "https://graph.microsoft.com/.default",
        },
        timeout=30,
    )
    resp.raise_for_status()
    return resp.json()["access_token"]

# ── Step 2: Find today's agent activity email and extract S3 URL ───────────────
def get_s3_url(token):
    headers = {"Authorization": f"Bearer {token}"}

    # Search for Frido_Agent_Activity emails, pick most recent
    resp = requests.get(
        f"https://graph.microsoft.com/v1.0/users/{MAILBOX}/messages"
        f"?$search=\"Frido_Agent_Activity\"&$top=5",
        headers=headers,
        timeout=30,
    )
    resp.raise_for_status()
    msgs = resp.json().get("value", [])
    if not msgs:
        raise RuntimeError("No Frido_Agent_Activity email found in mailbox")

    # Sort by received date, pick latest
    msgs.sort(key=lambda m: m["receivedDateTime"], reverse=True)
    latest = msgs[0]
    log.info(f"Found email: '{latest['subject']}' received {latest['receivedDateTime']}")

    # Get full body
    msg_resp = requests.get(
        f"https://graph.microsoft.com/v1.0/users/{MAILBOX}/messages/{latest['id']}?$select=body",
        headers=headers,
        timeout=30,
    )
    msg_resp.raise_for_status()
    body = msg_resp.json()["body"]["content"]

    # Extract S3 URL from href
    match = re.search(r'href="(https://s3[^"]+\.csv[^"]*)"', body)
    if not match:
        raise RuntimeError("Could not find S3 download URL in email body")

    s3_url = match.group(1).replace("&amp;", "&")
    log.info(f"S3 URL extracted (filename: {s3_url.split('/')[-1].split('?')[0]})")
    return s3_url

# ── Step 3: Download CSV from S3 ──────────────────────────────────────────────
def download_csv(s3_url):
    log.info("Downloading CSV from S3...")
    resp = requests.get(s3_url, timeout=120)
    resp.raise_for_status()
    log.info(f"Downloaded {len(resp.content):,} bytes")
    return resp.text

# ── Step 4: Get already-loaded dates from BQ ──────────────────────────────────
def get_loaded_dates():
    try:
        rows = bq.query(f"SELECT DISTINCT start_date FROM `{BQ_TABLE}`").result()
        return {str(r.start_date) for r in rows}
    except NotFound:
        return set()

# ── Step 5: Load employee map for emp_id enrichment ───────────────────────────
def load_emp_map():
    emp_map = {}
    for r in bq.query("""
        SELECT Email_Id, Emp_id
        FROM `frido-429506.sharepoint_to_gcp.Sharepoint_To_GCP__Lingesh_Sentiment_Analysis_Report__Employee_Id_s`
    """).result():
        if r.Email_Id:
            emp_map[r.Email_Id.lower().strip()] = r.Emp_id or ""
    log.info(f"Loaded {len(emp_map)} employees for emp_id enrichment")
    return emp_map

# ── Step 6: Parse CSV and filter new dates ─────────────────────────────────────
def fmt_hms(seconds):
    if seconds is None:
        return None
    h, rem = divmod(int(seconds), 3600)
    m, s   = divmod(rem, 60)
    return f"{h:02d}:{m:02d}:{s:02d}"

def parse_and_filter(csv_text, emp_map):
    # Always load yesterday's date — email arrives today, contains yesterday's full data
    from datetime import date, timedelta
    yesterday = (date.today() - timedelta(days=1)).strftime("%Y-%m-%d")
    log.info(f"Target date: {yesterday} (yesterday)")

    reader = csv.DictReader(io.StringIO(csv_text))
    new_rows = []
    for row in reader:
        start_date = row.get("Start Date", "").strip()
        if start_date != yesterday:
            continue

        duration_raw = row.get("Duration", "").strip()
        duration_sec = int(duration_raw) if duration_raw.isdigit() else None
        agent_email  = row.get("Agent email", "").strip()

        new_rows.append({
            "agent_name"      : row.get("Agent name", "").strip(),
            "status_name"     : row.get("Status name", "").strip(),
            "duration_seconds": duration_sec,
            "duration_hms"    : fmt_hms(duration_sec),
            "start_time"      : row.get("Start time", "").strip() or None,
            "agent_email"     : agent_email,
            "agent_group"     : row.get("Agent group", "").strip() or None,
            "end_time"        : row.get("End time", "").strip() or None,
            "start_date"      : start_date,
            "emp_id"          : emp_map.get(agent_email.lower(), ""),
            "_loaded_at"      : datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
        })

    log.info(f"Rows found for {yesterday}: {len(new_rows):,}")
    return new_rows, yesterday

# ── Step 7: Load to BQ ─────────────────────────────────────────────────────────
SCHEMA = [
    bigquery.SchemaField("agent_name",       "STRING"),
    bigquery.SchemaField("status_name",      "STRING"),
    bigquery.SchemaField("duration_seconds", "INTEGER"),
    bigquery.SchemaField("duration_hms",     "STRING"),
    bigquery.SchemaField("start_time",       "STRING"),
    bigquery.SchemaField("agent_email",      "STRING"),
    bigquery.SchemaField("agent_group",      "STRING"),
    bigquery.SchemaField("end_time",         "STRING"),
    bigquery.SchemaField("start_date",       "STRING"),
    bigquery.SchemaField("emp_id",           "STRING"),
    bigquery.SchemaField("_loaded_at",       "STRING"),
]

def load_to_bq(rows, target_date):
    if not rows:
        log.info("No rows to load.")
        return
    # Delete existing rows for this date first (safe rerun)
    bq.query(f"DELETE FROM `{BQ_TABLE}` WHERE start_date = '{target_date}'").result()
    log.info(f"Cleared existing rows for {target_date}")
    job_config = bigquery.LoadJobConfig(
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        schema=SCHEMA,
    )
    job = bq.load_table_from_json(rows, BQ_TABLE, job_config=job_config)
    job.result()
    log.info(f"Loaded {len(rows):,} rows into {BQ_TABLE}")

# ── Main ───────────────────────────────────────────────────────────────────────
def main():
    log.info("=" * 60)
    log.info("Freshdesk Agent Activity Pipeline starting")
    log.info("=" * 60)

    token    = get_graph_token()
    s3_url   = get_s3_url(token)
    csv_text = download_csv(s3_url)
    emp_map  = load_emp_map()

    rows, target_date = parse_and_filter(csv_text, emp_map)
    load_to_bq(rows, target_date)

    log.info("Pipeline complete.")

if __name__ == "__main__":
    main()
