"""
Freshdesk Ticket Activities → BigQuery Pipeline
=================================================
Runs daily at 06:30 IST via Cloud Scheduler → Cloud Run Job.
Must complete before 09:30 IST.

How it works
------------
1. Reads MAX(export_date) checkpoint from Frido_freshdesk_ticket_activities_raw in BQ.
   If no checkpoint (first run) it backfills all available dates (last 30 days).
2. For each missing date, hits the Freshdesk activities export API:
      GET /api/v2/export/ticket_activities?created_at=YYYY-MM-DD
   Gets signed S3 URL → downloads full JSON → parses 70K+ events.
3. Writes raw events → Frido_freshdesk_ticket_activities_raw  (WRITE_APPEND)
4. Computes FRT & AHT per assignment instance → Frido_freshdesk_ticket_activity_metrics (WRITE_APPEND)
   Joins agent names + emp_id from Sharepoint_To_GCP__Lingesh_Sentiment_Analysis_Report__Employee_Id_s
   Joins ticket source from Frido_freshdesk_tickets

Tables written
--------------
  Frido_freshdesk_ticket_activities_raw      (WRITE_APPEND, keyed on export_date+ticket_id+performed_at)
  Frido_freshdesk_ticket_activity_metrics    (WRITE_APPEND, keyed on export_date+ticket_id+assignment_instance)

FRT Logic
---------
  Assignment event : performer_type=system, activity_automation_type=0, activity_agent_id has value
  FRT start        : assignment timestamp
  FRT end          : first event where performer_type=user AND performer_id=assigned_agent AND note exists
  If no note found → FRT = NULL (not counted)

AHT Logic
---------
  AHT start : assignment timestamp (same as FRT)
  AHT end   : first event where performer_type=user AND performer_id=assigned_agent AND
              activity_status IN closure statuses list
  Each assignment instance is tracked separately even if same agent assigned multiple times
"""

import os
import json
import uuid
import logging
import requests
from collections import defaultdict
from datetime import datetime, timezone, timedelta, date

from dotenv import load_dotenv
from google.cloud import bigquery
from google.api_core.exceptions import NotFound

load_dotenv()

# ── Config ────────────────────────────────────────────────────────────────────

creds = os.getenv("GCP_CREDENTIALS_PATH", "")
if creds:
    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = creds

FRESHDESK_DOMAIN  = os.getenv("FRESHDESK_DOMAIN",  "myfrido.freshdesk.com")
FRESHDESK_API_KEY = os.getenv("FRESHDESK_ACTIVITIES_API_KEY", os.getenv("FRESHDESK_API_KEY", "StTxe_PMJnpfWjRTcFRN"))
GCP_PROJECT_ID    = os.getenv("GCP_PROJECT_ID",     "frido-429506")
BQ_DATASET        = os.getenv("BQ_DATASET",         "Frido_BigQuery")

BASE_URL = f"https://{FRESHDESK_DOMAIN}/api/v2"
AUTH     = (FRESHDESK_API_KEY, "X")

RAW_TABLE     = f"{GCP_PROJECT_ID}.{BQ_DATASET}.Frido_freshdesk_ticket_activities_raw"
METRICS_TABLE = f"{GCP_PROJECT_ID}.{BQ_DATASET}.Frido_freshdesk_ticket_activity_metrics"

SYNC_LOAD_ID = f"{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"

# Freshdesk source code → readable name
SOURCE_MAP = {
    "1": "Email", "2": "Portal", "3": "Phone", "4": "Forums",
    "6": "Facebook", "7": "Chat", "8": "Mobihelp", "9": "Feedback Widget",
    "10": "Outbound Email", "11": "E-commerce", "12": "Bot",
    "13": "WhatsApp", "17": "Instagram", "18": "Twitter",
    "19": "LINE", "20": "SMS", "100": "Internal",
}

# Note type code → readable name
NOTE_TYPE_MAP = {
    "0": "Reply", "1": "Forward", "2": "Reply to Forward",
    "3": "Private Note", "4": "Public Note", "5": "Phone Note", "6": "Broadcast Note",
}

# Automation type code → readable name
AUTOMATION_TYPE_MAP = {
    "0": "Automatic Ticket Assignment", "1": "Dispatcher",
    "3": "Supervisor", "4": "Observer",
}

# AHT closure statuses
AHT_CLOSURE_STATUSES = {
    "Pending", "Waiting on Internal Team", "Closed", "Resolved",
    "Need more information", "Waiting on Customer",
    "Waiting on Third Party (logistics)", "Escalated",
}

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

# ── BigQuery client ───────────────────────────────────────────────────────────

bq = bigquery.Client(project=GCP_PROJECT_ID)

# ── Helpers ───────────────────────────────────────────────────────────────────

def parse_utc(s):
    if not s:
        return None
    s = str(s).strip()
    for fmt in ("%d-%m-%Y %H:%M:%S +0000", "%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%d %H:%M:%S +0000", "%Y-%m-%dT%H:%M:%S+00:00"):
        try:
            return datetime.strptime(s, fmt).replace(tzinfo=timezone.utc)
        except ValueError:
            continue
    return None

def to_ist_str(dt):
    if dt is None:
        return None
    return (dt + timedelta(hours=5, minutes=30)).strftime("%Y-%m-%d %H:%M:%S")

def fmt_hms(seconds):
    if seconds is None:
        return None
    seconds = int(seconds)
    h, rem = divmod(seconds, 3600)
    m, s   = divmod(rem, 60)
    return f"{h:02d}:{m:02d}:{s:02d}"

def load_to_bq(table_id, rows, write_disposition=bigquery.WriteDisposition.WRITE_APPEND):
    if not rows:
        log.info(f"  No rows to load into {table_id}")
        return
    job_config = bigquery.LoadJobConfig(
        write_disposition=write_disposition,
        autodetect=True,
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        schema_update_options=[bigquery.SchemaUpdateOption.ALLOW_FIELD_ADDITION],
    )
    job = bq.load_table_from_json(rows, table_id, job_config=job_config)
    job.result()
    log.info(f"  Loaded {len(rows)} rows into {table_id}")

# ── Step 1: Find missing dates to process ────────────────────────────────────

def get_already_loaded_dates():
    """Return set of export_date strings already in BQ raw table."""
    try:
        rows = bq.query(f"""
            SELECT DISTINCT export_date
            FROM `{RAW_TABLE}`
        """).result()
        return {str(r.export_date) for r in rows}
    except NotFound:
        return set()

def get_dates_to_process():
    """Return list of date strings (YYYY-MM-DD) that need to be loaded."""
    already_loaded = get_already_loaded_dates()
    today = date.today()
    # Yesterday is the latest available (today's export not ready yet)
    yesterday = today - timedelta(days=1)
    # Go back up to 29 days (Freshdesk keeps files for 30 days)
    dates = []
    for i in range(29):
        d = yesterday - timedelta(days=i)
        d_str = d.strftime("%Y-%m-%d")
        if d_str not in already_loaded:
            dates.append(d_str)
    dates.reverse()  # process oldest first
    return dates

# ── Step 2: Fetch activities from Freshdesk ───────────────────────────────────

def fetch_activities(date_str):
    """Fetch activities JSON for a given date. Returns list of activity dicts or None."""
    resp = requests.get(
        f"{BASE_URL}/export/ticket_activities",
        auth=AUTH,
        params={"created_at": date_str},
        timeout=60,
    )
    if resp.status_code in (404, 403):
        log.warning(f"  No export available for {date_str} ({resp.status_code}) — skipping")
        return None
    resp.raise_for_status()
    data = resp.json()
    exports = data.get("export", [])
    if not exports or not exports[0].get("url"):
        log.warning(f"  No S3 URL returned for {date_str}")
        return None
    s3_url = exports[0]["url"]
    log.info(f"  Downloading S3 file for {date_str}...")
    r2 = requests.get(s3_url, timeout=120)
    r2.raise_for_status()
    payload = r2.json()
    activities = payload.get("activities_data", [])
    log.info(f"  Got {len(activities)} activities for {date_str}")
    return activities

# ── Step 3: Flatten raw activities ───────────────────────────────────────────

def flatten_activities(activities, export_date):
    """Flatten list of activity dicts into BQ-ready rows."""
    rows = []
    for a in activities:
        act = a.get("activity", {})
        note = act.get("note", {})
        automation = act.get("automation", {})
        note_type_code = str(note.get("type", "")) if note else ""
        auto_type_code = str(automation.get("type", "")) if automation else ""
        rows.append({
            "export_date"            : export_date,
            "performed_at_utc"       : a.get("performed_at", ""),
            "performed_at_ist"       : to_ist_str(parse_utc(a.get("performed_at", ""))),
            "ticket_id"              : str(a.get("ticket_id", "")),
            "performer_type"         : a.get("performer_type", ""),
            "performer_id"           : str(a.get("performer_id", "")) if a.get("performer_id") else None,
            "activity_status"        : act.get("status", None),
            "activity_agent_id"      : str(act.get("agent_id", "")) if act.get("agent_id") else None,
            "activity_group"         : act.get("group", None),
            "activity_priority"      : str(act.get("priority", "")) if act.get("priority") is not None else None,
            "activity_source"        : str(act.get("source", "")) if act.get("source") is not None else None,
            "activity_product"       : act.get("product", None),
            "activity_new_ticket"    : str(act.get("new_ticket", "")) if act.get("new_ticket") is not None else None,
            "activity_note_id"       : str(note.get("id", "")) if note.get("id") else None,
            "activity_note_type_code": note_type_code or None,
            "activity_note_type"     : NOTE_TYPE_MAP.get(note_type_code) if note_type_code else None,
            "activity_automation_type_code": auto_type_code or None,
            "activity_automation_type"     : AUTOMATION_TYPE_MAP.get(auto_type_code) if auto_type_code else None,
            "activity_automation_rule"     : automation.get("rule", None) if automation else None,
            "activity_due_by"        : to_ist_str(parse_utc(act.get("due_by"))) if act.get("due_by") else None,
            "activity_sla_policy"    : act.get("sla_policy", None),
            "activity_sub_category"  : act.get("Sub Category", None),
            "activity_sub_category_2": act.get("Sub Category 2", None),
            "activity_disposition"   : act.get("Disposition", None),
            "activity_escalation"    : act.get("Escalation Required", None),
            "activity_order_id"      : act.get("Order ID New", None),
            "activity_order_status"  : act.get("Order Status", None),
            "activity_payment_mode"  : act.get("Payment Mode", None),
            "activity_customer_name" : act.get("Customer Name", None),
            "activity_awb"           : act.get("AWB / Tracking Number", None),
            "activity_courier"       : act.get("Courier Partner", None),
            "activity_added_tags"    : json.dumps(act.get("added_tags")) if act.get("added_tags") else None,
            "activity_raw"           : json.dumps(act),
            "_sync_load_id"          : SYNC_LOAD_ID,
        })
    return rows

# ── Step 4: Load reference data from BQ ──────────────────────────────────────

def load_agent_map():
    """Load agent details: keyed by Freshdesk agent_id.
    Joins Frido_freshdesk_agents (id→email) with the employee sheet (email→name, emp_id).
    """
    log.info("Loading agent map from BQ...")
    # Step 1: email → (name, emp_id) from SharePoint employee table
    email_to_emp = {}
    for r in bq.query("""
        SELECT Name_Quatlity_Team, Emp_id, Email_Id
        FROM `frido-429506.sharepoint_to_gcp.Sharepoint_To_GCP__Lingesh_Sentiment_Analysis_Report__Employee_Id_s`
    """).result():
        if r.Email_Id:
            email_to_emp[r.Email_Id.lower().strip()] = {
                "name"   : r.Name_Quatlity_Team or "",
                "emp_id" : r.Emp_id or "",
            }

    # Step 2: agent_id → email from Freshdesk agents table
    agent_map = {}
    for r in bq.query(f"""
        SELECT id, contact_name, contact_email
        FROM `{GCP_PROJECT_ID}.{BQ_DATASET}.Frido_freshdesk_agents`
    """).result():
        email = (r.contact_email or "").lower().strip()
        emp   = email_to_emp.get(email, {})
        agent_map[str(r.id)] = {
            "name"   : emp.get("name") or r.contact_name or "Unknown",
            "email"  : r.contact_email or "",
            "emp_id" : emp.get("emp_id", ""),
        }
    log.info(f"  Loaded {len(agent_map)} agents")
    return agent_map

def load_ticket_source_map():
    log.info("Loading ticket sources from BQ...")
    ticket_source_map = {}
    for r in bq.query(f"""
        SELECT id, source
        FROM `{GCP_PROJECT_ID}.{BQ_DATASET}.Frido_freshdesk_tickets`
        WHERE DATE(PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', created_at)) >= DATE_SUB(CURRENT_DATE(), INTERVAL 60 DAY)
    """).result():
        ticket_source_map[str(r.id)] = str(r.source or "")
    log.info(f"  Loaded {len(ticket_source_map)} ticket sources")
    return ticket_source_map

# ── Step 5: Compute FRT & AHT metrics ────────────────────────────────────────

def compute_metrics(activities, export_date, agent_map, ticket_source_map):
    """Compute FRT & AHT per assignment instance from raw activities."""
    # Group by ticket
    ticket_rows = defaultdict(list)
    for a in activities:
        ticket_rows[str(a.get("ticket_id", ""))].append(a)

    results = []
    for ticket_id, rows in ticket_rows.items():
        # Sort by time
        rows.sort(key=lambda r: parse_utc(r.get("performed_at", "")) or datetime.min.replace(tzinfo=timezone.utc))

        # Get ticket source
        source_code = ticket_source_map.get(ticket_id, "")
        if not source_code:
            # fallback: find from new_ticket row in activities
            for r in rows:
                act = r.get("activity", {})
                if act.get("new_ticket") and act.get("source"):
                    source_code = str(act["source"])
                    break
        source_name = SOURCE_MAP.get(source_code, source_code or "Unknown")

        # Find all assignment events
        assignments = []
        for i, r in enumerate(rows):
            act = r.get("activity", {})
            automation = act.get("automation", {})
            if (
                r.get("performer_type") == "system"
                and automation.get("type") == 0
                and act.get("agent_id")
            ):
                assignments.append((i, str(act["agent_id"]), parse_utc(r.get("performed_at", ""))))

        for inst_num, (assign_idx, agent_id, assign_time) in enumerate(assignments, 1):
            if assign_time is None:
                continue

            # Window: from assignment to next assignment (or end of ticket)
            next_assign_idx = assignments[inst_num][0] if inst_num < len(assignments) else len(rows)

            frt_time       = None
            aht_end_time   = None
            aht_end_status = None

            for r in rows[assign_idx + 1: next_assign_idx]:
                if r.get("performer_type") != "user":
                    continue
                if str(r.get("performer_id", "")) != agent_id:
                    continue
                act = r.get("activity", {})
                event_time = parse_utc(r.get("performed_at", ""))

                # FRT — first note by this agent
                if frt_time is None and act.get("note"):
                    frt_time = event_time

                # AHT end — first closure status by this agent
                if aht_end_time is None and act.get("status", "") in AHT_CLOSURE_STATUSES:
                    aht_end_time   = event_time
                    aht_end_status = act["status"]

                if frt_time and aht_end_time:
                    break

            frt_seconds = int((frt_time - assign_time).total_seconds()) if frt_time else None
            aht_seconds = int((aht_end_time - assign_time).total_seconds()) if aht_end_time else None

            agent_info = agent_map.get(agent_id, {"name": "Unknown", "email": ""})

            results.append({
                "export_date"            : export_date,
                "ticket_id"              : ticket_id,
                "ticket_source_code"     : source_code,
                "ticket_source"          : source_name,
                "assignment_instance"    : inst_num,
                "agent_id"               : agent_id,
                "emp_id"                 : agent_info.get("emp_id", ""),
                "agent_name"             : agent_info["name"],
                "agent_email"            : agent_info["email"],
                "assigned_at_utc"        : rows[assign_idx].get("performed_at", ""),
                "assigned_at_ist"        : to_ist_str(assign_time),
                "frt_at_ist"             : to_ist_str(frt_time),
                "frt_seconds"            : frt_seconds,
                "frt_duration"           : fmt_hms(frt_seconds),
                "aht_end_at_ist"         : to_ist_str(aht_end_time),
                "aht_end_status"         : aht_end_status,
                "aht_seconds"            : aht_seconds,
                "aht_duration"           : fmt_hms(aht_seconds),
                "_sync_load_id"          : SYNC_LOAD_ID,
            })

    log.info(f"  Computed {len(results)} assignment instances")
    return results

# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    log.info("=" * 60)
    log.info("Freshdesk Activities Pipeline starting")
    log.info(f"SYNC_LOAD_ID: {SYNC_LOAD_ID}")
    log.info("=" * 60)

    # Find dates to process
    dates = get_dates_to_process()
    if not dates:
        log.info("All dates already loaded. Nothing to do.")
        return
    log.info(f"Dates to process: {dates}")

    # Load reference data once
    agent_map         = load_agent_map()
    ticket_source_map = load_ticket_source_map()

    for export_date in dates:
        log.info(f"\n── Processing {export_date} ──")

        activities = fetch_activities(export_date)
        if activities is None:
            log.warning(f"  Skipping {export_date} — no data available")
            continue

        # Raw table
        log.info("  Flattening raw activities...")
        raw_rows = flatten_activities(activities, export_date)
        load_to_bq(RAW_TABLE, raw_rows)

        # Metrics table
        log.info("  Computing FRT/AHT metrics...")
        metric_rows = compute_metrics(activities, export_date, agent_map, ticket_source_map)
        load_to_bq(METRICS_TABLE, metric_rows)

        log.info(f"  Done: {len(raw_rows)} raw rows, {len(metric_rows)} metric rows")

    log.info("\nPipeline complete.")

if __name__ == "__main__":
    main()
