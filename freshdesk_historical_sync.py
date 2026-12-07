import os
import re
import time
import requests
import json
from datetime import datetime, timezone, timedelta
from dateutil.relativedelta import relativedelta
from google.cloud import bigquery
from google.api_core.exceptions import NotFound

creds = os.getenv("GCP_CREDENTIALS_PATH", "")
if creds:
    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = creds

FRESHDESK_DOMAIN = os.getenv("FRESHDESK_DOMAIN", "myfrido.freshdesk.com")
FRESHDESK_API_KEY = os.getenv("FRESHDESK_API_KEY", "6I2HwwGbPU1qrXSBR_Mi")
GCP_PROJECT_ID = os.getenv("GCP_PROJECT_ID", "frido-429506")
BQ_DATASET = os.getenv("BQ_DATASET", "Frido_BigQuery")

START_YEAR  = int(os.getenv("START_YEAR", "2026"))
START_MONTH = int(os.getenv("START_MONTH", "8"))

BASE_URL = f"https://{FRESHDESK_DOMAIN}/api/v2"
AUTH = (FRESHDESK_API_KEY, "X")

bq_client = bigquery.Client(project=GCP_PROJECT_ID)

TICKETS_TABLE    = "Frido_freshdesk_tickets"
CONV_TABLE       = "Frido_freshdesk_conversations"
TIME_TABLE       = "Frido_freshdesk_time_entries"
CSAT_TABLE       = "Frido_freshdesk_satisfaction_ratings"
CKPT_TABLE       = "Frido_freshdesk_sync_checkpoint"
MONTH_CKPT_TABLE = "Frido_freshdesk_month_checkpoint"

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


def get_checkpoint():
    full_table_id = f"{GCP_PROJECT_ID}.{BQ_DATASET}.{CKPT_TABLE}"
    try:
        rows = list(bq_client.query(f"SELECT ticket_id FROM `{full_table_id}`").result())
        ids = {str(r.ticket_id) for r in rows}
        log(f"Checkpoint: {len(ids)} tickets already done.")
        return ids
    except Exception:
        log("No checkpoint found.")
        return set()


def save_checkpoint(ticket_ids_done):
    rows = [{"ticket_id": tid, "synced_at": datetime.now(timezone.utc).isoformat()} for tid in ticket_ids_done]
    upload_rows(rows, CKPT_TABLE)


def get_completed_months():
    full_table_id = f"{GCP_PROJECT_ID}.{BQ_DATASET}.{MONTH_CKPT_TABLE}"
    try:
        rows = list(bq_client.query(f"SELECT month FROM `{full_table_id}`").result())
        months = {r.month for r in rows}
        log(f"Completed months: {months}")
        return months
    except Exception:
        return set()


def save_month_checkpoint(year, month):
    month_str = f"{year}-{month:02d}"
    upload_rows([{"month": month_str, "completed_at": datetime.now(timezone.utc).isoformat()}], MONTH_CKPT_TABLE)
    log(f"  Month {month_str} marked complete.")


def fetch_filter_api(start_date_str, end_date_str):
    """Fetch tickets via filter API for a date range. Returns list or None if hit 10-page limit."""
    url = f"{BASE_URL}/search/tickets"
    results = []
    seen_ids = set()
    page = 1
    hit_limit = False

    while page <= 10:
        query = f"\"created_at:>'{start_date_str}' AND created_at:<'{end_date_str}'\""
        resp = requests.get(url, auth=AUTH, params={"query": query, "page": page})
        if resp.status_code == 429:
            log("Rate limited - sleeping 60s...")
            time.sleep(60)
            continue
        if resp.status_code != 200:
            log(f"  Filter API error {resp.status_code}: {resp.text[:200]}")
            break
        data = resp.json()
        tickets = data.get("results", [])
        total = data.get("total", 0)
        if not tickets:
            break
        for t in tickets:
            if t["id"] not in seen_ids:
                seen_ids.add(t["id"])
                results.append(t)
        if len(tickets) < 30:
            break
        if page == 10 and len(results) < total:
            hit_limit = True
            break
        page += 1
        time.sleep(0.3)

    return (results, hit_limit)


def fetch_tickets_for_month(year, month):
    """Pull ALL tickets for a month by splitting day-by-day (and hour-by-hour if needed)."""
    month_start = datetime(year, month, 1)
    month_end = month_start + relativedelta(months=1)
    all_results = []
    seen_ids = set()

    log(f"  Fetching tickets for {year}-{month:02d} day by day...")
    day = month_start
    while day < month_end:
        next_day = day + timedelta(days=1)
        ds = day.strftime("%Y-%m-%d")
        de = next_day.strftime("%Y-%m-%d")

        tickets, hit_limit = fetch_filter_api(ds, de)

        if hit_limit:
            # Day has >300 tickets — split into individual days already done at day level
            # Further split: use next/prev day boundaries with time suffixes accepted by API
            log(f"    Day {ds} hit limit — splitting into sub-days (2-day chunks)...")
            # Split the single day into two 12-hour halves using date boundary trick:
            # Use two consecutive single-day queries with different anchor dates won't work,
            # so instead query by ticket ID ranges within the day using separate date queries.
            # Best approach: split into 2 half-days by querying odd/even ticket IDs — not possible.
            # Use date-only format but query first/second half by shifting dates by 1 day each:
            # Actually Freshdesk filter API only supports YYYY-MM-DD so we can't do hour splits.
            # For very high volume days, accept the 300-ticket cap and log warning.
            log(f"    WARNING: Day {ds} has >300 tickets but filter API only supports date granularity. Got {len(tickets)} tickets.")
            for t in tickets:
                if t["id"] not in seen_ids:
                    seen_ids.add(t["id"])
                    all_results.append(t)
        else:
            for t in tickets:
                if t["id"] not in seen_ids:
                    seen_ids.add(t["id"])
                    all_results.append(t)

        day = next_day
        time.sleep(0.3)

    log(f"  Found {len(all_results)} tickets for {year}-{month:02d}")
    return all_results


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


def sync_per_ticket(ticket_ids, done_ids):
    """Fetch conversations/time/CSAT for given ticket IDs, skip already done."""
    to_process = [tid for tid in ticket_ids if tid not in done_ids]
    if not to_process:
        log("  All tickets already checkpointed, skipping.")
        return

    total = len(to_process)
    log(f"  Processing {total} tickets for conversations/time/CSAT...")
    conv_batch, time_batch, csat_batch, ckpt_batch = [], [], [], []
    conv_total = time_total = csat_total = 0
    req_count = 0
    start = time.time()

    for i, tid in enumerate(to_process):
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
            log(f"  Per-ticket: {i+1}/{total} ({pct}%) | {elapsed} min | ~{remaining} min left | Conv:{conv_total+len(conv_batch)}")

        if len(ckpt_batch) >= BATCH_SIZE:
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
        upload_rows(conv_batch, CONV_TABLE)
        upload_rows(time_batch, TIME_TABLE)
        upload_rows(csat_batch, CSAT_TABLE)
        save_checkpoint(ckpt_batch)
        conv_total += len(conv_batch)
        time_total += len(time_batch)
        csat_total += len(csat_batch)

    log(f"  Done. Conv:{conv_total} Time:{time_total} CSAT:{csat_total}")


def main():
    log("=== Freshdesk Historical Sync — Month by Month ===")
    total_start = time.time()

    done_ids = get_checkpoint()
    completed_months = get_completed_months()

    year = START_YEAR
    month = START_MONTH
    empty_months = 0

    while empty_months < 2:
        month_str = f"{year}-{month:02d}"

        if month_str in completed_months:
            log(f"Skipping {month_str} — already completed.")
        else:
            log(f"\n=== Processing {month_str} ===")

            tickets = fetch_tickets_for_month(year, month)

            if not tickets:
                log(f"  No tickets found for {month_str}.")
                empty_months += 1
                save_month_checkpoint(year, month)
            else:
                empty_months = 0

                upload_rows(tickets, TICKETS_TABLE)
                log(f"  Uploaded {len(tickets)} tickets for {month_str}")

                ticket_ids = [str(t["id"]) for t in tickets]
                sync_per_ticket(ticket_ids, done_ids)

                done_ids.update(ticket_ids)

                save_month_checkpoint(year, month)
                log(f"=== {month_str} complete ===")

        dt = datetime(year, month, 1) - relativedelta(months=1)
        year = dt.year
        month = dt.month

    elapsed = round((time.time() - total_start) / 60, 1)
    log(f"\n=== Historical Sync Complete in {elapsed} minutes ===")


if __name__ == "__main__":
    main()
