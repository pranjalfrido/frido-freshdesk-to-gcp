"""
Gap-fill: fetches ALL missing tickets for Jun/Jul/Aug/Sep 2026 using
filter API with 6-dimension splitting: date+status+priority+type+group+agent
to ensure every chunk stays under 300 results (filter API max).
Only uploads tickets NOT already in BQ. Then syncs conversations for new tickets.
"""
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

BASE_URL = f"https://{FRESHDESK_DOMAIN}/api/v2"
AUTH = (FRESHDESK_API_KEY, "X")

bq_client = bigquery.Client(project=GCP_PROJECT_ID)

TICKETS_TABLE = "Frido_freshdesk_tickets"
CONV_TABLE    = "Frido_freshdesk_conversations"
CKPT_TABLE    = "Frido_freshdesk_sync_checkpoint"

STATUSES   = [2, 3, 4, 5, 6, 8, 10]
PRIORITIES = [1, 2, 3, 4]
TYPES      = ['Query', 'Complaint', 'Request']

MONTHS_TO_FILL = [
    (2026, 10, "2026-10-01T00:00:00Z", "2026-10-04T00:00:00Z"),
    (2026, 9, "2026-09-01T00:00:00Z", "2026-10-01T00:00:00Z"),
    (2026, 8, "2026-08-01T00:00:00Z", "2026-09-01T00:00:00Z"),
    (2026, 7, "2026-07-01T00:00:00Z", "2026-08-01T00:00:00Z"),
    (2026, 6, "2026-06-01T00:00:00Z", "2026-07-01T00:00:00Z"),
]

DAY_CKPT_TABLE = "Frido_freshdesk_day_checkpoint"

BATCH_SIZE = 500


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


def get_existing_ids_for_month(month_start, month_end):
    q = f"""
        SELECT CAST(id AS STRING) as id
        FROM `{GCP_PROJECT_ID}.{BQ_DATASET}.{TICKETS_TABLE}`
        WHERE created_at >= '{month_start}' AND created_at < '{month_end}'
    """
    rows = list(bq_client.query(q).result())
    return {r.id for r in rows}


def get_conv_checkpoint():
    try:
        rows = list(bq_client.query(f"SELECT ticket_id FROM `{GCP_PROJECT_ID}.{BQ_DATASET}.{CKPT_TABLE}`").result())
        return {str(r.ticket_id) for r in rows}
    except Exception:
        return set()


def save_checkpoint(ticket_ids):
    rows = [{"ticket_id": tid, "synced_at": datetime.now(timezone.utc).isoformat()} for tid in ticket_ids]
    upload_rows(rows, CKPT_TABLE)


def filter_api_fetch(query):
    """Fetch all results for a filter query (up to 300)."""
    url = f"{BASE_URL}/search/tickets"
    results = []
    seen = set()
    page = 1
    while page <= 10:
        resp = requests.get(url, auth=AUTH, params={"query": query, "page": page})
        if resp.status_code == 429:
            log("Rate limited - sleeping 60s...")
            time.sleep(60)
            continue
        if resp.status_code != 200:
            return results, 0
        data = resp.json()
        tickets = data.get("results", [])
        total = data.get("total", 0)
        for t in tickets:
            if t["id"] not in seen:
                seen.add(t["id"])
                results.append(t)
        if len(tickets) < 30:
            break
        if page == 10:
            return results, total  # hit limit, return with total for logging
        page += 1
        time.sleep(0.2)
    return results, 0


def get_groups():
    resp = requests.get(f"{BASE_URL}/groups", auth=AUTH, params={"per_page": 100})
    return [g["id"] for g in resp.json()] if resp.status_code == 200 else []


def get_agents():
    agents = []
    page = 1
    while True:
        resp = requests.get(f"{BASE_URL}/agents", auth=AUTH, params={"per_page": 100, "page": page})
        if resp.status_code != 200 or not resp.json():
            break
        data = resp.json()
        agents.extend([a["id"] for a in data])
        if len(data) < 100:
            break
        page += 1
    return agents


def fetch_all_for_day(date_str, next_date_str, group_ids, agent_ids):
    """Fetch ALL tickets for a single day using 6-dimension splitting."""
    all_tickets = {}

    for status in STATUSES:
        for priority in PRIORITIES:
            base_q = f"\"created_at:>'{date_str}' AND created_at:<'{next_date_str}' AND status:{status} AND priority:{priority}\""
            tickets, total = filter_api_fetch(base_q)

            if total == 0:
                # Got all results
                for t in tickets:
                    all_tickets[t["id"]] = t
                continue

            # Hit limit - split by type
            for typ in TYPES:
                type_q = f"\"created_at:>'{date_str}' AND created_at:<'{next_date_str}' AND status:{status} AND priority:{priority} AND type:'{typ}'\""
                type_tickets, type_total = filter_api_fetch(type_q)

                if type_total == 0:
                    for t in type_tickets:
                        all_tickets[t["id"]] = t
                    continue

                # Still hitting limit - split by group
                for gid in group_ids:
                    grp_q = f"\"created_at:>'{date_str}' AND created_at:<'{next_date_str}' AND status:{status} AND priority:{priority} AND type:'{typ}' AND group_id:{gid}\""
                    grp_tickets, grp_total = filter_api_fetch(grp_q)

                    if grp_total == 0:
                        for t in grp_tickets:
                            all_tickets[t["id"]] = t
                        continue

                    # Still hitting limit - split by agent
                    for aid in agent_ids:
                        agent_q = f"\"created_at:>'{date_str}' AND created_at:<'{next_date_str}' AND status:{status} AND priority:{priority} AND type:'{typ}' AND group_id:{gid} AND agent_id:{aid}\""
                        agent_tickets, agent_total = filter_api_fetch(agent_q)
                        for t in agent_tickets:
                            all_tickets[t["id"]] = t
                        if agent_total > 0:
                            log(f"    WARNING: still hitting limit at agent level for {date_str} s={status} p={priority} t={typ} g={gid} a={aid}")
                        time.sleep(0.15)

                    time.sleep(0.15)
                time.sleep(0.15)
            time.sleep(0.15)

    return list(all_tickets.values())


def get_completed_days(month_str):
    """Return set of date strings (YYYY-MM-DD) already fully processed for this month."""
    try:
        q = f"""
            SELECT date_str FROM `{GCP_PROJECT_ID}.{BQ_DATASET}.{DAY_CKPT_TABLE}`
            WHERE month_str = '{month_str}'
        """
        rows = list(bq_client.query(q).result())
        return {r.date_str for r in rows}
    except Exception:
        return set()


def save_day_checkpoint(month_str, date_str, tickets_added):
    rows = [{
        "month_str": month_str,
        "date_str": date_str,
        "tickets_added": str(tickets_added),
        "completed_at": datetime.now(timezone.utc).isoformat(),
    }]
    upload_rows(rows, DAY_CKPT_TABLE)


def fetch_conv(tid):
    url = f"{BASE_URL}/tickets/{tid}/conversations"
    resp = requests.get(url, auth=AUTH)
    if resp.status_code == 429:
        log("Rate limited - sleeping 60s...")
        time.sleep(60)
        resp = requests.get(url, auth=AUTH)
    if resp.status_code == 200:
        return resp.json()
    return []


def main():
    log("=== Freshdesk Gap Fill (6-dimension) ===")

    log("Loading groups and agents...")
    group_ids = get_groups()
    agent_ids = get_agents()
    log(f"Groups: {len(group_ids)}, Agents: {len(agent_ids)}")

    conv_done = get_conv_checkpoint()
    log(f"Conv checkpoint: {len(conv_done)} tickets already done")

    for (year, month, month_start, month_end) in MONTHS_TO_FILL:
        month_str = f"{year}-{month:02d}"
        log(f"\n=== Gap filling {month_str} ===")

        existing_ids = get_existing_ids_for_month(month_start, month_end)
        log(f"  Already in BQ: {len(existing_ids)} tickets")

        completed_days = get_completed_days(month_str)
        log(f"  Completed days in checkpoint: {len(completed_days)}")

        # Iterate day by day
        day = datetime(year, month, 1)
        month_end_dt = datetime(year, month, 1) + relativedelta(months=1)
        month_new_tickets = []
        month_new_ids = []

        while day < month_end_dt:
            next_day = day + timedelta(days=1)
            ds = day.strftime("%Y-%m-%d")
            nds = next_day.strftime("%Y-%m-%d")

            if ds in completed_days:
                log(f"  {ds}: already completed, skipping")
                day = next_day
                continue

            tickets = fetch_all_for_day(ds, nds, group_ids, agent_ids)
            new = [t for t in tickets if str(t["id"]) not in existing_ids]

            if new:
                month_new_tickets.extend(new)
                month_new_ids.extend([str(t["id"]) for t in new])
                log(f"  {ds}: {len(tickets)} total, {len(new)} new | Month total new: {len(month_new_tickets)}")

                # Upload in batches
                if len(month_new_tickets) >= BATCH_SIZE:
                    upload_rows(month_new_tickets, TICKETS_TABLE)
                    log(f"  Uploaded {len(month_new_tickets)} tickets to BQ")
                    existing_ids.update([str(t["id"]) for t in month_new_tickets])
                    month_new_tickets = []
            else:
                if tickets:
                    log(f"  {ds}: {len(tickets)} tickets, all already in BQ")

            save_day_checkpoint(month_str, ds, len(new))
            completed_days.add(ds)
            day = next_day
            time.sleep(0.5)

        # Upload remaining
        if month_new_tickets:
            upload_rows(month_new_tickets, TICKETS_TABLE)
            log(f"  Uploaded {len(month_new_tickets)} remaining tickets")

        log(f"  {month_str}: added {len(month_new_ids)} new tickets total")

        # Fetch conversations for ALL tickets in BQ for this month not yet done
        all_month_ids = get_existing_ids_for_month(month_start, month_end)
        to_conv = [tid for tid in all_month_ids if tid not in conv_done]
        log(f"  {month_str}: {len(all_month_ids)} total tickets in BQ, {len(to_conv)} need conversations")
        if to_conv:
            log(f"  Fetching conversations for {len(to_conv)} new tickets...")
            conv_batch, ckpt_batch = [], []
            conv_total = 0
            for i, tid in enumerate(to_conv):
                convs = fetch_conv(tid)
                if convs and isinstance(convs, list):
                    for c in convs:
                        c["ticket_id"] = tid
                    conv_batch.extend(convs)
                ckpt_batch.append(tid)
                time.sleep(0.4)

                if (i + 1) % 100 == 0:
                    pct = round((i + 1) / len(to_conv) * 100, 1)
                    log(f"  Conv: {i+1}/{len(to_conv)} ({pct}%) | Total conv: {conv_total + len(conv_batch)}")

                if len(ckpt_batch) >= BATCH_SIZE:
                    upload_rows(conv_batch, CONV_TABLE)
                    save_checkpoint(ckpt_batch)
                    conv_done.update(ckpt_batch)
                    conv_total += len(conv_batch)
                    conv_batch, ckpt_batch = [], []

            if ckpt_batch:
                upload_rows(conv_batch, CONV_TABLE)
                save_checkpoint(ckpt_batch)
                conv_done.update(ckpt_batch)
                conv_total += len(conv_batch)

            log(f"  {month_str} conversations done: {conv_total}")

        log(f"=== {month_str} complete ===")

    log("\n=== Gap Fill Complete ===")


if __name__ == "__main__":
    main()
