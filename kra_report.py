"""
Agent KRA Report — Nov 1–19 2026
=================================
Produces one blended KRA row per agent using:

  - Frido_freshdesk_ticket_activity_metrics  → FRT + AHT
  - Frido_freshdesk_agent_activity           → Schedule Adherence
  - Frido_CS_Audit_Data                      → QA Score (Final_Score)

Channel grouping (by ticket_source_code):
  Chat  : 13 (WhatsApp)
  Email : 1 (Email), 2 (Portal)
  ORM   : 6 (Facebook), 17 (Instagram), 18 (Twitter)
  Skip  : 3 (Phone/Voice Outbound) and all others

Weight sets (picked by the agent's dominant channel):
  Chat  : QA 35%  FRT 10%  Schedule 25%  AHT 30%  | FRT target ≤30s   AHT target ≤300s
  Email : QA 35%  FRT 10%  Schedule 25%  AHT 30%  | FRT target ≤300s  AHT target ≤300s
  ORM   : QA 30%  FRT 20%  Schedule 25%  AHT 25%  | FRT target ≤300s  AHT target ≤300s

Rating: ≥110%→5  100-110%→4  90-99%→3  70-89%→2  <70%→1
"""

import os, logging
import pandas as pd
from dotenv import load_dotenv
from google.cloud import bigquery

load_dotenv()

creds_path = os.getenv("GCP_CREDENTIALS_PATH", "")
if creds_path:
    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = creds_path

GCP_PROJECT_ID = os.getenv("GCP_PROJECT_ID", "frido-429506")
BQ_DATASET     = os.getenv("BQ_DATASET",     "Frido_BigQuery")

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

bq = bigquery.Client(project=GCP_PROJECT_ID)

START_DATE = "2026-11-01"
END_DATE   = "2026-11-20"

CHANNEL_SOURCES = {
    "Chat" : ["13"],
    "Email": ["1", "2"],
    "ORM"  : ["6", "17", "18"],
}

WEIGHTS = {
    "Chat" : {"qa": 0.35, "frt": 0.10, "schedule": 0.25, "aht": 0.30},
    "Email": {"qa": 0.35, "frt": 0.10, "schedule": 0.25, "aht": 0.30},
    "ORM"  : {"qa": 0.30, "frt": 0.20, "schedule": 0.25, "aht": 0.25},
}

FRT_TARGETS = {"Chat": 30, "Email": 300, "ORM": 300}   # seconds
AHT_TARGET  = 300                                        # seconds, same for all channels
FRT_MIN_PCT = 95.0                                       # % of tickets must meet FRT target
SCHEDULE_HOURS = 8.0


def rating(score_pct):
    if score_pct >= 110: return 5
    if score_pct >= 100: return 4
    if score_pct >= 90:  return 3
    if score_pct >= 70:  return 2
    return 1


# ── Step 1: FRT + AHT from ticket_activity_metrics ────────────────────────────

def fetch_frt_aht():
    log.info("Fetching FRT/AHT data...")
    query = f"""
        SELECT
            agent_email,
            agent_name,
            emp_id,
            CAST(ticket_source_code AS STRING) AS ticket_source_code,
            frt_seconds,
            aht_seconds
        FROM `{GCP_PROJECT_ID}.{BQ_DATASET}.Frido_freshdesk_ticket_activity_metrics`
        WHERE DATE(assigned_at_ist) BETWEEN '{START_DATE}' AND '{END_DATE}'
          AND CAST(ticket_source_code AS STRING) IN ('1','2','6','13','17','18')
          AND agent_email IS NOT NULL
          AND agent_email != ''
    """
    rows = list(bq.query(query).result())
    df = pd.DataFrame([dict(r) for r in rows])
    log.info(f"  {len(df)} assignment rows fetched")
    return df


def compute_frt_aht(df):
    records = {}

    for _, row in df.iterrows():
        email = str(row["agent_email"]).strip().lower()
        name  = str(row["agent_name"]).strip()
        emp   = str(row["emp_id"]).strip()
        src   = str(row["ticket_source_code"]).strip()

        # Identify channel
        channel = None
        for ch, srcs in CHANNEL_SOURCES.items():
            if src in srcs:
                channel = ch
                break
        if channel is None:
            continue

        if email not in records:
            records[email] = {
                "agent_email": email,
                "agent_name" : name,
                "emp_id"     : emp,
                "channel_counts": {"Chat": 0, "Email": 0, "ORM": 0},
                "frt_data"  : {"Chat": [], "Email": [], "ORM": []},
                "aht_data"  : {"Chat": [], "Email": [], "ORM": []},
            }

        records[email]["channel_counts"][channel] += 1

        frt = row["frt_seconds"]
        aht = row["aht_seconds"]

        if pd.notna(frt):
            records[email]["frt_data"][channel].append(float(frt))
        if pd.notna(aht):
            records[email]["aht_data"][channel].append(float(aht))

    results = {}
    for email, rec in records.items():
        # Dominant channel = channel with most tickets
        dominant = max(rec["channel_counts"], key=rec["channel_counts"].get)
        total_tickets = sum(rec["channel_counts"].values())

        # FRT score: % of tickets (across all channels) where frt ≤ target for that channel
        # FRT: denominator = only tickets where agent actually replied (frt_seconds not NULL)
        # Tickets where agent never replied are excluded from FRT entirely
        frt_met = 0
        frt_total = 0
        for ch, frts in rec["frt_data"].items():
            target = FRT_TARGETS[ch]
            for f in frts:
                frt_total += 1
                if f <= target:
                    frt_met += 1

        frt_adherence_pct = (frt_met / frt_total * 100) if frt_total > 0 else None
        frt_score = (frt_adherence_pct / FRT_MIN_PCT * 100) if frt_adherence_pct is not None else None

        # AHT: denominator = total tickets assigned (including open/unclosed ones)
        # Open tickets count against the agent
        aht_all = []
        for ch_ahts in rec["aht_data"].values():
            aht_all.extend(ch_ahts)

        if total_tickets > 0:
            aht_met = sum(1 for a in aht_all if a <= AHT_TARGET)
            aht_pct = aht_met / total_tickets * 100
            aht_score = (aht_pct / FRT_MIN_PCT * 100)
        else:
            aht_pct   = None
            aht_score = None

        results[email] = {
            "agent_email"      : email,
            "agent_name"       : rec["agent_name"],
            "emp_id"           : rec["emp_id"],
            "dominant_channel" : dominant,
            "total_tickets"    : total_tickets,
            "chat_tickets"     : rec["channel_counts"]["Chat"],
            "email_tickets"    : rec["channel_counts"]["Email"],
            "orm_tickets"      : rec["channel_counts"]["ORM"],
            # FRT denominator = only replied tickets (never-replied excluded)
            "frt_tickets_measured": frt_total,
            "frt_adherence_pct"   : round(frt_adherence_pct, 2) if frt_adherence_pct is not None else None,
            "frt_score"           : round(frt_score, 2) if frt_score is not None else None,
            # AHT denominator = total tickets assigned (open tickets count against agent)
            "aht_tickets_measured": total_tickets,
            "aht_adherence_pct"   : round(aht_pct, 2) if aht_pct is not None else None,
            "aht_score"           : round(aht_score, 2) if aht_score is not None else None,
        }

    log.info(f"  {len(results)} agents with FRT/AHT data")
    return results


# ── Step 2: Schedule adherence from agent_activity ─────────────────────────────

def fetch_schedule():
    log.info("Fetching schedule adherence data...")
    # Sum Available + Meeting seconds per agent per day, cap each day at 8h (28800s)
    # to handle overlapping status rows in the source data
    query = f"""
        WITH daily AS (
            SELECT
                LOWER(TRIM(agent_email)) AS agent_email,
                MAX(agent_name)          AS agent_name,
                start_date,
                SUM(CASE WHEN LOWER(status_name) LIKE '%available%' THEN CAST(duration_seconds AS FLOAT64) ELSE 0 END) AS avail_sec,
                SUM(CASE WHEN LOWER(status_name) LIKE '%meeting%'   THEN CAST(duration_seconds AS FLOAT64) ELSE 0 END) AS meet_sec
            FROM `{GCP_PROJECT_ID}.{BQ_DATASET}.Frido_freshdesk_agent_activity`
            WHERE start_date BETWEEN '{START_DATE}' AND '{END_DATE}'
              AND agent_email IS NOT NULL AND agent_email != ''
            GROUP BY LOWER(TRIM(agent_email)), start_date
        )
        SELECT
            agent_email,
            MAX(agent_name)                                                  AS agent_name,
            COUNT(DISTINCT start_date)                                       AS working_days,
            SUM(LEAST(avail_sec, {int(SCHEDULE_HOURS * 3600)}))              AS available_seconds,
            SUM(LEAST(meet_sec,  {int(SCHEDULE_HOURS * 3600)}))              AS meeting_seconds
        FROM daily
        GROUP BY agent_email
    """
    rows = list(bq.query(query).result())
    df = pd.DataFrame([dict(r) for r in rows])
    log.info(f"  {len(df)} agents with schedule data fetched")
    return df


def compute_schedule(df):
    schedule_results = {}

    for _, row in df.iterrows():
        email        = str(row["agent_email"]).strip().lower()
        name         = str(row["agent_name"]).strip()
        working_days = int(row["working_days"]) if row["working_days"] else 0
        avail_sec    = float(row["available_seconds"]) if row["available_seconds"] else 0.0
        meet_sec     = float(row["meeting_seconds"])   if row["meeting_seconds"]   else 0.0

        if working_days == 0:
            continue

        scheduled_seconds  = working_days * SCHEDULE_HOURS * 3600
        productive_seconds = avail_sec + meet_sec
        adherence_pct      = productive_seconds / scheduled_seconds * 100
        schedule_score     = adherence_pct / 95.0 * 100

        schedule_results[email] = {
            "agent_name"            : str(row["agent_name"]).strip(),
            "working_days"          : working_days,
            "available_hours"       : round(avail_sec / 3600, 2),
            "meeting_hours"         : round(meet_sec  / 3600, 2),
            "productive_hours"      : round(productive_seconds / 3600, 2),
            "scheduled_hours"       : round(scheduled_seconds / 3600, 2),
            "schedule_adherence_pct": round(adherence_pct, 2),
            "schedule_score"        : round(schedule_score, 2),
        }

    log.info(f"  {len(schedule_results)} agents with schedule adherence computed")
    return schedule_results


# ── Step 3: QA scores from CS Audit ───────────────────────────────────────────

def fetch_qa():
    log.info("Fetching QA scores from CS Audit...")
    query = f"""
        SELECT
            Associate_Mail_Id,
            Associate_Name,
            Final_Score,
            Date
        FROM `{GCP_PROJECT_ID}.{BQ_DATASET}.Frido_CS_Audit_Data`
        WHERE Date IS NOT NULL
          AND Associate_Mail_Id IS NOT NULL
          AND Final_Score IS NOT NULL
    """
    rows = list(bq.query(query).result())
    df = pd.DataFrame([dict(r) for r in rows])
    log.info(f"  {len(df)} audit rows fetched")
    return df


def compute_qa(df):
    results = {}

    for _, row in df.iterrows():
        email = str(row.get("Associate_Mail_Id", "")).strip().lower()
        name  = str(row.get("Associate_Name", "")).strip()
        score_raw = row.get("Final_Score")

        if not email or score_raw is None:
            continue

        try:
            score = float(str(score_raw).replace("%", "").strip())
        except ValueError:
            continue

        if email not in results:
            results[email] = {"agent_name": name, "scores": [], "audit_count": 0}

        results[email]["scores"].append(score)
        results[email]["audit_count"] += 1

    qa_results = {}
    for email, rec in results.items():
        avg_score = sum(rec["scores"]) / len(rec["scores"])
        # QA score is already a % (e.g. 85 means 85%). Score = actual / 95% target * 100
        qa_score = avg_score / 95.0 * 100

        qa_results[email] = {
            "qa_agent_name"  : rec["agent_name"],
            "audit_count"    : rec["audit_count"],
            "avg_qa_score"   : round(avg_score, 2),
            "qa_score"       : round(qa_score, 2),
        }

    log.info(f"  {len(qa_results)} agents with QA data")
    return qa_results


# ── Step 4: Combine and score ──────────────────────────────────────────────────

def build_kra_report(frt_aht, schedule, qa):
    all_emails = set(frt_aht.keys()) | set(schedule.keys()) | set(qa.keys())
    log.info(f"Total unique agents across all sources: {len(all_emails)}")

    rows = []
    for email in sorted(all_emails):
        fa  = frt_aht.get(email, {})
        sc  = schedule.get(email, {})
        qd  = qa.get(email, {})

        agent_name = fa.get("agent_name") or sc.get("agent_name") or qd.get("qa_agent_name") or email
        emp_id     = fa.get("emp_id", "")
        channel    = fa.get("dominant_channel", "Email")  # default Email if no ticket data
        weights    = WEIGHTS[channel]

        frt_score      = fa.get("frt_score")
        aht_score      = fa.get("aht_score")
        schedule_score = sc.get("schedule_score")
        qa_score_val   = qd.get("qa_score")

        # Weighted KRA score — only include components that have data
        components = []
        total_weight = 0.0

        if qa_score_val is not None:
            components.append(("qa", qa_score_val, weights["qa"]))
            total_weight += weights["qa"]
        if frt_score is not None:
            components.append(("frt", frt_score, weights["frt"]))
            total_weight += weights["frt"]
        if schedule_score is not None:
            components.append(("schedule", schedule_score, weights["schedule"]))
            total_weight += weights["schedule"]
        if aht_score is not None:
            components.append(("aht", aht_score, weights["aht"]))
            total_weight += weights["aht"]

        if total_weight > 0:
            # Re-normalise weights to available components
            kra_score = sum(score * (w / total_weight) for _, score, w in components)
        else:
            kra_score = None

        rows.append({
            "Agent Name"              : agent_name,
            "Agent Email"             : email,
            "Emp ID"                  : emp_id,
            "Dominant Channel"        : channel,
            "Total Tickets"           : fa.get("total_tickets", 0),
            "Chat Tickets"            : fa.get("chat_tickets", 0),
            "Email Tickets"           : fa.get("email_tickets", 0),
            "ORM Tickets"             : fa.get("orm_tickets", 0),
            # QA
            "Audit Count"             : qd.get("audit_count", 0),
            "Avg QA Score (%)"        : qd.get("avg_qa_score"),
            "QA KRA Score"            : round(qa_score_val, 2) if qa_score_val else None,
            # FRT
            "FRT Tickets Measured"    : fa.get("frt_tickets_measured", 0),
            "FRT Adherence (%)"       : fa.get("frt_adherence_pct"),
            "FRT KRA Score"           : round(frt_score, 2) if frt_score else None,
            # AHT
            "AHT Tickets Measured"    : fa.get("aht_tickets_measured", 0),
            "AHT Adherence (%)"       : fa.get("aht_adherence_pct"),
            "AHT KRA Score"           : round(aht_score, 2) if aht_score else None,
            # Schedule
            "Working Days"            : sc.get("working_days", 0),
            "Available Hours"         : sc.get("available_hours"),
            "Meeting Hours"           : sc.get("meeting_hours"),
            "Productive Hours"        : sc.get("productive_hours"),
            "Scheduled Hours"         : sc.get("scheduled_hours"),
            "Schedule Adherence (%)"  : sc.get("schedule_adherence_pct"),
            "Schedule KRA Score"      : round(schedule_score, 2) if schedule_score else None,
            # Final
            "KRA Score (%)"           : round(kra_score, 2) if kra_score else None,
            "KRA Rating"              : rating(kra_score) if kra_score else None,
        })

    df = pd.DataFrame(rows)

    # Remove test/dummy/system agents
    df = df[~df["Agent Name"].str.lower().str.strip().isin(["test", "test agent", "dummy", "myfrido service account"])]

    # Merge duplicate rows for the same agent (same name, different emails across tables)
    # Normalise name for grouping, then pick best values per column
    df["_name_key"] = df["Agent Name"].str.lower().str.strip()
    df["_name_key"] = df["_name_key"].str.replace(r"\s+", " ", regex=True)

    def merge_group(g):
        # For string cols: pick the non-null, non-empty value; prefer the row with more data
        def best_str(col):
            vals = [v for v in g[col] if v and str(v).strip() not in ("", "nan", "None")]
            return vals[0] if vals else None

        def best_num(col):
            vals = g[col].dropna()
            return vals.iloc[0] if len(vals) > 0 else None

        def sum_int(col):
            return int(g[col].fillna(0).sum())

        # Use the name from the row with the most ticket data (highest Total Tickets)
        best_row = g.loc[g["Total Tickets"].fillna(0).idxmax()]

        return pd.Series({
            "Agent Name"             : best_row["Agent Name"],
            "Agent Email"            : best_str("Agent Email"),
            "Emp ID"                 : best_str("Emp ID"),
            "Dominant Channel"       : best_row["Dominant Channel"],
            "Total Tickets"          : sum_int("Total Tickets"),
            "Chat Tickets"           : sum_int("Chat Tickets"),
            "Email Tickets"          : sum_int("Email Tickets"),
            "ORM Tickets"            : sum_int("ORM Tickets"),
            "Audit Count"            : sum_int("Audit Count"),
            "Avg QA Score (%)"       : best_num("Avg QA Score (%)"),
            "QA KRA Score"           : best_num("QA KRA Score"),
            "FRT Tickets Measured"   : sum_int("FRT Tickets Measured"),
            "FRT Adherence (%)"      : best_num("FRT Adherence (%)"),
            "FRT KRA Score"          : best_num("FRT KRA Score"),
            "AHT Tickets Measured"   : sum_int("AHT Tickets Measured"),
            "AHT Adherence (%)"      : best_num("AHT Adherence (%)"),
            "AHT KRA Score"          : best_num("AHT KRA Score"),
            "Working Days"           : best_num("Working Days"),
            "Available Hours"        : best_num("Available Hours"),
            "Meeting Hours"          : best_num("Meeting Hours"),
            "Productive Hours"       : best_num("Productive Hours"),
            "Scheduled Hours"        : best_num("Scheduled Hours"),
            "Schedule Adherence (%)" : best_num("Schedule Adherence (%)"),
            "Schedule KRA Score"     : best_num("Schedule KRA Score"),
            "KRA Score (%)"          : best_num("KRA Score (%)"),
            "KRA Rating"             : best_num("KRA Rating"),
        })

    df = df.groupby("_name_key", sort=False).apply(merge_group).reset_index(drop=True)
    df = df.sort_values("KRA Score (%)", ascending=False, na_position="last")
    return df


# ── Main ───────────────────────────────────────────────────────────────────────

def main():
    log.info("=" * 60)
    log.info(f"KRA Report — {START_DATE} to {END_DATE}")
    log.info("=" * 60)

    frt_aht_df    = fetch_frt_aht()
    frt_aht_data  = compute_frt_aht(frt_aht_df)

    schedule_df   = fetch_schedule()
    schedule_data = compute_schedule(schedule_df)

    qa_df         = fetch_qa()
    qa_data       = compute_qa(qa_df)

    report = build_kra_report(frt_aht_data, schedule_data, qa_data)

    output_path = os.path.join(os.path.dirname(__file__), "KRA_Report_Nov_1_20_2026.xlsx")
    report.to_excel(output_path, index=False)
    log.info(f"\nReport saved to: {output_path}")
    log.info(f"Total agents in report: {len(report)}")

    # Print summary to console
    print("\n" + "=" * 80)
    print(f"KRA REPORT — Nov 1–20 2026 ({len(report)} agents)")
    print("=" * 80)
    summary_cols = ["Agent Name", "Dominant Channel", "Total Tickets",
                    "Avg QA Score (%)", "FRT Adherence (%)", "AHT Adherence (%)",
                    "Schedule Adherence (%)", "KRA Score (%)", "KRA Rating"]
    print(report[summary_cols].to_string(index=False))

if __name__ == "__main__":
    main()
