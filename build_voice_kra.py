"""
Voice KRA Report — Nov 1-20 2026
Tables:
  - frido_ozonetel_agent_state_summary  -> Schedule Adherence
  - frido_ozonetel_cdr_detailed         -> AHT
  - Frido_CS_Audit_Data                 -> QA Score

Weights: QA 35%, Schedule 30%, AHT 35%
Targets: QA >= 85%, Schedule >= 95%, AHT <= 300s (300/actual * 100)
Rating:  >=110=5, 100-109=4, 90-99=3, 70-89=2, <70=1
"""
from dotenv import load_dotenv; load_dotenv()
import os, pandas as pd
os.environ['GOOGLE_APPLICATION_CREDENTIALS'] = os.getenv('GCP_CREDENTIALS_PATH','')
from google.cloud import bigquery
bq = bigquery.Client(project='frido-429506')

START_DATE = '2026-11-01'
END_DATE   = '2026-11-20'
SKIP       = {'test','test agent','dummy','myfrido service account'}

W_QA  = 0.35
W_SCH = 0.30
W_AHT = 0.35

QA_TARGET  = 95
SCH_TARGET = 95
AHT_TARGET = 300  # seconds, lower is better

# ── 1. Schedule Adherence from agent_state_summary ───────────────────────────
print("Fetching schedule (Ozonetel)...")
# Use SPLIT to parse HH:MM:SS manually — avoids CAST AS TIME failing on values >= 24:00:00
sched_rows = list(bq.query(f"""
SELECT
  agent_name,
  call_date,
  SUM(CAST(SPLIT(total_busy_time,    ':')[OFFSET(0)] AS INT64)*3600
    + CAST(SPLIT(total_busy_time,    ':')[OFFSET(1)] AS INT64)*60
    + CAST(SPLIT(total_busy_time,    ':')[OFFSET(2)] AS INT64)) AS busy_sec,
  SUM(CAST(SPLIT(total_idle_time,    ':')[OFFSET(0)] AS INT64)*3600
    + CAST(SPLIT(total_idle_time,    ':')[OFFSET(1)] AS INT64)*60
    + CAST(SPLIT(total_idle_time,    ':')[OFFSET(2)] AS INT64)) AS idle_sec,
  SUM(CAST(SPLIT(total_wrapup_time,  ':')[OFFSET(0)] AS INT64)*3600
    + CAST(SPLIT(total_wrapup_time,  ':')[OFFSET(1)] AS INT64)*60
    + CAST(SPLIT(total_wrapup_time,  ':')[OFFSET(2)] AS INT64)) AS wrapup_sec,
  SUM(CAST(SPLIT(total_login_duration,':')[OFFSET(0)] AS INT64)*3600
    + CAST(SPLIT(total_login_duration,':')[OFFSET(1)] AS INT64)*60
    + CAST(SPLIT(total_login_duration,':')[OFFSET(2)] AS INT64)) AS login_sec
FROM `frido-429506.frido_big_query.frido_ozonetel_agent_state_summary`
WHERE call_date BETWEEN '{START_DATE}' AND '{END_DATE}'
  AND agent_name IS NOT NULL AND agent_name != ''
GROUP BY agent_name, call_date
""").result())
print(f"  {len(sched_rows)} agent-day rows")

# Aggregate per agent across all days
sched = {}
for r in sched_rows:
    nm = r.agent_name.strip()
    key = nm.lower()
    if key not in sched:
        sched[key] = {
            'name': nm, 'days': 0,
            'busy': 0, 'idle': 0, 'wrapup': 0, 'login': 0
        }
    sched[key]['days']   += 1
    sched[key]['busy']   += float(r.busy_sec   or 0)
    sched[key]['idle']   += float(r.idle_sec   or 0)
    sched[key]['wrapup'] += float(r.wrapup_sec or 0)
    sched[key]['login']  += float(r.login_sec  or 0)

print(f"  {len(sched)} agents with schedule data")

# ── 2. AHT from cdr_detailed ─────────────────────────────────────────────────
print("Fetching AHT (Ozonetel CDR)...")
aht_rows = list(bq.query(f"""
SELECT
  agent_name,
  COUNT(*)                        AS total_calls,
  COUNTIF(status = 'Answered')    AS answered_calls,
  ROUND(AVG(
    CASE WHEN status = 'Answered' AND handling_time IS NOT NULL AND handling_time != '' THEN
      CAST(SPLIT(handling_time,':')[OFFSET(0)] AS INT64)*3600
    + CAST(SPLIT(handling_time,':')[OFFSET(1)] AS INT64)*60
    + CAST(SPLIT(handling_time,':')[OFFSET(2)] AS INT64)
    END
  ), 0)                           AS avg_aht_sec
FROM `frido-429506.frido_big_query.frido_ozonetel_cdr_detailed`
WHERE call_date BETWEEN '{START_DATE}' AND '{END_DATE}'
  AND agent_name IS NOT NULL AND agent_name != ''
GROUP BY agent_name
""").result())
print(f"  {len(aht_rows)} agents with AHT data")

aht = {}
for r in aht_rows:
    nm  = r.agent_name.strip()
    key = nm.lower()
    aht[key] = {
        'name':          nm,
        'total_calls':   int(r.total_calls   or 0),
        'answered_calls':int(r.answered_calls or 0),
        'avg_aht_sec':   int(r.avg_aht_sec   or 0),
    }

# ── 3. QA from Frido_CS_Audit_Data ───────────────────────────────────────────
print("Fetching QA...")
qa_rows = list(bq.query("""
SELECT Associate_Name, Final_Score
FROM `frido-429506.Frido_BigQuery.Frido_CS_Audit_Data`
WHERE Associate_Name IS NOT NULL AND Final_Score IS NOT NULL
""").result())

qa = {}
for r in qa_rows:
    nm  = str(r.Associate_Name).strip()
    key = nm.lower()
    if not nm or nm == 'nan': continue
    try:
        sc = float(str(r.Final_Score).replace('%','').strip())
    except:
        continue
    if key not in qa:
        qa[key] = {'name': nm, 'scores': []}
    qa[key]['scores'].append(sc)
print(f"  {len(qa)} agents with QA data")

# ── 4. Build rows ─────────────────────────────────────────────────────────────
all_keys = set(sched) | set(aht)
out_rows = []

for key in sorted(all_keys):
    sd = sched.get(key, {})
    ad = aht.get(key, {})
    qd = qa.get(key, {})

    name = (sd.get('name') or ad.get('name') or qd.get('name') or key).strip()
    if name.lower() in SKIP:
        continue

    # ── QA ──────────────────────────────────────────────────────────────────
    scores  = qd.get('scores', [])
    audits  = len(scores)
    qa_avg  = round(sum(scores)/audits, 2) if audits else None
    qa_kra  = round(qa_avg / QA_TARGET * 100, 2) if qa_avg is not None else None
    qa_cont = round(qa_kra * W_QA, 2) if qa_kra is not None else None

    # ── Schedule Adherence ───────────────────────────────────────────────────
    days      = sd.get('days', 0)
    busy_s    = sd.get('busy',   0)
    idle_s    = sd.get('idle',   0)
    wrapup_s  = sd.get('wrapup', 0)
    login_s   = sd.get('login',  0)
    sched_sec = days * 28800  # 8h per day in seconds
    prod_sec  = busy_s + idle_s + wrapup_s
    sch_adh   = round(prod_sec / sched_sec * 100, 2) if sched_sec > 0 else None
    sch_kra   = round(sch_adh / SCH_TARGET * 100, 2) if sch_adh is not None else None
    sch_cont  = round(sch_kra * W_SCH, 2) if sch_kra is not None else None

    def hms(s):
        s = int(s)
        return f'{s//3600:02d}:{(s%3600)//60:02d}:{s%60:02d}'

    # ── AHT ─────────────────────────────────────────────────────────────────
    total_calls    = ad.get('total_calls', 0)
    answered_calls = ad.get('answered_calls', 0)
    avg_aht        = ad.get('avg_aht_sec', 0)
    # Lower AHT is better: score = target / actual * 100 (uncapped)
    aht_kra  = round(AHT_TARGET / avg_aht * 100, 2) if avg_aht > 0 else None
    aht_cont = round(aht_kra * W_AHT, 2) if aht_kra is not None else None

    # ── Final KRA ────────────────────────────────────────────────────────────
    comps = [(qa_kra, W_QA), (sch_kra, W_SCH), (aht_kra, W_AHT)]
    have  = [(s, wt) for s, wt in comps if s is not None]
    tw    = sum(wt for _, wt in have)
    kra   = round(sum(s * (wt/tw) for s, wt in have), 2) if have else None
    rat   = (5 if kra >= 110 else 4 if kra >= 100 else 3 if kra >= 90 else 2 if kra >= 70 else 1) if kra is not None else None

    out_rows.append({
        'Agent Name'                : name,
        'Channel'                   : 'Voice',
        'Working Days (Ozonetel)'   : days,
        # ── QA ──────────────────────────────────────
        'QA — No. of Audits'        : audits,
        'QA — Avg Score (%)'        : qa_avg,
        'QA — Target (%)'           : QA_TARGET,
        'QA — Formula'              : f"{qa_avg} / {QA_TARGET} x 100 = {qa_kra}" if qa_avg else '—',
        'QA — KRA Score'            : qa_kra,
        'QA — Weight (%)'           : int(W_QA * 100),
        'QA — Contribution'         : qa_cont,
        # ── Schedule ────────────────────────────────
        'SCH — Working Days'        : days,
        'SCH — Login Duration'      : hms(login_s) if login_s else '—',
        'SCH — Busy (sec)'          : int(busy_s),
        'SCH — Idle (sec)'          : int(idle_s),
        'SCH — Wrapup (sec)'        : int(wrapup_s),
        'SCH — Productive (sec)'    : int(prod_sec),
        'SCH — Scheduled (sec)'     : int(sched_sec),
        'SCH — Adherence (%)'       : sch_adh,
        'SCH — Formula'             : f"({int(busy_s)}+{int(idle_s)}+{int(wrapup_s)}) / {int(sched_sec)} x 100 = {sch_adh}%" if sched_sec else '—',
        'SCH — KRA Score'           : sch_kra,
        'SCH — Weight (%)'          : int(W_SCH * 100),
        'SCH — Contribution'        : sch_cont,
        # ── AHT ─────────────────────────────────────
        'AHT — Total Calls'         : total_calls,
        'AHT — Answered Calls'      : answered_calls,
        'AHT — Avg (sec)'           : avg_aht,
        'AHT — Avg (mm:ss)'         : hms(avg_aht) if avg_aht else '—',
        'AHT — Target (sec)'        : AHT_TARGET,
        'AHT — Formula'             : f"{AHT_TARGET} / {avg_aht} x 100 = {aht_kra}" if avg_aht else '—',
        'AHT — KRA Score'           : aht_kra,
        'AHT — Weight (%)'          : int(W_AHT * 100),
        'AHT — Contribution'        : aht_cont,
        # ── Final ───────────────────────────────────
        'KRA — Final Formula'       : f"QA({qa_cont}) + SCH({sch_cont}) + AHT({aht_cont})" if kra else '—',
        'KRA — Score'               : kra,
        'KRA — Rating'              : rat,
    })

df = pd.DataFrame(out_rows)
df = df.sort_values('KRA — Score', ascending=False, na_position='last')

# ── Write Excel ───────────────────────────────────────────────────────────────
out_path = r'C:\Users\PranjalTripati\OneDrive - Arcatron Mobility Pvt Ltd\Desktop\frido\MIS\KRA_Voice_Nov_1_20_2026.xlsx'

with pd.ExcelWriter(out_path, engine='xlsxwriter') as writer:
    df.to_excel(writer, sheet_name='Voice KRA', index=False)
    wb = writer.book
    ws = writer.sheets['Voice KRA']

    hdr_base = {'bold':True,'border':1,'align':'center','valign':'vcenter','text_wrap':True,'font_color':'white'}
    hdr_qa   = wb.add_format({**hdr_base, 'bg_color':'#1E6B3C'})
    hdr_sch  = wb.add_format({**hdr_base, 'bg_color':'#4B1E6B'})
    hdr_aht  = wb.add_format({**hdr_base, 'bg_color':'#1F4E79'})
    hdr_kra  = wb.add_format({**hdr_base, 'bg_color':'#7B0000'})
    hdr_gen  = wb.add_format({**hdr_base, 'bg_color':'#1F3864'})

    cell_qa  = wb.add_format({'bg_color':'#E2EFDA','border':1,'align':'center'})
    cell_sch = wb.add_format({'bg_color':'#EAD1DC','border':1,'align':'center'})
    cell_aht = wb.add_format({'bg_color':'#DDEBF7','border':1,'align':'center'})
    cell_kra = wb.add_format({'bg_color':'#FFD966','bold':True,'border':1,'align':'center'})
    cell_gen = wb.add_format({'border':1,'align':'center'})

    ws.set_row(0, 50)
    cols = df.columns.tolist()
    for i, c in enumerate(cols):
        if c.startswith('QA'):    hf, cf = hdr_qa,  cell_qa
        elif c.startswith('SCH'): hf, cf = hdr_sch, cell_sch
        elif c.startswith('AHT'): hf, cf = hdr_aht, cell_aht
        elif c.startswith('KRA'): hf, cf = hdr_kra, cell_kra
        else:                      hf, cf = hdr_gen, cell_gen

        ws.write(0, i, c, hf)
        for row_idx in range(1, len(df)+1):
            val = df.iloc[row_idx-1][c]
            ws.write(row_idx, i, None if (isinstance(val, float) and pd.isna(val)) else val, cf)

        ws.set_column(i, i, 20)

    ws.set_column(0, 0, 28)
    ws.set_column(7, 7, 35)   # QA Formula
    ws.set_column(18,18, 40)  # SCH Formula
    ws.set_column(26,26, 35)  # AHT Formula
    ws.set_column(29,29, 50)  # KRA Formula
    ws.freeze_panes(1, 1)

print(f"\nSaved: {out_path}")
print(f"Total agents: {len(df)}")
print()
print(f"{'Agent':<28} | {'QA%':>6} x35% = {'QAc':>6} | {'SCH%':>7} x30% = {'SCHc':>6} | {'AHT(s)':>7} x35% = {'AHTc':>6} | KRA    R")
print("-" * 115)
for _, r in df.iterrows():
    if pd.isna(r['KRA — Score']): continue
    print(
        f"{str(r['Agent Name']):<28} | "
        f"{str(r['QA — Avg Score (%)'] or '—')+'%':>6} x35% = {str(r['QA — Contribution'] or '—'):>6} | "
        f"{str(r['SCH — Adherence (%)'] or '—')+'%':>7} x30% = {str(r['SCH — Contribution'] or '—'):>6} | "
        f"{str(r['AHT — Avg (sec)'] or '—')+'s':>7} x35% = {str(r['AHT — Contribution'] or '—'):>6} | "
        f"{r['KRA — Score']:>6} {int(r['KRA — Rating']) if r['KRA — Rating'] and not pd.isna(r['KRA — Rating']) else '—'}"
    )
