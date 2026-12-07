"""
KRA_Combined_Nov_1_20_2026.xlsx
Tabs: Voice | Chat | ORM | Email
"""
from dotenv import load_dotenv; load_dotenv()
import os, pandas as pd
os.environ['GOOGLE_APPLICATION_CREDENTIALS'] = os.getenv('GCP_CREDENTIALS_PATH','')
from google.cloud import bigquery
bq = bigquery.Client(project='frido-429506')

START_DATE = '2026-11-01'
END_DATE   = '2026-11-20'
SKIP       = {'test','test agent','dummy','myfrido service account'}

CHANNEL_SOURCES = {'Chat':['13'],'Email':['1','2'],'ORM':['6','17','18']}
FRT_TARGETS     = {'Chat':30,'Email':300,'ORM':300}
WEIGHTS         = {
    'Chat' :{'qa':0.35,'frt':0.10,'sch':0.25,'aht':0.30},
    'Email':{'qa':0.35,'frt':0.10,'sch':0.25,'aht':0.30},
    'ORM'  :{'qa':0.30,'frt':0.20,'sch':0.25,'aht':0.25},
}

def hms(s):
    s = int(s)
    return f'{s//3600:02d}:{(s%3600)//60:02d}:{s%60:02d}'

def rating(kra):
    if kra is None: return None
    return 5 if kra >= 110 else 4 if kra >= 100 else 3 if kra >= 90 else 2 if kra >= 70 else 1

# ═══════════════════════════════════════════════════════════════════════════════
# PART A — FRESHDESK (Chat / Email / ORM)
# ═══════════════════════════════════════════════════════════════════════════════

print("Fetching Freshdesk tickets...")
rows = list(bq.query(f"""
    SELECT agent_email, agent_name,
           CAST(ticket_source_code AS STRING) AS src,
           frt_seconds, aht_seconds
    FROM `frido-429506.Frido_BigQuery.Frido_freshdesk_ticket_activity_metrics`
    WHERE DATE(assigned_at_ist) BETWEEN '{START_DATE}' AND '{END_DATE}'
      AND CAST(ticket_source_code AS STRING) IN ('1','2','6','13','17','18')
      AND agent_email IS NOT NULL AND agent_email != ''
""").result())
print(f"  {len(rows)} ticket rows")

agents = {}
for r in rows:
    em = r.agent_email.strip().lower()
    if em not in agents:
        agents[em] = {
            'name': r.agent_name,
            'counts': {'Chat':0,'Email':0,'ORM':0},
            'frt':   {'Chat':[],'Email':[],'ORM':[]},
            'aht':   {'Chat':[],'Email':[],'ORM':[]},
            'total': 0,
        }
    for ch, srcs in CHANNEL_SOURCES.items():
        if r.src in srcs:
            agents[em]['counts'][ch] += 1
            agents[em]['total'] += 1
            if pd.notna(r.frt_seconds):
                agents[em]['frt'][ch].append(float(r.frt_seconds))
            if pd.notna(r.aht_seconds):
                agents[em]['aht'][ch].append(float(r.aht_seconds))
            break

print("Fetching Freshdesk schedule...")
sched_rows = list(bq.query(f"""
    WITH d AS (
        SELECT LOWER(TRIM(agent_email)) AS em, MAX(agent_name) AS nm, start_date,
            SUM(CASE WHEN LOWER(status_name) LIKE '%available%' THEN CAST(duration_seconds AS FLOAT64) ELSE 0 END) AS av
        FROM `frido-429506.Frido_BigQuery.Frido_freshdesk_agent_activity`
        WHERE start_date BETWEEN '{START_DATE}' AND '{END_DATE}'
          AND agent_email IS NOT NULL AND agent_email != ''
        GROUP BY LOWER(TRIM(agent_email)), start_date
    )
    SELECT em, MAX(nm) AS nm, COUNT(DISTINCT start_date) AS days,
           SUM(LEAST(av, 28800)) AS avail
    FROM d GROUP BY em
""").result())
sched = {}
for r in sched_rows:
    sched[r.em] = {'name': r.nm, 'days': int(r.days), 'avail': float(r.avail or 0)}
print(f"  {len(sched)} agents with schedule data")

print("Fetching Approved Non-Available hours...")
approved_rows = list(bq.query(f"""
    SELECT
      Agent_Name,
      SUM(
        CAST(SPLIT(Approved_hours, ':')[OFFSET(0)] AS INT64) * 3600 +
        CAST(SPLIT(Approved_hours, ':')[OFFSET(1)] AS INT64) * 60 +
        CAST(SPLIT(Approved_hours, ':')[OFFSET(2)] AS INT64)
      ) AS approved_sec
    FROM `frido-429506.sharepoint_to_gcp.Sharepoint_To_GCP__Customer_Support_Team__CS_Approved_Non_Available`
    WHERE PARSE_DATE('%d/%m/%Y', Date) BETWEEN DATE('{START_DATE}') AND DATE('{END_DATE}')
      AND Agent_Name IS NOT NULL AND Approved_hours IS NOT NULL
    GROUP BY Agent_Name
""").result())
approved = {}
for r in approved_rows:
    approved[r.Agent_Name.strip().lower()] = float(r.approved_sec or 0)
print(f"  {len(approved)} agents with approved non-available hours")

print("Fetching QA (all)...")
qa_rows = list(bq.query("""
    SELECT Associate_Mail_Id, Associate_Name, Final_Score
    FROM `frido-429506.Frido_BigQuery.Frido_CS_Audit_Data`
    WHERE Associate_Name IS NOT NULL AND Final_Score IS NOT NULL
""").result())
qa_by_email = {}
qa_by_name  = {}
for r in qa_rows:
    em = str(r.Associate_Mail_Id or '').strip().lower()
    nm = str(r.Associate_Name or '').strip()
    try:
        sc = float(str(r.Final_Score).replace('%','').strip())
    except:
        continue
    if em and em != 'nan':
        if em not in qa_by_email: qa_by_email[em] = {'name': nm, 'scores': []}
        qa_by_email[em]['scores'].append(sc)
    if nm and nm != 'nan':
        key = nm.lower()
        if key not in qa_by_name: qa_by_name[key] = {'name': nm, 'scores': []}
        qa_by_name[key]['scores'].append(sc)
print(f"  {len(qa_by_email)} agents with QA data (by email)")

# Build Freshdesk rows
all_em = set(agents) | set(sched) | set(qa_by_email)
fd_rows = []

for em in sorted(all_em):
    ag = agents.get(em, {})
    sc = sched.get(em, {})
    qd = qa_by_email.get(em, {})

    name = (ag.get('name') or sc.get('name') or qd.get('name') or em).strip()
    if name.lower() in SKIP: continue

    total = ag.get('total', 0)
    dom   = max(ag['counts'], key=ag['counts'].get) if ag else 'Email'
    w     = WEIGHTS[dom]

    # QA
    scores  = qd.get('scores', [])
    audits  = len(scores)
    qa_avg  = round(sum(scores)/audits, 2) if audits else None
    qa_kra  = round(qa_avg / 95 * 100, 2)  if qa_avg is not None else None
    qa_cont = round(qa_kra * w['qa'], 2)    if qa_kra is not None else None

    # FRT
    frt_replied = sum(len(v) for v in ag.get('frt', {}).values())
    frt_met     = sum(1 for ch, frts in ag.get('frt', {}).items() for f in frts if f <= FRT_TARGETS[ch])
    frt_adh  = round(frt_met / frt_replied * 100, 2) if frt_replied > 0 else None
    frt_kra  = round(frt_adh / 95 * 100, 2)          if frt_adh is not None else None
    frt_cont = round(frt_kra * w['frt'], 2)           if frt_kra is not None else None

    # AHT
    aht_all  = [x for v in ag.get('aht', {}).values() for x in v]
    aht_met  = sum(1 for x in aht_all if x <= 300)
    aht_adh  = round(aht_met / total * 100, 2) if total > 0 else None
    aht_kra  = round(aht_adh / 95 * 100, 2)   if aht_adh is not None else None
    aht_cont = round(aht_kra * w['aht'], 2)    if aht_kra is not None else None

    # Schedule
    days       = sc.get('days', 0)
    avail_s    = sc.get('avail', 0)
    appr_s     = approved.get(name.lower(), 0)
    prod_s     = avail_s + appr_s
    sched_s    = days * 28800
    avail_h    = round(avail_s / 3600, 2)
    appr_h     = round(appr_s  / 3600, 2)
    prod_h     = round(prod_s  / 3600, 2)
    sched_h    = round(sched_s / 3600, 2)
    sch_adh    = round(prod_s / sched_s * 100, 2) if sched_s > 0 else None
    sch_kra    = round(sch_adh / 95 * 100, 2)     if sch_adh is not None else None
    sch_cont   = round(sch_kra * w['sch'], 2)      if sch_kra is not None else None

    comps = [(qa_kra, w['qa']), (frt_kra, w['frt']), (sch_kra, w['sch']), (aht_kra, w['aht'])]
    have  = [(s, wt) for s, wt in comps if s is not None]
    tw    = sum(wt for _, wt in have)
    kra   = round(sum(s*(wt/tw) for s, wt in have), 2) if have else None

    fd_rows.append({
        'Agent Name'             : name,
        'Agent Email'            : em,
        'Dominant Channel'       : dom,
        'Total Tickets'          : total,
        'Chat Tickets'           : ag['counts'].get('Chat',  0) if ag else 0,
        'Email Tickets'          : ag['counts'].get('Email', 0) if ag else 0,
        'ORM Tickets'            : ag['counts'].get('ORM',   0) if ag else 0,
        'QA — No. of Audits'     : audits,
        'QA — Avg Score (%)'     : qa_avg,
        'QA — Formula'           : f"{qa_avg} / 95 x 100 = {qa_kra}" if qa_avg else '—',
        'QA — KRA Score'         : qa_kra,
        'QA — Weight (%)'        : int(w['qa']*100),
        'QA — Contribution'      : qa_cont,
        'FRT — Target (sec)'     : FRT_TARGETS[dom],
        'FRT — Replied Tickets'  : frt_replied,
        'FRT — Met Target'       : frt_met,
        'FRT — Missed Target'    : frt_replied - frt_met if frt_replied else 0,
        'FRT — Adherence (%)'    : frt_adh,
        'FRT — Formula'          : f"{frt_met} / {frt_replied} x 100 = {frt_adh}%" if frt_replied else '—',
        'FRT — KRA Score'        : frt_kra,
        'FRT — Weight (%)'       : int(w['frt']*100),
        'FRT — Contribution'     : frt_cont,
        'AHT — Total Tickets'    : total,
        'AHT — Met Target'       : aht_met,
        'AHT — Missed Target'    : total - aht_met if total else 0,
        'AHT — Adherence (%)'    : aht_adh,
        'AHT — Formula'          : f"{aht_met} / {total} x 100 = {aht_adh}%" if total else '—',
        'AHT — KRA Score'        : aht_kra,
        'AHT — Weight (%)'       : int(w['aht']*100),
        'AHT — Contribution'     : aht_cont,
        'SCH — Working Days'              : days,
        'SCH — Available Hours'           : avail_h,
        'SCH — Approved Non-Avail Hours'  : appr_h,
        'SCH — Productive Hours'          : prod_h,
        'SCH — Scheduled Hours'           : sched_h,
        'SCH — Adherence (%)'             : sch_adh,
        'SCH — Formula'                   : f"({avail_h}h + {appr_h}h) / {sched_h}h x 100 = {sch_adh}%" if sched_h else '—',
        'SCH — KRA Score'                 : sch_kra,
        'SCH — Weight (%)'                : int(w['sch']*100),
        'SCH — Contribution'              : sch_cont,
        'KRA — Final Formula'             : f"QA({qa_cont}) + FRT({frt_cont}) + SCH({sch_cont}) + AHT({aht_cont})" if kra else '—',
        'KRA — Score'            : kra,
        'KRA — Rating'           : rating(kra),
    })

df_fd = pd.DataFrame(fd_rows)

# Merge duplicates by name
df_fd['_key'] = df_fd['Agent Name'].str.lower().str.strip().str.replace(r'\s+', ' ', regex=True)
def merge_group(g):
    def bs(c): vals=[v for v in g[c] if v and str(v).strip() not in ('','nan','None','—')]; return vals[0] if vals else None
    def bn(c): v=g[c].dropna(); return v.iloc[0] if len(v)>0 else None
    def si(c): return int(g[c].fillna(0).sum())
    br = g.loc[g['Total Tickets'].fillna(0).idxmax()]
    return pd.Series({c: (si(c) if c in ['Total Tickets','Chat Tickets','Email Tickets','ORM Tickets',
                           'QA — No. of Audits','FRT — Replied Tickets','FRT — Met Target',
                           'FRT — Missed Target','AHT — Total Tickets','AHT — Met Target','AHT — Missed Target']
                          else bs(c) if c in ['Agent Email','QA — Formula','FRT — Formula','AHT — Formula',
                                              'SCH — Formula','KRA — Final Formula']
                          else br[c] if c in ['Agent Name','Dominant Channel']
                          else bn(c)) for c in g.columns if c != '_key'})

df_fd = df_fd.groupby('_key', sort=False).apply(merge_group).reset_index(drop=True)
df_fd = df_fd.sort_values('KRA — Score', ascending=False, na_position='last')

df_chat  = df_fd[df_fd['Dominant Channel'] == 'Chat'].copy()
df_email = df_fd[df_fd['Dominant Channel'] == 'Email'].copy()
df_orm   = df_fd[df_fd['Dominant Channel'] == 'ORM'].copy()

print(f"  Chat: {len(df_chat)} | Email: {len(df_email)} | ORM: {len(df_orm)}")

# ═══════════════════════════════════════════════════════════════════════════════
# PART B — VOICE (Ozonetel)
# ═══════════════════════════════════════════════════════════════════════════════

print("Fetching Ozonetel schedule...")
oz_sched = list(bq.query(f"""
SELECT
  agent_name, call_date,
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

oz_sched_agg = {}
for r in oz_sched:
    key = r.agent_name.strip().lower()
    if key not in oz_sched_agg:
        oz_sched_agg[key] = {'name': r.agent_name.strip(), 'days': 0,
                              'busy': 0, 'idle': 0, 'wrapup': 0, 'login': 0}
    oz_sched_agg[key]['days']   += 1
    oz_sched_agg[key]['busy']   += float(r.busy_sec   or 0)
    oz_sched_agg[key]['idle']   += float(r.idle_sec   or 0)
    oz_sched_agg[key]['wrapup'] += float(r.wrapup_sec or 0)
    oz_sched_agg[key]['login']  += float(r.login_sec  or 0)

print("Fetching Ozonetel AHT...")
oz_aht = list(bq.query(f"""
SELECT agent_name,
  COUNT(*) AS total_calls,
  COUNTIF(status = 'Answered') AS answered_calls,
  ROUND(AVG(
    CASE WHEN status = 'Answered' AND handling_time IS NOT NULL AND handling_time != '' THEN
      CAST(SPLIT(handling_time,':')[OFFSET(0)] AS INT64)*3600
    + CAST(SPLIT(handling_time,':')[OFFSET(1)] AS INT64)*60
    + CAST(SPLIT(handling_time,':')[OFFSET(2)] AS INT64)
    END
  ), 0) AS avg_aht_sec
FROM `frido-429506.frido_big_query.frido_ozonetel_cdr_detailed`
WHERE call_date BETWEEN '{START_DATE}' AND '{END_DATE}'
  AND agent_name IS NOT NULL AND agent_name != ''
GROUP BY agent_name
""").result())

oz_aht_map = {}
for r in oz_aht:
    key = r.agent_name.strip().lower()
    oz_aht_map[key] = {'name': r.agent_name.strip(),
                       'total_calls': int(r.total_calls or 0),
                       'answered_calls': int(r.answered_calls or 0),
                       'avg_aht_sec': int(r.avg_aht_sec or 0)}

# Build Voice rows
all_keys = set(oz_sched_agg) | set(oz_aht_map)
voice_rows = []

for key in sorted(all_keys):
    sd = oz_sched_agg.get(key, {})
    ad = oz_aht_map.get(key, {})
    qd = qa_by_name.get(key, {})

    name = (sd.get('name') or ad.get('name') or qd.get('name') or key).strip()
    if name.lower() in SKIP: continue

    # QA
    scores  = qd.get('scores', [])
    audits  = len(scores)
    qa_avg  = round(sum(scores)/audits, 2) if audits else None
    qa_kra  = round(qa_avg / 95 * 100, 2)  if qa_avg is not None else None
    qa_cont = round(qa_kra * 0.35, 2)       if qa_kra is not None else None

    # Schedule
    days      = sd.get('days', 0)
    busy_s    = sd.get('busy',   0)
    idle_s    = sd.get('idle',   0)
    wrapup_s  = sd.get('wrapup', 0)
    login_s   = sd.get('login',  0)
    sched_sec = days * 28800
    prod_sec  = busy_s + idle_s + wrapup_s
    sch_adh   = round(prod_sec / sched_sec * 100, 2) if sched_sec > 0 else None
    sch_kra   = round(sch_adh / 95 * 100, 2)         if sch_adh is not None else None
    sch_cont  = round(sch_kra * 0.30, 2)              if sch_kra is not None else None

    # AHT
    total_calls    = ad.get('total_calls', 0)
    answered_calls = ad.get('answered_calls', 0)
    avg_aht        = ad.get('avg_aht_sec', 0)
    aht_kra  = round(300 / avg_aht * 100, 2) if avg_aht > 0 else None
    aht_cont = round(aht_kra * 0.35, 2)       if aht_kra is not None else None

    comps = [(qa_kra, 0.35), (sch_kra, 0.30), (aht_kra, 0.35)]
    have  = [(s, wt) for s, wt in comps if s is not None]
    tw    = sum(wt for _, wt in have)
    kra   = round(sum(s*(wt/tw) for s, wt in have), 2) if have else None

    voice_rows.append({
        'Agent Name'              : name,
        'Channel'                 : 'Voice',
        'Working Days'            : days,
        'QA — No. of Audits'      : audits,
        'QA — Avg Score (%)'      : qa_avg,
        'QA — Formula'            : f"{qa_avg} / 95 x 100 = {qa_kra}" if qa_avg else '—',
        'QA — KRA Score'          : qa_kra,
        'QA — Weight (%)'         : 35,
        'QA — Contribution'       : qa_cont,
        'SCH — Working Days'      : days,
        'SCH — Login Duration'    : hms(login_s) if login_s else '—',
        'SCH — Busy (sec)'        : int(busy_s),
        'SCH — Idle (sec)'        : int(idle_s),
        'SCH — Wrapup (sec)'      : int(wrapup_s),
        'SCH — Productive (sec)'  : int(prod_sec),
        'SCH — Scheduled (sec)'   : int(sched_sec),
        'SCH — Adherence (%)'     : sch_adh,
        'SCH — Formula'           : f"({int(busy_s)}+{int(idle_s)}+{int(wrapup_s)}) / {int(sched_sec)} x 100 = {sch_adh}%" if sched_sec else '—',
        'SCH — KRA Score'         : sch_kra,
        'SCH — Weight (%)'        : 30,
        'SCH — Contribution'      : sch_cont,
        'AHT — Total Calls'       : total_calls,
        'AHT — Answered Calls'    : answered_calls,
        'AHT — Avg (sec)'         : avg_aht,
        'AHT — Avg (mm:ss)'       : hms(avg_aht) if avg_aht else '—',
        'AHT — Target (sec)'      : 300,
        'AHT — Formula'           : f"300 / {avg_aht} x 100 = {aht_kra}" if avg_aht else '—',
        'AHT — KRA Score'         : aht_kra,
        'AHT — Weight (%)'        : 35,
        'AHT — Contribution'      : aht_cont,
        'KRA — Final Formula'     : f"QA({qa_cont}) + SCH({sch_cont}) + AHT({aht_cont})" if kra else '—',
        'KRA — Score'             : kra,
        'KRA — Rating'            : rating(kra),
    })

df_voice = pd.DataFrame(voice_rows).sort_values('KRA — Score', ascending=False, na_position='last')
print(f"  Voice: {len(df_voice)} agents")

# ═══════════════════════════════════════════════════════════════════════════════
# WRITE EXCEL — 4 tabs
# ═══════════════════════════════════════════════════════════════════════════════

out_path = r'C:\Users\PranjalTripati\OneDrive - Arcatron Mobility Pvt Ltd\Desktop\frido\MIS\KRA_Combined_Nov_1_20_2026.xlsx'

def write_sheet(writer, df, sheet_name):
    df = df.drop(columns=[c for c in ['_key','Dominant Channel'] if c in df.columns], errors='ignore')
    df.to_excel(writer, sheet_name=sheet_name, index=False)
    wb = writer.book
    ws = writer.sheets[sheet_name]

    hdr_base = {'bold':True,'border':1,'align':'center','valign':'vcenter','text_wrap':True,'font_color':'white'}
    hdr_qa   = wb.add_format({**hdr_base, 'bg_color':'#1E6B3C'})
    hdr_frt  = wb.add_format({**hdr_base, 'bg_color':'#B8450A'})
    hdr_aht  = wb.add_format({**hdr_base, 'bg_color':'#1F4E79'})
    hdr_sch  = wb.add_format({**hdr_base, 'bg_color':'#4B1E6B'})
    hdr_kra  = wb.add_format({**hdr_base, 'bg_color':'#7B0000'})
    hdr_gen  = wb.add_format({**hdr_base, 'bg_color':'#1F3864'})

    cell_qa  = wb.add_format({'bg_color':'#E2EFDA','border':1,'align':'center'})
    cell_frt = wb.add_format({'bg_color':'#FCE4D6','border':1,'align':'center'})
    cell_aht = wb.add_format({'bg_color':'#DDEBF7','border':1,'align':'center'})
    cell_sch = wb.add_format({'bg_color':'#EAD1DC','border':1,'align':'center'})
    cell_kra = wb.add_format({'bg_color':'#FFD966','bold':True,'border':1,'align':'center'})
    cell_gen = wb.add_format({'border':1,'align':'center'})

    ws.set_row(0, 50)
    cols = df.columns.tolist()
    for i, c in enumerate(cols):
        if c.startswith('QA'):    hf, cf = hdr_qa,  cell_qa
        elif c.startswith('FRT'): hf, cf = hdr_frt, cell_frt
        elif c.startswith('AHT'): hf, cf = hdr_aht, cell_aht
        elif c.startswith('SCH'): hf, cf = hdr_sch, cell_sch
        elif c.startswith('KRA'): hf, cf = hdr_kra, cell_kra
        else:                      hf, cf = hdr_gen, cell_gen

        ws.write(0, i, c, hf)
        for row_idx in range(1, len(df)+1):
            val = df.iloc[row_idx-1][c]
            ws.write(row_idx, i, None if (isinstance(val, float) and pd.isna(val)) else val, cf)
        ws.set_column(i, i, 20)

    ws.set_column(0, 0, 28)
    ws.freeze_panes(1, 1)

with pd.ExcelWriter(out_path, engine='xlsxwriter') as writer:
    write_sheet(writer, df_voice,  'Voice')
    write_sheet(writer, df_chat,   'Chat')
    write_sheet(writer, df_orm,    'ORM')
    write_sheet(writer, df_email,  'Email')

print(f"\nSaved: {out_path}")
print(f"Voice: {len(df_voice)} | Chat: {len(df_chat)} | ORM: {len(df_orm)} | Email: {len(df_email)}")
