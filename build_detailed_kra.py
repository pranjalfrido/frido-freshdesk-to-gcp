"""
Builds KRA_Detailed_Analysis_Nov_1_20_2026.xlsx
One row per agent, every metric broken down:
  raw numbers → adherence % → KRA score → weight → contribution to final KRA
"""
from dotenv import load_dotenv; load_dotenv()
import os, pandas as pd
os.environ['GOOGLE_APPLICATION_CREDENTIALS'] = os.getenv('GCP_CREDENTIALS_PATH','')
from google.cloud import bigquery
bq = bigquery.Client(project='frido-429506')

CHANNEL_SOURCES = {'Chat':['13'],'Email':['1','2'],'ORM':['6','17','18']}
FRT_TARGETS     = {'Chat':30,'Email':300,'ORM':300}
WEIGHTS         = {
    'Chat' :{'qa':0.35,'frt':0.10,'sch':0.25,'aht':0.30},
    'Email':{'qa':0.35,'frt':0.10,'sch':0.25,'aht':0.30},
    'ORM'  :{'qa':0.30,'frt':0.20,'sch':0.25,'aht':0.25},
}
SKIP = {'test','test agent','dummy','myfrido service account'}

# ── 1. Tickets ────────────────────────────────────────────────────────────────
print("Fetching tickets...")
rows = list(bq.query("""
    SELECT agent_email, agent_name,
           CAST(ticket_source_code AS STRING) AS src,
           frt_seconds, aht_seconds
    FROM `frido-429506.Frido_BigQuery.Frido_freshdesk_ticket_activity_metrics`
    WHERE DATE(assigned_at_ist) BETWEEN '2026-11-01' AND '2026-11-20'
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
            if r.frt_seconds is not None:
                agents[em]['frt'][ch].append(float(r.frt_seconds))
            if r.aht_seconds is not None:
                agents[em]['aht'][ch].append(float(r.aht_seconds))
            break

# ── 2. Schedule ───────────────────────────────────────────────────────────────
print("Fetching schedule...")
sched_rows = list(bq.query("""
    WITH d AS (
        SELECT LOWER(TRIM(agent_email)) AS em, MAX(agent_name) AS nm, start_date,
            SUM(CASE WHEN LOWER(status_name) LIKE '%available%' THEN CAST(duration_seconds AS FLOAT64) ELSE 0 END) AS av,
            SUM(CASE WHEN LOWER(status_name) LIKE '%meeting%'   THEN CAST(duration_seconds AS FLOAT64) ELSE 0 END) AS mt
        FROM `frido-429506.Frido_BigQuery.Frido_freshdesk_agent_activity`
        WHERE start_date BETWEEN '2026-11-01' AND '2026-11-20'
          AND agent_email IS NOT NULL AND agent_email != ''
        GROUP BY LOWER(TRIM(agent_email)), start_date
    )
    SELECT em, MAX(nm) AS nm, COUNT(DISTINCT start_date) AS days,
           SUM(LEAST(av, 28800)) AS avail,
           SUM(LEAST(mt, 28800)) AS meet
    FROM d GROUP BY em
""").result())
sched = {}
for r in sched_rows:
    sched[r.em] = {
        'name':  r.nm,
        'days':  int(r.days),
        'avail': float(r.avail or 0),
        'meet':  float(r.meet  or 0),
    }
print(f"  {len(sched)} agents with schedule data")

# ── 3. QA ─────────────────────────────────────────────────────────────────────
print("Fetching QA...")
qa_rows = list(bq.query("""
    SELECT Associate_Mail_Id, Associate_Name, Final_Score
    FROM `frido-429506.Frido_BigQuery.Frido_CS_Audit_Data`
    WHERE Associate_Mail_Id IS NOT NULL AND Final_Score IS NOT NULL
""").result())
qa = {}
for r in qa_rows:
    em = str(r.Associate_Mail_Id).strip().lower()
    if not em or em == 'nan': continue
    try:
        sc = float(str(r.Final_Score).replace('%','').strip())
    except:
        continue
    if em not in qa:
        qa[em] = {'name': str(r.Associate_Name), 'scores': []}
    qa[em]['scores'].append(sc)
print(f"  {len(qa)} agents with QA data")

# ── 4. Build rows ─────────────────────────────────────────────────────────────
all_em = set(agents) | set(sched) | set(qa)
out_rows = []

for em in sorted(all_em):
    ag = agents.get(em, {})
    sc = sched.get(em, {})
    qd = qa.get(em, {})

    name = (ag.get('name') or sc.get('name') or qd.get('name') or em).strip()
    if name.lower() in SKIP:
        continue

    total = ag.get('total', 0)
    dom   = max(ag['counts'], key=ag['counts'].get) if ag else 'Email'
    w     = WEIGHTS[dom]

    # QA
    scores   = qd.get('scores', [])
    audits   = len(scores)
    qa_avg   = round(sum(scores)/audits, 2) if audits else None
    qa_kra   = round(qa_avg / 95 * 100, 2)  if qa_avg is not None else None
    qa_wt    = int(w['qa'] * 100)
    qa_cont  = round(qa_kra * w['qa'], 2)    if qa_kra is not None else None

    # FRT
    frt_replied = sum(len(v) for v in ag.get('frt', {}).values())
    frt_met     = sum(1 for ch, frts in ag.get('frt', {}).items()
                      for f in frts if f <= FRT_TARGETS[ch])
    frt_adh  = round(frt_met / frt_replied * 100, 2) if frt_replied > 0 else None
    frt_kra  = round(frt_adh / 95 * 100, 2)          if frt_adh is not None else None
    frt_wt   = int(w['frt'] * 100)
    frt_cont = round(frt_kra * w['frt'], 2)           if frt_kra is not None else None

    # AHT
    aht_all  = [x for v in ag.get('aht', {}).values() for x in v]
    aht_met  = sum(1 for x in aht_all if x <= 300)
    aht_adh  = round(aht_met / total * 100, 2) if total > 0 else None
    aht_kra  = round(aht_adh / 95 * 100, 2)   if aht_adh is not None else None
    aht_wt   = int(w['aht'] * 100)
    aht_cont = round(aht_kra * w['aht'], 2)    if aht_kra is not None else None

    # Schedule
    days     = sc.get('days', 0)
    avail_h  = round(sc.get('avail', 0) / 3600, 2)
    meet_h   = round(sc.get('meet',  0) / 3600, 2)
    prod_h   = round(avail_h + meet_h, 2)
    sched_h  = round(days * 8, 2)
    sch_adh  = round(prod_h / sched_h * 100, 2) if sched_h > 0 else None
    sch_kra  = round(sch_adh / 95 * 100, 2)     if sch_adh is not None else None
    sch_wt   = int(w['sch'] * 100)
    sch_cont = round(sch_kra * w['sch'], 2)      if sch_kra is not None else None

    # Final KRA — re-normalise if any component missing
    comps = [(qa_kra, w['qa']), (frt_kra, w['frt']), (sch_kra, w['sch']), (aht_kra, w['aht'])]
    have  = [(s, wt) for s, wt in comps if s is not None]
    tw    = sum(wt for _, wt in have)
    kra   = round(sum(s * (wt/tw) for s, wt in have), 2) if have else None
    rat   = (5 if kra >= 110 else 4 if kra >= 100 else 3 if kra >= 90 else 2 if kra >= 70 else 1) if kra else None

    out_rows.append({
        'Agent Name'              : name,
        'Agent Email'             : em,
        'Dominant Channel'        : dom,
        'Total Tickets'           : total,
        'Chat Tickets'            : ag['counts'].get('Chat',  0) if ag else 0,
        'Email Tickets'           : ag['counts'].get('Email', 0) if ag else 0,
        'ORM Tickets'             : ag['counts'].get('ORM',   0) if ag else 0,
        # ── QA ──────────────────────────────────────────
        'QA — No. of Audits'      : audits,
        'QA — Avg Score (%)'      : qa_avg,
        'QA — Formula'            : f"{qa_avg} ÷ 95 × 100 = {qa_kra}" if qa_avg else '—',
        'QA — KRA Score'          : qa_kra,
        'QA — Weight (%)'         : qa_wt,
        'QA — Contribution'       : qa_cont,
        # ── FRT ─────────────────────────────────────────
        'FRT — Target (sec)'      : FRT_TARGETS[dom],
        'FRT — Replied Tickets'   : frt_replied,
        'FRT — Met Target'        : frt_met,
        'FRT — Missed Target'     : frt_replied - frt_met if frt_replied else 0,
        'FRT — Adherence (%)'     : frt_adh,
        'FRT — Formula'           : f"{frt_met} ÷ {frt_replied} × 100 = {frt_adh}%" if frt_replied else '—',
        'FRT — KRA Score'         : frt_kra,
        'FRT — Weight (%)'        : frt_wt,
        'FRT — Contribution'      : frt_cont,
        # ── AHT ─────────────────────────────────────────
        'AHT — Target (sec)'      : 300,
        'AHT — Total Tickets'     : total,
        'AHT — Met Target'        : aht_met,
        'AHT — Missed Target'     : total - aht_met if total else 0,
        'AHT — Adherence (%)'     : aht_adh,
        'AHT — Formula'           : f"{aht_met} ÷ {total} × 100 = {aht_adh}%" if total else '—',
        'AHT — KRA Score'         : aht_kra,
        'AHT — Weight (%)'        : aht_wt,
        'AHT — Contribution'      : aht_cont,
        # ── Schedule ────────────────────────────────────
        'SCH — Working Days'      : days,
        'SCH — Available Hours'   : avail_h,
        'SCH — Meeting Hours'     : meet_h,
        'SCH — Productive Hours'  : prod_h,
        'SCH — Scheduled Hours'   : sched_h,
        'SCH — Adherence (%)'     : sch_adh,
        'SCH — Formula'           : f"{prod_h}h ÷ {sched_h}h × 100 = {sch_adh}%" if sched_h else '—',
        'SCH — KRA Score'         : sch_kra,
        'SCH — Weight (%)'        : sch_wt,
        'SCH — Contribution'      : sch_cont,
        # ── Final ────────────────────────────────────────
        'KRA — Final Formula'     : f"QA({qa_cont}) + FRT({frt_cont}) + SCH({sch_cont}) + AHT({aht_cont})" if kra else '—',
        'KRA — Score'             : kra,
        'KRA — Rating'            : rat,
    })

df = pd.DataFrame(out_rows)

# Merge duplicates by name
df['_key'] = df['Agent Name'].str.lower().str.strip().str.replace(r'\s+', ' ', regex=True)

def merge_group(g):
    def bs(c):
        vals = [v for v in g[c] if v and str(v).strip() not in ('', 'nan', 'None', '—')]
        return vals[0] if vals else None
    def bn(c):
        v = g[c].dropna()
        return v.iloc[0] if len(v) > 0 else None
    def si(c):
        return int(g[c].fillna(0).sum())

    br = g.loc[g['Total Tickets'].fillna(0).idxmax()]

    return pd.Series({
        'Agent Name'          : br['Agent Name'],
        'Agent Email'         : bs('Agent Email'),
        'Dominant Channel'    : br['Dominant Channel'],
        'Total Tickets'       : si('Total Tickets'),
        'Chat Tickets'        : si('Chat Tickets'),
        'Email Tickets'       : si('Email Tickets'),
        'ORM Tickets'         : si('ORM Tickets'),
        'QA — No. of Audits'  : si('QA — No. of Audits'),
        'QA — Avg Score (%)'  : bn('QA — Avg Score (%)'),
        'QA — Formula'        : bs('QA — Formula'),
        'QA — KRA Score'      : bn('QA — KRA Score'),
        'QA — Weight (%)'     : bn('QA — Weight (%)'),
        'QA — Contribution'   : bn('QA — Contribution'),
        'FRT — Target (sec)'  : bn('FRT — Target (sec)'),
        'FRT — Replied Tickets': si('FRT — Replied Tickets'),
        'FRT — Met Target'    : si('FRT — Met Target'),
        'FRT — Missed Target' : si('FRT — Missed Target'),
        'FRT — Adherence (%)'  : bn('FRT — Adherence (%)'),
        'FRT — Formula'        : bs('FRT — Formula'),
        'FRT — KRA Score'      : bn('FRT — KRA Score'),
        'FRT — Weight (%)'     : bn('FRT — Weight (%)'),
        'FRT — Contribution'   : bn('FRT — Contribution'),
        'AHT — Target (sec)'   : bn('AHT — Target (sec)'),
        'AHT — Total Tickets'  : si('AHT — Total Tickets'),
        'AHT — Met Target'     : si('AHT — Met Target'),
        'AHT — Missed Target'  : si('AHT — Missed Target'),
        'AHT — Adherence (%)'  : bn('AHT — Adherence (%)'),
        'AHT — Formula'        : bs('AHT — Formula'),
        'AHT — KRA Score'      : bn('AHT — KRA Score'),
        'AHT — Weight (%)'     : bn('AHT — Weight (%)'),
        'AHT — Contribution'   : bn('AHT — Contribution'),
        'SCH — Working Days'   : bn('SCH — Working Days'),
        'SCH — Available Hours': bn('SCH — Available Hours'),
        'SCH — Meeting Hours'  : bn('SCH — Meeting Hours'),
        'SCH — Productive Hours': bn('SCH — Productive Hours'),
        'SCH — Scheduled Hours': bn('SCH — Scheduled Hours'),
        'SCH — Adherence (%)'  : bn('SCH — Adherence (%)'),
        'SCH — Formula'        : bs('SCH — Formula'),
        'SCH — KRA Score'      : bn('SCH — KRA Score'),
        'SCH — Weight (%)'     : bn('SCH — Weight (%)'),
        'SCH — Contribution'   : bn('SCH — Contribution'),
        'KRA — Final Formula'  : bs('KRA — Final Formula'),
        'KRA — Score'          : bn('KRA — Score'),
        'KRA — Rating'         : bn('KRA — Rating'),
    })

df = df.groupby('_key', sort=False).apply(merge_group).reset_index(drop=True)
df = df.sort_values('KRA — Score', ascending=False, na_position='last')

# ── Write Excel ───────────────────────────────────────────────────────────────
out_path = r'C:\Users\PranjalTripati\OneDrive - Arcatron Mobility Pvt Ltd\Desktop\frido\MIS\freshdesk_to_gcp\KRA_Detailed_Analysis_Nov_1_20_2026.xlsx'

with pd.ExcelWriter(out_path, engine='xlsxwriter') as writer:
    df.to_excel(writer, sheet_name='KRA Detail', index=False)
    wb = writer.book
    ws = writer.sheets['KRA Detail']

    # Formats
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
        if c.startswith('QA'):         hf, cf = hdr_qa,  cell_qa
        elif c.startswith('FRT'):      hf, cf = hdr_frt, cell_frt
        elif c.startswith('AHT'):      hf, cf = hdr_aht, cell_aht
        elif c.startswith('SCH'):      hf, cf = hdr_sch, cell_sch
        elif c.startswith('KRA'):      hf, cf = hdr_kra, cell_kra
        else:                           hf, cf = hdr_gen, cell_gen

        ws.write(0, i, c, hf)
        # Apply cell format to data rows
        for row_idx in range(1, len(df)+1):
            val = df.iloc[row_idx-1][c]
            ws.write(row_idx, i, None if pd.isna(val) else val, cf)

        ws.set_column(i, i, 20)

    ws.set_column(0, 0, 28)   # Agent Name
    ws.set_column(1, 1, 30)   # Email
    ws.set_column(9, 9, 32)   # QA Formula
    ws.set_column(16,16, 30)  # FRT Formula
    ws.set_column(23,23, 30)  # AHT Formula
    ws.set_column(30,30, 32)  # SCH Formula
    ws.set_column(37,37, 50)  # KRA Formula
    ws.freeze_panes(1, 2)

print(f"\nSaved: {out_path}")
print(f"Total agents: {len(df)}")
print()
print(f"{'Agent':<28} {'Ch':<6} | {'QA%':>6} x{'':<2} = {'QAc':>6} | {'FRT%':>6} x{'':<2} = {'FRTc':>6} | {'AHT%':>6} x{'':<2} = {'AHTc':>6} | {'SCH%':>7} x{'':<2} = {'SCHc':>6} | KRA    R")
print("-"*130)
for _, r in df.iterrows():
    if pd.isna(r['KRA — Score']): continue
    print(
        f"{r['Agent Name']:<28} {r['Dominant Channel']:<6} | "
        f"{str(r['QA — Avg Score (%)'])+'%':>6} x{str(r['QA — Weight (%)'])+'%':<4}= {str(r['QA — Contribution']):>6} | "
        f"{str(r['FRT — Adherence (%)'])+'%':>6} x{str(r['FRT — Weight (%)'])+'%':<4}= {str(r['FRT — Contribution']):>6} | "
        f"{str(r['AHT — Adherence (%)'])+'%':>6} x{str(r['AHT — Weight (%)'])+'%':<4}= {str(r['AHT — Contribution']):>6} | "
        f"{str(r['SCH — Adherence (%)'])+'%':>7} x{str(r['SCH — Weight (%)'])+'%':<4}= {str(r['SCH — Contribution']):>6} | "
        f"{r['KRA — Score']:>6} {int(r['KRA — Rating']) if r['KRA — Rating'] and not pd.isna(r['KRA — Rating']) else '—'}"
    )
