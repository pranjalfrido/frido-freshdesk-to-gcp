"""
CS Audit Data (SharePoint) → BigQuery Pipeline
===============================================
Runs daily via Cloud Scheduler → Cloud Run Job.

Flow:
1. Download CS_Audit_Data.xlsx from SharePoint (Customer_Support_Team folder)
2. Full replace (WRITE_TRUNCATE) into Frido_BigQuery.Frido_CS_Audit_Data
   — team adds rows every day, so we always replace the whole sheet

Table: Frido_BigQuery.Frido_CS_Audit_Data
"""

import io, os, logging
import pandas as pd
import requests
from dotenv import load_dotenv
from google.cloud import bigquery
from google.oauth2 import service_account

load_dotenv()

creds_path = os.getenv("GCP_CREDENTIALS_PATH", "")
if creds_path:
    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = creds_path

GCP_PROJECT_ID = os.getenv("GCP_PROJECT_ID", "frido-429506")
BQ_DATASET     = os.getenv("BQ_DATASET",     "Frido_BigQuery")
BQ_TABLE       = f"{GCP_PROJECT_ID}.{BQ_DATASET}.Frido_CS_Audit_Data"

TENANT_ID     = os.environ["SP_TENANT_ID"]
CLIENT_ID     = os.environ["SP_CLIENT_ID"]
CLIENT_SECRET = os.environ["SP_CLIENT_SECRET"]

SHAREPOINT_HOST      = "myfrido.sharepoint.com"
SHAREPOINT_SITE_NAME = "Sharepoint_To_GCP"
FILE_PATH            = "Customer_Support_Team/CS_Audit_Data.xlsx"

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

bq = bigquery.Client(project=GCP_PROJECT_ID)

# ── Graph API ──────────────────────────────────────────────────────────────────

def get_token():
    resp = requests.post(
        f"https://login.microsoftonline.com/{TENANT_ID}/oauth2/v2.0/token",
        data={"grant_type":"client_credentials","client_id":CLIENT_ID,"client_secret":CLIENT_SECRET,"scope":"https://graph.microsoft.com/.default"},
        timeout=30,
    )
    resp.raise_for_status()
    return resp.json()["access_token"]

def graph_get(token, path, **kwargs):
    resp = requests.get(f"https://graph.microsoft.com/v1.0{path}", headers={"Authorization": f"Bearer {token}"}, timeout=60, **kwargs)
    resp.raise_for_status()
    return resp

# ── Download Excel from SharePoint ────────────────────────────────────────────

def download_excel(token):
    site    = graph_get(token, f"/sites/{SHAREPOINT_HOST}:/sites/{SHAREPOINT_SITE_NAME}").json()
    site_id = site["id"]
    drives  = graph_get(token, f"/sites/{site_id}/drives").json()
    drive_id = next((d["id"] for d in drives["value"] if d.get("name") == "Documents"), drives["value"][0]["id"])

    content = graph_get(token, f"/drives/{drive_id}/root:/{FILE_PATH}:/content", allow_redirects=True).content
    log.info(f"Downloaded CS_Audit_Data.xlsx ({len(content):,} bytes)")
    return content

# ── Parse Excel ────────────────────────────────────────────────────────────────

def clean_col(c):
    import re
    c = str(c).strip().replace("\xa0", " ").replace("\n", " ")
    c = re.sub(r"\s+", " ", c)
    c = c.replace(" ", "_").replace("/", "_").replace("&", "and")
    c = c.replace("(", "").replace(")", "").replace("-", "_")
    c = c.replace(",", "").replace(".", "").replace("'", "")
    c = re.sub(r"_+", "_", c).strip("_")
    return c

def parse_excel(content):
    df = pd.read_excel(io.BytesIO(content), dtype=str)

    # Clean column names
    cleaned = [clean_col(c) for c in df.columns]

    # Deduplicate column names by appending _2, _3 etc
    seen = {}
    deduped = []
    for col in cleaned:
        if col in seen:
            seen[col] += 1
            deduped.append(f"{col}_{seen[col]}")
        else:
            seen[col] = 1
            deduped.append(col)
    df.columns = deduped

    # Drop fully empty rows
    df = df.dropna(how="all")

    # Replace NaN with None, clean string values
    df = df.where(pd.notnull(df), None)

    log.info(f"Parsed {len(df)} rows, {len(df.columns)} columns")
    return df

# ── Load to BQ ─────────────────────────────────────────────────────────────────

def load_to_bq(df):
    import json
    rows = []
    for rec in df.to_dict(orient="records"):
        clean = {}
        for k, v in rec.items():
            if v is None:
                clean[k] = None
            else:
                # Strip null bytes and control chars that break JSON parsing
                clean[k] = str(v).replace("\x00", "").replace("\r", " ")
        rows.append(clean)

    job_config = bigquery.LoadJobConfig(
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        autodetect=True,
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
    )
    job = bq.load_table_from_json(rows, BQ_TABLE, job_config=job_config)
    job.result()
    log.info(f"Loaded {len(rows)} rows into {BQ_TABLE} (full replace)")

# ── Main ───────────────────────────────────────────────────────────────────────

def main():
    log.info("=" * 60)
    log.info("CS Audit Data Pipeline starting")
    log.info("=" * 60)

    token   = get_token()
    content = download_excel(token)
    df      = parse_excel(content)
    load_to_bq(df)

    log.info("Pipeline complete.")

if __name__ == "__main__":
    main()
