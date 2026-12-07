# Freshdesk → BigQuery Pipeline

Pulls ALL data from Freshdesk and loads it into BigQuery (`frido-429506.Frido_BigQuery`).

## Tables Created

| Table | Data |
|---|---|
| Frido_freshdesk_tickets | All tickets |
| Frido_freshdesk_conversations | All replies/notes per ticket |
| Frido_freshdesk_contacts | All customers |
| Frido_freshdesk_agents | All agents |
| Frido_freshdesk_groups | All groups |
| Frido_freshdesk_companies | All companies |
| Frido_freshdesk_roles | All roles |
| Frido_freshdesk_skills | Agent skills |
| Frido_freshdesk_products | Products |
| Frido_freshdesk_business_hours | Business hours config |
| Frido_freshdesk_sla_policies | SLA policies |
| Frido_freshdesk_email_configs | Email configurations |
| Frido_freshdesk_ticket_fields | Ticket field definitions |
| Frido_freshdesk_contact_fields | Contact field definitions |
| Frido_freshdesk_company_fields | Company field definitions |
| Frido_freshdesk_ticket_forms | Ticket forms |
| Frido_freshdesk_canned_responses | Canned replies |
| Frido_freshdesk_canned_response_folders | Canned response folders |
| Frido_freshdesk_scenario_automations | Scenario automations |
| Frido_freshdesk_tags | All tags |
| Frido_freshdesk_portals | Support portals |
| Frido_freshdesk_surveys | CSAT surveys |
| Frido_freshdesk_automations | Automation rules |
| Frido_freshdesk_time_entries | Time logged per ticket |
| Frido_freshdesk_satisfaction_ratings | CSAT scores per ticket |

## Setup

### 1. Install Python dependencies
```
pip install -r requirements.txt
```

### 2. Add GCP Service Account
- Go to GCP Console → IAM & Admin → Service Accounts
- Create a service account with BigQuery Admin role
- Download the JSON key
- Place it in this folder and name it: `service_account.json`

### 3. Configure .env
The `.env` file is already filled in. Verify it looks correct:
```
FRESHDESK_DOMAIN=myfrido.freshdesk.com
FRESHDESK_API_KEY=<your_key>
GCP_PROJECT_ID=frido-429506
BQ_DATASET=Frido_BigQuery
GCP_CREDENTIALS_PATH=service_account.json
```

### 4. Run
```
python freshdesk_to_bq.py
```

## Notes
- Each run does a FULL refresh (WRITE_TRUNCATE) — all tables are replaced
- Rate limit: Freshdesk allows 700 req/min on Enterprise; script auto-sleeps if rate limited
- Conversations, time entries and CSAT are fetched per-ticket (slowest part)
- First run may take 30-60 minutes depending on ticket volume
