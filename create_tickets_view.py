import os
from dotenv import load_dotenv
from google.cloud import bigquery

load_dotenv()
creds = os.getenv("GCP_CREDENTIALS_PATH", "")
if creds:
    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = creds

bq = bigquery.Client(project="frido-429506")

view_query = """
WITH latest_tickets AS (
    SELECT * FROM `frido-429506.Frido_BigQuery.Frido_freshdesk_tickets`
    QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY _sync_load_id DESC) = 1
),
latest_contacts AS (
    SELECT * FROM `frido-429506.Frido_BigQuery.Frido_freshdesk_contacts`
    QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY _sync_load_id DESC) = 1
)
SELECT
    t.id                                        AS Ticket_ID,
    t.subject                                   AS Subject,
    CASE t.status
        WHEN '2'  THEN 'Open'
        WHEN '3'  THEN 'Pending'
        WHEN '4'  THEN 'Resolved'
        WHEN '5'  THEN 'Closed'
        WHEN '6'  THEN 'Waiting on Customer'
        WHEN '7'  THEN 'Waiting on Third Party'
        WHEN '8'  THEN 'Internal Team Responded'
        WHEN '9'  THEN 'Waiting on Internal Team'
        WHEN '10' THEN 'Junk'
        WHEN '11' THEN 'Escalated'
        WHEN '12' THEN 'Escalated'
        WHEN '13' THEN 'Spam'
        ELSE t.status
    END                                         AS Status,
    CASE t.priority
        WHEN '1' THEN 'Low'
        WHEN '2' THEN 'Medium'
        WHEN '3' THEN 'High'
        WHEN '4' THEN 'Urgent'
        ELSE t.priority
    END                                         AS Priority,
    CASE t.source
        WHEN '1'  THEN 'Email'
        WHEN '2'  THEN 'Portal'
        WHEN '3'  THEN 'Phone'
        WHEN '7'  THEN 'Chat'
        WHEN '9'  THEN 'Feedback Widget'
        WHEN '10' THEN 'Outbound Email'
        WHEN '13' THEN 'Whatsapp'
        WHEN '14' THEN 'Facebook'
        WHEN '15' THEN 'Facebook Comment'
        WHEN '16' THEN 'Instagram Message'
        WHEN '17' THEN 'Instagram Message'
        WHEN '19' THEN 'Facebook Message'
        WHEN '20' THEN 'Facebook Comment'
        WHEN '100' THEN 'Whatsapp'
        WHEN '101' THEN 'Whatsapp'
        WHEN '102' THEN 'Whatsapp'
        WHEN '103' THEN 'Outbound Call'
        ELSE t.source
    END                                         AS Source,
    t.type                                      AS Type,
    COALESCE(ag.contact_name, 'No Agent')       AS Agent,
    COALESCE(grp.name, 'No Group')              AS Group_Name,
    -- Timestamps: convert UTC to IST (UTC+5:30) and format as YYYY-MM-DD HH:MM:SS
    FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%S', TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.created_at), INTERVAL 330 MINUTE))               AS Created_time,
    FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%S', TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.due_by), INTERVAL 330 MINUTE))                   AS Due_by_Time,
    FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%S', TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.stats_resolved_at), INTERVAL 330 MINUTE))        AS Resolved_time,
    FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%S', TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.stats_closed_at), INTERVAL 330 MINUTE))          AS Closed_time,
    FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%S', TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.updated_at), INTERVAL 330 MINUTE))               AS Last_update_time,
    FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%S', TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.stats_first_responded_at), INTERVAL 330 MINUTE)) AS Initial_response_time,
    t.fr_escalated                              AS First_response_SLA_violated,
    t.is_escalated                              AS Is_escalated,
    NULLIF(NULLIF(t.tags, '[]'), '')            AS Tags,
    CASE t.association_type
        WHEN '1' THEN 'Parent'
        WHEN '2' THEN 'Child'
        WHEN '3' THEN 'Tracker'
        WHEN '4' THEN 'Related'
        ELSE t.association_type
    END                                         AS Association_type,
    COALESCE(ia.contact_name, 'No Agent')       AS Internal_agent,
    COALESCE(ig.name, 'No Group')               AS Internal_group,
    t.source_info                               AS Source_Info,
    COALESCE(prod.name, CAST(t.product_id AS STRING)) AS Product,
    -- Order ID: normalize NA/na to null; add # prefix for MF orders missing it
    CASE
        WHEN t.custom_fields_cf_order_id_new IS NULL THEN NULL
        WHEN t.custom_fields_cf_order_id_new IN ('NA', 'na') THEN NULL
        WHEN STARTS_WITH(t.custom_fields_cf_order_id_new, '#') THEN t.custom_fields_cf_order_id_new
        WHEN REGEXP_CONTAINS(t.custom_fields_cf_order_id_new, r'^MF') THEN CONCAT('#', t.custom_fields_cf_order_id_new)
        ELSE t.custom_fields_cf_order_id_new
    END                                         AS Order_ID,
    t.custom_fields_cf_disposition              AS Disposition,
    t.custom_fields_cf_category_1               AS Sub_Category,
    t.custom_fields_cf_category_2               AS Sub_Category_2,
    t.custom_fields_cf_severity                 AS Severity,
    t.custom_fields_cf_customer_name            AS Customer_Name,
    t.custom_fields_cf_cxo_stage                AS CXO_Stage,
    t.custom_fields_cf_customer_phone           AS Customer_Phone,
    t.custom_fields_cf_customer_email           AS Customer_Email,
    t.custom_fields_cf_reference_id             AS Reference_ID_Return,
    t.custom_fields_cf_order_status             AS Order_Status,
    t.custom_fields_cf_payment_mode             AS Payment_Mode,
    t.custom_fields_cf_awb_tracking_number      AS AWB_Tracking_Number,
    t.custom_fields_cf_escalation_required      AS Escalation_Required,
    t.custom_fields_cf_courier_partner          AS Courier_Partner,
    t.custom_fields_cf_escalation_status        AS Escalation_Status,
    t.custom_fields_cf_callback_due_date        AS Callback_Due_Date,
    -- Contact fields — fallback to requester fields on ticket if contact not found
    COALESCE(c.name,    t.requester_name)       AS Contact_Full_name,
    c.job_title                                 AS Contact_Title,
    COALESCE(c.email,   t.requester_email)      AS Contact_Email,
    REGEXP_REPLACE(COALESCE(c.mobile, t.requester_mobile), r'^\+', '') AS Contact_Mobile,
    REGEXP_REPLACE(COALESCE(c.phone,  t.requester_phone),  r'^\+', '') AS Contact_Work_phone,
    NULLIF(NULLIF(c.other_phone_numbers, '[]'), '') AS Contact_Other_phones,
    c.twitter_id                                AS Twitter_ID,
    c.time_zone                                 AS Time_zone,
    c.language                                  AS Language,
    c.unique_external_id                        AS Unique_External_ID,
    COALESCE(c.facebook_id, t.requester_facebook_id) AS Facebook_ID,
    -- Contact ID in Freshdesk CSV export = email if set, else contact name
    COALESCE(c.email, t.requester_email, c.name, t.requester_name) AS Contact_ID,
    -- Contact Internal ID = actual numeric Freshdesk contact ID
    COALESCE(c.id, t.requester_id)              AS Contact_Internal_ID,
    COALESCE(c.contact_type, t.requester_contact_type) AS Contact_type,
    c.custom_fields_type_of_customer            AS Type_of_customer,
    COALESCE(c.company_id, t.company_id)        AS Company_ID,
    t.company_name                              AS Company_Name

FROM latest_tickets t
LEFT JOIN latest_contacts c ON t.requester_id = c.id
LEFT JOIN `frido-429506.Frido_BigQuery.Frido_freshdesk_agents`   ag   ON t.responder_id      = ag.id
LEFT JOIN `frido-429506.Frido_BigQuery.Frido_freshdesk_groups`   grp  ON t.group_id           = grp.id
LEFT JOIN `frido-429506.Frido_BigQuery.Frido_freshdesk_agents`   ia   ON t.internal_agent_id  = ia.id
LEFT JOIN `frido-429506.Frido_BigQuery.Frido_freshdesk_groups`   ig   ON t.internal_group_id  = ig.id
LEFT JOIN `frido-429506.Frido_BigQuery.Frido_freshdesk_products` prod ON t.product_id         = prod.id
"""

view_id = "frido-429506.Frido_BigQuery.Frido_freshdesk_tickets_export_view"

view = bigquery.Table(view_id)
view.view_query = view_query

try:
    bq.delete_table(view_id)
    print("Deleted existing view.")
except Exception:
    pass

view = bq.create_table(view)
print(f"View created: {view_id}")
print("You can now query this view in BQ or export it as CSV — same format as the Freshdesk export.")
