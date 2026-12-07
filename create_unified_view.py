import os
from dotenv import load_dotenv
from google.cloud import bigquery

load_dotenv()
creds = os.getenv("GCP_CREDENTIALS_PATH", "")
if creds:
    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = creds

bq = bigquery.Client(project="frido-429506")

view_query = """
WITH
latest_tickets AS (
    SELECT * FROM `frido-429506.Frido_BigQuery.Frido_freshdesk_tickets`
    QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY _sync_load_id DESC) = 1
),
latest_contacts AS (
    SELECT * FROM `frido-429506.Frido_BigQuery.Frido_freshdesk_contacts`
    QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY _sync_load_id DESC) = 1
),
-- Aggregate conversations per ticket
conv_stats AS (
    SELECT
        ticket_id,
        COUNT(*)                                                        AS Total_Conversations,
        COUNTIF(incoming = 'true'  AND private = 'false')               AS Customer_Replies,
        COUNTIF(incoming = 'false' AND private = 'false')               AS Agent_Replies,
        COUNTIF(private = 'true')                                       AS Private_Notes,
        MIN(CASE WHEN incoming = 'false' AND private = 'false'
                 THEN SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', created_at) END) AS first_agent_reply_ts,
        MAX(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', created_at))    AS last_conv_ts,
        -- Last message body (plain text)
        ARRAY_AGG(body_text ORDER BY created_at DESC LIMIT 1)[OFFSET(0)] AS Last_Message_text,
        -- Was last message from agent or customer
        ARRAY_AGG(
            CASE WHEN incoming = 'true' THEN 'Customer' ELSE 'Agent' END
            ORDER BY created_at DESC LIMIT 1
        )[OFFSET(0)]                                                    AS Last_Message_by
    FROM `frido-429506.Frido_BigQuery.Frido_freshdesk_conversations`
    GROUP BY ticket_id
)

SELECT
    -- ── Ticket Core ──────────────────────────────────────────────────
    t.id                                            AS Ticket_ID,
    t.subject                                       AS Subject,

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
    END                                             AS Status,

    CASE t.priority
        WHEN '1' THEN 'Low'
        WHEN '2' THEN 'Medium'
        WHEN '3' THEN 'High'
        WHEN '4' THEN 'Urgent'
        ELSE t.priority
    END                                             AS Priority,

    CASE t.source
        WHEN '1'   THEN 'Email'
        WHEN '2'   THEN 'Portal'
        WHEN '3'   THEN 'Phone'
        WHEN '7'   THEN 'Chat'
        WHEN '9'   THEN 'Feedback Widget'
        WHEN '10'  THEN 'Outbound Email'
        WHEN '13'  THEN 'Whatsapp'
        WHEN '14'  THEN 'Facebook'
        WHEN '15'  THEN 'Facebook Comment'
        WHEN '16'  THEN 'Instagram Message'
        WHEN '17'  THEN 'Instagram Message'
        WHEN '19'  THEN 'Facebook Message'
        WHEN '20'  THEN 'Facebook Comment'
        WHEN '100' THEN 'Whatsapp'
        WHEN '101' THEN 'Whatsapp'
        WHEN '102' THEN 'Whatsapp'
        WHEN '103' THEN 'Outbound Call'
        ELSE t.source
    END                                             AS Source,

    t.type                                          AS Type,
    t.spam                                          AS Is_Spam,
    t.fr_escalated                                  AS First_Response_SLA_Violated,
    t.is_escalated                                  AS Is_Escalated,
    t.nr_escalated                                  AS Next_Response_SLA_Violated,

    CASE t.association_type
        WHEN '1' THEN 'Parent'
        WHEN '2' THEN 'Child'
        WHEN '3' THEN 'Tracker'
        WHEN '4' THEN 'Related'
        ELSE t.association_type
    END                                             AS Association_Type,
    t.associated_tickets_count                      AS Associated_Tickets_Count,
    NULLIF(t.tags, '[]')                            AS Tags,

    -- ── Timestamps (UTC → IST) ────────────────────────────────────────
    FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%S',
        TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.created_at),  INTERVAL 330 MINUTE)) AS Created_Time,
    FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%S',
        TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.updated_at),  INTERVAL 330 MINUTE)) AS Updated_Time,
    FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%S',
        TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.due_by),      INTERVAL 330 MINUTE)) AS Due_By_Time,
    FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%S',
        TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.stats_resolved_at),    INTERVAL 330 MINUTE)) AS Resolved_Time,
    FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%S',
        TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.stats_closed_at),      INTERVAL 330 MINUTE)) AS Closed_Time,
    FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%S',
        TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.stats_first_responded_at), INTERVAL 330 MINUTE)) AS First_Response_Time,
    FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%S',
        TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.stats_pending_since),  INTERVAL 330 MINUTE)) AS Pending_Since,
    FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%S',
        TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.stats_reopened_at),    INTERVAL 330 MINUTE)) AS Reopened_Time,

    -- ── SLA & Resolution Time metrics ────────────────────────────────
    ROUND(TIMESTAMP_DIFF(
        SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.stats_first_responded_at),
        SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.created_at), MINUTE) / 60.0, 2)   AS First_Response_Time_hrs,
    ROUND(TIMESTAMP_DIFF(
        SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.stats_resolved_at),
        SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.created_at), MINUTE) / 60.0, 2)   AS Resolution_Time_hrs,
    ROUND(TIMESTAMP_DIFF(
        SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.stats_closed_at),
        SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.created_at), MINUTE) / 60.0, 2)   AS Close_Time_hrs,

    -- ── Agent & Group ─────────────────────────────────────────────────
    t.responder_id                                  AS Agent_ID,
    COALESCE(ag.contact_name, 'Unassigned')         AS Agent_Name,
    ag.contact_email                                AS Agent_Email,
    ag.type                                         AS Agent_Type,

    t.group_id                                      AS Group_ID,
    COALESCE(grp.name, 'No Group')                  AS Group_Name,

    t.internal_agent_id                             AS Internal_Agent_ID,
    COALESCE(ia.contact_name, 'No Agent')           AS Internal_Agent_Name,

    t.internal_group_id                             AS Internal_Group_ID,
    COALESCE(ig.name, 'No Group')                   AS Internal_Group_Name,

    t.product_id                                    AS Product_ID,
    COALESCE(prod.name, 'Unknown')                  AS Product_Name,

    -- ── Custom Fields (Order / Delivery) ──────────────────────────────
    CASE
        WHEN t.custom_fields_cf_order_id_new IS NULL THEN NULL
        WHEN t.custom_fields_cf_order_id_new IN ('NA', 'na') THEN NULL
        WHEN STARTS_WITH(t.custom_fields_cf_order_id_new, '#') THEN t.custom_fields_cf_order_id_new
        WHEN REGEXP_CONTAINS(t.custom_fields_cf_order_id_new, r'^MF') THEN CONCAT('#', t.custom_fields_cf_order_id_new)
        ELSE t.custom_fields_cf_order_id_new
    END                                             AS Order_ID,
    t.custom_fields_cf_order_status                 AS Order_Status,
    t.custom_fields_cf_payment_mode                 AS Payment_Mode,
    t.custom_fields_cf_awb_tracking_number          AS AWB_Tracking_Number,
    t.custom_fields_cf_courier_partner              AS Courier_Partner,
    t.custom_fields_cf_reference_id                 AS Reference_ID_Return,
    t.custom_fields_cf_disposition                  AS Disposition,
    t.custom_fields_cf_category_1                   AS Sub_Category,
    t.custom_fields_cf_category_2                   AS Sub_Category_2,
    t.custom_fields_cf_severity                     AS Severity,
    t.custom_fields_cf_cxo_stage                    AS CXO_Stage,
    t.custom_fields_cf_escalation_required          AS Escalation_Required,
    t.custom_fields_cf_escalation_status            AS Escalation_Status,
    t.custom_fields_cf_escalation_reason            AS Escalation_Reason,
    t.custom_fields_cf_callback_due_date            AS Callback_Due_Date,

    -- ── Customer Custom Fields ────────────────────────────────────────
    t.custom_fields_cf_customer_name                AS CF_Customer_Name,
    t.custom_fields_cf_customer_phone               AS CF_Customer_Phone,
    t.custom_fields_cf_customer_email               AS CF_Customer_Email,

    -- ── Contact Info ──────────────────────────────────────────────────
    COALESCE(c.id, t.requester_id)                  AS Contact_ID,
    COALESCE(c.name, t.requester_name)              AS Contact_Name,
    COALESCE(c.email, t.requester_email)            AS Contact_Email,
    REGEXP_REPLACE(COALESCE(c.mobile, t.requester_mobile), r'^\+', '') AS Contact_Mobile,
    REGEXP_REPLACE(COALESCE(c.phone,  t.requester_phone),  r'^\+', '') AS Contact_Phone,
    c.time_zone                                     AS Contact_Timezone,
    c.language                                      AS Contact_Language,
    COALESCE(c.contact_type, t.requester_contact_type) AS Contact_Type,
    c.custom_fields_type_of_customer                AS Type_of_Customer,
    c.csat_rating                                   AS Contact_CSAT_Rating,
    c.twitter_id                                    AS Twitter_ID,
    COALESCE(c.facebook_id, t.requester_facebook_id) AS Facebook_ID,
    c.unique_external_id                            AS Unique_External_ID,

    -- ── Company Info ──────────────────────────────────────────────────
    COALESCE(c.company_id, t.company_id)            AS Company_ID,
    t.company_name                                  AS Company_Name,

    -- ── Conversation Stats (from conversations table) ─────────────────
    COALESCE(cv.Total_Conversations, 0)             AS Total_Conversations,
    COALESCE(cv.Agent_Replies, 0)                   AS Agent_Replies,
    COALESCE(cv.Customer_Replies, 0)                AS Customer_Replies,
    COALESCE(cv.Private_Notes, 0)                   AS Private_Notes,
    FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%S',
        TIMESTAMP_ADD(cv.first_agent_reply_ts, INTERVAL 330 MINUTE)) AS First_Agent_Reply_Time,
    FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%S',
        TIMESTAMP_ADD(cv.last_conv_ts, INTERVAL 330 MINUTE))         AS Last_Conversation_Time,
    cv.Last_Message_text                            AS Last_Message,
    cv.Last_Message_by                              AS Last_Message_By,

    -- ── Support Email & other metadata ───────────────────────────────
    t.support_email                                 AS Support_Email,
    t.email_config_id                               AS Email_Config_ID

FROM latest_tickets t
LEFT JOIN latest_contacts c
       ON t.requester_id = c.id
LEFT JOIN `frido-429506.Frido_BigQuery.Frido_freshdesk_agents`   ag   ON t.responder_id     = ag.id
LEFT JOIN `frido-429506.Frido_BigQuery.Frido_freshdesk_groups`   grp  ON t.group_id          = grp.id
LEFT JOIN `frido-429506.Frido_BigQuery.Frido_freshdesk_agents`   ia   ON t.internal_agent_id = ia.id
LEFT JOIN `frido-429506.Frido_BigQuery.Frido_freshdesk_groups`   ig   ON t.internal_group_id = ig.id
LEFT JOIN `frido-429506.Frido_BigQuery.Frido_freshdesk_products` prod ON t.product_id        = prod.id
LEFT JOIN conv_stats cv
       ON t.id = CAST(cv.ticket_id AS STRING)
"""

view_id = "frido-429506.Frido_BigQuery.Frido_freshdesk_unified"

view = bigquery.Table(view_id)
view.view_query = view_query

try:
    bq.delete_table(view_id)
    print("Deleted existing view.")
except Exception:
    pass

view = bq.create_table(view)
print(f"View created: {view_id}")
print(f"Columns: tickets + contacts + agents + groups + products + conversations aggregated")
