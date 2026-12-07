"""
Creates Frido_freshdesk_unified as a BigQuery view.
Schedule this as a BigQuery Scheduled Query (OVERWRITE) daily at 11:00 AM IST.
"""
import os
from dotenv import load_dotenv
from google.cloud import bigquery

load_dotenv()
creds = os.getenv("GCP_CREDENTIALS_PATH", "")
if creds:
    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = creds

bq = bigquery.Client(project="frido-429506")

QUERY = """
WITH

latest_tickets AS (
    SELECT * FROM `frido-429506.Frido_BigQuery.Frido_freshdesk_tickets`
    QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY _sync_load_id DESC) = 1
),
latest_contacts AS (
    SELECT * FROM `frido-429506.Frido_BigQuery.Frido_freshdesk_contacts`
    QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY _sync_load_id DESC) = 1
),

deduped_conv AS (
    SELECT DISTINCT ticket_id, created_at, incoming, private, body_text, source
    FROM `frido-429506.Frido_BigQuery.Frido_freshdesk_conversations`
),
conv_with_lag AS (
    SELECT
        ticket_id, incoming, private, created_at, body_text, source,
        LAG(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', created_at))
            OVER (PARTITION BY ticket_id ORDER BY created_at) AS prev_ts
    FROM deduped_conv
),
conv_stats AS (
    SELECT
        ticket_id,
        COUNTIF(incoming = 'False' AND private = 'False')                       AS Agent_Interactions,
        COUNTIF(incoming = 'True'  AND private = 'False')                       AS Customer_Interactions,
        COUNTIF(private = 'True')                                               AS Private_Notes,
        MIN(CASE WHEN incoming = 'False' AND private = 'False'
            THEN SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', created_at) END)   AS first_agent_reply_ts,
        MAX(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', created_at))             AS last_conv_ts,
        ARRAY_AGG(body_text ORDER BY created_at DESC LIMIT 1)[OFFSET(0)]        AS Last_Message,
        ARRAY_AGG(
            CASE WHEN incoming = 'True' THEN 'Customer' ELSE 'Agent' END
            ORDER BY created_at DESC LIMIT 1
        )[OFFSET(0)]                                                             AS Last_Message_By,
        ROUND(AVG(
            CASE WHEN incoming = 'False' AND private = 'False' AND prev_ts IS NOT NULL
            THEN TIMESTAMP_DIFF(
                SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', created_at), prev_ts, MINUTE)
            END
        ) / 60.0, 2)                                                            AS Avg_Response_Time_hrs,
        ARRAY_AGG(
            CASE source
                WHEN '0'  THEN 'Portal'    WHEN '2'  THEN 'Email'
                WHEN '9'  THEN 'Phone'     WHEN '13' THEN 'WhatsApp'
                WHEN '15' THEN 'Facebook'  WHEN '17' THEN 'WhatsApp'
                WHEN '22' THEN 'Bot'       WHEN '23' THEN 'Telegram'
                WHEN '24' THEN 'Instagram' WHEN '25' THEN 'Other'
                ELSE source END
            ORDER BY CASE WHEN incoming = 'True' THEN created_at END ASC LIMIT 1
        )[OFFSET(0)]                                                            AS Customer_Channel
    FROM conv_with_lag
    GROUP BY ticket_id
),

clickpost_shipment AS (
    SELECT awb, order_id, clickpost_unified_status, courier_partner,
           reason_for_last_failed_delivery,
           out_for_delivery_attempts, out_for_pickup_attempts, shipment_type
    FROM `frido-429506.production.Clickpost_Shipment_Tracking_Report`
    QUALIFY ROW_NUMBER() OVER (PARTITION BY awb ORDER BY data_date DESC) = 1
),
awb_counts AS (
    SELECT order_id, COUNT(DISTINCT awb) AS Number_of_AWBs
    FROM `frido-429506.production.Clickpost_Shipment_Tracking_Report`
    WHERE order_id IS NOT NULL AND order_id != ''
    GROUP BY order_id
),
clickpost_returns AS (
    SELECT
        forward_order_id,
        COUNT(DISTINCT awb)                                                      AS Return_AWB_Count,
        SUM(SAFE_CAST(return_quantity AS INT64))                                 AS Return_Item_Count,
        STRING_AGG(DISTINCT item_description, ' | ' ORDER BY item_description)  AS Return_Items,
        STRING_AGG(DISTINCT return_reason,    ' | ' ORDER BY return_reason)     AS Return_Reasons,
        STRING_AGG(DISTINCT sub_reason,       ' | ' ORDER BY sub_reason)        AS Return_Sub_Reasons,
        STRING_AGG(DISTINCT return_status,    ' | ' ORDER BY return_status)     AS Return_Statuses
    FROM `frido-429506.production.Clickpost_Returns_Exchange_Report`
    WHERE forward_order_id IS NOT NULL AND forward_order_id != ''
    GROUP BY forward_order_id
),

tickets_normalized AS (
    SELECT t.*,
        CASE
            WHEN t.custom_fields_cf_order_id_new IS NULL THEN NULL
            WHEN t.custom_fields_cf_order_id_new IN ('NA', 'na') THEN NULL
            WHEN STARTS_WITH(t.custom_fields_cf_order_id_new, '#') THEN t.custom_fields_cf_order_id_new
            WHEN REGEXP_CONTAINS(t.custom_fields_cf_order_id_new, r'^MF') THEN CONCAT('#', t.custom_fields_cf_order_id_new)
            ELSE t.custom_fields_cf_order_id_new
        END AS order_id_clean
    FROM latest_tickets t
)

SELECT
    -- ── Ticket Core ───────────────────────────────────────────────────
    t.id                                                    AS Ticket_ID,
    t.subject                                               AS Subject,

    CASE t.status
        WHEN '2'  THEN 'Open'                    WHEN '3'  THEN 'Pending'
        WHEN '4'  THEN 'Resolved'                WHEN '5'  THEN 'Closed'
        WHEN '6'  THEN 'Waiting on Customer'     WHEN '7'  THEN 'Waiting on Third Party'
        WHEN '8'  THEN 'Internal Team Responded' WHEN '9'  THEN 'Waiting on Internal Team'
        WHEN '10' THEN 'Junk'                    WHEN '11' THEN 'Escalated'
        WHEN '12' THEN 'Escalated'               WHEN '13' THEN 'Spam'
        ELSE t.status
    END                                                     AS Status,

    CASE t.priority
        WHEN '1' THEN 'Low'   WHEN '2' THEN 'Medium'
        WHEN '3' THEN 'High'  WHEN '4' THEN 'Urgent'
        ELSE t.priority
    END                                                     AS Priority,

    CASE t.source
        WHEN '1'   THEN 'Email'             WHEN '2'   THEN 'Portal'
        WHEN '3'   THEN 'Phone'             WHEN '7'   THEN 'Chat'
        WHEN '9'   THEN 'Feedback Widget'   WHEN '10'  THEN 'Outbound Email'
        WHEN '13'  THEN 'WhatsApp'          WHEN '14'  THEN 'Facebook'
        WHEN '15'  THEN 'Facebook Comment'  WHEN '16'  THEN 'Instagram Message'
        WHEN '17'  THEN 'Instagram Message' WHEN '19'  THEN 'Facebook Message'
        WHEN '20'  THEN 'Facebook Comment'  WHEN '100' THEN 'WhatsApp'
        WHEN '101' THEN 'WhatsApp'          WHEN '102' THEN 'WhatsApp'
        WHEN '103' THEN 'Outbound Call'
        ELSE t.source
    END                                                     AS Source,

    t.type                                                  AS Type,
    COALESCE(ag.contact_name, 'Unassigned')                 AS Agent,
    COALESCE(grp.name, 'No Group')                          AS Group_Name,

    -- ── Timestamps UTC to IST ────────────────────────────────────────
    FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%S',
        TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.created_at),               INTERVAL 330 MINUTE)) AS Created_Time,
    FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%S',
        TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.due_by),                   INTERVAL 330 MINUTE)) AS Due_By_Time,
    FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%S',
        TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.stats_resolved_at),        INTERVAL 330 MINUTE)) AS Resolved_Time,
    FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%S',
        TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.stats_closed_at),          INTERVAL 330 MINUTE)) AS Closed_Time,
    FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%S',
        TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.updated_at),               INTERVAL 330 MINUTE)) AS Last_Update_Time,
    FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%S',
        TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.stats_first_responded_at), INTERVAL 330 MINUTE)) AS Initial_Response_Time,
    FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%S',
        TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.stats_reopened_at),        INTERVAL 330 MINUTE)) AS Reopened_Time,
    FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%S',
        TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.stats_pending_since),      INTERVAL 330 MINUTE)) AS Pending_Since,

    -- Time tracked: not in Freshdesk API
    CAST(NULL AS STRING)                                    AS Time_Tracked,

    -- ── Time Metrics ─────────────────────────────────────────────────
    ROUND(TIMESTAMP_DIFF(
        SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.stats_first_responded_at),
        SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.created_at), MINUTE) / 60.0, 2)  AS First_Response_Time_hrs,
    ROUND(TIMESTAMP_DIFF(
        SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.stats_resolved_at),
        SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.created_at), MINUTE) / 60.0, 2)  AS Resolution_Time_hrs,
    ROUND(TIMESTAMP_DIFF(
        SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.stats_closed_at),
        SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.created_at), MINUTE) / 60.0, 2)  AS Close_Time_hrs,
    cv.Avg_Response_Time_hrs                                AS Avg_Response_Time_hrs,

    -- ── Conversation Counts ───────────────────────────────────────────
    COALESCE(cv.Agent_Interactions, 0)                      AS Agent_Interactions,
    COALESCE(cv.Customer_Interactions, 0)                   AS Customer_Interactions,
    COALESCE(cv.Private_Notes, 0)                           AS Private_Notes,

    -- ── SLA Status ───────────────────────────────────────────────────
    CASE
        WHEN t.stats_resolved_at IS NULL THEN 'Not Resolved'
        WHEN t.nr_escalated = 'True' THEN 'Violated'
        ELSE 'Within SLA'
    END                                                     AS Resolution_Status,
    CASE
        WHEN t.stats_first_responded_at IS NULL THEN 'No Response'
        WHEN t.fr_escalated = 'True' THEN 'Violated'
        ELSE 'Within SLA'
    END                                                     AS First_Response_Status,
    CASE
        WHEN t.nr_escalated = 'True' THEN 'Violated'
        ELSE 'Within SLA'
    END                                                     AS Every_Response_Status,
    t.fr_escalated                                          AS FR_SLA_Violated,
    t.nr_escalated                                          AS NR_SLA_Violated,
    t.is_escalated                                          AS Is_Escalated,

    NULLIF(t.tags, '[]')                                    AS Tags,

    -- Not available via Freshdesk API sync
    CAST(NULL AS STRING)                                    AS Survey_Results,
    CAST(NULL AS STRING)                                    AS Skill,
    CAST(NULL AS STRING)                                    AS Summary,

    CASE t.association_type
        WHEN '1' THEN 'Parent' WHEN '2' THEN 'Child'
        WHEN '3' THEN 'Tracker' WHEN '4' THEN 'Related'
        ELSE t.association_type
    END                                                     AS Association_Type,
    t.associated_tickets_count                              AS Associated_Tickets_Count,

    COALESCE(ia.contact_name, 'No Agent')                   AS Internal_Agent,
    COALESCE(ig.name, 'No Group')                           AS Internal_Group,

    t.source_info                                           AS Source_Info,
    COALESCE(prod.name, 'Unknown')                          AS Product,

    -- ── Custom Fields ────────────────────────────────────────────────
    t.order_id_clean                                        AS Order_ID,
    t.custom_fields_cf_disposition                          AS Disposition,
    t.custom_fields_cf_category_1                           AS Sub_Category,
    t.custom_fields_cf_category_2                           AS Sub_Category_2,
    t.custom_fields_cf_severity                             AS Severity,
    t.custom_fields_cf_customer_name                        AS Customer_Name,
    t.custom_fields_cf_cxo_stage                            AS CXO_Stage,
    t.custom_fields_cf_customer_phone                       AS Customer_Phone,
    t.custom_fields_cf_customer_email                       AS Customer_Email,
    t.custom_fields_cf_reference_id                         AS Reference_ID_Return,
    t.custom_fields_cf_order_status                         AS Order_Status,
    t.custom_fields_cf_payment_mode                         AS Payment_Mode,
    t.custom_fields_cf_awb_tracking_number                  AS AWB_Tracking_Number,
    t.custom_fields_cf_escalation_required                  AS Escalation_Required,
    t.custom_fields_cf_courier_partner                      AS Courier_Partner,
    t.custom_fields_cf_escalation_status                    AS Escalation_Status,
    t.custom_fields_cf_escalation_reason                    AS Escalation_Reason,
    t.custom_fields_cf_callback_due_date                    AS Callback_Due_Date,

    -- ── Contact Fields ───────────────────────────────────────────────
    COALESCE(c.name, t.requester_name)                      AS Full_Name,
    c.job_title                                             AS Title,
    COALESCE(c.email, t.requester_email)                    AS Email,
    REGEXP_REPLACE(
        COALESCE(c.mobile, t.requester_mobile), r'^\+', '') AS Mobile_Phone,
    REGEXP_REPLACE(
        COALESCE(c.phone, t.requester_phone), r'^\+', '')   AS Work_Phone,
    NULLIF(c.other_phone_numbers, '[]')                     AS Other_Phone_Numbers,
    c.twitter_id                                            AS Twitter_ID,
    c.time_zone                                             AS Time_Zone,
    c.language                                              AS Language,
    c.unique_external_id                                    AS Unique_External_ID,
    COALESCE(c.facebook_id, t.requester_facebook_id)        AS Facebook_ID,
    COALESCE(c.email, t.requester_email, c.name, t.requester_name) AS Contact_ID,
    COALESCE(c.id, t.requester_id)                          AS Contact_Internal_ID,
    COALESCE(c.contact_type, t.requester_contact_type)      AS Contact_Type,
    c.custom_fields_type_of_customer                        AS Type_Of_Customer,
    t.company_name                                          AS Company_Name,

    -- ── Company Fields (via companies table) ─────────────────────────
    NULLIF(comp.domains, '[]')                              AS Company_Domains,
    comp.health_score                                       AS Health_Score,
    comp.account_tier                                       AS Account_Tier,
    comp.renewal_date                                       AS Renewal_Date,
    comp.industry                                           AS Industry,

    -- ── Conversation Stats ───────────────────────────────────────────
    cv.Customer_Channel                                     AS Customer_Channel,
    FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%S',
        TIMESTAMP_ADD(cv.first_agent_reply_ts, INTERVAL 330 MINUTE)) AS First_Agent_Reply_Time,
    FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%S',
        TIMESTAMP_ADD(cv.last_conv_ts, INTERVAL 330 MINUTE))         AS Last_Conversation_Time,
    cv.Last_Message                                         AS Last_Message,
    cv.Last_Message_By                                      AS Last_Message_By,

    -- ── Clickpost Enrichment ─────────────────────────────────────────
    ac.Number_of_AWBs                                       AS Number_of_AWBs,
    cs.clickpost_unified_status                             AS Clickpost_Shipment_Status,
    cs.shipment_type                                        AS Shipment_Type,
    cs.reason_for_last_failed_delivery                      AS Reason_Failed_Delivery,
    cs.out_for_delivery_attempts                            AS Delivery_Attempts,
    cs.out_for_pickup_attempts                              AS Pickup_Attempts,
    cr.Return_AWB_Count                                     AS Return_AWB_Count,
    cr.Return_Item_Count                                    AS Return_Item_Count,
    cr.Return_Items                                         AS Return_Item_Description,
    cr.Return_Reasons                                       AS Return_Reason,
    cr.Return_Sub_Reasons                                   AS Return_Sub_Reason,
    cr.Return_Statuses                                      AS Return_Status

FROM tickets_normalized t
LEFT JOIN latest_contacts  c    ON t.requester_id        = c.id
LEFT JOIN `frido-429506.Frido_BigQuery.Frido_freshdesk_agents`    ag   ON t.responder_id      = ag.id
LEFT JOIN `frido-429506.Frido_BigQuery.Frido_freshdesk_groups`    grp  ON t.group_id           = grp.id
LEFT JOIN `frido-429506.Frido_BigQuery.Frido_freshdesk_agents`    ia   ON t.internal_agent_id  = ia.id
LEFT JOIN `frido-429506.Frido_BigQuery.Frido_freshdesk_groups`    ig   ON t.internal_group_id  = ig.id
LEFT JOIN `frido-429506.Frido_BigQuery.Frido_freshdesk_products`  prod ON t.product_id         = prod.id
LEFT JOIN `frido-429506.Frido_BigQuery.Frido_freshdesk_companies` comp ON COALESCE(c.company_id, t.company_id) = comp.id
LEFT JOIN conv_stats cv         ON t.id                  = CAST(cv.ticket_id AS STRING)
LEFT JOIN clickpost_shipment cs ON t.custom_fields_cf_awb_tracking_number = cs.awb
LEFT JOIN awb_counts         ac ON t.order_id_clean      = ac.order_id
LEFT JOIN clickpost_returns  cr ON t.order_id_clean      = cr.forward_order_id
"""

# ── Test on small date range first ───────────────────────────────────────
TEST_QUERY = QUERY + """
WHERE DATE(TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.created_at), INTERVAL 330 MINUTE))
      BETWEEN '2026-10-01' AND '2026-10-03'
ORDER BY CAST(t.id AS INT64)
"""

print("Testing query on Oct 1-3...")
job = bq.query(TEST_QUERY)
rows = list(job.result())
print(f"  Rows: {len(rows):,}")
print(f"  Columns: {len(rows[0].keys()) if rows else 0}")
if rows:
    print("\n  Columns:")
    for k in rows[0].keys():
        print(f"    {k}")

# ── Create as BQ View (always fresh, no storage cost) ────────────────────
print("\nCreating view: Frido_freshdesk_unified ...")
view_id = "frido-429506.Frido_BigQuery.Frido_freshdesk_unified"
try:
    bq.delete_table(view_id)
    print("  Deleted existing view.")
except Exception:
    pass

view = bigquery.Table(view_id)
view.view_query = QUERY
view = bq.create_table(view)
print(f"  View created: {view_id}")
print(f"  Columns: {len(rows[0].keys()) if rows else 'N/A'}")
print()
print("Done. Schedule this as a BigQuery Scheduled Query:")
print("  Write preference: OVERWRITE")
print("  Destination: frido-429506.Frido_BigQuery.Frido_freshdesk_unified")
print("  Schedule: daily at 11:30 AM IST (after pipeline finishes at ~8:30 AM)")
