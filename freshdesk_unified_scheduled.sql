-- ============================================================
-- Freshdesk Unified Tickets — BigQuery Scheduled Query
-- Run: daily, writes to frido-429506.Frido_BigQuery.Frido_freshdesk_unified
-- Schedule: every day at 06:00 IST (00:30 UTC)
-- Destination table: overwrite partition for the date range
-- ============================================================

CREATE OR REPLACE TABLE `frido-429506.Frido_BigQuery.Frido_freshdesk_unified`
AS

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
    SELECT DISTINCT ticket_id, created_at, incoming, private, body_text, source, auto_response, is_offline_note
    FROM `frido-429506.Frido_BigQuery.Frido_freshdesk_conversations`
),
conv_with_lag AS (
    SELECT
        ticket_id, incoming, private, created_at, body_text, source, auto_response, is_offline_note,
        LAG(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', created_at))
            OVER (PARTITION BY ticket_id ORDER BY created_at) AS prev_ts
    FROM deduped_conv
),
conv_stats AS (
    SELECT
        ticket_id,
        COUNT(*)                                                                          AS Total_Conversations,
        COUNTIF(incoming = 'False' AND private = 'False' AND is_offline_note != 'True')  AS Agent_Replies,
        COUNTIF(incoming = 'True'  AND private = 'False') + 1                            AS Customer_Replies,
        COUNTIF(private = 'True')                                                         AS Private_Notes,
        MIN(CASE WHEN incoming = 'False' AND private = 'False' AND is_offline_note != 'True'
            THEN SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', created_at) END)            AS first_agent_reply_ts,
        MAX(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', created_at))                      AS last_conv_ts,
        ARRAY_AGG(body_text ORDER BY created_at DESC LIMIT 1)[OFFSET(0)]                 AS Last_Message_text,
        ARRAY_AGG(
            CASE WHEN incoming = 'True' THEN 'Customer' ELSE 'Agent' END
            ORDER BY created_at DESC LIMIT 1
        )[OFFSET(0)]                                                                      AS Last_Message_by,
        ROUND(AVG(
            CASE WHEN incoming = 'False' AND private = 'False' AND is_offline_note != 'True' AND prev_ts IS NOT NULL
            THEN TIMESTAMP_DIFF(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', created_at), prev_ts, MINUTE)
            END
        ) / 60.0, 2)                                                                      AS Avg_Response_Time_hrs,
        ARRAY_AGG(
            CASE source
                WHEN '0'  THEN 'Portal'    WHEN '2'  THEN 'Email'
                WHEN '9'  THEN 'Phone'     WHEN '13' THEN 'WhatsApp'
                WHEN '15' THEN 'Facebook'  WHEN '17' THEN 'WhatsApp'
                WHEN '22' THEN 'Bot'       WHEN '23' THEN 'Telegram'
                WHEN '24' THEN 'Instagram' WHEN '25' THEN 'Other'
                ELSE source END
            ORDER BY CASE WHEN incoming = 'True' THEN created_at END ASC LIMIT 1
        )[OFFSET(0)]                                                                      AS Customer_Channel
    FROM conv_with_lag
    GROUP BY ticket_id
),
clickpost_shipment AS (
    SELECT awb, order_id, clickpost_unified_status, courier_partner,
           reason_for_last_failed_delivery, reason_for_last_failed_pickup,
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
        COUNT(DISTINCT awb)                                                     AS Return_AWB_Count,
        SUM(SAFE_CAST(return_quantity AS INT64))                                AS Total_Return_Qty,
        STRING_AGG(DISTINCT item_description, ' | ' ORDER BY item_description) AS Return_Items,
        STRING_AGG(DISTINCT return_reason,    ' | ' ORDER BY return_reason)    AS Return_Reasons,
        STRING_AGG(DISTINCT sub_reason,       ' | ' ORDER BY sub_reason)       AS Return_Sub_Reasons,
        STRING_AGG(DISTINCT return_status,    ' | ' ORDER BY return_status)    AS Return_Statuses
    FROM `frido-429506.production.Clickpost_Returns_Exchange_Report`
    WHERE forward_order_id IS NOT NULL AND forward_order_id != ''
    GROUP BY forward_order_id
),
biz_hours AS (
    -- ESCALATION : 08:00–00:00, all 7 days = 57,600 sec/day
    -- WHATSAPP   : 10:00–19:00, all 7 days = 32,400 sec/day
    -- DEFAULT    : 10:00–19:00, Mon–Sat    = 32,400 sec/day
    SELECT
        id,
        CASE
            WHEN is_escalated = 'True'             THEN 'ESCALATION'
            WHEN source IN ('13','100','101','102') THEN 'WHATSAPP'
            ELSE                                        'DEFAULT'
        END AS sched,
        CASE WHEN is_escalated = 'True' THEN 57600 ELSE 32400 END AS full_day_secs,
        CASE WHEN is_escalated = 'True' OR source IN ('13','100','101','102') THEN TRUE ELSE FALSE END AS sunday_counts,
        CASE WHEN is_escalated = 'True' THEN 8 ELSE 10 END AS biz_start_h,
        is_escalated AS is_esc,
        created_at, stats_resolved_at, stats_first_responded_at
    FROM `frido-429506.Frido_BigQuery.Frido_freshdesk_tickets`
    QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY _sync_load_id DESC) = 1
),
biz_hours_calc AS (
    SELECT id, sched,
        -- RESOLUTION TIME (business hours)
        CASE WHEN stats_resolved_at IS NOT NULL AND created_at IS NOT NULL THEN (
            CAST((
                SELECT IF(sunday_counts, COUNT(*), COUNTIF(EXTRACT(DAYOFWEEK FROM d) != 1))
                FROM UNNEST(GENERATE_DATE_ARRAY(
                    DATE_ADD(DATE(TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', created_at), INTERVAL 330 MINUTE)), INTERVAL 1 DAY),
                    DATE_SUB(DATE(TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', stats_resolved_at), INTERVAL 330 MINUTE)), INTERVAL 1 DAY)
                )) d
            ) AS INT64) * full_day_secs
            + CASE WHEN NOT sunday_counts AND EXTRACT(DAYOFWEEK FROM TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', created_at), INTERVAL 330 MINUTE)) = 1 THEN 0
                   ELSE GREATEST(0, CAST(TIMESTAMP_DIFF(
                       CASE WHEN DATE(TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', stats_resolved_at), INTERVAL 330 MINUTE))
                                 = DATE(TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', created_at), INTERVAL 330 MINUTE))
                            THEN LEAST(TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', stats_resolved_at), INTERVAL 330 MINUTE),
                                       IF(is_esc='True', TIMESTAMP(DATE_ADD(DATE(TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', created_at), INTERVAL 330 MINUTE)), INTERVAL 1 DAY)),
                                                         TIMESTAMP(DATETIME(DATE(TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', created_at), INTERVAL 330 MINUTE)), TIME(19,0,0)))))
                            ELSE IF(is_esc='True', TIMESTAMP(DATE_ADD(DATE(TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', created_at), INTERVAL 330 MINUTE)), INTERVAL 1 DAY)),
                                                   TIMESTAMP(DATETIME(DATE(TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', created_at), INTERVAL 330 MINUTE)), TIME(19,0,0))))
                       END,
                       GREATEST(TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', created_at), INTERVAL 330 MINUTE),
                                TIMESTAMP(DATETIME(DATE(TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', created_at), INTERVAL 330 MINUTE)), TIME(biz_start_h,0,0)))),
                       SECOND) AS INT64))
              END
            + CASE WHEN DATE(TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', stats_resolved_at), INTERVAL 330 MINUTE))
                        = DATE(TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', created_at), INTERVAL 330 MINUTE)) THEN 0
                   WHEN NOT sunday_counts AND EXTRACT(DAYOFWEEK FROM TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', stats_resolved_at), INTERVAL 330 MINUTE)) = 1 THEN 0
                   ELSE GREATEST(0, CAST(TIMESTAMP_DIFF(
                       LEAST(TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', stats_resolved_at), INTERVAL 330 MINUTE),
                             IF(is_esc='True', TIMESTAMP(DATE_ADD(DATE(TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', stats_resolved_at), INTERVAL 330 MINUTE)), INTERVAL 1 DAY)),
                                               TIMESTAMP(DATETIME(DATE(TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', stats_resolved_at), INTERVAL 330 MINUTE)), TIME(19,0,0))))),
                       TIMESTAMP(DATETIME(DATE(TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', stats_resolved_at), INTERVAL 330 MINUTE)), TIME(biz_start_h,0,0))),
                       SECOND) AS INT64))
              END
        ) ELSE NULL END AS res_biz_secs,
        -- FIRST RESPONSE TIME (business hours)
        CASE WHEN stats_first_responded_at IS NOT NULL AND created_at IS NOT NULL THEN (
            CAST((
                SELECT IF(sunday_counts, COUNT(*), COUNTIF(EXTRACT(DAYOFWEEK FROM d) != 1))
                FROM UNNEST(GENERATE_DATE_ARRAY(
                    DATE_ADD(DATE(TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', created_at), INTERVAL 330 MINUTE)), INTERVAL 1 DAY),
                    DATE_SUB(DATE(TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', stats_first_responded_at), INTERVAL 330 MINUTE)), INTERVAL 1 DAY)
                )) d
            ) AS INT64) * full_day_secs
            + CASE WHEN NOT sunday_counts AND EXTRACT(DAYOFWEEK FROM TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', created_at), INTERVAL 330 MINUTE)) = 1 THEN 0
                   ELSE GREATEST(0, CAST(TIMESTAMP_DIFF(
                       CASE WHEN DATE(TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', stats_first_responded_at), INTERVAL 330 MINUTE))
                                 = DATE(TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', created_at), INTERVAL 330 MINUTE))
                            THEN LEAST(TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', stats_first_responded_at), INTERVAL 330 MINUTE),
                                       IF(is_esc='True', TIMESTAMP(DATE_ADD(DATE(TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', created_at), INTERVAL 330 MINUTE)), INTERVAL 1 DAY)),
                                                         TIMESTAMP(DATETIME(DATE(TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', created_at), INTERVAL 330 MINUTE)), TIME(19,0,0)))))
                            ELSE IF(is_esc='True', TIMESTAMP(DATE_ADD(DATE(TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', created_at), INTERVAL 330 MINUTE)), INTERVAL 1 DAY)),
                                                   TIMESTAMP(DATETIME(DATE(TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', created_at), INTERVAL 330 MINUTE)), TIME(19,0,0))))
                       END,
                       GREATEST(TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', created_at), INTERVAL 330 MINUTE),
                                TIMESTAMP(DATETIME(DATE(TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', created_at), INTERVAL 330 MINUTE)), TIME(biz_start_h,0,0)))),
                       SECOND) AS INT64))
              END
            + CASE WHEN DATE(TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', stats_first_responded_at), INTERVAL 330 MINUTE))
                        = DATE(TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', created_at), INTERVAL 330 MINUTE)) THEN 0
                   WHEN NOT sunday_counts AND EXTRACT(DAYOFWEEK FROM TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', stats_first_responded_at), INTERVAL 330 MINUTE)) = 1 THEN 0
                   ELSE GREATEST(0, CAST(TIMESTAMP_DIFF(
                       LEAST(TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', stats_first_responded_at), INTERVAL 330 MINUTE),
                             IF(is_esc='True', TIMESTAMP(DATE_ADD(DATE(TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', stats_first_responded_at), INTERVAL 330 MINUTE)), INTERVAL 1 DAY)),
                                               TIMESTAMP(DATETIME(DATE(TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', stats_first_responded_at), INTERVAL 330 MINUTE)), TIME(19,0,0))))),
                       TIMESTAMP(DATETIME(DATE(TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', stats_first_responded_at), INTERVAL 330 MINUTE)), TIME(biz_start_h,0,0))),
                       SECOND) AS INT64))
              END
        ) ELSE NULL END AS frt_biz_secs
    FROM biz_hours
)

SELECT
    t.id                                                AS Ticket_ID,
    t.subject                                           AS Subject,
    CASE t.status
        WHEN '2'  THEN 'Open'                    WHEN '3'  THEN 'Pending'
        WHEN '4'  THEN 'Resolved'                WHEN '5'  THEN 'Closed'
        WHEN '6'  THEN 'Waiting on Customer'     WHEN '7'  THEN 'Waiting on Third Party'
        WHEN '8'  THEN 'Internal Team Responded' WHEN '9'  THEN 'Waiting on Internal Team'
        WHEN '10' THEN 'Junk'                    WHEN '11' THEN 'Escalated'
        WHEN '12' THEN 'Escalated'               WHEN '13' THEN 'Spam'
        ELSE t.status
    END                                                 AS Status,
    CASE t.priority
        WHEN '1' THEN 'Low'  WHEN '2' THEN 'Medium'
        WHEN '3' THEN 'High' WHEN '4' THEN 'Urgent'
        ELSE t.priority
    END                                                 AS Priority,
    CASE t.source
        WHEN '1'   THEN 'Email'              WHEN '2'   THEN 'Portal'
        WHEN '3'   THEN 'Phone'              WHEN '7'   THEN 'Chat'
        WHEN '9'   THEN 'Feedback Widget'    WHEN '10'  THEN 'Outbound Email'
        WHEN '13'  THEN 'Whatsapp'           WHEN '14'  THEN 'Facebook'
        WHEN '15'  THEN 'Facebook Comment'   WHEN '16'  THEN 'Instagram Message'
        WHEN '17'  THEN 'Instagram Message'  WHEN '19'  THEN 'Facebook Message'
        WHEN '20'  THEN 'Facebook Comment'   WHEN '100' THEN 'Whatsapp'
        WHEN '101' THEN 'Whatsapp'           WHEN '102' THEN 'Whatsapp'
        WHEN '103' THEN 'Outbound Call'
        ELSE t.source
    END                                                 AS Source,
    t.type                                              AS Type,
    COALESCE(ag.contact_name, 'No Agent')               AS Agent_Name,
    COALESCE(grp.name, 'No Group')                      AS Group_Name,

    FORMAT_TIMESTAMP('%d-%m-%Y %H:%M', TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.created_at),               INTERVAL 330 MINUTE)) AS Created_Time,
    FORMAT_TIMESTAMP('%d-%m-%Y %H:%M', TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.stats_resolved_at),        INTERVAL 330 MINUTE)) AS Resolved_Time,
    FORMAT_TIMESTAMP('%d-%m-%Y %H:%M', TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.stats_closed_at),          INTERVAL 330 MINUTE)) AS Closed_Time,
    FORMAT_TIMESTAMP('%d-%m-%Y %H:%M', TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.updated_at),               INTERVAL 330 MINUTE)) AS Last_Update_Time,
    FORMAT_TIMESTAMP('%d-%m-%Y %H:%M', TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.due_by),                   INTERVAL 330 MINUTE)) AS Due_By_Time,
    FORMAT_TIMESTAMP('%d-%m-%Y %H:%M', TIMESTAMP_ADD(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', t.stats_first_responded_at), INTERVAL 330 MINUTE)) AS Initial_Response_Time,

    bh.sched                                            AS Biz_Hours_Schedule,
    CASE WHEN bh.res_biz_secs IS NOT NULL THEN
        FORMAT('%02d:%02d:%02d',
            CAST(FLOOR(bh.res_biz_secs / 3600) AS INT64),
            MOD(CAST(FLOOR(bh.res_biz_secs / 60) AS INT64), 60),
            MOD(bh.res_biz_secs, 60))
    ELSE '00:00:00' END                                 AS Resolution_Time_hrs,
    CASE WHEN bh.frt_biz_secs IS NOT NULL THEN
        FORMAT('%02d:%02d:%02d',
            CAST(FLOOR(bh.frt_biz_secs / 3600) AS INT64),
            MOD(CAST(FLOOR(bh.frt_biz_secs / 60) AS INT64), 60),
            MOD(bh.frt_biz_secs, 60))
    ELSE '00:00:00' END                                 AS First_Response_Time_hrs,
    CASE WHEN cv.Avg_Response_Time_hrs IS NOT NULL THEN
        FORMAT('%02d:%02d:%02d',
            CAST(FLOOR(cv.Avg_Response_Time_hrs) AS INT64),
            MOD(CAST(FLOOR(cv.Avg_Response_Time_hrs * 60) AS INT64), 60),
            MOD(CAST(FLOOR(cv.Avg_Response_Time_hrs * 3600) AS INT64), 60))
    ELSE NULL END                                       AS Average_Response_Time_hrs,

    CASE WHEN t.fr_escalated = 'True' OR t.nr_escalated = 'True' THEN 'SLA Violated' ELSE 'Within SLA'
    END                                                 AS SLA_Violated,
    t.is_escalated                                      AS Is_Escalated,

    CASE
        WHEN t.custom_fields_cf_order_id_new IS NULL                            THEN NULL
        WHEN t.custom_fields_cf_order_id_new IN ('NA', 'na')                    THEN NULL
        WHEN STARTS_WITH(t.custom_fields_cf_order_id_new, '#')                  THEN t.custom_fields_cf_order_id_new
        WHEN REGEXP_CONTAINS(t.custom_fields_cf_order_id_new, r'^MF')           THEN CONCAT('#', t.custom_fields_cf_order_id_new)
        ELSE t.custom_fields_cf_order_id_new
    END                                                 AS Order_ID,
    t.custom_fields_cf_order_status                     AS Order_Status,
    t.custom_fields_cf_payment_mode                     AS Payment_Mode,
    t.custom_fields_cf_disposition                      AS Disposition,
    t.custom_fields_cf_category_1                       AS Sub_Category,
    t.custom_fields_cf_category_2                       AS Sub_Category_2,
    t.custom_fields_cf_severity                         AS Severity,
    t.custom_fields_cf_escalation_required              AS Escalation_Required,
    REGEXP_REPLACE(t.custom_fields_cf_escalation_status, r"^'|'$", '')          AS Escalation_Status,
    t.custom_fields_cf_cxo_stage                        AS CXO_Stage,
    t.custom_fields_cf_reference_id                     AS Reference_ID_Return,
    t.custom_fields_cf_callback_due_date                AS Callback_Due_Date,
    t.custom_fields_cf_courier_partner                  AS Courier_Partner,
    t.custom_fields_cf_awb_tracking_number              AS AWB_Tracking_Number,
    CASE t.association_type
        WHEN '1' THEN 'Parent'  WHEN '2' THEN 'Child'
        WHEN '3' THEN 'Sibling' ELSE t.association_type
    END                                                 AS Association_Type,
    NULLIF(REGEXP_REPLACE(REGEXP_REPLACE(COALESCE(t.tags, ''), r'^\[|\]$', ''), r'"', ''), '') AS Tags,
    CASE
        WHEN t.source IN ('13','100','101','102')                                           THEN 'Whatsapp - WA_+917498476544'
        WHEN t.source IN ('14','15','17','18','19','20') AND t.source_info IN ('14','20')   THEN 'Facebook - Frido'
        WHEN t.source IN ('16','24') OR t.source_info = '16'                               THEN 'Instagram - myfrido'
        ELSE NULL
    END                                                 AS Source_Info,

    ac.Number_of_AWBs                                   AS Number_of_AWBs,
    cs.clickpost_unified_status                         AS Clickpost_Shipment_Status,
    cs.shipment_type                                    AS Shipment_Type,
    cs.reason_for_last_failed_delivery                  AS Reason_Failed_Delivery,
    cs.reason_for_last_failed_pickup                    AS Reason_Failed_Pickup,
    cs.out_for_delivery_attempts                        AS Delivery_Attempts,
    cs.out_for_pickup_attempts                          AS Pickup_Attempts,

    cr.Return_AWB_Count                                 AS Return_AWB_Count,
    cr.Total_Return_Qty                                 AS Return_Item_Count,
    cr.Return_Items                                     AS Return_Item_Description,
    cr.Return_Reasons                                   AS Return_Reason,
    cr.Return_Sub_Reasons                               AS Return_Sub_Reason,
    cr.Return_Statuses                                  AS Return_Status,

    COALESCE(c.name, t.requester_name)                  AS Contact_Name,
    COALESCE(c.email, t.requester_email)                AS Contact_Email,
    REGEXP_REPLACE(COALESCE(c.mobile, t.requester_mobile), r'^\+', '')          AS Contact_Mobile,
    REGEXP_REPLACE(COALESCE(c.phone, t.requester_phone), r'^\+', '')            AS Contact_Work_Phone,
    NULLIF(REGEXP_REPLACE(REGEXP_REPLACE(COALESCE(c.other_phone_numbers, ''), r'^\[|\]$', ''), r'"', ''), '') AS Other_Phone_Numbers,
    c.job_title                                         AS Contact_Title,
    c.time_zone                                         AS Contact_Timezone,
    c.language                                          AS Contact_Language,
    c.unique_external_id                                AS Unique_External_ID,
    c.facebook_id                                       AS Facebook_ID,
    c.twitter_id                                        AS Twitter_ID,
    t.requester_id                                      AS Contact_ID,
    t.requester_contact_type                            AS Contact_Type,
    t.custom_fields_cf_customer_name                    AS Customer_Name,

    COALESCE(NULLIF(iag.contact_name, ''), 'No Agent')  AS Internal_Agent,
    COALESCE(NULLIF(igrp.name, ''), 'No Group')         AS Internal_Group,

    cv.Customer_Channel                                 AS Customer_Channel,
    COALESCE(cv.Total_Conversations, 0)                 AS Total_Conversations,
    COALESCE(cv.Agent_Replies, 0)                       AS Agent_Replies,
    COALESCE(cv.Customer_Replies, 0)                    AS Customer_Replies,
    FORMAT_TIMESTAMP('%d-%m-%Y %H:%M', TIMESTAMP_ADD(cv.last_conv_ts, INTERVAL 330 MINUTE)) AS Last_Conversation_Time,
    cv.Last_Message_text                                AS Last_Message,
    cv.Last_Message_by                                  AS Last_Message_By

FROM latest_tickets t
LEFT JOIN latest_contacts c     ON t.requester_id = c.id
LEFT JOIN `frido-429506.Frido_BigQuery.Frido_freshdesk_agents` ag    ON t.responder_id      = ag.id
LEFT JOIN `frido-429506.Frido_BigQuery.Frido_freshdesk_groups` grp   ON t.group_id          = grp.id
LEFT JOIN `frido-429506.Frido_BigQuery.Frido_freshdesk_agents` iag   ON t.internal_agent_id = iag.id
LEFT JOIN `frido-429506.Frido_BigQuery.Frido_freshdesk_groups` igrp  ON t.internal_group_id = igrp.id
LEFT JOIN conv_stats cv         ON t.id = CAST(cv.ticket_id AS STRING)
LEFT JOIN biz_hours_calc bh     ON t.id = bh.id
LEFT JOIN clickpost_shipment cs ON t.custom_fields_cf_awb_tracking_number = cs.awb
LEFT JOIN awb_counts ac ON (
    CASE
        WHEN t.custom_fields_cf_order_id_new IS NULL                            THEN NULL
        WHEN t.custom_fields_cf_order_id_new IN ('NA','na')                     THEN NULL
        WHEN STARTS_WITH(t.custom_fields_cf_order_id_new, '#')                  THEN t.custom_fields_cf_order_id_new
        WHEN REGEXP_CONTAINS(t.custom_fields_cf_order_id_new, r'^MF')           THEN CONCAT('#', t.custom_fields_cf_order_id_new)
        ELSE t.custom_fields_cf_order_id_new
    END = ac.order_id
)
LEFT JOIN clickpost_returns cr ON (
    CASE
        WHEN t.custom_fields_cf_order_id_new IS NULL                            THEN NULL
        WHEN t.custom_fields_cf_order_id_new IN ('NA','na')                     THEN NULL
        WHEN STARTS_WITH(t.custom_fields_cf_order_id_new, '#')                  THEN t.custom_fields_cf_order_id_new
        WHEN REGEXP_CONTAINS(t.custom_fields_cf_order_id_new, r'^MF')           THEN CONCAT('#', t.custom_fields_cf_order_id_new)
        ELSE t.custom_fields_cf_order_id_new
    END = cr.forward_order_id
)
ORDER BY t.id
