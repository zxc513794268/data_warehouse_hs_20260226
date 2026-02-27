/*
@author:   junpeng.quan
@time:     2025/2/25 17:46
@version:  1.0.0
@desc:     沙特data-触达数据
@modify:
dwd_sa_chn_email_message_di
dwd_mkt_email_send_record_di
dwd_sa_chn_sms_message_di
dwd_sa_chn_msg_sms_send_record_di
dwd_sa_chn_push_message_di
dwd_sa_chn_message_receipt_di
dwd_sa_chn_internal_message_di
dwd_sas_trd_sensors_event_data_di
dwd_sa_chn_send_msg_task_di
dwd_mkt_event_msg_conf_df
dwd_sas_trd_member_oper_log_di
dws_sas_pub_user_first_data_df
dws_sas_trd_client_asset_jour_inf_di
dws_sas_trd_client_success_entrust_di
*/

-- 邮件推送数据
DROP VIEW IF EXISTS email_send_data;

CREATE TEMPORARY VIEW email_send_data AS
SELECT em.init_date
     , em.member_id
     , em.biz_type
     , em.msg_task_id
     , em.push_time
     , esr.delivery_date
     , esr.open_date
     , em.event_log_id
FROM (
         SELECT member_id
              , biz_type
              , event_log_id
              , msg_task_id
              , SUBSTR(created_date, 1, 10) AS init_date
              , SUBSTR(created_date, 1, 19) AS push_time
         FROM sahm_dwd.dwd_sa_chn_email_message_di
         WHERE ds BETWEEN DATE_FORMAT(DATE_SUB('${start_date}', 15), 'yyyy-MM-dd') AND '${end_date}'
           AND status <> 0 -- 已删除
     ) em
LEFT JOIN
(
    SELECT relate_id
         , MIN(SUBSTR(GET_JSON_OBJECT(feature, '$.Delivery'), 1, 10)) AS delivery_date
         , MIN(SUBSTR(GET_JSON_OBJECT(feature, '$.Open'), 1, 10))     AS open_date
    FROM sahm_dwd.dwd_mkt_email_send_record_di
    WHERE ds BETWEEN DATE_FORMAT(DATE_SUB('${start_date}', 15), 'yyyy-MM-dd') AND '${end_date}'
      AND SUBSTR(GET_JSON_OBJECT(feature, '$.Delivery'), 1, 10) IS NOT NULL
    GROUP BY relate_id
) esr
ON `if`(em.biz_type = 1, em.msg_task_id, em.event_log_id) = esr.relate_id
WHERE em.init_date BETWEEN DATE_FORMAT(DATE_SUB('${start_date}', 10), 'yyyy-MM-dd') AND '${end_date}'
;

-- 短信推送数据
DROP VIEW IF EXISTS sms_send_data;

CREATE TEMPORARY VIEW sms_send_data AS
SELECT sm.init_date
     , sm.member_id
     , sm.biz_type
     , sm.msg_task_id
     , sm.push_time
     , ssr.delivery_date
     , sm.event_log_id
FROM (
         SELECT member_id
              , biz_type
              , event_log_id
              , msg_task_id
              , SUBSTR(created_date, 1, 10) AS init_date
              , SUBSTR(created_date, 1, 19) AS push_time
         FROM sahm_dwd.dwd_sa_chn_sms_message_di
         WHERE ds BETWEEN DATE_FORMAT(DATE_SUB('${start_date}', 15), 'yyyy-MM-dd') AND '${end_date}'
           AND status <> 0
     ) sm
LEFT JOIN
(
    SELECT relate_id
         , MIN(SUBSTR(send_date, 1, 10)) AS delivery_date
    FROM sahm_dwd.dwd_sa_chn_msg_sms_send_record_di
    WHERE ds BETWEEN DATE_FORMAT(DATE_SUB('${start_date}', 15), 'yyyy-MM-dd') AND '${end_date}'
      AND send_status = 2
    GROUP BY relate_id
) ssr
ON `if`(sm.biz_type = 1, sm.msg_task_id, sm.event_log_id) = ssr.relate_id
WHERE sm.init_date BETWEEN DATE_FORMAT(DATE_SUB('${start_date}', 10), 'yyyy-MM-dd') AND '${end_date}'
;

-- push推送数据
DROP VIEW IF EXISTS push_send_data;

CREATE TEMPORARY VIEW push_send_data AS
SELECT SUBSTR(pm.push_time, 1, 10) AS init_date
     , pm.member_id
     , pm.biz_type
     , pm.msg_task_id
     , pm.push_time
     , mr.delivery_date
     , mr.open_date
     , pm.event_log_id
FROM (
         SELECT member_id
              , biz_type
              , event_log_id
              , msg_task_id
              , SUBSTR(send_time, 1, 19) AS push_time
         FROM sahm_dwd.dwd_sa_chn_push_message_di
         WHERE ds BETWEEN DATE_FORMAT(DATE_SUB('${start_date}', 15), 'yyyy-MM-dd') AND '${end_date}'
           AND status <> 0
     ) pm
LEFT JOIN
(
    SELECT biz_id
         , SUBSTR(MIN(IF(receipt_status = 1, created_date, NULL)), 1, 10) AS delivery_date
         , SUBSTR(MIN(IF(receipt_status = 3, created_date, NULL)), 1, 10) AS open_date
    FROM sahm_dwd.dwd_sa_chn_message_receipt_di
    WHERE ds BETWEEN DATE_FORMAT(DATE_SUB('${start_date}', 15), 'yyyy-MM-dd') AND '${end_date}'
      AND receipt_status IN (1, 3) -- 1-送达, 3-点击
    GROUP BY biz_id
) mr
ON pm.event_log_id = mr.biz_id
WHERE SUBSTR(pm.push_time, 1, 10) BETWEEN DATE_FORMAT(DATE_SUB('${start_date}', 10), 'yyyy-MM-dd') AND '${end_date}'
;

-- 站内信推送数据
DROP VIEW IF EXISTS internal_message_send_data;

CREATE TEMPORARY VIEW internal_message_send_data AS
SELECT im.init_date
     , im.member_id
     , im.biz_type
     , im.msg_task_id
     , im.push_time
     , se.open_date
     , im.event_log_id
FROM (
         SELECT SUBSTR(publish_time, 1, 10) AS init_date
              , member_id
              , biz_type
              , msg_task_id
              , SUBSTR(publish_time, 1, 19) AS push_time
              , event_log_id
         FROM sahm_dwd.dwd_sa_chn_internal_message_di
         WHERE ds BETWEEN DATE_FORMAT(DATE_SUB('${start_date}', 15), 'yyyy-MM-dd') AND '${end_date}'
           AND status = 1
     ) im
LEFT JOIN
(
    SELECT distinct_id
         , GET_JSON_OBJECT(event_json, '$.article_id') AS article_id
         , MIN(SUBSTR(event_date, 1, 10))              AS open_date
    FROM sahm_dwd.dwd_sas_trd_sensors_event_data_di
    WHERE ds BETWEEN DATE_FORMAT(DATE_SUB('${start_date}', 15), 'yyyy-MM-dd') AND '${end_date}'
      AND event_name = 'MessageCenter_Details_Click'
    GROUP BY distinct_id
           , GET_JSON_OBJECT(event_json, '$.article_id')
) se
ON im.member_id = se.distinct_id AND im.msg_task_id = se.article_id
WHERE im.init_date BETWEEN DATE_FORMAT(DATE_SUB('${start_date}', 10), 'yyyy-MM-dd') AND '${end_date}'
;

-- 推送消息汇总
DROP VIEW IF EXISTS push_all_data;

CREATE TEMPORARY VIEW push_all_data AS
SELECT pa.init_date
     , pa.member_id
     , pa.biz_type
     , pa.delivery_date
     , pa.open_date
     , pa.push_time
     , pa.msg_task_id
     , COALESCE(smt.comm_type, emc.comm_type)             AS comm_type
     , COALESCE(smt.msg_template_id, emc.msg_template_id) AS msg_template_id
     , COALESCE(smt.task_name, emc.plan_name)             AS task_name
FROM (
         SELECT init_date
              , member_id
              , biz_type
              , msg_task_id
              , push_time
              , delivery_date
              , open_date
              , event_log_id
         FROM email_send_data
         UNION ALL
         SELECT init_date
              , member_id
              , biz_type
              , msg_task_id
              , push_time
              , delivery_date
              , NULL AS open_date
              , event_log_id
         FROM sms_send_data
         UNION ALL
         SELECT init_date
              , member_id
              , biz_type
              , msg_task_id
              , push_time
              , delivery_date
              , open_date
              , event_log_id
         FROM push_send_data
         UNION ALL
         SELECT init_date
              , member_id
              , biz_type
              , msg_task_id
              , push_time
              , init_date AS delivery_date
              , open_date
              , event_log_id
         FROM internal_message_send_data
     ) pa
LEFT JOIN
(
    --     人工推送消息
    SELECT id
         , comm_type
         , task_name
         , msg_template_id
         , comm_type
    FROM sahm_dwd.dwd_sa_chn_send_msg_task_di
    WHERE ds BETWEEN DATE_FORMAT(DATE_SUB('${start_date}', 10), 'yyyy-MM-dd') AND '${end_date}'
      AND status <> 0
      AND send_option = 2 -- 营销类消息
) smt
ON pa.msg_task_id = smt.id AND pa.biz_type = 1
LEFT JOIN (
              --               自动推送消息
              SELECT id
                   , event_msg_conf_id
              FROM sahm_dwd.dwd_sa_chn_msg_event_log_di
              WHERE ds BETWEEN DATE_FORMAT(DATE_SUB('${start_date}', 10), 'yyyy-MM-dd') AND '${end_date}'
                AND status <> 0
                AND send_option = 2 -- 营销类消息
          ) mel
ON pa.event_log_id = mel.id AND pa.biz_type <> 1
LEFT JOIN
(
    SELECT id
         , plan_name
         , msg_template_id
         , comm_type
    FROM sahm_dwd.dwd_mkt_event_msg_conf_df
    WHERE status <> 0
) emc
ON mel.event_msg_conf_id = emc.id
WHERE smt.id IS NOT NULL
   OR mel.id IS NOT NULL;

-- 推送后app首次登录数据
DROP VIEW IF EXISTS login_date_data;

CREATE TEMPORARY VIEW login_date_data AS
SELECT p.init_date
     , p.member_id
     , p.msg_template_id
     , p.biz_type
     , p.task_name
     , p.comm_type
     , p.push_time
     , p.msg_task_id
     , p.open_date
     , SUBSTR(MIN(mol.created_date), 1, 10) AS login_date
     , p.delivery_date
FROM push_all_data p
LEFT JOIN
(
    SELECT member_id
         , SUBSTR(created_date, 1, 19) AS created_date
    FROM sahm_dwd.dwd_sas_trd_member_oper_log_di
    WHERE ds BETWEEN '${start_date}' AND DATE_FORMAT(DATE_ADD('${end_date}', 10), 'yyyy-MM-dd')
      AND oper_type IN (0, 1, 38) -- 登录
      AND sell_client IN (1, 2) -- app端
) mol
ON p.member_id = mol.member_id AND p.push_time <= mol.created_date
GROUP BY p.init_date
       , p.member_id
       , p.msg_template_id
       , p.biz_type
       , p.task_name
       , p.comm_type
       , p.push_time
       , p.msg_task_id
       , p.open_date
       , p.delivery_date;


-- 推送后首次开户数据补充
DROP VIEW IF EXISTS open_account_data;

CREATE TEMPORARY VIEW open_account_data AS
SELECT l.init_date
     , l.member_id
     , l.msg_template_id
     , l.biz_type
     , l.task_name
     , l.comm_type
     , l.push_time
     , l.open_date
     , l.login_date
     , l.msg_task_id
     , mol.open_sa_account_date
     , mol.open_us_account_date
     , l.delivery_date
FROM login_date_data l
LEFT JOIN
(
    SELECT member_id
         , account_date_sa AS open_sa_account_date
         , account_date_us AS open_us_account_date
    FROM sahm_dws.dws_sas_pub_user_first_data_df
    WHERE open_date IS NOT NULL
) mol
ON l.member_id = mol.member_id;


-- 推送后首次入资数据补充
DROP VIEW IF EXISTS first_asset_in_data;

CREATE TEMPORARY VIEW first_asset_in_data AS
SELECT oa.init_date
     , oa.member_id
     , oa.msg_template_id
     , oa.biz_type
     , oa.task_name
     , oa.comm_type
     , oa.push_time
     , oa.open_date
     , oa.login_date
     , oa.msg_task_id
     , oa.open_sa_account_date
     , oa.open_us_account_date
     , SUBSTR(MIN(aj.occur_time), 1, 10) AS first_asset_in_date
     , oa.delivery_date
FROM open_account_data oa
LEFT JOIN
(
    SELECT member_id
         , SUBSTR(occur_time, 1, 19) AS occur_time
    FROM sahm_dws.dws_sas_trd_client_asset_jour_inf_di
    WHERE ds = '${end_date}'
      AND business_type IN (1, 3)
      AND SUBSTR(occur_time, 1, 10) >= DATE_FORMAT(DATE_SUB('${start_date}', 15), 'yyyy-MM-dd')
) aj
ON oa.member_id = aj.member_id AND oa.push_time <= aj.occur_time
GROUP BY oa.init_date
       , oa.member_id
       , oa.msg_template_id
       , oa.biz_type
       , oa.task_name
       , oa.comm_type
       , oa.push_time
       , oa.open_date
       , oa.login_date
       , oa.msg_task_id
       , oa.open_sa_account_date
       , oa.open_us_account_date
       , oa.delivery_date
;

-- 插入数据
INSERT OVERWRITE TABLE sahm_ads.ads_sa_data_mkt_push_detail_data_di PARTITION (ds)
SELECT fa.init_date
     , fa.member_id
     , fa.msg_task_id
     , fa.msg_template_id
     , fa.biz_type
     , fa.task_name
     , fa.comm_type
     , fa.delivery_date
     , fa.open_date
     , fa.login_date
     , fa.open_sa_account_date
     , fa.open_us_account_date
     , fa.first_asset_in_date
     , SUBSTR(MIN(td.transact_time), 1, 10) AS first_trade_date
     , 'system'                             AS created_by
     , 'system'                             AS updated_by
     , CURRENT_TIMESTAMP()                  AS created_time
     , CURRENT_TIMESTAMP()                  AS updated_time
     , fa.init_date                         AS ds
FROM first_asset_in_data fa
LEFT JOIN
(
    SELECT member_id
         , SUBSTR(transact_time, 1, 19) AS transact_time
    FROM sahm_dws.dws_sas_trd_client_success_entrust_di
    WHERE ds BETWEEN '${start_date}' AND DATE_FORMAT(DATE_ADD('${end_date}', 10), 'yyyy-MM-dd')
      AND status IN (1, 5)
) td
ON fa.member_id = td.member_id AND fa.push_time <= td.transact_time
GROUP BY fa.init_date
       , fa.member_id
       , fa.msg_template_id
       , fa.biz_type
       , fa.task_name
       , fa.comm_type
       , fa.open_date
       , fa.login_date
       , fa.open_sa_account_date
       , fa.open_us_account_date
       , fa.first_asset_in_date
       , fa.msg_task_id
       , fa.delivery_date;