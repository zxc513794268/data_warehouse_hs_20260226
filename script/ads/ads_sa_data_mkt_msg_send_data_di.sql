/*
@author:   junpeng.quan
@time:     2025/2/25 17:47
@version:  1.0.0
@desc:     营销推送看板-触达数据
@modify:
dwd_sa_chn_msg_event_log_di
dwd_mkt_event_msg_conf_df
dwd_sa_chn_send_msg_task_di
*/

INSERT OVERWRITE TABLE sahm_ads.ads_sa_data_mkt_msg_send_data_di PARTITION (ds)
SELECT smt.init_date
     , smt.comm_type
     , smt.comm_sub_type
     , smt.biz_type
     , emc.msg_template_id AS msg_template_id
     , NULL                AS msg_task_id
     , emc.plan_name       AS task_name
     , smt.send_option
     , smt.total_count
     , smt.success_count
     , smt.status
     , smt.do_send_time
     , smt.created_date
     , smt.updated_date
     , smt.source_table_name
     , smt.ds
FROM (
         SELECT DATE_FORMAT(do_send_time, 'yyyy-MM-dd') AS init_date
              , comm_type
              , comm_sub_type
              , biz_type
              , send_option
              , total_count
              , success_count
              , status
              , do_send_time
              , created_date
              , updated_date
              , 'msg_event_log'                         AS source_table_name
              , DATE_FORMAT(do_send_time, 'yyyy-MM-dd') AS ds
         FROM sahm_dwd.dwd_sa_chn_msg_event_log_di
         WHERE ds BETWEEN DATE_FORMAT(DATE_SUB('${start_date}', 7), 'yyyy-MM-dd') AND '${end_date}'
           AND biz_type IN (121, 71, 72, 73, 74, 75, 76, 77, 78, 79)
     ) smt
LEFT JOIN
(
    SELECT comm_type
         , biz_type
         , plan_name
         , msg_template_id
    FROM sahm_dwd.dwd_mkt_event_msg_conf_df
    WHERE status <> 0
) emc
ON smt.comm_type = IF(emc.comm_type = 3, 2, emc.comm_type) AND smt.biz_type = emc.biz_type
WHERE smt.ds BETWEEN '${start_date}' AND '${end_date}'
UNION ALL
SELECT init_date
     , comm_type
     , comm_sub_type
     , biz_type
     , msg_template_id
     , msg_task_id
     , task_name
     , send_option
     , total_count
     , success_count
     , status
     , do_send_time
     , created_date
     , updated_date
     , source_table_name
     , ds
FROM (
         SELECT DATE_FORMAT(do_send_time, 'yyyy-MM-dd') AS init_date
              , comm_type
              , comm_sub_type
              , 1                                       AS biz_type
              , msg_template_id
              , id                                      AS msg_task_id
              , task_name
              , send_option
              , total_count
              , success_count
              , status
              , do_send_time
              , created_date
              , updated_date
              , 'send_msg_task'                         AS source_table_name
              , DATE_FORMAT(do_send_time, 'yyyy-MM-dd') AS ds
         FROM sahm_dwd.dwd_sa_chn_send_msg_task_di
         WHERE ds BETWEEN DATE_FORMAT(DATE_SUB('${start_date}', 7), 'yyyy-MM-dd') AND '${end_date}'
           AND send_option = 2
     )
WHERE ds BETWEEN '${start_date}' AND '${end_date}';