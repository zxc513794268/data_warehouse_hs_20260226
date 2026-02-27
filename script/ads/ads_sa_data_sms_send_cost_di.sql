-- 总共依赖4张表
-- dwd(4张):
-- 1:sahm_dwd.dwd_sa_chn_msg_sms_send_record_di
-- 2:sahm_dwd.dwd_sa_chn_sms_message_di
-- 3:sahm_dwd.dwd_var_msg_biz_type_df
-- 4:sahm_dwd.dwd_var_msg_biz_category_df

-- 短信发送成本
DROP TABLE IF EXISTS tmp_sahm_ads.ads_sa_data_sms_send_cost_di_tmp_detail;
CREATE TABLE tmp_sahm_ads.ads_sa_data_sms_send_cost_di_tmp_detail STORED AS PARQUET AS
SELECT t1.id
     , send_date
     , msg_type
     , biz_type
     , t_type.category_id
     , t_category.name_en
     , IF(msg_type = 3, 'Verification code', t_category.name_en)       AS biz_type_en
     , IF(msg_type = 3, 'Verification code', t_type.description)       AS msg_scene -- 消息场景
     , COALESCE(t1.paid_count, 0)                                      AS paid_cnt
     , gateway
     , (CASE gateway WHEN 20 THEN 0.035 WHEN 30 THEN 0.031 when 50 then 0.0305 ELSE 0 END) AS sms_price
FROM (SELECT rcd.id
           , SUBSTR(rcd.send_date, 1, 10)                    AS send_date
           , rcd.paid_count
           , rcd.gateway  --短信网关标识  [10:BAB; 20:Deewan;30: Infinito； 40:Plivo; 70:阅信; 90:梦网]
           , rcd.msg_type --短信类型[1:系统通知,2:营销短信,3:验证码]
           , COALESCE(msg_event.biz_type, msg_task.biz_type) AS biz_type
      FROM sahm_dwd.dwd_sa_chn_msg_sms_send_record_di rcd
               LEFT JOIN (SELECT event_log_id, MAX(biz_type) AS biz_type
                          FROM sahm_dwd.dwd_sa_chn_sms_message_di
                          WHERE ds >= DATE_SUB('${start_date}', 1)
                            AND ds <= DATE_ADD('${end_date}', 1)
                          GROUP BY event_log_id) msg_event
                         ON rcd.relate_id = msg_event.event_log_id
               LEFT JOIN (SELECT msg_task_id, MAX(biz_type) AS biz_type
                          FROM sahm_dwd.dwd_sa_chn_sms_message_di
                          WHERE ds >= DATE_SUB('${start_date}', 1)
                            AND ds <= DATE_ADD('${end_date}', 1)
                          GROUP BY msg_task_id) msg_task
                         ON rcd.relate_id = msg_task.msg_task_id
      WHERE rcd.ds >= '${start_date}'
        AND rcd.ds <= '${end_date}') t1
         LEFT JOIN sahm_dwd.dwd_var_msg_biz_type_df t_type
                   ON t1.biz_type = t_type.id
         LEFT JOIN sahm_dwd.dwd_var_msg_biz_category_df t_category
                   ON t_type.category_id = t_category.id;

-- 短信发送成本-临时表
DROP TABLE IF EXISTS tmp_sahm_ads.ads_sa_data_sms_send_cost_di_tmp;
CREATE TABLE tmp_sahm_ads.ads_sa_data_sms_send_cost_di_tmp STORED AS PARQUET AS
SELECT send_date
     , biz_type_en
     , msg_scene
     , send_cnt
     , paid_cnt
     , send_cnt / paid_cnt AS paid_cnt_avg
     , cost
     , send_date           AS ds
FROM (SELECT send_date
           , biz_type_en
           , msg_scene
           , COUNT(id)                 AS send_cnt
           , SUM(paid_cnt)             AS paid_cnt
           , SUM(sms_price * paid_cnt) AS cost
      FROM tmp_sahm_ads.ads_sa_data_sms_send_cost_di_tmp_detail
      GROUP BY send_date, biz_type_en, msg_scene) t1;


INSERT OVERWRITE TABLE sahm_ads.ads_sa_data_sms_send_cost_di PARTITION (ds)
SELECT send_date    -- 发送日期
     , biz_type_en  -- 业务类型英文名
     , msg_scene    -- 消息场景
     , send_cnt     -- 发送条数
     , paid_cnt     -- 计费条数
     , paid_cnt_avg -- 平均计费数
     , cost         -- 短信成本
     , ds           -- 分区日期（发送日期）
FROM tmp_sahm_ads.ads_sa_data_sms_send_cost_di_tmp;