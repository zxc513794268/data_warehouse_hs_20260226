-- 总共依赖1张表
-- dwd(1张):
-- 1:sahm_dwd.dwd_sa_chn_msg_sms_send_record_di

-- 短信发送质量
DROP TABLE IF EXISTS tmp_sahm_ads.ads_sa_data_sms_send_quality_di_tmp;
CREATE TABLE tmp_sahm_ads.ads_sa_data_sms_send_quality_di_tmp STORED AS PARQUET AS
SELECT send_date
     , country_code
     , gateway
--            10:BAB; 20:Deewan;30: Infinito； 40:Plivo; 70:阅信; 90:梦网
     , (CASE gateway
            WHEN 10 THEN 'BAB'
            WHEN 20 THEN 'Deewan'
            WHEN 30 THEN 'Infinito'
            WHEN 40 THEN 'Plivo'
            WHEN 50 THEN 'Connect'
            WHEN 70 THEN '阅信'
            WHEN 90 THEN '梦网'
        END)                                     AS gateway_name
     , notice_send_cnt
     , notice_send_success_cnt
     , notice_submit_success_cnt
     , notice_send_success_cnt / notice_send_cnt AS notice_send_success_rate
     , market_send_cnt
     , market_send_success_cnt
     , market_submit_success_cnt
     , market_send_success_cnt / market_send_cnt AS market_send_success_rate
     , send_date                                 AS ds
FROM (SELECT send_date
           , country_code
           , gateway
           , COUNT(IF(msg_type IN (1, 3), send_id, NULL))                     AS notice_send_cnt
           , COUNT(IF(msg_type IN (1, 3) AND send_status = 2, send_id, NULL)) AS notice_send_success_cnt
           , COUNT(IF(msg_type IN (1, 3) AND send_status = 1, send_id, NULL)) AS notice_submit_success_cnt
           , COUNT(IF(msg_type = 2, send_id, NULL))                           AS market_send_cnt
           , COUNT(IF(msg_type = 2 AND send_status = 2, send_id, NULL))       AS market_send_success_cnt
           , COUNT(IF(msg_type = 2 AND send_status = 1, send_id, NULL))       AS market_submit_success_cnt
      FROM (SELECT id                       AS send_id
                 , send_status --发送状态[0:提交失败; 1:提交成功; 2:发送成功; 3:初始化; 4:发送失败]
                 , SUBSTR(send_date, 1, 10) AS send_date
                 , msg_type    --短信类型[1:系统通知,2:营销短信,3:验证码]
                 , country_code
                 , gateway     --短信网关标识  [10:BAB; 20:Deewan;30: Infinito； 40:Plivo; 70:阅信; 90:梦网]
                 , ds
            FROM sahm_dwd.dwd_sa_chn_msg_sms_send_record_di
            WHERE ds >= '${start_date}'
              AND ds <= '${end_date}'
              AND msg_type IN (1, 2, 3)) t1
      GROUP BY send_date, country_code, gateway) t2;

INSERT OVERWRITE TABLE sahm_ads.ads_sa_data_sms_send_quality_di PARTITION (ds)
SELECT send_date                 -- 发送日期
     , country_code              -- 国家代码
     , gateway                   -- 短信网关标识  [10:BAB; 20:Deewan;30: Infinito； 40:Plivo; 70:阅信; 90:梦网]
     , gateway_name              -- 网关名称(供应商)
     , notice_send_cnt           -- 通知发送总数
     , notice_send_success_cnt   -- 通知发送成功数
     , notice_submit_success_cnt -- 通知提交成功数
     , notice_send_success_rate  -- 通知发送成功率
     , market_send_cnt           -- 营销发送总数
     , market_send_success_cnt   -- 营销发送成功数
     , market_submit_success_cnt -- 营销提交成功数
     , market_send_success_rate  -- 营销发送成功率
     , ds                        -- 分区日期（发送日期）
FROM tmp_sahm_ads.ads_sa_data_sms_send_quality_di_tmp;