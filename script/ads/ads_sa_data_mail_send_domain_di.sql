-- 总共依赖1张表
-- dwd(1张):
-- 1:sahm_dwd.dwd_mkt_email_send_record_di

-- 邮件发送按域名统计
DROP TABLE IF EXISTS tmp_sahm_ads.ads_sa_data_mail_send_domain_di_tmp;
CREATE TABLE tmp_sahm_ads.ads_sa_data_mail_send_domain_di_tmp STORED AS PARQUET AS
SELECT send_date
     , email_domain_type
     , send_cnt
     , send_success_cnt
     , send_success_cnt / send_cnt AS send_success_rate
     , open_cnt
     , open_cnt / send_success_cnt AS open_rate
     , click_cnt
     , click_cnt / open_cnt        AS click_rate
     , send_date                   AS ds
FROM (SELECT send_date
           , email_domain_type
           , COUNT(id)                                AS send_cnt
           , COUNT(IF(status IN (3, 4, 5), id, NULL)) AS send_success_cnt
           , COUNT(IF(status = 4, id, NULL))          AS open_cnt
           , COUNT(IF(status = 5, id, NULL))          AS click_cnt
      FROM (SELECT id
                 , SUBSTR(send_time, 1, 10)             AS send_date
                 , status --发送状态[0:初始化,1:调用成功,2:调用失败,3:已送达,4:已打开,5:已点击,6:退信,7:垃圾举报,8:未送达]
                 , default.sahm_decrypt_platform(email) AS email
                 , (CASE LOWER(SPLIT(SPLIT(default.sahm_decrypt_platform(email), '@')[1], '\\.')[0])
                        WHEN 'gmail'   THEN 'Gmail'
                        WHEN 'outlook' THEN 'Outlook'
                        WHEN 'hotmail' THEN 'Hotmail'
                        WHEN 'yahoo'   THEN 'Yahoo'
                        WHEN 'icloud'  THEN 'Icloud'
                                       ELSE '其他'
                    END
              )                                         AS email_domain_type
            FROM sahm_dwd.dwd_mkt_email_send_record_di
            WHERE ds >= '${start_date}'
              AND ds <= '${end_date}') t1
      GROUP BY send_date, email_domain_type) t2;

INSERT OVERWRITE TABLE sahm_ads.ads_sa_data_mail_send_domain_di PARTITION (ds)
SELECT send_date         -- 发送日期
     , email_domain_type -- 邮箱域名类型：【Gmail,Outlook,Hotmail,Yahoo,Icloud,其他】
     , send_cnt          -- 发送量
     , send_success_cnt  -- 发送成功量
     , send_success_rate -- 发送成功率
     , open_cnt          -- 打开量
     , open_rate         -- 打开率
     , click_cnt         -- 点击量
     , click_rate        -- 点击率
     , ds                -- 分区日期（发送日期）
FROM tmp_sahm_ads.ads_sa_data_mail_send_domain_di_tmp;