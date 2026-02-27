-- 总共依赖4张表
-- dwd(4张):
-- 1:sahm_dwd.dwd_mkt_email_send_record_di
-- 2:sahm_dwd.dwd_var_msg_biz_type_df
-- 3:sahm_dwd.dwd_sa_chn_send_msg_task_di
-- 4:sahm_dwd.dwd_var_msg_biz_category_df

-- 邮件发送按业务属性统计-明细
DROP TABLE IF EXISTS tmp_sahm_ads.ads_sa_data_mail_send_category_type_di_tmp_detail;
CREATE TABLE tmp_sahm_ads.ads_sa_data_mail_send_category_type_di_tmp_detail STORED AS PARQUET AS
SELECT t1.send_id
     , biz_type
     , IF(biz_type == '-1', biz_type, t_category.type) AS category_type --业务属性[1.营销、2.通知、3.资讯、4.结单、5.客服] -1:验证码
     , category_id_t_type
     , features
     , category_id_features
     , category_id
     , send_date
     , send_status
FROM (SELECT send_id
           , t1.biz_type
           , task.features
           , t_type.category_id                                                                   AS category_id_t_type
           , GET_JSON_OBJECT(task.features, '$.categoryId')                                       AS category_id_features
           , IF(biz_type = 1, GET_JSON_OBJECT(task.features, '$.categoryId'), t_type.category_id) AS category_id
           , send_date
           , send_status
      FROM (SELECT id                       AS send_id
                 , relate_id
                 , biz_type
                 , SUBSTR(send_time, 1, 10) AS send_date
                 , status                   AS send_status--发送状态[0:初始化,1:调用成功,2:调用失败,3:已送达,4:已打开,5:已点击,6:退信,7:垃圾举报,8:未送达]
            FROM sahm_dwd.dwd_mkt_email_send_record_di
            WHERE ds >= '${start_date}'
              AND ds <= '${end_date}') t1
               LEFT JOIN sahm_dwd.dwd_var_msg_biz_type_df t_type
                         ON t1.biz_type = t_type.id
--         send_msg_task features 字段 里的 categoryId，如果取不到categoryId就不要
               LEFT JOIN (SELECT *
                          FROM sahm_dwd.dwd_sa_chn_send_msg_task_di
                          WHERE ds >= DATE_SUB('${start_date}', 1)
                            AND ds <= DATE_ADD('${end_date}', 1)) task
                         ON t1.relate_id = task.id) t1
         LEFT JOIN sahm_dwd.dwd_var_msg_biz_category_df t_category
                   ON t1.category_id = t_category.id;


-- 邮件发送按业务属性统计
DROP TABLE IF EXISTS tmp_sahm_ads.ads_sa_data_mail_send_category_type_di_tmp;
CREATE TABLE tmp_sahm_ads.ads_sa_data_mail_send_category_type_di_tmp STORED AS PARQUET AS
SELECT send_date
     , category_type
     , (CASE category_type
            WHEN '-1' THEN '验证码'
            WHEN '1'  THEN '营销类'
            WHEN '2'  THEN '通知类'
            WHEN '3'  THEN '资讯类'
            WHEN '4'  THEN '结单类'
            WHEN '5'  THEN '客服类'
        END)                                                   AS category_type_cn
     , send_cnt
     , send_success_cnt
     , send_success_cnt / send_cnt                             AS send_success_rate
     , open_cnt
     , open_cnt / send_success_cnt                             AS open_rate
     , IF(category_type IN (1, 3), click_cnt, NULL)            AS click_cnt
     , IF(category_type IN (1, 3), click_cnt / open_cnt, NULL) AS click_rate --  营销、资讯才计算点击率
     , send_date                                               AS ds
FROM (SELECT send_date
           , category_type
           , COUNT(send_id)                                     AS send_cnt
           , COUNT(IF(send_status IN (3, 4, 5), send_id, NULL)) AS send_success_cnt
           , COUNT(IF(send_status = 4, send_id, NULL))          AS open_cnt
           , COUNT(IF(send_status = 5, send_id, NULL))          AS click_cnt
      FROM tmp_sahm_ads.ads_sa_data_mail_send_category_type_di_tmp_detail t
      WHERE category_type IS NOT NULL
      GROUP BY send_date, category_type) t2;

INSERT OVERWRITE TABLE sahm_ads.ads_sa_data_mail_send_category_type_di PARTITION (ds)
SELECT send_date         -- 发送日期
     , category_type     -- 类别：[-1：验证码、1:营销、2:通知、3:资讯、4:结单、5:客服]
     , category_type_cn  -- 类别中文名:[验证码,营销类,通知类,资讯类,结单类,客服类]
     , send_cnt          -- 发送量
     , send_success_cnt  -- 发送成功量
     , send_success_rate -- 发送成功率
     , open_cnt          -- 打开量
     , open_rate         -- 打开率
     , click_cnt         -- 点击量
     , click_rate        -- 点击率
     , ds                -- 分区日期（发送日期）
FROM tmp_sahm_ads.ads_sa_data_mail_send_category_type_di_tmp;