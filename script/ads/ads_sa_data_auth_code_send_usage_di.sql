-- 总共依赖3张表
-- dwd(3张):
-- 1:sahm_dwd.dwd_sa_chn_msg_sms_send_record_di
-- 2:sahm_dwd.dwd_sa_mkt_sms_auth_code_di
-- 3:sahm_dwd.dwd_mkt_email_send_record_di

-- 短信验证码发送明细
DROP TABLE IF EXISTS tmp_sahm_ads.ads_sa_data_auth_code_send_usage_di_tmp_sms_detail;
CREATE TABLE tmp_sahm_ads.ads_sa_data_auth_code_send_usage_di_tmp_sms_detail STORED AS PARQUET AS
SELECT sms.send_id
     , sms.relate_id
     , sms.retry_count
     , sms.member_id
     , sms.send_status
     , sms.send_date
     , sms.msg_type
     , sms.ds
     , code.code_id
     , code.auth_type
     , (CASE
            WHEN auth_type = 2                                  THEN '找回登录密码'
            WHEN auth_type = 3                                  THEN '找回交易密码'
            WHEN auth_type = 4                                  THEN '设置平台手机号-校验旧账号'
            WHEN auth_type = 5                                  THEN '设置平台邮箱号-校验旧账号'
            WHEN auth_type = 6                                  THEN '设置平台手机号-校验新账号'
            WHEN auth_type = 7                                  THEN '设置平台邮箱号-校验新账号'
            WHEN auth_type = 11                                 THEN '第三方社交账号绑定'
            WHEN auth_type = 16                                 THEN '用户设备绑定'
            WHEN auth_type = 23 AND COALESCE(member_id, 0) = 0  THEN '验证码注册'
            WHEN auth_type = 23 AND COALESCE(member_id, 0) != 0 THEN '验证码登录'
            WHEN auth_type = 29                                 THEN '开户提交资料'
            WHEN auth_type = 33                                 THEN '修改登录密码'
            WHEN auth_type = 34                                 THEN '用户出金'
            WHEN auth_type = 35                                 THEN '销户'
        END) AS auth_type_cn
     , code.auth_way
     , code.use_status
FROM (SELECT id                       AS send_id
           , relate_id   -- 可能会发送多次
           , retry_count
           , member_id
           , send_status --发送状态[0:提交失败; 1:提交成功; 2:发送成功; 3:初始化; 4:发送失败]
           , SUBSTR(send_date, 1, 10) AS send_date
           , msg_type    --短信类型[1:系统通知,2:营销短信,3:验证码]
           , ds
      FROM sahm_dwd.dwd_sa_chn_msg_sms_send_record_di
      WHERE ds >= '${start_date}'
        AND ds <= '${end_date}'
        AND msg_type = 3) sms
         LEFT JOIN
     (SELECT id AS code_id
           , auth_type  -- 验证码类型
           , use_status --验证使用状态[1:未使用,2:已校验,3:已使用]
           , auth_way   --验证方式:[0:手机验证码 1:邮箱验证码]
      FROM sahm_dwd.dwd_sa_mkt_sms_auth_code_di
      WHERE ds >= DATE_SUB('${start_date}', 1) -- 0点发送，日期可能有差异
        AND ds <= DATE_ADD('${end_date}', 1)
        AND auth_way = 0) code
     ON sms.relate_id = code.code_id;

-- 短信验证码发送统计
DROP TABLE IF EXISTS tmp_sahm_ads.ads_sa_data_auth_code_send_usage_di_tmp_sms;
CREATE TABLE tmp_sahm_ads.ads_sa_data_auth_code_send_usage_di_tmp_sms STORED AS PARQUET AS
SELECT t1.auth_type_cn
     , t1.auth_way
     , t1.send_cnt
     , t1.send_success_cnt
     , t1.send_success_cnt / t1.send_cnt AS send_success_rate
     , t1.used_cnt
     , t1.used_cnt / t1.send_success_cnt AS used_rate
     , t1.send_date
     , t1.ds
FROM (SELECT auth_type_cn
           , auth_way
           , COUNT(send_id)                                    AS send_cnt
           , COUNT(IF(send_status = 2, send_id, NULL))         AS send_success_cnt
           , COUNT(DISTINCT IF(use_status = 3, code_id, NULL)) AS used_cnt
           , send_date
           , send_date                                         AS ds
      FROM tmp_sahm_ads.ads_sa_data_auth_code_send_usage_di_tmp_sms_detail
      GROUP BY auth_type_cn, send_date, auth_way) t1;

-- 邮件验证码发送明细
DROP TABLE IF EXISTS tmp_sahm_ads.ads_sa_data_auth_code_send_usage_di_tmp_email_detail;
CREATE TABLE tmp_sahm_ads.ads_sa_data_auth_code_send_usage_di_tmp_email_detail STORED AS PARQUET AS
SELECT email.send_id
     , email.relate_id
     , email.member_id
     , email.send_status
     , email.is_reach
     , email.send_date
     , code.code_id
     , code.auth_type
     , (CASE
            WHEN code.auth_type = 2                                  THEN '找回登录密码'
            WHEN code.auth_type = 3                                  THEN '找回交易密码'
            WHEN code.auth_type = 4                                  THEN '设置平台手机号-校验旧账号'
            WHEN code.auth_type = 5                                  THEN '设置平台邮箱号-校验旧账号'
            WHEN code.auth_type = 6                                  THEN '设置平台手机号-校验新账号'
            WHEN code.auth_type = 7                                  THEN '设置平台邮箱号-校验新账号'
            WHEN code.auth_type = 11                                 THEN '第三方社交账号绑定'
            WHEN code.auth_type = 16                                 THEN '用户设备绑定'
            WHEN code.auth_type = 23 AND COALESCE(member_id, 0) = 0  THEN '验证码注册'
            WHEN code.auth_type = 23 AND COALESCE(member_id, 0) != 0 THEN '验证码登录'
            WHEN code.auth_type = 29                                 THEN '开户提交资料'
            WHEN code.auth_type = 33                                 THEN '修改登录密码'
            WHEN code.auth_type = 34                                 THEN '用户出金'
            WHEN code.auth_type = 35                                 THEN '销户'
        END) AS auth_type_cn
     , code.auth_way
     , code.use_status
FROM (SELECT id                                                           AS send_id
           , relate_id                                                                   -- 可能会发送多次
           , member_id
           , status                                                       AS send_status --发送状态[0:初始化,1:调用成功,2:调用失败,3:已送达,4:已打开,5:已点击,6:退信,7:垃圾举报,8:未送达]
           , IF(GET_JSON_OBJECT(feature, '$.Delivery') IS NOT NULL, 1, 0) AS is_reach
           , SUBSTR(send_time, 1, 10)                                     AS send_date
      FROM sahm_dwd.dwd_mkt_email_send_record_di
      WHERE biz_type = '-1' -- -1:验证码
        AND ds >= '${start_date}'
        AND ds <= '${end_date}') email
         LEFT JOIN
     (SELECT id AS code_id
           , auth_type  --验证码类型
           , use_status --验证使用状态[1:未使用,2:已校验,3:已使用]
           , auth_way   --验证方式:[0:手机验证码 1:邮箱验证码]
      FROM sahm_dwd.dwd_sa_mkt_sms_auth_code_di
      WHERE ds >= DATE_SUB('${start_date}', 1) -- 0点发送，日期可能有差异
        AND ds <= DATE_ADD('${end_date}', 1)
        AND auth_way = 1) code
     ON email.relate_id = code.code_id;

-- 邮件验证码发送统计
DROP TABLE IF EXISTS tmp_sahm_ads.ads_sa_data_auth_code_send_usage_di_tmp_email;
CREATE TABLE tmp_sahm_ads.ads_sa_data_auth_code_send_usage_di_tmp_email STORED AS PARQUET AS
SELECT t1.auth_type_cn
     , t1.auth_way
     , t1.send_cnt
     , t1.send_success_cnt
     , t1.send_success_cnt / t1.send_cnt AS send_success_rate
     , open_cnt
     , open_cnt / send_success_cnt       AS open_rate
     , t1.used_cnt
     , t1.used_cnt / t1.send_success_cnt AS used_rate
     , t1.send_date
     , t1.ds
FROM (SELECT auth_type_cn
           , auth_way
           , COUNT(send_id)                                    AS send_cnt
           , SUM(is_reach)                                     AS send_success_cnt --3:已送达,4:已打开,5:已点击
           , COUNT(IF(send_status = 4, send_id, NULL))         AS open_cnt         --3:已送达,4:已打开,5:已点击
           , COUNT(DISTINCT IF(use_status = 3, code_id, NULL)) AS used_cnt
           , send_date
           , send_date                                         AS ds
      FROM tmp_sahm_ads.ads_sa_data_auth_code_send_usage_di_tmp_email_detail
      GROUP BY auth_type_cn, send_date, auth_way) t1;

-- 短信、邮件验证码合并--临时表
DROP TABLE IF EXISTS tmp_sahm_ads.ads_sa_data_auth_code_send_usage_di_tmp;
CREATE TABLE tmp_sahm_ads.ads_sa_data_auth_code_send_usage_di_tmp STORED AS PARQUET AS
SELECT auth_way
     , send_date
     , auth_type_cn
     , send_cnt
     , send_success_cnt
     , send_success_rate
     , NULL AS open_cnt
     , NULL AS open_rate
     , used_cnt
     , used_rate
     , ds
FROM tmp_sahm_ads.ads_sa_data_auth_code_send_usage_di_tmp_sms
UNION ALL
SELECT auth_way
     , send_date
     , auth_type_cn
     , send_cnt
     , send_success_cnt
     , send_success_rate
     , open_cnt
     , open_rate
     , used_cnt
     , used_rate
     , ds
FROM tmp_sahm_ads.ads_sa_data_auth_code_send_usage_di_tmp_email;

INSERT OVERWRITE TABLE sahm_ads.ads_sa_data_auth_code_send_usage_di PARTITION (ds)
SELECT auth_way          -- 验证方式:[0:手机验证码 1:邮箱验证码]
     , send_date         -- 发送日期
     , auth_type_cn      -- 认证类型（注册验证码、开户验证码）
     , send_cnt          -- 发送量
     , send_success_cnt  -- 送达量
     , send_success_rate -- 送达率
     , open_cnt          -- 打开量（邮件才有）
     , open_rate         -- 打开率（邮件才有）
     , used_cnt          -- 使用量
     , used_rate         -- 使用率
     , ds                -- 分区日期（发送日期）
FROM tmp_sahm_ads.ads_sa_data_auth_code_send_usage_di_tmp;

