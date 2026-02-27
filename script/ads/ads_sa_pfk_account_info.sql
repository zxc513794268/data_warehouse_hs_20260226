/*
@author:   louzhu.ouyang
@time:     20241225
@version:  1.0.0
@desc:     评分卡客户开户申请信息表
@source:
-- 总共依赖6张表
-- dwd(6张):
-- 1:sahm_dwd.dwd_sas_agt_account_apply_df
-- 2:sahm_dwd.dwd_sas_acc_customer_fund_account_df
-- 3:sahm_dwd.dwd_sa_pty_account_apply_iam_data_di
-- 4:sahm_dwd.dwd_sa_pty_customer_work_info_di
-- 5:sahm_dwd.dwd_sa_pty_customer_financial_profile_di
-- 6:sahm_dwd.dwd_sa_pty_customer_investment_profile_di
@modify:
*/
DROP TABLE IF EXISTS tmp_sahm_ads.ads_sa_pfk_account_info_tmp;
CREATE TABLE tmp_sahm_ads.ads_sa_pfk_account_info_tmp STORED AS PARQUET AS
SELECT aa.member_id
     , aa.hs_no
     , cfa.bss_account       AS account_owner_id
     , cfa.client_id
     , cfp.approximate_annual_income
     , cfp.approximate_net_worth
     , cfp.source_of_income
     , cip.investment_objective
     , cwi.employment_status
     , cwi.position_title
     , aaid.id_no_end_date
     , aa.opened_date
     , birth_date
     , `current_timestamp`() AS created_time
     , `current_timestamp`() AS updated_time
FROM (SELECT id
           , member_id
           , hs_no
           , SUBSTR(opened_time, 1, 10) AS opened_date
      FROM sahm_dwd.dwd_sas_agt_account_apply_df
      WHERE status = 4 -- 开通成功
        AND open_type = 0 -- 开户申请
     ) aa
         LEFT JOIN (SELECT member_id
                         , SUBSTR(bss_account, 2) AS client_id
                         , bss_account
                    FROM sahm_dwd.dwd_sas_acc_customer_fund_account_df
                    GROUP BY member_id
                           , SUBSTR(bss_account, 2)
                           , bss_account) cfa
                   ON aa.member_id = cfa.member_id
         LEFT JOIN (SELECT member_id
                         , apply_id
                         , SUBSTR(birth_date, 1, 10)     AS birth_date
                         , SUBSTR(id_no_date, 1, 10)     AS id_no_date
                         , SUBSTR(id_no_end_date, 1, 10) AS id_no_end_date
                    FROM sahm_dwd.dwd_sa_pty_account_apply_iam_data_di
                    WHERE ds = '${end_date}'
                      AND status = 1 -- 正常
                      AND biz_type = 1 -- 开户申请
) aaid
                   ON aa.member_id = aaid.member_id
                       AND aa.id = aaid.apply_id
         LEFT JOIN (SELECT member_id
                         , MAX(IF(attr_type = 1001, GET_JSON_OBJECT(attr_value, '$.value'), NULL)) AS employment_status --就业状态（Employee、House Wife、Student等）
                         , MAX(IF(attr_type = 1004, GET_JSON_OBJECT(attr_value, '$.value'), NULL)) AS position_title    -- 职位
                    FROM sahm_dwd.dwd_sa_pty_customer_work_info_di
                    WHERE ds = '${end_date}'
                      AND status = 1       --有效
                      AND related_type = 2 -- 客户资料
                      AND attr_type IN (1001, 1004)
                    GROUP BY member_id) cwi
                   ON aa.member_id = cwi.member_id
         LEFT JOIN (SELECT member_id
                         , MAX(approximate_annual_income) AS approximate_annual_income
                         , MAX(source_of_income)          AS source_of_income
                         , MAX(approximate_net_worth)     AS approximate_net_worth
                    FROM (SELECT member_id
                               , IF(attr_type = 1001, GET_JSON_OBJECT(attr_value, '$.value'), NULL) AS approximate_annual_income -- 年收入(SAR)
                               , IF(attr_type = 1003, GET_JSON_OBJECT(attr_value, '$.value'), NULL) AS source_of_income          -- 收入来源
                               , IF(attr_type = 1002, GET_JSON_OBJECT(attr_value, '$.value'), NULL) AS approximate_net_worth     -- 资产净值(不包含住宅SAR)
                          FROM sahm_dwd.dwd_sa_pty_customer_financial_profile_di
                          WHERE ds = '${end_date}'
                            AND STATUS = 1       -- 有效
                            AND related_type = 2 -- 客户资料
                            AND attr_type IN (1001, 1002, 1003)) t
                    GROUP BY member_id) cfp
                   ON aa.member_id = cfp.member_id
         LEFT JOIN (SELECT member_id
                         , MAX(GET_JSON_OBJECT(attr_value, '$.value')) AS investment_objective -- 投资目标
                    FROM sahm_dwd.dwd_sa_pty_customer_investment_profile_di
                    WHERE ds = '${end_date}'
                      AND STATUS = 1       -- 有效
                      AND related_type = 2 -- 客户资料
                      AND attr_type = 1003
                    GROUP BY member_id) cip
                   ON aa.member_id = cip.member_id;

INSERT OVERWRITE TABLE sahm_ads.ads_sa_pfk_account_info
SELECT member_id                 -- 用户ID
     , hs_no                     -- 华盛号
     , client_id                 -- 客户号
     , account_owner_id          -- bss id
     , approximate_annual_income -- 年收入
     , approximate_net_worth     -- 净值资产
     , source_of_income          -- 收入来源(可能有多个)
     , investment_objective      -- 投资目标
     , employment_status         -- 就业状态
     , position_title            -- 职位
     , id_no_end_date            -- 证件有效期结束
     , opened_date               -- 开户日期
     , birth_date                -- 出生日期
     , created_time              -- 数据写入hive时间
     , updated_time              -- 数据写入hive时间
FROM tmp_sahm_ads.ads_sa_pfk_account_info_tmp;