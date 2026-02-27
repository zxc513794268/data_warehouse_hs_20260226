-- 基础信息-临时表
DROP TABLE IF EXISTS tmp_sahm_ads.ads_sa_user_profile_user_base_information_df_tmp;
CREATE TABLE tmp_sahm_ads.ads_sa_user_profile_user_base_information_df_tmp STORED AS PARQUET AS
SELECT usr.member_id                                                                                                                          -- 用户id
     , usr.hs_no
     , IF(open_date <= '${start_date}', gender, NULL)                                       AS gender-- 性别
     , IF(open_date <= '${start_date}', age, NULL)                                          AS age                                            -- 年龄
     , IF(open_date <= '${start_date}', marital_status_name, NULL)                          AS marital_status                                 -- 婚姻状态
     , IF(open_date <= '${start_date}', education_level_name, NULL)                         AS education_level                                -- 教育水平
     , IF(open_date <= '${start_date}', employment_status_name, NULL)                       AS employment                                     -- 就业情况
     , IF(open_date <= '${start_date}', position_title_name, NULL)                          AS position                                       -- 职位
     , IF(open_date <= '${start_date}', industry_name, NULL)                                AS industry                                       -- 行业
     , IF(open_date <= '${start_date}', annual_income, NULL)                                AS annual_income-- 年收入
     , IF(open_date <= '${start_date}', country_of_birth, NULL)                             AS place_of_birth                                 -- 出生地
     , IF(open_date <= '${start_date}', communication_country_name, NULL)                   AS country                                        -- 当前所在国家
     , IF(open_date <= '${start_date}', communication_province_name, NULL)                  AS province                                       -- 当前所在省份
     , IF(open_date <= '${start_date}', communication_city_name, NULL)                      AS city                                           -- 当前所在城市
     , reg_channel                                                                          AS signup_initial_channel_id                      -- 注册初始渠道号
     , reg_channel_name                                                                     AS signup_initial_channel_name                    -- 注册初始渠道名称
     , reg_attribution_channel                                                              AS signup_attribution_channel_id                  -- 注册归因渠道号
     , reg_attribution_channel_name                                                         AS signup_attribution_channel_name                -- 注册归因渠道名称
     , reg_attribution_channel_department                                                   AS signup_attribution_channel_department          -- 注册归因渠道部门
     , reg_attribution_parent_id1_name                                                      AS signup_attribution_channel_pid1_name           -- 注册归因渠道一级结构名
     , reg_attribution_parent_id2_name                                                      AS signup_attribution_channel_pid2_name           -- 注册归因渠道二级结构名
     , open_channel                                                                         AS account_open_initial_channel_id                -- 开户初始渠道号
     , open_channel_name                                                                    AS account_open_initial_channel_name              -- 开户初始渠道名称
     , open_attribution_channel                                                             AS account_open_attribution_channel_id            -- 开户归因渠道号
     , open_attribution_channel_name                                                        AS account_open_attribution_channel_name          -- 开户归因渠道名称
     , open_attribution_channel_department                                                  AS account_open_attribution_channel_department    -- 开户归因渠道部门
     , open_attribution_parent_id1_name                                                     AS account_open_attribution_channel_pid1_name     -- 开户归因渠道一级结构名
     , open_attribution_parent_id2_name                                                     AS account_open_attribution_channel_pid2_name     -- 开户归因渠道二级结构名
     , sa_open_init_channel                                                                 AS sa_account_open_initial_channel_id             -- 沙股开户初始渠道号
     , sa_open_init_channel_name                                                            AS sa_account_open_initial_channel_name           -- 沙股开户初始渠道名称
     , sa_open_attribution_channel                                                          AS sa_account_open_attribution_channel_id         -- 沙股开户归因渠道号
     , sa_open_attribution_channel_name                                                     AS sa_account_open_attribution_channel_name       -- 沙股开户归因渠道名称
     , sa_open_attribution_channel_department                                               AS sa_account_open_attribution_channel_department -- 沙股开户归因渠道部门
     , sa_open_attribution_parent_id1_name                                                  AS sa_account_open_attribution_channel_pid1_name  -- 沙股开户归因渠道一级结构名
     , sa_open_attribution_parent_id2_name                                                  AS sa_account_open_attribution_channel_pid2_name  -- 沙股开户归因渠道二级结构名
     , us_open_init_channel                                                                 AS us_account_open_initial_channel_id             -- 美股开户初始渠道号
     , us_open_init_channel_name                                                            AS us_account_open_initial_channel_name           -- 美股开户初始渠道名称
     , us_open_attribution_channel                                                          AS us_account_open_attribution_channel_id         -- 美股开户归因渠道号
     , us_open_attribution_channel_name                                                     AS us_account_open_attribution_channel_name       -- 美股开户归因渠道名称
     , us_open_attribution_channel_department                                               AS us_account_open_attribution_channel_department -- 美股开户归因渠道部门
     , us_open_attribution_parent_id1_name                                                  AS us_account_open_attribution_channel_pid1_name  -- 美股开户归因渠道一级结构名
     , us_open_attribution_parent_id2_name                                                  AS us_account_open_attribution_channel_pid2_name  -- 美股开户归因渠道二级结构名
     , deposit_attribution_channel                                                          AS deposit_attribution_channel_id                 -- 入资归因渠道号
     , deposit_attribution_channel_name                                                                                                       -- 入资归因渠道名称
     , deposit_attribution_channel_department                                                                                                 -- 入资归因渠道部门
     , deposit_attribution_parent_id1_name                                                  AS deposit_attribution_channel_pid1_name          -- 入资归因渠道一级结构名
     , deposit_attribution_parent_id2_name                                                  AS deposit_attribution_channel_pid2_name          -- 入资归因渠道二级结构名
     , apl.nationality
     , apl.net_worth
     , apl.source_of_income
     , apl.fund_source_country
     , apl.invest_knowledge_experience
     , apl.appetite_for_risk
     , apl.invest_objective
     , apl.invest_period_years
     , apl.loan_ratio
     , apl.securities_invest_exp_years
     , apl.margin_transaction_times
     , COALESCE(apl.has_professional_certificate, 0)                                        AS has_professional_certificate
     , COALESCE(apl.has_traded_oversea_securities, 0)                                       AS has_traded_oversea_securities
     , COALESCE(apl.has_shares_trading_exp, 0)                                              AS has_shares_trading_exp
     , COALESCE(apl.has_bonds_trading_exp, 0)                                               AS has_bonds_trading_exp
     , COALESCE(apl.has_funds_trading_exp, 0)                                               AS has_funds_trading_exp
     , COALESCE(apl.has_fx_derivatives_exp, 0)                                              AS has_fx_derivatives_exp
     , COALESCE(m.signup_country, 'SAU')                                                    AS signup_country
     , m.signup_ip_country                                                                  AS signup_ip_country
     , IF(cid.member_id IS NOT NULL, 1, 0)                                                  AS has_iqama
     , COALESCE(mc.has_issued_coupon, 0)                                                    AS has_issued_coupon
     , COALESCE(mc.has_expired_coupon, 0)                                                   AS has_expired_coupon
     , COALESCE(mc.has_redeemed_coupon, 0)                                                  AS has_redeemed_coupon
     , COALESCE(mc.is_redeeming_coupon, 0)                                                  AS is_redeeming_coupon
     , COALESCE(mc.hasnt_redeemed_coupon, 0)                                                AS hasnt_redeemed_coupon
     , IF(COALESCE(default.sahm_decrypt_bss(account_opening_email), email, '') <> '', 1, 0) AS has_email
     , CURRENT_TIMESTAMP                                                                    AS created_time
     , CURRENT_TIMESTAMP                                                                    AS updated_time
FROM sahm_dws.dws_sas_pty_user_info_df usr
LEFT JOIN (
              SELECT member_id
                   , country                              AS nationality                   --国籍
                   , approximate_net_worth                AS net_worth                     --资产净值
                   , source_of_income                                                      --收入来源
                   , fund_source_country                                                   --资金来源国
                   , investment_knowledge_and_experience  AS invest_knowledge_experience   --投资知识和经验
                   , appetite_for_risk                                                     --风险承担偏好
                   , investment_objective                 AS invest_objective              --投资目标
                   , expected_investment_period           AS invest_period_years           --投资周期
                   , loan_to_invested_money_ratio         AS loan_ratio                    --可接受的贷款比例
                   , duration_of_investment_in_securities AS securities_invest_exp_years   --证券投资经验
                   , margin_trade_times_5year             AS margin_transaction_times      --margin交易次数
                   , (CASE UPPER(have_professional_certificate)
                          WHEN 'YES' THEN 1
                          WHEN 'NO'
                                     THEN 0 END)          AS has_professional_certificate  --是否有专业证书
                   , (CASE UPPER(have_traded_overseas_5year)
                          WHEN 'YES' THEN 1
                          WHEN 'NO'  THEN 0
                  END)                                    AS has_traded_oversea_securities --是否有海外证券交易经验
                   , (CASE UPPER(have_stock_investment_experience)
                          WHEN 'YES' THEN 1
                          WHEN 'NO'  THEN 0
                  END)                                    AS has_shares_trading_exp        --是否有股票交易经验
                   , (CASE UPPER(have_bond_investment_experience)
                          WHEN 'YES' THEN 1
                          WHEN 'NO'  THEN 0
                  END)                                    AS has_bonds_trading_exp         --是否有债券交易经验
                   , (CASE UPPER(have_fund_investment_experience)
                          WHEN 'YES' THEN 1
                          WHEN 'NO'  THEN 0
                  END)                                    AS has_funds_trading_exp         --是否有基金交易经验
                   , (CASE UPPER(have_fx_or_derivatives_investment_experience)
                          WHEN 'YES' THEN 1
                          WHEN 'NO'  THEN 0
                  END)                                    AS has_fx_derivatives_exp        --是否有衍生品交易经验
              FROM sahm_dws.dws_sas_pty_account_apply_info_df
          ) apl -- apply
ON usr.member_id = apl.member_id
LEFT JOIN (
              --               用户注册信息
              SELECT member_id
                   , GET_JSON_OBJECT(ext_features, '$.regCode2') AS signup_country
                   , GET_JSON_OBJECT(ext_features, '$.regCode')  AS signup_ip_country
              FROM sahm_dwd.dwd_sas_pty_member_ext_df
          ) m
ON usr.member_id = m.member_id
LEFT JOIN
(
    SELECT DISTINCT member_id
    FROM sahm_dwd.dwd_sas_pty_customer_identity_info_df
    WHERE status = 1
      AND id_kind = 103
      AND related_type = 2
) cid
ON usr.member_id = cid.member_id
LEFT JOIN
(
    SELECT member_id
         , 1                                           AS has_issued_coupon
         , MAX(CASE WHEN status = 4 THEN 1 ELSE 0 END) AS has_expired_coupon
         , MAX(CASE WHEN status = 3 THEN 1 ELSE 0 END) AS has_redeemed_coupon
         , MAX(CASE WHEN status = 2 THEN 1 ELSE 0 END) AS is_redeeming_coupon
         , MAX(CASE WHEN status = 1 THEN 1 ELSE 0 END) AS hasnt_redeemed_coupon
    FROM sahm_dwd.dwd_mkt_member_coupon_df
    WHERE status <> 0
    GROUP BY member_id
) mc
ON usr.member_id = mc.member_id
WHERE reg_date <= '${start_date}';

-- 写入正式表
INSERT OVERWRITE TABLE sahm_ads.ads_sa_user_profile_user_base_information_df
SELECT member_id                                      -- 用户id
     , hs_no                                          -- 华盛号
     , gender                                         -- 性别
     , age                                            -- 年龄
     , marital_status                                 -- 婚姻状态
     , education_level                                -- 教育水平
     , employment                                     -- 就业情况
     , position                                       -- 职位
     , industry                                       -- 行业
     , annual_income                                  -- 年收入
     , place_of_birth                                 -- 出生地
     , country                                        -- 当前所在国家
     , province                                       -- 当前所在省份
     , city                                           -- 当前所在城市
     , signup_initial_channel_id                      -- 注册初始渠道号
     , signup_initial_channel_name                    -- 注册初始渠道名称
     , signup_attribution_channel_id                  -- 注册归因渠道号
     , signup_attribution_channel_name                -- 注册归因渠道名称
     , signup_attribution_channel_department          -- 注册归因渠道部门
     , signup_attribution_channel_pid1_name           -- 注册归因渠道一级结构名
     , signup_attribution_channel_pid2_name           -- 注册归因渠道二级结构名
     , account_open_initial_channel_id                -- 开户初始渠道号
     , account_open_initial_channel_name              -- 开户初始渠道名称
     , account_open_attribution_channel_id            -- 开户归因渠道号
     , account_open_attribution_channel_name          -- 开户归因渠道名称
     , account_open_attribution_channel_department    -- 开户归因渠道部门
     , account_open_attribution_channel_pid1_name     -- 开户归因渠道一级结构名
     , account_open_attribution_channel_pid2_name     -- 开户归因渠道二级结构名
     , sa_account_open_initial_channel_id             -- 沙股开户初始渠道号
     , sa_account_open_initial_channel_name           -- 沙股开户初始渠道名称
     , sa_account_open_attribution_channel_id         -- 沙股开户归因渠道号
     , sa_account_open_attribution_channel_name       -- 沙股开户归因渠道名称
     , sa_account_open_attribution_channel_department -- 沙股开户归因渠道部门
     , sa_account_open_attribution_channel_pid1_name  -- 沙股开户归因渠道一级结构名
     , sa_account_open_attribution_channel_pid2_name  -- 沙股开户归因渠道二级结构名
     , us_account_open_initial_channel_id             -- 美股开户初始渠道号
     , us_account_open_initial_channel_name           -- 美股开户初始渠道名称
     , us_account_open_attribution_channel_id         -- 美股开户归因渠道号
     , us_account_open_attribution_channel_name       -- 美股开户归因渠道名称
     , us_account_open_attribution_channel_department -- 美股开户归因渠道部门
     , us_account_open_attribution_channel_pid1_name  -- 美股开户归因渠道一级结构名
     , us_account_open_attribution_channel_pid2_name  -- 美股开户归因渠道二级结构名
     , deposit_attribution_channel_id                 -- 入资归因渠道号
     , deposit_attribution_channel_name               -- 入资归因渠道名称
     , deposit_attribution_channel_department         -- 入资归因渠道部门
     , deposit_attribution_channel_pid1_name          -- 入资归因渠道一级结构名
     , deposit_attribution_channel_pid2_name          -- 入资归因渠道二级结构名
     , nationality                                    -- 国籍,如：Albania、Benin
     , net_worth                                      -- 资产净值【100,000 or less 、100,001-300,000 、300,001-600,000 、600,001 -1,500,000 、1,500,001 -5,000,000 、5,000,001 – 10,000,000 、10,000,001 – 50,000,000 、Over 50,000,000】
     , source_of_income                               -- 收入来源，多选【Salary,Business Income,Dividend,House Rent,Real estate,Stocks,Other Income】
     , fund_source_country                            -- 资金来源国，多选如：AFG,ALB、ARM,ISR
     , invest_knowledge_experience                    -- 投资知识和经验【Low,Medium,High】
     , appetite_for_risk                              -- 风险承担偏好【Low,Medium,High】
     , invest_objective                               -- 投资目标【Protection of Capital,Income,Balanced,Growth of Capital,Create Savings for Retirement,Project financing,Purchase an asset (for example: real estate, or vehicle)】
     , invest_period_years                            -- 投资周期【Short term (less than 1 year),Medium term (1 year-5 years),Long term (more than 10 years)】
     , loan_ratio                                     -- 可接受的贷款比例【0%,1-50%,>50%】
     , securities_invest_exp_years                    -- 证券投资经验【None,1-5,Over 5】
     , margin_transaction_times                       -- margin交易次数【None,1-5,Over 5】
     , has_professional_certificate                   -- 是否有专业证书【0,1】
     , has_traded_oversea_securities                  -- 是否有海外证券交易经验【0,1】
     , has_shares_trading_exp                         -- 是否有股票交易经验【0,1】
     , has_bonds_trading_exp                          -- 是否有债券交易经验【0,1】
     , has_funds_trading_exp                          -- 是否有基金交易经验【0,1】
     , has_fx_derivatives_exp                         -- 是否有衍生品交易经验【0,1】
     , signup_country                                 -- 注册时候手机号对应的的国家
     , signup_ip_country
     , has_iqama
     , has_issued_coupon
     , has_expired_coupon
     , has_redeemed_coupon
     , is_redeeming_coupon
     , hasnt_redeemed_coupon
     , has_email
     , created_time                                   -- 数据写入hive时间
     , updated_time                                   -- 数据写入hive时间
FROM tmp_sahm_ads.ads_sa_user_profile_user_base_information_df_tmp;