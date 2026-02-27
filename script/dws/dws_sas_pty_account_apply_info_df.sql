/*
@author:   junpeng.quan
@time:     2024/12/12 11:45
@version:  1.0.0
@desc:     客户开户申请信息表
@source:
        sahm_dwd.dwd_sas_agt_account_apply_df
        sahm_dwd.dwd_sas_acc_customer_fund_account_df
        sahm_dwd.dwd_sa_pty_account_apply_iam_data_di
        sahm_dwd.dwd_sa_pty_customer_ext_info_di
        sahm_dwd.dwd_sa_pty_customer_work_info_di
        sahm_dwd.dwd_sa_pty_customer_financial_profile_di
        sahm_dwd.dwd_sa_pty_customer_investment_profile_di
@modify:
*/

INSERT OVERWRITE TABLE sahm_dws.dws_sas_pty_account_apply_info_df
SELECT aa.member_id
     , aa.hs_no
     , cfa.client_id
     , cfa.bss_account       AS account_owner_id
     , aa.opened_time
     , aaid.gender
     , aaid.birth_date
     , aaid.birth_date_hijri
     , aaid.id_no_date
     , aaid.id_no_date_hijri
     , aaid.id_no_end_date
     , aaid.id_no_end_date_hijri
     , aaid.age
     , aaid.country
     , cfp.approximate_net_worth
     , cei.marital_status
     , cei.education_level
     , cwi.industry
     , cwi.position_title
     , cwi.duration_of_employment
     , cfp.approximate_annual_income
     , cfp.source_of_income
     , cip.investment_knowledge_and_experience
     , cip.appetite_for_risk
     , cip.investment_objective
     , cip.expected_investment_period
     , cip.have_professional_certificate
     , cip.professional_certificate
     , cip.loan_to_invested_money_ratio
     , cip.preferred_investment_assets
     , cip.foregin_currencies
     , cip.duration_of_investment_in_securities
     , cip.margin_trade_times_5year
     , cip.have_traded_overseas_5year
     , cip.overseas_traded_times_5year
     , cip.overseas_traded_country_5year
     , cip.have_stock_investment_experience
     , cip.have_bond_investment_experience
     , cip.have_fund_investment_experience
     , cip.have_fx_or_derivatives_investment_experience
     , cfp.fund_source_country
     , aa.init_risk
     , aa.finally_risk
     , `current_timestamp`() AS created_time
     , `current_timestamp`() AS updated_time
FROM (
         SELECT id
              , member_id
              , hs_no
              , SUBSTR(opened_time, 1, 19)         AS opened_time
              , CASE
                    WHEN cra_edd_init_level = 0 THEN 'Low'
                    WHEN cra_edd_init_level = 1 THEN 'Medium'
                    WHEN cra_edd_init_level = 2 THEN 'High'
                    ELSE cra_edd_init_level END    AS init_risk
              , CASE
                    WHEN cra_edd_finally_level = 0 THEN 'Low'
                    WHEN cra_edd_finally_level = 1 THEN 'Medium'
                    WHEN cra_edd_finally_level = 2 THEN 'High'
                    ELSE cra_edd_finally_level END AS finally_risk
         FROM sahm_dwd.dwd_sas_agt_account_apply_df
         WHERE status = 4 -- 开通成功
           AND open_type = 0 -- 开户申请
     ) aa
LEFT JOIN (
              SELECT member_id
                   , SUBSTR(bss_account, 2) AS client_id
                   , bss_account
              FROM sahm_dwd.dwd_sas_acc_customer_fund_account_df
              GROUP BY member_id
                     , SUBSTR(bss_account, 2)
                     , bss_account
          ) cfa
ON aa.member_id = cfa.member_id
LEFT JOIN (
              SELECT member_id
                   , apply_id
                   , gender
                   , SUBSTR(birth_date, 1, 10)                               AS birth_date
                   , birth_date_hijri
                   , `floor`(MONTHS_BETWEEN('${end_date}', birth_date) / 12) AS age
                   , country
                   , SUBSTR(id_no_date, 1, 10)                               AS id_no_date
                   , id_no_date_hijri
                   , SUBSTR(id_no_end_date, 1, 10)                           AS id_no_end_date
                   , id_no_end_date_hijri
              FROM sahm_dwd.dwd_sa_pty_account_apply_iam_data_di
              WHERE ds = '${end_date}'
                AND status = 1 -- 正常
                AND biz_type = 1 -- 开户申请
          ) aaid
ON aa.member_id = aaid.member_id AND aa.id = aaid.apply_id
LEFT JOIN (
              SELECT member_id
                   , MAX(marital_status)  AS marital_status
                   , MAX(education_level) AS education_level
              FROM (
                       SELECT member_id
                            , id
                            , CASE
                                  WHEN attr_type = 1002 AND attr_value = 1 THEN 'SINGLE'
                                  WHEN attr_type = 1002 AND attr_value = 2 THEN 'MARRIED'
                                  WHEN attr_type = 1002 AND attr_value = 3 THEN 'DIVORCED'
                                  WHEN attr_type = 1002 AND attr_value = 4 THEN 'WIDOWED'
                                  WHEN attr_type = 1002 THEN attr_value END AS marital_status  -- 婚姻状况
                            , CASE
                                  WHEN attr_type = 1005 AND attr_value = 1 THEN 'PRIMARY'
                                  WHEN attr_type = 1005 AND attr_value = 2 THEN 'INTERMEDIATE'
                                  WHEN attr_type = 1005 AND attr_value = 3 THEN 'HIGH_SCHOOL'
                                  WHEN attr_type = 1005 AND attr_value = 4 THEN 'DIPLOMA'
                                  WHEN attr_type = 1005 AND attr_value = 5 THEN 'BACHELOR'
                                  WHEN attr_type = 1005 AND attr_value = 6 THEN 'POSTGRADUATE'
                                  WHEN attr_type = 1005 THEN attr_value
                           END                                              AS education_level -- 学历
                       FROM sahm_dwd.dwd_sa_pty_customer_ext_info_di
                       WHERE ds = '${end_date}'
                         AND status = 1       -- 有效
                         AND related_type = 2 -- 客户资料
                         AND attr_type IN (1002, 1005)
                   )
              GROUP BY member_id
          ) cei
ON aa.member_id = cei.member_id
LEFT JOIN (
              SELECT member_id
                   , MAX(industry)               AS industry
                   , MAX(position_title)         AS position_title
                   , MAX(duration_of_employment) AS duration_of_employment
              FROM (
                       SELECT member_id
                            , id
                            , CASE
                                  WHEN attr_type = 1002 AND GET_JSON_OBJECT(attr_value, '$.value') = 101
                                      THEN 'Accommodation and food service activities'
                                  WHEN attr_type = 1002 AND GET_JSON_OBJECT(attr_value, '$.value') = 102
                                      THEN 'Activities of extraterritorial organizations and bodies'
                                  WHEN attr_type = 1002 AND GET_JSON_OBJECT(attr_value, '$.value') = 103
                                      THEN 'Activities of households as employers'
                                  WHEN attr_type = 1002 AND GET_JSON_OBJECT(attr_value, '$.value') = 104
                                      THEN 'Administrative and support service activities'
                                  WHEN attr_type = 1002 AND GET_JSON_OBJECT(attr_value, '$.value') = 105
                                      THEN 'Agriculture, forestry, and fishing'
                                  WHEN attr_type = 1002 AND GET_JSON_OBJECT(attr_value, '$.value') = 106
                                      THEN 'Arts, entertainment, and recreation'
                                  WHEN attr_type = 1002 AND GET_JSON_OBJECT(attr_value, '$.value') = 107
                                      THEN 'Construction'
                                  WHEN attr_type = 1002 AND GET_JSON_OBJECT(attr_value, '$.value') = 108
                                      THEN 'Education'
                                  WHEN attr_type = 1002 AND GET_JSON_OBJECT(attr_value, '$.value') = 109
                                      THEN 'Electricity, gas, steam, and air conditioning supply'
                                  WHEN attr_type = 1002 AND GET_JSON_OBJECT(attr_value, '$.value') = 110
                                      THEN 'Financial and insurance activities'
                                  WHEN attr_type = 1002 AND GET_JSON_OBJECT(attr_value, '$.value') = 111
                                      THEN 'Human health and social work activities'
                                  WHEN attr_type = 1002 AND GET_JSON_OBJECT(attr_value, '$.value') = 112
                                      THEN 'Information and communication'
                                  WHEN attr_type = 1002 AND GET_JSON_OBJECT(attr_value, '$.value') = 113
                                      THEN 'Manufacturing'
                                  WHEN attr_type = 1002 AND GET_JSON_OBJECT(attr_value, '$.value') = 114
                                      THEN 'Mining and quarrying'
                                  WHEN attr_type = 1002 AND GET_JSON_OBJECT(attr_value, '$.value') = 115
                                      THEN 'Other service activities'
                                  WHEN attr_type = 1002 AND GET_JSON_OBJECT(attr_value, '$.value') = 116
                                      THEN 'Professional, scientific, and technical activities'
                                  WHEN attr_type = 1002 AND GET_JSON_OBJECT(attr_value, '$.value') = 117
                                      THEN 'Public administration and defense'
                                  WHEN attr_type = 1002 AND GET_JSON_OBJECT(attr_value, '$.value') = 118
                                      THEN 'Real estate activities'
                                  WHEN attr_type = 1002 AND GET_JSON_OBJECT(attr_value, '$.value') = 119
                                      THEN 'Transportation and storage'
                                  WHEN attr_type = 1002 AND GET_JSON_OBJECT(attr_value, '$.value') = 120
                                      THEN 'Water supply; sewerage, waste management, and remediation activities'
                                  WHEN attr_type = 1002 AND GET_JSON_OBJECT(attr_value, '$.value') = 121
                                      THEN 'Wholesale and retail trade'
                                  WHEN attr_type = 1002
                                      THEN GET_JSON_OBJECT(attr_value, '$.value') END              AS industry               -- 行业
                            , CASE
                                  WHEN attr_type = 1004 AND GET_JSON_OBJECT(attr_value, '$.value') = 1
                                      THEN 'Business owner'
                                  WHEN attr_type = 1004 AND GET_JSON_OBJECT(attr_value, '$.value') = 2
                                      THEN 'Military'
                                  WHEN attr_type = 1004 AND GET_JSON_OBJECT(attr_value, '$.value') = 3
                                      THEN 'Chairman / Board Member'
                                  WHEN attr_type = 1004 AND GET_JSON_OBJECT(attr_value, '$.value') = 4
                                      THEN 'CEO/General Manager'
                                  WHEN attr_type = 1004 AND GET_JSON_OBJECT(attr_value, '$.value') = 5
                                      THEN 'Deputy Manager/Vice President/Director'
                                  WHEN attr_type = 1004 AND GET_JSON_OBJECT(attr_value, '$.value') = 6
                                      THEN 'Head/Manager/Supervisor'
                                  WHEN attr_type = 1004 AND GET_JSON_OBJECT(attr_value, '$.value') = 7
                                      THEN 'Professional(Doctor/Lawyer/Auditor)'
                                  WHEN attr_type = 1004 AND GET_JSON_OBJECT(attr_value, '$.value') = 8
                                      THEN 'Associate/Analyst/Sales/Marketing'
                                  WHEN attr_type = 1004 AND GET_JSON_OBJECT(attr_value, '$.value') = 9
                                      THEN 'Technician'
                                  WHEN attr_type = 1004 AND GET_JSON_OBJECT(attr_value, '$.value') = 10
                                      THEN 'Administration'
                                  WHEN attr_type = 1004
                                      THEN GET_JSON_OBJECT(attr_value, '$.value') END              AS position_title         -- 职位
                            , `if`(attr_type = 1003, GET_JSON_OBJECT(attr_value, '$.value'), NULL) AS duration_of_employment -- 工作年限
                       FROM sahm_dwd.dwd_sa_pty_customer_work_info_di
                       WHERE ds = '${end_date}'
                         AND status = 1       --有效
                         AND related_type = 2 -- 客户资料
                         AND attr_type IN (1002, 1003, 1004)
                   )
              GROUP BY member_id
          ) cwi
ON aa.member_id = cwi.member_id
LEFT JOIN (
              SELECT member_id
                   , MAX(approximate_annual_income) AS approximate_annual_income
                   , MAX(source_of_income)          AS source_of_income
                   , MAX(approximate_net_worth)     AS approximate_net_worth
                   , MAX(fund_source_country)       AS fund_source_country
              FROM (
                       SELECT member_id
                            , CASE
                                  WHEN attr_type = 1001 AND GET_JSON_OBJECT(attr_value, '$.value') = 1
                                      THEN '100,000 or less'
                                  WHEN attr_type = 1001 AND GET_JSON_OBJECT(attr_value, '$.value') = 2
                                      THEN '100,001-300,000'
                                  WHEN attr_type = 1001 AND GET_JSON_OBJECT(attr_value, '$.value') = 3
                                      THEN '300,001-600,000'
                                  WHEN attr_type = 1001 AND GET_JSON_OBJECT(attr_value, '$.value') = 4
                                      THEN '600,001 -1,500,000'
                                  WHEN attr_type = 1001 AND GET_JSON_OBJECT(attr_value, '$.value') = 5
                                      THEN '1,500,001 -5,000,000'
                                  WHEN attr_type = 1001 AND GET_JSON_OBJECT(attr_value, '$.value') = 6
                                      THEN '5,000,001 – 10,000,000'
                                  WHEN attr_type = 1001 AND GET_JSON_OBJECT(attr_value, '$.value') = 7
                                      THEN '10,000,001 – 50,000,000'
                                  WHEN attr_type = 1001 AND GET_JSON_OBJECT(attr_value, '$.value') = 99
                                      THEN 'Over 50,000,000'
                                  WHEN attr_type = 1001
                                      THEN GET_JSON_OBJECT(attr_value, '$.value') END AS approximate_annual_income -- 年收入(SAR)
                            , IF(attr_type = 1003,
                                 CONCAT_WS(',',
                                           TRANSFORM(ARRAY_SORT(SPLIT(GET_JSON_OBJECT(attr_value, '$.value'), ',')),
                                                     x -> CASE
                                                              WHEN x = 1
                                                                  THEN 'Salary'
                                                              WHEN x = 2
                                                                  THEN 'Business Income'
                                                              WHEN x = 3
                                                                  THEN 'Dividend'
                                                              WHEN x = 4
                                                                  THEN 'House Rent'
                                                              WHEN x = 5
                                                                  THEN 'Real estate'
                                                              WHEN x = 6
                                                                  THEN 'Stocks'
                                                              WHEN x = 99
                                                                  THEN 'Other Income'
                                                              ELSE '' END)),
                                 NULL)                                                AS source_of_income          -- 收入来源
                            , CASE
                                  WHEN attr_type = 1002 AND GET_JSON_OBJECT(attr_value, '$.value') = 1
                                      THEN '100,000 or less'
                                  WHEN attr_type = 1002 AND GET_JSON_OBJECT(attr_value, '$.value') = 2
                                      THEN '100,001-300,000'
                                  WHEN attr_type = 1002 AND GET_JSON_OBJECT(attr_value, '$.value') = 3
                                      THEN '300,001-600,000'
                                  WHEN attr_type = 1002 AND GET_JSON_OBJECT(attr_value, '$.value') = 4
                                      THEN '600,001 -1,500,000'
                                  WHEN attr_type = 1002 AND GET_JSON_OBJECT(attr_value, '$.value') = 5
                                      THEN '1,500,001 -5,000,000'
                                  WHEN attr_type = 1002 AND GET_JSON_OBJECT(attr_value, '$.value') = 6
                                      THEN '5,000,001 – 10,000,000'
                                  WHEN attr_type = 1002 AND GET_JSON_OBJECT(attr_value, '$.value') = 7
                                      THEN '10,000,001 – 50,000,000'
                                  WHEN attr_type = 1002 AND GET_JSON_OBJECT(attr_value, '$.value') = 99
                                      THEN 'Over 50,000,000'
                                  WHEN attr_type = 1002
                                      THEN GET_JSON_OBJECT(attr_value, '$.value') END AS
                                                                                         approximate_net_worth     -- 资产净值(不包含住宅SAR)
                            , `if`(attr_type = 1004,
                                   CONCAT_WS(',', ARRAY_SORT(SPLIT(GET_JSON_OBJECT(attr_value, '$.value'), ','))),
                                   NULL)                                              AS
                                                                                         fund_source_country
                       FROM sahm_dwd.dwd_sa_pty_customer_financial_profile_di
                       WHERE ds = '${end_date}'
                         AND STATUS = 1       -- 有效
                         AND related_type = 2 -- 客户资料
                         AND attr_type IN (1001, 1002, 1003, 1004)
                   )
              GROUP BY member_id
          ) cfp
ON aa.member_id = cfp.member_id
LEFT JOIN (
              SELECT member_id
                   , MAX(investment_knowledge_and_experience)          AS investment_knowledge_and_experience
                   , MAX(appetite_for_risk)                            AS appetite_for_risk
                   , MAX(investment_objective)                         AS investment_objective
                   , MAX(expected_investment_period)                   AS expected_investment_period
                   , MAX(have_professional_certificate)                AS have_professional_certificate
                   , MAX(professional_certificate)                     AS professional_certificate
                   , MAX(loan_to_invested_money_ratio)                 AS loan_to_invested_money_ratio
                   , MAX(preferred_investment_assets)                  AS preferred_investment_assets
                   , MAX(foregin_currencies)                           AS foregin_currencies
                   , MAX(duration_of_investment_in_securities)         AS duration_of_investment_in_securities
                   , MAX(margin_trade_times_5year)                     AS margin_trade_times_5year
                   , MAX(have_traded_overseas_5year)                   AS have_traded_overseas_5year
                   , MAX(overseas_traded_times_5year)                  AS overseas_traded_times_5year
                   , MAX(overseas_traded_country_5year)                AS overseas_traded_country_5year
                   , MAX(have_stock_investment_experience)             AS have_stock_investment_experience
                   , MAX(have_bond_investment_experience)              AS have_bond_investment_experience
                   , MAX(have_fund_investment_experience)              AS have_fund_investment_experience
                   , MAX(have_fx_or_derivatives_investment_experience) AS have_fx_or_derivatives_investment_experience
              FROM (
                       SELECT member_id
                            , CASE
                                  WHEN attr_type = 1001 AND GET_JSON_OBJECT(attr_value, '$.value') = 1 THEN 'Low'
                                  WHEN attr_type = 1001 AND GET_JSON_OBJECT(attr_value, '$.value') = 2 THEN 'Medium'
                                  WHEN attr_type = 1001 AND GET_JSON_OBJECT(attr_value, '$.value') = 3 THEN 'High'
                                  WHEN attr_type = 1001
                                      THEN GET_JSON_OBJECT(attr_value, '$.value') END              AS investment_knowledge_and_experience          -- 投资知识/经验
                            , CASE
                                  WHEN attr_type = 1002 AND GET_JSON_OBJECT(attr_value, '$.value') = 1 THEN 'Low'
                                  WHEN attr_type = 1002 AND GET_JSON_OBJECT(attr_value, '$.value') = 2 THEN 'Medium'
                                  WHEN attr_type = 1002 AND GET_JSON_OBJECT(attr_value, '$.value') = 3 THEN 'High'
                                  WHEN attr_type = 1002
                                      THEN GET_JSON_OBJECT(attr_value, '$.value') END              AS appetite_for_risk                            -- 风险偏好
                            , CASE
                                  WHEN attr_type = 1003 AND GET_JSON_OBJECT(attr_value, '$.value') = 1
                                      THEN 'Protection of Capital'
                                  WHEN attr_type = 1003 AND GET_JSON_OBJECT(attr_value, '$.value') = 2 THEN 'Income'
                                  WHEN attr_type = 1003 AND GET_JSON_OBJECT(attr_value, '$.value') = 3 THEN 'Balanced'
                                  WHEN attr_type = 1003 AND GET_JSON_OBJECT(attr_value, '$.value') = 4
                                      THEN 'Growth of Capital'
                                  WHEN attr_type = 1003 AND GET_JSON_OBJECT(attr_value, '$.value') = 5
                                      THEN 'Create Savings for Retirement'
                                  WHEN attr_type = 1003 AND GET_JSON_OBJECT(attr_value, '$.value') = 6
                                      THEN 'Project financing'
                                  WHEN attr_type = 1003 AND GET_JSON_OBJECT(attr_value, '$.value') = 7
                                      THEN 'Purchase an asset (for example: real estate, or vehicle)'
                                  WHEN attr_type = 1003
                                      THEN GET_JSON_OBJECT(attr_value, '$.value') END              AS investment_objective                         -- 投资目标
                            , CASE
                                  WHEN attr_type = 1004 AND GET_JSON_OBJECT(attr_value, '$.value') = 1001
                                      THEN 'Short term (less than 1 year)'
                                  WHEN attr_type = 1004 AND GET_JSON_OBJECT(attr_value, '$.value') = 1002
                                      THEN 'Medium term (1 year-5 years)'
                                  WHEN attr_type = 1004 AND GET_JSON_OBJECT(attr_value, '$.value') = 1003
                                      THEN 'Long term (more than 10 years)'
                                  WHEN attr_type = 1004
                                      THEN GET_JSON_OBJECT(attr_value, '$.value') END              AS expected_investment_period                   -- 预计投资时间（年）
                            , CASE
                                  WHEN attr_type = 1006 AND GET_JSON_OBJECT(attr_value, '$.value') = 0 THEN 'NO'
                                  WHEN attr_type = 1006 AND GET_JSON_OBJECT(attr_value, '$.value') = 1 THEN 'YES'
                                  WHEN attr_type = 1006
                                      THEN GET_JSON_OBJECT(attr_value, '$.value') END              AS have_professional_certificate                -- 是否有专业证书
                            , IF(attr_type = 1006, CONCAT_WS(',', TRANSFORM(ARRAY_SORT(
                                                                                    SPLIT(GET_JSON_OBJECT(attr_value, '$.inputValueCode'), ',')),
                                                                            x -> CASE
                                                                                     WHEN x IN (0, 5)
                                                                                         THEN GET_JSON_OBJECT(attr_value, '$.inputValue')
                                                                                     WHEN x = 1
                                                                                         THEN 'CPA/ACCA'
                                                                                     WHEN x = 2
                                                                                         THEN 'CFA'
                                                                                     WHEN x = 3
                                                                                         THEN 'CMA(1/2/3/4/5)'
                                                                                     WHEN x = 4
                                                                                         THEN 'FRM' END)),
                                 NULL)                                                             AS professional_certificate                     -- 专业证书
                            , CASE
                                  WHEN attr_type = 1005 AND GET_JSON_OBJECT(attr_value, '$.value') = 1 THEN '0%'
                                  WHEN attr_type = 1005 AND GET_JSON_OBJECT(attr_value, '$.value') = 2 THEN '1-50%'
                                  WHEN attr_type = 1005 AND GET_JSON_OBJECT(attr_value, '$.value') = 3 THEN '>50%'
                                  WHEN attr_type = 1005 THEN GET_JSON_OBJECT(attr_value, '$.value')
                           END                                                                     AS loan_to_invested_money_ratio
                            , CASE
                                  WHEN attr_type = 1007 AND GET_JSON_OBJECT(attr_value, '$.value') = 1
                                      THEN 'Saudi Riyal'
                                  WHEN attr_type = 1007 AND GET_JSON_OBJECT(attr_value, '$.value') = 99 THEN 'Other'
                                  WHEN attr_type = 1007 THEN GET_JSON_OBJECT(attr_value, '$.value')
                           END                                                                     AS preferred_investment_assets                  -- 首选资产
                            , `if`(attr_type = 1007, GET_JSON_OBJECT(attr_value, '$.inputValue'),
                                   NULL)                                                           AS foregin_currencies                           -- 投资的其它外币资产
                            , CASE
                                  WHEN attr_type = 1008 AND GET_JSON_OBJECT(attr_value, '$.value') = 1 THEN 'None'
                                  WHEN attr_type = 1008 AND GET_JSON_OBJECT(attr_value, '$.value') = 2 THEN '1-5'
                                  WHEN attr_type = 1008 AND GET_JSON_OBJECT(attr_value, '$.value') = 3 THEN 'Over 5'
                                  WHEN attr_type = 1008 THEN GET_JSON_OBJECT(attr_value, '$.value')
                           END                                                                     AS duration_of_investment_in_securities         -- 证券交易年数
                            , CASE
                                  WHEN attr_type = 1009 AND GET_JSON_OBJECT(attr_value, '$.value') = 1 THEN 'None'
                                  WHEN attr_type = 1009 AND GET_JSON_OBJECT(attr_value, '$.value') = 2 THEN '1-5'
                                  WHEN attr_type = 1009 AND GET_JSON_OBJECT(attr_value, '$.value') = 3 THEN 'Over 5'
                                  WHEN attr_type = 1009 THEN GET_JSON_OBJECT(attr_value, '$.value')
                           END                                                                     AS margin_trade_times_5year                     -- 过去5年中margin交易笔数
                            , CASE
                                  WHEN attr_type = 1010 AND GET_JSON_OBJECT(attr_value, '$.value') = 0 THEN 'NO'
                                  WHEN attr_type = 1010 AND GET_JSON_OBJECT(attr_value, '$.value') = 1 THEN 'YES'
                                  WHEN attr_type = 1010
                                      THEN GET_JSON_OBJECT(attr_value, '$.value') END              AS have_traded_overseas_5year                   -- 过去5年在海外是否有交易过证券
                            , `if`(attr_type = 1016, GET_JSON_OBJECT(attr_value, '$.value'), NULL) AS overseas_traded_times_5year                  -- 过去5年海外交易笔数
                            , `if`(attr_type = 1017, GET_JSON_OBJECT(attr_value, '$.value'), NULL) AS overseas_traded_country_5year                -- 过去5年海外交易的国家
                            , CASE
                                  WHEN attr_type = 1011 AND GET_JSON_OBJECT(attr_value, '$.value') = 0 THEN 'NO'
                                  WHEN attr_type = 1011 AND GET_JSON_OBJECT(attr_value, '$.value') = 1 THEN 'YES'
                                  WHEN attr_type = 1011
                                      THEN GET_JSON_OBJECT(attr_value, '$.value') END              AS have_stock_investment_experience             -- 有无股票投资经验
                            , CASE
                                  WHEN attr_type = 1012 AND GET_JSON_OBJECT(attr_value, '$.value') = 0 THEN 'NO'
                                  WHEN attr_type = 1012 AND GET_JSON_OBJECT(attr_value, '$.value') = 1 THEN 'YES'
                                  WHEN attr_type = 1012
                                      THEN GET_JSON_OBJECT(attr_value, '$.value') END              AS have_bond_investment_experience              -- 有无债券投资经验
                            , CASE
                                  WHEN attr_type = 1013 AND GET_JSON_OBJECT(attr_value, '$.value') = 0 THEN 'NO'
                                  WHEN attr_type = 1013 AND GET_JSON_OBJECT(attr_value, '$.value') = 1 THEN 'YES'
                                  WHEN attr_type = 1013
                                      THEN GET_JSON_OBJECT(attr_value, '$.value') END              AS have_fund_investment_experience              -- 有无基金投资经验
                            , CASE
                                  WHEN attr_type = 1014 AND GET_JSON_OBJECT(attr_value, '$.value') = 0 THEN 'NO'
                                  WHEN attr_type = 1014 AND GET_JSON_OBJECT(attr_value, '$.value') = 1 THEN 'YES'
                                  WHEN attr_type = 1014
                                      THEN GET_JSON_OBJECT(attr_value, '$.value') END              AS have_fx_or_derivatives_investment_experience -- 有无外汇或衍生品投资经验
                       FROM sahm_dwd.dwd_sa_pty_customer_investment_profile_di
                       WHERE ds = '${end_date}'
                         AND STATUS = 1       -- 有效
                         AND related_type = 2 -- 客户资料
                         AND attr_type IN
                             (1001, 1002, 1003, 1004, 1005, 1006, 1007, 1008, 1009, 1010, 1011, 1012, 1013, 1014, 1016,
                              1017)
                   )
              GROUP BY member_id
          ) cip
ON aa.member_id = cip.member_id;