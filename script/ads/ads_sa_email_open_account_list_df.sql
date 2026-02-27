--@author:   junpeng.quan
--@time:     2024/8/1 15:20
--@version:  1.0.0
--@desc:     Sahm已开户用户信息数据
--@modify:
--@source:
-- dws_sas_pub_user_first_data_df
-- dwd_sas_acc_customer_asset_account_df
-- dwd_sas_acc_base_money_account_di
-- dwd_sas_pty_customer_identity_info_df
-- dwd_sas_pty_customer_base_info_df
-- dwd_sas_pty_account_owner_di
-- dwd_sas_agt_account_apply_df
-- dwd_sa_pty_customer_financial_profile_di
-- dwd_agt_member_fee_log_df
-- dwd_sa_pty_customer_investment_profile_di
-- dwd_sas_agt_margin_contract_di

SET hivevar:execution_date=${end_date};

CREATE TEMPORARY VIEW enum_mapping AS
SELECT MAP_FROM_ARRAYS(ARRAY(0, POW(2, 0), POW(2, 1), POW(2, 2), POW(2, 3), POW(2, 4), POW(2, 5), POW(2, 6), POW(2, 7),
                             POW(2, 8), POW(2, 9)),
                       ARRAY('NO_SETUP', 'BUY_FORBIDDEN', 'SELL_FORBIDDEN', 'TRUSTEE_FORBIDDEN', 'NEW_STOCK_FORBIDDEN',
                             'CANCEL_FORBIDDEN', 'DRAW_FORBIDDEN', 'SHORT_FORBIDDEN', 'BANK_FORBID_TO_WITHDRAWAL',
                             'FORBID_TO_STOCK_WITHDRAWAL', 'STOCK_SHORT_FORBIDDEN')) AS trade_limit_map;



INSERT OVERWRITE TABLE sahm_ads.ads_sa_email_open_account_list_df
SELECT f.hs_no             AS sahm_id
     , f.account_owner_id
     , aa.fund_account
     , bma.fund_account_type
     , CASE
           WHEN bma.fund_account_type = 'Comprehensive' AND mc.margin_type = 2 THEN 'MU'
           WHEN bma.fund_account_type = 'Comprehensive' AND mc.margin_type = 3 THEN 'FM'
           WHEN bma.fund_account_type IN ('Cash', 'Margin') THEN 'NA'
           ELSE 'N' END    AS product
     , cii.id_no
     , cii.id_type
     , cii.id_expiry_date
     , aa.csd_account_number
     , cbi.name_arabic
     , cbi.eng_name
     , ao.account_status
     , bma.fund_account_status
     , cbi.account_opening_data
     , cbi.date_of_birth
     , cbi.investor_type
     , cbi.nationality
     , cbi.gender
     , aay.init_risk
     , aay.finally_risk
     , cfp.source_of_income
     , cbi.opened_electronically_and_offline
     , ARRAY_JOIN(MAP_VALUES(TRANSFORM_VALUES(em.trade_limit_map,
                                              (k, v) -> IF(CAST(k AS INT) & bma.trade_limit_flag <> 0, v, NULL))),
                  ',')     AS trade_limit_flag
     , mfl.fee_code
     , mfl.fee_effective_date
     , cip.investment_objective
     , 'system'            AS created_by
     , 'system'            AS updated_by
     , CURRENT_TIMESTAMP() AS created_time
     , CURRENT_TIMESTAMP() AS updated_time
FROM ( -- 已开户用户
         SELECT client_id
              , hs_no
              , client_id
              , member_id
              , account_owner_id
         FROM sahm_dws.dws_sas_pub_user_first_data_df
         WHERE open_date <= '${execution_date}'
     ) f
LEFT JOIN
( -- 客户号与资金号对应关系
    SELECT member_id
         , fund_account
         , third_account AS csd_account_number
    FROM sahm_dwd.dwd_sas_acc_customer_asset_account_df
    WHERE status = 1 -- 正常数据
) aa
ON f.member_id = aa.member_id
LEFT JOIN
( -- 资金号相关数据
    SELECT id
         , CASE
               WHEN money_account_category = 1 THEN 'Cash'
               WHEN money_account_category = 2 THEN 'Margin'
               WHEN money_account_category = 3 THEN 'Comprehensive'
               ELSE money_account_category END AS fund_account_type -- 资金账号类型
         , CASE
               WHEN money_account_status = 1 THEN 'NORMAL'
               WHEN money_account_status = 2 THEN 'SUSPEND'
               WHEN money_account_status = 3 THEN 'LOST'
               WHEN money_account_status = 4 THEN 'CANCEL'
               WHEN money_account_status = 5 THEN 'DORMANT'
               WHEN money_account_status = 6 THEN 'TRANSFERING_IN'
               WHEN money_account_status = 7 THEN 'TRANSFERING_OUT'
               WHEN money_account_status = 8 THEN 'TRANSFER_FINISH'
               WHEN money_account_status = 9 THEN 'TRANSFER_DOWN_FINISH'
               ELSE money_account_status END   AS
                                                  fund_account_status
         , account_limit_flag                  AS trade_limit_flag
    FROM sahm_dwd.dwd_sas_acc_base_money_account_di
    WHERE ds = '${execution_date}'
) bma
ON aa.fund_account = bma.id
LEFT JOIN enum_mapping em
ON 1 = 1
LEFT JOIN
(
    SELECT member_id
         , sahm_decrypt_platform(id_no)  AS id_no
         , CASE
               WHEN id_kind = 100 THEN 'ID'
               WHEN id_kind = 103 THEN 'iqama'
               ELSE id_kind END          AS id_type
         , SUBSTR(id_no_end_date, 1, 10) AS id_expiry_date
    FROM sahm_dwd.dwd_sas_pty_customer_identity_info_df
    WHERE status = 1 -- 有效
      AND related_type = 2 -- 客户资料
) cii
ON f.member_id = cii.member_id
LEFT JOIN
( -- 用户基础信息
    SELECT member_id
         , name                                              AS name_arabic
         , english_name                                      AS eng_name
         , SUBSTR(opened_time, 1, 10)                        AS account_opening_data
         , birth_date                                        AS date_of_birth
         , CASE
               WHEN customer_type = 1 THEN 'Natural Person'
               WHEN customer_type = 2 THEN 'Institution' END AS investor_type
         , nationality_code                                  AS nationality
         , CASE
               WHEN gender = 1 THEN 'Male'
               WHEN gender = 2 THEN 'Female'
               ELSE 'Other' END                              AS gender
         , CASE
               WHEN source = 0 THEN 'Opened electronically'
               WHEN source = 1 THEN 'Opened offline'
               ELSE source END                               AS opened_electronically_and_offline
    FROM sahm_dwd.dwd_sas_pty_customer_base_info_df
    WHERE status = 1 -- 有效
) cbi
ON f.member_id = cbi.member_id
LEFT JOIN
(
    SELECT id
         , CASE
               WHEN account_owner_status = 1 THEN 'NORMAL'
               WHEN account_owner_status = 2 THEN 'SUSPEND'
               WHEN account_owner_status = 3 THEN 'LOST'
               WHEN account_owner_status = 4 THEN 'CANCEL'
               WHEN account_owner_status = 5 THEN 'DORMANT'
               WHEN account_owner_status = 6 THEN 'TRANSFERING_IN'
               WHEN account_owner_status = 7 THEN 'TRANSFERING_OUT'
               WHEN account_owner_status = 8 THEN 'TRANSFER_FINISH'
               WHEN account_owner_status = 9 THEN 'TRANSFER_DOWN_FINISH'
               ELSE account_owner_status END AS account_status
    FROM sahm_dwd.dwd_sas_pty_account_owner_di
    WHERE ds = '${execution_date}'

) ao
ON f.account_owner_id = ao.id
LEFT JOIN (
              SELECT member_id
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
                AND (cra_edd_init_level IS NOT NULL OR cra_edd_finally_level IS NOT NULL)
          ) aay
ON f.member_id = aay.member_id
LEFT JOIN
( -- 收入来源
    SELECT member_id
         , CONCAT_WS(',', TRANSFORM(SPLIT(source_of_income, ','), x-> CASE
                                                                          WHEN x = 1 THEN 'Salary'
                                                                          WHEN x = 2 THEN 'Business Income'
                                                                          WHEN x = 3 THEN 'Dividend3-Dividend'
                                                                          WHEN x = 4 THEN 'House Rent'
                                                                          WHEN x = 5 THEN 'Real estate'
                                                                          WHEN x = 6 THEN 'Stocks'
                                                                          WHEN x = 99
                                                                              THEN 'Other Income' END)) AS source_of_income
    FROM (
             SELECT member_id
                  , MAX_BY(IF(attr_type = 1003, GET_JSON_OBJECT(attr_value, '$.value'), NULL),
                           created_time) AS source_of_income
             FROM sahm_dwd.dwd_sa_pty_customer_financial_profile_di
             WHERE ds = '${execution_date}'
               AND status = 1       -- 有效
               AND related_type = 2 -- 客户资料
             GROUP BY member_id
         ) t
) cfp
ON f.member_id = cfp.member_id
LEFT JOIN
( -- 用户费用串信息
    SELECT fund_account
         , fee_code
         , SUBSTR(effective_date, 1, 10) AS fee_effective_date
    FROM sahm_dwd.dwd_agt_member_fee_log_df
    WHERE status = 1 -- 生效中
) mfl
ON aa.fund_account = mfl.fund_account
LEFT JOIN
(
    SELECT member_id
         , CASE
               WHEN GET_JSON_OBJECT(MAX_BY(attr_value, updated_time), '$.value') = 1 THEN 'Protection of Capital'
               WHEN GET_JSON_OBJECT(MAX_BY(attr_value, updated_time), '$.value') = 2 THEN 'Income'
               WHEN GET_JSON_OBJECT(MAX_BY(attr_value, updated_time), '$.value') = 3 THEN 'Balanced'
               WHEN GET_JSON_OBJECT(MAX_BY(attr_value, updated_time), '$.value') = 4 THEN 'Growth of Capital'
               WHEN GET_JSON_OBJECT(MAX_BY(attr_value, updated_time), '$.value') = 5
                   THEN 'Create Savings for Retirement'
               WHEN GET_JSON_OBJECT(MAX_BY(attr_value, updated_time), '$.value') = 6 THEN 'Project financing'
               WHEN GET_JSON_OBJECT(MAX_BY(attr_value, updated_time), '$.value') = 7 THEN 'Purchase an asset'
               ELSE GET_JSON_OBJECT(MAX_BY(attr_value, updated_time), '$.value') END AS investment_objective
    FROM sahm_dwd.dwd_sa_pty_customer_investment_profile_di
    WHERE ds = '${execution_date}'
      AND status = 1       -- 有效
      AND related_type = 2 --客户资料
      AND attr_type = 1003 -- 投资目的
    GROUP BY member_id
) cip
ON f.member_id = cip.member_id
LEFT JOIN
(
    SELECT fund_account
         , margin_type
    FROM sahm_dwd.dwd_sas_agt_margin_contract_di
    WHERE ds = '${execution_date}'
      AND margin_status = 2 -- 融资合约状态正常
) mc
ON aa.fund_account = mc.fund_account;