/*
@author:   junpeng.quan
@time:     2025/1/22 16:12
@version:  1.0.0
@desc:     用户画像-资产属性数据
@modify:   
*/

-- 汇率
DROP VIEW IF EXISTS settle_exchange_rate;

CREATE TEMPORARY VIEW settle_exchange_rate AS
SELECT balance_log_date
     , origin_currency
     , rate
FROM sahm_dim.dim_sa_pub_settle_exchange_rate_df
WHERE balance_log_date <= '${exec_date}'
  AND exchange_rate_type = 2
  AND dest_currency = 'SAR'
  AND calculate_method = 0
  AND data_status = 1
GROUP BY balance_log_date
       , origin_currency
       , rate;


-- 用户资产数据
DROP VIEW IF EXISTS asset_inf;

CREATE TEMPORARY VIEW asset_inf AS
SELECT init_date
     , member_id
     , SUM(`if`(money_type = 'USD', current_net_balance, 0)) AS net_balance_usd
     , SUM(`if`(money_type = 'SAR', current_net_balance, 0)) AS net_balance_sar
     , SUM(stock_balance * rate)                             AS stock_balance
     , SUM(fund_balance * rate)                              AS fund_balance
     , SUM(onload_balance * rate)                            AS onload_balance
     , SUM(inflated_balance * rate)                          AS inflated_balance
     , SUM(freeze_balance * rate)                            AS freeze_balance
     , SUM(current_net_balance * rate)                       AS current_net_balance
     , SUM(bfo_net_balance * rate)                           AS initial_net_balance
     , SUM(bfo_stock_balance * rate)                         AS initial_stock_balance
     , SUM(bfo_fund_balance * rate)                          AS initial_fund_balance
     , SUM(`if`(money_type = 'USD', stock_balance, 0))       AS us_stock_balance
     , SUM(`if`(money_type = 'SAR', stock_balance, 0))       AS sa_stock_balance
     , SUM(`if`(money_type = 'USD', fund_balance, 0))        AS us_fund_balance
     , SUM(`if`(money_type = 'SAR', fund_balance, 0))        AS sa_fund_balance
     , SUM(`if`(money_type = 'USD', current_net_balance, 0)) AS us_net_balance
     , SUM(`if`(money_type = 'SAR', current_net_balance, 0)) AS sa_net_balance
FROM (
         SELECT ai.init_date
              , ai.member_id
              , ai.stock_balance
              , ai.fund_balance
              , ai.onload_balance
              , ai.inflated_balance
              , ai.freeze_balance
              , ai.current_net_balance
              , ai.bfo_net_balance
              , ai.bfo_stock_balance
              , ai.bfo_fund_balance
              , ai.money_type
              , IF(ai.money_type = 'SAR', 1, er.rate) AS rate
         FROM sahm_dws.dws_sas_ast_client_asset_inf_di ai
         LEFT JOIN settle_exchange_rate er
         ON ai.init_date = er.balance_log_date AND ai.money_type = er.origin_currency
         WHERE ai.ds BETWEEN DATE_SUB('${exec_date}', 6) AND '${exec_date}'
     )
GROUP BY init_date
       , member_id;


-- 用户出入金数据
DROP VIEW IF EXISTS asset_jour;

CREATE TEMPORARY VIEW asset_jour AS
SELECT init_date
     , member_id
     , SUM(IF(business_type IN (1, 3), actual_balance * rate, 0))          AS total_deposit_assets_amount
     , SUM(IF(business_type IN (1, 3), 1, 0))                              AS total_deposit_assets_count
     , SUM(IF(business_type = 1, actual_balance * rate, 0))                AS total_deposit_fund_amount
     , SUM(IF(business_type = 1, 1, 0))                                    AS total_deposit_fund_count
     , SUM(IF(business_type = 3, actual_balance * rate, 0))                AS total_stock_transfer_amount
     , SUM(IF(business_type = 3, 1, 0))                                    AS total_stock_transfer_count
     , SUM(IF(business_type IN (2, 4), actual_balance * rate, 0))          AS total_withdrawal_assets_amount
     , SUM(IF(business_type IN (2, 4), 1, 0))                              AS total_withdrawal_assets_count
     , SUM(IF(business_type = 2, actual_balance * rate, 0))                AS total_withdrawal_fund_amount
     , SUM(IF(business_type = 2, 1, 0))                                    AS total_withdrawal_fund_count
     , SUM(IF(business_type = 4, actual_balance * rate, 0))                AS total_withdrawal_stock_amount
     , SUM(IF(business_type = 4, 1, 0))                                    AS total_withdrawal_stock_count
     , MIN_BY(actual_balance * rate,
              IF(business_type = 3, CONCAT(occur_time, stock_code), NULL)) AS first_stock_transfer_in_amount
     , SUM(IF(SUBSTR(occur_time, 1, 10) = init_date AND business_type IN (2, 4), actual_balance * rate,
              0))                                                          AS current_date_withdrawal_amount
FROM (
         SELECT aj.ds                                 AS init_date
              , aj.member_id
              , aj.business_type
              , aj.actual_balance
              , IF(aj.money_type = 'SAR', 1, er.rate) AS rate
              , aj.occur_time
              , aj.stock_code
         FROM sahm_dws.dws_sas_trd_client_asset_jour_inf_di aj
         LEFT JOIN settle_exchange_rate er
         ON DATE_FORMAT(aj.occur_time, 'yyyy-MM-dd') = er.balance_log_date AND aj.money_type = er.origin_currency
         WHERE aj.ds = '${exec_date}'
           AND aj.business_type IN (1, 2, 3, 4)
     )
GROUP BY init_date
       , member_id;


-- 插入数据
INSERT OVERWRITE TABLE sahm_ads.ads_sa_user_profile_asset_attribute_di PARTITION (ds)
SELECT '${exec_date}'                                                    AS init_date
     , f.member_id
     , f.hs_no
     , f.client_id
     , f.bss_id
     , f.assets_in_date                                                  AS first_asset_time
     , f.assets_in_balance                                               AS first_asset_balance
     , f.deposit_date                                                    AS first_deposit_time
     , f.deposit_balance                                                 AS first_deposit_balance
     , ai.stock_balance
     , ai.fund_balance
     , ai.onload_balance
     , ai.inflated_balance
     , ai.freeze_balance
     , ai.current_net_balance
     , ai.initial_net_balance
     , ai.initial_stock_balance
     , ai.initial_fund_balance
     , aj.total_deposit_fund_amount - aj.total_withdrawal_fund_amount    AS net_deposit_balance
     , aj.total_stock_transfer_amount - aj.total_withdrawal_stock_amount AS net_transfer_balance
     , aj.total_deposit_assets_amount
     , aj.total_deposit_assets_count
     , aj.total_deposit_fund_amount
     , aj.total_deposit_fund_count
     , aj.total_stock_transfer_amount
     , aj.total_stock_transfer_count
     , aj.total_withdrawal_assets_amount
     , aj.total_withdrawal_assets_count
     , aj.total_withdrawal_fund_amount
     , aj.total_withdrawal_fund_count
     , aj.total_withdrawal_stock_amount
     , aj.total_withdrawal_stock_count
     , 'system'                                                          AS created_by
     , CURRENT_TIMESTAMP()                                               AS created_time
     , 'system'                                                          AS updated_by
     , CURRENT_TIMESTAMP()                                               AS updated_time
     , f.assets_out_balance                                              AS first_withdrawal_amount
     , aj.first_stock_transfer_in_amount
     , aj.current_date_withdrawal_amount / ai2.current_net_balance       AS withdrawal_assets_ratio
     , f.assets_out_date                                                 AS first_withdrawal_time
     , ai.us_stock_balance
     , ai.sa_stock_balance
     , ai.us_fund_balance
     , ai.sa_fund_balance
     , ai.us_net_balance
     , ai.sa_net_balance
     , ai3.last_7_days_average_net_balance
     , ai3.last_7_days_average_net_balance_sar
     , ai3.last_7_days_average_net_balance_usd
     , '${exec_date}'                                                    AS ds
FROM (
         SELECT member_id
              , hs_no
              , client_id
              , account_owner_id AS bss_id
              , deposit_date
              , deposit_balance
              , assets_in_date
              , assets_in_balance
              , assets_out_balance
              , assets_out_date
         FROM sahm_dws.dws_sas_pub_user_first_data_df
     ) f
LEFT JOIN asset_inf ai
ON f.member_id = ai.member_id AND ai.init_date = '${exec_date}'
LEFT JOIN asset_jour aj
ON f.member_id = aj.member_id
LEFT JOIN asset_inf ai2
ON f.member_id = ai2.member_id AND aj.current_date_withdrawal_amount > 0 AND DATE_ADD(ai2.init_date, 1) = '${exec_date}'
LEFT JOIN (
              SELECT member_id
                   , AVG(net_balance_usd)     AS last_7_days_average_net_balance_usd
                   , AVG(net_balance_sar)     AS last_7_days_average_net_balance_sar
                   , AVG(current_net_balance) AS last_7_days_average_net_balance
              FROM asset_inf
              GROUP BY member_id
          ) ai3
ON f.member_id = ai3.member_id
WHERE ai.member_id IS NOT NULL OR aj.member_id IS NOT NULL OR ai3.member_id IS NOT NULL;