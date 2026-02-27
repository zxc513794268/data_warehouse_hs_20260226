/*
@author:   junpeng.quan
@time:     2025/4/28 11:55
@version:  1.0.0
@desc:     运营-历史期权交易用户交易数据
@modify:
dws_sas_trd_client_trade_success_detail_di
dwd_sa_mkt_member_invitation_df
dws_sas_pub_user_first_data_df
dws_sas_pty_user_info_df
dws_sas_ast_client_asset_inf_di
dws_sas_trd_client_asset_jour_inf_di
dws_sas_ast_client_stock_inf_di
*/

INSERT OVERWRITE TABLE sahm_ads.ads_sa_email_client_option_trade_data_df
SELECT f.hs_no
     , t.member_id
     , u.deposit_attribution_channel
     , mi.inviter_member_id
     , f.reg_date
     , f.assets_in_date
     , `if`(t.first_trade_security_type = 8192, 1, 0) AS first_trade_option_status
     , a.us_net_asset
     , a.sa_net_asset
     , aj.asset_in_balance
     , h.option_holding_qty
     , h.option_holding_mkt
     , t.option_trade_qty_his
     , t.option_trade_commission_his
     , t.option_trade_agency_his
     , t.first_stock_option_trade_time
     , t.first_index_option_trade_time
     , t.first_option_trade_code
     , t.last_option_trade_time
     , t.curr_mth_stock_option_trade_qty
     , t.curr_mth_stock_option_trade_cnt
     , t.curr_mth_stock_option_trade_commission
     , t.curr_mth_index_option_trade_qty
     , t.curr_mth_index_option_trade_cnt
     , t.curr_mth_index_option_trade_commission
     , t.prev_mth_stock_option_trade_qty
     , t.prev_mth_stock_option_trade_cnt
     , t.prev_mth_stock_option_trade_commission
     , t.prev_mth_index_option_trade_qty
     , t.prev_mth_index_option_trade_cnt
     , t.prev_mth_index_option_trade_commission
     , t.curr_mth_sa_trade_cnt
     , t.curr_mth_us_stock_trade_cnt
     , t.prev_mth_sa_trade_cnt
     , t.prev_mth_us_stock_trade_cnt
     , t.total_sell_option_balance_his
     , t.total_buy_option_balance_his
     , `current_timestamp`()                          AS created_time
FROM ( -- 交易数据
         SELECT member_id
              , MAX(`if`(security_type = 8192, 1, 0))                                     AS option_trade_status
              , MIN_BY(security_type, sequence_no)                                        AS first_trade_security_type
              , SUM(`if`(security_type = 8192, total_quantity, 0))                        AS option_trade_qty_his
              , SUM(`if`(security_type = 8192, fare0, 0))                                 AS option_trade_commission_his
              , SUM(`if`(security_type = 8192, fare2 + fare4 + fare5 + fare8 + farex, 0)) AS option_trade_agency_his
              , MIN(`if`(security_type = 8192 AND COALESCE(product_type, 0) <> 2, trade_date,
                         NULL))                                                           AS first_stock_option_trade_time
              , MIN(`if`(security_type = 8192 AND product_type = 2, trade_date, NULL))    AS first_index_option_trade_time
              , MIN_BY(stock_code, `if`(security_type = 8192, created_time, NULL))        AS first_option_trade_code
              , MAX(`if`(security_type = 8192, trade_date, NULL))                         AS last_option_trade_time
              , SUM(`if`(
                 SUBSTR(trade_date, 1, 7) = SUBSTR('${exec_date}', 1, 7) AND security_type = 8192 AND
                 COALESCE(product_type, 0) <> 2,
                 total_quantity,
                 0))                                                                      AS curr_mth_stock_option_trade_qty
              , SUM(`if`(
                 SUBSTR(trade_date, 1, 7) = SUBSTR('${exec_date}', 1, 7) AND security_type = 8192 AND
                 COALESCE(product_type, 0) <> 2,
                 entrust_cnt,
                 0))                                                                      AS curr_mth_stock_option_trade_cnt
              , SUM(`if`(
                 SUBSTR(trade_date, 1, 7) = SUBSTR('${exec_date}', 1, 7) AND security_type = 8192 AND
                 COALESCE(product_type, 0) <> 2,
                 fare0,
                 0))                                                                      AS curr_mth_stock_option_trade_commission
              , SUM(`if`(
                 SUBSTR(trade_date, 1, 7) = SUBSTR('${exec_date}', 1, 7) AND security_type = 8192 AND product_type = 2,
                 total_quantity,
                 0))                                                                      AS curr_mth_index_option_trade_qty
              , SUM(`if`(
                 SUBSTR(trade_date, 1, 7) = SUBSTR('${exec_date}', 1, 7) AND security_type = 8192 AND product_type = 2,
                 entrust_cnt,
                 0))                                                                      AS curr_mth_index_option_trade_cnt
              , SUM(`if`(
                 SUBSTR(trade_date, 1, 7) = SUBSTR('${exec_date}', 1, 7) AND security_type = 8192 AND product_type = 2,
                 fare0,
                 0))                                                                      AS curr_mth_index_option_trade_commission

              , SUM(`if`(
                 SUBSTR(trade_date, 1, 7) = SUBSTR(ADD_MONTHS('${exec_date}', -1), 1, 7) AND security_type = 8192 AND
                 COALESCE(product_type, 0) <> 2,
                 total_quantity,
                 0))                                                                      AS prev_mth_stock_option_trade_qty
              , SUM(`if`(
                 SUBSTR(trade_date, 1, 7) = SUBSTR(ADD_MONTHS('${exec_date}', -1), 1, 7) AND security_type = 8192 AND
                 COALESCE(product_type, 0) <> 2,
                 entrust_cnt,
                 0))                                                                      AS prev_mth_stock_option_trade_cnt
              , SUM(`if`(
                 SUBSTR(trade_date, 1, 7) = SUBSTR(ADD_MONTHS('${exec_date}', -1), 1, 7) AND security_type = 8192 AND
                 COALESCE(product_type, 0) <> 2,
                 fare0,
                 0))                                                                      AS prev_mth_stock_option_trade_commission
              , SUM(`if`(
                 SUBSTR(trade_date, 1, 7) = SUBSTR(ADD_MONTHS('${exec_date}', -1), 1, 7) AND security_type = 8192 AND
                 product_type = 2,
                 total_quantity,
                 0))                                                                      AS prev_mth_index_option_trade_qty
              , SUM(`if`(
                 SUBSTR(trade_date, 1, 7) = SUBSTR(ADD_MONTHS('${exec_date}', -1), 1, 7) AND security_type = 8192 AND
                 product_type = 2,
                 entrust_cnt,
                 0))                                                                      AS prev_mth_index_option_trade_cnt
              , SUM(`if`(
                 SUBSTR(trade_date, 1, 7) = SUBSTR(ADD_MONTHS('${exec_date}', -1), 1, 7) AND security_type = 8192 AND
                 product_type = 2, fare0,
                 0))                                                                      AS prev_mth_index_option_trade_commission
              , SUM(`if`(SUBSTR(trade_date, 1, 7) = SUBSTR('${exec_date}', 1, 7) AND exchange_type = 'SA', entrust_cnt,
                         0))                                                              AS curr_mth_sa_trade_cnt
              , SUM(`if`(SUBSTR(trade_date, 1, 7) = SUBSTR('${exec_date}', 1, 7) AND exchange_type = 'P' AND
                         security_type <> 8192,
                         entrust_cnt,
                         0))                                                              AS curr_mth_us_stock_trade_cnt
              , SUM(`if`(
                 SUBSTR(trade_date, 1, 7) = SUBSTR(ADD_MONTHS('${exec_date}', -1), 1, 7) AND exchange_type = 'SA',
                 entrust_cnt,
                 0))                                                                      AS prev_mth_sa_trade_cnt
              , SUM(`if`(
                 SUBSTR(trade_date, 1, 7) = SUBSTR(ADD_MONTHS('${exec_date}', -1), 1, 7) AND exchange_type = 'P' AND
                 security_type <> 8192,
                 entrust_cnt,
                 0))                                                                      AS prev_mth_us_stock_trade_cnt
              , SUM(`if`(security_type = 8192 AND entrust_bs IN (1, 3), balance, 0))      AS total_buy_option_balance_his
              , SUM(`if`(security_type = 8192 AND entrust_bs IN (2, 4), balance, 0))      AS total_sell_option_balance_his
         FROM sahm_dws.dws_sas_trd_client_trade_success_detail_di
         WHERE ds <= '${exec_date}'
           AND status IN (1, 5)
           AND ((flag_bit & (2 + 4 + 8) = 0 AND security_type = 8192) OR security_type <> 8192)
         GROUP BY 1
     ) t
LEFT JOIN (
              SELECT member_id
                   , inviter_member_id
              FROM sahm_dwd.dwd_sa_mkt_member_invitation_df
              WHERE deleted = 0
                AND invited_node = 3
          ) mi
ON t.member_id = mi.member_id
LEFT JOIN (
              SELECT member_id
                   , hs_no
                   , reg_date
                   , assets_in_date
              FROM sahm_dws.dws_sas_pub_user_first_data_df
          ) f
ON t.member_id = f.member_id
LEFT JOIN (
              SELECT member_id
                   , deposit_attribution_channel
              FROM sahm_dws.dws_sas_pty_user_info_df
          ) u
ON t.member_id = u.member_id
LEFT JOIN (
              SELECT member_id
                   , SUM(`if`(money_type = 'USD', current_net_balance, 0)) AS us_net_asset
                   , SUM(`if`(money_type = 'SAR', current_net_balance, 0)) AS sa_net_asset
              FROM sahm_dws.dws_sas_ast_client_asset_inf_di
              WHERE ds = '${exec_date}'
              GROUP BY 1
          ) a
ON t.member_id = a.member_id
LEFT JOIN (
              SELECT member_id
                   , SUM(`if`(money_type = 'SAR', actual_balance / 3.75, actual_balance)) AS asset_in_balance
              FROM sahm_dws.dws_sas_trd_client_asset_jour_inf_di
              WHERE ds = '${exec_date}'
                AND business_type IN (1, 3)
              GROUP BY 1
          ) aj
ON t.member_id = aj.member_id
LEFT JOIN (
              SELECT member_id
                   , SUM(`if`(stock_type = 8192, current_quantity, 0)) AS option_holding_qty
                   , SUM(`if`(stock_type = 8192, market_value, 0))     AS option_holding_mkt
              FROM sahm_dws.dws_sas_ast_client_stock_inf_di
              WHERE ds = '${exec_date}'
              GROUP BY 1
          ) h
ON t.member_id = h.member_id
WHERE t.option_trade_status = 1
;