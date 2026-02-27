/*
@author:   junpeng.quan
@time:     2025/5/23 11:22
@version:  1.0.0
@desc:     
@modify:   
*/

SELECT hs_no                                                          AS `sahm id`
     , member_id                                                      AS `member id`
     , COALESCE(deposit_attribution_channel, '')                      AS `入金归因channle id`
     , COALESCE(inviter_member_id, '')                                AS `邀请人member id`
     , COALESCE(reg_date, '')                                         AS `首次注册时间`
     , COALESCE(assets_in_date, '')                                   AS `首次入资时间`
     , `if`(first_trade_option_status = 1, '是', '否')                AS `首次交易是否为期权`
     , FORMAT_NUMBER(COALESCE(us_net_asset, 0), 2)                    AS `当前美元净资产usd`
     , FORMAT_NUMBER(COALESCE(sa_net_asset, 0), 2)                    AS `当前沙币净资产sar`
     , FORMAT_NUMBER(COALESCE(asset_in_balance, 0), 2)                AS `历史入资usd`
     , FORMAT_NUMBER(COALESCE(option_holding_qty, 0), 0)              AS `当前期权持仓张数`
     , FORMAT_NUMBER(COALESCE(option_holding_mkt, 0), 2)              AS `当前期权持仓市值usd`
     , FORMAT_NUMBER(COALESCE(option_trade_qty_his, 0), 0)            AS `历史期权交易张数`
     , FORMAT_NUMBER(COALESCE(option_trade_commission_his, 0), 2)     AS `历史期权交易佣金usd`
     , FORMAT_NUMBER(COALESCE(option_trade_agency_his, 0), 2)         AS `历史期权交易代收费usd`
     , COALESCE(first_stock_option_trade_time, '')                    AS `首次股票期权交易时间`
     , COALESCE(first_index_option_trade_time, '')                    AS `首次指数期权交易时间`
     , COALESCE(first_option_trade_code, '')                          AS `首次期权交易标的`
     , COALESCE(last_option_trade_time, '')                           AS `最后期权交易时间`
     , FORMAT_NUMBER(COALESCE(curr_mth_stock_option_trade_qty, 0), 0) AS `当月股票期权交易张数`
     , FORMAT_NUMBER(COALESCE(curr_mth_stock_option_trade_cnt, 0), 0) AS `当月股票期权交易笔数`
     , FORMAT_NUMBER(COALESCE(curr_mth_stock_option_trade_commission, 0),
                     2)                                               AS `当月股票期权交易佣金`
     , FORMAT_NUMBER(COALESCE(curr_mth_index_option_trade_qty, 0), 0) AS `当月指数期权交易张数`
     , FORMAT_NUMBER(COALESCE(curr_mth_index_option_trade_cnt, 0), 0) AS `当月指数期权交易笔数`
     , FORMAT_NUMBER(COALESCE(curr_mth_index_option_trade_commission, 0),
                     2)                                               AS `当月指数期权交易佣金`
     , FORMAT_NUMBER(COALESCE(prev_mth_stock_option_trade_qty, 0), 0) AS `上月股票期权交易张数`
     , FORMAT_NUMBER(COALESCE(prev_mth_stock_option_trade_cnt, 0), 0) AS `上月股票期权交易笔数`
     , FORMAT_NUMBER(COALESCE(prev_mth_stock_option_trade_commission, 0),
                     2)                                               AS `上月股票期权交易佣金`
     , FORMAT_NUMBER(COALESCE(prev_mth_index_option_trade_qty, 0), 0) AS `上月指数期权交易张数`
     , FORMAT_NUMBER(COALESCE(prev_mth_index_option_trade_cnt, 0), 0) AS `上月指数期权交易笔数`
     , FORMAT_NUMBER(COALESCE(prev_mth_index_option_trade_commission, 0),
                     2)                                               AS `上月指数期权交易佣金`
     , FORMAT_NUMBER(COALESCE(curr_mth_sa_trade_cnt, 0), 0)           AS `当月沙股交易笔数`
     , FORMAT_NUMBER(COALESCE(curr_mth_us_stock_trade_cnt, 0), 0)     AS `当月美股（除期权）交易笔数`
     , FORMAT_NUMBER(COALESCE(prev_mth_sa_trade_cnt, 0), 0)           AS `上月沙股交易笔数`
     , FORMAT_NUMBER(COALESCE(prev_mth_us_stock_trade_cnt, 0), 0)     AS `上月美股（除期权）交易笔数`
     , FORMAT_NUMBER(COALESCE(total_sell_option_balance_his, 0) -
                     COALESCE(total_buy_option_balance_his, 0), 2)    AS `历史期权交易盈亏`
FROM sahm_ads.ads_sa_email_client_option_trade_data_df
ORDER BY member_id