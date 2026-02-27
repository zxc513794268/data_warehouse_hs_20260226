/*
@author:   junpeng.quan
@time:     2025/2/8 17:10
@version:  1.0.0
@desc:     dws用户持仓明细表
@modify:
dwd_sas_ast_us_security_holding_pat_di
dwd_sas_ast_us_security_holding_pat_new_di
dwd_sas_ast_security_holding_pat_di
dwd_sas_agt_settle_margin_ratio_di
dwd_sas_acc_customer_fund_account_df
dwd_sas_agt_risk_security_calc_backup_di
dwd_sas_trd_trade_view_for_app_di
dim_sa_pub_stock_basic_inf_df
dws_sas_var_stock_price_inf_di
*/

-- 聚合各市场用户持仓数据
DROP VIEW IF EXISTS all_holding;

CREATE TEMPORARY VIEW all_holding AS
SELECT uhp.client_id
     , uhp.fund_account
     , uhp.trade_date
     , uhp.exchange_type
     , uhp.money_type
     , uhp.stock_id
     , uhp.stock_code
     , uhp.stock_name
     , uhp.stock_name_en
     , uhp.stock_type
     , uhp.position_status -- 做多做空状态: 1-做多, 2-做空
     , uhp.current_share
     , uhp.cost_price      -- 成本价:如果持股股票成本价为0, 成本价 = 累计买入金额/累计买入数量, 否则成本价 = 持股股票成本价(港股同逻辑)
     , uhp.hq_stock_code   -- 期权代码转为行情股票代码
     , uhp.deri_stock_code -- 美股期权对应正股/港股涡轮牛熊对应正股
     , uhp.holding_balance_share
     , uhp.need_settle_in_from_party
     , uhp.other_freeze_balance_share
     , uhp.law_freeze_balance_share
     , uhp.inflated_share
     , uhp.trade_platform
     , uhp.last_trade_date
     , uhp.balance_log_date
     , uhp.from_source_id
     , uhp.account_owner_id
     , uhp.asset_account_id
     , uhp.trade_freeze_balance_share
     , uhp.today_trade_buy_share
     , uhp.today_trade_sell_share
     , uhp.balance_share_cost_price
     , uhp.status
     , uhp.verify_md5
     , uhp.flag_bit
     , uhp.features
     , uhp.create_time_utc
     , uhp.update_time_utc
     , uhp.total_sell_amount
     , uhp.total_buy_amount
     , uhp.total_sell_qty
     , uhp.total_buy_qty
     , uhp.version
     , uhp.break_even_price
     , uhp.total_sell_fee
     , uhp.total_buy_fee
     , uhp.break_even_price_from_settle
     , uhp.view_status_bit
     , uhp.short_total_buy_amount
     , uhp.short_total_sell_amount
     , uhp.short_total_sell_qty
     , uhp.short_total_buy_qty
     , uhp.short_total_sell_fee
     , uhp.short_total_buy_fee
     , uhp.settle_t1_share
     , uhp.settle_t2_share
     , uhp.trade_netting_share
     , uhp.plate
     , uhp.market_cap
     , uhp.margin_ratio
     , uhp.credit_ratio
     , uhp.fx_hk_rate
     , uhp.mortgage_value
     , uhp.init_margin_amount
     , uhp.current_share_after_clearing
     , uhp.custodian_id
     , uhp.keep_margin_amount
     , uhp.first_holding_date
     , uhp.last_holding_date
     , uhp.total_sell_amount_after_settle
     , uhp.total_buy_amount_after_settle
     , uhp.short_total_sell_amount_settle
     , uhp.short_total_buy_amount_settle
     , uhpn.init_margin_item
     , uhpn.security_mortgage_item
     , uhpn.maintain_margin_item
FROM (
         SELECT client_id
              , fund_account
              , trade_date
              , 'P'                                   AS exchange_type
              , currency                              AS money_type
              , stock_id
              , stock_code
              , stock_name
              , security_english_name                 AS stock_name_en
              , stock_type
              , position_status                                          -- 做多做空状态: 1-做多, 2-做空
              , current_share
              , CASE
                    WHEN balance_share_cost_price = 0 THEN (total_buy_amount / total_buy_qty)
                    ELSE balance_share_cost_price END AS cost_price      -- 成本价:如果持股股票成本价为0, 成本价 = 累计买入金额/累计买入数量, 否则成本价 = 持股股票成本价(港股同逻辑)
              , CASE
                    WHEN stock_type = '8192' THEN CONCAT(SUBSTRING_INDEX(stock_code, ' ', 1),
                                                         SUBSTR(SUBSTRING_INDEX(stock_code, ' ', -1), 1, 7), CAST(ROUND(
                                    (SUBSTR(SUBSTRING_INDEX(stock_code, ' ', -1), 8) / 1000) * 10000,
                                    0) AS INT)) END   AS hq_stock_code   -- 期权代码转为行情股票代码
              , SPLIT(stock_code, '\\\s+')[0]         AS deri_stock_code -- 美股期权对应正股/港股涡轮牛熊对应正股
              , holding_balance_share
              , need_settle_in_from_party
              , other_freeze_balance_share
              , law_freeze_balance_share
              , inflated_share
              , trade_platform
              , last_trade_date
              , balance_log_date
              , from_source_id
              , account_owner_id
              , asset_account_id
              , trade_freeze_balance_share
              , today_trade_buy_share
              , today_trade_sell_share
              , balance_share_cost_price
              , status
              , verify_md5
              , flag_bit
              , features
              , create_time_utc
              , update_time_utc
              , total_sell_amount
              , total_buy_amount
              , total_sell_qty
              , total_buy_qty
              , version
              , break_even_price
              , total_sell_fee
              , total_buy_fee
              , break_even_price_from_settle
              , view_status_bit
              , short_total_buy_amount
              , short_total_sell_amount
              , short_total_sell_qty
              , short_total_buy_qty
              , short_total_sell_fee
              , short_total_buy_fee
              , settle_t1_share
              , settle_t2_share
              , trade_netting_share
              , plate
              , market_cap
              , margin_ratio
              , credit_ratio
              , fx_hk_rate
              , mortgage_value
              , init_margin_amount
              , current_share_after_clearing
              , custodian_id
              , keep_margin_amount
              , first_holding_date
              , last_holding_date
              , total_sell_amount_after_settle
              , total_buy_amount_after_settle
              , short_total_sell_amount_settle
              , short_total_buy_amount_settle
         FROM sahm_dwd.dwd_sas_ast_us_security_holding_pat_di
         WHERE ds = '${last_biz_date}'
           AND (COALESCE(current_share, 0) <> 0 OR COALESCE(holding_balance_share, 0) <> 0)
     ) uhp
LEFT JOIN
( -- 补充期权保证金数据
    SELECT fund_account
         , currency
         , stock_code
         , init_margin_item
         , security_mortgage_item
         , maintain_margin_item
    FROM (
             SELECT fund_account
                  , currency
                  , stock_code
                  , init_margin_item
                  , security_mortgage_item
                  , maintain_margin_item
                  , ROW_NUMBER() OVER (PARTITION BY fund_account,currency,stock_code ORDER BY trigger_type DESC,update_time_utc DESC) AS rn
             FROM sahm_dwd.dwd_sas_ast_us_security_holding_pat_new_di
             WHERE ds = '${last_us_trade_date}'
               AND (COALESCE(current_share, 0) <> 0 OR COALESCE(holding_balance_share, 0) <> 0)
         )
    WHERE rn = 1
) uhpn
ON uhp.fund_account = uhpn.fund_account AND uhp.money_type = uhpn.currency AND uhp.stock_code = uhpn.stock_code
UNION ALL
SELECT client_id
     , fund_account
     , trade_date
     , exchange_type
     , currency              AS              money_type
     , stock_id
     , stock_code
     , stock_name
     , security_english_name AS              stock_name_en
     , stock_type
     , position_status
     , current_share
     , CASE
           WHEN CAST(balance_share_cost_price AS DECIMAL(10, 0)) = 0 THEN total_buy_amount / total_buy_quantity
           ELSE balance_share_cost_price END cost_price
     , CONCAT(stock_code)    AS              hq_stock_code
     , stock_code            AS              deri_stock_code
     , holding_balance_share
     , need_settle_in_from_party
     , other_freeze_balance_share
     , law_freeze_balance_share
     , inflated_share
     , trade_platform
     , last_trade_date
     , balance_log_date
     , from_source_id
     , account_owner_id
     , asset_account_id
     , trade_freeze_balance_share
     , today_trade_buy_share
     , today_trade_sell_share
     , balance_share_cost_price
     , status
     , verify_md5
     , flag_bit
     , features
     , create_time_utc
     , update_time_utc
     , total_sell_amount
     , total_buy_amount
     , total_sell_quantity
     , total_buy_quantity
     , version
     , break_even_price
     , total_sell_fee
     , total_buy_fee
     , break_even_price_from_settle
     , view_status_bit
     , short_total_buy_amount
     , short_total_sell_amount
     , short_total_sell_quantity
     , short_total_buy_quantity
     , short_total_sell_fee
     , short_total_buy_fee
     , settle_t1_share
     , settle_t2_share
     , trade_netting_share
     , plate
     , NULL                  AS              market_cap
     , margin_ratio
     , credit_ratio
     , fx_hk_rate
     , mortgage_value
     , init_margin_amount
     , current_share_after_clearing
     , custodian_id
     , keep_margin_amount
     , first_holding_date
     , last_holding_date
     , total_sell_amount_after_settle
     , total_buy_amount_after_settle
     , short_total_sell_amount_settle
     , short_total_buy_amount_settle
     , NULL                  AS              init_margin_item
     , NULL                  AS              security_mortgage_item
     , NULL                  AS              maintain_margin_item
FROM sahm_dwd.dwd_sas_ast_security_holding_pat_di
WHERE ds = '${last_biz_date}'
  AND (COALESCE(current_share, 0) <> 0 OR COALESCE(holding_balance_share, 0) <> 0);


-- 关联其它表获取所需信息
DROP VIEW IF EXISTS basic_join_info;

CREATE TEMPORARY VIEW basic_join_info AS
SELECT h.client_id
     , h.fund_account
     , h.trade_date
     , h.exchange_type
     , h.money_type
     , h.stock_code
     , h.stock_name
     , h.stock_name_en
     , h.stock_type
     , h.current_share
     , h.position_status
     , h.cost_price
     , h.hq_stock_code
     , IF(h.exchange_type <> 'P', b.linked_stock, h.deri_stock_code)                  AS deri_stock_code
     , CASE
           WHEN h.position_status = 1 AND m.margin_switch = 1 THEN COALESCE(m.init_margin_ratio, 1)
           WHEN h.position_status = 2 AND m.short_switch = 1 THEN COALESCE(m.init_short_margin_ratio, 1)
           ELSE 1 END                                                                 AS init_margin_ratio    -- 初始保证金比率(分做多做空)
     , COALESCE(m.short_interest_ratio, 1)                                            AS short_interest_ratio -- 融卷利率
     , CASE
           WHEN h.position_status = 1 AND m.margin_switch = 1 THEN COALESCE(m.keep_margin_ratio, 1)
           WHEN h.position_status = 2 AND m.short_switch = 1 THEN COALESCE(m.keep_short_margin_ratio, 1)
           ELSE 1 END                                                                 AS keep_margin_ratio    -- 维持保证金比率(分做多做空)
     , IF(b.suspend_days > 3 AND h.exchange_type = 'P', 0,
          COALESCE(h.current_share * p.last_price * COALESCE(b.contract_size, 1), 0)) AS market_value         -- 市值
     , u.member_id
     , p.last_price
     , b.suspens_date
     , b.stock_name_tc
     , b.delivery_quantity
     , h.holding_balance_share
     , h.need_settle_in_from_party
     , h.other_freeze_balance_share
     , h.law_freeze_balance_share
     , h.inflated_share
     , h.trade_platform
     , h.last_trade_date
     , b.stock_status
     , h.balance_log_date
     , h.from_source_id
     , h.account_owner_id
     , h.asset_account_id
     , h.trade_freeze_balance_share
     , h.today_trade_buy_share
     , h.today_trade_sell_share
     , h.balance_share_cost_price
     , h.status
     , h.verify_md5
     , h.flag_bit
     , h.features
     , h.create_time_utc
     , h.update_time_utc
     , h.total_sell_amount
     , h.total_buy_amount
     , h.total_sell_qty
     , h.total_buy_qty
     , h.version
     , h.break_even_price
     , h.total_sell_fee
     , h.total_buy_fee
     , h.break_even_price_from_settle
     , h.view_status_bit
     , h.short_total_buy_amount
     , h.short_total_sell_amount
     , h.short_total_sell_qty
     , h.short_total_buy_qty
     , h.short_total_sell_fee
     , h.short_total_buy_fee
     , h.settle_t1_share
     , h.settle_t2_share
     , h.trade_netting_share
     , h.plate
     , h.market_cap
     , h.margin_ratio
     , h.credit_ratio
     , h.fx_hk_rate
     , h.mortgage_value
     , h.init_margin_amount
     , h.current_share_after_clearing
     , h.custodian_id
     , h.keep_margin_amount
     , h.first_holding_date
     , h.last_holding_date
     , h.total_sell_amount_after_settle
     , h.total_buy_amount_after_settle
     , h.short_total_sell_amount_settle
     , h.short_total_buy_amount_settle
     , b.stock_type                                                                   AS stock_type_en
     , h.init_margin_item
     , h.security_mortgage_item
     , h.maintain_margin_item
     , m.margin_switch
     , b.product_type
     , b.is_va_etf
     , scb.corp_action_value
     , scb.corp_action_init_margin
     , scb.corp_action_mainten_margin
FROM all_holding h
LEFT JOIN
(
    SELECT exchange_type
         , stock_code
         , linked_stock
         , CAST(delivery_quantity AS DECIMAL(32, 9)) AS delivery_quantity
         , CAST(contract_size AS DECIMAL(32, 9))     AS contract_size
         , suspend_date                              AS suspens_date -- 退市日期/过期日期
         , stock_name_tc
         , status                                    AS stock_status -- 股票状态
         , stock_type
         , product_type
         , is_va_etf
         , suspend_days
    FROM sahm_dim.dim_sa_pub_stock_basic_inf_df -- 股票基础信息
    WHERE ds = '${exec_date}'
) b
ON h.exchange_type = b.exchange_type AND h.stock_code = b.stock_code
LEFT JOIN
(
    SELECT market_type
         , stock_code
         , last_price
    FROM sahm_dws.dws_sas_var_stock_price_inf_di -- 股票价格信息
    WHERE ds = '${exec_date}'
) p
ON h.exchange_type = p.market_type AND h.stock_code = p.stock_code
LEFT JOIN
(
    SELECT exchange_type
         , stock_code
         , init_margin_ratio                           -- 初始保证金比率
         , init_short_margin_ratio                     -- 沽空初始保证金比率
         , short_interest_rate AS short_interest_ratio -- 融卷利率
         , keep_margin_ratio                           -- 维持保证金比率
         , keep_short_margin_ratio                     -- 沽空维持保证金比率
         , margin_switch
         , short_switch
    FROM sahm_dwd.dwd_sas_agt_settle_margin_ratio_di -- 保证金利率表
    WHERE ds = '${last_biz_date}'
      AND data_status = 1
      AND '${last_biz_date}' BETWEEN DATE_FORMAT(effective_date, 'yyyy-MM-dd') AND DATE_FORMAT(expiration_date
        , 'yyyy-MM-dd')
      AND mode_type = 1 -- 保证金模式
) m
ON h.exchange_type = m.exchange_type AND h.stock_code = m.stock_code
LEFT JOIN
(
    SELECT member_id
         , fund_account
    FROM sahm_dwd.dwd_sas_acc_customer_fund_account_df
    GROUP BY member_id
           , fund_account
) u
ON h.fund_account = u.fund_account
LEFT JOIN
( -- 公司行动相关风控证券指标
    SELECT fund_account
         , exchange_type
         , stock_code
         , corp_action_value
         , corp_action_init_margin
         , corp_action_mainten_margin
    FROM sahm_dwd.dwd_sas_agt_risk_security_calc_backup_di
    WHERE ds = '${last_biz_date}'
) scb
ON h.fund_account = scb.fund_account AND h.exchange_type = scb.exchange_type AND h.stock_code = scb.stock_code;

-- 插入数据
INSERT OVERWRITE TABLE sahm_dws.dws_sas_ast_client_stock_inf_di PARTITION (ds)
SELECT /*+ COALESCE(1) */
       '${exec_date}'                  AS init_date
     , a.exchange_type                AS exchange_type
     , money_type
     , a.fund_account                 AS stock_account
     , member_id
     , client_id
     , a.stock_code                   AS stock_code
     , deri_stock_code
     , stock_name_tc
     , stock_name_en
     , stock_name
     , COALESCE(current_share, 0)     AS current_quantity
     , COALESCE(delivery_quantity, 1) AS delivery_quantity
     , 0                              AS correct_quantity
     , COALESCE(last_price, 0)        AS last_price
     , COALESCE(cost_price, 0)        AS cost_price
     , stock_type
     , position_status
     , init_margin_ratio
     , short_interest_ratio
     , keep_margin_ratio
     , CASE
           WHEN stock_type = '8192' THEN ABS(COALESCE(init_margin_item, 0))
           WHEN stock_type <> '8192' THEN ABS(COALESCE(market_value * init_margin_ratio, 0))
           ELSE 0 END                 AS margin_init_amount
     , CASE
           WHEN stock_type = '8192' THEN ABS(COALESCE(maintain_margin_item, 0))
           WHEN stock_type <> '8192' THEN ABS(COALESCE(market_value * keep_margin_ratio, 0))
           ELSE 0 END                 AS margin_keep_amount
     , market_value
     , CASE
           WHEN stock_type <> '8192' AND position_status = 1 THEN market_value * (1 - init_margin_ratio)
           WHEN stock_type <> '8192' AND position_status = 2 THEN market_value * (1 + init_margin_ratio)
           WHEN stock_type = '8192' AND position_status = 1 THEN 0
           WHEN stock_type = '8192' AND position_status = 2 THEN COALESCE(security_mortgage_item, 0)
           ELSE 0 END                 AS margin_value -- 可抵押价值：position_status = 1 做多:市值*（1-初始保证金比率） position_status = 2 做空:市值*（1+初始保证金比率）
     , hq_stock_code
     , suspens_date
     , holding_balance_share
     , need_settle_in_from_party
     , other_freeze_balance_share
     , law_freeze_balance_share
     , inflated_share
     , trade_platform
     , CAST(b.last_trade_date AS INT) AS last_trade_date
     , stock_status
     , CURRENT_TIMESTAMP()            AS created_time
     , CURRENT_TIMESTAMP()            AS updated_time
     , from_source_id
     , account_owner_id
     , asset_account_id
     , trade_freeze_balance_share
     , today_trade_buy_share
     , today_trade_sell_share
     , balance_share_cost_price
     , status
     , verify_md5
     , flag_bit
     , features
     , create_time_utc
     , update_time_utc
     , total_sell_amount
     , total_buy_amount
     , total_sell_qty
     , total_buy_qty
     , version
     , break_even_price
     , total_sell_fee
     , total_buy_fee
     , break_even_price_from_settle
     , view_status_bit
     , short_total_buy_amount
     , short_total_sell_amount
     , short_total_sell_qty
     , short_total_buy_qty
     , short_total_sell_fee
     , short_total_buy_fee
     , settle_t1_share
     , settle_t2_share
     , trade_netting_share
     , plate
     , market_cap
     , margin_ratio
     , credit_ratio
     , fx_hk_rate
     , mortgage_value
     , init_margin_amount
     , current_share_after_clearing
     , custodian_id
     , keep_margin_amount
     , first_holding_date
     , last_holding_date
     , total_sell_amount_after_settle
     , total_buy_amount_after_settle
     , short_total_sell_amount_settle
     , short_total_buy_amount_settle
     , stock_type_en
     , margin_switch
     , product_type
     , is_va_etf
     , corp_action_value
     , corp_action_init_margin
     , corp_action_mainten_margin
     , '${exec_date}'                  AS ds
FROM basic_join_info a
LEFT JOIN
(
    SELECT REPLACE(MAX(trade_date), '-', '') AS last_trade_date
         , fund_account
         , exchange_type
         , stock_code
    FROM sahm_dwd.dwd_sas_trd_trade_view_for_app_di
    WHERE ds <= '${exec_date}'
      AND status IN (1, 5)
    GROUP BY fund_account
           , exchange_type
           , stock_code
) b
ON a.fund_account = b.fund_account AND a.exchange_type = b.exchange_type AND a.stock_code = b.stock_code;