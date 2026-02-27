--@author:   junpeng.quan
--@time:     2024/8/19 19:43
--@version:  1.0.0
--@desc:     沙特203合规报表, 设计方案链接: https://e5mgsch64p.feishu.cn/docx/I6m3dMzHlo8wQoxGsjDcS6GDndd
--@modify:
-- dim_sa_pub_settle_exchange_rate_df
-- dws_sas_trd_client_asset_jour_inf_di
-- dws_sas_trd_client_success_entrust_di
-- dwd_sas_agt_settle_margin_ratio_di
-- dwd_sas_trd_stock_trade_order_df
-- dwd_sas_trd_us_trade_order_df
-- dws_sas_ast_client_asset_inf_di
-- ads_sa_bss_report_fund_margin_control_di
-- dwd_sas_agt_risk_notify_df
-- dim_sa_pub_trade_date_df
-- dws_sas_trd_client_fund_jour_di
-- dws_sas_pty_user_info_df

-- 即期汇率
DROP VIEW IF EXISTS exchange_rate;

CREATE TEMPORARY VIEW exchange_rate AS
SELECT balance_log_date
     , dest_currency
     , rate
FROM sahm_dim.dim_sa_pub_settle_exchange_rate_df
WHERE balance_log_date BETWEEN '${start_date}' AND '${end_date}'
  AND data_status = 1        -- 有效数据
  AND exchange_rate_type = 3 -- 即期汇率
  AND calculate_method = 0   -- 乘法
  AND origin_currency = 'SAR' -- 源币种SAR
;

-- 资产转入转出信息
DROP VIEW IF EXISTS asset_jour;

CREATE TEMPORARY VIEW asset_jour AS
SELECT SUBSTR(occur_time, 1, 10) AS init_date
     , fund_account
     , money_type
     , business_type
     , ARRAY_JOIN(COLLECT_LIST(
                          `if`(business_type = 1, CONCAT_WS(':', money_type, ROUND(balance, 2)),
                               CONCAT(stock_code, ':',
                                      REGEXP_REPLACE(REGEXP_REPLACE(CAST(quantity AS STRING), '0+$', ''), '\\\\.$', ''),
                                      '@', ROUND(last_price, 4)))
                  ), ';')        AS deposit_remark
     , SUM(balance)              AS deposit_amount
FROM sahm_dws.dws_sas_trd_client_asset_jour_inf_di
WHERE ds = '${end_date}'
  AND SUBSTR(occur_time, 1, 10) BETWEEN '${start_date}' AND '${end_date}'
  AND business_type IN (1, 3) -- 1:入金,3:转入股票
GROUP BY SUBSTR(occur_time, 1, 10)
       , fund_account
       , money_type
       , business_type;

-- 追保平仓数据、强制平仓交易数据
DROP VIEW IF EXISTS margin_call_closeout_info;

CREATE TEMPORARY VIEW margin_call_closeout_info AS
SELECT t.init_date
     , t.fund_account
     , t.money_type
     , SUM(t.balance)                                AS margin_call_closeout_trd_amt
     , SUM(CASE
               WHEN t.entrust_bs = 2 THEN t.balance * COALESCE(m.init_margin_ratio, 1)
               WHEN t.entrust_bs = 3 THEN COALESCE(m.init_short_margin_ratio, 1)
               ELSE 0 END)                           AS margin_call_closeout_reduced_im
     , SUM(`if`(sto.id IS NOT NULL, t.balance, 0))   AS force_closeout_trd_amt
     , SUM(CASE
               WHEN sto.id IS NOT NULL AND t.entrust_bs = 2 THEN t.balance * COALESCE(m.init_margin_ratio, 1)
               WHEN sto.id IS NOT NULL AND t.entrust_bs = 3 THEN COALESCE(m.init_short_margin_ratio, 1)
               ELSE 0 END)                           AS force_closeout_reduced_im
     , SUM(`if`(sto.id IS NOT NULL, t.trade_cnt, 0)) AS force_closeout_trd_cnt
FROM (
         SELECT balance_log_date           AS init_date
              , entrust_side               AS entrust_bs
              , currency                   AS money_type
              , fund_account
              , exchange_type
              , stock_code
              , order_id
              , SUM(amount)                AS balance
              , COUNT(DISTINCT entrust_id) AS trade_cnt
         FROM sahm_dws.dws_sas_trd_client_success_entrust_di
         WHERE ds BETWEEN '${start_date}' AND '${end_date}'
           AND entrust_side IN (2, 3)
           AND status IN (1, 5)
         GROUP BY balance_log_date
                , entrust_side
                , currency
                , fund_account
                , exchange_type
                , stock_code
                , order_id
     ) t
LEFT JOIN
(
    SELECT balance_log_date
         , exchange_type
         , stock_code
         , init_margin_ratio       -- 初始保证金比率
         , init_short_margin_ratio -- 沽空初始保证金比率
    FROM sahm_dwd.dwd_sas_agt_settle_margin_ratio_di -- 保证金利率表
    WHERE ds BETWEEN '${start_date}' AND '${end_date}'
      AND data_status <> -99 -- 只取有效数据
      AND mode_type = 1 -- 保证金模式
) m
ON t.init_date = m.balance_log_date AND t.exchange_type = m.exchange_type AND t.stock_code = m.stock_code
LEFT JOIN
( -- 强制平仓订单
    SELECT id
         , 'SA' AS exchange_type
    FROM sahm_dwd.dwd_sas_trd_stock_trade_order_df
    WHERE flag_bit & 32 = 32
      AND order_status <> -99
      AND buy_or_sell = 2 -- 卖出
    UNION ALL
    SELECT id
         , 'P' AS exchange_type
    FROM sahm_dwd.dwd_sas_trd_us_trade_order_df
    WHERE flag_bit & 32 = 32
      AND order_status <> -99
      AND side IN (2, 3)
) sto
ON t.exchange_type = sto.exchange_type AND t.order_id = sto.id
GROUP BY t.init_date
       , t.fund_account
       , t.money_type;


-- 用户持仓市值
DROP VIEW IF EXISTS client_holding_summary;

CREATE TEMPORARY VIEW client_holding_summary AS
SELECT init_date
     , fund_account
     , money_type
     , stock_balance
FROM sahm_dws.dws_sas_ast_client_asset_inf_di
WHERE ds BETWEEN '${start_date}' AND '${end_date}';

-- 客户追保信息
DROP VIEW IF EXISTS margin_call_user_info;

CREATE TEMPORARY VIEW margin_call_user_info AS
SELECT fmc.init_date
     , fmc.client_id
     , fmc.fund_account
     , fmc.account_owner_id
     , fmc.client_name
     , fmc.client_type
     , fmc.money_type
     , fmc.margin_call
     , fmc.mv
     , rn.margin_call_notification_time
     , rn.margin_call_notification_times
     , mcci.margin_call_closeout_trd_amt
     , mcci.margin_call_closeout_reduced_im
     , mcci.force_closeout_trd_amt
     , mcci.force_closeout_reduced_im
     , mcci.force_closeout_trd_cnt
     , CASE
           WHEN (fmc.pre_mv < 0 AND fmc.mv >= 0) OR fmc.mv < 0                          THEN 'A'
           WHEN rn.margin_call_notification_times > 0 AND mcci.fund_account IS NOT NULL THEN 'B'
           WHEN rn.margin_call_notification_times > 0                                   THEN 'C'
    END AS scene_type
FROM (
         SELECT init_date
              , client_id
              , fund_account
              , account_owner_id
              , english_name                                                            AS client_name
              , CASE
                    WHEN money_account_category = 1       THEN 'Cash'
                    WHEN money_account_category = 2       THEN 'Margin'
                    WHEN money_account_category IN (3, 4) THEN 'Comprehensive'
                    ELSE money_account_category END                                     AS client_type
              , money_type
              , margin_call
              , mv
              , LAG(mv) OVER (PARTITION BY fund_account, money_type ORDER BY init_date) AS pre_mv
              , ds
         FROM sahm_ads.ads_sa_bss_report_fund_margin_control_di
         WHERE ds BETWEEN DATE_FORMAT(DATE_SUB('${start_date}', 1), 'yyyy-MM-dd') AND '${end_date}'
     ) fmc
LEFT JOIN
( -- 追保通知数据
    SELECT notify_date
         , fund_account
         , currency_type
         , ARRAY_JOIN(ARRAY_SORT(COLLECT_SET(SUBSTR(notify_time, 1, 19))), ';') AS margin_call_notification_time
         , COUNT(1)                                                             AS margin_call_notification_times
    FROM sahm_dwd.dwd_sas_agt_risk_notify_df
    WHERE notify_date BETWEEN '${start_date}' AND '${end_date}'
      AND notify_type IN (2, 3, 4) -- 追保
    GROUP BY notify_date
           , fund_account
           , currency_type
) rn
ON fmc.init_date = rn.notify_date AND fmc.fund_account = rn.fund_account AND fmc.money_type = rn.currency_type
LEFT JOIN margin_call_closeout_info mcci -- 追保平仓数据
ON fmc.init_date = mcci.init_date AND fmc.fund_account = mcci.fund_account AND fmc.money_type = mcci.money_type
WHERE (fmc.pre_mv < 0 AND fmc.mv >= 0)
   OR fmc.mv < 0 -- 扩充用户范围
   OR rn.fund_account IS NOT NULL
;

INSERT OVERWRITE TABLE sahm_ads.ads_sa_bss_report_client_margin_call_history_di PARTITION (ds)
SELECT fmc.init_date
     , t.sa_trade_status
     , t.us_trade_status
     , fmc.account_owner_id
     , fmc.fund_account
     , fmc.client_id
     , u.hs_no               AS sahm_no
     , fmc.client_name
     , fmc.client_type
     , fmc.money_type        AS margin_call_amount_ccy
     , fmc.margin_call       AS margin_call_amount
     , fmc.mv                AS risk_ratio
     , aj1.deposit_amount
     , aj1.deposit_remark
     , aj2.deposit_amount    AS transfer_in_stock_value
     , aj2.deposit_remark    AS transfer_in_stock_remark
     , fj.inner_deposit_amount
     , fj.inner_deposit_remark
     , fj.inner_transfer_stock_value
     , fj.inner_transfer_stock_remark
     , fmc.margin_call_closeout_trd_amt
     , fmc.margin_call_closeout_reduced_im
     , fmc.force_closeout_trd_amt
     , fmc.force_closeout_reduced_im
     , fmc.force_closeout_trd_cnt
     , chs.stock_balance     AS stock_market_value
     , CASE
           WHEN fmc.money_type = 'SAR'  THEN GREATEST(50, LEAST(chs.stock_balance * 0.01, 50000))
           WHEN fmc.money_type <> 'SAR' THEN GREATEST(50 * er.rate, LEAST(chs.stock_balance * 0.01, 50000 * er.rate))
           ELSE 0 END        AS mta
     , fmc.margin_call_notification_time
     , fmc.margin_call_notification_times
     , fmc.scene_type
     , `current_timestamp`() AS created_time
     , 'system'              AS created_by
     , fmc.init_date         AS ds
FROM margin_call_user_info fmc
LEFT JOIN
( -- 入金信息
    SELECT init_date
         , fund_account
         , money_type
         , deposit_remark
         , deposit_amount
    FROM asset_jour
    WHERE business_type = 1
) aj1
ON fmc.init_date = aj1.init_date AND fmc.fund_account = aj1.fund_account AND fmc.money_type = aj1.money_type
LEFT JOIN
( -- 转入股票信息
    SELECT init_date
         , fund_account
         , money_type
         , deposit_remark
         , deposit_amount
    FROM asset_jour
    WHERE business_type = 3
) aj2
ON fmc.init_date = aj2.init_date AND fmc.fund_account = aj2.fund_account AND fmc.money_type = aj2.money_type
LEFT JOIN ( -- 交易日状态
              SELECT trade_date
                   , sa_trade_status
                   , us_trade_status
              FROM sahm_dim.dim_sa_pub_trade_date_df
              WHERE trade_date BETWEEN '${start_date}' AND '${end_date}'
          ) t
ON fmc.init_date = t.trade_date
LEFT JOIN client_holding_summary chs
ON fmc.init_date = chs.init_date AND fmc.fund_account = chs.fund_account AND fmc.money_type = chs.money_type
LEFT JOIN exchange_rate er
ON fmc.init_date = er.balance_log_date AND fmc.money_type = er.dest_currency
LEFT JOIN (
              --     内部资金划转记录
              SELECT balance_log_date
                   , fund_account
                   , money_type
                   , SUM(`if`(transfer_biz_type = 184, inner_transfer_amount, 0)) AS inner_deposit_amount
                   , SUM(`if`(transfer_biz_type = 18, inner_transfer_amount, 0))  AS inner_transfer_stock_value
                   , ARRAY_JOIN(FLATTEN(COLLECT_LIST(`if`(transfer_biz_type = 184, inner_transfer_remark, NULL))),
                                ';')                                              AS inner_deposit_remark
                   , ARRAY_JOIN(FLATTEN(COLLECT_LIST(`if`(transfer_biz_type = 18, inner_transfer_remark, NULL))),
                                ';')                                              AS inner_transfer_stock_remark
              FROM (
                       SELECT balance_log_date
                            , fund_account
                            , money_type
                            , transfer_biz_type
                            , SUM(occur_balance) AS inner_transfer_amount
                            , COLLECT_SET(
                               CASE
                                   WHEN transfer_biz_type = 184 THEN CONCAT_WS(':', money_type, ROUND(occur_balance, 2))
                                   WHEN transfer_biz_type = 18
                                                                THEN CONCAT(stock_code, ':',
                                                                            REGEXP_REPLACE(
                                                                                    REGEXP_REPLACE(CAST(total_quantity AS STRING), '0+$', ''),
                                                                                    '\\\\.$', ''), '@',
                                                                            ROUND(occur_balance, 2))
                                   END
                              )                  AS inner_transfer_remark
                       FROM sahm_dws.dws_sas_trd_client_fund_jour_di f
                       WHERE ds BETWEEN '${start_date}' AND '${end_date}'
                         AND status = 1 -- 正常
                         AND transfer_biz_type IN (18, 184)
                       GROUP BY balance_log_date
                              , fund_account
                              , money_type
                              , transfer_biz_type
                   )
              GROUP BY balance_log_date
                     , fund_account
                     , money_type
          ) fj
ON fmc.init_date = fj.balance_log_date AND fmc.fund_account = fj.fund_account AND fmc.money_type = fj.money_type
LEFT JOIN (
              SELECT bss_id
                   , hs_no
              FROM sahm_dws.dws_sas_pty_user_info_df
          ) u
ON fmc.account_owner_id = u.bss_id;
