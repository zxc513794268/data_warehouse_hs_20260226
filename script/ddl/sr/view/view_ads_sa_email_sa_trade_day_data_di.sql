--@author:   junpeng.quan
--@time:     2024/4/11 15:09
--@version:  1.0.0
--@desc:     沙股交易数据分天
--@modify:   

CREATE VIEW IF NOT EXISTS sahm_ads.view_ads_sa_email_sa_trade_day_data_di
(
  trade_date                comment "交易日期",
  stock_trade_client_bm     comment "股票交易人数bitmap",
  stock_trade_entrust_bm    comment "股票交易笔数bitmap",
  stock_trade_share         comment "股票交易股数",
  stock_trade_balance       comment "股票交易金额",
  commission                comment "佣金"
)
AS
SELECT  t1.trade_date
       ,t1.stock_trade_client_bm
       ,t1.stock_trade_entrust_bm
       ,t1.stock_trade_share
       ,t1.stock_trade_balance
       ,t2.commission
FROM
(
  SELECT  trade_date
         ,bitmap_agg(account_owner_id) AS stock_trade_client_bm
         ,bitmap_agg(entrust_id)       AS stock_trade_entrust_bm
         ,SUM(quantity)                AS stock_trade_share
         ,SUM(amount)                  AS stock_trade_balance
  FROM sahm_ods.ods_bss_oms_stock_success_entrust
  WHERE status <> -99
  AND bitand(flag_bit, 2) <> 2 -- 排除掉行权记录
  AND bitand(flag_bit, 4) <> 4
  AND bitand(flag_bit, 8) <> 8
  GROUP BY  trade_date
) t1
LEFT JOIN
(
  SELECT  trade_date
         ,SUM(coalesce(cast(get_json_object(get_json_object(order_fee,'$.order'),'$.commission') AS decimal(32,9)),0) + coalesce(cast(get_json_object(get_json_object(order_fee,'$.trade'),'$.commission') AS decimal(32,9)),0)) AS commission
  FROM sahm_ods.ods_bss_oms_stock_trade_order
  WHERE success_quantity_share > 0
  AND order_status <> -99
  GROUP BY  trade_date
) t2
ON t1.trade_date = t2.trade_date;