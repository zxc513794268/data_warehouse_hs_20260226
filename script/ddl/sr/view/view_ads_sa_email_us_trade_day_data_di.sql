--@author:   junpeng.quan
--@time:     2024/4/11 15:09
--@version:  1.0.0
--@desc:     美股交易数据分天
--@modify:   

CREATE VIEW IF NOT EXISTS sahm_ads.view_ads_sa_email_us_trade_day_data_di
(
  trade_date                comment "交易日期",
  stock_trade_client_bm     comment "股票交易人数bitmap",
  stock_trade_entrust_bm    comment "股票交易笔数bitmap",
  stock_trade_share         comment "股票交易股数",
  stock_trade_balance       comment "股票交易金额",
  option_trade_client_bm    comment "期权交易人数bitmap",
  option_trade_entrust_bm   comment "期权交易笔数bitmap",
  option_trade_share        comment "期权交易张数",
  option_trade_balance      comment "期权交易金额",
  commission                comment "佣金"
)
AS
SELECT  t1.trade_date
       ,t1.stock_trade_client_bm
       ,t1.stock_trade_entrust_bm
       ,t1.stock_trade_share
       ,t1.stock_trade_balance
       ,t1.option_trade_client_bm
       ,t1.option_trade_entrust_bm
       ,t1.option_trade_share
       ,t1.option_trade_balance
       ,t2.commission
FROM
(
  SELECT  trade_date
         ,bitmap_agg(if(security_type <> 8192,account_owner_id,null)) AS stock_trade_client_bm
         ,bitmap_agg(if(security_type <> 8192,entrust_id,null))       AS stock_trade_entrust_bm
         ,SUM(if(security_type <> 8192,quantity,0))                   AS stock_trade_share
         ,SUM(if(security_type <> 8192,amount,0))                     AS stock_trade_balance
         ,bitmap_agg(if(security_type = 8192,account_owner_id,null))  AS option_trade_client_bm
         ,bitmap_agg(if(security_type = 8192,entrust_id,null))        AS option_trade_entrust_bm
         ,SUM(if(security_type = 8192,quantity,0))                    AS option_trade_share
         ,SUM(if(security_type = 8192,amount,0))                      AS option_trade_balance
  FROM sahm_ods.ods_bss_oms_us_trade_success_entrust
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
  FROM sahm_ods.ods_bss_oms_us_trade_order
  WHERE cumulative_quantity > 0
  AND order_status <> -99
  GROUP BY  trade_date
) t2
ON t1.trade_date = t2.trade_date;