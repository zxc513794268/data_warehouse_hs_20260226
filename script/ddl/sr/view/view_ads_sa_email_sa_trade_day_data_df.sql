--@author:   junpeng.quan
--@time:     2024/3/5 16:26
--@version:  1.0.0
--@desc:     
--@modify:   

CREATE VIEW IF NOT EXISTS sahm_ads.view_ads_sa_email_sa_trade_day_data_df
(
    trade_date                 comment "交易日期",
    stock_trade_pnum           comment "股票交易人数",
    stock_trade_cnt            comment "股票交易笔数",
    stock_trade_share          comment "股票交易股数",
    stock_trade_balance        comment "股票交易金额",
    total_stock_trade_pnum     comment "累计股票交易人数",
    total_stock_trade_share    comment "累计股票交易股数",
    total_stock_trade_balance  comment "累计股票交易金额",
    commission                 comment "当日佣金",
    total_income               comment "截至当日累计佣金收入"
)
AS
SELECT  a.trade_date
       ,coalesce(a.stock_trade_pnum,0)           AS stock_trade_pnum
       ,coalesce(a.stock_trade_cnt,0)            AS stock_trade_cnt
       ,coalesce(a.stock_trade_share,0)          AS stock_trade_share
       ,coalesce(a.stock_trade_balance,0)        AS stock_trade_balance
       ,coalesce(a.total_stock_trade_pnum,0)     AS total_stock_trade_pnum
       ,coalesce(a.total_stock_trade_share,0)    AS total_stock_trade_share
       ,coalesce(a.total_stock_trade_balance,0)  AS total_stock_trade_balance
       ,coalesce(b.commission,0)                 AS commission
       ,coalesce(b.total_income,0)               AS total_income
FROM
( -- 委托成交记录相关指标
    SELECT  trade_date
           ,bitmap_COUNT(stock_trade_client_bm)                                                                                   AS stock_trade_pnum
           ,stock_trade_cnt
           ,stock_trade_share
           ,stock_trade_balance
           ,trade_pnum
           ,bitmap_union_COUNT(stock_trade_client_bm) over(order by trade_date rows BETWEEN unbounded preceding AND current row)  AS total_stock_trade_pnum
           ,SUM(stock_trade_share) over(order by trade_date rows BETWEEN unbounded preceding AND current row)                     AS total_stock_trade_share
           ,SUM(stock_trade_balance) over(order by trade_date rows BETWEEN unbounded preceding AND current row)                   AS total_stock_trade_balance
    FROM
    (
        SELECT  trade_date
               ,bitmap_agg(if(stock_type <> 8192,account_owner_id,null))            AS stock_trade_client_bm
               ,bitmap_COUNT(bitmap_agg(if(stock_type <> 8192,entrust_id,null)))    AS stock_trade_cnt
               ,SUM(if(stock_type <> 8192,quantity,0))                              AS stock_trade_share
               ,SUM(if(stock_type <> 8192,amount,0))                                AS stock_trade_balance
               ,bitmap_COUNT(bitmap_agg(account_owner_id))                          AS trade_pnum
        FROM sahm_ods.ods_bss_oms_stock_success_entrust
        WHERE status <> -99
        AND bitand(flag_bit, 2) <> 2 -- 排除掉行权记录
        AND bitand(flag_bit, 4) <> 4
        AND bitand(flag_bit, 8) <> 8
        GROUP BY  trade_date
    ) t
) a
LEFT JOIN
( -- 订单维度相关指标
    SELECT  trade_date
           ,commission
           ,SUM(commission) over(order by trade_date rows BETWEEN unbounded preceding AND current row) AS total_income
    FROM
    (
        SELECT  trade_date
               ,SUM(coalesce(cast(get_json_object(get_json_object(order_fee, '$.order'), '$.commission') as decimal(32,9)), 0) + coalesce(cast(get_json_object(get_json_object(order_fee, '$.trade'), '$.commission') as decimal(32,9)), 0)) AS commission
        FROM sahm_ods.ods_bss_oms_stock_trade_order
        WHERE success_quantity_share > 0
        and order_status <> -99
        GROUP BY  trade_date
    ) t
) b
ON a.trade_date = b.trade_date;