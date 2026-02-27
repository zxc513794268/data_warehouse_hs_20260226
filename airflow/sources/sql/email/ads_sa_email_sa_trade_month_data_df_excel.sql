--@author:   junpeng.quan
--@time:     2024/4/7 15:59
--@version:  1.0.0
--@desc:     
--@modify:   
SELECT  trade_month                                         AS `交易月份`
       ,coalesce(stock_trade_pnum,0)                        AS `股票交易人数`
       ,coalesce(stock_trade_cnt,0)                         AS `股票交易笔数`
       ,coalesce(stock_trade_share,0)                       AS `股票交易股数`
       ,money_format(coalesce(stock_trade_balance,0))       AS `股票交易金额`
       ,money_format(coalesce(commission,0))                AS `交易佣金`
       ,coalesce(total_stock_trade_pnum,0)                  AS `累计股票交易人数`
       ,coalesce(total_stock_trade_share,0)                 AS `累计股票交易股数`
       ,money_format(coalesce(total_stock_trade_balance,0)) AS `累计股票交易金额`
       ,money_format(coalesce(total_commission,0))          AS `累计交易佣金`
FROM
(
	SELECT  trade_month                                                                                                           AS trade_month
	       ,bitmap_COUNT(stock_trade_client_bm)                                                                                   AS stock_trade_pnum
	       ,stock_trade_cnt                                                                                                       AS stock_trade_cnt
	       ,stock_trade_share                                                                                                     AS stock_trade_share
	       ,stock_trade_balance                                                                                                   AS stock_trade_balance
	       ,commission                                                                                                            AS commission
	       ,bitmap_union_COUNT(stock_trade_client_bm) over(order by trade_month rows BETWEEN unbounded preceding AND current row) AS total_stock_trade_pnum
	       ,SUM(stock_trade_share) over(order by trade_month rows BETWEEN unbounded preceding AND current row)                    AS total_stock_trade_share
	       ,SUM(stock_trade_balance) over(order by trade_month rows BETWEEN unbounded preceding AND current row)                  AS total_stock_trade_balance
	       ,SUM(commission) over(order by trade_month rows BETWEEN unbounded preceding AND current row)                           AS total_commission
	FROM
	(
		SELECT  cast(substr(cast(trade_date AS string),1,6) AS bigint) AS trade_month
		       ,bitmap_union(stock_trade_client_bm)                    AS stock_trade_client_bm
		       ,SUM(bitmap_COUNT(stock_trade_entrust_bm))              AS stock_trade_cnt
		       ,SUM(stock_trade_share)                                 AS stock_trade_share
		       ,SUM(stock_trade_balance)                               AS stock_trade_balance
		       ,SUM(commission)                                        AS commission
		FROM sahm_ads.view_ads_sa_email_sa_trade_day_data_di
		GROUP BY  cast(substr(cast(trade_date AS string),1,6) AS bigint)
	) t
) t1
ORDER BY trade_month desc