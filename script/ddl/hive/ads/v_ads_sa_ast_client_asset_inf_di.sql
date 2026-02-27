--@author:   junpeng.quan
--@time:     2024/6/14 16:55
--@version:  1.0.0
--@desc:     
--@modify:   

drop view IF EXISTS sahm_ads.v_ads_sa_ast_client_asset_inf_di
;

CREATE view if not exists sahm_ads.v_ads_sa_ast_client_asset_inf_di AS
WITH settle_exchange_rate AS
(
	SELECT  balance_log_date
	       ,origin_currency
	       ,dest_currency
	       ,MAX(rate) AS rate
	FROM sahm_dim.dim_sa_pub_settle_exchange_rate_df
	WHERE exchange_rate_type = 2
	AND calculate_method = 0
	AND data_status = 1
	GROUP BY  balance_log_date
	         ,origin_currency
	         ,dest_currency
)
SELECT  ai.init_date
       ,ai.member_id
       ,ai.client_id
       ,ai.fund_account
       ,ai.money_type
       ,ai.stock_balance
       ,ai.fund_balance
       ,ai.onload_balance
       ,ai.inflated_balance
       ,ai.freeze_balance
       ,ai.current_net_balance
       ,ai.bfo_net_balance
       ,ai.bfo_stock_balance
       ,ai.bfo_fund_balance
       ,ai.net_deposit_balance
       ,ai.net_transfer_balance
       ,ai.adjust_balance
       ,ai.day_profit
       ,ai.day_profit_ratio
       ,ai.field_1
       ,ai.created_by
       ,ai.updated_by
       ,ai.created_time
       ,ai.updated_time
       ,if(ai.money_type = 'SAR',1,sar_er.rate) AS sar_rate
       ,if(ai.money_type = 'USD',1,usd_er.rate) AS usd_rate
       ,ai.ds
FROM sahm_dws.dws_sas_ast_client_asset_inf_di ai
LEFT JOIN settle_exchange_rate sar_er
ON ai.money_type = sar_er.origin_currency AND ai.init_date = sar_er.balance_log_date AND sar_er.dest_currency = 'SAR'
LEFT JOIN settle_exchange_rate usd_er
ON ai.money_type = usd_er.origin_currency AND ai.init_date = usd_er.balance_log_date AND usd_er.dest_currency = 'USD';