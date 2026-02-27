SELECT  index_type  AS `指标大类`
     ,index_desc  AS `指标细项`
     ,index_value AS `指标值`
FROM sahm_ads.ads_sa_email_ops_trade_week_data_wi
WHERE ds = date_sub(next_day('{{ ds }}', 'Mo'), 14)