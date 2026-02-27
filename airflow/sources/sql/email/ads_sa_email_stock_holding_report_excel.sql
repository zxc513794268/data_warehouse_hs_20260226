SELECT  balance_log_date                                                                                                           AS `Report Date`
       ,CASE WHEN market = 1 THEN 'SEHK'
             WHEN market = 2 THEN 'US'
             WHEN market = 8 THEN 'SA' END                                                                                         AS `Market`
       ,stock_code                                                                                                                 AS `Product Code`
       ,stock_name                                                                                                                 AS `Stock Name`
       ,concat(account_owner_id,'-',fund_account)                                                                                  AS `Client A/C No.`
       ,client_name                                                                                                                AS `Client Name`
       ,CASE WHEN statement_category = 0 THEN 'No Step'
             WHEN statement_category = 1 THEN 'Common'
             WHEN statement_category = 2 THEN 'DVP'
             WHEN statement_category = 3 THEN 'Escrow' END                                                                         AS `Settlement Type`
       ,CASE WHEN client_category = 1 THEN 'Cash'
             WHEN client_category = 2 THEN 'Margin'
             WHEN client_category = 3 THEN 'Comprehensive' END                                                                     AS `Cash/Margin`
       ,round(holding,0)                                                                                                           AS `Holding`
       ,round(underdue,0)                                                                                                          AS `Underdue`
       ,round(net_holding,0)                                                                                                       AS `Net Holding`
       ,CASE WHEN unavailability is null THEN 0  ELSE round(unavailability,0) END                                                  AS `Unavailability`
       ,CASE WHEN available is null THEN 0  ELSE round(available,0) END                                                            AS `Available`
       ,CASE WHEN currency = 1 THEN 'CNY'
             WHEN currency = 2 THEN 'HKD'
             WHEN currency = 4 THEN 'USD'
             WHEN currency = 8 THEN 'SGD'
             WHEN currency = 16 THEN 'MYR'
             WHEN currency = 32 THEN 'SAR' END                                                                                     AS `CCY`
       ,CASE WHEN market_price is null THEN 0  ELSE round(market_price,4) END                                                      AS `Mkt Price`
       ,CASE WHEN net_stock_market_value is null THEN 0  ELSE money_format(net_stock_market_value) END                             AS `Net Stock Mkt Value`
       ,CASE WHEN stock_market_value is null THEN 0  ELSE money_format(stock_market_value) END                                     AS `Stock Mkt Value`
       ,CASE WHEN currency = 32 THEN 1  ELSE round(fx_rate,4) END                                                                  AS `FX Rate`
       ,CASE WHEN net_stock_market_value is null THEN 0
             WHEN currency = 32 THEN money_format(net_stock_market_value)  ELSE money_format(fx_rate * net_stock_market_value) END AS `SAR Equivalent`
       ,round(wht_rate * 100,0)                                                                                                    AS `WHT Rate(%)`
       ,coalesce(custodian,'')                                                                                                     AS `Custodian`
       ,coalesce(sub_custodian,'')                                                                                                 AS `Sub-custodian`
       ,CASE WHEN market = 2 AND balance_log_date >= '2024-05-30' THEN 'TFS'
             WHEN market = 2 THEN 'VCL'
             WHEN trade_platform = 1 THEN 'HKEX'
             WHEN trade_platform = 2 THEN 'PHILLIP'
             WHEN trade_platform = 12 THEN 'TDWUL'  ELSE trade_platform END                                                        AS `Trade Platform`
       ,coalesce(account_number,'')                                                                                                AS `Custodian Account Number`
       ,coalesce(suspend_status,'')                                                                                                AS `Suspend Status`
       ,shortable                                                                                                                  AS `Shortable`
FROM sahm_ads.view_ads_bss_report_branch_holding_detail_pat_di_sum a
WHERE balance_log_date = '{{ ds_nodash }}'
AND market = 2
AND stock_type <> '8192'
AND (holding <> 0 or underdue <> 0 or net_holding <> 0)
ORDER BY account_owner_id desc, asset_account_id desc, market desc, currency desc, stock_code DESC