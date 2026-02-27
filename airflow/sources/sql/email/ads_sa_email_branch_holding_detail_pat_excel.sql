select
    a.report_date as `Report Date`,
    --a.market,
    case
        when a.market = 1 then 'SEHK'
        when a.market = 2 then 'US'
        when a.market = 8 then 'SA'
    end as `Market`,
    a.stock_code as `Product Code`,
    a.stock_name as `Stock Name`,
    concat(a.account_owner_id,'-',a.fund_account) as `Client A/C No.`,
    a.client_name as `Client Name`,
    case
        when a.statement_category = 0 then 'No Step'
        when a.statement_category = 1 then 'Common'
        when a.statement_category = 2 then 'DVP'
        when a.statement_category = 3 then 'Escrow'
    end as `Settlement Type`,
    --a.client_category,
    case
        when a.client_category = 1 then 'C'
        when a.client_category = 2 then 'M'
        when a.client_category = 3 then 'COMP'
    end as `Cash/Margin`,
    round(a.holding,2) as `Holding`,
    round(a.underdue,2) as `Underdue`,
    round(a.net_holding,2) as `Net Holding`,
    round(case
        when a.unavailability is null then 0
        else a.unavailability
    end,2) as `Unavailability`,
    round(case
        when a.available is null then 0
        else a.available
    end,2) as `Available`,
    case
        when a.currency = 1 then 'CNY'
        when a.currency = 2 then 'HKD'
        when a.currency = 4 then 'USD'
        when a.currency = 8 then 'SGD'
        when a.currency = 16 then 'MYR'
        when a.currency = 32 then 'SAR'
    end as `CCY`,
    round(case
        when a.market_price is null then 0
        else a.market_price
    end,2) as `Mkt Price`,
    round(case
        when a.net_stock_market_value is null then 0
        else a.net_stock_market_value
    end,2) as `Net Stock Mkt Value`,
    round(case
        when a.stock_market_value is null then 0
        else a.stock_market_value
    end,2) as `Stock Mkt Value`,
    round(case
        when a.currency = 32 then 1
        else a.fx_rate
    end,4) as `FX Rate`,
    round(case
        when a.net_stock_market_value is null then 0
        when a.currency = 32 then a.net_stock_market_value
        else (a.fx_rate * a.net_stock_market_value)
    end,2) as `SAR Equivalent`,
    round(nvl(a.wht_rate,0) * 100,2) as `WHT Rate(%)`,
    a.custodian as `Custodian`,
    a.sub_custodian as `Sub-custodian`,
    case
        when a.market = 2 and a.trade_platform = 0 then 'VCL'
        when a.trade_platform = 5 then 'IB'
        when a.trade_platform = 6 then 'VT'
        when a.trade_platform = 7 then 'LEK'
        when a.trade_platform = 8 then 'ZV'
        when a.trade_platform = 9 then 'DMA'
        when a.trade_platform = 10 then 'BOOM'
        when a.trade_platform = 11 then 'VOLANT'
        when a.trade_platform = 12 then 'TDWUL'
        when a.trade_platform = 13 then 'SUCCESSION'
        when a.trade_platform = 14 then 'CS'
        when a.trade_platform = 15 then 'VELOX'
        when a.trade_platform = 16 then 'VCS'
        else 'VCL'
    end as `Trade Platform`,
    a.account_number as `Custodian Account Number`,
    a.suspend_status as `Suspend Status`,
    a.shortable as `Shortable`


--     a.balance_log_date,
--     a.account_owner_id,
--     a.stock_code,
--     a.trade_date,
--     a.asset_account_id,
--     a.fund_account,
--     a.stock_type,
--     a.account_status,
--     a.current_share,
--     case
--         when a.inflated_share is null then 0
--         else a.inflated_share
--     end as inflated_share
FROM sahm_ads.ads_sa_bss_report_branch_holding_detail_pat_di a
where a.ds = '{{ ds }}'
  and    a.stock_type != '8192'
and (a.holding != 0 or a.underdue !=0 or a.net_holding !=0)
and a.account_owner_id = '410168221'
and a.fund_account = '100705981'
