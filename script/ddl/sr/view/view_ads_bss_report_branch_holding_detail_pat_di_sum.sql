CREATE VIEW view_ads_bss_report_branch_holding_detail_pat_di_sum (
                                                                  report_date,
                                                                  asset_account_id,
                                                                  stock_code,
                                                                  fund_account,
                                                                  currency,
                                                                  trade_date,
                                                                  account_owner_id,
                                                                  client_name,
                                                                  wht_rate,
                                                                  client_category,
                                                                  stock_name,
                                                                  stock_type,
                                                                  market,
                                                                  account_status,
                                                                  current_share,
                                                                  holding,
                                                                  underdue,
                                                                  net_holding,
                                                                  unavailability,
                                                                  available,
                                                                  market_price,
                                                                  net_stock_market_value,
                                                                  stock_market_value,
                                                                  fx_rate,
                                                                  custodian_id,
                                                                  custodian,
                                                                  sub_custodian,
                                                                  trade_platform,
                                                                  suspend_status,
                                                                  shortable,
                                                                  inflated_share,
                                                                  balance_log_date,
                                                                  statement_category ,
                                                                  account_number
    ) AS
SELECT
    a.report_date,
    a.asset_account_id,
    a.stock_code,
    a.fund_account,
    a.currency,
    a.trade_date,
    a.account_owner_id,
    a.client_name,
    a.wht_rate,
    a.client_category,
    a.stock_name,
    a.stock_type,
    a.market,
    a.account_status,
    sum(a.current_share ) AS current_share,
    sum(a.holding ) AS holding,
    sum(a.underdue ) AS underdue,
    sum(a.net_holding ) AS net_holding,
    sum(a.unavailability ) AS unavailability,
    sum(a.available ) AS available,
    a.market_price,
    sum(a.net_stock_market_value ) AS net_stock_market_value,
    sum(a.stock_market_value ) AS stock_market_value,
    a.fx_rate,
    a.custodian_id,
    a.custodian,
    a.sub_custodian,
    a.trade_platform,
    a.suspend_status,
    a.shortable,
    sum( a.inflated_share ) AS inflated_share,
    a.balance_log_date,
    a.statement_category ,
    fix_account.account_number
FROM
    sahm_ads.ads_bss_report_branch_holding_detail_pat_di  a
        LEFT OUTER JOIN (
        SELECT
            sahm_ods.fix_account.market,
            sahm_ods.fix_account.account_number,
            sahm_ods.fix_account.side,
            sahm_ods.fix_account.option_call_side,
            sahm_ods.fix_account.option_put_side,
            sahm_ods.fix_account.custodian_id,
            sahm_ods.fix_account.branch_id,
            sahm_ods.fix_account.account_category,
            sahm_ods.fix_account.wht_rate
        FROM
            sahm_ods.ods_bss_isdbiz_fix_account AS fix_account
        WHERE
            sahm_ods.fix_account.status != - 99
	 AND  sahm_ods.fix_account.side > 0
     AND  sahm_ods.fix_account.option_call_side = 0
     AND  sahm_ods.fix_account.option_put_side = 0
    ) fix_account
                        ON
                                    a.client_category = fix_account.account_category
                                AND  a.custodian_id = fix_account.custodian_id
                                AND  a.wht_rate = fix_account.wht_rate
                                AND  a.market = fix_account.market
                                and  a.branch_id = fix_account.branch_id
GROUP BY
    a.report_date,
    a.asset_account_id,
    a.stock_code,
    a.fund_account,
    a.currency,
    a.trade_date,
    a.account_owner_id,
    a.client_name,
    a.wht_rate,
    a.client_category,
    a.stock_name,
    a.stock_type,
    a.market,
    a.account_status,
    a.market_price,
    a.fx_rate,
    a.custodian_id,
    a.custodian,
    a.sub_custodian,
    a.trade_platform,
    a.suspend_status,
    a.shortable,
    a.balance_log_date,
    a.statement_category,
    fix_account.account_number;
