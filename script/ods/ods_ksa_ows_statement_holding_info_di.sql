SELECT 
 id,
    funds_account,
    account_number,
    statement_date,
    date_type,
    item_code,
    item_english,
    item_chinese,
    item_chinese_tradition,
    item_type,
    series,
    ccy,
    units,
    close_price,
    market_value,
    uncome_sell_amount,
    table_id,
    table_name,
    status,
    created_time,
    updated_time,
    created_by,
    updated_by 
 FROM  hs_fund_ows.statement_holding_info
 WHERE  statement_date='{{ ds }}'
  AND  \$CONDITIONS 