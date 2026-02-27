SELECT 
 id,
    statement_date,
    date_type,
    funds_account,
    account_number,
    statement_send,
    status,
    created_time,
    updated_time,
    created_by,
    updated_by,
    base_money_account_id 
 FROM  hs_fund_ows.statement_base_info
 WHERE  statement_date='{{ ds }}'
  AND  \$CONDITIONS 