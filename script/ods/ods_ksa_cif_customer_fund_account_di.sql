SELECT 
 id,
    member_id,
    bss_account,
    fund_account,
    type,
    trade_type,
    main_flag,
    market_flag,
    money_flag,
    admin_restriction_flag,
    flag_bit,
    flag_version,
    status,
    created_by,
    created_time,
    updated_by,
    updated_time,
    front_restriction_flag 
 FROM  hs_cif.customer_fund_account
 WHERE  (updated_time >= '{{ ds }}')
  AND  \$CONDITIONS 