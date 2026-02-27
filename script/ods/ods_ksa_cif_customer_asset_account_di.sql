SELECT 
 id,
    member_id,
    bss_account,
    fund_account,
    asset_account,
    market_flag,
    flag_bit,
    flag_bit_version,
    status,
    created_by,
    created_date,
    updated_by,
    updated_date,
    third_account 
 FROM  hs_cif.customer_asset_account
 WHERE  (updated_date >= '{{ ds }}')
  AND  \$CONDITIONS 