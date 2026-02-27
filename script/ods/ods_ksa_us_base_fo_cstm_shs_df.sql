SELECT 
 symbol_nasdaq,
    symbol_cqs,
    symbol_region,
    free_shares_company_in,
    create_time,
    update_time,
    xdbmask 
 FROM  hs_us_base_new_v2.fo_cstm_shs
 WHERE  1=1
  AND  \$CONDITIONS 