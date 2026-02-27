SELECT 
 id,
    market,
    fee_name,
    fee_type,
    fee_code,
    fee_name_enum,
    operator_id,
    operator_name,
    login_id,
    status,
    flag_bit,
    features,
    create_time_utc,
    update_time_utc 
 FROM  bss_misc.sys_plat_config_fee
 WHERE  1=1
  AND  \$CONDITIONS 