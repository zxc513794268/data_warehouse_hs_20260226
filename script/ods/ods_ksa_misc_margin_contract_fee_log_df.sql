SELECT 
 id,
    margin_contract_id,
    used_days,
    charging_days,
    fee_amount,
    vat_fee_amount,
    charge_time,
    charge_status,
    pay_type,
    create_time_utc,
    update_time_utc,
    deduct_fee_date 
 FROM  bss_misc.margin_contract_fee_log
 WHERE  1=1
  AND  \$CONDITIONS 