SELECT 
 id,
    type,
    currency,
    target_currency,
    rate,
    calculate_method,
    markup,
    remark,
    begin_time,
    end_time,
    display_no,
    features,
    flag_bit,
    flag_version,
    created_by,
    created_date,
    updated_by,
    updated_date 
 FROM  hs_crm_money.exchange_rate
 WHERE  1=1
  AND  \$CONDITIONS 