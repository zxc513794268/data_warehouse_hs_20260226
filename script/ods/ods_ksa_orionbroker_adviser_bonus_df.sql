SELECT 
 id,
    adviser_bonus_code,
    adviser_bonus_name,
    status,
    period_flag,
    market,
    data_jsons,
    notes,
    flag_bit,
    features,
    create_time,
    update_time,
    cal_object_type,
    max_rebate,
    min_rebate 
 FROM  orionbroker.adviser_bonus
 WHERE  1=1
  AND  \$CONDITIONS 