SELECT 
 id,
    adviser_bonus_id,
    bonus_entrust_way_id,
    benchmark_type,
    benchmark_amount,
    commission_pencent,
    max_rebate,
    min_rebate,
    status,
    flag_bit,
    features,
    create_time,
    update_time 
 FROM  orionbroker.bonus_period_detail
 WHERE  1=1
  AND  \$CONDITIONS 