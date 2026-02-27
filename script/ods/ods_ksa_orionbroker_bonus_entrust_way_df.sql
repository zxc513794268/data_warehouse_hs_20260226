SELECT 
 id,
    adviser_bonus_id,
    entrust_way,
    rebate_benchmark_type,
    rebate_cal_type,
    status,
    flag_bit,
    features,
    create_time,
    update_time 
 FROM  orionbroker.bonus_entrust_way
 WHERE  1=1
  AND  \$CONDITIONS 