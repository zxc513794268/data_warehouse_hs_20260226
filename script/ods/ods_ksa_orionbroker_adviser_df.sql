SELECT 
 id,
    user_id,
    adviser_account,
    adviser_name,
    status,
    hk_adviser_bonus_id,
    us_adviser_bonus_id,
    cn_adviser_bonus_id,
    notes,
    flag_bit,
    features,
    create_time,
    update_time 
 FROM  orionbroker.adviser
 WHERE  1=1
  AND  \$CONDITIONS 