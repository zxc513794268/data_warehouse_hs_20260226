SELECT 
 id,
    asset_account_id,
    adviser_bonus_id,
    status,
    flag_bit,
    features,
    create_time,
    update_time 
 FROM  orionbroker.asset_account_adviser_bonus
 WHERE  1=1
  AND  \$CONDITIONS 