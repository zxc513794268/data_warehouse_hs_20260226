SELECT 
 id,
    adviser_id,
    account_owner_id,
    status,
    flag_bit,
    features,
    create_time,
    update_time 
 FROM  orionbroker.adviser_account_owner
 WHERE  (update_time >= '{{ ds }}')
  AND  \$CONDITIONS 