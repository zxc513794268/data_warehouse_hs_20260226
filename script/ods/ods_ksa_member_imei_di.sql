SELECT 
 id,
    member_id,
    account,
    imei,
    send_key,
    send_key_valid,
    push_third_type,
    sell_client,
    sell_channel,
    app_type,
    app_version,
    create_time,
    update_time,
    flag_bit,
    flag_version,
    features,
    features_version,
    lang 
 FROM  hs_member.member_imei
 WHERE  (update_time >= '{{ ds }}')
  AND  \$CONDITIONS 