SELECT 
 id,
    hs_no,
    country_code,
    mobile,
    register_way,
    email,
    password,
    nick_name,
    trade_permission,
    avatar_path,
    status,
    locked_expire_time,
    locked,
    sell_client,
    sell_channel,
    features,
    features_version,
    flag_bit,
    flag_version,
    created_date,
    updated_date,
    member_type,
    salt 
 FROM  hs_member.member
 WHERE  (updated_date >= '{{ ds }}')
  AND  \$CONDITIONS 