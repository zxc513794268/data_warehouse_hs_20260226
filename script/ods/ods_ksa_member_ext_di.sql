SELECT 
 id,
    member_id,
    invited_code,
    third_type,
    third_uid,
    third_ext,
    cs_staff,
    third_channel_type,
    third_channel_id,
    activity_id,
    last_change_login_pwd_date,
    last_plat_login_time,
    created_time,
    updated_time,
    ext_features 
 FROM  hs_member.member_ext
 WHERE  (updated_time >= '{{ ds }}')
  AND  \$CONDITIONS 