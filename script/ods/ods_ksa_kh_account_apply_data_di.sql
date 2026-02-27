SELECT 
 id,
    apply_id,
    member_id,
    hs_no,
    market_type,
    sub_market_type,
    id_kind,
    id_no,
    name,
    name_en,
    mobile_area_code,
    mobile,
    email,
    nationality_code,
    gender,
    birth_date,
    status,
    features,
    features_version,
    created_by,
    created_time,
    updated_by,
    updated_time 
 FROM  hs_kh.account_apply_data
 WHERE  (updated_time >= '{{ ds }}')
  AND  \$CONDITIONS 