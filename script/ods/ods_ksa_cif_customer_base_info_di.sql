SELECT 
 id,
    member_id,
    hs_no,
    customer_type,
    name,
    english_name,
    email,
    mobile_code,
    mobile,
    nationality_code,
    gender,
    birth_date,
    opened_time,
    opened_type,
    flag_bit,
    flag_version,
    features,
    features_version,
    status,
    created_by,
    created_time,
    updated_by,
    updated_time,
    market_flag,
    source 
 FROM  hs_cif.customer_base_info
 WHERE  (updated_time >= '{{ ds }}')
  AND  \$CONDITIONS 