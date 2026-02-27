SELECT 
 id,
    member_id,
    related_type,
    related_id,
    address_type,
    address_source,
    country,
    province,
    city,
    district,
    detail,
    address,
    postal_code,
    features,
    features_version,
    status,
    flag_bit,
    created_by,
    created_time,
    updated_by,
    updated_time 
 FROM  hs_cif.customer_address_info
 WHERE  (updated_time >= '{{ ds }}')
  AND  \$CONDITIONS 