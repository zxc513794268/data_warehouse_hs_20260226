SELECT 
 id,
    member_id,
    type,
    sub_type,
    related_id,
    country,
    province,
    city,
    district,
    detail,
    address,
    postal_code,
    ext1,
    ext2,
    status,
    created_by,
    created_time,
    updated_by,
    updated_time,
    flag_bit 
 FROM  hs_hq_permission.hq_permission_address_info
 WHERE  (updated_time >= '{{ ds }}')
  AND  \$CONDITIONS 