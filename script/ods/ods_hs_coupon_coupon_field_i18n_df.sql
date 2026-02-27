SELECT 
 id,
    biz_type,
    biz_id,
    locale,
    field_code,
    field_value,
    deleted,
    created_by,
    created_time,
    updated_by,
    updated_time 
 FROM  hs_coupon.coupon_field_i18n
 WHERE  1=1
  AND  \$CONDITIONS 