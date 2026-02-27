SELECT 
 id,
    member_coupon_id,
    member_id,
    sahm_id,
    coupon_type,
    status,
    failed_reason,
    created_time,
    created_by,
    updated_time,
    updated_by,
    features,
    features_version,
    coupon_template_id 
 FROM  hs_coupon.calling_external_log
 WHERE (updated_time >= '{{ ds }}') 
 AND  \$CONDITIONS 