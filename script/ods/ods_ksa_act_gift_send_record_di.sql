SELECT 
 id,
    source_type,
    source_id,
    activity_id,
    member_id,
    coupon_template_id,
    send_status,
    sent_time,
    member_coupon_id,
    features,
    features_version,
    remark,
    created_time,
    created_by,
    updated_time,
    updated_by 
 FROM  hs_activity.gift_send_record
 WHERE (updated_time >= '{{ ds }}') 
 AND  \$CONDITIONS 