SELECT 
 id,
    biz_type,
    member_type,
    member_id,
    country_code,
    mobile,
    relate_id,
    template_id,
    whatsapp_template_name,
    third_msg_id,
    title,
    mask_content,
    body_content,
    buttons_content,
    status,
    error_message,
    remark,
    send_time,
    features,
    created_by,
    updated_by,
    created_time,
    updated_time,
    sender_phone_number,
    third_type 
 FROM  hs_msgcenter.whatsapp_message
 WHERE  (updated_time >= '{{ ds }}')
  AND  \$CONDITIONS 