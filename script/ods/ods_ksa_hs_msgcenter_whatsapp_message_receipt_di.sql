SELECT 
 id,
    msg_field,
    msg_sub_field,
    member_id,
    biz_type,
    relate_id,
    msg_id,
    msg_status,
    receipt_results,
    occur_time,
    features,
    created_by,
    updated_by,
    created_time,
    updated_time,
    third_type 
 FROM  hs_msgcenter.whatsapp_message_receipt
 WHERE  (updated_time >= '{{ ds }}')
  AND  \$CONDITIONS 