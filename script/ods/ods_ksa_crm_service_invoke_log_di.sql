SELECT 
 id,
    biz_type,
    related_type,
    service_provider,
    member_id,
    related_id,
    start_time,
    status,
    error_message,
    done_time,
    req,
    resp,
    remark,
    features,
    created_by,
    created_date,
    updated_by,
    updated_date 
 FROM  hs_crm.service_invoke_log
 WHERE  (updated_date >= '{{ ds }}')
  AND  \$CONDITIONS 