SELECT 
 id,
    inner_code,
    specific_type,
    usage_type,
    created_time,
    updated_time,
    valid_flag 
 FROM  hq_us_fin.security_specific_type
 WHERE (updated_time >= '{{ ds }}') 
 AND  \$CONDITIONS 