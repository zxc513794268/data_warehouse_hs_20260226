SELECT 
 id,
    member_id,
    related_type,
    related_id,
    attr_type,
    attr_key,
    attr_value,
    display_no,
    status,
    created_by,
    created_time,
    updated_by,
    updated_time 
 FROM  hs_cif.customer_statement_info
 WHERE (updated_time >= '{{ ds }}') 
 AND  \$CONDITIONS 