SELECT 
 id,
    market_type,
    ipo_id,
    attr_type,
    attr_key,
    attr_value,
    display_no,
    status,
    created_time,
    created_by,
    updated_time,
    updated_by 
 FROM  hs_ipo.ipo_info_attr
 WHERE  1=1
  AND  \$CONDITIONS 