SELECT 
 id,
    link_type,
    encoded,
    raw_link,
    domain_name,
    pv,
    remark,
    status,
    created_by,
    created_date,
    updated_by,
    updated_date 
 FROM  hs_marketing_link.marketing_link
 WHERE  1=1
  AND  \$CONDITIONS 