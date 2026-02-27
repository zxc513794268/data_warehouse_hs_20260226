SELECT 
 id,
    channel_id,
    content_type,
    title,
    title2,
    title_img,
    lang,
    description,
    description2,
    content_img,
    author,
    origin,
    origin_url,
    flag_bit,
    feature,
    translate_status,
    audit_status,
    status,
    released_date,
    released_by,
    created_date,
    created_by,
    updated_date,
    updated_by 
 FROM  hs_cms.cms_content
 WHERE  created_date >= CONCAT('{{ ds }}', ' 00:00:00')
  AND created_date <= CONCAT('{{ ds }}', ' 23:59:59')
  AND  \$CONDITIONS 