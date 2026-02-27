SELECT 
 id,
    content_id,
    lang,
    seo_title,
    seo_desc,
    seo_schema,
    seo_url,
    feature,
    status,
    created_date,
    created_by,
    updated_date,
    updated_by 
 FROM  hs_cms.cms_content_seo
 WHERE  1=1
  AND  \$CONDITIONS 