SELECT 
 id,
    article_id,
    locale,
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
 FROM  hs_college.article_seo
 WHERE  1=1
  AND  \$CONDITIONS 