SELECT 
 content_id,
    uv_count,
    pv_count,
    shares,
    exposures,
    features,
    created_date,
    updated_date 
 FROM  hs_cms.cms_content_statistics
 WHERE  (updated_date >= '{{ ds }}')
  AND  \$CONDITIONS 