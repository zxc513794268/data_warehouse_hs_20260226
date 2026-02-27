SELECT 
 id,
    stock_code,
    stock_name,
    data_type,
    content_id,
    lang,
    status,
    released_date,
    top,
    top_begin_time,
    top_end_time,
    created_date,
    created_by,
    updated_date,
    updated_by 
 FROM  hs_cms.cms_stock_news
 WHERE  created_date >= CONCAT('{{ ds }}', ' 00:00:00')
  AND created_date <= CONCAT('{{ ds }}', ' 23:59:59')
  AND  \$CONDITIONS 