SELECT 
 id,
    org_id,
    name,
    type,
    code,
    mask_id,
    remark,
    status,
    created_by,
    created_time,
    updated_by,
    updated_time,
    region_id,
    features 
 FROM  hs_channel.market_channel
 WHERE  1=1
  AND  \$CONDITIONS 