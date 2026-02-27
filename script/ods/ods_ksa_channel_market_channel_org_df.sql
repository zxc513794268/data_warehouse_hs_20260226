SELECT 
 id,
    region_id,
    parent_id,
    name,
    level,
    remark,
    status,
    display_no,
    deleted,
    created_by,
    created_time,
    updated_by,
    updated_time 
 FROM  hs_channel.market_channel_org
 WHERE  1=1
  AND  \$CONDITIONS 