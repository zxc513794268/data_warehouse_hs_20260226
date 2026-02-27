SELECT 
 id,
    merchant_id,
    channel_id,
    rule_type,
    name,
    share_link,
    share_link_short,
    share_link_short_id,
    remark,
    deleted,
    created_by,
    created_time,
    updated_by,
    updated_time 
 FROM  hs_cps.merchant_channel
 WHERE  1=1
  AND  \$CONDITIONS 