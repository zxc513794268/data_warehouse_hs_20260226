SELECT 
 id,
    channel_id,
    owner,
    promo_path_type,
    promo_goal_type,
    media_platform,
    recalc_type,
    created_by,
    created_time,
    updated_by,
    updated_time 
 FROM  hs_channel.market_channel_ext
 WHERE  1=1
  AND  \$CONDITIONS 