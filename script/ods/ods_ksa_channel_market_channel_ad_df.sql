SELECT 
 id,
    channel_id,
    ad_partner,
    ad_campaign,
    ad_channel_name,
    platform_type,
    remark,
    deleted,
    created_by,
    created_time,
    updated_by,
    updated_time,
    ad_agency,
    ad_campaign_id 
 FROM  hs_channel.market_channel_ad
 WHERE  1=1
  AND  \$CONDITIONS 