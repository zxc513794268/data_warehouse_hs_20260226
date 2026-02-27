SELECT 
 id,
    member_id,
    node_type,
    channel_id,
    ad_event,
    ad_partner,
    ad_agency,
    ad_campaign_id,
    ad_network_account_id,
    ad_set_id,
    appsflyer_id,
    details,
    deleted,
    created_by,
    created_time,
    updated_by,
    updated_time 
 FROM  hs_cps.member_attribution_node_ad
 WHERE  (updated_time >= '{{ ds }}')
  AND  \$CONDITIONS 