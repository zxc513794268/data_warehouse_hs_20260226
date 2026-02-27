SELECT 
 id,
    member_id,
    inviter_member_id,
    inviter_code,
    source_type,
    invited_node,
    activity_id,
    activity_channel,
    invite_biz_type,
    sell_client,
    flag_bit,
    status,
    deleted,
    remark,
    features,
    features_version,
    created_by,
    created_time,
    updated_by,
    updated_time 
 FROM  hs_activity.member_invitation
 WHERE  (updated_time >= '{{ ds }}')
  AND  \$CONDITIONS 