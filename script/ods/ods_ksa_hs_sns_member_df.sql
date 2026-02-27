SELECT 
 id,
    member_id,
    sahm_id,
    nick_name,
    avatars,
    description,
    following,
    followers,
    posts,
    favorites,
    flag_bit,
    features,
    version,
    created_by,
    created_time,
    updated_by,
    updated_time 
 FROM  hs_sns.sns_member
 WHERE  1=1
  AND  \$CONDITIONS 