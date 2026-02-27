create view view_dim_sa_pub_market_channel_rt as
with t_market_channel_union_org as (
  SELECT
    channel.id
    ,channel.name
    ,channel.`type`
    ,channel.code
    ,channel.mask_id
    ,org.id   AS orgid
    ,org.`level`
    ,org.name AS depname
    ,org.region_id
    ,org.parent_id
    ,channel.updated_by
    ,channel.updated_time
    ,channel.created_by
    ,channel.created_time
  FROM (
    SELECT
      id
      ,org_id
      ,name
      ,`type`
      ,code
      ,mask_id
      ,updated_by
      ,updated_time
      ,created_by
      ,created_time
    FROM
      sahm_ods.ods_hs_channel_market_channel
  ) channel
  LEFT JOIN(
     SELECT
       id
       ,`level`
       ,name
       ,region_id
       ,parent_id
     FROM
       sahm_ods.ods_hs_channel_market_channel_org
  ) org
  ON
    hannel.org_id = org.id
  WHERE
    channel.org_id <> 0
)
SELECT
  channel_org.id as sell_channel
  ,channel_org.name as channel_name
  ,channel_org.`type` as channel_type
  ,case channel_org.`type` when  1 then 'organic'
                           when  2 then 'non-organic'
                           else channel_org.`type` end as channel_type_name
  ,channel_dis.name                                                        AS district
  ,CASE WHEN channel_org.`level` = 0 THEN channel_org.name
        WHEN channel_org.`level` = 1 THEN channel_org1.name
        WHEN channel_org.`level` = 2 THEN channel_org2.name
        WHEN channel_org.`level` = 3 THEN channel_org3.name
        WHEN channel_org.`level` = 4 THEN channel_org4.name END            AS department
  ,channel_org.mask_id as mask_id
  ,channel_org.code as code
  ,channel_org.`level` as channel_level
  ,CASE WHEN channel_org.`level` = 1 THEN channel_org.orgid
        WHEN channel_org.`level` = 2 THEN channel_org1.id
        WHEN channel_org.`level` = 3 THEN channel_org2.id
        WHEN channel_org.`level` = 4 THEN channel_org3.id  ELSE null END   AS parent_id1
  ,CASE WHEN channel_org.`level` = 1 THEN channel_org.depname
        WHEN channel_org.`level` = 2 THEN channel_org1.name
        WHEN channel_org.`level` = 3 THEN channel_org2.name
        WHEN channel_org.`level` = 4 THEN channel_org3.name  ELSE null END AS parent_id1_name
  ,CASE WHEN channel_org.`level` = 2 THEN channel_org.orgid
        WHEN channel_org.`level` = 3 THEN channel_org1.id
        WHEN channel_org.`level` = 4 THEN channel_org2.id  ELSE null END   AS parent_id2
  ,CASE WHEN channel_org.`level` = 2 THEN channel_org.depname
        WHEN channel_org.`level` = 3 THEN channel_org1.name
        WHEN channel_org.`level` = 4 THEN channel_org2.name  ELSE null END AS parent_id2_name
  ,CASE WHEN channel_org.`level` = 3 THEN channel_org.orgid
        WHEN channel_org.`level` = 4 THEN channel_org1.id  ELSE null END   AS parent_id3
  ,CASE WHEN channel_org.`level` = 3 THEN channel_org.depname
        WHEN channel_org.`level` = 4 THEN channel_org1.name  ELSE null END AS parent_id3_name
  ,channel_org.updated_by as channel_updated_by
  ,channel_org.updated_time as channel_updated_time
  ,channel_org.created_by as channel_created_by
  ,channel_org.created_time as channel_created_time
  ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss') as created_time
FROM
  t_market_channel_union_org channel_org
LEFT JOIN(
  SELECT
    id
    ,name
  FROM
    sahm_ods.ods_hs_channel_market_channel_org
  where
    level = -1
) channel_dis
ON
  channel_org.region_id = channel_dis.id
LEFT JOIN(
  SELECT
    id
    ,parent_id
    ,name
  FROM
    sahm_ods.ods_hs_channel_market_channel_org
) channel_org1
ON
  channel_org.parent_id = channel_org1.id
LEFT JOIN(
  SELECT
    id
    ,parent_id
    ,name
  FROM
    sahm_ods.ods_hs_channel_market_channel_org
) channel_org2
ON
  channel_org1.parent_id = channel_org2.id
LEFT JOIN(
  SELECT
    id
    ,parent_id
    ,name
  FROM
    sahm_ods.ods_hs_channel_market_channel_org
) channel_org3
ON
  channel_org2.parent_id = channel_org3.id
LEFT JOIN(
  SELECT
    id
    ,name
  FROM
    sahm_ods.ods_hs_channel_market_channel_org
) channel_org4
ON
  channel_org3.parent_id = channel_org4.id
