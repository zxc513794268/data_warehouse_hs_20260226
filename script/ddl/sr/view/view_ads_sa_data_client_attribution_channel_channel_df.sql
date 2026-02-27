drop VIEW if exists sahm_ads.view_ads_sa_data_client_attribution_channel_channel_df;
CREATE VIEW sahm_ads.view_ads_sa_data_client_attribution_channel_channel_df
-- 字段以及注释
(
     member_id                          COMMENT  "用户ID"
    ,account_owner_id                   COMMENT  "账户ID"
    ,attribution_channel                COMMENT  "归因渠道"
    ,reg_channel                        COMMENT  "注册渠道"
    ,reg_channel_name                   COMMENT  "注册渠道名称"
    ,open_channel                       COMMENT  "开户渠道"
    ,open_channel_name                  COMMENT  "开户渠道名称"
    ,sa_open_channel                    COMMENT  "SA开户渠道"
    ,sa_open_channel_name               COMMENT  "SA开户渠道名称"
    ,us_open_channel                    COMMENT  "US开户渠道"
    ,us_open_channel_name               COMMENT  "US开户渠道名称"
    ,deposit_channel                    COMMENT  "入金渠道"
    ,deposit_channel_name               COMMENT  "入金渠道名称"
    ,reg_attribution_channel            COMMENT  "注册归因渠道"
    ,reg_attribution_channel_name       COMMENT  "注册归因渠道名称"
    ,open_attribution_channel           COMMENT  "开户归因渠道"
    ,open_attribution_channel_name      COMMENT  "开户归因渠道名称"
    ,sa_open_attribution_channel        COMMENT  "SA开户归因渠道"
    ,sa_open_attribution_channel_name   COMMENT  "SA开户归因渠道名称"
    ,us_open_attribution_channel        COMMENT  "US开户归因渠道"
    ,us_open_attribution_channel_name   COMMENT  "US开户归因渠道名称"
    ,deposit_attribution_channel        COMMENT  "入金归因渠道"
    ,deposit_attribution_channel_name   COMMENT  "入金归因渠道名称"
    ,channel_district                   COMMENT  "地区"
    ,channel_department                 COMMENT  "部门"
    ,attribution_channel_name           COMMENT  "归因渠道名称"
    ,parent_id1                         COMMENT  "一级结构渠道"
    ,parent_id1_name                    COMMENT  "一级结构渠道名称"
    ,parent_id2                         COMMENT  "二级结构渠道"
    ,parent_id2_name                    COMMENT  "二级结构渠道名称"
    ,channel_type                       COMMENT  "渠道类型"
    ,created_time                       COMMENT  "创建时间"
    ,updated_time                       COMMENT  "创建时间"
)
COMMENT "全量用户实时归因渠道表"
AS
SELECT  a.member_id
       ,a.account_owner_id
       ,at_channel.attribution_channel
       ,a.reg_channel
       ,a.reg_channel_name
       ,a.open_channel
       ,a.open_channel_name
       ,a.sa_open_channel
       ,a.sa_open_channel_name
       ,a.us_open_channel
       ,a.us_open_channel_name
       ,a.deposit_channel
       ,a.deposit_channel_name
       ,at_channel.reg_attribution_channel
       ,at_channel.reg_attribution_channel_name
       ,at_channel.open_attribution_channel
       ,at_channel.open_attribution_channel_name
       ,at_channel.sa_open_attribution_channel
       ,at_channel.sa_open_attribution_channel_name
       ,at_channel.us_open_attribution_channel
       ,at_channel.us_open_attribution_channel_name
       ,at_channel.deposit_attribution_channel
       ,at_channel.deposit_attribution_channel_name
       ,at_channel.channel_district
       ,at_channel.channel_department
       ,at_channel.attribution_channel_name
       ,at_channel.parent_id1
       ,at_channel.parent_id1_name
       ,at_channel.parent_id2
       ,at_channel.parent_id2_name
       ,at_channel.channel_type
       ,a.created_time
       ,a.updated_time
FROM sahm_ads.ads_sa_data_client_attribution_channel_channel_df a
left join
(
    SELECT  member_id
           ,MAX(IF(node_type = 0,channel_id,NULL))      AS attribution_channel
           ,MAX(IF(node_type = 0,channel_name,NULL))    AS attribution_channel_name
           ,MAX(IF(node_type = 0,district,NULL))        AS channel_district
           ,MAX(IF(node_type = 0,department,NULL))      AS channel_department
           ,MAX(IF(node_type = 0,parent_id1,NULL))      AS parent_id1
           ,MAX(IF(node_type = 0,parent_id1_name,NULL)) AS parent_id1_name
           ,MAX(IF(node_type = 0,parent_id2,NULL))      AS parent_id2
           ,MAX(IF(node_type = 0,parent_id2_name,NULL)) AS parent_id2_name
           ,MAX(IF(node_type = 0,channel_type,NULL))    AS channel_type
           ,MAX(IF(node_type = 1,channel_id,NULL))      AS reg_attribution_channel
           ,MAX(IF(node_type = 1,channel_name,NULL))    AS reg_attribution_channel_name
           ,MAX(IF(node_type = 3,channel_id,NULL))      AS open_attribution_channel
           ,MAX(IF(node_type = 3,channel_name,NULL))    AS open_attribution_channel_name
           ,MAX(IF(node_type = 4,channel_id,NULL))      AS deposit_attribution_channel
           ,MAX(IF(node_type = 4,channel_name,NULL))    AS deposit_attribution_channel_name
           ,MAX(IF(node_type = 31,channel_id,NULL))     AS sa_open_attribution_channel
           ,MAX(IF(node_type = 31,channel_name,NULL))   AS sa_open_attribution_channel_name
           ,MAX(IF(node_type = 32,channel_id,NULL))     AS us_open_attribution_channel
           ,MAX(IF(node_type = 32,channel_name,NULL))   AS us_open_attribution_channel_name
    FROM
    (
        SELECT  mem.member_id
               ,mem.node_type
               ,mem.channel_id
               ,nm.channel_name
               ,nm.department
               ,nm.district
               ,nm.parent_id1
               ,nm.parent_id1_name
               ,nm.parent_id2
               ,nm.parent_id2_name
               ,nm.channel_type
        FROM sahm_ods.ods_hs_userinfo_member_attribution_node mem
        LEFT JOIN
        (
            SELECT  sell_channel
                   ,channel_name
                   ,department
                   ,district
                   ,parent_id1
                   ,parent_id1_name
                   ,parent_id2
                   ,parent_id2_name
                   ,channel_type
            FROM sahm_dim.view_dim_sa_pub_market_channel_rt
        ) nm
        ON mem.channel_id = nm.sell_channel
        WHERE mem.deleted = 0
    ) t1
    GROUP BY  t1.member_id
)  at_channel
on a.member_id=at_channel.member_id;