--  *************************************************************************************************
--  Program Name          : ads_sa_data_member_appsflyer_di.sql
--  Program Version       : V1.00
--  Function Description  : ads_script
--  Business Description  : YH 看板需求appsflyer channel
--  Parameter Description :
--  Execution Frequency   ：DAY
--  Author                : theo.zeng
--  Create Date           : 2024-07-02
--  Data Source 		  :
--  Log                   :
--  **************************************************************************************************


WITH in_app_event as
         (
             SELECT
                 appsflyer_id
                  ,CASE WHEN
                                event_name="install" then appsflyer_id
                        ELSE
                            -- rID值 - 最后 5 个字符 = member_id
                            SUBSTR(get_json_object(event_value,'$.rID'),1,(LENGTH(get_json_object(event_value,'$.rID')) - 5))
                 END                                                                                                     AS member_id

                  -- 截取rid字符串的最后 5 个字符 = lastEventRID
                  ,substr(get_json_object(event_value,'$.rID'),-5)                                                         AS lastEventRID
                  ,coalesce(ad_campaign,"")                                                                                AS ad_campaign
                  ,coalesce(ad_campaign_id,"")                                                                             AS ad_campaign_id
                  ,coalesce(ad_partner,'')                                                                                 AS ad_partner
                  ,coalesce(ad_agency,"")                                                                                  AS ad_agency
                  ,coalesce(cast(ad_balance as decimal(32,9)),0)                                                           AS ad_balance
                  ,CASE
                       WHEN event_name = 'install' THEN 0
                       WHEN event_name = 'app_sign_in_new_user' THEN 1
                       WHEN event_name = 'first_accsuccess' THEN 2
                       WHEN event_name = 'firstAssetsSuccess' THEN 4
                       WHEN event_name = 'AssetsSuccess' THEN 41
                       WHEN event_name = 'OrdSuccess' THEN 5 END                                                            AS ad_event
                  ,ad_time                                                                                                 AS ad_time
                  ,ds
                  ,channel_id                                                                                              AS channel_id
                  ,network_account_id
                  ,country_code
                  ,adset_id
             FROM
                 sahm_dim.dim_sa_data_member_appsflyer_di
             WHERE
                     nvl(ad_partner, "") <> 'test'
               AND
                     ds <= "${end_date}" and ds >= "${start_date}"
               AND
                 (
                                 event_name IN ("app_sign_in_new_user","first_accsuccess","firstAssetsSuccess","OrdSuccess","AssetsSuccess")
                             AND LENGTH(get_json_object(event_value,'$.rID')) > 5
                         OR event_name="install" -- 激活事件无用户ID
                     )
         ),

     t_app as (
         SELECT
             ds as init_date
              ,appsflyer_id
              ,member_id
              ,ad_event
              ,ad_partner
              ,ad_campaign
              ,ad_agency
              ,ad_campaign_id
              ,ad_time
              ,ad_balance
              ,ds
              ,channel_id
              ,network_account_id
              ,country_code
              ,adset_id
         FROM
             in_app_event
         WHERE
             (ad_event<>0
                 AND
                 -- AF有效用户过滤
              lastEventRID = substr(cast(cast(member_id as bigint) * 9999 as string), 1, 5))
            OR
                 ad_event=0

     ),

     ads_sa_data_member_appsflyer_di_01 as (
         SELECT
             t.init_date
              ,t.appsflyer_id
              ,case when t.ad_event=0 then null else t.member_id end as member_id
              ,case when t_reg.member_id is not null then 1 else 0 end as is_new_user
              ,t.ad_event
              ,t.channel_id
              ,t.ad_partner
              ,t.ad_campaign
              ,t.ad_agency
              ,t.ad_campaign_id
              ,t.ad_time
              ,t.ad_balance
              ,t.network_account_id
              ,t.country_code
              ,t.adset_id
              ,t.ds
         FROM
             (
                 SELECT * FROM  t_app
             ) t

                 -- 关联用户注册表
                 LEFT JOIN
             (
                 SELECT
                     id as member_id
                      ,substr(max(created_date),1,10) as reg_date
                 FROM
                     sahm_dwd.dwd_sas_pty_member_df
                 GROUP BY
                     id
             ) t_reg on t.member_id=t_reg.member_id and t.ds=t_reg.reg_date


     ),


-- INSERT OVERWRITE TABLE sahm_ads.ads_sa_data_member_appsflyer_di
-- 20241112 新增去重逻辑，确保每个设备号appsflyer_id、每个事件类型ad_event、每个member_id，这3个维度下只会有一条记录
     no_distinct_result as (
         SELECT
             init_date
              ,appsflyer_id
              ,member_id
              ,is_new_user
              ,ad_event
              ,channel_id
              ,ad_partner
              ,ad_campaign
              ,ad_agency
              ,ad_campaign_id
              ,ad_time
              ,ad_balance
              ,'system'           AS created_by
              ,'system'           AS updated_by
              ,current_timestamp  AS created_time
              ,current_timestamp  AS updated_time
              ,network_account_id
              ,country_code
              ,adset_id
              ,ds
         FROM
             ads_sa_data_member_appsflyer_di_01
     ),


     ranked_af_ads_result as (
         select
             ROW_NUMBER() OVER (
                 PARTITION BY appsflyer_id,member_id,ad_event
                 ORDER BY ad_event asc
                 ) AS rn,
             *
         from no_distinct_result
     )


INSERT OVERWRITE TABLE sahm_ads.ads_sa_data_member_appsflyer_di
SELECT
    init_date
     ,appsflyer_id
     ,member_id
     ,is_new_user
     ,ad_event
     ,channel_id
     ,ad_partner
     ,ad_campaign
     ,ad_agency
     ,ad_campaign_id
     ,ad_time
     ,ad_balance
     ,'system'           AS created_by
     ,'system'           AS updated_by
     ,current_timestamp  AS created_time
     ,current_timestamp  AS updated_time
     ,network_account_id
     ,country_code
     ,adset_id
     ,ds
FROM
    ranked_af_ads_result
where
        rn = 1;