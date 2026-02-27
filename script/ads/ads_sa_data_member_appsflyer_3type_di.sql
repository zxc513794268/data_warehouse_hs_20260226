-- union all 版本
-- 子查询1，Sahm广告渠道表，处理内容：ad_partner 配置的 none 转化为空字符串
with channel_ids as (
    select
        channel_id,
        ad_partner,
        ad_campaign_id,
        ad_agency,
        network_account_id,
        ds
    from
        sahm_dim.dim_sa_chn_appsflyer_refine_data_matched_di
    where
        1=1
        and provider = 2
        and ds >= "${start_date}"
        and ds <= "${end_date}"
),

-- 子查询2，AF事件明细表，处理内容：对当日所有事件通过row_number生成唯一id
af_event as (
    select
        ROW_NUMBER() OVER (order by appsflyer_id asc) AS unique_id
       ,ds
       ,appsflyer_id
       ,event_name
       ,event_value
       ,media_source
       ,campaign
       ,campaign_id
       ,partner
       ,event_time
       ,install_time
       ,event_revenue_usd
       ,network_account_id
       ,country_code
       ,adset_id
    from sahm_ads.ads_sa_appsflyer_in_app_events_report_di
    where
      ds >= "${start_date}"
      and ds <= "${end_date}"
),

-- 关联广告四要素匹配的渠道号结果表
af_event_with_channel as (
    select
         a.unique_id
        ,a.ds as init_date
        ,a.appsflyer_id
        ,a.event_name
        ,a.event_value
        -- 新匹配的渠道号
        ,coalesce(b.channel_id, 'no_match') as channel_id
        ,a.media_source
        ,a.campaign
        ,a.campaign_id
        ,a.partner
        ,a.event_time
        ,a.install_time
        ,a.event_revenue_usd
        ,'1' as priority_rank
        ,'1' as priority
        ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss') AS created_time
        ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss') AS updated_time
        -- 新增两个字段
        ,a.network_account_id
        ,a.country_code
        ,a.adset_id
        ,a.ds
    from
        af_event a
    left join
        channel_ids b
    on
        a.media_source = b.ad_partner
        and a.partner = b.ad_agency
        and a.campaign_id = b.ad_campaign_id
        and a.network_account_id = b.network_account_id
        and a.ds = b.ds
),

-- 插入语句，将事件对应优先级最高的渠道号作为最后结果写入原DIM层结果表
dim_sa_data_member_appsflyer_di_temp as (
    SELECT
       unique_id
      ,init_date
      ,appsflyer_id
      ,event_name
      ,event_value
      ,channel_id
      ,media_source as ad_partner
      ,campaign as ad_campaign
      ,campaign_id as ad_campaign_id
      ,partner as ad_agency
      ,event_time as ad_time
      ,install_time
      ,event_revenue_usd as ad_balance
      ,priority_rank
      ,priority
      ,created_time
      ,updated_time
      ,network_account_id
      ,country_code
      ,adset_id
      ,ds
    FROM af_event_with_channel
),



----------------------------------------- 原始ads_sa_data_member_appsflyer_di逻辑 ------------------------------------------------



in_app_event as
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
            ,install_time
            ,ds
            ,channel_id                                                                                              AS channel_id
            ,network_account_id
            ,country_code
            ,adset_id
        FROM
            dim_sa_data_member_appsflyer_di_temp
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
        ,install_time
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
        ,t.install_time
        ,t.ad_balance
        ,t.ds
        ,t.network_account_id
        ,t.country_code
        ,t.adset_id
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
        ,install_time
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
),


ads_sa_data_member_appsflyer_di_temp as (
-- INSERT OVERWRITE TABLE sahm_ads.ads_sa_data_member_appsflyer_di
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
    ,install_time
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
    rn = 1
),



----------------------------------------- 新ads_sa_data_member_appsflyer_3type_di 过滤注册、开户、首入资逻辑 ------------------------------------------------
-- 基于ads的表过滤出激活事件记录（初始化执行，日期从2023-10-26至初始化前一天）
af_base as (
    select
         init_date
        ,appsflyer_id
        ,member_id
        ,channel_id
        ,ad_partner
        ,ad_campaign
        ,ad_agency
        ,ad_campaign_id
        ,ad_time
        ,install_time
        ,ad_event
        ,created_by
        ,updated_by
        ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss') AS created_time
        ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss') AS updated_time
        ,network_account_id
        ,country_code
        ,adset_id
        ,ds
    from ads_sa_data_member_appsflyer_di_temp
    where
        1 = 1
        and ds <= "${end_date}" and ds >= "${start_date}"
        -- ds <= '2025-01-16' and ds >= "2023-10-26"
        and ad_event in (1,2,4)
)

insert overwrite table sahm_ads.ads_sa_data_member_appsflyer_3type_di
select
   init_date
  ,appsflyer_id
  ,member_id
  ,channel_id
  ,ad_partner
  ,ad_campaign
  ,ad_agency
  ,ad_campaign_id
  ,ad_time
  ,install_time
  ,ad_event
  ,created_by
  ,updated_by
  ,created_time
  ,updated_time
  ,network_account_id
  ,country_code
  ,adset_id
  ,ds
from
  af_base
