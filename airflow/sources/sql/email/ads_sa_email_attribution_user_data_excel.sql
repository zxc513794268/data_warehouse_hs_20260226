--@author:   byron.wu
--@time:     2025/03/24 14:23
--@version:  1.0.0
--@desc:     Sahm用户入资报表邮件, 需求链接:https://e5mgsch64p.feishu.cn/docx/AKvFdfqpNoOrI0xjvFqcON4jnKc
--           op - Operation(郑梦&陈艳芳)
--           用户归因数据
--@modify:

with t_department as
(
    select
        sell_channel
        ,channel_name
        ,channel_type -- 渠道类型：[1-自然渠道, 2-非自然渠道]
        ,department
        ,parent_id1
        ,parent_id2
    from sahm_dim.dim_sa_pub_market_channel_df
),tmp_user_attribution_change as(
select
    a.member_id
     ,a.reg_attribution_channel
     ,case when c.parent_id1 in (1320,1208) then '是' else '否' end as is_kol_reg
     ,case b.channel_type_reg when 1 then '自然渠道' when 2 then '非自然渠道' when 4 then '兜底渠道' else null end as channel_type_reg
     ,c.channel_name        as reg_attribution_channel_name
     ,c.department    as reg_department
     ,t.reg_date
     ,a.open_attribution_channel
     ,case when d.parent_id1 in (1320,1208) then '是' else '否' end as is_kol_open
     ,case b.channel_type_open when 1 then '自然渠道' when 2 then '非自然渠道'  when 4 then '兜底渠道' else null end as channel_type_open
     ,d.channel_name as open_attribution_channel_name
     ,d.department    as open_department
     ,t.open_date
     ,a.deposit_attribution_channel
     ,case when e.parent_id1 in (1320,1208) then '是' else '否' end as is_kol_deposit
     ,case when e.parent_id2 in (1299,1303) then e.parent_id2 else '否' end as is_ads_deposit
     ,case b.channel_type_deposit when 1 then '自然渠道' when 2 then '非自然渠道' when 4 then '兜底渠道' else null end as channel_type_deposit
     ,e.channel_name as deposit_attribution_channel_name
     ,e.department    as deposit_department
     ,t.assets_in_date
     ,case when t.open_date is not null then datediff(t.open_date,t.reg_date) else null end as reg_and_open_daydiff -- `注册开户间隔（Day）`
     ,case when t.assets_in_date is not null and t.open_date is not null then datediff(t.assets_in_date,t.open_date) else null end as open_and_deposit_daydiff -- `开户入资间隔（Day）`
     ,case when t.assets_in_date is not null then datediff(t.assets_in_date,t.reg_date) else null end as reg_and_deposit_daydiff -- `注册入资间隔（Day）`
from sahm_dws.dws_sas_pty_user_info_df a
left join
(
     select
         member_id
        ,MAX(IF(node_type = 1, channel_type, NULL)) as channel_type_reg
        ,MAX(IF(node_type = 3, channel_type, NULL)) as channel_type_open
        ,MAX(IF(node_type = 4, channel_type, NULL)) as channel_type_deposit
    from sahm_dwd.dwd_sas_chn_member_attribution_node_df
    where   deleted=0
    group by member_Id
) b
on a.member_id = b.member_id
left join
(
    select
        member_id
        ,reg_date
        ,if(open_date=current_date,null,open_date) open_date
        ,assets_in_date
    from sahm_dws.dws_sas_pub_user_first_data_df

) t on a.member_id=t.member_id
left join t_department c on a.reg_attribution_channel       = c.sell_channel
left join t_department d on a.open_attribution_channel      = d.sell_channel
left join t_department e on a.deposit_attribution_channel   = e.sell_channel
where a.reg_date>='2025-01-01' and a.reg_date<='{{ ds }}'
or ( t.assets_in_date>='2025-01-01' and t.assets_in_date<='{{ ds }}'and a.reg_date<'2025-01-01')
or ( a.open_date>='2025-01-01' and a.open_date<='{{ ds }}' and  a.reg_date<'2025-01-01')
)
select
member_id
,reg_attribution_channel as `注册归因渠道`
,channel_type_reg as `注册渠道属性`
,reg_attribution_channel_name as `注册归因渠道名称`
,reg_department as `注册归因渠道部门`
,reg_date as `注册时间`
,open_attribution_channel as `开户归因渠道`
,channel_type_open as `开户归因渠道属性`
,open_attribution_channel_name as `开户归因渠道名称`
,open_department as `开户归因渠道部门`
,open_date as `开户时间`
,deposit_attribution_channel as `入资归因渠道`
,is_ads_deposit as `入资是否ads（如果是以下二级部门，展示具体的部门ID：（1299or1303）`
,channel_type_deposit as `入资归因渠道属性`
,deposit_attribution_channel_name as `入资归因渠道名称`
,deposit_department as `入资归因渠道部门`
,assets_in_date as `入资时间`
,reg_and_open_daydiff as `注册开户间隔（day）`
,open_and_deposit_daydiff as `开户入资间隔（day）`
,reg_and_deposit_daydiff as `注册入资间隔（day）`
from tmp_user_attribution_change