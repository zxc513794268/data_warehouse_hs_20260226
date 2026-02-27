-- #!/usr/bin/python
-- # -*- coding: utf-8 -*-
-- #**************************************************************************************************
-- # Program Name          : mv_ads_data_xshare_channel_current_summary_df
-- # Program Version       : V1.00
-- # Function Description  : ads
-- # Business Description  : sahm Xshare 渠道汇总
-- # Parameter Description : 物化视图
-- # Execution Frequency   ：DAY
-- # Author                : Byron.wu
-- # Create Date           : 2025-06-24
-- # Data Source           : 手动刷新
-- # LOG                   :
-- # 基表数据有变化需初始化    :REFRESH  MATERIALIZED VIEW sahm_ads.mv_ads_sa_data_xshare_channel_data_df ;
-- # **************************************************************************************************
DROP MATERIALIZED VIEW IF EXISTS sahm_ads.mv_ads_sa_data_xshare_channel_data_df;
CREATE MATERIALIZED VIEW sahm_ads.mv_ads_sa_data_xshare_channel_data_df
(
    `merchant_id`                       COMMENT  '商户id'
    ,`sell_channel`                     COMMENT  '渠道id'
    ,`init_date`                        COMMENT  '数据日期'
    ,`data_type`                        COMMENT  '数据类型:1-当日,21-日新户，22-周新户，23-月新户'
    ,`init_week`                        COMMENT  '所属周'
    ,`init_month`                       COMMENT  '所属月'
    ,`channel_name`                     COMMENT  '渠道名称'
    ,`channel_type`                     COMMENT  '渠道类型'
    ,`district`                         COMMENT  '地区'
    ,`department`                       COMMENT  '部门'
    ,`mask_id`                          COMMENT  'mask_id'
    ,`code`                             COMMENT  '邀请码'
    ,`reg_num`                          COMMENT  '注册人数'
    ,`open_num`                         COMMENT  '首开户人数'
    ,`deposit_num`                      COMMENT  '首入资人数'
    ,`update_time`                      COMMENT  '数据刷新时间'
) COMMENT "手动刷新-Xshare费结算商户渠道统计数据视图(数据保持离线T+1时效)"
DISTRIBUTED BY HASH(`merchant_id`,`sell_channel`) BUCKETS 3 AS
with date_data as
(
select
date(date_add('2023-04-20',dateOffset)) as init_date
,mcd.merchant_id
,mcd.channel_id as sell_channel
,sc.channel_name
,sc.channel_type
,sc.district
,sc.department
,sc.mask_id
,sc.code
from (

SELECT
row_number() over( order by u.value) as dateOffset
,u.value
FROM
    (
        select split(space(datediff(current_date, '2023-04-20')-2), ' ') as array_column
    ) AS t
,
    UNNEST(t.array_column) AS u(value)
) t
left join
(
    select
       distinct  merchant_id,channel_id
    from sahm_dim.dim_sa_pub_merchant_channel_di
) mcd  on 1=1
left join
(
    select
        sell_channel
        ,channel_name
        ,channel_type
        ,district
        ,department
        ,mask_id
        ,code
    from sahm_dim.dim_sa_pub_market_channel_df
) sc
on sc.sell_channel=mcd.channel_id
),user_data as
(
    select
        t.member_id
        ,t. reg_attribution_channel
        ,IF(t1.reg_date>=CURRENT_DATE,NULL,t1.reg_date) as reg_date
        ,t. open_attribution_channel
        ,IF(t1.open_date>=CURRENT_DATE,NULL,t1.open_date) as open_date
        ,t. deposit_attribution_channel
        ,IF(t1.assets_in_date>=CURRENT_DATE,NULL,t1.assets_in_date) as assets_in_date
    from sahm_ads.ads_sa_data_client_attribution_channel_channel_df t
    left join sahm_dws. dws_sas_pub_user_first_data_df t1
    on t.member_id=t1.member_id
)
select
merchant_id
,sell_channel
,init_date
,data_type
,init_week
,init_month
,channel_name
,channel_type
,district
,department
,mask_id
,code
,reg_num
,open_num
,deposit_num
,now() as update_time
from (
select
dd.merchant_id
,dd.sell_channel
,dd.init_date
,1 as data_type
,concat(date_format(DATE_SUB(dd.init_date, INTERVAL DAYOFWEEK(dd.init_date) - 1 DAY),"%Y%m%d"),'-',date_format(DATE_ADD(dd.init_date, INTerval 7 - dayofweek(dd.init_date) day),"%Y%m%d")) as init_week
,substr(dd.init_date,1,7) as init_month
,dd.channel_name
,dd.channel_type
,dd.district
,dd.department
,dd.mask_id
,dd.code
,coalesce(rt.reg_num,0) as reg_num
,coalesce(ot.open_num,0) as open_num
,coalesce(dt.deposit_num,0) as deposit_num
from date_data dd
left join
(
    select
        date(reg_date) as reg_date
        ,reg_attribution_channel
        ,count(distinct member_id) as reg_num
    from user_data
    where reg_attribution_channel is not null
    group by date(reg_date) ,reg_attribution_channel
) rt on dd.init_date=rt.reg_date and dd.sell_channel=rt.reg_attribution_channel
left join
(
    select
        date(open_date) as open_date
        ,open_attribution_channel
        ,count(distinct member_id) as open_num
    from user_data
    where open_attribution_channel is not null
    group by date(open_date) ,open_attribution_channel
) ot on dd.init_date=ot.open_date and dd.sell_channel=ot.open_attribution_channel
left join
(
    select
        date(assets_in_date) as assets_in_date
        ,deposit_attribution_channel
        ,count(distinct member_id) as deposit_num
    from user_data
    where deposit_attribution_channel is not null
    group by date(assets_in_date) ,deposit_attribution_channel
) dt on dd.init_date=dt.assets_in_date and dd.sell_channel=dt.deposit_attribution_channel
union all
select
dd.merchant_id
,dd.sell_channel
,dd.init_date
,21 as data_type
,concat(date_format(DATE_SUB(dd.init_date, INTERVAL DAYOFWEEK(dd.init_date) - 1 DAY),"%Y%m%d"),'-',date_format(DATE_ADD(dd.init_date, INTerval 7 - dayofweek(dd.init_date) day),"%Y%m%d")) as init_week
,substr(dd.init_date,1,7) as init_month
,dd.channel_name
,dd.channel_type
,dd.district
,dd.department
,dd.mask_id
,dd.code
,coalesce(rt.reg_num,0) as reg_num
,coalesce(ot.open_num,0) as open_num
,coalesce(dt.deposit_num,0) as deposit_num
from date_data dd
left join
(
    select
        date(reg_date) as reg_date
        ,reg_attribution_channel
        ,count(distinct member_id) as reg_num
    from user_data
    group by date(reg_date) ,reg_attribution_channel
) rt on dd.init_date=rt.reg_date and dd.sell_channel=rt.reg_attribution_channel
left join
(
    select
        date(open_date) as open_date
        ,open_attribution_channel
        ,count(distinct member_id) as open_num
    from user_data
    where date(open_date)=date(reg_date)
    group by date(open_date) ,open_attribution_channel
) ot on dd.init_date=ot.open_date and dd.sell_channel=ot.open_attribution_channel
left join
(
    select
        date(assets_in_date) as assets_in_date
        ,deposit_attribution_channel
        ,count(distinct member_id) as deposit_num
    from user_data
    where date(assets_in_date)=date(reg_date)
    group by date(assets_in_date) ,deposit_attribution_channel
) dt on dd.init_date=dt.assets_in_date and dd.sell_channel=dt.deposit_attribution_channel
union all
select
dd.merchant_id
,dd.sell_channel
,dd.init_date
,22 as data_type
,concat(date_format(DATE_SUB(dd.init_date, INTERVAL DAYOFWEEK(dd.init_date) - 1 DAY),"%Y%m%d"),'-',date_format(DATE_ADD(dd.init_date, INTerval 7 - dayofweek(dd.init_date) day),"%Y%m%d")) as init_week
,substr(init_date,1,7) as init_month
,dd.channel_name
,dd.channel_type
,dd.district
,dd.department
,dd.mask_id
,dd.code
,coalesce(rt.reg_num,0) as reg_num
,coalesce(ot.open_num,0) as open_num
,coalesce(dt.deposit_num,0) as deposit_num
from date_data dd
left join
(
    select
        reg_date
        ,reg_attribution_channel
        ,count(distinct member_id) as reg_num
    from user_data
    group by reg_date ,reg_attribution_channel
) rt on dd.init_date=rt.reg_date and dd.sell_channel=rt.reg_attribution_channel
left join
(
    select
        open_date
        ,open_attribution_channel
        ,count(distinct member_id) as open_num
    from user_data
    where year(open_date)=year(reg_date)
    and week(open_date)=week(reg_date)
    group by open_date ,open_attribution_channel
) ot on dd.init_date=ot.open_date and dd.sell_channel=ot.open_attribution_channel
left join
(
    select
        assets_in_date
        ,deposit_attribution_channel
        ,count(distinct member_id) as deposit_num
    from user_data
    where year(assets_in_date)=year(reg_date)
    and week(assets_in_date)=week(reg_date)
    group by assets_in_date ,deposit_attribution_channel
) dt on dd.init_date=dt.assets_in_date and dd.sell_channel=dt.deposit_attribution_channel
union all
select
dd.merchant_id
,dd.sell_channel
,dd.init_date
,23 as data_type
,concat(date_format(DATE_SUB(dd.init_date, INTERVAL DAYOFWEEK(dd.init_date) - 1 DAY),"%Y%m%d"),'-',date_format(DATE_ADD(dd.init_date, INTerval 7 - dayofweek(dd.init_date) day),"%Y%m%d")) as init_week
,substr(dd.init_date,1,7) as init_month
,dd.channel_name
,dd.channel_type
,dd.district
,dd.department
,dd.mask_id
,dd.code
,coalesce(rt.reg_num,0) as reg_num
,coalesce(ot.open_num,0) as open_num
,coalesce(dt.deposit_num,0) as deposit_num
from date_data dd
left join
(
    select
        reg_date
        ,reg_attribution_channel
        ,count(distinct member_id) as reg_num
    from user_data
    group by reg_date ,reg_attribution_channel
) rt on dd.init_date=rt.reg_date and dd.sell_channel=rt.reg_attribution_channel
left join
(
    select
        open_date
        ,open_attribution_channel
        ,count(distinct member_id) as open_num
    from user_data
    where date(date_trunc('MONTH',open_date))=date(date_trunc('MONTH',reg_date))
    group by open_date ,open_attribution_channel
) ot on dd.init_date=ot.open_date and dd.sell_channel=ot.open_attribution_channel
left join
(
    select
        assets_in_date
        ,deposit_attribution_channel
        ,count(distinct member_id) as deposit_num
    from user_data
    where date(date_trunc('MONTH',assets_in_date))=date(date_trunc('MONTH',reg_date))
    group by assets_in_date ,deposit_attribution_channel
) dt on dd.init_date=dt.assets_in_date and dd.sell_channel=dt.deposit_attribution_channel
) all_tb
;