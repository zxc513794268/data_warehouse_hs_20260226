-- #!/usr/bin/python
-- # -*- coding: utf-8 -*-
-- #**************************************************************************************************
-- # Program Name          : mv_ads_sa_data_channel_appsflyer_di
-- # Program Version       : V1.00
-- # Function Description  : ads_user_profile
-- # Business Description  : sahm 用户标签--交易信息
-- # Parameter Description : 物化视图,分区视图，每次刷新包含当前日期的5个自然日内的分区数据。
-- # Execution Frequency   ：DAY
-- # Author                : Byron.wu
-- # Create Date           : 2024-06-06
-- # Data Source           :
-- # LOG                   :
-- # 基表数据有变化需初始化    :REFRESH  MATERIALIZED VIEW sahm_ads.mv_ads_sa_data_channel_appsflyer_di ;
-- # **************************************************************************************************
DROP MATERIALIZED VIEW IF EXISTS sahm_ads.mv_ads_sa_data_channel_appsflyer_di;
CREATE MATERIALIZED VIEW sahm_ads.mv_ads_sa_data_channel_appsflyer_di
(
    init_date comment '数据日期'
    ,channel_id comment '渠道ID'
    ,install_cnt comment '激活用户数'
    ,reg_cnt     comment '注册用户数'
    ,open_cnt     comment '首开户用户数'
    ,first_asset_cnt comment '首入资用户数'
    ,first_asset_in_balance comment '首入资金额'
    ,asset_cnt comment '入资用户数(不包含首入资)'
    ,asset_in_balance comment '入资金额(不包含首入资)'
    ,trade_cnt comment '交易用户数'
    ,new_reg_cnt comment '新户注册用户数'
    ,new_open_cnt comment '新户开户用户数'
    ,new_first_asset_cnt comment '新户首入资用户数'
    ,new_first_asset_in_balance comment '新户首入资金额'
    ,new_asset_cnt comment '新户入资用户数'
    ,new_asset_in_balance comment '新户入资金额'
    ,new_trade_cnt comment '新户交易用户数'
    ,create_time comment '聚合数据生成时间'
) comment 'Data-AF广告依据渠道统计数据'
DISTRIBUTED BY HASH(`init_date`) BUCKETS 3
REFRESH ASYNC START('2024-06-05 04:00:00')  EVERY (interval 8 hour)
PARTITION BY `init_date`
PROPERTIES (
    "auto_refresh_partitions_limit" = "5"
)
as
select
    init_date
     ,channel_id
     ,count(distinct case when ad_event=0 then appsflyer_id end) as install_cnt
     ,count(distinct case when ad_event=1 then member_id end) as reg_cnt
     ,count(distinct case when ad_event=2 then member_id end) as open_cnt
     ,count(distinct case when ad_event=4 then member_id end) as first_asset_cnt
     ,coalesce(sum( case when ad_event=4 then ad_balance end),0) as first_asset_in_balance
     ,count(distinct case when ad_event=41 then member_id end) as asset_cnt
     ,coalesce(sum( case when ad_event=41 then ad_balance end),0) as asset_in_balance
     ,count(distinct case when ad_event=5 then member_id end) as trade_cnt
     ,count(distinct case when ad_event=1 and is_new_user=1 then member_id end) as new_reg_cnt
     ,count(distinct case when ad_event=2 and is_new_user=1 then member_id end) as new_open_cnt
     ,count(distinct case when ad_event=4 and is_new_user=1 then member_id end) as new_first_asset_cnt
     ,coalesce(sum(case when ad_event=4 and is_new_user=1 then ad_balance end),0) as new_first_asset_in_balance
     ,count(distinct case when ad_event=41 and is_new_user=1 then member_id end) as new_asset_cnt
     ,coalesce(sum(case when ad_event=41 and is_new_user=1 then ad_balance end),0) as new_asset_in_balance
     ,count(distinct case when ad_event=5 and is_new_user=1 then member_id end) as new_trade_cnt
     ,now() as create_time
FROM sahm_ads.ads_sa_data_member_appsflyer_di
group by init_date,channel_id
order by init_date,channel_id;