-- # 程序名称 : ads_sa_data_user_invite_data_res_di.py
-- # 程序版本 : V1.00
-- # 功能描述 : ads层开发脚本StorageLevel
-- # 业务描述 : 邀请获客每日表
-- # 参数描述 : start_date : 业务开始日期    end_date : 业务结束日期
-- # 执行频率 ：每日
-- # @Author : harry.he
-- # @Time   : 2023.06.15
-- # 数据来源 : 邀请获客中间表轻度聚合表：sahm_ads.ads_sas_data_user_invite_relation_data_agg_di
-- #
-- # **************************************************************************************************
SET hive.exec.dynamic.partition.mode = nonstrict;
SET hive.exec.dynamic.partition = true;
SET hive.exec.max.dynamic.partitions=10000;


insert overwrite table sahm_ads.ads_sa_data_user_invite_data_res_di partition (ds)
select 1                  as data_type,     -- 获客每日数据
       be_invited_way,                      -- 分享方式
       sum(reg_cnt)       as reg_cnt,       -- 注册人数
       sum(open_sa_cnt)   as open_sa_cnt,   -- 沙户开户人数
       sum(open_us_cnt)   as open_us_cnt,   -- 美户开户人数
       sum(open_cnt)      as open_cnt,      -- 开户人数
       sum(assets_in_cnt) as assets_in_cnt, -- 入资人数
       sum(trade_cnt)     as trade_cnt,     -- 交易人数
       ds                 as report_date,
       ds
from sahm_ads.ads_sa_data_user_invite_relation_data_agg_di
where ds >= '${start_date}'
  and ds <= '${end_date}'
group by be_invited_way, ds
union all
select 2                  as data_type,     -- 90日内每日获客
       be_invited_way,                      -- 分享方式
       sum(if(datediff(ds, invited_date) >= 0 and datediff(ds, invited_date) <= 90, reg_cnt, 0))       as reg_cnt,       -- 注册人数
       sum(if(datediff(ds, invited_date) >= 0 and datediff(ds, invited_date) <= 90, open_sa_cnt, 0))   as open_sa_cnt,   -- 沙户开户人数
       sum(if(datediff(ds, invited_date) >= 0 and datediff(ds, invited_date) <= 90, open_us_cnt, 0))   as open_us_cnt,   -- 美户开户人数
       sum(if(datediff(ds, invited_date) >= 0 and datediff(ds, invited_date) <= 90, open_cnt, 0))      as open_cnt,      -- 开户人数
       sum(if(datediff(ds, invited_date) >= 0 and datediff(ds, invited_date) <= 90, assets_in_cnt, 0)) as assets_in_cnt, -- 入资人数
       sum(if(datediff(ds, invited_date) >= 0 and datediff(ds, invited_date) <= 90, trade_cnt, 0))     as trade_cnt,     -- 交易人数
       ds                 as report_date,
       ds
from sahm_ads.ads_sa_data_user_invite_relation_data_agg_di
where ds >= '${start_date}'
  and ds <= '${end_date}'
group by be_invited_way, ds
;