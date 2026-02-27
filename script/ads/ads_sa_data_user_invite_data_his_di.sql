-- # 程序名称 : ads_sa_data_user_invite_data_his_di.py
-- # 程序版本 : V1.00
-- # 功能描述 : ads层开发脚本StorageLevel
-- # 业务描述 : 邀请获客每日表
-- # 参数描述 : start_date : 业务开始日期    end_date : 业务结束日期
-- # 执行频率 ：每日
-- # @Author : harry.he
-- # @Time   : 2023.06.15
-- # 数据来源 : 获客每日情况表：sahm_ads.ads_sa_data_user_invite_data_res_di
-- #
-- # **************************************************************************************************
SET hive.exec.dynamic.partition.mode = nonstrict;
SET hive.exec.dynamic.partition = true;
SET hive.exec.max.dynamic.partitions=10000;

insert overwrite table sahm_ads.ads_sa_data_user_invite_data_his_di partition (ds)
select Tb.data_type,                                                      -- 数据类型，1：历史表， 2:90日内历史获客表
       Tb.be_invited_way,                                                 -- 分享方式
       sum(Tb.reg_cnt)                         as reg_cnt,                -- 注册人数
       sum(Tb.open_cnt)                        as open_cnt,               -- 开户人数
       sum(Tb.open_sa_cnt)                     as open_sa_cnt,            -- 沙户开户人数
       sum(Tb.open_us_cnt)                     as open_us_cnt,            -- 美户开户人数
       sum(Tb.assets_in_cnt)                   as assets_in_cnt,          -- 入资人数
       sum(Tb.trade_cnt)                       as trade_cnt,              -- 交易人数
       sum(Tb.open_sa_cnt) / sum(Tb.reg_cnt)   as reg_turn_sa_ratio,      -- 沙户开户/注册转化率
       sum(Tb.open_us_cnt) / sum(Tb.reg_cnt)   as reg_turn_us_ratio,      -- 美户开户/注册转化率
       sum(Tb.open_cnt) / sum(Tb.reg_cnt)      as reg_turn_open_ratio,    -- 开户/注册转化率
       sum(Tb.assets_in_cnt) / sum(Tb.reg_cnt) as reg_turn_deposit_ratio, -- 入资/注册转化率
       sum(Tb.trade_cnt) / sum(Tb.reg_cnt)     as reg_turn_trade_ratio,   -- 交易/注册转化率
       Ta.ds                                   as report_date,
       Ta.ds                                   as ds
from (select date_add("${start_date}",  i) as ds
      from  (select 1)dual
                lateral view
                    posexplode(split(repeat(',',datediff("${end_date}", "${start_date}")),',')) pe as i, x ) Ta
         join sahm_ads.ads_sa_data_user_invite_data_res_di Tb on Tb.ds <= Ta.ds
group by Ta.ds, Tb.be_invited_way, Tb.data_type;