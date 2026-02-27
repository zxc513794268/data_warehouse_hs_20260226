-- # 程序名称 : ads_sa_data_user_invite_relation_data_agg_di.py
-- # 程序版本 : V1.00
-- # 功能描述 : ads层开发脚本StorageLevel
-- # 业务描述 : 邀请获客中间表轻度聚合
-- # 参数描述 : start_date : 业务开始日期 end_date : 业务结束日期
-- # 执行频率 ：每日
-- # @Author : harry.he
-- # @Time   : 2023.06.15
-- # 数据来源 : 邀请获客中间表：sahm_ads.ads_sa_data_user_invite_relation_data_di
-- # **************************************************************************************************
SET hive.exec.dynamic.partition.mode = nonstrict;
SET hive.exec.dynamic.partition = true;
SET hive.exec.max.dynamic.partitions=10000;


insert overwrite table sahm_ads.ads_sa_data_user_invite_relation_data_agg_di partition (ds)
select Tb.inviter_be_invited,
       Tb.inviter_id,
       min(Tb.invited_date)       as invited_date,
       Tb.be_invited_way,
       sum(Tb.reg_cnt)            as reg_cnt,
       sum(Tb.open_cnt)           as open_cnt,
       sum(Tb.open_sa_cnt)        as open_sa_cnt,
       sum(Tb.open_us_cnt)        as open_us_cnt,
       sum(Tb.assets_in_cnt)      as assets_in_cnt,
       sum(Tb.assets_in_standard) as assets_in_standard,
       sum(Tb.trade_cnt)          as trade_cnt,
       Tb.ds
from (select Ta.inviter_be_invited,
             Ta.inviter_id,
             Ta.invited_date,
             Ta.be_invited_way,
             max(Ta.reg_cnt)            as reg_cnt,
             max(Ta.open_cnt)           as open_cnt,
             max(Ta.open_sa_cnt)        as open_sa_cnt,
             max(Ta.open_us_cnt)        as open_us_cnt,
             max(Ta.assets_in_cnt)      as assets_in_cnt,
             max(Ta.assets_in_standard) as assets_in_standard,
             max(Ta.trade_cnt)          as trade_cnt,
             ds
      from (select inviter_be_invited,
                   -- 邀请人是否被邀请
                   inviter_id,
                   -- 邀请人ID
                   invited_id,
                   invited_date,
                   -- 受邀人最早节点日期
                   be_invited_way,
                   -- 邀请方式,1: 注册邀请链接, 2: 注册邀请码, 3: 开户填码, 4: 入资填码
                   ds,
                   sum(if(invited_node = 1, invited_is_reg, 0))
                       over (partition by be_invited_way, invited_id, ds)                                  as reg_cnt,            -- 注册
                   sum(if(invited_node = 2 -- 判断当前节点为开户
                           , invited_is_first_open, 0)) over (partition by be_invited_way, invited_id, ds) as open_cnt,
                   sum(if(invited_node = 2 -- 判断当前节点为开户
                           , invited_is_open_sa, 0))
                       over (partition by be_invited_way, invited_id, ds)                                  as open_sa_cnt,
                   sum(if(invited_node = 2 -- 判断当前节点为开户
                           , invited_is_open_us, 0))
                       over (partition by be_invited_way, invited_id, ds)                                  as open_us_cnt,        -- 开户
                   sum(if(invited_node = 3 -- 判断当前节点为入金
                           , invited_is_assets_in, 0))
                       over (partition by be_invited_way, invited_id, ds)                                  as assets_in_cnt,      -- 入金
                   sum(if(invited_node = 3 -- 判断当前节点为入金
                              and invited_assets_in_num > 10000
                           , invited_is_assets_in, 0))
                       over (partition by be_invited_way, invited_id, ds)                                  as assets_in_standard, -- 入金达标
                   sum(if((invited_node = 1 and invited_node_set_all['2'] = '3' and invited_node_set_all['3'] = '3') or
                              -- 判断首节点为注册，并且后续节点没有更换邀请方式
                          (invited_node = 2 and invited_node_set_all['2'] != '3' and invited_node_set_all['3'] = '3') or
                              -- 判断当前关系为开户，并且后续节点没有变更邀请方式
                          (invited_node = 3 and invited_node_set_all['3'] != '3')
                           -- 判断当前关系为入金，并且是新邀请方式
                           , invited_is_trade, 0))
                       over (partition by be_invited_way, invited_id, ds)                                  as trade_cnt           -- 交易
            from sahm_ads.ads_sa_data_user_invite_relation_data_di
            where ds >= '${start_date}'
              and ds <= '${end_date}') Ta
      group by Ta.inviter_be_invited,
               Ta.inviter_id,
               Ta.invited_id,
               Ta.be_invited_way,
               Ta.invited_date,
               Ta.ds) Tb
group by Tb.inviter_be_invited,
         Tb.inviter_id,
         Tb.be_invited_way,
         Tb.invited_date,
         Tb.ds;
