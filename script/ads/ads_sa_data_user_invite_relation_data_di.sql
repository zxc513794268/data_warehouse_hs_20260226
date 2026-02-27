-- # 程序名称 : ads_sa_data_user_invite_relation_data_di.py
-- # 程序版本 : V1.00
-- # 功能描述 : ads层开发脚本StorageLevel
-- # 业务描述 : 邀请获客中间表
-- # 参数描述 : start_date : 业务开始日期    end_date : 业务结束日期
-- # 执行频率 ：每日
-- # @Author : harry.he
-- # @Time   : 2023.06.15
-- # 数据来源 : 邀请关系表：sahm_dwd.dwd_sa_mkt_member_invitation_df
-- # 数据来源 : 用户首次操作记录表：sahm_dws.dws_sas_pub_user_first_data_df
-- # **************************************************************************************************
SET hive.exec.dynamic.partition.mode = nonstrict;
SET hive.exec.dynamic.partition = true;
SET hive.exec.max.dynamic.partitions=10000;
SET spark.sql.mapKeyDedupPolicy = LAST_WIN;

insert overwrite table sahm_ads.ads_sa_data_user_invite_relation_data_di partition (ds)
select if(Tb.member_id is null, 0, 1)                                                       as inviter_be_invited,   -- 邀请人是否被邀请
       Tb.activity_channel                                                                  as inviter_from_channel, -- 邀请人被邀请的渠道号
       Ta.inviter_member_id                                                                 as inviter_id,           -- 邀请人ID
       Ta.inviter_code                                                                      as inviter_code,         -- 邀请人的码
       Ta.source_type                                                                       as source_type,          -- 来源类型[1:链接邀请码,2:手填邀请码,3:顺延邀请关系]
       Ta.invited_node                                                                      as invited_node,         -- 受邀节点[1:注册,2:开户,3:转入资产]
       Ta.activity_id                                                                       as activity_id,          -- 活动ID
       Ta.activity_channel                                                                  as activity_channel,     -- 活动渠道号
       Ta.member_id                                                                         as invited_id,           -- 受邀人ID
       case
           when Ta.first_invited_node <= 2 then Td.reg_date
           when Ta.first_invited_node = 3 then Td.open_date
           when Ta.first_invited_node = 4 then Td.assets_in_date
           end                                                                              as invited_date,         -- 受邀人最早节点日期
       Ta.invited_node_set                                                                  as invited_node_set,     -- 受邀人被邀请人邀请的节点
       Ta.relation_map                                                              as invited_node_set_all, -- 受邀人所有被邀请的节点
       case
           when
                   (Ta.invited_node = 1 and Ta.source_type = 1) or
                   (Ta.invited_node = 2 and Ta.source_type = 3 and Ta.relation_map['1']  = '1') or
                   (Ta.invited_node = 3 and Ta.source_type = 3 and Ta.relation_map['2'] = '3' and Ta.relation_map['1'] = '1')
               then 1
           -- 注册邀请链接
           when
                   (Ta.invited_node = 1 and Ta.source_type = 2) or
                   (Ta.invited_node = 2 and Ta.source_type = 3 and Ta.relation_map['1']  = '2') or
                   (Ta.invited_node = 3 and Ta.source_type = 3 and Ta.relation_map['2'] = '3' and Ta.relation_map['1'] = '2')
               then 2
           -- 注册邀请码
           when
                   (Ta.invited_node = 2 and Ta.source_type = 2) or
                   (Ta.invited_node = 3 and Ta.source_type = 3 and Ta.relation_map['2'] = '2')
               then 3
           -- 开户填码
           when Ta.invited_node = 3 and Ta.source_type = 2
               then 4
           -- 入资填码
           end                                                                              as be_invited_way,
       if(Td.open_date is null, 0, if(datediff(Td.open_date, Te.ds) = 0, 1, 0))             as invited_is_first_open,
       -- 受邀人是否当日首开户
       if(Td.reg_date is null, 0, if(datediff(Td.reg_date, Te.ds) = 0, 1, 0))               as invited_is_reg,
       -- 受邀人是否当日注册
       if(Td.account_date_sa is null, 0, if(datediff(Td.account_date_sa, Te.ds) = 0, 1, 0)) as invited_is_open_sa,
       -- 受邀人是否当日开沙户
       if(Td.account_date_us is null, 0, if(datediff(Td.account_date_us, Te.ds) = 0, 1, 0)) as invited_is_open_us,
       -- 受邀人是否当日开美户
       if(Td.assets_in_date is null, 0, if(datediff(Td.assets_in_date, Te.ds) = 0, 1, 0))   as invited_is_assets_in,
       -- 受邀人是否当日首转入资
       Td.assets_in_balance                                                             as invited_assets_in_num,
       -- 受邀人首转入资产数
       if(Td.trade_date is null, 0, if(datediff(Td.trade_date, Te.ds) = 0, 1, 0))           as invited_is_trade,
       -- 受邀人是否当日为首交易
       Te.ds                                                                                as ds
from (select member_id,
             -- 用户ID
             inviter_member_id,
             -- 邀请人用户ID
             inviter_code,
             -- 邀请人的码
             source_type,
             -- 来源类型[1:链接邀请码,2:手填邀请码,3:顺延邀请关系]
             invited_node,
             -- 受邀节点[1:注册,2:开户,3:转入资产]
             str_to_map(concat_ws(',', collect_set(concat_ws(':',cast(invited_node as string),cast(source_type as string))) over (partition by member_id))) as relation_map,
             -- 受邀人所有邀请方式
             min(invited_node) over (partition by member_id)                            as first_invited_node,
             -- 受邀人最早被邀请的节点
              collect_set(invited_node) over (partition by member_id, inviter_member_id) as invited_node_set,
             -- 受邀人所有被邀请的节点
              activity_id,
             -- 活动ID
             activity_channel
             -- 活动渠道号
      from sahm_dwd.dwd_sa_mkt_member_invitation_df
      where deleted = 0) Ta
         left join
     (select member_id,
             -- 用户id
             activity_channel
             -- 邀请码对应的渠道号
      from sahm_dwd.dwd_sa_mkt_member_invitation_df
      where deleted = 0
      group by member_id,
               activity_channel) Tb on
                 Ta.inviter_member_id = Tb.member_id
             and Ta.activity_channel = Tb.activity_channel
         left join sahm_dws.dws_sas_pub_user_first_data_df Td on
        Ta.member_id = Td.member_id
         join (select date_add("${start_date}",  i) as ds
               from  (select 1)dual
                   lateral view
                             posexplode(split(repeat(',',datediff("${end_date}", "${start_date}")),',')) pe as i, x ) Te
;