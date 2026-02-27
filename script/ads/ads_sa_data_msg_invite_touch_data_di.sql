-- # 程序名称 : ads_sa_data_msg_invite_touch_data_di.py
-- # 程序版本 : V1.00
-- # 功能描述 : ads层开发脚本StorageLevel
-- # 业务描述 : 消息触达统计表
-- # 参数描述 : start_date: 业务开始日期, end_date: 业务结束日期, interval_day: 业务统计间隔，默认为 3
-- # 执行频率 ：每日
-- # @Author : harry.he
-- # @Time   : 2023.06.15
-- # 数据来源 : 推送任务表： sahm_dwd.dwd_sa_chn_send_msg_task_di、sahm_dwd.dwd_sa_chn_msg_event_log_di
-- # 数据来源 : 消息推送日志表：sahm_dwd.dwd_sa_chn_sms_message_di、sahm_dwd.dwd_sa_chn_push_message_di
--             sahm_dwd.dwd_sa_chn_internal_message_di、sahm_dwd.dwd_sa_chn_email_message_di
-- # 数据来源 : 用户登陆日志表：sahm_dws.dws_sas_trd_member_login_log_di
-- # **************************************************************************************************

SET hive.exec.dynamic.partition.mode = nonstrict;
SET hive.exec.dynamic.partition = true;
SET hive.exec.max.dynamic.partitions=10000;

SET hivevar:interval_day = ${args};



with msg_task as
         (select id,
                 comm_type
          from sahm_dwd.dwd_sa_chn_send_msg_task_di
          where send_option = 2
            and ds >= "${start_date}"
            and ds <= "${end_date}"),
/*
*   抽取当天营销类业务系统推送任务
*/
     msg_event as
         (select id,
                 comm_type
          from sahm_dwd.dwd_sa_chn_msg_event_log_di
          where biz_type >= 70
            and biz_type <= 79
            and ds >= "${start_date}"
            and ds <= "${end_date}"),
-- 短信推送日志数据
     sms_message as
         (select *
          from sahm_dwd.dwd_sa_chn_sms_message_di
          where ds >= "${start_date}"
            and ds <= "${end_date}"
          and status = 1),
-- Push推送日志数据
     push_message as
         (select *
          from sahm_dwd.dwd_sa_chn_push_message_di
          where ds >= "${start_date}"
            and ds <= "${end_date}"
          and status = 1),
-- 站内信推送日志数据
     internal_message as
         (select *
          from sahm_dwd.dwd_sa_chn_internal_message_di
          where ds >= "${start_date}"
            and ds <= "${end_date}"
          and status = 1),
-- 邮箱推送日志数据
     email_message as
         (select *
          from sahm_dwd.dwd_sa_chn_email_message_di
          where ds >= "${start_date}"
            and ds <= "${end_date}"
          and status = 1)
insert
overwrite table sahm_ads.ads_sa_data_msg_invite_touch_data_di partition (ds)
select
       msg_type,
       max(reach_total_cnt)        as reach_total_cnt,
       max(reach_app_open_cnt)     as reach_app_open_cnt,
       max(reach_open_account_cnt) as reach_open_account_cnt,
       max(reach_charge_cnt)       as reach_charge_cnt,
       max(reach_trade_cnt)        as reach_trade_cnt,
       ds                          as report_date,
       ds
from (select substr(send_time, 0, 10)                                    as ds,
             -- 日期
             msg_type,
             -- 触达渠道，1：短信， 2：Push，3：站内信，4：邮箱
             count(member_id)
                   over (partition by msg_type,substr(send_time, 0, 10)) as reach_total_cnt,        -- 触达人数
             sum(if(created_time > send_time, 1, 0))
                 over (partition by msg_type, substr(send_time, 0, 10))  as reach_app_open_cnt,     -- 触达App打开人数
             sum(if(open_time > send_time, 1, 0))
                 over (partition by msg_type, substr(send_time, 0, 10))  as reach_open_account_cnt, -- 触达后开户人数
             sum(if(charge_time > send_time, 1, 0))
                 over (partition by msg_type, substr(send_time, 0, 10))  as reach_charge_cnt,       -- 触达后入金数
             sum(if(trade_time > send_time, 1, 0))
                 over (partition by msg_type, substr(send_time, 0, 10))  as reach_trade_cnt         -- 触达后交易数
      from (select min(Th.send_time)    as send_time,
                   -- 消息发送时间
                   Th.msg_type          as msg_type,
                   -- 触达渠道，1：短信， 2：Push，3：站内信，4：邮箱
                   Th.member_id         as member_id,
                   -- 触达人员ID
                   max(Tj.created_time) as created_time,
                   -- 触达后三天内打开APP最大时间
                   max(Tj.open_time)    as open_time,
                   -- 开户时间
                   max(Tj.charge_time)  as charge_time,
                   -- 入金时间
                   max(Tj.trade_time)   as trade_time
                   -- 交易时间
            from (select msg_type,
                         member_id,
                         min(send_time) as send_time
                  from (
                           /*=============== 获取短信的发送相关信息 ===============*/
                           select 1                        as msg_type,
                                  sms_message.member_id    as member_id,
                                  sms_message.created_date as send_time
                           from (select *
                                 from msg_task
                                 where comm_type = 1) Ta
                                    join
                                sms_message on
                                    Ta.id = sms_message.msg_task_id
                           union
                           select 1                        as msg_type,
                                  sms_message.member_id    as member_id,
                                  sms_message.created_date as send_time
                           from (select *
                                 from msg_event
                                 where comm_type = 1) Tb
                                    join
                                sms_message on
                                    Tb.id = sms_message.event_log_id
                           union
                           /*=============== 获取push消息的发送相关信息 ===============*/
                           select 2                         as msg_type,
                                  push_message.member_id    as member_id,
                                  push_message.created_date as send_time
                           from (select *
                                 from msg_task
                                 where comm_type = 2
                                    or comm_type = 3) Ta
                                    join
                                push_message on
                                    Ta.id = push_message.msg_task_id
                           union
                           select 2                         as msg_type,
                                  push_message.member_id    as member_id,
                                  push_message.created_date as send_time
                           from (select *
                                 from msg_event
                                 where comm_type = 2
                                    or comm_type = 3) Tb
                                    join
                                push_message on
                                    Tb.id = push_message.event_log_id
                           union
                           /*=============== 获取站内信的发送相关信息 ===============*/
                           select 3                             as msg_type,
                                  internal_message.member_id    as member_id,
                                  internal_message.created_date as send_time
                           from (select *
                                 from msg_task
                                 where comm_type = 4) Tc
                                    join
                                internal_message on
                                    Tc.id = internal_message.msg_task_id
                           union
                           select 3                             as msg_type,
                                  internal_message.member_id    as member_id,
                                  internal_message.created_date as send_time
                           from (select *
                                 from msg_event
                                 where comm_type = 4) Td
                                    join
                                internal_message on
                                    Td.id = internal_message.event_log_id
                           union
                           /*=============== 获取邮件的发送相关信息 ===============*/
                           select 4                          as msg_type,
                                  email_message.member_id    as member_id,
                                  email_message.created_date as send_time
                           from (select *
                                 from msg_task
                                 where comm_type = 5) Te
                                    join
                                email_message on
                                    Te.id = email_message.msg_task_id
                           union
                           select 4                          as msg_type,
                                  email_message.member_id    as member_id,
                                  email_message.created_date as send_time
                           from (select *
                                 from msg_event
                                 where comm_type = 5) Tf
                                    join
                                email_message on
                                    Tf.id = email_message.event_log_id) Tg
                  group by Tg.msg_type,
                           Tg.member_id,
                           substr(Tg.send_time, 0, 10)) Th
                     left join
                 (
                     -- 用户登陆数据，每天每人一条数据
                     select coalesce(Tm.member_id, Ti.member_id)                                    as member_id,
                            if(Ti.created_time is null, '1970-01-01 00:00:00', Ti.created_time)     as created_time,
                            if(Tm.open_time is null, '1970-01-01 00:00:00', Tm.open_time)           as open_time,
                            if(Tm.assets_in_time is null, '1970-01-01 00:00:00', Tm.assets_in_time) as charge_time,
                            if(Tm.business_time is null, '1970-01-01 00:00:00', Tm.business_time)   as trade_time
                     from (select *
                           from sahm_dws.dws_sas_pub_user_first_data_df
                           where (open_date >= "${start_date}" and open_date <= date_add("${end_date}", ${interval_day}))
                              or (assets_in_date >= "${start_date}" and assets_in_date <= date_add("${end_date}", ${interval_day}))
                              or (trade_date >= "${start_date}" and trade_date <= date_add("${end_date}", ${interval_day}))) Tm
                              full join
                          (select member_id,
                                  ds,
                                  max(created_date) as created_time
                           from sahm_dws.dws_sas_trd_member_login_log_di
                           where ds >= "${start_date}"
                             and ds <= date_add("${end_date}", ${interval_day})
                             and oper_type in (0, 1, 38)
                           group by member_id, ds) Ti on Tm.member_id = Ti.member_id) Tj on
                             Th.member_id = Tj.member_id
                         and (
                                     (Tj.created_time > Th.send_time
                                         and datediff(substr(Tj.created_time, 0, 10), substr(Th.send_time, 0, 10)) <=
                                             ${interval_day})
                                     or
                                     (Tj.open_time > Th.send_time
                                         and datediff(substr(Tj.open_time, 0, 10), substr(Th.send_time, 0, 10)) <=
                                             ${interval_day})
                                     or
                                     (Tj.charge_time > Th.send_time
                                         and datediff(substr(Tj.charge_time, 0, 10), substr(Th.send_time, 0, 10)) <=
                                             ${interval_day})
                                     or
                                     (Tj.trade_time > Th.send_time
                                         and datediff(substr(Tj.trade_time, 0, 10), substr(Th.send_time, 0, 10)) <=
                                             ${interval_day})
                                 )
                         and Th.msg_type is not null
            group by Th.msg_type,
                     substr(Th.send_time, 0, 10),
                     Th.member_id) Tk) TL
group by Tl.msg_type,
         TL.ds
;
