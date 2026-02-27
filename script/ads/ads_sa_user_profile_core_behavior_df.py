#!/usr/bin/python
# -*- coding: utf-8 -*-
#**************************************************************************************************
# Program Name          : ads_sa_user_profile_core_behavior_df.py
# Program Version       : V1.00
# Function Description  : ads_user_profile
# Business Description  : sahm 用户标签-核心行为
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : Byron.wu
# Create Date           : 2024-05-23
# Data Source           :
# LOG                   :
# **************************************************************************************************

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import sys
import datetime

def main():
    ####===================================================================Environment========================================================================================####
    spark = SparkSession.builder.appName("ads_sa_user_profile_core_behavior_df").enableHiveSupport().getOrCreate()
    ####===================================================================Parameter==========================================================================================####
    dim = 'sahm_dim'
    dws = 'sahm_dws'
    dwd = 'sahm_dwd'
    ads = 'sahm_ads'
    start_date = sys.argv[1]
    init_type = str(sys.argv[2]) if len(sys.argv) > 2  else ''
    t_target = 'ads_sa_user_profile_core_behavior_df'
    #用户首次行为表
    dws_sas_pub_user_first_data_df = 'dws_sas_pub_user_first_data_df'

    #出入金记录
    dws_sas_trd_client_asset_jour_inf_di = 'dws_sas_trd_client_asset_jour_inf_di'

    dws_sas_trd_client_success_entrust_di='dws_sas_trd_client_success_entrust_di'

    dwd_sas_agt_account_apply_data_df = 'dwd_sas_agt_account_apply_data_df'

    dim_sa_pub_settle_exchange_rate_df = 'dim_sa_pub_settle_exchange_rate_df'

    dws_sas_ast_client_asset_inf_di = 'dws_sas_ast_client_asset_inf_di'

    dws_sas_trd_client_trade_success_detail_di = 'dws_sas_trd_client_trade_success_detail_di'

    dwd_sas_agt_member_arrival_refund_df='dwd_sas_agt_member_arrival_refund_df'

    dwd_sas_agt_account_apply_df = 'dwd_sas_agt_account_apply_df'

    dwd_sas_acc_account_apply_reject_di = 'dwd_sas_acc_account_apply_reject_di'

    dwd_sas_agt_broker_bank_arrival_record_df = 'dwd_sas_agt_broker_bank_arrival_record_df'

    asset_jour_max_ds=spark.sql(f"select max(ds) as ds from {dws}.{dws_sas_trd_client_asset_jour_inf_di} ").select("ds").rdd.max()[0]
    print(f"dws_sas_trd_client_asset_jour_inf_di用户入金表最新分区:{asset_jour_max_ds}")
    is_init_rdd = spark.sql(f"""
        select ds from {ads}.{t_target} where ds=date_sub('{start_date}',1) limit 1
    """).select("ds").rdd
    exchange_rate_sar = f"""
    SELECT  balance_log_date
            ,origin_currency
            ,min(rate) as rate
    from  {dim}.{dim_sa_pub_settle_exchange_rate_df}
    WHERE dest_money_type = 32
    AND exchange_rate_type = 2  -- 使用账面汇率,2-账面汇率,4-结算汇率
    AND calculate_method = 0
    group by balance_log_date,origin_currency
    """
    is_vip_init = f"""
    select
        tm.member_id
        ,nb.net_balance                                                         AS net_balance
        ,IF(coalesce(nb.net_balance,0)>=500000,1,0)                              AS is_vip_client    -- 昨日是否VIP客户
        ,IF(coalesce(nb.was_net_balance,0)>=500000,1,0)                          AS was_vip_client   -- 历史是否VIP客户
    FROM {dws}.{dws_sas_pub_user_first_data_df} tm
    left join 
    (
    SELECT
        member_id
        ,max(case when t.ds='{start_date}' then net_balance end) as net_balance
        ,max(case when t.ds<'{start_date}' then net_balance end) as was_net_balance
    FROM (
        SELECT
            t.ds
            ,t.member_id
            ,sum(coalesce(srd.rate,1)*t.current_net_balance) as net_balance
        FROM {dws}.{dws_sas_ast_client_asset_inf_di} t
        left join exchange_rate_sar  srd 
        on t.init_date=srd.balance_log_date and t.money_type=srd.origin_currency
        group by t.ds,t.member_id
     ) t GROUP BY  member_id
    ) nb on tm.member_id=nb.member_id
    """
    is_vip_di = f"""
    select
        tm.member_id
        ,nb.net_balance                                                         AS net_balance
        ,IF(coalesce(nb.net_balance,0)>=500000,1,0)                              AS is_vip_client    -- 昨日是否VIP客户
        ,coalesce(wv.was_vip_client,0)                                          AS was_vip_client   -- 历史是否VIP客户
    FROM {dws}.{dws_sas_pub_user_first_data_df} tm
    left join 
    (
        SELECT
            t.member_id
            ,sum(coalesce(srd.rate,1)*t.current_net_balance) as net_balance
        FROM {dws}.{dws_sas_ast_client_asset_inf_di} t
        left join exchange_rate_sar  srd 
        on t.init_date=srd.balance_log_date and t.money_type=srd.origin_currency
        where t.ds='{start_date}'
        group by t.member_id
    ) nb on tm.member_id=nb.member_id
    left join 
    (
        select
            member_id
            ,max(greatest(was_vip_client,is_vip_client)) as was_vip_client
        from {ads}.{t_target} 
        where ds=date_sub('{start_date}',1)
        group by member_id
    ) wv on tm.member_id=wv.member_id
    """
    profile_add = f"""
    select
        tm.member_id
        ,coalesce(add.is_acct_submit_audit_us,0)                                as is_acct_submit_audit_us        -- 是否提交过开户审核-美股
        ,coalesce(add.is_acct_submit_audit_sa,0)                                as is_acct_submit_audit_sa        -- 是否提交过开户审核-沙股
        ,date_format(aft.last_acct_audit_fail_time_sa,'yyyy-MM-dd HH:mm:ss')    as last_acct_audit_fail_time_sa  -- 最后一次提交开户审核失败时间-沙股
        ,date_format(aft.last_acct_audit_fail_time_us,'yyyy-MM-dd HH:mm:ss')    as last_acct_audit_fail_time_us  -- 最后一次提交开户审核失败时间-美股
        ,coalesce(ob.out_balance,0)/cast((coalesce(ob.out_balance,0)+coalesce(is_vip_tb.net_balance,0)) as double) as yday_withdrawl_assets_ratio -- 昨日出资金额占比
        ,coalesce(is_vip_tb.is_vip_client,0)                                    as is_vip_client
        ,coalesce(is_vip_tb.was_vip_client,0)                                   as was_vip_client
        ,coalesce(tsd.entrust_cnt,0)                                            as entrust_cnt
        ,ardt.last_refund_success_time                                          as last_refund_success_time
        ,red.match_remark                                                       as last_deposit_fail_reason
    FROM {dws}.{dws_sas_pub_user_first_data_df} tm
    left join
    (
        select
            member_id
            ,max(case when market_type&2=2 then 1 else 0 end) as is_acct_submit_audit_us
            ,max(case when market_type&8=8 then 1 else 0 end) as is_acct_submit_audit_sa
        from {dwd}.{dwd_sas_agt_account_apply_data_df}
        where status=1
        group by member_id
    ) add on tm.member_id=add.member_id
    left join
    (
        select
            member_id
            ,max(case when adf.market_type&8=8 then ard.created_time end) as last_acct_audit_fail_time_sa
            ,max(case when adf.market_type&2=2 then ard.created_time end) as last_acct_audit_fail_time_us
        from 
        (
            select
                id
                ,member_id
            from {dwd}.{dwd_sas_agt_account_apply_df} 
            where status=5 and open_type in (0,1,2) and source=0
        ) aad
        join 
        (
            select 
                apply_id
                ,created_time
            from {dwd}.{dwd_sas_acc_account_apply_reject_di}
        ) ard on  aad.id=ard.apply_id
        join 
        (
            select
            apply_id
            ,market_type
            from {dwd}.{dwd_sas_agt_account_apply_data_df}
            where status=1
        ) adf on aad.id=adf.apply_id
        group by aad.member_id
    ) aft on tm.member_id=aft.member_id
    left join
    (
        select 
        t.member_id
        ,sum(coalesce(srd.rate,1)*t.actual_balance) as out_balance
        from {dws}.{dws_sas_trd_client_asset_jour_inf_di} t 
        left join exchange_rate_sar  srd 
        on t.trade_date=srd.balance_log_date and t.money_type=srd.origin_currency
        where t.ds='{start_date}' and trade_date='{start_date}'
        and t.business_type in (2,4)
        group by t.member_id
    ) ob on tm.member_id=ob.member_id
    left join is_vip_tb on tm.member_id=is_vip_tb.member_id
    left join
    (
        SELECT
            member_id
            ,sum(entrust_cnt) as entrust_cnt
        FROM {dws}.{dws_sas_trd_client_trade_success_detail_di}
        where status in (1,5)
        and 
        (
            security_type<>8192
            or (
                security_type=8192 
                and FLAG_BIT & (2+4+8) = 0
            ) 
        )
        group by member_id
    ) tsd on tm.member_id=tsd.member_id
    left join
    (
        select
            id
            ,member_id
            ,match_remark
        from (
            select
                id
                ,member_id
                ,coalesce(match_remark,arrival_remark) as match_remark
                ,row_number() over(partition by member_id order by created_date desc) rn
            from {dwd}. {dwd_sas_agt_broker_bank_arrival_record_df}
            where funds_direction=2 
            and status=2      
            and charge_type = 1      
        ) t_record
        where rn=1
    ) red on tm.member_id=red.member_id
    left join
    (
        SELECT arrival_record_id 
            ,end_date as  last_refund_success_time
        FROM {dwd}.{dwd_sas_agt_member_arrival_refund_df} 
        where status=2
    ) ardt on red.id=ardt.arrival_record_id
    """
    insert_sql = f"""
    insert overwrite table {ads}.{t_target}
    SELECT
       t.member_id
       ,t.hs_no
       ,t.account_owner_id
       ,t.status as user_status
       ,1 as is_signuped
       ,case when t.open_date<='{start_date}' then 1 else 0 end as is_account_opened
       ,case when t.account_date_us<='{start_date}' then 1 else 0 end as is_us_account_opened
       ,case when t.account_date_sa<='{start_date}' then 1 else 0 end as is_sa_account_opened
       ,case when t.assets_in_time is not null then 1 else 0 end as is_first_deposit
       ,case when t1.first_stock_transfer_time is not null then 1 else 0 end as is_first_stock_transfer
       ,case when t1.first_us_stock_transfer_time is not null then 1 else 0 end as is_first_us_stock_transfer
       ,case when t1.first_sa_stock_transfer_time is not null then 1 else 0 end as is_first_sa_stock_transfer
       ,case when t2.first_trade_time is not null then 1 else 0 end as is_first_trade
       ,case when t2.first_sa_trade_time is not null then 1 else 0 end as is_first_sa_stock_trade
       ,case when t2.first_us_trade_time is not null then 1 else 0 end as is_first_us_stock_trade
       ,date_format(t.reg_time,'yyyy-MM-dd HH:mm:ss') as signup_time
       ,case 
            when t.open_date<='{start_date}' then date_format(t.open_time,'yyyy-MM-dd HH:mm:ss') 
            else null end as first_account_opening_time
       ,case 
            when to_date(t.account_time_sa)<='{start_date}' then date_format(t.account_time_sa,'yyyy-MM-dd HH:mm:ss') 
            else null end as sa_stock_account_opening_time
       ,case 
            when to_date(t.account_time_us)<='{start_date}' then date_format(t.account_time_us,'yyyy-MM-dd HH:mm:ss') 
            else null end as us_stock_account_opening_time
       ,date_format(t.assets_in_time,'yyyy-MM-dd HH:mm:ss') as first_deposit_time
       ,date_format(t1.first_stock_transfer_time,'yyyy-MM-dd HH:mm:ss') as first_stock_transfer_time
       ,t2.first_trade_time                     as first_trade_time
       ,round((unix_timestamp(date_format(if(t.open_date<='{start_date}',open_time,''),'yyyy-MM-dd HH:mm:ss'),'yyyy-MM-dd HH:mm:ss')-unix_timestamp(date_format(coalesce(reg_time,''),'yyyy-MM-dd HH:mm:ss'),'yyyy-MM-dd HH:mm:ss'))/3600,2)  as signup_to_first_account_opening_hours    -- 注册到首次开户的间隔小时数
       ,round((unix_timestamp(date_format(coalesce(t.assets_in_time,''),'yyyy-MM-dd HH:mm:ss'),'yyyy-MM-dd HH:mm:ss')-unix_timestamp(date_format(if(open_date<='{start_date}',open_time,''),'yyyy-MM-dd HH:mm:ss'),'yyyy-MM-dd HH:mm:ss'))/3600,2) as first_account_opening_to_first_deposit_hours    -- 首次开户到首次入金的间隔小时数
       ,round((unix_timestamp(date_format(coalesce(t2.first_trade_time,''),'yyyy-MM-dd HH:mm:ss'),'yyyy-MM-dd HH:mm:ss')-unix_timestamp(date_format(coalesce(assets_in_time,''),'yyyy-MM-dd HH:mm:ss'),'yyyy-MM-dd HH:mm:ss'))/3600,2) as first_deposit_to_first_trade_hours   -- 首次入金到首次交易的间隔小时数
       ,date_format(t3.last_deposit_time,'yyyy-MM-dd HH:mm:ss')             as last_deposit_time              -- 最后一次入资时间
       ,date_format(t3.last_deposit_fund_time,'yyyy-MM-dd HH:mm:ss')        as last_deposit_fund_time         -- 最后一次入金时间
       ,date_format(t3.last_stock_transfer_in_time,'yyyy-MM-dd HH:mm:ss')   as last_stock_transfer_in_time    -- 最后一次转入股票时间
       ,date_format(t3.last_withdrawal_time,'yyyy-MM-dd HH:mm:ss')          as last_withdrawal_time           -- 最后一次出资时间
       ,date_format(t3.last_withdrawal_fund_time,'yyyy-MM-dd HH:mm:ss')     as last_withdrawal_fund_time      -- 最后一次出金时间
       ,date_format(t3.last_stock_transfer_out_time,'yyyy-MM-dd HH:mm:ss')  as last_stock_transfer_out_time   -- 最后一次转出股票时间
       ,date_format(t2.last_trade_time,'yyyy-MM-dd HH:mm:ss')               as last_trade_time                -- 最后一次交易时间
       ,date_format(t2.last_trade_time_us,'yyyy-MM-dd HH:mm:ss')            as last_trade_time_us             -- 最后一次美股交易时间
       ,date_format(t2.last_trade_time_us_option,'yyyy-MM-dd HH:mm:ss')     as last_trade_time_us_option      -- 最后一次美股期权交易时间
       ,date_format(t2.last_trade_time_sa,'yyyy-MM-dd HH:mm:ss')            as last_trade_time_sa             -- 最后一次沙股交易时间
       ,coalesce(t2.is_trade_sa_and_us,0)                                   as is_trade_sa_and_us           -- 是否双市场交易
       ,coalesce(pa.is_acct_submit_audit_us,0)                              as is_acct_submit_audit_us        -- 是否提交过开户审核-美股
       ,coalesce(pa.is_acct_submit_audit_sa,0)                              as is_acct_submit_audit_sa        -- 是否提交过开户审核-沙股
       ,date_format(pa.last_acct_audit_fail_time_sa,'yyyy-MM-dd HH:mm:ss')  as last_acct_audit_fail_time_sa   -- 最后一次提交开户审核失败时间-沙股
       ,date_format(pa.last_acct_audit_fail_time_us,'yyyy-MM-dd HH:mm:ss')  as last_acct_audit_fail_time_us   -- 最后一次提交开户审核失败时间-美股
       ,coalesce(pa.yday_withdrawl_assets_ratio,0)                         as yday_withdrawl_assets_ratio    -- 昨天出资金额占比
       ,coalesce(pa.is_vip_client ,0)                                       as is_vip_client                  -- 昨日是否大户
       ,coalesce(pa.was_vip_client,0)                                       as was_vip_client                 -- 历史是否大户
       ,case 
            when coalesce(pa.entrust_cnt,0)<2 then -1
            else ROUND((unix_timestamp(coalesce(t2.last_trade_time,''))-unix_timestamp(coalesce(t2.first_trade_time,'')))/(coalesce(pa.entrust_cnt,0)*86400.0),2) end as avg_trading_days_interval     -- 平均交易间隔天数
       ,date_format(pa.last_refund_success_time,'yyyy-MM-dd HH:mm:ss')      as last_refund_success_time       -- 最后一次退款成功时间
       ,pa.last_deposit_fail_reason                                         as last_deposit_fail_reason       -- 最后一次入金失败原因
       ,'system'   as created_by
       ,'system'   as updated_by
       ,now()      as created_time
       ,now()      as updated_time
       ,'{start_date}'                                                 as ds
    FROM {dws}.{dws_sas_pub_user_first_data_df} t
    LEFT JOIN
    (
        select
            account_owner_id
            ,min(occur_time) as first_stock_transfer_time
            ,min(case when money_type='USD' then occur_time end) as first_us_stock_transfer_time
            ,min(case when money_type='SAR' then occur_time end) as first_sa_stock_transfer_time
        from {dws}.{dws_sas_trd_client_asset_jour_inf_di}
        where ds='{asset_jour_max_ds}'
        and business_type=3
        group by account_owner_id
    ) t1 
    ON t.account_owner_id=t1.account_owner_id
    left join 
    (
        select account_owner_id
         , max(if(business_type in (1, 3), occur_time, null)) as last_deposit_time            -- 最后一次入资时间
         , max(if(business_type = 1, occur_time, null))       as last_deposit_fund_time       -- 最后一次入金时间
         , max(if(business_type = 3, occur_time, null))       as last_stock_transfer_in_time  -- 最后一次转入股票时间
         , max(if(business_type in (2, 4), occur_time, null)) as last_withdrawal_time         -- 最后一次出资时间
         , max(if(business_type = 2, occur_time, null))       as last_withdrawal_fund_time    -- 最后一次出金时间
         , max(if(business_type = 4, occur_time, null))       as last_stock_transfer_out_time -- 最后一次转出股票时间
    FROM sahm_dws.dws_sas_trd_client_asset_jour_inf_di
    WHERE business_type in (1, 2, 3, 4)
      and ds='{asset_jour_max_ds}'
    group by account_owner_id
    ) t3
    on t.account_owner_id=t3.account_owner_id
    LEFT JOIN 
    (
        select account_owner_id
            ,date_format(min(transact_time),'yyyy-MM-dd HH:mm:ss')                   AS first_trade_time
            ,min(case when market=8 then transact_time end)                          AS first_sa_trade_time
            ,min(case when market=2 then transact_time end)                          AS first_us_trade_time
            ,date_format(max(transact_time),'yyyy-MM-dd HH:mm:ss')                   AS last_trade_time           -- 最后一次交易时间
            , max(case when market = 2 then transact_time end)                       AS last_trade_time_us        -- 最后一次美股交易时间
            , max(case when market = 2 and stock_type = 8192 then transact_time end) AS last_trade_time_us_option -- 最后一次美股期权交易时间
            , max(case when market = 8 then transact_time end)                       AS last_trade_time_sa        -- 最后一次沙股交易时间
            , if(max(if(market = 8, 1, 0)) + max(if(market = 2, 1, 0)) = 2, 1, 0)    as is_trade_sa_and_us        -- 是否双市场交易
        from {dws}.{dws_sas_trd_client_success_entrust_di}
        WHERE status in (1,5)
        and 
        (
            stock_type<>8192
            or (
                stock_type=8192 
                and FLAG_BIT & (2+4+8) = 0
            ) 
        )
        group by account_owner_id     
    ) t2
    ON t.account_owner_id=t2.account_owner_id
    left join profile_add pa on t.member_id=pa.member_id
    where t.reg_date<='{start_date}'
    """
    ####=========================================================================Code======================================================================================================####
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql(exchange_rate_sar).createOrReplaceTempView("exchange_rate_sar")
    if  is_init_rdd.isEmpty() or init_type == 'init':
        # 无法获取上一个分区数据或手动走初始化
        print("执行初始化标签")
        spark.sql(is_vip_init).createOrReplaceTempView("is_vip_tb")
    else:
        # 做日增更新
        print("执行日增标签获取")
        spark.sql(is_vip_di).createOrReplaceTempView("is_vip_tb")
    spark.sql(profile_add).createOrReplaceTempView("profile_add")
    #插入数据
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()
