#!/usr/bin/python
# -*- coding: utf-8 -*-
#**************************************************************************************************
# Program Name          : ads_sa_crm_cps_user_data_di.py
# Program Version       : V1.00
# Function Description  : ads_report_script
# Business Description  : sahm CPS项目
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : Byron.wu
# Create Date           : 2023-04-22
# Data Source           : dws_sas_pty_user_info_df,dws_sas_pub_user_first_data_df,dws_sas_ast_client_asset_inf_di,dws_sas_trd_client_asset_jour_inf_di,dwd_sas_pty_customer_base_info_df
# LOG                   : 2023-12-14增加首次交易时间
# **************************************************************************************************

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import sys
import datetime


def main():
    ####===================================================================Environment========================================================================================####
    spark = SparkSession.builder.appName("ads_sa_crm_cps_user_data_di").enableHiveSupport().getOrCreate()
    ####===================================================================Parameter==========================================================================================####
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim'
    start_date = str(sys.argv[1])
    #start_date = '2023-01-05'
    t_target = 'ads_sa_crm_cps_user_data_di'

    #用户信息表
    t_dws_user = 'dws_sas_pty_user_info_df'
    #用户首次行为表
    t_dws_first = 'dws_sas_pub_user_first_data_df'
    #用户资产表
    t_dws_asset = 'dws_sas_ast_client_asset_inf_di'
    #手机号获取
    t_dwd_mobile = 'dwd_sas_pty_customer_base_info_df'
    #开户用户信息表
    dwd_sas_pty_account_owner_di = 'dwd_sas_pty_account_owner_di'
    #获取首次交易时间
    dws_sas_trd_client_success_entrust_di = 'dws_sas_trd_client_success_entrust_di'

    #出入金记录
    t_dws_deposit = 'dws_sas_trd_client_asset_jour_inf_di'
    #member表
    dwd_sas_pty_member_df = 'dwd_sas_pty_member_df'

    dim_sa_pub_settle_exchange_rate_df = 'dim_sa_pub_settle_exchange_rate_df'
    #汇率取固定值
    USDToSARRate = 3.75

    ####===================================================================SQL==========================================================================================####
    # 获取换汇SAR的账面汇率数据
    ads_sa_crm_cps_user_data_di_sar = f"""
    SELECT  balance_log_date
            ,origin_currency
            ,min(rate) as rate
    from  {dim}.{dim_sa_pub_settle_exchange_rate_df}
    WHERE dest_money_type = 32
    AND exchange_rate_type = 2  -- 使用账面汇率,2-账面汇率,4-结算汇率
    AND calculate_method = 0
    group by balance_log_date,origin_currency
    """
    # 获取换汇USD的账面汇率数据
    ads_sa_crm_cps_user_data_di_usd = f"""
    SELECT  balance_log_date
            ,origin_currency
            ,min(rate) as rate
    from  {dim}.{dim_sa_pub_settle_exchange_rate_df}
    WHERE dest_money_type = 4
    AND exchange_rate_type = 2  -- 使用账面汇率,2-账面汇率,4-结算汇率
    AND calculate_method = 0
    group by balance_log_date,origin_currency
    """
    #初始化表数据
    sql_01 = f"""
        SELECT  t1.member_id
                ,t1.hs_no
                ,t1.client_id
                ,t4.name
                ,default.sahm_decrypt_platform(t4.mobile)       as phone_number
                ,coalesce(t7.account_owner_status,t6.status,1)  as owner_status -- 用户状态
                ,coalesce(t7.account_close_date,t6.cancel_date) as owner_close_date
                ,t2.reg_date
                ,t2.reg_time
                ,t1.reg_attribution_channel
                ,t2.open_date
                ,t2.open_time
                ,t1.open_attribution_channel
                ,CASE WHEN t2.open_date is  null  or t2.open_date>'{start_date}' THEN 0  ELSE 1 END      AS open_status             -- 开户状态(t2.open_date>'{start_date}'便于重跑)
                ,t2.assets_in_date
                ,t2.assets_in_time
                ,t1.deposit_attribution_channel
                ,CASE WHEN t2.assets_in_date is  null  or t2.assets_in_date>'{start_date}' THEN 0  ELSE 1 END AS deposit_status     -- 入金状态(t2.assets_in_date>'{start_date}'便于重跑)
                ,t1.attribution_channel
                ,(nvl(t5.in_balance_total,0)-nvl(t5.out_balance_total,0)-nvl(t3.onload_balance,0))              AS net_balance_total      -- 净入资产(沙币)
                ,(nvl(t5.in_balance_total_usd,0)-nvl(t5.out_balance_total_usd,0)-nvl(t3.onload_balance_usd,0))  AS net_balance_total_usd      -- 净入资产(美元)
        FROM (select
                    member_id
                    ,max(status)                        as status
                    ,max(hs_no)                         as hs_no
                    ,max(client_id)                     as client_id
                    ,max(reg_attribution_channel)       as reg_attribution_channel
                    ,max(open_attribution_channel)      as open_attribution_channel
                    ,max(deposit_attribution_channel)   as deposit_attribution_channel
                    ,max(attribution_channel)           as attribution_channel
                from {dws}.{t_dws_user}
                group by member_id
            ) t1 -- 用户信息表
        LEFT JOIN (
            select
                member_id
                ,max(reg_date)          as reg_date
                ,max(reg_time)          as reg_time
                ,max(open_date)         as open_date
                ,max(open_time)         as open_time
                ,max(assets_in_date)    as assets_in_date
                ,max(assets_in_time)    as assets_in_time
            from {dws}.{t_dws_first}
            group by member_id
        ) t2 -- 用户首次行为表
        ON t1.member_id = t2.member_id
        LEFT JOIN
        (
        	SELECT  da.member_id
        	       ,SUM(nvl(da.onload_balance,0)*COALESCE(cpsar.rate,1)) AS onload_balance -- 在途资产(换汇为沙币)
        	       ,SUM(nvl(da.onload_balance,0)*COALESCE(cpusd.rate,1)) AS onload_balance_usd -- 在途资产(换汇为美元)
        	FROM {dws}.{t_dws_asset} da
        	left join ads_sa_crm_cps_user_data_di_sar cpsar on da.money_type = cpsar.origin_currency and da.ds= cpsar.balance_log_date
        	left join ads_sa_crm_cps_user_data_di_usd cpusd on da.money_type = cpusd.origin_currency and da.ds= cpusd.balance_log_date
        	WHERE da.ds = '{start_date}'
        	GROUP BY  da.member_id
        ) t3
        ON t1.member_id = t3.member_id
        LEFT JOIN
        (
            select
                member_id
                ,name
                ,mobile
                ,row_number() over(partition by member_id order by status desc) as rk
            from {dwd}.{t_dwd_mobile}
        ) t4
        on t1.member_id=t4.member_id and t4.rk=1
        LEFT JOIN
        (
            select
               dd.member_id
               ,SUM(case when dd.business_type in (1,3) then nvl(dd.actual_balance,0)*COALESCE(cpsar.rate,1) END) AS in_balance_total
               ,SUM(CASE WHEN dd.business_type in (2,4) THEN nvl(dd.actual_balance,0)*COALESCE(cpsar.rate,1) END) AS out_balance_total
               ,SUM(case when dd.business_type in (1,3) then nvl(dd.actual_balance,0)*COALESCE(cpusd.rate,1) END) AS in_balance_total_usd
               ,SUM(CASE WHEN dd.business_type in (2,4) THEN nvl(dd.actual_balance,0)*COALESCE(cpusd.rate,1) END) AS out_balance_total_usd
            from {dws}.{t_dws_deposit} dd
        	left join ads_sa_crm_cps_user_data_di_sar cpsar 
        	on dd.money_type = cpsar.origin_currency and dd.trade_date= cpsar.balance_log_date
        	left join ads_sa_crm_cps_user_data_di_usd cpusd 
        	on dd.money_type = cpusd.origin_currency and dd.trade_date= cpusd.balance_log_date
            where dd.ds='{start_date}'
            and dd.trade_date<='{start_date}'
            group by dd.member_id
        ) t5 ON t1.member_id = t5.member_id
        LEFT JOIN
        (
            SELECT id as member_id
                    ,status
                    ,to_date(updated_date) as cancel_date -- 用户注销日期
            FROM {dwd}.{dwd_sas_pty_member_df}
            WHERE status=0 -- 0-无销，1-有效
            and to_date(updated_date)<='{start_date}'
        ) t6 ON t1.member_id=t6.member_id
        LEFT JOIN
        (
            SELECT id as account_owner_id
                ,if(account_close_date>replace('{start_date}','-',''),1,0) as account_owner_status -- 0-注销
                ,FROM_UNIXTIME(UNIX_TIMESTAMP(cast (if(account_close_date>replace('{start_date}','-',''),null,account_close_date) as string), 'yyyyMMdd'), 'yyyy-MM-dd') as   account_close_date -- 用户销户日期
            FROM {dwd}.{dwd_sas_pty_account_owner_di}
            WHERE ds='{start_date}'
            and account_owner_status = 4  -- 1-正常，2-冻结，3-挂失，4-销户，5-休眠，6-待激活
        ) t7 ON t1.client_id = substr(t7.account_owner_id,2)
        WHERE t2.reg_date<='{start_date}'       -- 剔除注册日期在跑数日期之后的数据,for重跑
    """
    #记录归因节点较前一天存在更新的用户（包括注册归因、开户归因、入金归因&最新归因）
    sql_02 = f"""
        with tmp as(
            SELECT  member_id
                   ,hs_no
                   ,client_id
                   ,name
                   ,phone_number
                   ,owner_status
                   ,owner_close_date
                   ,reg_date
                   ,reg_time
                   ,reg_attribution_channel
                   ,if(open_status=1,open_date,null) as open_date
                   ,if(open_status=1,open_time,null) as open_time
                   ,if(open_status=1,open_attribution_channel,null) as open_attribution_channel
                   ,open_status
                   ,if(deposit_status=1,assets_in_date,null) as assets_in_date
                   ,if(deposit_status=1,assets_in_time,null) as assets_in_time
                   ,if(deposit_status=1,deposit_attribution_channel,null) as deposit_attribution_channel
                   ,deposit_status
                   ,case
                        when deposit_status = 1 then deposit_attribution_channel
                        when open_status = 1 then open_attribution_channel
                        else coalesce(reg_attribution_channel,attribution_channel) end as attribution_channel
                   ,net_balance_total
                   ,net_balance_total_usd
                FROM tmp_01
        )
            SELECT  t1.member_id
                   ,t1.hs_no
                   ,t1.client_id
                   ,t1.name
                   ,t1.phone_number
                   ,t1.owner_status
                   ,t1.owner_close_date
                   ,t1.reg_date
                   ,t1.reg_time
                   ,t1.reg_attribution_channel
                   ,t1.open_date
                   ,t1.open_time
                   ,t1.open_attribution_channel
                   ,t1.open_status
                   ,t1.assets_in_date
                   ,t1.assets_in_time
                   ,t1.deposit_attribution_channel
                   ,t1.deposit_status
                   ,t1.attribution_channel
                   ,t1.net_balance_total    -- 净入资产(sar,入金用户才有净资产,for重跑)
                   ,t1.net_balance_total_usd    -- 净入资产(usd)
                   ,CASE
                        WHEN t2.member_id is null THEN '{start_date}'
                        ELSE nvl(t2.update_date,'{start_date}') END AS update_date -- 各归因节点更新日期
            FROM tmp t1
            LEFT JOIN
            (
            	SELECT  init_date
            	       ,member_id
            	       ,hs_no
            	       ,client_id
            	       ,name
            	       ,phone_number
            	       ,reg_date
            	       ,reg_time
            	       ,reg_attribution_channel
            	       ,open_date
            	       ,open_time
            	       ,open_attribution_channel
            	       ,open_status
            	       ,assets_in_date
            	       ,assets_in_time
            	       ,deposit_attribution_channel
            	       ,deposit_status
            	       ,attribution_channel
            	       ,net_balance_total
            	       ,net_balance_total_usd
            	       ,update_date
            	FROM {ads}.{t_target}
            	WHERE ds = date_sub('{start_date}', 1)
            ) t2
            ON t1.member_id = t2.member_id
            AND nvl(t1.reg_attribution_channel, 'NULL') = nvl(t2.reg_attribution_channel, 'NULL')
            AND nvl(t1.open_attribution_channel, 'NULL') = nvl(t2.open_attribution_channel, 'NULL')
            AND nvl(t1.deposit_attribution_channel, 'NULL') = nvl(t2.deposit_attribution_channel, 'NULL')
            AND nvl(t1.attribution_channel, 'NULL') = nvl(t2.attribution_channel, 'NULL')
        """
    insert_sql = f"""insert overwrite table {ads}.{t_target} partition(ds)
                        select
                            '{start_date}' as init_date
                            ,t.member_id
                            ,t.hs_no
                            ,t.client_id
                            ,t.name
                            ,t.phone_number
                            ,t.owner_status
                            ,t.owner_close_date
                            ,t.reg_date
                            ,t.reg_time
                            ,t.reg_attribution_channel
                            ,t.open_date
                            ,t.open_time
                            ,t.open_attribution_channel
                            ,t.open_status
                            ,if(t.assets_in_date='',NULL,t.assets_in_date) as assets_in_date
                            ,if(t.assets_in_time='',NULL,t.assets_in_time) as assets_in_time
                            ,t.deposit_attribution_channel
                            ,t.deposit_status
                            ,t1.first_trade_time
                            ,t1.first_sa_trade_time
                            ,t1.first_us_trade_time
                            ,t.attribution_channel
                            ,if(t.owner_close_date <= '{start_date}',0,t.net_balance_total) as net_balance_total      -- 净入资产,用户注销后归0
                            ,if(t.owner_close_date <= '{start_date}',0,t.net_balance_total_usd) as net_balance_total_usd      -- 净入资产usd,用户注销后归0
                            ,t.update_date            -- 各归因节点更新日期
                            ,'system' as created_by
                            ,'system' as updated_by
                            ,now() as created_time
                            ,now() as updated_time
                            ,'{start_date}' as ds
                        FROM tmp_02 t
                        left join
                        (
                            select account_owner_id
                                ,min(transact_time)                         AS first_trade_time
                                ,min(case when market=8 then transact_time end) AS first_sa_trade_time
                                ,min(case when market=2 then transact_time end) AS first_us_trade_time
                            from {dws}.{dws_sas_trd_client_success_entrust_di}
                            where ds<='{start_date}'
                            and status in (1,5)
                            group by account_owner_id
                        ) t1 on t.client_id=substr(t1.account_owner_id,2)
    """
    ####=========================================================================Code======================================================================================================####
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    #创建临时表
    spark.sql(ads_sa_crm_cps_user_data_di_sar).createOrReplaceTempView("ads_sa_crm_cps_user_data_di_sar")
    spark.sql(ads_sa_crm_cps_user_data_di_usd).createOrReplaceTempView("ads_sa_crm_cps_user_data_di_usd")
    spark.sql(sql_01).createOrReplaceTempView("tmp_01")
    spark.sql(sql_02).createOrReplaceTempView("tmp_02")
    #插入数据
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()
