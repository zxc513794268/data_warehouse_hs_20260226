#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : dws_sas_pub_user_first_data_df.py
# Program Version       : V1.00
# Function Description  : dws_script
# Business Description  : sas 首次行为信息表
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : Chenry.chen
# Create Date           : 2023-04-30
# Data Source           : dwd_sas_pty_member_df,dwd_sas_pty_customer_base_info_df,dws_sas_pty_user_info_df,dwd_sas_trd_member_oper_log_di,dwd_sas_trd_trade_view_for_app_di,dws_sas_trd_client_asset_jour_inf_di
# Log                   :
#**************************************************************************************************
from pyspark.sql import SparkSession
from pyspark import StorageLevel
from pyspark.sql.functions import *
import sys
import datetime


def main():
    ####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("dws_sas_pub_user_first_data_df").enableHiveSupport().getOrCreate()

    ####====================================================================== Parameter ===================================================================================================####
    #User-defined  variable

    last_date = sys.argv[1]
    target_table = 'dws_sas_pub_user_first_data_df'
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    dim = 'sahm_dim'
    dws_sas_pty_user_info_df = 'dws_sas_pty_user_info_df'
    dwd_sas_pty_customer_base_info_df = 'dwd_sas_pty_customer_base_info_df'
    dwd_sas_pty_member_df = 'dwd_sas_pty_member_df'
    dwd_sas_trd_member_oper_log_di = 'dwd_sas_trd_member_oper_log_di'
    dwd_sas_trd_trade_view_for_app_di = 'dwd_sas_trd_trade_view_for_app_di'
    dws_sas_trd_client_asset_jour_inf_di = 'dws_sas_trd_client_asset_jour_inf_di'
    dwd_sas_pty_customer_state_info_df = 'dwd_sas_pty_customer_state_info_df '
    dim_sa_pub_settle_exchange_rate_df = 'dim_sa_pub_settle_exchange_rate_df'
    dwd_sas_trd_all_security_success_entrust_di = 'dwd_sas_trd_all_security_success_entrust_di'
    dwd_sas_trd_us_security_success_entrust_di = 'dwd_sas_trd_us_security_success_entrust_di'
    #Query variable
    #获取出入资表最大数据日期
    max_ds =spark.sql(f"""select max(ds) as max_ds from {dws}.{dws_sas_trd_client_asset_jour_inf_di} """).select("max_ds").rdd.max()[0]
    print("出入资产表读取最大分区max_ds:"+max_ds)
    ####=========================================================================SQL======================================================================================================####
    # 获取账面汇率数据
    dws_sas_pub_user_first_data_df_00 = f"""
    SELECT  balance_log_date
            ,origin_currency
            ,min(rate) as rate
    from  {dim}.{dim_sa_pub_settle_exchange_rate_df}
    WHERE dest_money_type = 32
    AND exchange_rate_type = 2  -- 使用账面汇率,2-账面汇率,4-结算汇率
    AND calculate_method = 0
    group by balance_log_date,origin_currency
    """

    # 获取注册开户数据
    dws_sas_pub_user_first_data_df_01 = f"""
        SELECT  a.member_id
               ,a.hs_no
               ,a.status
               ,a.client_id
               ,a.bss_id as account_owner_id
               ,a.national_type
               ,c.reg_channel
               ,c.reg_date
               ,c.reg_time
               ,b.open_date
               ,b.open_time
               ,account_date_us
               ,account_date_sa
               ,account_date_hk
        FROM
        (
            SELECT  member_id
                   ,hs_no
                   ,status
                   ,client_id
                   ,bss_id
                   ,national_type
            FROM {dws}.{dws_sas_pty_user_info_df}
            GROUP BY  member_id
                     ,hs_no
                     ,status
                     ,client_id
                     ,bss_id
                     ,national_type
        ) a
        LEFT JOIN
        (
            SELECT  distinct 
                    date_format(opened_time,'yyyy-MM-dd HH:mm:ss')      AS open_time
                   ,member_id
                   ,substr(date_format(opened_time,'yyyy-MM-dd HH:mm:ss'),1,10)  AS open_date
                   ,case when  market_flag  & 2 = 2 then substr(opened_time,1,10) end  as  account_date_us
                   ,case when  market_flag  & 8 = 8 then substr(opened_time,1,10) end  as  account_date_sa
                   ,null                                                               as  account_date_hk
            FROM {dwd}.{dwd_sas_pty_customer_base_info_df}
           
        ) b
        ON a.member_id = b.member_id
        LEFT JOIN
        (
            SELECT  distinct id               AS member_id
                   ,created_date              AS reg_time
                   ,sell_channel              AS reg_channel
                   ,substr(created_date,1,10) AS reg_date
            FROM {dwd}.{dwd_sas_pty_member_df} 
        ) c
        ON a.member_id = c.member_id
    """

    # 获取登录数据 0--登录 1--自动登录 38--指纹登录
    dws_sas_pub_user_first_data_df_02 = f"""
        SELECT
            member_id
           ,date_format(created_date,'yyyy-MM-dd') as login_date
           ,created_date as login_time
        FROM(SELECT 
                member_id
               ,created_date
               ,row_number()over(partition by member_id order by created_date asc) as rank
            FROM  {dwd}.{dwd_sas_trd_member_oper_log_di}
            where oper_type in (0,1,38)) a   
        WHERE a.rank=1
    """

    # 20241113 @byron 根据委托成交时间transact_time(沙股美股均为沙特时间)获取首交易信息
    dws_sas_pub_user_first_data_df_income = f"""
    with trade_view_app as (
        select
            a.account_owner_id                                  as account_owner_id
            ,a.trade_view_id                                    as trade_view_id
            ,a.gloss_amount*IF(a.currency  ='SAR',1,b.rate)     AS gloss_amount
            ,a.trade_date                                       as trade_date
            ,a.balance_log_date                                 as balance_log_date
            ,a.commission*IF(a.currency  ='SAR',1,b.rate)       as commission
            ,a.total_income*IF(a.currency  ='SAR',1,b.rate)     as total_income
        from 
        (
            SELECT account_owner_id
                ,trade_date
                ,id as trade_view_id
                ,gloss_amount
                ,money_type
                ,currency
                ,fare0                              as commission
                ,abs(settle_amount-gloss_amount)    as total_income
                ,balance_log_date
            from  {dwd}.{dwd_sas_trd_trade_view_for_app_di}
            where  status in (1,5)
        ) a 
        left join dws_sas_pub_user_first_data_df_00 b
        on a.balance_log_date= b.balance_log_date and a.currency = b.origin_currency
    ),success_trade_data as 
    (
        SELECT
            account_owner_id
            ,min(CASE WHEN rn1=1  then trade_view_id end) as first_trade_view_id
            ,min(CASE WHEN rn1=1  then balance_log_date end) as first_balance_log_date
            ,min(CASE WHEN rn1=1  then trade_date end) as first_trade_date
            ,min(CASE WHEN rn1=1  then transact_time end) as first_trade_time
            ,min(CASE WHEN rn2=1 and exchange_type='SA' then trade_view_id end) as first_trade_view_id_sa
            ,min(CASE WHEN rn2=1 and exchange_type='SA' then balance_log_date end) as first_balance_log_date_sa
            ,min(CASE WHEN rn2=1 and exchange_type='SA' then trade_date end) as first_trade_date_sa
            ,min(CASE WHEN rn2=1 and exchange_type='SA' then transact_time end) as first_trade_time_sa
            ,min(CASE WHEN rn2=1 and exchange_type='P' then trade_view_id end) as first_trade_view_id_us
            ,min(CASE WHEN rn2=1 and exchange_type='P' then balance_log_date end) as first_balance_log_date_us
            ,min(CASE WHEN rn2=1 and exchange_type='P' then trade_date end) as first_trade_date_us
            ,min(CASE WHEN rn2=1 and exchange_type='P' then transact_time end) as first_trade_time_us
        FROM
        (
            SELECT
                account_owner_id
                ,trade_view_id
                ,balance_log_date
                ,transact_time
                ,trade_date
                ,exchange_type
                ,row_number() over (partition by account_owner_id ORDER BY transact_time asc ) rn1
                ,row_number() over (partition by account_owner_id,exchange_type ORDER BY transact_time asc ) rn2
            FROM 
            (
                SELECT  
                    account_owner_id
                    ,exchange_type 
                    ,trade_view_id
                    ,balance_log_date
                    ,transact_time
                    ,trade_date
                FROM {dwd}.{dwd_sas_trd_all_security_success_entrust_di}
                WHERE type <> 2
                AND status IN (1, 5) 
                union all
                SELECT  
                    account_owner_id
                    ,'P' as exchange_type 
                    ,trade_view_id
                    ,balance_log_date
                    ,transact_time
                    ,trade_date
                FROM {dwd}.{dwd_sas_trd_us_security_success_entrust_di}
                WHERE status IN (1, 5)
            ) a
        ) t 
        where rn1=1 or rn2=1
        GROUP BY account_owner_id
    )
    SELECT  t.account_owner_id                                  AS account_owner_id
           ,t.first_trade_view_id                               AS first_trade_view_id
           ,t.first_balance_log_date                            AS first_balance_date
           ,t.first_trade_date                                  AS first_trade_date
           ,t.first_trade_time                                  AS first_trade_time
           ,tva1.gloss_amount                                   AS first_trade_amount
           ,tva1.commission                                     AS first_trade_commission
           ,tva1.total_income                                   AS first_trade_income
           ,t.first_trade_view_id_sa                            AS first_trade_view_id_sa
           ,t.first_balance_log_date_sa                         AS first_balance_date_sa
           ,t.first_trade_date_sa                               AS first_trade_date_sa
           ,t.first_trade_time_sa                               AS first_trade_time_sa
           ,tva2.gloss_amount                                   AS first_trade_amount_sa
           ,tva2.commission                                     AS first_trade_commission_sa
           ,tva2.total_income                                   AS first_trade_income_sa
           ,t.first_trade_view_id_us                            AS first_trade_view_id_us
           ,t.first_balance_log_date_us                         AS first_balance_date_us
           ,t.first_trade_date_us                               AS first_trade_date_us
           ,t.first_trade_time_us                               AS first_trade_time_us
           ,tva3.gloss_amount                                   AS first_trade_amount_us
           ,tva3.commission                                     AS first_trade_commission_us
           ,tva3.total_income                                   AS first_trade_income_us
    FROM success_trade_data t
    LEFT JOIN trade_view_app tva1 
    on t.account_owner_id = tva1.account_owner_id and t.first_balance_log_date=tva1.balance_log_date 
    and t.first_trade_view_id=tva1.trade_view_id
    LEFT JOIN trade_view_app tva2
    on t.account_owner_id = tva2.account_owner_id and t.first_balance_log_date_sa=tva2.balance_log_date 
    and t.first_trade_view_id_sa=tva2.trade_view_id
    LEFT JOIN trade_view_app tva3
    on t.account_owner_id = tva3.account_owner_id and t.first_balance_log_date_us=tva3.balance_log_date 
    and t.first_trade_view_id_us=tva3.trade_view_id
    """

    # 获取首天交易数据
    dws_sas_pub_user_first_data_df_04 = f"""
      select  account_owner_id
             ,sum(trade_balance) as trade_balance_day
             ,trade_date
        from ( SELECT a.account_owner_id
                     ,a.trade_date
                     ,a.gloss_amount*IF(a.currency  ='SAR',1,b.rate)  as trade_balance
                     ,a.create_time as business_time
                 FROM (SELECT account_owner_id
                             ,trade_date
                             ,gloss_amount
                             ,money_type
                             ,currency
                             ,create_time
                             ,balance_log_date
                             ,row_number() over(partition by account_owner_id order by ds asc) as rank
                        from  {dwd}.{dwd_sas_trd_trade_view_for_app_di}
                        where  status in (1,5)
                      ) a 
                left join dws_sas_pub_user_first_data_df_00 b
                  on a.balance_log_date = b.balance_log_date and a.currency = b.origin_currency
                 WHERE a.rank=1 ) t
        group by account_owner_id,
                 trade_date ;
    """
    # 获取首次出入资金用户数据
    dws_sas_pub_user_first_data_df_05 = f"""
    WITH assets_action AS
    (
        SELECT  a.member_id
               ,a.money_type
               ,a.occur_time
               ,a.trade_date
               ,a.business_type
               ,a.actual_balance*IF(a.money_type='SAR',1,b.rate)      AS actual_balance
               ,DENSE_RANK() over (partition by a.member_id,a.business_type ORDER BY a.occur_time)       AS business_rn
               ,DENSE_RANK() over (partition by a.member_id,CASE WHEN a.business_type IN (1,3) then 'IN' else 'OUT'  end ORDER BY a.occur_time)  AS assets_rn
        FROM {dws}.{dws_sas_trd_client_asset_jour_inf_di} a
        LEFT JOIN dws_sas_pub_user_first_data_df_00 b
        ON a.trade_date = b.balance_log_date and a.money_type = b.origin_currency
        WHERE a.business_type in (1,2,3,4)
        and a.ds = '{max_ds}'
    ), assets_day_data AS
    (
        SELECT  member_id
               ,trade_date
               ,SUM(case when business_type=1 then actual_balance end) AS deposit_balance_day
               ,SUM(case when business_type=2 then actual_balance end) AS deposit_out_balance_day
               ,SUM(case when business_type=3 then actual_balance end) AS stock_in_balance_day
               ,SUM(case when business_type=4 then actual_balance end) AS stock_out_balance_day
               ,SUM(case when business_type in (1,3) then actual_balance end) AS assets_in_balance_day
               ,SUM(case when business_type in (2,4) then actual_balance end) AS assets_out_balance_day
        FROM assets_action
        GROUP BY  member_id
                 ,trade_date
    )
    SELECT  t.member_id
           ,t.deposit_date
           ,t.deposit_time
           ,t.deposit_balance
           ,t1.deposit_balance_day  AS deposit_balance_day
           ,t.deposit_out_date
           ,t.deposit_out_time
           ,t.deposit_out_balance
           ,t2.deposit_out_balance_day  AS deposit_out_balance_day
           ,t.stock_in_date
           ,t.stock_in_time
           ,t.stock_in_balance
           ,t3.stock_in_balance_day  AS stock_in_balance_day
           ,t.stock_out_date
           ,t.stock_out_time
           ,t.stock_out_balance
           ,t4.stock_out_balance_day  AS stock_out_balance_day
           ,t.assets_in_date
           ,t.assets_in_time
           ,t.assets_in_balance
           ,t13.assets_in_balance_day AS assets_in_balance_day
           ,t.assets_out_date
           ,t.assets_out_time
           ,t.assets_out_balance
           ,t24.assets_out_balance_day AS assets_out_balance_day
    FROM
    (
        SELECT  member_id
               ,MIN(case WHEN business_type=1 and business_rn=1 THEN trade_date end)      AS deposit_date
               ,MIN(case WHEN business_type=1 and business_rn=1 THEN occur_time end)      AS deposit_time
               ,SUM(case WHEN business_type=1 and business_rn=1 THEN actual_balance end)  AS deposit_balance
               ,MIN(case WHEN business_type=2 and business_rn=1 THEN trade_date end)     AS deposit_out_date
               ,MIN(case WHEN business_type=2 and business_rn=1 THEN occur_time end)     AS deposit_out_time
               ,SUM(case WHEN business_type=2 and business_rn=1 THEN actual_balance end) AS deposit_out_balance
               ,MIN(case WHEN business_type=3 and business_rn=1 THEN trade_date end)        AS stock_in_date
               ,MIN(case WHEN business_type=3 and business_rn=1 THEN occur_time end)        AS stock_in_time
               ,SUM(case WHEN business_type=3 and business_rn=1 THEN actual_balance end)    AS stock_in_balance
               ,MIN(case WHEN business_type=4 and business_rn=1 THEN trade_date end)       AS stock_out_date
               ,MIN(case WHEN business_type=4 and business_rn=1 THEN occur_time end)       AS stock_out_time
               ,SUM(case WHEN business_type=4 and business_rn=1 THEN actual_balance end)   AS stock_out_balance
               ,MIN(case WHEN business_type in (1,3) and assets_rn=1 THEN trade_date end)       AS assets_in_date
               ,MIN(case WHEN business_type in (1,3) and assets_rn=1 THEN occur_time end)       AS assets_in_time
               ,SUM(case WHEN business_type in (1,3) and assets_rn=1 THEN actual_balance end)   AS assets_in_balance
               ,MIN(case WHEN business_type in (2,4) and assets_rn=1 THEN trade_date end)      AS assets_out_date
               ,MIN(case WHEN business_type in (2,4) and assets_rn=1 THEN occur_time end)      AS assets_out_time
               ,SUM(case WHEN business_type in (2,4) and assets_rn=1 THEN actual_balance end)  AS assets_out_balance
        FROM assets_action
        GROUP BY  member_id
    ) t
    LEFT JOIN assets_day_data t1
    ON t.member_id = t1.member_id AND t.deposit_date = t1.trade_date 
    LEFT JOIN assets_day_data t2
    ON t.member_id = t2.member_id AND t.deposit_out_date = t2.trade_date 
    LEFT JOIN assets_day_data t3
    ON t.member_id = t3.member_id AND t.stock_in_date = t3.trade_date 
    LEFT JOIN assets_day_data t4
    ON t.member_id = t4.member_id AND t.stock_out_date = t4.trade_date 
    LEFT JOIN assets_day_data t13
    ON t.member_id = t13.member_id AND t.assets_in_date = t13.trade_date 
    LEFT JOIN assets_day_data t24
    ON t.member_id = t24.member_id AND t.assets_out_date = t24.trade_date
    """


    # 插入主表
    insert_sql = f"""
    INSERT OVERWRITE TABLE {dws}.{target_table}
    SELECT  t1.member_id
           ,t1.hs_no
           ,t1.client_id
           ,t1.account_owner_id
           ,t1.status
           ,t2.login_date
           ,t2.login_time
           ,t1.reg_date
           ,t1.reg_time
           ,t1.open_date
           ,t1.open_time
           ,t5.deposit_date
           ,t5.deposit_time
           ,t5.deposit_balance
           ,t5.deposit_balance_day
           ,t5.deposit_out_date
           ,t5.deposit_out_time
           ,t5.deposit_out_balance
           ,t5.deposit_out_balance_day
           ,t5.stock_in_date
           ,t5.stock_in_time
           ,t5.stock_in_balance
           ,t5.stock_in_balance_day
           ,t5.stock_out_date
           ,t5.stock_out_time
           ,t5.stock_out_balance
           ,t5.stock_out_balance_day
           ,t5.assets_in_date
           ,t5.assets_in_time
           ,t5.assets_in_balance
           ,t5.assets_in_balance_day
           ,t5.assets_out_date
           ,t5.assets_out_time
           ,t5.assets_out_balance
           ,t5.assets_out_balance_day
           ,t_income.first_trade_view_id            AS first_sequence_no
           ,t_income.first_trade_view_id_sa         AS first_sequence_no_sa
           ,t_income.first_trade_view_id_us         AS first_sequence_no_us
           ,t_income.first_balance_date             AS first_balance_date
           ,t_income.first_trade_date               AS trade_date
           ,t_income.first_trade_time               AS business_time
           ,t_income.first_trade_amount             AS trade_balance 
           ,t4.trade_balance_day                    AS trade_balance_day 
           ,t_income.first_balance_date_us          AS first_balance_date_us
           ,t_income.first_trade_date_us            AS first_trade_date_us
           ,t_income.first_trade_time_us            AS first_trade_time_us
           ,t_income.first_trade_amount_us          AS first_trade_amount_us
           ,t_income.first_trade_commission_us      AS first_trade_commission_us
           ,t_income.first_trade_income_us          AS first_trade_income_us
           ,t_income.first_balance_date_sa          AS first_balance_date_sa
           ,t_income.first_trade_date_sa            AS first_trade_date_sa
           ,t_income.first_trade_time_sa            AS first_trade_time_sa
           ,t_income.first_trade_amount_sa          AS first_trade_amount_sa
           ,t_income.first_trade_commission_sa      AS first_trade_commission_sa
           ,t_income.first_trade_income_sa          AS first_trade_income_sa
           ,null                            AS account_date_hk
           ,null                            AS account_time_hk
           ,substr(t15.sa_opened_time,1,10) AS account_date_sa
           ,t15.sa_opened_time              AS account_time_sa
           ,substr(t15.us_opened_time,1,10) AS account_date_us
           ,t15.us_opened_time              AS account_time_us
           ,current_timestamp               AS created_time
           ,current_timestamp               AS updated_time
    FROM dws_sas_pub_user_first_data_df_01 t1
    LEFT JOIN dws_sas_pub_user_first_data_df_02 t2
        ON t1.member_id = t2.member_id
    LEFT JOIN dws_sas_pub_user_first_data_df_04 t4
        ON t1.account_owner_id = t4.account_owner_id
    LEFT JOIN dws_sas_pub_user_first_data_df_05 t5
        ON t1.member_id = t5.member_id
    LEFT JOIN dws_sas_pub_user_first_data_df_income t_income
        ON t1.account_owner_id = t_income.account_owner_id
    LEFT JOIN {dwd}.{dwd_sas_pty_customer_state_info_df} t15
        ON t1.member_id = t15.member_id
    """

    ####==========================================================================Code========================================================================================================####
    # Create temporary view  
    spark.sql(dws_sas_pub_user_first_data_df_00).createOrReplaceTempView("dws_sas_pub_user_first_data_df_00")
    spark.sql(dws_sas_pub_user_first_data_df_01).createOrReplaceTempView("dws_sas_pub_user_first_data_df_01")
    spark.sql(dws_sas_pub_user_first_data_df_02).createOrReplaceTempView("dws_sas_pub_user_first_data_df_02")
    spark.sql(dws_sas_pub_user_first_data_df_income).createOrReplaceTempView("dws_sas_pub_user_first_data_df_income")
    spark.sql(dws_sas_pub_user_first_data_df_04).createOrReplaceTempView("dws_sas_pub_user_first_data_df_04")
    spark.sql(dws_sas_pub_user_first_data_df_05).cache().createOrReplaceTempView("dws_sas_pub_user_first_data_df_05")

    asset_in_user_cnt =spark.sql("select count(1) as asset_in_user_cnt from dws_sas_pub_user_first_data_df_05 where assets_in_date is not null").select("asset_in_user_cnt").rdd.max()[0]
    print("首入资人数:"+str(asset_in_user_cnt))
    # spark.sql(dws_sas_pub_user_first_data_df_06).createOrReplaceTempView("dws_sas_pub_user_first_data_df_06")
    # spark.sql(dws_sas_pub_user_first_data_df_07).createOrReplaceTempView("dws_sas_pub_user_first_data_df_07")
    # spark.sql(dws_sas_pub_user_first_data_df_08).createOrReplaceTempView("dws_sas_pub_user_first_data_df_08")
    # spark.sql(dws_sas_pub_user_first_data_df_09).createOrReplaceTempView("dws_sas_pub_user_first_data_df_09")
    # spark.sql(dws_sas_pub_user_first_data_df_10).createOrReplaceTempView("dws_sas_pub_user_first_data_df_10")

    # Load partition data
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()
