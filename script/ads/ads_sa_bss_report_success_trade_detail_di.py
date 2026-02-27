#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_bss_report_success_trade_detail_di.py
# Program Version       : V1.00
# Function Description  : ads Development Script
# Business Description  : Staff Account Ex Report
# Parameter Description : yyyy-MM-dd
# Execution Frequency   : DAY
# Author                : phil
# Create Date           : 2023-03-02
# Data Source           : "dws_sas_trd_client_success_entrust_di", "dws_sas_pty_account_base_info_di","dwd_sas_trd_stock_trade_entrust_di",
# 	                      "dwd_sas_trd_us_trade_order_df",dim_sa_pub_trade_date_df,dim_sa_pub_stock_basic_inf_df
# Log                   :
# **************************************************************************************************


from pyspark.sql import SparkSession
import sys
import datetime


def main():
####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("ads_sa_bss_report_success_trade_detail_di").enableHiveSupport().getOrCreate()


    last_date = str(sys.argv[1])
    dws='sahm_dws'
    ads='sahm_ads'
    dwd='sahm_dwd'
    dim = 'sahm_dim'

    target_table = 'ads_sa_bss_report_success_trade_detail_di'
    t_security_success_entrust = 'dws_sas_trd_client_success_entrust_di'
    t_account_base_info = 'dws_sas_pty_account_base_info_di'
    dwd_sas_trd_us_trade_entrust_di = 'dwd_sas_trd_us_trade_entrust_di'
    t_us_trade_order = 'dwd_sas_trd_us_trade_order_df'
    t_dim_trade_date = 'dim_sa_pub_trade_date_df'
    t_dim_stock_basic = 'dim_sa_pub_stock_basic_inf_df'

    last_trade_date_rdd = spark.sql(f"""select max(trade_date) as last_trade_date from {dim}.{t_dim_trade_date} where trade_date< '{last_date}' and sa_trade_status <> '0'""").select("last_trade_date").rdd
    if not last_trade_date_rdd.isEmpty():
        last_trade_date = last_trade_date_rdd.max()[0]
    else:
        # spark.sql(f"select date_sub('{last_date}',15) as last_trade_date").collect()[0].last_trade_date
        last_trade_date = last_date

    last_us_trade_date_rdd = spark.sql(f"""select max(trade_date) as last_us_trade_date from {dim}.{t_dim_trade_date} where trade_date< '{last_trade_date}' and us_trade_status <> '0'""").select("last_us_trade_date").rdd
    if not last_us_trade_date_rdd.isEmpty():
        last_us_trade_date = last_us_trade_date_rdd.max()[0]
    else:
        # spark.sql(f"select date_sub('{last_date}',15) as last_trade_date").collect()[0].last_trade_date
        last_us_trade_date = spark.sql(f"select date_sub('{last_trade_date}',15) as last_us_trade_date").collect()[0].last_us_trade_date
    print("last_trade_date:"+f'{last_trade_date}')
    print("last_us_trade_date:"+f'{last_us_trade_date}')



    for start_date in (last_date, last_trade_date):
        tmp_success_trade_detail = f"""
            select  '{start_date}' as init_date
                   ,translate('{start_date}', '-', '')    as report_date
                   ,translate(a.trade_date,'-','')        as trade_date
                   ,c.stock_type
                 , a.exchange_type                      as market
                 , a.account_owner_id                          as client_id
                 , b.english_name                       as english_name
                 , a.fund_account                       as fund_account
                 , 1000                                 as adviser_code
                 , a.party_id                           as broker_seat_no    --券商席位号
                 , a.counter_party_id                   as opp_seat_no       --对手席位号
                 , a.stock_code                         as stock_code
                 , a.stock_name                         as stock_name
                 , a.entrust_side                       as entrust_bs        --交易方向
                 , a.entrust_price                      as entrust_price      --委托价格
                 , a.entrust_quantity                   as entrust_quantity   --委托数量
                 , a.quantity                           as quantity           --成交数量
                 , a.price                              as price              --成交价格 
                 , if(a.exchange_type='SA',a.price_entrust_limit,e.local_order_type)     as entrust_prop       --委托类型
                 , a.entrust_way                        as entrust_way        --委托来源
                 , a.login_id                           as account_executive  --下单操作员
                 , date_format(a.transact_time,'HH:mm:ss') as transact_time   --交易时间
                 , date_format(a.up_create_time,'HH:mm:ss')   as create_time  --成交时间
                 , (case a.entrust_side
                        when '1' then '0'
                        when '2' then '0'
                        when '3' then '1'
                        when '4' then '1'
                        else '' end)                      as short_sell       --卖空类型
                 , a.trade_platform                       as trade_platform     --交易平台
                 , a.order_id                             as order_id                  --委托记录号
                 , a.id                                   as success_entrust_id        --成交编号 
                 ,b.owner_status                          as asset_status              --账户状态
                 ,if(f.before_and_after_support>0,'Y','N') as  before_and_after_support  --是否支持盘前盘后Y/N
                 ,'system'                                AS created_by
                 ,'system'                                AS updated_by
                 ,current_timestamp()                     AS created_time
                 ,current_timestamp()                     AS updated_time
                 , '{start_date}'                                    as ds
            from 
                (select * from {dws}.{t_security_success_entrust} where ds = '{start_date}' and NVL(type,999) <> 2 and status <> 7) a
            left join {dws}.{t_account_base_info} b
                on b.fund_account = a.fund_account and b.ds = '{start_date}'
            left join
            (
                select
                    id
                    ,local_order_type
                from {dwd}.{dwd_sas_trd_us_trade_entrust_di}
                where ds>='{last_us_trade_date}' and ds<='{start_date}'
            ) e on a.entrust_id = e.id and a.exchange_type='P'
            left join {dwd}.{t_us_trade_order} f
            on a.entrust_id = f.id and a.exchange_type='P'
            left join {dim}.{t_dim_stock_basic} c on a. stock_code=c.stock_code and a.exchange_type=c.exchange_type  and c.ds=a.ds
"""
        spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
        spark.sql("set hive.exec.dynamic.partition = true")
        spark.sql(f"insert overwrite table {ads}.{target_table} partition(ds)" +
                  "\n" + tmp_success_trade_detail)


if __name__ == '__main__':
    main()
