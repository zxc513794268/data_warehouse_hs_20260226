#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# *************************************************************************************************
# Program Name          : ads_sa_crm_client_asset_jour_di.py
# Program Version       : V1.00
# Function Description  : ads层开发脚本
# Business Description  : 用户累积出入资接口
# Parameter Description :
# Execution Frequency   ： DAY
# Author                : lin.geng
# Create Date           : 2023-02-10
# Data Source           : dws_sas_trd_client_asset_jour_inf_di,dim_sa_pub_settle_exchange_rate_df
# Log                   :
#**************************************************************************************************
from pyspark.sql import SparkSession
from pyspark import StorageLevel
from pyspark.sql.functions import *
import sys
import datetime


def main():

    ####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("ads_sa_crm_client_asset_jour_di").enableHiveSupport().getOrCreate()
    ####===================================================================Parameter=========================================================================================####
    start_date = sys.argv[1]

    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    dim = 'sahm_dim'
    ads = 'sahm_ads'

    t_target = 'ads_sa_crm_client_asset_jour_di'
    dws_sas_trd_client_asset_jour_inf_di = 'dws_sas_trd_client_asset_jour_inf_di' # 每日全量
    dim_sa_pub_settle_exchange_rate_df = 'dim_sa_pub_settle_exchange_rate_df'

    ####====================================================================SQL================================================================================================####
    insert_sql = f"""
        insert overwrite table {ads}.{t_target} partition(ds)
        select
            t1.member_id,
            t1.trade_date,
            t1.business_type,
            sum(if(t1.money_type = 'USD', nvl(t1.actual_balance,0), nvl(t1.actual_balance,0) * t2.rate)) AS actual_balance_usd, 
            sum(if(t1.money_type = 'SAR', nvl(t1.actual_balance,0), nvl(t1.actual_balance,0) * t3.rate)) AS actual_balance_sar,
            current_timestamp() as created_time,
            current_timestamp() as updated_time,
            '{start_date}' as ds
        from {dws}.{dws_sas_trd_client_asset_jour_inf_di} t1
        left join (
            select 
                balance_log_date, 
                origin_currency, 
                dest_currency, 
                rate
            from {dim}.{dim_sa_pub_settle_exchange_rate_df}
            where calculate_method = 0
            and exchange_rate_type = 2 -- 2:账面汇率
            and dest_currency = 'USD'
        ) t2 
        on t1.money_type = t2.origin_currency
        and t1.trade_date = t2.balance_log_date
        left join (
            select 
                balance_log_date, 
                origin_currency, 
                dest_currency, 
                rate
            from {dim}.{dim_sa_pub_settle_exchange_rate_df}
            where calculate_method = 0
            and exchange_rate_type = 2 -- 2:账面汇率
            and dest_currency = 'SAR'
        ) t3 
        on t1.money_type = t3.origin_currency
        and t1.trade_date = t3.balance_log_date
        where t1.ds = '{start_date}'
        group by t1.member_id, 
            t1.trade_date, 
            t1.business_type
    """

    ####==========================================================================Code======================================================================================================####

    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()