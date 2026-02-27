#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_data_stock_trade_balance_rank_di.py
# Program Version       : V1.00
# Function Description  : dws_script
# Business Description  : Saudi core business indicators
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : Kaden
# Create Date           : 2023-07-13
# Data Source           : dws_sas_trd_client_trade_success_detail_di, dim_sa_pub_settle_exchange_rate_df,dim_sa_pub_trade_date_df
# Log                   :
#**************************************************************************************************
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
import sys
import datetime

def is_saturday(date_string):
    date = datetime.datetime.strptime(date_string, '%Y-%m-%d')
    return date.weekday() == 5

def main():
####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("ads_sa_data_stock_trade_balance_rank_di").enableHiveSupport().getOrCreate()
    
    
    
####====================================================================== Parameter ===================================================================================================####    
#User-defined  variable
    
    last_date = sys.argv[1]
    target_table = 'ads_sa_data_stock_trade_balance_rank_di'
    dws = 'sahm_dws'
    dim = 'sahm_dim'
    ads = 'sahm_ads'
    source_table02 = 'dws_sas_trd_client_trade_success_detail_di'
    source_table03 = 'dim_sa_pub_settle_exchange_rate_df'
    source_table04 = 'dim_sa_pub_trade_date_df'
#Query variable 
     
    
####=========================================================================SQL======================================================================================================####
    last_trade_date = spark.sql(f"""select max(trade_date) as last_trade_date from {dim}.{source_table04} where trade_date< '{last_date}' and sa_trade_status <> '0'""").select("last_trade_date").rdd.max()[0]

    for start_date in (last_date, last_trade_date):
        # Get the book rate data
        spark.sql(f"select origin_currency,rate from {dim}.{source_table03} where balance_log_date = '{start_date}' and exchange_rate_type = 2 and  dest_money_type = 32 and calculate_method = 0").createOrReplaceTempView('t_rate')

        # Ranking of traded stocks
        ads_data_stock_trade_balance_rank_di_01 = f"""
            select
                if(t1.money_type='SAR',balance,balance * rt.rate) as gloss_amount,
                exchange_type,
                stock_code,
                stock_name_en as stock_name
            from {dws}.{source_table02} t1
            left join t_rate rt 
            on t1.money_type = rt.origin_currency
            where ds = '{start_date}'
            and entrust_bs = 1
            and status = 1
        """

        ads_data_stock_trade_balance_rank_di_02 = f"""
            select
                sum(gloss_amount) as total_balance,
                exchange_type,
                stock_code,
                stock_name
            from tmp_01
            group by exchange_type, stock_code, stock_name
        """

        ads_data_stock_trade_balance_rank_di_03 = f"""
            select
                total_balance,
                stock_code,
                stock_name,
                exchange_type,
                row_number() over(partition by exchange_type order by total_balance desc) as rank
            from tmp_02
        """

        # insert main table
        insert_sql = f"""
        insert overwrite table {ads}.{target_table} partition(ds)
                            select  '{start_date}' as init_date
                                    ,exchange_type as stock_market
                                    ,stock_name
                                    ,stock_code
                                    ,total_balance
                                    ,rank as main_rank
                                    ,now() as created_date
                                    ,'{start_date}' as ds    
                            from  tmp_03 t1
        """



    ####==========================================================================Code========================================================================================================####
        # Create temporary view
        spark.sql(ads_data_stock_trade_balance_rank_di_01).createOrReplaceTempView("tmp_01")
        spark.sql(ads_data_stock_trade_balance_rank_di_02).createOrReplaceTempView("tmp_02")
        spark.sql(ads_data_stock_trade_balance_rank_di_03).createOrReplaceTempView("tmp_03")


        # Load partition data
        spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
        spark.sql("set hive.exec.dynamic.partition = true")
        spark.sql(insert_sql)

if __name__ == '__main__':
    main()









