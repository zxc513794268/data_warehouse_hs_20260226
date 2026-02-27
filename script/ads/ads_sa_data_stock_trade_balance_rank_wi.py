#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_data_stock_trade_balance_rank_wi.py
# Program Version       : V1.00
# Function Description  : dws_script
# Business Description  : Saudi core business indicators
# Parameter Description :
# Execution Frequency   : WEEK
# Author                : Kaden
# Create Date           : 2023-07-13
# Data Source           : ads_sa_data_stock_trade_balance_rank_di, dim_sa_pub_trade_date_df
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
    spark = SparkSession.builder.appName("ads_sa_data_stock_trade_balance_rank_wi").enableHiveSupport().getOrCreate()
    
    
    
####====================================================================== Parameter ===================================================================================================####    
#User-defined  variable
    
    last_date = sys.argv[1]
    target_table = 'ads_sa_data_stock_trade_balance_rank_wi'
    dim = 'sahm_dim'
    ads = 'sahm_ads'
    source_table01 = 'ads_sa_data_stock_trade_balance_rank_di'
    source_table02 = 'dim_sa_pub_trade_date_df'
#Query variable 
     
    
####=========================================================================SQL======================================================================================================####
    last_trade_date = spark.sql(f"""select max(trade_date) as last_trade_date from {dim}.{source_table02} where trade_date< '{last_date}' and sa_trade_status <> '0'""").select("last_trade_date").rdd.max()[0]

    for start_date in (last_date, last_trade_date):
        sar_date = None

        saturday = is_saturday(start_date)

        if saturday:
            sar_date = start_date

        ads_data_stock_trade_balance_rank_di_01 = f"""
            select
                total_balance,
                stock_market,
                stock_code,
                stock_name
            from {ads}.{source_table01}
            where ds <= '{start_date}'
            and ds > date_sub('{start_date}',7)
        """

        ads_data_stock_trade_balance_rank_di_02 = f"""
            select
                sum(total_balance) as total_balance,
                stock_market,
                stock_code,
                stock_name
            from tmp_01
            group by stock_market, stock_code, stock_name
        """

        ads_data_stock_trade_balance_rank_di_03 = f"""
            select
                total_balance,
                stock_code,
                stock_name,
                stock_market,
                row_number() over(partition by stock_market order by total_balance desc) as rank
            from tmp_02
        """


    # insert main table
        insert_sql = f"""
        insert overwrite table {ads}.{target_table} partition(ds)
                            select  '{start_date}' as init_date
                                    ,stock_market
                                    ,stock_name
                                    ,stock_code
                                    ,total_balance
                                    ,rank as main_rank
                                    ,now() as created_date
                                    ,'{start_date}' as ds    
                            from  tmp_03 t1
        """

        ####==========================================================================Code========================================================================================================####
        spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
        spark.sql("set hive.exec.dynamic.partition = true")
        if sar_date == start_date:
            spark.sql(ads_data_stock_trade_balance_rank_di_01).createOrReplaceTempView("tmp_01")
            spark.sql(ads_data_stock_trade_balance_rank_di_02).createOrReplaceTempView("tmp_02")
            spark.sql(ads_data_stock_trade_balance_rank_di_03).createOrReplaceTempView("tmp_03")
            spark.sql(insert_sql)
        else:
            print(start_date+"非周六,pass")


if __name__ == '__main__':
    main()









