#!/usr/bin/python
# -*- coding: utf-8 -*-
#**************************************************************************************************
# Program Name          : ads_sa_data_market_channel_mi.py
# Program Version       : V1.00
# Function Description  : ads_report_script
# Business Description  : sahm 项目
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : Byron.wu
# Create Date           : 2025-08-28
# Data Source           :
# LOG                   :
# **************************************************************************************************


from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import sys
from datetime import datetime,timedelta
from dateutil.relativedelta import relativedelta


def main():
####===================================================================Environment========================================================================================####
    spark = SparkSession.builder.appName("ads_sa_data_market_channel_mi").enableHiveSupport().getOrCreate()
####===================================================================Parameter==========================================================================================####
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim'
    in_date = str(sys.argv[1])
    start_date = datetime.strptime(in_date, '%Y-%m-%d')
    start_month_date = start_date.replace(day=1).strftime('%Y-%m-%d')
    init_dates = []
    if len(sys.argv) > 2 and not sys.argv[2].isdigit():
        end_date = datetime.strptime(str(sys.argv[2]), '%Y-%m-%d')
        current_date = start_date.replace(day=1)
        while current_date <= end_date:
            init_dates.append((current_date.strftime('%Y-%m-%d'),))
            current_date += relativedelta(months=1)
    else:
        init_dates.append((start_month_date,))
    spark.createDataFrame(init_dates, ['init_date']).createOrReplaceTempView("date_tb")

    t_target = 'ads_sa_data_market_channel_mi'

    #用户信息
    dim_sa_pub_market_channel_df = 'dim_sa_pub_market_channel_df'

####===================================================================SQL==========================================================================================####
    insert_sql = f"""
    INSERT OVERWRITE TABLE {ads}.{t_target} partition(ds)
    SELECT  date_tb.init_date                                                                  AS init_date                                                                                                
           ,t.sell_channel
           ,t.channel_name
           ,t.channel_type
           ,t.district
           ,t.department
           ,t.mask_id
           ,t.code
           ,t.channel_level
           ,t.parent_id1
           ,t.parent_id1_name
           ,t.parent_id2
           ,t.parent_id2_name
           ,t.parent_id3
           ,t.parent_id3_name
           ,t.channel_updated_by
           ,t.channel_updated_time
           ,t.channel_created_by
           ,t.channel_created_time
           ,now()                                                                              AS created_time
           ,now()                                                                              AS updated_time
           ,date_tb.init_date                                                                  AS ds
    FROM date_tb
    LEFT JOIN {dim}.{dim_sa_pub_market_channel_df} t ON 1=1
    """
####=========================================================================Code======================================================================================================####
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    #创建临时表
    #插入数据
    if len(sys.argv) > 2 and not sys.argv[2].isdigit():
        print("区间跑数,进行数据写入")
        spark.sql(insert_sql)
    elif start_month_date==in_date:
        print("月初第一天进行数据写入")
        spark.sql(insert_sql)
    else:
        print("非月初自动跑数,跳过")


if __name__ == '__main__':
    main()
