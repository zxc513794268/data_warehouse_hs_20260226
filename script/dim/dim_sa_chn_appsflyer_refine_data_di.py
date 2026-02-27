#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : dim_sa_chn_appsflyer_refine_data_di.py
# Program Version       : V1.00
# Function Description  : dim_script
# Business Description  : 广告四要素每日去重数据落表
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : byron.wu
# Create Date           : 2025-09-26
# Data Source           :
# Log                   :
#**************************************************************************************************
from pyspark.sql import SparkSession
import sys
from datetime import datetime, timedelta

def main():
    ####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("dim_sa_chn_appsflyer_refine_data_di").enableHiveSupport().getOrCreate()
    ####====================================================================== Parameter ===================================================================================================####
    start_date = datetime.strptime(sys.argv[1], '%Y-%m-%d')

    # 如果提供了第二个参数，则使用该参数作为 end_date，否则使用 start_date
    if len(sys.argv) > 2:
        end_date = datetime.strptime(sys.argv[2], '%Y-%m-%d')
    else:
        end_date = start_date
        start_date = start_date - timedelta(days=7)


    # 将日期转换回字符串格式（如果需要）
    start_date = start_date.strftime('%Y-%m-%d')
    end_date = end_date.strftime('%Y-%m-%d')
    print(f"start_date: {start_date} ,end_date: {end_date}")
    target_table = 'sahm_dim.dim_sa_chn_appsflyer_refine_data_di'
    dwd_sa_appsflyer_in_app_events_report_di = 'sahm_dwd.dwd_sa_appsflyer_in_app_events_report_di'

    insert_dim_sa_chn_appsflyer_refine_data_di = f"""
    insert overwrite table {target_table}
    select
        '{end_date}' as init_date
        ,2 AS provider
        ,coalesce(media_source,'none')           as ad_partner
        ,coalesce(campaign_id,'')                as ad_campaign_id
        ,coalesce(partner,'')                    as ad_agency
        ,coalesce(network_account_id,'')         as  network_account_id
        ,'system' as created_by
        ,'system' as updated_by
        ,now()      as created_time
        ,now()      as updated_time
        ,'{end_date}' as ds
    from {dwd_sa_appsflyer_in_app_events_report_di}
    where ds between '{start_date}' and '{end_date}'
    GROUP BY coalesce(media_source,'none'),coalesce(campaign_id,''),coalesce(partner,''),coalesce(network_account_id,'')
    """

    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    # 确保输出的日期字段为yyyy-MM-dd 或 yyyy-MM-dd HH:mm:ss
    spark.sql(insert_dim_sa_chn_appsflyer_refine_data_di)


if __name__ == '__main__':
    main()
