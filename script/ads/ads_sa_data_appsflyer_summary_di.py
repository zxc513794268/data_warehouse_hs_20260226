#!/usr/bin/python
# -*- coding: utf-8 -*-
#**************************************************************************************************
# Program Name          : ads_sa_data_appsflyer_summary_di.py
# Program Version       : V1.00
# Function Description  : ads_data_script
# Business Description  : sahm AF事件人数&金额统计
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : Byron.wu
# Create Date           : 2025-09-05
# Data Source           :
# LOG                   :
# **************************************************************************************************

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import sys
import datetime


def main():
    ####===================================================================Environment========================================================================================####
    spark = SparkSession.builder.appName("ads_sa_data_appsflyer_summary_di").enableHiveSupport().getOrCreate()
    ####===================================================================Parameter==========================================================================================####
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim'
    start_date = str(sys.argv[1])
    end_date = str(sys.argv[2]) if len(sys.argv) > 2 else start_date
    t_target = 'ads_sa_data_appsflyer_summary_di'
    ads_sa_data_member_appsflyer_di = 'sahm_ads.ads_sa_data_member_appsflyer_di'

    insert_sql = f"""
    insert overwrite table {ads}.{t_target} partition(ds)
    SELECT  init_date
       ,channel_id
       ,COUNT(distinct CASE WHEN ad_event = 0 THEN appsflyer_id end)                     AS install_cnt
       ,COUNT(distinct CASE WHEN ad_event = 1 THEN member_id end)                        AS reg_cnt
       ,COUNT(distinct CASE WHEN ad_event = 2 THEN member_id end)                        AS open_cnt
       ,COUNT(distinct CASE WHEN ad_event = 4 THEN member_id end)                        AS first_asset_cnt
       ,coalesce(SUM( CASE WHEN ad_event = 4 THEN ad_balance end),0)                     AS first_asset_in_balance
       ,COUNT(distinct CASE WHEN ad_event = 41 THEN member_id end)                       AS asset_cnt
       ,coalesce(SUM( CASE WHEN ad_event = 41 THEN ad_balance end),0)                    AS asset_in_balance
       ,COUNT(distinct CASE WHEN ad_event = 5 THEN member_id end)                        AS trade_cnt
       ,COUNT(distinct CASE WHEN ad_event = 1 AND is_new_user = 1 THEN member_id end)    AS new_reg_cnt
       ,COUNT(distinct CASE WHEN ad_event = 2 AND is_new_user = 1 THEN member_id end)    AS new_open_cnt
       ,COUNT(distinct CASE WHEN ad_event = 4 AND is_new_user = 1 THEN member_id end)    AS new_first_asset_cnt
       ,coalesce(SUM(case WHEN ad_event = 4 AND is_new_user = 1 THEN ad_balance end),0)  AS new_first_asset_in_balance
       ,COUNT(distinct CASE WHEN ad_event = 41 AND is_new_user = 1 THEN member_id end)   AS new_asset_cnt
       ,coalesce(SUM(case WHEN ad_event = 41 AND is_new_user = 1 THEN ad_balance end),0) AS new_asset_in_balance
       ,COUNT(distinct CASE WHEN ad_event = 5 AND is_new_user = 1 THEN member_id end)    AS new_trade_cnt
       ,now()                                                                            AS created_time
       ,now()                                                                            AS updated_time
       ,ds                                                                               AS ds
    FROM {ads_sa_data_member_appsflyer_di}
    where ds>='{start_date}' and ds<='{end_date}'
    group by ds,init_date,channel_id
    """
    ####=========================================================================Code======================================================================================================####
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    #插入数据
    spark.sql(insert_sql)


main()
