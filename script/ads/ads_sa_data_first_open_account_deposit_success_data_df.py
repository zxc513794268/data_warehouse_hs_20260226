#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_data_first_open_account_deposit_success_data_df.py
# Program Version       : V1.00
# Function Description  : ads
# Business Description  : sahm_first_open_account_deposit_success
# Parameter Description :
# Execution Frequency   : day
# Author                : kaden.yang
# Create Date           : 2023/8/16
# Data Source           : 
# Log                   :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession

def main():
    ####===================================================================Environment=======================================================================================####

    spark = SparkSession.builder.appName(
        "ads_sa_data_first_open_account_deposit_success_data_df").enableHiveSupport().getOrCreate()

    ####====================================================================== Parameter ===================================================================================================####

    # User-defined  variable
    last_date = sys.argv[1]
    ads = "sahm_ads"
    dws = "sahm_dws"

    target_table = "ads_sa_data_first_open_account_deposit_success_data_df"

    dws_sas_pub_user_first_data_df = 'dws_sas_pub_user_first_data_df'

    insert_sql = f'''
    insert overwrite table {ads}.{target_table}
    select
        '{last_date}' as init_date,
        member_id,
        reg_date,
        reg_time,
        login_date,
        login_time,
        open_date,
        open_time,
        deposit_date,
        deposit_balance,
        status
    from {dws}.{dws_sas_pub_user_first_data_df}
    '''

    # Load partition data
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")

    spark.sql(insert_sql)

if __name__ == '__main__':
    main()
