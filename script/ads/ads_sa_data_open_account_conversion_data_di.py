#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_data_open_account_conversion_data_di.py
# Program Version       : V1.00
# Function Description  : ads
# Business Description  : sahm_open_account_conversion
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
        "ads_sa_data_open_account_conversion_data_di").enableHiveSupport().getOrCreate()

    ####====================================================================== Parameter ===================================================================================================####

    # User-defined  variable
    last_date = sys.argv[1]

    dws = "sahm_dws"
    dim = "sahm_dim"
    ads = "sahm_ads"
    dwd = "sahm_dwd"

    target_table = "ads_sa_data_open_account_conversion_data_di"

    dws_sas_pub_user_first_data_df = 'dws_sas_pub_user_first_data_df'
    dwd_sas_trd_sensor_appstart_data_df = 'dwd_sas_trd_sensor_appstart_data_df'

    dwd_sas_pty_member_df = "dwd_sas_pty_member_df"
    dwd_sas_trd_member_oper_log_di = "dwd_sas_trd_member_oper_log_di"
    dws_sas_pub_user_first_data_df = "dws_sas_pub_user_first_data_df"
    dwd_sas_acc_account_apply_log_di = "dwd_sas_acc_account_apply_log_di"
    dwd_sas_agt_account_apply_df = "dwd_sas_agt_account_apply_df"
    dwd_sas_agt_member_money_deposit_df = "dwd_sas_agt_member_money_deposit_df"

    tmp_ads_sa_data_huoke = f'''
        select
            member_id,
            reg_date,
            open_date,
            first_deposit_date,
            first_trans_date,
    '''


    # Count the number of registered users who have not activated their accounts on the app.
    tmp_app_register_login_not_open_account = f'''
        select 
            count(distinct distinct_id)
        from {dwd}.{dwd_sas_trd_sensor_appstart_data_df}
        where is_login = 1
        and is_first_day = 1
        and is_open_account = 0
        and ds = '{last_date}'
    '''

    # Count the number of users who have visited the open account homepage.
    tmp_app_open_account_page_view = f'''
        select
            count(distinct distinct_id)
        from {dwd}.{dwd_sas_trd_sensor_appstart_data_df}
        where is_login = 1
        and is_first_day = 1
        and event = 'sa_accountopen_page_view'
        and is_open_account = 0
        and ds = '{last_date}'
    '''

    # Count the number of users who have entered the open account process.
    tmp_app_enter_open_account_process = f'''
        select
            count(distinct distinct_id)
        from {dwd}.{dwd_sas_trd_sensor_appstart_data_df}
        where is_login = 1
        and is_first_day = 1
        and event in ('sa_accountopeningagreement_page_view','sa_marginaccount_page_view','sa_idcard_page_click','sa_basicinformation_page_view','sa_contact_information-page_view','sa_working_page_view','sa_financial_page_view','sa_investmentexperience1_page_view','sa_investmentexperience2_page_view','sa_bankcard_page_view','sa_personalstatement_page_view','sa_signing_page_view')
        and is_open_account = 0
        and ds = '{last_date}'
    '''

    # Count the number of users who have submitted the open account.
    tmp_app_submit_open_account = f'''
        select
            count(distinct a.member_id) as sumbit_open_account_num
        from(
            select
                t2.member_id,
                MAX(if(t1.code = 1900,1,0)) as open_submit_status
            from
            (
                select
                    apply_id,
                    code
                from {dwd}.{dwd_sas_acc_account_apply_log_di}
                where ds = '{last_date}'
            ) t1
            inner join
            (
                select
                    id,
                    member_id
                from {dwd}.{dwd_sas_agt_account_apply_df}
            ) t2
            on t1.apply_id = t2.id
            group by t2.member_id
        ) a
        where a.open_submit_status = 1
    '''




    # Load partition data
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")


if __name__ == '__main__':
    main()
