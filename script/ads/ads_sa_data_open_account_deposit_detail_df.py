#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_data_open_account_deposit_detail_df.py
# Program Version       : V1.00
# Function Description  : ads Development Script
# Business Description  :
# Parameter Description : 
# Execution Frequency   : DAY
# Author                : Kaden
# Create Date           : 2023-08-24
# Data Source           : dwd_sas_agt_member_money_deposit_df,dwd_sas_trd_sensors_event_data_di,dwd_sas_acc_account_apply_log_di,dwd_sas_agt_account_apply_df
# Log                   :
#**************************************************************************************************


from pyspark.sql import SparkSession
import sys

def main():
####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("ads_sa_data_open_account_deposit_detail_df").enableHiveSupport().getOrCreate()

####====================================================================== Parameter =====================================================================================####
  
#defined variable  
    last_date = str(sys.argv[1])
    target_table = 'ads_sa_data_open_account_deposit_detail_df'
    dwd = 'sahm_dwd'
    ads = 'sahm_ads'

    t_member_money_deposit = "dwd_sas_agt_member_money_deposit_df"

    t_sensors_event_data = "dwd_sas_trd_sensors_event_data_di"

    t_account_apply_log = "dwd_sas_acc_account_apply_log_di"

    t_account_apply = "dwd_sas_agt_account_apply_df"

    # define type: 1.open_account_page_view 2.open_submit 3.sponsor_deposit 4.enter_open_account_process
    tmp_open_account_page_view = f'''
        select
            distinct_id as member_id,
            1 as event_type,
            '{last_date}' as occur_date
        from {dwd}.{t_sensors_event_data}
        where (event_name = 'Acct_OpenAccount_PageView' or event_name = 'Acct_OpeningAccount_PageView')
        and is_login = 1
        and is_open_account = 0
        and ds = '{last_date}'
    '''

    tmp_open_submit= f'''
        select
            member_id,
            2 as event_type,
            '{last_date}' as occur_date
        from(
            select
                t2.member_id
            from
            (
                select
                    apply_id,
                    code
                from {dwd}.{t_account_apply_log}
                where ds = '{last_date}'
                and code = 1900
            ) t1
            inner join
            (
                select
                    id,
                    member_id
                from {dwd}.{t_account_apply}
            ) t2
            on t1.apply_id = t2.id
            group by t2.member_id
        ) a
    '''

    tmp_sponsor_deposit = f'''
        select
            member_id,
            3 as event_type,
            '{last_date}' as occur_date
        from {dwd}.{t_member_money_deposit}
        where substr(created_date, 1, 10) = '{last_date}'
    '''

    tmp_enter_open_account_process = f'''
        select
            distinct_id as member_id,
            4 as event_type,
            '{last_date}' as occur_date
        from {dwd}.{t_sensors_event_data}
        where (event_name = 'Acct_PrivacyPolicy_PageView' 
        or event_name = 'Acct_ChooseMarket_PageView'
        or event_name = 'Acct_VerifyIdentity_PageView'
        or event_name = 'Acct_NafathInfo_PageView'
        or event_name = 'Acct_BasicInfo_PageView'
        or event_name = 'Acct_ContactInfo_PageView'
        or event_name = 'Acct_EmployInfo_PageView'
        or event_name = 'Acct_FinancialInfo_PageView'
        or event_name = 'Acct_InvestInfo_PageView'
        or event_name = 'Acct_TradeInfo_PageView'
        or event_name = 'Acct_BankInfo_PageView'
        or event_name = 'Acct_Declaration_PageView'
        or event_name = 'Acct_Agreement_PageView'
        or event_name = 'Acct_Signature_PageView'
        )
        and is_login = 1
        and is_open_account = 0
        and ds = '{last_date}'
    '''

    tmp_combine_detail = f'''
        select
            member_id,
            event_type,
            occur_date
        from {ads}.{target_table}
        where ds = date_sub('{last_date}',1)
        UNION ALL
        select
            member_id,
            event_type,
            occur_date
        from open_account_page_view_tmp
        UNION ALL
        select
            member_id,
            event_type,
            occur_date
        from open_submit_tmp
        UNION ALL
        select
            member_id,
            event_type,
            occur_date
        from sponsor_deposit_tmp
        UNION ALL
        select
            member_id,
            event_type,
            occur_date
        from enter_open_account_process_tmp
    '''

    tmp_distinct_detail = f'''
        select 
            member_id,
            event_type,
            min(occur_date) as occur_date
        from combine_detail_tmp
        group by member_id,event_type
    '''

    insert_sql = f'''
    insert overwrite table {ads}.{target_table} partition(ds)
    select
        '{last_date}' as init_date,
        member_id,
        event_type,
        occur_date,
        '{last_date}' as ds
    from distinct_detail_tmp
    '''
  
####==========================================================================Code===========================================================================================####

    # Create temporary view
    spark.sql(tmp_open_account_page_view).createOrReplaceTempView("open_account_page_view_tmp")
    spark.sql(tmp_open_submit).createOrReplaceTempView("open_submit_tmp")
    spark.sql(tmp_sponsor_deposit).createOrReplaceTempView("sponsor_deposit_tmp")
    spark.sql(tmp_enter_open_account_process).createOrReplaceTempView("enter_open_account_process_tmp")
    spark.sql(tmp_combine_detail).createOrReplaceTempView("combine_detail_tmp")
    spark.sql(tmp_distinct_detail).createOrReplaceTempView("distinct_detail_tmp")

    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql(insert_sql)
              
if __name__ == '__main__':
    main()



