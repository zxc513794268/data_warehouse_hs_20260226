#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_bss_report_option_transaction_di.py
# Program Version       : V1.00
# Function Description  : ads_script
# Business Description  : sahm_report_no.95
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : byron.wu
# Create Date           : 2023-10-23
# Data Source           :dws_sas_trd_client_trade_success_detail_di,dws_sas_pty_account_base_info_di,dwd_sas_pty_adviser_di
#                        ,dwd_sas_pty_adviser_account_owner_di,dim_sa_pub_stock_basic_inf_df,dwd_sas_var_us_option_info_di
# Log                   :
#**************************************************************************************************
from pyspark.sql import SparkSession
from pyspark import StorageLevel
from pyspark.sql.functions import *
import sys
import datetime



def main():
####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("ads_sa_bss_report_option_transaction_di").enableHiveSupport().getOrCreate()



####====================================================================== Parameter ===================================================================================================####
#User-defined  variable
    start_date = sys.argv[1]
    end_date = str(sys.argv[2]) if len(sys.argv) > 2 else start_date
    target_table = 'ads_sa_bss_report_option_transaction_di'
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim'

    dws_sas_trd_client_trade_success_detail_di = 'dws_sas_trd_client_trade_success_detail_di'
    dws_sas_pty_account_base_info_di = 'dws_sas_pty_account_base_info_di'
    dwd_sas_pty_adviser_di = 'dwd_sas_pty_adviser_di'
    dwd_sas_pty_adviser_account_owner_di = 'dwd_sas_pty_adviser_account_owner_di'
    dim_sa_pub_stock_basic_inf_df = 'dim_sa_pub_stock_basic_inf_df'
    dwd_sas_var_us_option_info_di = 'dwd_sas_var_us_option_info_di'

    print("跑数区间 FROM" + f"start_date:{start_date}" + f"  To endDate:{end_date}")
####=========================================================================SQL======================================================================================================####
    #执行语句
    insert_sql = f"""
    insert overwrite table {ads}.{target_table} partition(ds)
    select
        t.balance_log_date
        ,t.trade_date
        ,t.account_owner_id
        ,t.asset_account_id
        ,t1.org_flag
        ,t1.account_owner_status
        ,t1.money_account_status
        ,replace(t.date_back_stk,'-','')    as settlement_date
        ,nvl(t2.ae_code,1000) as ae_code
        ,case
            when t1.settle_category = 1 then 'COMMON'
            when t1.settle_category = 2 then 'DVP'
            when t1.settle_category = 3 then 'ESCROW'
            else 'NO_SETUP' end as settlement_type
        ,concat(t.account_owner_id,'-',t.fund_account) as client_code
        ,t1.english_name as client_name
        ,t.sequence_no as ref_no
        ,CASE        
            WHEN t.trade_platform = 1  THEN 'HKEX'
            WHEN t.trade_platform = 2  THEN 'PHILLIP'
            WHEN t.trade_platform = 5 THEN 'IB'
            WHEN t.trade_platform = 6 THEN 'VT'
            WHEN t.trade_platform = 7 THEN 'LEK'
            WHEN t.trade_platform = 8 THEN 'ZV'
            WHEN t.trade_platform = 9 THEN 'DMA'
            WHEN t.trade_platform = 10 THEN 'BOOM'
            WHEN t.trade_platform = 11 THEN 'VOLANT'
            WHEN t.trade_platform = 12 THEN 'TDWUL'    
            WHEN t.trade_platform = 13 THEN 'SUCCESSION'
            WHEN t.trade_platform = 14 THEN 'CS'
            WHEN t.trade_platform = 15 THEN 'VELOX'
            WHEN t.trade_platform = 16 THEN 'VCS'
            ELSE null END  as platform
        ,t.stock_code
        ,t3.linked_stock as comm_code
        ,case 
            when t4.option_type is not null then t4.option_type
            WHEN split(t.stock_code, '\\\\s+')[1] LIKE '%C%' THEN 'C'
            else 'P' end as option_type
        ,t.entrust_bs
        ,case
            when entrust_bs in (1,3) then 'Long'
            when entrust_bs in (2,4) then 'Short'
            else null end as long_short
        ,t.exchange_type
        ,t.money_type
        ,t.total_quantity
        ,t.average_price as trade_price
        ,t4.multiplier
        ,t4.strike_price
        ,replace(t3.expiry_date,'-','') as expiry_date
        ,t.balance as gloss_amount
        ,t.clear_balance as net_amount
        ,abs(t.balance-t.clear_balance) as total_cost
        ,t.ibond_interest
        ,t.fare0
        ,t.fare1
        ,t.fare2
        ,t.fare3
        ,t.fare4
        ,t.fare5
        ,t.fare6
        ,t.fare7
        ,t.fare8
        ,t.fare9
        ,t.farex
        ,t.farey
        ,'system' as created_by
        ,'system' as updated_by
        ,now() as created_time
        ,now() as updated_time
        ,product_type
        ,t.ds
    FROM {dws}.{dws_sas_trd_client_trade_success_detail_di} t
    left join
    (
        select
            ds
            ,account_owner_id
            ,fund_account
            ,english_name
            ,org_flag
            ,owner_status as account_owner_status
            ,money_account_status
            ,settle_category
        from {dws}.{dws_sas_pty_account_base_info_di}
        where ds >= '{start_date}' and ds<='{end_date}'
    ) t1 on t.ds=t1.ds and t.account_owner_id = t1.account_owner_id and t.fund_account = t1.fund_account 
    left join
    (
        select distinct
             a.ds
            ,a.account_owner_id
            ,a.adviser_id
            ,b.adviser_account as ae_code
            ,b.adviser_name
        from {dwd}.{dwd_sas_pty_adviser_account_owner_di} a
        join {dwd}.{dwd_sas_pty_adviser_di} b
        on a.adviser_id = b.id and a.ds=b.ds
        where a.ds >= '{start_date}' and a.ds<='{end_date}'
    ) t2 on t.account_owner_id = t2.account_owner_id and t.ds=t2.ds
    left join
     (
        select distinct
            ds
            ,stock_code
            ,security_code
            ,linked_stock
            ,expire_date as expiry_date
        from {dim}.{dim_sa_pub_stock_basic_inf_df}
        where ds >= '{start_date}' and ds<='{end_date}'
     ) t3 on t.stock_code = t3.stock_code and t.ds=t3.ds
     left join
     (
        select
            ds
            ,option_symbol as stock_code
            ,case when option_type=1 then 'C' WHEN option_type=2 then 'P' ELSE null end as option_type
            ,contract_size as multiplier
            ,strike_price
        from {dwd}.{dwd_sas_var_us_option_info_di}
        where ds >= '{start_date}' and ds<='{end_date}'
        and status=1
     ) t4 on t.stock_code = t4.stock_code and t3.ds=t4.ds
    where t.ds >= '{start_date}' and t.ds<='{end_date}' and t.exchange_type= 'P' and t.stock_type = 'OPTION'
    """

####==========================================================================Code========================================================================================================####

    # Create temporary view
    # Load partition data
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql(insert_sql)


main()


