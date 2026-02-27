#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_bss_report_option_exercise_di.py
# Program Version       : V1.00
# Function Description  : ads_script
# Business Description  : sahm_report_no.95
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : byron.wu
# Create Date           : 2023-10-23
# Data Source           : dwd_sas_ast_us_option_exercise_record_di,dws_sas_var_stock_price_inf_di,dws_sas_pty_account_base_info_di
# Log                   :
#**************************************************************************************************
from pyspark.sql import SparkSession
from pyspark import StorageLevel
from pyspark.sql.functions import *
import sys
import datetime



def main():
####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("ads_sa_bss_report_option_exercise_di").enableHiveSupport().getOrCreate()



####====================================================================== Parameter ===================================================================================================####
#User-defined  variable
    start_date = sys.argv[1]
    target_table = 'ads_sa_bss_report_option_exercise_di'
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim'
    end_date = str(sys.argv[2]) if len(sys.argv) > 2  else start_date
    dwd_sas_ast_us_option_exercise_record_di = 'dwd_sas_ast_us_option_exercise_record_di'
    dws_sas_pty_account_base_info_di = 'dws_sas_pty_account_base_info_di'
    dws_sas_var_stock_price_inf_di = 'dws_sas_var_stock_price_inf_di'
    dwd_sas_var_us_option_info_di = 'dwd_sas_var_us_option_info_di'
    dws_sas_trd_client_trade_success_detail_di = 'dws_sas_trd_client_trade_success_detail_di'
    SETTLE_US_OPTION_EXERCISE_RECORD = 501045

    print("跑数区间 FROM" + f"  start_date:{start_date}" + f"  To endDate:{end_date}")
####=========================================================================SQL======================================================================================================####
    #执行语句
    insert_sql = f"""
    insert overwrite table {ads}.{target_table} partition(ds)
    select
        t.ds as business_date -- 同to_date(create_time)
        ,case t.transaction_type
            when 1 then 'Exercises'
            when 2 then 'Assignments'
            when 4 then 'Expirations'
            else ''     END       as report_type  -- 期权类型
        ,t.asset_owner_id as account_owner_id
        ,t.account_asset_id AS asset_account_id
        ,t.id as exercise_id
        ,concat(t.asset_owner_id,'-',substr(t.account_asset_id,2)) as client_code
        ,nvl(t1.org_flag,0) as org_flag
        ,t1.english_name as client_name
        ,t1.account_owner_status
        ,t1.money_account_status
        ,t.exchange_type as market
        ,t.trade_platform
        ,t.currency                             as money_type
        ,t.stock_code
        ,t.stock_name
        ,case when t.stock_type<>ROUND(POW(2, 13)) then 'STOCK'
            WHEN t.product_type=1 THEN 'STOCK OPTION'
            WHEN t.product_type=2 THEN 'INDEX OPTION'
            ELSE '' end
        ,t.trade_date
        ,case t.option_type
            when 1 then 'CALL'
            when 2 then 'PUT'
            else '' end        as option_type
        ,t.product_type
        ,case
            when t.transaction_type=1 and t.stock_type = ROUND(POW(2, 13))  then 'Exercises'
            when t.transaction_type=1 and t.stock_type != ROUND(POW(2, 13)) and t.exercise_side in (2,4) then 'Sell'
            when t.transaction_type=1 and t.stock_type != ROUND(POW(2, 13)) and t.exercise_side in (1,3) then 'Buy'
            when t.transaction_type=1 and t.stock_type != ROUND(POW(2, 13)) then 'Other'
            when t.transaction_type=2 and t.stock_type = ROUND(POW(2, 13))  then 'Assignments'
            when t.transaction_type=2 and t.stock_type != ROUND(POW(2, 13)) and t.exercise_side in (2,4) then 'Sell'
            when t.transaction_type=2 and t.stock_type != ROUND(POW(2, 13)) and t.exercise_side in (1,3) then 'Buy'
            when t.transaction_type=2 and t.stock_type != ROUND(POW(2, 13)) then 'Other'
            when t.transaction_type=4  then 'Expirations'
            end  as transaction_type
        ,t.exercise_side
        ,t.expiry_date
        ,t.actual_date
        ,t.strike_price
        ,t.quantity as trade_quantity
        ,t.trade_price
        ,nvl(t2.last_price,0)  as close_price
        ,nvl(t3.fare0,0)       as commission
        ,t.from_source_type
        ,t.from_source_id
        ,t.from_source_sub_id
        ,t.contract_size
        ,t.underlying
        ,t.delivery_security_code
        ,t.delivery_quantity
        ,t.actual_strike_price
        ,case when t.stock_type<>ROUND(POW(2, 13)) then ''
                when t4.exercise_type=1 then 'America options'
                when t4.exercise_type=2 then 'European options'
                else '' end as exercise_type
        ,case when t.stock_type<>ROUND(POW(2, 13)) then ''
                when t4.settlement_type=1 then 'Cash Delivery'
                when t4.settlement_type=2 then 'Physical Delivery'
                when t4.settlement_type=3 then 'Mixed Delivery'
                else '' end as delivery_type
        ,case when t.settlement_date_type=1 then 'am'
                when t.settlement_date_type=2 then 'pm' 
                else '' end as settlement_date_type
        ,coalesce(t.delivery_amount,0)     as delivery_amount
        ,coalesce(t.delivery_fee,0)        as delivery_fee
        ,coalesce(t.delivery_fee_vat,0)    as delivery_fee_vat
        ,'system' as created_by
        ,'system' as updated_by
        ,now() as created_time
        ,now() as updated_time
        ,t.ds
    FROM {dwd}.{dwd_sas_ast_us_option_exercise_record_di} t
    left join
    (
        select
            account_owner_id
            ,fund_account
            ,english_name
            ,org_flag
            ,owner_status as account_owner_status
            ,money_account_status
            ,ds
        from {dws}.{dws_sas_pty_account_base_info_di}
        where ds >= '{start_date}' and ds <= '{end_date}'
    ) t1 on t.ds=t1.ds and t.asset_owner_id = t1.account_owner_id 
    and substr(t.account_asset_id,2) = t1.fund_account
     left join
     (
        select
            stock_code
            ,last_price
            ,ds
        from {dws}.{dws_sas_var_stock_price_inf_di}
        where ds >= '{start_date}' and ds <= '{end_date}'
     ) t2 on t.ds=t2.ds and t.stock_code=t2.stock_code
     left join
     (
        select
            account_owner_id
            ,asset_account_id
            ,stock_code
            ,from_source_id
            ,from_source_type
            ,fare0
            ,ds
        from {dws}.{dws_sas_trd_client_trade_success_detail_di}
        where ds >= '{start_date}' and ds <= '{end_date}'
     ) t3 on t.ds=t3.ds and t.asset_owner_id=t3.account_owner_id and t.account_asset_id=t3.asset_account_id  
     and t.id=t3.from_source_id and t3.from_source_type={SETTLE_US_OPTION_EXERCISE_RECORD}
    LEFT JOIN 
    (
        SELECT
            option_symbol as stock_code
            ,settlement_type
            ,exercise_type
            ,ds
        FROM {dwd}.{dwd_sas_var_us_option_info_di}
        where ds >= '{start_date}' and ds <= '{end_date}'
        and delete_flag=0
    ) t4
    on t.ds=t4.ds and t.stock_code=t4.stock_code
    where t.ds >= '{start_date}' and t.ds <= '{end_date}' and t.status<>-99
    """

####==========================================================================Code========================================================================================================####

    # Create temporary view
    # Load partition data
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()


