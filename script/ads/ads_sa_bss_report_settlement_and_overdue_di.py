#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_bss_report_settlement_and_overdue_di.py
# Program Version       : V1.00
# Function Description  : ads_script
# Business Description  : sahm_report_no.201
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : byron.wu
# Create Date           : 2023-11-08
# Data Source           :
# Log                   :
#**************************************************************************************************
from pyspark.sql import SparkSession
from pyspark import StorageLevel
from pyspark.sql.functions import *
import sys
import datetime



def main():
####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("ads_sa_bss_report_settlement_and_overdue_di").enableHiveSupport().getOrCreate()



####====================================================================== Parameter ===================================================================================================####
#User-defined  variable
    start_date = sys.argv[1]
    target_table = 'ads_sa_bss_report_settlement_and_overdue_di'
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim'

    dws_sas_trd_settlement_trade_detail_di = 'dws_sas_trd_settlement_trade_detail_di'


    dim_sa_pub_trade_date_df = 'dim_sa_pub_trade_date_df'
    #report_type有以下类型
    #overdue
    type1 = 1
    #settlement of overdue
    type2 = 2
    #Cancel or Void
    type4 = 4
    #获取沙股前2个交易日日期
    date_range=spark.sql(f"""select  trade_date
        from {dim}.{dim_sa_pub_trade_date_df}
        where trade_date< '{start_date}'
        and sa_trade_status <> '0'
        order by trade_date desc
        limit 2
        """).rdd.flatMap(lambda x: x).collect()
####=========================================================================SQL======================================================================================================####

    if len(date_range)==2  :
        last_two_date = date_range[1]
        last_date = date_range[0]
    elif len(date_range)==1 :
        last_two_date=last_date = date_range[0]
    else:
        last_two_date=last_date=start_date
    for i in (start_date,last_date):
        in_date = i

        #执行语句
        insert_sql = f"""
        insert overwrite table {ads}.{target_table} partition(ds)
        select
            '{in_date}' as business_date
            ,case when a.trade_type = 1 then "trade" else "nonTrade" end as trade_type
            ,a.account_owner_id
            ,a.asset_account_id
            ,a.fund_account
            ,concat(a.account_owner_id,'-',a.fund_account) as client_code
            ,a.sequence_no
            ,a.bss_success_id
            ,a.dvp_sequence_number
            ,a.id as settlement_code
            ,nvl(replace(a.trade_date,"-",""),0) as trade_date
            ,nvl(replace(a.intent_settlement_date,"-",""),0) as intent_settlement_date
            ,if(a.settlement_status in (1,6) and a.settlement_date=a.balance_log_date,nvl(replace(a.settlement_date,"-",""),0),0)   as actual_settlement_date
            ,if(a.settlement_status in (3,5),nvl(replace(a.settlement_date,"-",""),0),0)          as actual_cancellation_date
            ,case
                when a.balance_log_date>=a.intent_settlement_date and a.settlement_status = 4 and a.party_settle_quantity=0 then {type1}
                when a.balance_log_date>a.intent_settlement_date  and a.settlement_status = 1 then {type2}
                when a.balance_log_date=a.intent_settlement_date and a.settlement_status = 6  then {type1}
                when a.balance_log_date>a.intent_settlement_date and a.settlement_status = 6 and a.settlement_date<>a.balance_log_date then {type1}
                when a.balance_log_date>a.intent_settlement_date and a.settlement_status = 6 and a.settlement_date=a.balance_log_date then {type1}+{type2}
                when a.settlement_status in (3,5)  then {type4}
                else 0 end as report_type
            ,a.settlement_status
            ,a.money_type
            ,a.stock_code
            ,case
                when a.entrust_bs in (1,3) then 'B'
                when a.entrust_bs in (2,4) then 'S'
             end as entrust_bs
            ,a.quantity                           as original_settlement_quantity
            ,a.amount                             as original_settlement_amount
            ,a.net_amount                         as original_settlement_net_amount
            ,a.quantity                           as estimated_settlement_quantity
            ,a.amount                             as estimated_settlement_amount
            ,a.net_amount                         as estimated_settlement_net_amount
            ,case
                when a.settlement_status in (1,6) then a.current_settle_quantity
                when a.settlement_status in (3,5) then a.quantity-a.party_settle_quantity
                else 0 end                      as actual_settlement_quantity       -- 实际交收数量/取消数量
            ,case
                when a.settlement_status in (1,6) then a.current_settle_amount
                when a.settlement_status in (3,5) then a.amount-a.settle_amount
                else 0 end                      as actual_settlement_amount         -- 实际交收金额(含费用)/取消金额(含费用)
            ,case
                when a.settlement_status in (1,6) then a.current_settle_net_amount
                when a.settlement_status in (3,5) then a.net_amount-a.settle_net_amount
                else 0 end                      as actual_settlement_net_amount     -- 实际交收金额(含费用)/取消金额(含费用)
            ,a.quantity-a.party_settle_quantity     as unsettled_quantity
            ,a.amount-a.settle_amount               as unsettled_amount
            ,a.net_amount-a.settle_net_amount       as unsettled_net_amount
            ,a.party_settle_quantity              as total_settle_quantity
            ,a.settle_amount                      as total_settle_amount
            ,a.settle_net_amount                  as total_settle_net_amount
            ,a.settle_fee_amount                  as total_settle_fee_amount
            ,a.fare0
            ,a.fare1
            ,a.fare2
            ,a.fare3
            ,a.fare4
            ,a.fare5
            ,a.fare6
            ,a.fare7
            ,a.fare8
            ,a.fare9
            ,a.farex
            ,a.farey
            ,'system' as created_by
            ,'system' as updated_by
            ,now() as created_time
            ,now() as updated_time
            ,'{in_date}' as ds
        FROM {dws}.{dws_sas_trd_settlement_trade_detail_di} a
        where  a.ds = '{in_date}'  and a.trade_type<=2 and ( a.settlement_status in (3,5) and a.settlement_date=a.balance_log_date or a.settlement_status in (1,4,6))
        union all
        /* 处理成交纠正代交收数据问题 */
        select
            distinct
            '{in_date}' as business_date
            ,case when trade_type = 1 then "trade" else "nonTrade" end as trade_type
            ,account_owner_id
            ,asset_account_id
            ,fund_account
            ,concat(account_owner_id,'-',fund_account) as client_code
            ,sequence_no
            ,bss_success_id
            ,dvp_sequence_number
            ,id as settlement_code
            ,nvl(replace(trade_date,"-",""),0) as trade_date
            ,nvl(replace(intent_settlement_date,"-",""),0) as intent_settlement_date
            ,if(settlement_status in (1,6),replace(settlement_date,"-",""),0)   as actual_settlement_date
            ,if(settlement_status in (3,5),replace(settlement_date,"-",""),0)   as actual_cancellation_date
            ,case
                when balance_log_date>=intent_settlement_date and settlement_status = 2  then 1
                else 0 end as report_type
            ,settlement_status
            ,money_type
            ,stock_code
            ,case
                when entrust_bs in (1,3) then 'B'
                when entrust_bs in (2,4) then 'S'
             end as entrust_bs
            ,quantity                           as original_settlement_quantity
            ,amount                             as original_settlement_amount
            ,net_amount                         as original_settlement_net_amount
            ,quantity                           as estimated_settlement_quantity
            ,amount                             as estimated_settlement_amount
            ,net_amount                         as estimated_settlement_net_amount
            ,0 as actual_settlement_quantity       -- 实际交收数量/取消数量
            ,0 as actual_settlement_amount         -- 实际交收金额(含费用)/取消金额(含费用)
            ,0 as actual_settlement_net_amount     -- 实际交收金额(含费用)/取消金额(含费用)
            ,quantity-party_settle_quantity     as unsettled_quantity
            ,amount-settle_amount               as unsettled_amount
            ,net_amount-settle_net_amount       as unsettled_net_amount
            ,party_settle_quantity              as total_settle_quantity
            ,settle_amount                      as total_settle_amount
            ,settle_net_amount                  as total_settle_net_amount
            ,settle_fee_amount                  as total_settle_fee_amount
            ,fare0
            ,fare1
            ,fare2
            ,fare3
            ,fare4
            ,fare5
            ,fare6
            ,fare7
            ,fare8
            ,fare9
            ,farex
            ,farey
            ,'system' as created_by
            ,'system' as updated_by
            ,now() as created_time
            ,now() as updated_time
            ,'{in_date}' as ds
        FROM {dws}.{dws_sas_trd_settlement_trade_detail_di}
        where  trade_date<='{in_date}' and settlement_status=2 and trade_type<=2
        and (ds = '{in_date}' or (ds='{start_date}' and get_json_object(features,"$.rectifyOrigId") is not null))
        """

####==========================================================================Code========================================================================================================####

        # Create temporary view
        # Load partition data
        spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
        spark.sql("set hive.exec.dynamic.partition = true")
        spark.sql(insert_sql)
    print("沙股成交矫正跑数日期为："+start_date+","+date_range[0])

if __name__ == '__main__':
    main()


