#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_data_client_trade_detail_data_di.py
# Program Version       : V1.00
# Function Description  : ads Development Script
# Business Description  : sahm-No.27 report,Record the monthly penalty interest return to the user's customer interest return
# Parameter Description : 
# Execution Frequency   ：DAY
# Author                : Jacci.xie
# Create Date           : 2023-03-02
# Data Source           : dwd_sas_ast_customer_interest_log_di,dws_sas_pty_account_base_info_di,dwd_sas_agt_extended_interest_rate_di
# Log                   :
#**************************************************************************************************#CREATE EXTERNAL TABLE `ads.ads_dabs_client_trade_detail_data_di`(#  `init_date` string COMMENT '数据日期', #  `client_id` string COMMENT '客户账户', #  `fund_account` string COMMENT '资金账户', #  `money_type` string COMMENT '币种', #  `exchange_type` string COMMENT '交易市场', #  `trade_date` string COMMENT '交易日期', #  `entrust_way` string COMMENT '委托方式', #  `entrust_bs` string COMMENT '买卖方向', 
# CREATE EXTERNAL TABLE sahm_ads.ads_sa_data_client_trade_detail_data_di (
# `init_date` string COMMENT '数据日期', 
# `member_id` string COMMENT '用户id', 
# `client_id` string COMMENT '客户账户', 
# `fund_account` string COMMENT '资金账户', 
# `money_type` string COMMENT '币种', 
# `exchange_type` string COMMENT '交易市场',
# `sahm_no`   string COMMENT 'sahm_id', 
# `trade_date` string COMMENT '交易日期', 
# `entrust_way` string COMMENT '委托方式', 
# `entrust_bs` string COMMENT '买卖方向', 
# `stock_code` string COMMENT '股票代码', 
# `security_code` string COMMENT '股票代码2', 
# `stock_name` string COMMENT '股票名称', 
# `stock_name_en` string COMMENT '股票名称英文',
# `stock_name_short` string COMMENT '股票名称简称,也称交易名称',
# `stock_type` string COMMENT '股票类型/品种', 
# `stock_plate` string COMMENT '股票所属板块', 
# `deri_stock_code` string COMMENT '衍生品或期权对标正股', 
# `contract_size` bigint COMMENT '期权合约张数', 
# `trade_balance` decimal(32,9) COMMENT '交易金额', 
# `trade_amount` decimal(32,9) COMMENT '交易股数', 
# `trade_cnt` bigint COMMENT '交易笔数', 
# `session_type` bigint COMMENT '是否暗盘交易', 
# `fare0` decimal(32,9) COMMENT '佣金', 
# `fare1` decimal(32,9) COMMENT '印花税', 
# `fare2` decimal(32,9) COMMENT '交易费', 
# `fare3` decimal(32,9) COMMENT '交易征费', 
# `fare4` decimal(32,9) COMMENT '待用1', 
# `fare5` decimal(32,9) COMMENT '待用2', 
# `fare6` decimal(32,9) COMMENT '待用3', 
# `fare7` decimal(32,9) COMMENT '待用4', 
# `fare8` decimal(32,9) COMMENT '待用5', 
# `fare9` decimal(32,9) COMMENT '待用6', 
# `fare10` decimal(32,9) COMMENT '待用6', 
# `farex` decimal(32,9) COMMENT '结算费', 
# `status` int COMMENT '状态', 
# created_by  string  comment'创建人',
# updated_by  string  comment'更新人',
# created_time  timestamp  comment'创建时间',
# updated_time  timestamp  comment'更新时间')
# PARTITIONED BY ( 
#  `ds` string)
#ROW FORMAT SERDE 
#  'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe' 
#STORED AS INPUTFORMAT 
#  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat' 
#OUTPUTFORMAT 
#  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
#LOCATION
#   's3a://sa-hs-onedata-feature/batch/sahm_ads/ads_sa_data_client_trade_detail_data_di';


from pyspark.sql import SparkSession
import sys
import datetime

def main():
####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("ads_sa_data_client_trade_detail_data_di").enableHiveSupport().getOrCreate()

####====================================================================== Parameter =====================================================================================####
  
#defined variable  
    last_date = str(sys.argv[1])
    target_table = 'ads_sa_data_client_trade_detail_data_di' 
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim'
    t_client_trade_success_detail = 'dws_sas_trd_client_trade_success_detail_di'
    t_stock_basic_inf = 'dim_sa_pub_stock_basic_inf_df'
    t_dws_sas_pty_user_inf = 'dws_sas_pty_user_info_df'
    t_dim_trade_date = 'dim_sa_pub_trade_date_df'

#Query variable
    last_trade_date = spark.sql(f"select max(trade_date) as trade_date from {dim}.{t_dim_trade_date} where trade_date < '{last_date}' and sa_trade_status <> 0 ").collect()[0].trade_date


####=========================================================================SQL==========================================================================================####  
   
    # Get period debit data
    # Summarize first the summation of the amount owed by the same customer with the same fund account on the same day in different markets with the same currency and the same arrears
    # Then group and sort according to the same customer, the same fund account, the same currency, the same arrears amount
    # Then calculate the start date after each group, and finally perform group statistics according to the start date after this group
    # On the same day, unify the summary of arrears of the same fund account and the same currency for the same customer
    sql = f"""
    select
         t1.init_date
        ,t1.member_id 
        ,t1.client_id
        ,t1.fund_account
        ,t1.money_type
        ,t1.exchange_type
        ,t3.hs_no as sahm_no
        ,t1.trade_date
        ,t1.entrust_way
        ,t1.entrust_bs
        ,t1.stock_code
        ,t2.security_code
        ,t2.stock_name
        ,t2.stock_name_en
        ,t2.short_name as stock_name_short
        ,t1.stock_type
        ,t2.stock_plate
        ,t2.linked_stock
        ,t2.contract_size
        ,t1.trade_balance
        ,t1.trade_amount
        ,t1.trade_cnt
        ,case when t1.trade_platform<>2 then 0 else trade_platform end as session_type
        ,t1.fare0
        ,t1.fare1
        ,t1.fare2
        ,t1.fare3
        ,t1.fare4
        ,t1.fare5
        ,t1.fare6
        ,t1.fare7
        ,t1.fare8
        ,t1.fare9
        ,NULL as fare10
        ,t1.farex
        ,t1.status
        ,'system' as created_by
        ,'system' as updated_by
        ,current_timestamp
        ,current_timestamp
        ,t1.product_type
        ,t1.init_date as ds
     from (
        SELECT member_id,
               client_id,
               fund_account,
               exchange_type,
               money_type,
               stock_code,
               security_code,
               stock_name,
               stock_type,
               trade_date,
               entrust_bs,
               balance_log_date as init_date,
               entrust_way,
               trade_platform,
               status,
               product_type,
              --  sequence_no AS trade_view_id,
               sum(balance) as trade_balance,
               sum(total_quantity) as trade_amount,
               sum(fare0) as fare0,
               sum(fare1) as fare1,
               sum(fare2) as fare2,
               sum(fare3) as fare3,
               sum(fare4) as fare4,
               sum(fare5) as fare5,
               sum(fare6) as fare6,
               sum(fare7) as fare7,
               sum(fare8) as fare8,
               sum(fare9) as fare9,
               sum(farex) as farex,
               sum(entrust_cnt) as trade_cnt
          FROM {dws}.{t_client_trade_success_detail}
          WHERE ds in ('{last_trade_date}','{last_date}') 
          and status<>'-99'
          and 
          (
            security_type<>8192
            or (
                security_type=8192 
                and FLAG_BIT & (2+4+8) = 0
            ) 
          )
          group by member_id,
              client_id,
              fund_account,
              exchange_type,
              money_type,
              stock_code,
              security_code,
              stock_name,
              stock_type,
              trade_date,
              entrust_bs,
              balance_log_date,
              entrust_way,
              trade_platform,
              status,
              product_type
          )t1
        left join 
        (select 
             stock_code
            ,exchange_type
            ,security_code
            ,stock_type
            ,stock_name
            ,stock_name_en
            ,short_name
            ,stock_plate
            ,linked_stock
            ,contract_size
            ,ds
        from {dim}.{t_stock_basic_inf} 
        where ds in ('{last_trade_date}','{last_date}')
        )t2
        on t1.stock_code=t2.stock_code and t1.exchange_type = t2.exchange_type and t1.init_date = t2.ds
        left join {dws}.{t_dws_sas_pty_user_inf} t3 on t1.member_id = t3.member_id
        ;
	"""
  
####==========================================================================Code===========================================================================================####

    # Create temporary view  
    #spark.sql(tmp_client_trade_inf).createOrReplaceTempView("tmp_client_trade_inf")

    # Load partition data
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    #spark.sql(sql)
    spark.sql(f"insert overwrite table {ads}.{target_table} partition(ds)"
              + "\n"
              + sql)
              
if __name__ == '__main__':
    main()



