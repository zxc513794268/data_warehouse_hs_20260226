#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# Program Name          : dws_sas_trd_client_equity_action_di.py
# Program Version       : V1.00
# Function Description  : dws Development Script
# Business Description  : Corporate action
# Parameter Description : 
# Execution Frequency   ：DAY
# Author                : Jacci.xie
# Create Date           : 2023-03-02
# Data Source           : dwd_sas_ast_customer_equity_di,dwd_sas_agt_equity_action_plan_di
# Log                   :
#**************************************************************************************************

# CREATE EXTERNAL TABLE sahm_dws.dws_sas_trd_client_equity_action_di (
# account_owner_id  string	comment  'BSS证券账号'
# ,client_id	string	comment  '证券账号'
# ,fund_account	string	comment  '资金账号'
# ,exchange_type	string	comment  '市场(k,t,v,p)'
# ,dividend_money_type	string	comment  '币种 USD  HKD'
# ,register_date  string	comment  '登记日期'
# ,settle_date  string	comment  '生效日期'
# ,stock_id  string	comment  '股票id'
# ,stock_code	string	comment  '股票代码'
# ,stock_name	string	comment  '股票名称'
# ,equity_type	string	comment  '方案类型'
# ,register_share	decimal(32,9)	comment  '登记数量'
# ,dividend_share	decimal(32,9)	comment  '红股数量'
# ,zero_dividend_money	decimal(32,9)	comment  '碎股股息'
# ,collection_fee	decimal(32,9)	comment  '代收费'
# ,transfer_fee	decimal(32,9)	comment  '过户费'
# ,handling_fee	decimal(32,9)	comment  '手续费'
# ,us_fee	decimal(32,9)	comment  '美国税费'
# ,other_fee	decimal(32,9)	comment  '其他费用'
# ,dividend_money	decimal(32,9)	comment  '红利金额'
# ,fee_money_type  string	comment  '红利金额币种'  -- 费用币种
# ,features  string	comment  '备注说明'
# ,expected_distribution_date	string	comment  '预计派发日期'
# ,equity_plan_id   string	comment  '方案id'
# ,status  string	comment  '状态'
# ,created_by  string  comment'创建人'
# ,updated_by  string  comment'更新人'
# ,created_time  timestamp  comment'创建时间'
# ,updated_time  timestamp  comment'更新时间'
# )
# COMMENT '公司行动表'
# PARTITIONED BY ( 
#   `ds` string)
# ROW FORMAT SERDE 
#   'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe' 
# STORED AS INPUTFORMAT 
#   'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat' 
# OUTPUTFORMAT 
#   'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
# LOCATION
#   's3://tickrs-hs-onedata-feature/batch/sahm_dws/dws_sas_trd_client_equity_action_di';

from pyspark.sql import SparkSession
import sys
import datetime

def main():
####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("dws_sas_trd_client_equity_action_di").enableHiveSupport().getOrCreate()

####====================================================================== Parameter =====================================================================================####
  
#defined variable 
    last_date = str(sys.argv[1])
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    dim = 'sahm_dim'
    target_table = 'dws_sas_trd_client_equity_action_di'  
    t_dwd_customer_equity = 'dwd_sas_ast_customer_equity_di'    # Full backup, which needs to be backed up after daily liquidation
    t_dwd_equity_action_plan = 'dwd_sas_agt_equity_action_plan_di'    # Need to clean up the backup 

#Query variable
    # us_rate = spark.read.table("dim.dim_settle_exchange_rate")\
    #     .where(f"balance_log_date = '{last_date}' and exchange_rate_type = 2 and origin_money_type = 'USD' and dest_money_type = 'HKD' and calculate_method = 0 and dest_money_type = 'HKD'")\
    #     .select("rate").rdd.max()[0]
 
  
####=========================================================================SQL==========================================================================================####  

    tmp_customer_equity = f"""
	select distinct a.account_owner_id,
           a.client_id ,
       	   a.account_asset_id as fund_account,
       	   a.exchange_type as exchange_type,
       	   a.dividend_currency as dividend_money_type,   -- 红利币种
       	   a.register_date, -- 登记日
           a.settle_date,  -- 生效日期
           a.stock_id,
       	   a.stock_code,
           a.stock_name,
       	   a.equity_type, -- 权益类型
       	   a.register_share,  -- 登记数量
       	   a.dividend_share,  -- 派发股数
       	   a.zero_dividend_money, -- 碎股股息
       	   a.collection_fee, -- 代收费
           a.transfer_fee,  -- 过户费
           a.handling_fee, -- 手续费
           a.us_fee, -- 美国税费
           a.other_fee, -- 其他费
       	   a.dividend_money,    -- 红利金额
       	   b.fee_currency as fee_money_type,   -- 费用币种  fee_type
       	   b.features,
       	   a.settle_date as expected_distribution_date,
           a.equity_plan_id,
           a.status,
       	   'system' as created_by,
           'system' as updated_by,
           current_timestamp() as created_time,
           current_timestamp() as updated_time,
		   '{last_date}' as ds
      from  {dwd}.{t_dwd_customer_equity}  a 
      left join {dwd}.{t_dwd_equity_action_plan} b on a.equity_plan_id = b.id and b.ds = '{last_date}'
      where a.status <> -99
        and a.ds = '{last_date}'
     ;
    """

####==========================================================================Code===========================================================================================####

    # Create temporary view  
    #spark.sql(tmp_customer_equity).createOrReplaceTempView("tmp_customer_equity")

    # Load partition data
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql(f"insert overwrite table {dws}.{target_table} partition(ds)"
              + "\n"
              + tmp_customer_equity)

if __name__ == '__main__':
    main()