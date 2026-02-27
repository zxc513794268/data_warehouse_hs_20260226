#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# Program Name          : dws_sas_trd_client_stock_jour_di.py
# Program Version       : V1.00
# Function Description  : dws Development Script
# Business Description  : Securities Change
# Parameter Description : 
# Execution Frequency   ：DAY
# Author                : Jacci.xie
# Create Date           : 2023-03-02
# Data Source           : dwd_sas_ast_stock_holding_log_di,dwd_sas_ast_us_holding_log_di,dwd_sas_trd_trade_view_for_app_di,dwd_sas_pub_report_include_biz_code_df,dim_sa_pub_stock_basic_inf_df
# Log                   :
#**************************************************************************************************
#CREATE EXTERNAL TABLE sahm_dws.dws_sas_trd_client_stock_jour_di (
# init_date string COMMENT  '数据日期'
#,occur_date string COMMENT  '发生日期'
#,trade_date STRING COMMENT  '交易日期'
#,settle_date STRING COMMENT  '结算日期'
#,account_owner_id STRING  COMMENT  '柜台客户id'
#,client_id STRING COMMENT  '客户号'
#,fund_account STRING COMMENT  '资金账号'
#,re_no STRING COMMENT  '流水号'
#,exchange_type string COMMENT  '市场(k,t,v,p)'
#,money_type string COMMENT  '币种'
#,transfer_biz_type string COMMENT  '业务标识'
#,transfer_biz_name  string COMMENT  '业务名称'
#,stock_code string COMMENT  '股票代码'
#,stock_name string COMMENT  '股票名称' 
#,stock_name_en string COMMENT  '股票英文名称' 
#,stock_name_local string COMMENT  '本地化股票名称(沙文\马文)' 
#,stock_type string COMMENT  '股票类型' 
#,from_source_id string COMMENT  '上游业务流水id' 
#,source string COMMENT'数据类型：交易，ipo，公司行动等'
#,occur_quantity decimal(32,9) COMMENT  '发生股数'
#,price  decimal(32,9) COMMENT  '价格'
#,occur_balance decimal(32,9) COMMENT  '发生金额'
#,bfo_inflated_share decimal(32,9) COMMENT '期初虚增数量'
#,end_inflated_share decimal(32,9) COMMENT '期末虚增数量'
#,chg_inflated_share    decimal(32,9) COMMENT '变化数量'
#,fee  decimal(32,9) COMMENT'相关费用'
#,trade_platform  string COMMENT  '交易平台'
#,business_desc string COMMENT  '业务标识描述'
#,other_biz_code string COMMENT  '业务标识细分'
#,tags string COMMENT'标签'
#,status  string COMMENT'状态'
#,created_by  string  COMMENT  '创建人'
#,updated_by  string  COMMENT  '更新人'
#,created_time  timestamp  COMMENT  '创建时间'
#,updated_time  timestamp  COMMENT  '更新时间'
#,login_id   string COMMENT'登录id'
#)COMMENT '结单-证券流水'
#PARTITIONED BY (
#  ds string)
#ROW FORMAT SERDE 
#  'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe' 
#STORED AS INPUTFORMAT 
#  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat' 
#OUTPUTFORMAT 
#  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
#LOCATION
#  's3://hsonedata-uat/batch/sahm_dws/dws_sas_trd_client_stock_jour_di';



from pyspark.sql import SparkSession
import sys
import datetime

def main():
####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("dws_sas_trd_client_stock_jour_di").enableHiveSupport().getOrCreate()

####====================================================================== Parameter =====================================================================================####
  
#defined variable  
    last_date = str(sys.argv[1])
    target_table = 'dws_sas_trd_client_stock_jour_di' 
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    dim = 'sahm_dim'  
    t_dwd_stock_holding_log = 'dwd_sas_ast_stock_holding_log_di' 
    t_dwd_us_stock_holding_log = 'dwd_sas_ast_us_holding_log_di'
    t_dwd_trade_view_for_app = 'dwd_sas_trd_trade_view_for_app_di'  
    t_dwd_report_include_biz_code = 'dwd_sas_pub_report_include_biz_code_df'
    t_stock_basic_inf = 'dim_sa_pub_stock_basic_inf_df'
    t_dim_trade_date = 'dim_sa_pub_trade_date_df'
    
#Query variable
    #us_rate = spark.read.table("tickrs_dim.dim_settle_exchange_rate")\
    #    .where(f"balance_log_date = '{last_date}' and exchange_rate_type = 2 and origin_money_type = 'USD' and dest_money_type = 'HKD' and calculate_method = 0 and dest_money_type = 'HKD'")\
    #    .select("rate").rdd.max()[0]
    last_trade_date = spark.sql(f"select max(trade_date) as trade_date from {dim}.{t_dim_trade_date} where trade_date < '{last_date}' and sa_trade_status <> 0 ").collect()[0].trade_date
    last_last_trade_date = spark.sql(f"select max(trade_date) as trade_date from {dim}.{t_dim_trade_date} where trade_date < '{last_trade_date}' and sa_trade_status <> 0 ").collect()[0].trade_date

####=========================================================================SQL==========================================================================================####  
    
    tmp_client_stockjour_inf = f"""
    select a.ds as init_date,
           a.occur_time as occur_date,
           a.trade_date,
           a.balance_log_date as settle_date,
           a.account_owner_id,
           a.client_id,
           a.fund_account,
           a.id as re_no,  -- 流水号
           'SA' as exchange_type,
           a.currency as money_type,
           a.transfer_biz_type,
           c.english_name as transfer_biz_name,
           a.stock_code,
           d.stock_name_en as stock_name,
           d.stock_name_en as stock_name_en,
           d.stock_name_sa as stock_name_local,
           a.stock_type,
           a.from_source_id,
           '' as source,
           a.add_share as occur_quantity,
           b.average_price as price,
           b.gloss_amount as occur_balance,
           0 as bfo_inflated_share,
           a.end_inflated_share,
           0 as chg_inflated_share,
           abs(b.settle_amount-b.gloss_amount) as fee,
           a.trade_platform,
           a.biz_desc as business_desc,
           a.other_biz_code,
           '' as tags,
           a.status,
           'system' as created_by,
           'system' as updated_by,
           current_timestamp() as created_time,
           current_timestamp() as updated_time,
           a.login_id,
           a.ds as ds
      from {dwd}.{t_dwd_stock_holding_log} a
      left join {dwd}.{t_dwd_trade_view_for_app} b on a.ds = b.ds and a.client_id = b.client_id and a.fund_account = b.fund_account and a.from_source_id = b.id
      left join {dwd}.{t_dwd_report_include_biz_code} c on a.transfer_biz_type = c.biz_code and c.status <> - 99 and c.report_no=28
       AND c.biz_code_type = 2
      left join {dim}.{t_stock_basic_inf} d on a.ds = d.ds and a.stock_code = d.stock_code and d.exchange_type = 'SA'
     where 1=1 
       and a.ds <= '{last_date}'
       and a.ds >= '{last_trade_date}'
       and a.status <> -99
    union all 
    select a.ds as init_date,
           a.occur_time as occur_date,
           a.trade_date,
           a.balance_log_date as settle_date,
           a.account_owner_id,
           a.client_id,
           a.fund_account,
           a.id as re_no,  -- 流水号
           'P' as exchange_type,
           a.currency as money_type,
           a.transfer_biz_type,
           c.english_name as  transfer_biz_name,
           a.stock_code as stock_code ,
           d.stock_name_en as stock_name,
           d.stock_name_en as stock_name_en,
           d.stock_name_sa as stock_name_local,
           a.stock_type,
           a.from_source_id,
           '' as source,
           a.add_share as occur_quantity,
           b.average_price as price,
           b.gloss_amount as occur_balance,
           0 as bfo_inflated_share,
           a.end_inflated_share,
           0 as chg_inflated_share,
           abs(b.settle_amount-b.gloss_amount) as fee,
           a.trade_platform,
           a.biz_desc as business_desc,
           a.other_biz_code,
           '' as tags,
           a.status,
           'system' as created_by,
           'system' as updated_by,
           current_timestamp() as created_time,
           current_timestamp() as updated_time,
           a.login_id,
           a.ds as ds
      from {dwd}.{t_dwd_us_stock_holding_log} a
      left join {dwd}.{t_dwd_trade_view_for_app} b on a.ds = b.ds and a.client_id = b.client_id and a.fund_account = b.fund_account and a.from_source_id = b.id and b.status <> - 99
      left join {dwd}.{t_dwd_report_include_biz_code} c on a.transfer_biz_type = c.biz_code_type and a.other_biz_code = c.biz_code and c.status <> - 99 and c.report_no=8888
      left join {dim}.{t_stock_basic_inf} d on a.ds = d.ds and a.stock_code = d.stock_code  and d.exchange_type = 'P'
     where 1=1 
       and a.ds <= '{last_date}'
       and a.ds >= '{last_trade_date}'   
       and a.status <> -99
    """

####==========================================================================Code===========================================================================================####

    # Create temporary view  
    #spark.sql(tmp_client_stockjour_inf).createOrReplaceTempView("tmp_client_stockjour_inf")

    # Load partition data
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql(f"insert overwrite table {dws}.{target_table} partition(ds)"
              + "\n"
              + tmp_client_stockjour_inf)

if __name__ == '__main__':
    main()
