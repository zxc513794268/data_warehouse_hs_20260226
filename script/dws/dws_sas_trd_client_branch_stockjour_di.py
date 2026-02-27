#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# Program Name          : dws_sas_trd_client_branch_stockjour_di.py
# Program Version       : V1.00
# Function Description  : ads Development Script
# Business Description  : Month statement-Securities Movement
# Parameter Description : 
# Execution Frequency   ：DAY
# Author                : Jacci.xie
# Create Date           : 2023-03-02
# Data Source           : dwd_sas_ast_branch_detail_holding_log_di,dwd_sas_ast_us_branch_detail_holding_log_di,dim_sa_pub_stock_basic_inf_df
# Log                   :
#**************************************************************************************************
# CREATE EXTERNAL TABLE sahm_dws.dws_sas_trd_client_branch_stockjour_di (
# id bigint COMMENT '数据id', 
# member_id string COMMENT 'member_id', 
# client_id string COMMENT '客户号', 
# fund_account string COMMENT '资金号', 
# exchange_type string COMMENT '市场',
# account_owner_id bigint COMMENT 'bss客户号', 
# asset_account_id bigint COMMENT '资产账号', 
# stock_id bigint COMMENT '股票id', 
# stock_code string COMMENT '股票代码', 
# stock_name string COMMENT '股票名称', 
# stock_name_sa string COMMENT '股票沙文名称', 
# stock_name_en string COMMENT '股票英文名称', 
# custodian_id bigint COMMENT '托管商ID', 
# custodian_name string COMMENT '托管商名称', 
# branch_id bigint COMMENT '子仓ID', 
# branch_name string COMMENT '子仓名称', 
# register_type int COMMENT '登记类型:1 street,2 nominee,3 own', 
# settle_quantity decimal(32,9) COMMENT '交收数量', 
# settle_t1_quantity  decimal(32,9) COMMENT 'T1交收数量', 
# settle_t2_quantity decimal(32,9) COMMENT 'T2交收数量', 
# settle_tn_quantity decimal(32,9) COMMENT 'Tn交收数量', 
# settle_overdue_quantity decimal(32,9) COMMENT '逾期未交收数量', 
# end_settle_quantity decimal(32,9) COMMENT '交收数量', 
# end_settle_t1_quantity decimal(32,9) COMMENT 'T+1交收数量', 
# end_settle_t2_quantity decimal(32,9) COMMENT 'T+2交收数量', 
# end_settle_tn_quantity decimal(32,9) COMMENT 'T+n交收数量', 
# end_settle_overdue_quantity decimal(32,9) COMMENT '逾期未交收数量', 
# transfer_biz_type int COMMENT '交易业务类型', 
# transfer_biz_name string COMMENT '业务英文名称', 
# from_source_sub_id bigint COMMENT '来源业务数据子id', 
# from_source_id bigint COMMENT '来源业务数据id', 
# from_source_type int COMMENT '来源业务数据类型dataType',  
# features string COMMENT '扩展json数据结构', 
# branch_detail_holding_id bigint COMMENT '持仓明细id', 
# login_id string COMMENT '操作员登录帐号', 
# trade_date string COMMENT '交易日', 
# status int COMMENT '流水状态默认为normal=1,delete =-99', 
# balance_log_date string COMMENT '营业日', 
# effective_date int COMMENT '生效日期', 
# other_biz_code string COMMENT '业务细项分类code', 
# biz_desc string COMMENT '业务描述', 
# created_by  string  COMMENT  '创建人',
# updated_by  string  COMMENT  '更新人',
# created_time	timestamp	COMMENT  '创建时间',
# updated_time	timestamp	COMMENT  '更新时间'
# )COMMENT '子仓流水明细LOG'
# PARTITIONED BY (
#   ds string)
# ROW FORMAT SERDE 
#   'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe' 
# STORED AS INPUTFORMAT 
#   'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat' 
# OUTPUTFORMAT 
#   'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
# LOCATION
#   's3://sa-hs-onedata-uat/batch/sahm_dws/dws_sas_trd_client_branch_stockjour_di';


from pyspark.sql import SparkSession
import sys
import datetime

def main():
####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("dws_sas_trd_client_branch_stockjour_di").enableHiveSupport().getOrCreate()

####====================================================================== Parameter =====================================================================================####
  
#defined variable
    last_date = str(sys.argv[1])
    target_table = 'dws_sas_trd_client_branch_stockjour_di'
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim' 
    #t_user_info = 'dws_sas_pty_user_info_df'
    t_include_biz_code = 'dwd_sas_pub_report_include_biz_code_df'
    t_branch_detail_holding_log = 'dwd_sas_ast_branch_detail_holding_log_di'
    t_us_branch_detail_holding_log = 'dwd_sas_ast_us_branch_detail_holding_log_di'
    t_stock_basic_inf = 'dim_sa_pub_stock_basic_inf_df'
    t_dim_trade_date = 'dim_sa_pub_trade_date_df'

  
#Query variable  
    #Get whether the current date is a Hong Kong stock trading day
    #us_rate = spark.read.table("dim.dim_settle_exchange_rate")\
    #    .where(f"balance_log_date = '{last_date}' and exchange_rate_type = 2 and origin_money_type = 'USD' and dest_money_type = 'SGD' and calculate_method = 0 and dest_money_type = 'SGD'")\
    #    .select("rate").rdd.max()[0]
	#hk_rate = spark.read.table("dim.dim_settle_exchange_rate")\
    #    .where(f"balance_log_date = '{last_date}' and exchange_rate_type = 2 and origin_money_type = 'HKD' and dest_money_type = 'SGD' and calculate_method = 0 and dest_money_type = 'SGD'")\
    #    .select("rate").rdd.max()[0]

    #Get the last business day of the month<last balance_log_date of the month>
    #last_mon_date = spark.sql(f"select max(trade_date) as last_mon_date from {dim}.{t_dim_trade_date}  where trade_date <= last_day('{last_date}')  and (hk_trade_status <> 0 or us_trade_status <> 0 or hk_settle_status <> 0 or us_settle_status <> 0) ").collect()[0].last_mon_date	
    #print(hk_rate)
    #first_mon_date = spark.sql(f"select add_months(concat(year('{last_date}'),'-',substr(concat('0',floor((month('{last_date}')+2)/3)*3+1),-2),'-01'),-6) as first_mon_date").collect()[0].first_mon_date
    #last_mon_date = spark.sql(f"select last_day(to_date(concat(date_format('{last_date}','y'),'-',floor((cast(date_format(add_months('{last_date}',-3),'M') as int)+2)/3)*3,'-','01'))) as last_mon_date ").collect()[0].last_mon_date
    # curr_season_first_day = spark.sql(f"select to_date(concat(year('{last_date}'),'-',lpad(ceil(month('{last_date}')/3) * 3 -2,2,0),'-01')) as curr_season_first_day").collect()[0].curr_season_first_day
    # curr_season_last_day = spark.sql(f"select last_day(to_date(concat(year('{last_date}'),'-',lpad(ceil(month('{last_date}')/3) * 3,2,0),'-01'))) as curr_season_last_day").collect()[0].curr_season_last_day
    # prev_season_first_day = spark.sql(f"select to_date(concat(year(date_sub('{curr_season_first_day}', 1)),'-',lpad(ceil(month(date_sub('{curr_season_first_day}', 1))/3) * 3 -2,2,0),'-01')) as prev_season_first_day").collect()[0].prev_season_first_day
    # last_season_init_day = spark.sql(f"select max(trade_date) as last_season_init_day from {dim}.{t_dim_trade_date}  where trade_date <= date_sub('{curr_season_first_day}', 1)  and sa_settle_status+us_settle_status >0").collect()[0].last_season_init_day
    last_trade_date = spark.sql(f"select max(trade_date) as last_trade_date from {dim}.{t_dim_trade_date}  where trade_date < '{last_date}'  and (hk_trade_status + us_trade_status + hk_settle_status + us_settle_status <> 0) ").collect()[0].last_trade_date	
####=========================================================================SQL==========================================================================================####  
	
    tmp_client_branch_stockjour_di = f"""
    SELECT oa.id
           ,ob.member_id
           ,oa.client_id
           ,oa.fund_account
           ,oa.exchange_type
           ,oa.account_owner_id
           ,oa.asset_account_id
           ,oa.stock_id
           ,oa.stock_code
           ,od.stock_name
           ,od.stock_name_sa
           ,od.stock_name_en
           ,oa.custodian_id
           ,oa.custodian_name
           ,oa.branch_id
           ,oa.branch_name
           ,oa.register_type
           ,oa.settle_quantity
           ,oa.settle_t1_quantity
           ,oa.settle_t2_quantity
           ,oa.settle_tn_quantity
           ,oa.settle_overdue_quantity
           ,oa.end_settle_quantity
           ,oa.end_settle_t1_quantity
           ,oa.end_settle_t2_quantity
           ,oa.end_settle_tn_quantity
           ,oa.end_settle_overdue_quantity
           ,oa.transfer_biz_type
           ,oc.english_name as  transfer_biz_name
           ,oa.from_source_sub_id
           ,oa.from_source_id
           ,oa.from_source_type
           ,oa.features
           ,oa.branch_detail_holding_id
           ,oa.login_id
           ,oa.trade_date
           ,oa.status
           ,oa.balance_log_date
           ,oa.effective_date
           ,oa.other_biz_code
           ,oa.biz_desc
           ,'system'                                                                                  AS created_by
           ,'system'                                                                                  AS updated_by
           ,current_timestamp()                                                                       AS created_time
           ,current_timestamp()                                                                       AS updated_time
           ,oa.ds                                                                                     AS ds
    FROM
    (
    	SELECT a.id
              ,a.client_id
              ,a.fund_account
              ,a.exchange_type
              ,a.account_owner_id
              ,a.asset_account_id
              ,a.market
              ,a.stock_id
              ,a.stock_code
              ,a.stock_name
              ,a.custodian_id
              ,a.custodian_name
              ,a.branch_id
              ,a.branch_name
              ,a.register_type
              ,a.settle_quantity
              ,a.settle_t1_quantity
              ,a.settle_t2_quantity
              ,a.settle_tn_quantity
              ,a.settle_overdue_quantity
              ,a.end_settle_quantity
              ,a.end_settle_t1_quantity
              ,a.end_settle_t2_quantity
              ,a.end_settle_tn_quantity
              ,a.end_settle_overdue_quantity
              ,a.transfer_biz_type
              ,a.from_source_sub_id
              ,a.from_source_id
              ,a.from_source_type
              ,a.features
              ,a.branch_detail_holding_id
              ,a.login_id
              ,a.trade_date
              ,a.status
              ,a.balance_log_date
              ,a.effective_date
              ,a.other_biz_code
              ,a.biz_desc
              ,a.ds
    	FROM {dwd}.{t_branch_detail_holding_log} a
    	WHERE a.status <> -99
    	AND a.ds >= '{last_trade_date}' 
    	AND a.ds <= '{last_date}'
    	UNION ALL
    	SELECT a.id
             ,a.client_id
             ,a.fund_account
             ,a.exchange_type
             ,a.account_owner_id
             ,a.asset_account_id
             ,a.market
             ,a.stock_id
             ,a.stock_code
             ,a.stock_name
             ,a.custodian_id
             ,a.custodian_name
             ,a.branch_id
             ,a.branch_name
             ,a.register_type
             ,a.settle_quantity
             ,a.settle_t1_quantity
             ,a.settle_t2_quantity
             ,a.settle_tn_quantity
             ,a.settle_overdue_quantity
             ,a.end_settle_quantity
             ,a.end_settle_t1_quantity
             ,a.end_settle_t2_quantity
             ,a.end_settle_tn_quantity
             ,a.end_settle_overdue_quantity
             ,a.transfer_biz_type
             ,a.from_source_sub_id
             ,a.from_source_id
             ,a.from_source_type
             ,a.features
             ,a.branch_detail_holding_id
             ,a.login_id
             ,a.trade_date
             ,a.status
             ,a.balance_log_date
             ,a.effective_date
             ,a.other_biz_code
             ,a.biz_desc
             ,a.ds
    	FROM {dwd}.{t_us_branch_detail_holding_log} a
    	WHERE a.status <> -99
    	AND a.ds >= '{last_trade_date}'  
    	AND a.ds <= '{last_date}'
    )oa
    join (
        select member_id,                                                                            
               '' as client_id,                                                                            
               bss_account                                                                           
          from sahm_dwd.dwd_sas_acc_customer_fund_account_df
         where 1=1 -- status='1'                                         
         group by  member_id,
                   bss_account
    )ob on oa.account_owner_id = ob.bss_account
    left JOIN {dwd}.{t_include_biz_code} oc
    ON oa.transfer_biz_type = oc.biz_code AND oc.status <> - 99 AND oc.report_no = 28 AND oc.biz_code_type = 2 
    LEFT JOIN {dim}.{t_stock_basic_inf} od
    ON oa.ds = od.ds AND oa.stock_code = od.stock_code AND oa.exchange_type = od.exchange_type
    """

    # Create temporary view  
    #spark.sql(tmp_client_stock_moverment_inf_qi).createOrReplaceTempView("tmp_client_stock_moverment_inf_qi")

    # Load partition data
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")	

    #if last_date == last_mon_date:
    spark.sql(f"insert overwrite table {dws}.{target_table} partition(ds)"
              + "\n"
              + tmp_client_branch_stockjour_di)

if __name__ == '__main__':
    main()
