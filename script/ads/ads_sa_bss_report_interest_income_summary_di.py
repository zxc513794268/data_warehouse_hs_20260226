#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_bss_report_interest_income_summary_di.py
# Program Version       : V1.00
# Function Description  : ads Development Script
# Business Description  : sahm-No.13/88 report,Short selling penalty interest
# Parameter Description : 
# Execution Frequency   ：DAY
# Author                : Jacci.xie
# Create Date           : 2023-03-02
# Data Source           : dws_sas_trd_client_fund_jour_di,dws_sas_pty_account_base_info_di,dim_sa_pub_trade_date_df,dim_sa_pub_settle_exchange_rate_df
# Log                   :
#**************************************************************************************************
# CREATE EXTERNAL TABLE sahm_ads.ads_sa_bss_report_interest_income_summary_di (
# init_date string comment'数据日期',
# report_date	string	comment'月份',
# trade_date	     string	comment'交易日期',
# value_date	     string	comment'卖空罚息归本的生效日期',
# confirm_date	     string	comment'卖空罚息归本的日期',
# transaction_code   string	comment'卖空罚息归本的流水号',
# client_id          bigint	comment'恒生号',
# account_owner_id   bigint	comment'客户号',
# account_asset_id	 bigint	comment'账户资产id',
# base_money_account_id  bigint  comment  '资金号',
# english_name	string  comment  '英文名',
# chinese_name	string  comment  '中文名',
# account_category   string  comment  '账户类别',
# account_status    string  comment '客户状态',
# org_type   string  comment  '客户类别,1=个人；2=机构；3=自营',
# market     string	 comment  '市场',
# money_type	string	 comment  '币种',
# dr_amount	 decimal(32,9)	comment  '减钱(<0)',
# cr_amount	 decimal(32,9)	comment  '加钱(>0)',
# narrative	string		comment  '备注',
# transfer_biz_type	int	 comment  '业务标识',
# biz_code	string	comment  '业务标识编号',
# occur_time	timestamp	comment  '发生时间',
# target_market_ccy	string	comment'目标币种',
# target_market_ccy_rate	 decimal(32,9)	comment'目标币种汇率',												
# created_by  string  comment'创建人',
# updated_by  string  comment'更新人',
# created_time  timestamp  comment'创建时间',
# updated_time  timestamp  comment'更新时间'
# )
# COMMENT 'sahm-No.13/88 report-Short selling penalty interest'
# PARTITIONED BY ( 
#   ds string)
# ROW FORMAT SERDE 
#   'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe' 
# STORED AS INPUTFORMAT 
#   'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat' 
# OUTPUTFORMAT 
#   'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
# LOCATION
#   's3://sa-hs-onedata-uat/batch/sahm_ads/ads_sa_bss_report_interest_income_summary_di';

from pyspark.sql import SparkSession
import sys
import datetime

def main():
####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("ads_sa_bss_report_interest_income_summary_di").enableHiveSupport().getOrCreate()

####====================================================================== Parameter =====================================================================================####
  
#defined variable  
    last_date = str(sys.argv[1])
    target_table = 'ads_sa_bss_report_interest_income_summary_di' 
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim'
    t_client_fund_jour = 'dws_sas_trd_client_fund_jour_di'
    t_account_owner_info = 'dws_sas_pty_account_base_info_di'
    t_dim_trade_date_df = 'dim_sa_pub_trade_date_df'
    t_dim_settle_exchange_rate_df = 'dim_sa_pub_settle_exchange_rate_df'

#Query variable
	
	#Get the first business day of each month
    #first_trade_date = spark.sql("select trade_date as date from tickrs_dim.dim_sa_pub_trade_date_df where trade_date >= trunc('{last_date}','MM') and exchange_rate_type = 2 and (hk_trade_status <>1 or us_trade_status <> 1) order by trade_date asc limit 1").collect()[0].date
    #first_trade_date = spark.read.table("{dim}.{t_dim_trade_date_df}").where(f"trade_date >= trunc('{last_date}','MM') and (hk_trade_status + us_trade_status+ hk_settle_status + us_settle_status >0)").select("trade_date").rdd.min()[0]
    
    first_trade_date = spark.sql(f"select min(trade_date) as date from {dim}.{t_dim_trade_date_df} where trade_date >= trunc('{last_date}','MM') and (hk_trade_status + us_trade_status+ hk_settle_status + us_settle_status >0)").collect()[0].date
    # 如果第一个交易日大于 last_date，会取不到汇率，所以跳过
    if first_trade_date > last_date:
        print(f"first_trade_date:{first_trade_date}比last_date:{last_date}大，跳过")
        return
    #us_rate = 3.75 
    spark.sql(f"select origin_currency,rate from {dim}.{t_dim_settle_exchange_rate_df} where balance_log_date = '{first_trade_date}' and exchange_rate_type = 2  and dest_money_type = 32 and calculate_method = 0 and data_status <> -99 ").createOrReplaceTempView('t_rate')
    #print(us_rate)
    #hk_rate = 0.48
    #cn_rate = spark.sql("select nvl(rate,5.14) as rate from tickrs_dim.dim_sg_pub_settle_exchange_rate_df where balance_log_date <= '{last_date}' and exchange_rate_type = 2 and origin_money_type = 1 and dest_money_type = 24 and calculate_method = 0 order by balance_log_date desc limit 1").collect()[0].rate

####=========================================================================SQL==========================================================================================####  
 
	# Report No. 13 includes all these, is it possible to directly include Report No. 88 in Report No. 13? Report No. 13 has transfer_biz_type in (86,196,121,198) and No. 88 is transfer_biz_type in (196,198)
    tmp_interest_income_summary = f"""
	SELECT  '{last_date}'                                                               AS init_date
           ,replace(substr('{last_date}',1,7),'-','')                                            AS report_date
           ,replace(oa.trade_date,'-','') -- 交易日期
           ,replace(oa.balance_log_date,'-','')                                                  AS clear_date -- 归本日期
           ,replace(oa.effective_date,'-','')                                                  AS value_date -- 生效日期
           ,concat(replace(oa.balance_log_date,'-',''),'-',oa.id)                                AS transaction_code
           ,oa.client_id
           ,oa.account_owner_id                                                                  AS account_owner_id
           ,''                                                                                   AS account_asset_id
           ,oa.fund_account                                                                      AS base_money_account_id
           ,ob.english_name
           ,ob.chinese_name
           ,CASE WHEN ob.money_account_category = 1 THEN 'C'
                 WHEN ob.money_account_category = 2 THEN 'M'  
                 WHEN ob.money_account_category = 3 THEN 'Comp'
                 ELSE ob.money_account_category END AS account_category
           ,ob.money_account_status                                                              AS account_status
           ,ob.org_flag                                                                          AS org_type
           ,CASE WHEN oa.market_type = 'K' THEN 'SEHK' ELSE oa.market_type END                   AS market
           ,oa.money_type
           ,CASE WHEN oa.occur_balance < 0 THEN oa.occur_balance  ELSE 0 END                     AS dr_amount
           ,CASE WHEN oa.occur_balance > 0 THEN oa.occur_balance  ELSE 0 END                     AS cr_amount
           ,oa.biz_desc                                                                          AS narrative
           ,oa.transfer_biz_type
           ,oa.other_biz_code                                                                    AS biz_code
           ,oa.occur_time
           ,'SAR' target_market_ccy
           ,if(oa.money_type = 'SAR',1,rt.rate)                                                  AS target_market_ccy_rate
           ,'system'                                                                             AS created_by
           ,'system'                                                                             AS updated_by
           ,current_timestamp()                                                                  AS created_time
           ,current_timestamp()                                                                  AS updated_time
           ,'{last_date}'                                                                        AS ds
    FROM
    (
    	SELECT  distinct client_id
               ,account_owner_id
    	       ,fund_account
    	       ,id
               ,effective_date
    	       ,trade_date
    	       ,exchange_type AS market_type
    	       ,money_type    AS money_type
    	       ,transfer_biz_type
    	       ,occur_balance -- add_amount
    	       ,occur_time
    	       ,balance_log_date
    	       ,other_biz_code
    	       ,biz_desc
    	FROM {dws}.{t_client_fund_jour}
    	WHERE ds >= trunc('{last_date}', 'MM')
    	AND ds <= last_day('{last_date}')
    	AND transfer_biz_type IN (86, 196, 121, 198)
    )oa
    INNER JOIN {dws}.{t_account_owner_info} ob
    ON oa.account_owner_id = ob.account_owner_id AND oa.fund_account = ob.fund_account AND ob.ds = '{last_date}'
    left join t_rate rt
    on oa.money_type=rt.origin_currency
    """

####==========================================================================Code===========================================================================================####
    # Create temporary view
    #spark.sql(tmp_interest_income_summary).createOrReplaceTempView("tmp_interest_income_summary")
        
    # Load partition data
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")		
    spark.sql(f"insert overwrite table {ads}.{target_table} partition(ds)"
              + "\n"
              + tmp_interest_income_summary)

if __name__ == '__main__':
    main()



