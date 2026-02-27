#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# Program Name          : dws_sas_ast_client_income_di.py
# Program Version       : V1.00
# Function Description  : dws Development Script
# Business Description  : client day asset profit table
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : Jacci.xie
# Create Date           : 2023-06-15
# Data Source           : dwd_sas_trd_money_account_balance_log_di,dwd_sas_trd_trade_view_for_app_di,dwd_sas_ast_asset_money_balance_pat_di,dim_sa_pub_trade_date_df
# Log                   :
#**************************************************************************************************
# CREATE EXTERNAL TABLE `sahm_dws.dws_sas_ast_client_financial_income_di`(
# `init_date` string COMMENT '日期', 
# `client_id` string COMMENT '客户号', 
# `attribution_channel` string COMMENT '归因渠道', 
# `attribution_channel_name` string COMMENT '归因渠道名称', 
# `channel_district` string COMMENT '渠道地区', 
# `channel_department` string COMMENT '渠道部门', 
# `parent_id1` string COMMENT '一级结构号', 
# `parent_id1_name` string COMMENT '一级结构渠道名', 
# `parent_id2` string COMMENT '二级结构号', 
# `parent_id2_name` string COMMENT '二级结构渠道名', 
# `national_type` string COMMENT '地区标识', 
# `client_type` string COMMENT '1、机构户 2、特殊用户 3、PRO 4、DMA 5、零售客户', 
# `adviser_code` string COMMENT '经纪人代码', 
# `adviser_name` string COMMENT '经纪人姓名', 
# `ae_flag` string COMMENT '是否是AE客户', 
# `fund_account` string COMMENT '资金账号', 
# `exchange_type` string COMMENT '市场', 
# `money_type` string COMMENT '币种', 
# `security_type` string COMMENT '股票类型', 
# `source_type` string COMMENT '业务类型', 
# `business_type` string COMMENT '费用类型', 
# `business_code` string COMMENT '财务代码', 
# `bize_type` string COMMENT '业务代码', 
# `return_type` string COMMENT '是否费用返还代码 1-不是 2-是', 
# `income_flag` string COMMENT '是否财务收入  1-不是 2-是', 
# `session_type` string COMMENT '交易时段类型 1-交易  2-暗盘', 
# `entrust_way` string COMMENT '委托方式', 
# `entrust_bs` string COMMENT '买卖方向', 
# `amount` decimal(22,7) COMMENT '发生金额', 
# `created_by` string COMMENT '创建人', 
# `updated_by` string COMMENT '更新人', 
# `created_time` timestamp COMMENT '创建时间', 
# `updated_time` timestamp COMMENT '更新时间')
# COMMENT '财务收入明细项'
# PARTITIONED BY ( 
#   `ds` string)
# ROW FORMAT SERDE 
#   'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe' 
# STORED AS INPUTFORMAT 
#   'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat' 
# OUTPUTFORMAT 
#   'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
# LOCATION
#   's3a://sa-hs-onedata-feature/batch/sahm_dws/dws_sas_ast_client_financial_income_di'

from pyspark.sql import SparkSession
import sys
import datetime

def main():
####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("dws_sas_ast_client_financial_income_di").enableHiveSupport().getOrCreate()

####====================================================================== Parameter =====================================================================================####

#defined variable
    start_date = str(sys.argv[1])
    end_date = str(sys.argv[1])
    dwd = "sahm_dwd"
    dws = "sahm_dws"
    dim = "sahm_dim"
    target_table = 'dws_sas_ast_client_financial_income_di'
    t_dwd_sas_trd_trade_view_for_app_di = 'dwd_sas_trd_trade_view_for_app_di'
    t_dws_sas_ast_client_margin_contract_fee_di = 'dws_sas_ast_client_margin_contract_fee_di'
    t_dws_sas_ast_client_penalty_inf_di = 'dws_sas_ast_client_penalty_inf_di'
    t_reg_open_all = 'dws_sas_pty_user_info_df'
    t_money_account_balance_log = 'dwd_sas_trd_money_account_balance_log_di'




#Query variable
    # Get the previous business day
    #last_trade_date = spark.sql(f"select max(trade_date) as trade_date from {dim}.{t_trade_date} where trade_date < '{last_date}' and sa_trade_status <> 0 ").collect()[0].trade_date
    #last_last_trade_date = spark.sql(f"select max(trade_date) as trade_date from {dim}.{t_trade_date} where trade_date < '{last_trade_date}' and sa_trade_status <> 0 ").collect()[0].trade_date

    # us_rate = spark.sql(f"select rate from {dim}.{t_settle_exchange_rate} where balance_log_date = '{last_date}' and exchange_rate_type = 2 and origin_money_type = 4 and dest_money_type = 32 and calculate_method = 0 order by balance_log_date desc limit 1").collect()[0].rate
    # hk_rate = spark.sql(f"select rate from {dim}.{t_settle_exchange_rate} where balance_log_date = '{last_date}' and exchange_rate_type = 2 and origin_money_type = 2 and dest_money_type = 32 and calculate_method = 0 order by balance_log_date desc limit 1").collect()[0].rate

####=========================================================================SQL==========================================================================================####
    #交易数据
        
    tmp_client_trade_data = f"""
    SELECT client_id,
		   fund_account,
		   ds as init_date,
           exchange_type,
		   money_type ,
		   stock_type as SECURITY_TYPE,  
           '交易' as source_type,
           '佣金' as business_type,
           '' as business_code,
		   '' as bize_type,
           1 as return_type,
           2 as income_flag,
           case when TRADE_PLATFORM=1 then '交易' 
                when TRADE_PLATFORM=2 then '暗盘' 
		   	    when TRADE_PLATFORM=3 then '上交所'  
		   	    when TRADE_PLATFORM=4 then '深交所'  
 		   	    when TRADE_PLATFORM=5 then '盈透'  
		   	    when TRADE_PLATFORM=6 then 'vt'  
		   	    when TRADE_PLATFORM=7 then 'lek'  
		   	    when TRADE_PLATFORM=8 then 'zv'  
		   	    when TRADE_PLATFORM=9 then 'DMA'  
		   	    when TRADE_PLATFORM=10 then 'BOOM'  
		   	    when TRADE_PLATFORM=11 then 'VOLANT'  
		   	    when TRADE_PLATFORM=12 then 'SAU'  
		   	    when TRADE_PLATFORM=13 then 'SUCCESSION'  
		   	    when TRADE_PLATFORM=14 then 'CS'
		   	    when TRADE_PLATFORM=15 then 'VELOX' end as session_type,
		   entrust_way as entrust_way,
           case when entrust_side  in (1,3) then '买' 
                 when entrust_side  in (2,4) then '卖' end as ENTRUST_bs, 
           FARE0 as amount
      from {dwd}.{t_dwd_sas_trd_trade_view_for_app_di} a 
     where ds >= '{start_date}'
	   and ds <= '{end_date}' 
    union all
    SELECT client_id,
	       fund_account,
		   ds as init_date,
           exchange_type,
		   money_type ,
		   stock_type as SECURITY_TYPE, 
           '交易' as source_type,
           '平台费' as business_type,
           '' as business_code,
		   '' as bize_type,
           1 as return_type,
           2 as income_flag,
           case when TRADE_PLATFORM=1 then '交易' 
                when TRADE_PLATFORM=2 then '暗盘' 
				when TRADE_PLATFORM=3 then '上交所'  
				when TRADE_PLATFORM=4 then '深交所'  
 				when TRADE_PLATFORM=5 then '盈透'  
				when TRADE_PLATFORM=6 then 'vt'  
				when TRADE_PLATFORM=7 then 'lek'  
				when TRADE_PLATFORM=8 then 'zv'  
				when TRADE_PLATFORM=9 then 'DMA'  
				when TRADE_PLATFORM=10 then 'BOOM'  
				when TRADE_PLATFORM=11 then 'VOLANT'  
				when TRADE_PLATFORM=12 then 'SAU'  
				when TRADE_PLATFORM=13 then 'SUCCESSION'  
				when TRADE_PLATFORM=14 then 'CS'
				when TRADE_PLATFORM=15 then 'VELOX' end as session_type,
		   entrust_way as entrust_way,
           case when entrust_side  in (1,3) then '买' 
               when entrust_side  in (2,4) then '卖' end as ENTRUST_bs, 
           FARE6 as amount
      from {dwd}.{t_dwd_sas_trd_trade_view_for_app_di} a 
     where ds >= '{start_date}'
	   and ds <= '{end_date}'
       and exchange_type = 'P'

    union all
    SELECT client_id,
	       fund_account,
		   ds as init_date,
           exchange_type,
		   money_type ,
		   stock_type as SECURITY_TYPE, 
           '交易' as source_type,
           'vat税费' as business_type,
           '' as business_code,
		   '' as bize_type,
           1 as return_type,
           1 as income_flag,
           case when TRADE_PLATFORM=1 then '交易' 
                when TRADE_PLATFORM=2 then '暗盘' 
				when TRADE_PLATFORM=3 then '上交所'  
				when TRADE_PLATFORM=4 then '深交所'  
 				when TRADE_PLATFORM=5 then '盈透'  
				when TRADE_PLATFORM=6 then 'vt'  
				when TRADE_PLATFORM=7 then 'lek'  
				when TRADE_PLATFORM=8 then 'zv'  
				when TRADE_PLATFORM=9 then 'DMA'  
				when TRADE_PLATFORM=10 then 'BOOM'  
				when TRADE_PLATFORM=11 then 'VOLANT'  
				when TRADE_PLATFORM=12 then 'SAU'  
				when TRADE_PLATFORM=13 then 'SUCCESSION'  
				when TRADE_PLATFORM=14 then 'CS'
				when TRADE_PLATFORM=15 then 'VELOX' end as session_type,
		   entrust_way as entrust_way,
           case when entrust_side  in (1,3) then '买' 
               when entrust_side  in (2,4) then '卖' end as ENTRUST_bs, 
           FAREX as amount
      from {dwd}.{t_dwd_sas_trd_trade_view_for_app_di} a 
     where ds >= '{start_date}'
	   and ds <= '{end_date}'
       and exchange_type = 'SA'

    union all
    SELECT client_id,
	       fund_account,
		   ds as init_date,
           exchange_type,
		   money_type ,
		   stock_type as SECURITY_TYPE, 
           '交易' as source_type,
           '代收费' as business_type,
           '' as business_code,
		   '' as bize_type,
           1 as return_type,
           1 as income_flag,
           case when TRADE_PLATFORM=1 then '交易' 
                when TRADE_PLATFORM=2 then '暗盘' 
				when TRADE_PLATFORM=3 then '上交所'  
				when TRADE_PLATFORM=4 then '深交所'  
 				when TRADE_PLATFORM=5 then '盈透'  
				when TRADE_PLATFORM=6 then 'vt'  
				when TRADE_PLATFORM=7 then 'lek'  
				when TRADE_PLATFORM=8 then 'zv'  
				when TRADE_PLATFORM=9 then 'DMA'  
				when TRADE_PLATFORM=10 then 'BOOM'  
				when TRADE_PLATFORM=11 then 'VOLANT'  
				when TRADE_PLATFORM=12 then 'SAU'  
				when TRADE_PLATFORM=13 then 'SUCCESSION'  
				when TRADE_PLATFORM=14 then 'CS'
				when TRADE_PLATFORM=15 then 'VELOX' end as session_type,
		   entrust_way as entrust_way,
           case when entrust_side  in (1,3) then '买' 
               when entrust_side  in (2,4) then '卖' end as ENTRUST_bs, 
           (fare1+fare2+fare3+fare4+fare5) as amount   -- 代收项
      from {dwd}.{t_dwd_sas_trd_trade_view_for_app_di} a 
     where ds >= '{start_date}'
	   and ds <= '{end_date}'
       and exchange_type = 'SA'
	  
    union all 
    SELECT client_id,
	       fund_account,
		   ds as init_date,
           exchange_type,
		   money_type ,
		   stock_type as SECURITY_TYPE, 
           '交易' as source_type,
           '结算费' as business_type,
           '' as business_code,
           '' as bize_type,
           1 as return_type,
           2 as income_flag,
           case when TRADE_PLATFORM=1 then '交易' 
                when TRADE_PLATFORM=2 then '暗盘' 
				when TRADE_PLATFORM=3 then '上交所'  
				when TRADE_PLATFORM=4 then '深交所'  
 				when TRADE_PLATFORM=5 then '盈透'  
				when TRADE_PLATFORM=6 then 'vt'  
				when TRADE_PLATFORM=7 then 'lek'  
				when TRADE_PLATFORM=8 then 'zv'  
				when TRADE_PLATFORM=9 then 'DMA'  
				when TRADE_PLATFORM=10 then 'BOOM'  
				when TRADE_PLATFORM=11 then 'VOLANT'  
				when TRADE_PLATFORM=12 then 'SAU'  
				when TRADE_PLATFORM=13 then 'SUCCESSION'  
				when TRADE_PLATFORM=14 then 'CS'
				when TRADE_PLATFORM=15 then 'VELOX' end as session_type,
		   entrust_way as entrust_way,
           case when entrust_side  in (1,3) then '买' 
               when entrust_side  in (2,4) then '卖' end as ENTRUST_bs, 
           case when exchange_type = 'P' and stock_type = 8192 then FARE1+FARE2+FARE4+fare5 
                when exchange_type = 'P' and stock_type <> 8192 then (fare1+fare2+farex)
	            end as amount
        from {dwd}.{t_dwd_sas_trd_trade_view_for_app_di} a 
       where ds >= '{start_date}'
	     and ds <= '{end_date}' 

    union all 
    SELECT client_id,
	       fund_account,
		   ds as init_date,
           exchange_type,
		   money_type ,
		   stock_type as SECURITY_TYPE, 
           '交易' as source_type,
           '代收费' as business_type,
           '' as business_code,
           '' as bize_type,
           1 as return_type,
           2 as income_flag,
           case when TRADE_PLATFORM=1 then '交易' 
                when TRADE_PLATFORM=2 then '暗盘' 
				when TRADE_PLATFORM=3 then '上交所'  
				when TRADE_PLATFORM=4 then '深交所'  
 				when TRADE_PLATFORM=5 then '盈透'  
				when TRADE_PLATFORM=6 then 'vt'  
				when TRADE_PLATFORM=7 then 'lek'  
				when TRADE_PLATFORM=8 then 'zv'  
				when TRADE_PLATFORM=9 then 'DMA'  
				when TRADE_PLATFORM=10 then 'BOOM'  
				when TRADE_PLATFORM=11 then 'VOLANT'  
				when TRADE_PLATFORM=12 then 'SAU'  
				when TRADE_PLATFORM=13 then 'SUCCESSION'  
				when TRADE_PLATFORM=14 then 'CS'
				when TRADE_PLATFORM=15 then 'VELOX' end as session_type,
		   entrust_way as entrust_way,
           case when entrust_side  in (1,3) then '买' 
               when entrust_side  in (2,4) then '卖' end as ENTRUST_bs, 
           case when exchange_type = 'P' and stock_type = 8192 then FARE3+FARE7+FARE8+farex 
                when exchange_type = 'P' and stock_type <> 8192 then (fare3+fare4+fare5)
	            end as amount
        from {dwd}.{t_dwd_sas_trd_trade_view_for_app_di} a 
       where ds >= '{start_date}'
	     and ds <= '{end_date}'

       -- 沙股融资利息是按照月和年扣费的，是没有按天计算的
    union all 
    select client_id,
	       fund_account,
		   ds as init_date,
           'SA' as exchange_type,
		   money_type ,
		   '' as SECURITY_TYPE, 
           '融资' as source_type,
           margin_type as business_type,  -- 融资类型 FREE_MARGIN = 1;MURABAHA_MARGIN = 2; FREE_MARGIN_TRADING = 3
           '' as business_code,   -- 融资状态 正常、履约中 ACTIVE(1),关闭(未解约) RESCIND_APPLY(2),关闭(解约成功) RESCIND_SUCCESS(3),冻结 FROZEN(4),过期OVERDUE(5)
           '' as bize_type,
           1 as return_type,
           2 as income_flag,
           '' as session_type,
		   '' as entrust_way,
           '' as ENTRUST_bs, 
           fee_amount as amount   -- vat_fee_amount  vat费用
      from {dws}.{t_dws_sas_ast_client_margin_contract_fee_di} 
     where 1=1 
       and ds >= '{start_date}'
       and ds <= '{end_date}' 
     union all 
    select client_id,
	       fund_account,
		   ds as init_date,
           'P' as exchange_type,
		   money_type ,
		   '' as SECURITY_TYPE, 
           '融资' as source_type,
           'cash/margin' as business_type,  -- 融资类型 FREE_MARGIN = 1;MURABAHA_MARGIN = 2; FREE_MARGIN_TRADING = 3
           '' as business_code,   -- 融资状态 正常、履约中 ACTIVE(1),关闭(未解约) RESCIND_APPLY(2),关闭(解约成功) RESCIND_SUCCESS(3),冻结 FROZEN(4),过期OVERDUE(5)
           '' as bize_type,
           1 as return_type,
           2 as income_flag,
           '' as session_type,
		   '' as entrust_way,
           '' as ENTRUST_bs, 
           sum(auto_penalty+adjust_penalty) as amount
      from {dws}.{t_dws_sas_ast_client_penalty_inf_di}
     where 1=1 
       and ds >= '{start_date}'
       and ds <= '{end_date}' 
      group by client_id,fund_account,ds,money_type

     union all 
    select client_id,
	       fund_account,
		   ds as init_date,
           '' as exchange_type,
		   money_type ,
		   'P' as SECURITY_TYPE, 
           '融券' as source_type,
           'cash/margin' as business_type,  -- 融资类型 FREE_MARGIN = 1;MURABAHA_MARGIN = 2; FREE_MARGIN_TRADING = 3
           '' as business_code,   -- 融资状态 正常、履约中 ACTIVE(1),关闭(未解约) RESCIND_APPLY(2),关闭(解约成功) RESCIND_SUCCESS(3),冻结 FROZEN(4),过期OVERDUE(5)
           '' as bize_type,
           1 as return_type,
           2 as income_flag,
           '' as session_type,
		   '' as entrust_way,
           '' as ENTRUST_bs, 
           sum(auto_short_penalty+adjust_short_penalty) as amount
      from {dws}.{t_dws_sas_ast_client_penalty_inf_di}
     where 1=1 
       and ds >= '{start_date}'
       and ds <= '{end_date}' 
      group by client_id,fund_account,ds,money_type

    union all 
    # 转股流水费用收入
    select client_id,
	       fund_account,
		   ds as init_date,
           '' as exchange_type,
		   money_type ,
		   '' as SECURITY_TYPE, 
           '转股' as source_type,
           '' as business_type,  -- 融资类型 FREE_MARGIN = 1;MURABAHA_MARGIN = 2; FREE_MARGIN_TRADING = 3
           '' as business_code,   -- 融资状态 正常、履约中 ACTIVE(1),关闭(未解约) RESCIND_APPLY(2),关闭(解约成功) RESCIND_SUCCESS(3),冻结 FROZEN(4),过期OVERDUE(5)
           '' as bize_type,
           1 as return_type,
           2 as income_flag,
           '' as session_type,
		   '' as entrust_way,
           '' as ENTRUST_bs, 
           sum(occur_balance) as amount
      from {dws}.{t_money_account_balance_log}
     where transfer_biz_type=502  
       and ds >= '{start_date}'
       and ds <= '{end_date}' 
      group by client_id,fund_account,ds,money_type
    """  
   

    insert_sql = f""" select a.init_date,
                            a.client_id,
							b.attribution_channel,
                            b.attribution_channel_name,
                            b.channel_district,
                            b.channel_department,
                            b.parent_id1,
                            b.parent_id1_name,
                            b.parent_id2,
                            b.parent_id2_name,
							b.national_type,
							b.client_type,
							1000 as adviser_code,
							'' as adviser_name,
							'' as ae_flag,
                            a.fund_account,
                            a.exchange_type,
                            a.money_type,
                            a.security_type,
                            a.source_type,
                            a.business_type,
                            a.business_code,
                            a.bize_type,
                            a.return_type,
                            a.income_flag,
                            a.session_type,
							a.entrust_way,
                            a.ENTRUST_bs,
                            a.amount,
                            'system' as created_by,
                            'system' as updated_by,
                            current_timestamp() as created_time,
                            current_timestamp() as updated_time,
						    '{start_date}' as ds
                        from tmp_client_trade_data a 
						inner join {dws}.{t_reg_open_all} b on a.client_id = b.client_id
        """

####==========================================================================Code===========================================================================================####

    # Create temporary view
    spark.sql(tmp_client_trade_data).createOrReplaceTempView("tmp_client_trade_data")
    #spark.sql(tmp_client_asset_jour).createOrReplaceTempView("tmp_client_asset_jour")

    # Load partition data
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql(f"insert overwrite table {dws}.{target_table} partition(ds)"
              + "\n"
              + insert_sql)

if __name__ == '__main__':
    main()
