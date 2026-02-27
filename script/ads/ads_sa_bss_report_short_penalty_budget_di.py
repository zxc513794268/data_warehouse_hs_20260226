#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_bss_report_short_penalty_budget_di.py
# Program Version       : V1.00
# Function Description  : ads Development Script
# Business Description  : sahm-No.89 report,Securities short selling penalty interest flow
# Parameter Description : 
# Execution Frequency   ：DAY
# Author                : Jacci.xie
# Create Date           : 2023-03-02
# Data Source           : dwd_sas_ast_short_penalty_detail_di,dws_sas_pty_account_base_info_di,dws_sas_var_stock_price_inf_di,dim_sa_pub_stock_basic_inf_df
# Log                   :
#**************************************************************************************************
# CREATE EXTERNAL TABLE sahm_ads.ads_sa_bss_report_short_penalty_budget_di (
# report_date string COMMENT '报表日期', 
# confirm_date string COMMENT '罚息归本日期',
# client_id bigint COMMENT '恒生号', 
# market string COMMENT '市场',
# stock_code string COMMENT '证券代码',
# money_type string COMMENT '币种',  
# trade_date string COMMENT '交易日期', 
# report_id    string	comment'报表id',
# account_owner_id bigint COMMENT '客户号', 
# account_asset_id bigint COMMENT '账户资产id', 
# base_money_account_id bigint COMMENT '资金号', 
# english_name string COMMENT '英文名', 
# chinese_name string COMMENT '中文名', 
# account_category string COMMENT '账户类别', 
# org_type string COMMENT '客户类别,1=个人；2=机构；3=自营', 
# asset_status string COMMENT '账户状态。1=正常；2=冻结；3=挂失；4=销户；5=休眠', 
# auto_short_penalty decimal(32,9) COMMENT '卖空自动计算罚息', 
# adjust_short_penalty decimal(32,9) COMMENT '调整卖空罚息', 
# short_penalty decimal(32,9) COMMENT '总卖空罚息', 
# fx_hk_rate decimal(32,9) COMMENT '兑换港币汇率', 
# stock_id int COMMENT '证券id', 
# stock_name string COMMENT '证券名称', 
# stock_english_name string COMMENT '证券英文名称', 
# last_price decimal(32,9) COMMENT '价格', 
# short_rate decimal(32,9) COMMENT '沽空利率', 
# holding_qty int COMMENT '证券数量', 
# penalty_calc_standard decimal(32,9) COMMENT '罚息计费基准', 
# calc_standard decimal(32,9) COMMENT '计费基准', 
# created_by string COMMENT '创建人', 
# updated_by string COMMENT '更新人', 
# created_time timestamp COMMENT '创建时间', 
# updated_time timestamp COMMENT '更新时间'
# )
# COMMENT 'No.89 report,Securities short selling penalty interest flow'
# PARTITIONED BY ( 
#   ds string)
# ROW FORMAT SERDE 
#   'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe' 
# STORED AS INPUTFORMAT 
#   'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat' 
# OUTPUTFORMAT 
#   'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
# LOCATION
#   's3a://sa-hs-onedata-feature/batch/sahm_ads/ads_sa_bss_report_short_penalty_budget_di';


from pyspark.sql import SparkSession
import sys
import datetime

def main():
####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("ads_sa_bss_report_short_penalty_budget_di").enableHiveSupport().getOrCreate()

####====================================================================== Parameter =====================================================================================####

#defined variable  
    last_date = str(sys.argv[1])  
    target_table = 'ads_sa_bss_report_short_penalty_budget_di' 
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim'
    t_short_penalty_detail = 'dwd_sas_ast_short_penalty_detail_di' 
    t_account_owner_info = 'dws_sas_pty_account_base_info_di'
    t_stock_price_inf = 'dws_sas_var_stock_price_inf_di'
    t_stock_basic_inf = 'dim_sa_pub_stock_basic_inf_df'
    t_dim_settle_exchange_rate_df = 'dim_sa_pub_settle_exchange_rate_df'
 
#Query variable
    # Get whether the current date is a Hong Kong stock trading day
    # sa_status = spark.read.table("dim.dim_sa_pub_trade_date_df")\
    #     .where(f"trade_date = '{last_date}'")\
    #     .select("sa_trade_status").rdd.max()[0]
    # us_status = spark.read.table("dim.dim_sa_pub_trade_date_df")\
    #     .where(f"trade_date = '{last_date}'")\
    #     .select("us_trade_status").rdd.max()[0]

    #us_rate = spark.sql(f"select rate from {dim}.{t_dim_settle_exchange_rate_df} where balance_log_date <= '{last_date}' and exchange_rate_type = 2 and origin_money_type = 4 and dest_money_type = 32 and calculate_method = 0 order by balance_log_date desc limit 1").collect()[0].rate
    #hk_rate = spark.sql(f"select rate from {dim}.{t_dim_settle_exchange_rate_df} where balance_log_date <= '{last_date}' and exchange_rate_type = 2 and origin_money_type = 2 and dest_money_type = 32 and calculate_method = 0 order by balance_log_date desc limit 1").collect()[0].rate	


####=========================================================================SQL==========================================================================================####  

    tmp_customer_interest = f"""
    SELECT  distinct replace('{last_date}','-','')                                                 AS report_date -- '报表日期'
           ,replace(oa.balance_log_date,'-','')                                                    AS confirm_date
           ,oa.client_id -- '恒生号'
           ,CASE WHEN oa.market = 'K' THEN 'SEHK'
                 WHEN oa.market = 'P' THEN 'P'  ELSE oa.market END                                 AS market
           ,oa.stock_code
           ,oa.money_type as money_type
           ,replace(oa.trade_date,'-','')                                                          AS trade_date -- '交易日期'
           ,oa.id as report_id
           ,oa.account_owner_id -- '客户号'
           ,oa.asset_account_id                                                                    AS account_asset_id -- '账户资产id'
           ,oa.fund_account                                                                        AS base_money_account_id -- '资金号'
           -- oa.account_owner_name,
           ,ob.english_name -- '英文名'
           ,ob.chinese_name -- '中文名'
           ,CASE WHEN ob.money_account_category = '1' THEN 'C'
                 WHEN ob.money_account_category = '2' THEN 'M' 
                 WHEN ob.money_account_category = '3' THEN 'Comp' ELSE ob.money_account_category END AS account_category
           ,ob.org_flag                                                                            AS org_type -- '客户类别,1 = 个人；2 = 机构；3 = 自营'
           ,ob.money_account_status                                                                AS asset_status -- '账户状态。1 = 正常；2 = 冻结；3 = 挂失；4 = 销户；5 = 休眠'
           ,oa.auto_short_penalty
           ,oa.adjust_short_penalty
           ,oa.short_penalty
           ,oa.fx_hk_rate
           ,oa.stock_id
           ,od.stock_name_sa as stock_name
           ,od.stock_name_en                                                                       AS stock_english_name
           ,nvl(oc.last_price,oa.last_price)                                                       AS last_price
           ,oa.short_rate
           ,oa.holding_qty
           ,oa.penalty_calc_standard
           ,oa.calc_standard
           ,'system'                                                                               AS created_by
           ,'system'                                                                               AS updated_by
           ,current_timestamp()                                                                    AS created_time
           ,current_timestamp()                                                                    AS updated_time
           ,'{last_date}'                                                                          AS ds
    FROM
    (
    	SELECT id
               ,trade_date
               ,balance_log_date
               ,ds
               ,asset_account_id
               ,substr(asset_account_id,2,9)            AS fund_account
               ,account_owner_id
               ,substr(account_owner_id,2,8)            AS client_id
               ,account_owner_name
               ,exchange_type                           AS market
               ,currency                                AS money_type
               ,auto_short_penalty
               ,adjust_short_penalty
               ,stock_id                                AS stock_id
               ,stock_code                              AS stock_code
               ,stock_name                              AS stock_name
               ,stock_name                              AS stock_english_name
               ,close_price                             AS last_price -- 这个价格还需要从行情去获取
               ,auto_short_qty+adjust_short_qty         AS holding_qty -- 证券数量
               ,0                                       AS fx_hk_rate -- '兑换港币汇率'
               ,auto_short_penalty+adjust_short_penalty AS short_penalty -- 总卖空罚息
               ,short_interest_rate                     AS short_rate -- 沽空利率
               ,0 penalty_calc_standard -- 罚息计费基准 
               ,fee_basic                               AS calc_standard -- 计费基准
        FROM {dwd}.{t_short_penalty_detail}
        WHERE ds = '{last_date}'
        AND status = 1 
    ) oa
    INNER JOIN {dws}.{t_account_owner_info} ob
    ON oa.client_id = ob.client_id AND oa.fund_account = ob.fund_account AND oa.ds = ob.ds
    LEFT JOIN {dws}.{t_stock_price_inf} oc
    ON oa.ds = oc.ds AND oa.market = oc.market_type AND oa.stock_code = oc.stock_code
    LEFT JOIN {dim}.{t_stock_basic_inf} od
    ON oa.ds = od.ds AND oa.market = od.exchange_type AND oa.stock_code = od.stock_code
    """

####==========================================================================Code===========================================================================================####

    # Create temporary view    
    #spark.sql(tmp_client_trade_inf).createOrReplaceTempView("tmp_client_trade_inf")
    #spark.sql(tmp_client_margin_inf).createOrReplaceTempView("tmp_client_margin_inf")
    #spark.sql(tmp_client_transfer).createOrReplaceTempView("tmp_client_transfer")

    # Load partition data
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql(f"insert overwrite table {ads}.{target_table} partition(ds)"
              + "\n"
              + tmp_customer_interest)

if __name__ == '__main__':
    main()



