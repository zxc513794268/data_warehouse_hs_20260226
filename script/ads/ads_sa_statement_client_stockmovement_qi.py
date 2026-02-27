#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# Program Name          : ads_sa_statement_client_stockmovement_qi.py
# Program Version       : V1.00
# Function Description  : ads Development Script
# Business Description  : Month statement-Securities Movement
# Parameter Description : 
# Execution Frequency   ：DAY
# Author                : Jacci.xie
# Create Date           : 2023-03-02
# Data Source           : dws_sas_trd_client_equity_action_di,dws_sas_pty_user_info_df,dim_sa_pub_trade_date_df
# Log                   :
# 1.2024/11/28 : 合规性要求&报表需求改造
#**************************************************************************************************
# CREATE EXTERNAL TABLE sahm_ads.ads_sa_statement_client_stockmovement_qi (
# init_date  STRING  COMMENT  '数据日期'
# ,season_date string  COMMENT  '季度日期'
# ,statement_date  STRING  COMMENT  '结单日期'
# ,trade_date  STRING  COMMENT  '交易日期'
# ,settle_date  STRING  COMMENT  '结算日期'
# ,member_id    string	comment  '用户id'
# ,client_id  STRING  COMMENT  '客户号'
# ,account_owner_id  STRING  COMMENT  'BSS客户号'
# ,capital_account  STRING  COMMENT  '资金账号'
# ,exchange_type  string  COMMENT  '市场类型'
# ,money_type  string  COMMENT  '币种'
# ,reference  string  COMMENT  '参考编号'
# ,items  string  COMMENT  '项目'
# ,stock_code string COMMENT  '股票代码'
# ,stock_name_en  string COMMENT  '股票英文名称'
# ,stock_name_sa  string COMMENT  '股票沙文名称'
# ,biz_desc   string COMMENT  '描述'
# ,in_out_amount  decimal(32,9)  COMMENT  '发生变动的实际数量'
# ,settlement_type string  COMMENT  '结单类型 1-日 2-月'
# ,created_by  string  COMMENT  '创建人'
# ,updated_by  string  COMMENT  '更新人'
# ,created_time	timestamp	COMMENT  '创建时间'
# ,updated_time	timestamp	COMMENT  '更新时间'
# ,`item_type` int comment '项目类型：1-股票/2-债券/3-基金'
# ,`funds_account` string COMMENT '基金账号'
# ,`items_sa` string COMMENT '项目-沙文'
# )COMMENT '证券流水'
# PARTITIONED BY (
#   ds string)
# ROW FORMAT SERDE 
#   'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe' 
# STORED AS INPUTFORMAT 
#   'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat' 
# OUTPUTFORMAT 
#   'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'

from pyspark.sql import SparkSession
import sys
import datetime

def main():
####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("ads_sa_statement_client_stockmovement_qi").enableHiveSupport().getOrCreate()

####====================================================================== Parameter =====================================================================================####
  
#defined variable
    last_date = str(sys.argv[1])
    quarter_choose = str(sys.argv[2]) if len(sys.argv) > 2  else ''
    target_table = 'ads_sa_statement_client_stockmovement_qi'
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim' 
    dws_sas_pty_user_info_df = 'dws_sas_pty_user_info_df'
    dwd_sas_pub_report_include_biz_code_df = 'dwd_sas_pub_report_include_biz_code_df'
    #dws_sas_trd_client_branch_stockjour_di = 'dwd_sas_asdws_sas_trd_client_branch_stockjour_di_di'
    #t_us_branch_detail_holding_log = 'dwd_sas_ast_us_branch_detail_holding_log_di'
    dws_sas_trd_client_branch_stockjour_di = 'dws_sas_trd_client_branch_stockjour_di'
    t_stock_basic_inf = 'dim_sa_pub_stock_basic_inf_df'
    dim_sa_pub_trade_date_df = 'dim_sa_pub_trade_date_df'
    dwd_sas_trd_statement_shares_info_di = 'dwd_sas_trd_statement_shares_info_di'
    dwd_sas_trd_statement_base_info_di='dwd_sas_trd_statement_base_info_di'


    if quarter_choose == "cur":
        print("执行当前季度结单跑数")
        prev_season_first_day = spark.sql(f"select trunc('{last_date}','QUARTER') as prev_season_first_day").collect()[0].prev_season_first_day
        prev_season_last_day = last_date
    else:
        print("执行上一个季度结单跑数")
        prev_season_first_day = spark.sql(f"select trunc(add_months('{last_date}',-3),'QUARTER') as prev_season_first_day").collect()[0].prev_season_first_day
        prev_season_last_day = spark.sql(f"select date_sub(trunc('{last_date}','QUARTER'),1) as prev_season_last_day").collect()[0].prev_season_last_day
    # 季结单所在季度最后一天
    last_mon_date = spark.sql(f"select last_day(add_months(trunc('{prev_season_first_day}','QUARTER'),2))  as last_mon_date  ").collect()[0].last_mon_date
    # 季结单所在季度最后一个营业日
    last_season_init_day = spark.sql(f"select max(trade_date) as last_season_init_day from {dim}.{dim_sa_pub_trade_date_df}  where trade_date <= '{last_mon_date}'  and sa_settle_status+us_settle_status+fund_trade_status >0").collect()[0].last_season_init_day
    fund_season_day = spark.sql(f"select max(trade_date) as fund_season_day from {dim}.{dim_sa_pub_trade_date_df}  where trade_date <= '{last_mon_date}'  and fund_trade_status<>0").collect()[0].fund_season_day
####=========================================================================SQL==========================================================================================####  
	
    tmp_client_stock_moverment_inf_qi = f"""
    SELECT  distinct '{last_mon_date}'                                      AS init_date
           ,concat(year('{prev_season_first_day}'),'-0',quarter('{prev_season_first_day}'))  AS season_date
           ,'{last_season_init_day}'                                           AS statement_date
           ,oa.trade_date
           ,oa.settle_date
           ,oa.member_id
           ,oa.client_id
           ,oa.account_owner_id
           ,oa.fund_account                                                    AS capital_account
           ,oa.exchange_type
           ,oa.money_type
           ,oa.reference
       --    ,concat('# ',oa.stock_code,' ',nvl(oa.stock_name_en,''),' ',nvl(oa.biz_desc,'')) AS items
           ,concat(nvl(oa.bia_type_name_en,''),'(',nvl(oa.stock_code,''),' ',nvl(oa.stock_name_en,''),')') AS items
           ,oa.stock_code
           ,oa.stock_name_en
           ,oa.stock_name_sa
           ,oa.biz_desc
           ,oa.occur_quantity                                                  AS in_out_amount
           ,'3'                                                                AS settlement_type
           ,'system'                                                           AS created_by
           ,'system'                                                           AS updated_by
           ,current_timestamp()                                                AS created_time
           ,current_timestamp()                                                AS updated_time
           ,1                                                                  as item_type
           ,oa.funds_account                                                   as funds_account
           ,concat(nvl(oa.bia_type_name_sa,''),'(',nvl(oa.stock_code,''),' ',nvl(oa.stock_name_sa,''),')') AS items_sa
           ,'{last_mon_date}'                                                  AS ds
    FROM
    (
        SELECT  a.trade_date
               ,a.settle_date
               ,a.member_id
               ,a.client_id
               ,a.account_owner_id
               ,a.fund_account
               ,a.exchange_type
               ,a.money_type
               ,a.reference
               ,a.transfer_biz_type
               ,a.stock_code
               ,a.stock_name_en
               ,a.stock_name_sa
               ,a.biz_desc
               ,nvl(ob.english_name,'')                                        AS bia_type_name_en
               ,nvl(ob.name_gccs,'')                                           AS bia_type_name_sa
               ,a.occur_quantity
               ,'3'                                                            AS settlement_type
               ,1                                                              AS item_type
               ,NULL                                                           AS funds_account
        FROM 
        (
            SELECT  a.trade_date
                   ,a.balance_log_date                                         AS settle_date
                   ,a.member_id
                   ,a.client_id
                   ,a.account_owner_id
                   ,a.fund_account
                   ,a.exchange_type
                   ,''                                                         AS money_type
                   ,a.id                                                       AS reference
                   ,a.transfer_biz_type
                   ,a.stock_code
                   ,a.stock_name_en
                   ,a.stock_name_sa
                   ,a.biz_desc
                   ,a.end_settle_quantity-a.settle_quantity + a.settle_t1_quantity+a.settle_t2_quantity+ a.settle_tn_quantity+a.settle_overdue_quantity AS occur_quantity
            FROM {dws}.{dws_sas_trd_client_branch_stockjour_di} a
            WHERE a.status <> -99
            AND a.ds >= '{prev_season_first_day}' 
            AND a.ds <= '{prev_season_last_day}'
            AND a.status <> 7
        ) a
        JOIN {dwd}.{dwd_sas_pub_report_include_biz_code_df} ob
        ON a.transfer_biz_type = ob.biz_code AND ob.status <> - 99 AND ob.report_no = 9999 AND ob.biz_code_type = 2 
        UNION ALL
        SELECT  a.trade_date
               ,a.settlement_date                                                                   AS settle_date
               ,user_info.member_id                                                                 AS member_id
               ,user_info.client_id                                                                 AS client_id
               ,user_info.account_owner_id                                                          AS account_owner_id
               ,funds_info.fund_account                                                             AS fund_account
               ,'P'                                                                                 AS exchange_type
               ,a.ccy                                                                               AS money_type
               ,a.reference                                                                         AS reference
               ,NULL                                                                                AS transfer_biz_type
               ,a.item_code                                                                         AS stock_code
               ,a.item_english                                                                      AS stock_name_en
               ,a.item_chinese                                                                      AS stock_name_sa
               ,a.remark                                                                            AS biz_desc
               ,a.remark                                                                            AS bia_type_name_en
               ,a.remark                                                                            AS bia_type_name_sa
               ,a.units                                                                             AS occur_quantity
               ,'3'                                                                                 AS settlement_type
               ,3                                                                                   AS item_type
               ,a.funds_account                                                                     AS funds_account
        FROM 
        (
            SELECT
                statement_date
                ,account_number as hs_no
                ,funds_account
                ,trade_date
                ,settlement_date
                ,statement_date
                ,date_type
                ,reference
                ,item_code
                ,item_english
                ,item_chinese
                ,item_chinese_tradition
                ,item_type
                ,series
                ,ccy
                ,units
                ,transaction_type
                ,move_date_time
                ,status
                ,remark
            FROM {dwd}.{dwd_sas_trd_statement_shares_info_di}
            WHERE ds='{fund_season_day}'
            and date_type=2
            and status=1
        ) a
        LEFT JOIN
        (
            SELECT
                 base_money_account_id  as fund_account
                 ,max(funds_account)    as funds_account
            FROM {dwd}.{dwd_sas_trd_statement_base_info_di}
            WHERE ds='{fund_season_day}'
            and date_type=2
            and status=1
            group by base_money_account_id
        ) funds_info
        on a.funds_account = funds_info.funds_account
        LEFT JOIN
        (
            select
                hs_no
                ,max(member_id) as member_id
                ,substr(max(bss_id),2) as client_id
                ,max(bss_id)    as account_owner_id
            from {dws}.{dws_sas_pty_user_info_df}
            group by hs_no
        ) user_info
        on a.hs_no = user_info.hs_no
    ) oa
    """

    # Create temporary view  
    #spark.sql(tmp_client_stock_moverment_inf_qi).createOrReplaceTempView("tmp_client_stock_moverment_inf_qi")

    # Load partition data
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")	

    #if last_date == last_mon_date:
    spark.sql(f"insert overwrite table {ads}.{target_table} partition(ds)"
              + "\n"
              + tmp_client_stock_moverment_inf_qi)

if __name__ == '__main__':
    main()