#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# Program Name          : ads_sa_statement_client_cashmovement_qi.py
# Program Version       : V1.00
# Function Description  : ads Development Script
# Business Description  : Daily statement-fund flow
# Parameter Description : 
# Execution Frequency   ：DAY
# Author                : Jacci.xie
# Create Date           : 2023-03-02
# Data Source           : dwd_sas_trd_money_account_balance_log_di,dim_sa_pub_settle_exchange_rate_df,dws_sas_pty_user_info_df,dwd_sas_pub_report_include_biz_code_df,dwd_sas_trd_trade_view_for_app_di,dwd_sas_ast_asset_money_balance_pat_di,dim_sa_pub_stock_basic_inf_df
# Log                   :
# 1.2024/11/28 : 合规性要求&报表需求改造
#**************************************************************************************************
# CREATE EXTERNAL TABLE sahm_ads.ads_sa_statement_client_cashmovement_qi (
# init_date  string  COMMENT  '数据日期'
# ,season_date string  COMMENT  '季度日期'
# ,statement_date  STRING  COMMENT  '结单日期'
# ,trade_date  STRING  COMMENT  '交易日期'
# ,settle_date STRING  COMMENT  '结算日期'
# ,settlement_type  STRING  COMMENT  '结算类型：1-日  2-月'
# ,member_id  STRING  COMMENT  '用户号'
# ,client_id  STRING  COMMENT  '客户号'
# ,account_owner_id STRING  COMMENT  '恒生号'
# ,capital_account  STRING  COMMENT  '资金账号'
# ,money_type  string  COMMENT  '币种'
# ,exchange_type  string  COMMENT  '市场类型'
# ,reference  string  COMMENT  '参考编号'
# ,items  string  COMMENT  '项目'
# ,entrust_side string  COMMENT  '交易方向'
# ,stock_code string COMMENT  '股票代码'
# ,stock_name string COMMENT  '股票名称'
# ,stock_name_en  string  COMMENT  '沙股中文名称'
# ,stock_name_sa  string  COMMENT  '沙股英文名称'
# ,total_quantity decimal(32,9) COMMENT  '数量'
# ,average_price  decimal(32,9) COMMENT  '均价'
# ,debit_credit_amount  decimal(32,9)  COMMENT  '借贷'
# ,begin_cash_balance   decimal(32,9)  COMMENT  '期初余额'
# ,cash_balance   decimal(32,9)  COMMENT  '期末现金余额'
# ,local_begin_cash_balance  decimal(32,9)  COMMENT  '等值期初结余'
# ,local_cash_balance  decimal(32,9)  COMMENT  '等值结余'
# ,created_by  string  COMMENT  '创建人'
# ,updated_by  string  COMMENT  '更新人'
# ,created_time timestamp COMMENT  '创建时间'
# ,updated_time timestamp COMMENT  '更新时间'
# ,`items_sa` string COMMENT '项目-沙文'
# )COMMENT '资金流水'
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
from pyspark.sql.functions import  udf
from decimal import Decimal

def delete_extra_zero(num):
     return num.to_integral() if num == num.to_integral() else num.normalize()

def main():
####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("ads_sa_statement_client_cashmovement_qi").enableHiveSupport().getOrCreate()

####====================================================================== Parameter =====================================================================================####
  
#defined variable  
    last_date = str(sys.argv[1])
    quarter_choose = str(sys.argv[2]) if len(sys.argv) > 2  else ''
    target_table = 'ads_sa_statement_client_cashmovement_qi' 
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim' 
    #t_trd_money_account_balance_log = 'dwd_sas_trd_money_account_balance_log_di'
    dim_sa_pub_settle_exchange_rate_df = 'dim_sa_pub_settle_exchange_rate_df'  
    dim_sa_pub_trade_date_df = 'dim_sa_pub_trade_date_df'
    t_user_info = 'dws_sas_pty_user_info_df'
    dwd_sas_pub_report_include_biz_code_df = 'dwd_sas_pub_report_include_biz_code_df'
    #t_trd_trade_view_for_app = 'dwd_sas_trd_trade_view_for_app_di'
    #t_asset_money_balance_pat = 'dwd_sas_ast_asset_money_balance_pat_di'
    dim_sa_pub_stock_basic_inf_df = 'dim_sa_pub_stock_basic_inf_df'
    dws_sas_trd_client_fund_jour_di = 'dws_sas_trd_client_fund_jour_di'
    dws_sas_ast_client_fund_inf_di = ' dws_sas_ast_client_fund_inf_di'
    dws_sas_trd_client_trade_success_detail_di = 'dws_sas_trd_client_trade_success_detail_di'
    dws_sas_trd_settlement_trade_detail_di = 'dws_sas_trd_settlement_trade_detail_di'

    if quarter_choose == "cur":
        print("执行当前季度结单跑数")
        prev_season_first_day = spark.sql(f"select trunc('{last_date}','QUARTER') as prev_season_first_day").collect()[0].prev_season_first_day
        prev_season_last_day = last_date
    else:
        print("执行上一个季度结单跑数")
        prev_season_first_day = spark.sql(f"select trunc(add_months('{last_date}',-3),'QUARTER') as prev_season_first_day").collect()[0].prev_season_first_day
        prev_season_last_day = spark.sql(f"select date_sub(trunc('{last_date}','QUARTER'),1) as prev_season_last_day").collect()[0].prev_season_last_day
    first_season_init_day = spark.sql(f"select min(trade_date) as first_season_init_day from {dim}.{dim_sa_pub_trade_date_df}  where trade_date >= '{prev_season_first_day}'  and sa_settle_status+us_settle_status+fund_trade_status >0").collect()[0].first_season_init_day
    # last_mon_date-季结单所在季度最后一天
    last_mon_date = spark.sql(f"select last_day(add_months(trunc('{prev_season_first_day}','QUARTER'),2))  as last_mon_date  ").collect()[0].last_mon_date
    # 获取美股&沙股&基金在结单季度最后一个营业日
    last_balance_date = spark.sql(f"""
    select max(trade_date) as last_balance_date from {dim}.{dim_sa_pub_trade_date_df} 
    where trade_date<= '{last_mon_date}'  
    and (sa_trade_status  <> '0' or us_trade_status  <> '0' or fund_trade_status<>'0')
    """).select("last_balance_date").rdd.max()[0]
    last_season_init_day = spark.sql(f"select max(trade_date) as last_season_init_day from {dim}.{dim_sa_pub_trade_date_df}  where trade_date <= '{prev_season_last_day}'  and sa_settle_status+us_settle_status+fund_trade_status >0").collect()[0].last_season_init_day
    last_last_season_init_day = spark.sql(f"select max(trade_date) as last_last_season_init_day from {dim}.{dim_sa_pub_trade_date_df}  where trade_date < '{prev_season_first_day}' and us_settle_status >0").collect()[0].last_last_season_init_day
    # 1 USD = 4.43 MYR
    us_rate = spark.sql(f"select rate from {dim}.{dim_sa_pub_settle_exchange_rate_df} where balance_log_date <= '{last_season_init_day}' and exchange_rate_type = 2 and origin_money_type = 4 and dest_money_type = 32 and calculate_method = 0 order by balance_log_date desc limit 1").collect()[0].rate
    print("us_rate:"+str(us_rate))
    # 1 HKD = 4.56 MYR
    hk_rate = spark.sql(f"select rate from {dim}.{dim_sa_pub_settle_exchange_rate_df} where balance_log_date <= '{last_season_init_day}' and exchange_rate_type = 2 and origin_money_type = 2 and dest_money_type = 32 and calculate_method = 0 order by balance_log_date desc limit 1").collect()[0].rate
    print("hk_rate:"+str(hk_rate))

####=========================================================================SQL==========================================================================================####  
    # 数值无意义0去除UDF
    spark.udf.register("delete_extra_zeroUDF", delete_extra_zero)
    # Get monthly cash flow:
    # 1.transaction flow : from table <dwd_mas_trd_trade_view_for_app_di>,Pay attention to get the delivered data
    # 2.Non-transactional flow：from table <dwd_mas_trd_money_account_balance_log_di>
    tmp_client_cash_moverment_inf_qi = f"""
    SELECT  t.settle_date                                  AS init_date
          ,concat(year('{prev_season_first_day}'),'-0',quarter('{prev_season_first_day}'))  AS season_date
          ,'{last_balance_date}'                                AS statement_date
          ,t.trade_date
          ,t.statement_date as settle_date
          ,t.settlement_type
          ,t.member_id
          ,t.client_id
          ,t.account_owner_id
          ,t.fund_account                                                      AS capital_account
          ,t.money_type
          ,t.exchange_type
          ,t.reference
          ,t.items
          ,case when t.entrust_side IN (1,3) THEN 'BUY'
                 when t.entrust_side IN (2,4) THEN 'SELL' END AS  entrust_side
          ,t.stock_code
          ,t.stock_name
          ,t.stock_name_en
          ,t.stock_name_sa
          ,t.total_quantity
          ,t.average_price
          ,t.debit_credit_amount
          ,nvl(t.begin_cash_balance,0)                                         AS begin_cash_balance
          ,nvl(t.end_cash_balance,0)                                           AS cash_balance
          ,nvl(IF(t.money_type='SAR',1,change_rate.rate),0)*nvl(t.begin_cash_balance,0) AS local_begin_cash_balance
          ,nvl(IF(t.money_type='SAR',1,change_rate.rate),0)*nvl(t.end_cash_balance,0)   AS local_cash_balance
          ,'system'                                                            AS created_by
          ,'system'                                                            AS updated_by
          ,current_timestamp()                                                 AS created_time
          ,current_timestamp()                                                 AS updated_time
          ,t.items_sa
          ,'{last_mon_date}'                                                   AS ds
    FROM
    (
     SELECT  a.statement_date
            ,a.trade_date
            ,a.settle_date
            ,a.settlement_type
            ,a.member_id
            ,a.client_id
            ,a.account_owner_id
            ,a.fund_account
            ,a.money_type
            ,a.exchange_type
            ,a.reference
            ,a.entrust_side
            ,a.stock_code
            ,a.stock_name
            ,a.stock_name_en
            ,a.stock_name_sa
            ,a.total_quantity
            ,a.average_price
            ,a.items
            ,a.debit_credit_amount
            ,nvl(c.bef_money_holding_balance,0) AS begin_cash_balance
            ,nvl(c.money_holding_balance,0) AS end_cash_balance
            ,a.items_sa
     FROM
     (
      -- transaction flow
      SELECT  t1.statement_date                                                          AS statement_date
             ,t1.trade_date
             ,case when t1.exchange_type = 'P' then t3.next_us_trade_date else t1.settle_date end as settle_date
             ,'3'                                                                                 AS settlement_type 
             ,t1.member_id
             ,t1.client_id
             ,t1.account_owner_id
             ,t1.fund_account
             ,t1.money_type
             ,t1.exchange_type
             ,t1.reference 
             ,t1.entrust_side
             ,t1.stock_code
             ,t1.stock_name
             ,t2.stock_name_en
             ,t2.stock_name_sa
             ,t1.total_quantity
             ,t1.average_price
             ,CASE WHEN t1.entrust_side IN (1,3) THEN concat('BUY #',t1.stock_code,' ',coalesce(t2.stock_name_en,t1.stock_name,''),' ',t1.total_quantity_join,'@',t1.average_price_join,' ','Settlement')
                  WHEN t1.entrust_side IN (2,4) THEN concat('SELL #',t1.stock_code,' ',coalesce(t2.stock_name_en,t1.stock_name,''),' ',t1.total_quantity_join,'@',t1.average_price_join,' ','Settlement') END AS items
             ,CASE WHEN t1.entrust_side IN (1,3) THEN concat('الشراء #',t1.stock_code,' ',coalesce(t2.stock_name_sa,t1.stock_name,''),' ',t1.total_quantity_join,'@',t1.average_price_join,' ','التسوية')
                  WHEN t1.entrust_side IN (2,4) THEN concat('البيع #',t1.stock_code,' ',coalesce(t2.stock_name_sa,t1.stock_name,''),' ',t1.total_quantity_join,'@',t1.average_price_join,' ','التسوية') END AS items_sa
             ,CASE WHEN t1.entrust_side IN (1,3) THEN -1*t1.settle_amount
                  WHEN t1.entrust_side IN (2,4) THEN t1.settle_amount  ELSE t1.settle_amount END AS debit_credit_amount
      FROM
      (
            -- us  
            SELECT  t.date_back_fund AS statement_date
                ,t.trade_date
                ,t.date_back_fund         AS settle_date
                ,'3'                                                                                 AS settlement_type 
                ,t.member_id
                ,t.client_id
                ,t.account_owner_id
                ,t.fund_account
                ,t.money_type                                                                        AS money_type
                ,t.exchange_type
                ,t.sequence_no as id
                ,concat(substr(t.date_back_fund,1,4),'-',lpad(t.sequence_no,'12','0'))      AS reference 
                ,t.entrust_bs as entrust_side
                ,t.stock_code
                ,t.stock_name
                ,t.total_quantity
                ,t.average_price
                ,delete_extra_zeroUDF(t.total_quantity) as total_quantity_join
                ,round(t.average_price,4) as average_price_join
                ,t.clear_balance as settle_amount
                ,t.balance_log_date
            FROM {dws}.{dws_sas_trd_client_trade_success_detail_di} t
            WHERE 1=1 
            AND t.date_back_fund >= '{last_last_season_init_day}'
            AND t.date_back_fund <= '{prev_season_last_day}'
            AND t.ds >= date_sub('{prev_season_first_day}', 10)
            AND t.ds <= date_sub('{prev_season_last_day}', -10) 
            AND t.exchange_type = 'P'
    
            UNION ALL 
            -- sa  transaction flow
            SELECT  t.settlement_date AS statement_date
                ,t.trade_date
                ,t.settlement_date          AS settle_date
                ,'3'                                                                                AS settlement_type 
                ,t.member_id
                ,t.client_id
                ,t.account_owner_id
                ,t.fund_account
                ,t.money_type                                                                       AS money_type
                ,t.exchange_type
                ,t.id as id
                ,concat(substr(t.settlement_date,1,4),'-',lpad(t.id,'12','0'))             AS reference 
                ,t.entrust_bs as entrust_side
                ,t.stock_code
                ,t.stock_name
                ,t.current_settle_quantity as total_quantity
                ,t.price as average_price
                ,delete_extra_zeroUDF(t.current_settle_quantity)    as total_quantity_join
                ,round(t.price,4)                      as average_price_join
                ,t.current_settle_net_amount as settle_amount
                ,t.settlement_date as balance_log_date
            FROM {dws}.{dws_sas_trd_settlement_trade_detail_di} t
            WHERE 1=1 
            AND t.settlement_date >= '{prev_season_first_day}'
            AND t.settlement_date <= '{prev_season_last_day}'
            AND t.ds >= date_sub('{prev_season_first_day}', 10)
            AND t.ds <= date_sub('{prev_season_last_day}', -10) 
            AND t.settlement_status in(1,6)
            AND t.settlement_status <> -99
      )t1
      LEFT JOIN {dim}.{dim_sa_pub_stock_basic_inf_df} t2
      ON t1.stock_code = t2.stock_code AND t1.exchange_type = t2.exchange_type AND t1.balance_log_date = t2.ds
      LEFT JOIN (
      select trade_date,balance_log_date as next_us_trade_date
         from {dws}.{dws_sas_trd_client_fund_jour_di}
        where ds >= date_sub('{prev_season_first_day}', 10)
          and ds <=  date_sub('{prev_season_last_day}', -10) 
          and transfer_biz_type = 82
          and MONEY_TYPE = 'USD'
        group by trade_date,balance_log_date
      )t3 on t1.settle_date = t3.trade_date 
      UNION ALL
      -- Non-trading capital flow
      SELECT  a.balance_log_date AS statement_date
             ,a.balance_log_date AS trade_date
             ,a.balance_log_date AS settle_date
             ,'3'                AS settlement_type 
             ,a.member_id
             ,a.client_id
             ,a.account_owner_id 
             ,a.fund_account
             ,a.money_type         AS money_type
             ,a.exchange_type
             ,a.serial_no               AS reference
             ,'' as entrust_side
             ,'' as stock_code
             ,'' as stock_name
             ,'' as stock_name_en
             ,'' as stock_name_sa
             ,0 as total_quantity
             ,0 as average_price
             ,case when a.stock_code is not null then concat(nvl(aa.english_name,''),' ( ',a.stock_code,' )') 
                else nvl(aa.english_name,'')  end AS items
             ,case when a.stock_code is not null then concat(nvl(aa.name_gccs,''),' ( ',a.stock_code,')') 
                else nvl(aa.name_gccs,'') end AS items_sa
             ,a.occur_balance       AS debit_credit_amount
      FROM {dws}.{dws_sas_trd_client_fund_jour_di} a
      JOIN {dwd}.{dwd_sas_pub_report_include_biz_code_df} aa
      ON a.transfer_biz_type = aa.biz_code AND aa.status <> -99 AND aa.report_no = 8888 and aa.biz_data_type = 1
      WHERE 1=1 
      AND a.ds >= '{prev_season_first_day}'
      AND a.ds <= '{prev_season_last_day}'
      AND a.status <> 7
     ) a
     left join (
        select ds,
              balance_log_date,
              client_id,
              fund_account,
              money_type,
              current_balance as money_current_balance,
              money_holding_balance,
              nvl(lag(current_balance,1) over (partition by fund_account,money_type order by balance_log_date),0) as bef_money_current_balance,
              nvl(lag(money_holding_balance,1) over (partition by fund_account,money_type order by balance_log_date),0) as bef_money_holding_balance
        from {dws}.{dws_sas_ast_client_fund_inf_di}
      where ds >= date_sub('{first_season_init_day}',5)
         and ds <= date_sub('{last_season_init_day}',-5)
         and ds = balance_log_date
     )c on a.fund_account = c.fund_account AND a.money_type = c.money_type AND a.settle_date = c.balance_log_date
    ) t 
    LEFT JOIN 
    (
        SELECT  origin_currency
                ,rate
        from
        (
        SELECT  origin_currency
                ,rate
                ,row_number() over(partition by origin_currency order by balance_log_date desc) as rn
        FROM {dim}.{dim_sa_pub_settle_exchange_rate_df}
        WHERE balance_log_date <= '{last_season_init_day}'
        AND exchange_rate_type = 2
        AND dest_money_type = 32
        AND calculate_method = 0
        ) t 
        where  t.rn=1
    ) change_rate 
    ON t.money_type=change_rate.origin_currency
    where t.settle_date <= '{prev_season_last_day}'
    """ 
####==========================================================================Code===========================================================================================####

    # Create temporary view  
    #spark.sql(tmp_client_cash_moverment_inf_qi).createOrReplaceTempView("tmp_client_cash_moverment_inf_qi")

    # Load partition data
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
        
    #if last_date == last_mon_date:

    spark.sql(f"insert overwrite table {ads}.{target_table} partition(ds)"
              + "\n"
              + tmp_client_cash_moverment_inf_qi)

if __name__ == '__main__':
    main()
