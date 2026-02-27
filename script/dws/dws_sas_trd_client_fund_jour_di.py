#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# Program Name          : dws_sas_trd_client_fund_jour_di.py
# Program Version       : V1.00
# Function Description  : dws Development Script
# Business Description  : fund flow
# Parameter Description : 
# Execution Frequency   ：DAY
# Author                : Jacci.xie
# Create Date           : 2023-03-02
# Data Source           : dwd_sas_trd_money_account_balance_log_di,dwd_sas_trd_trade_view_for_app_di,dwd_sas_ast_asset_money_balance_pat_di,dim_sa_pub_trade_date_df
# Log                   :
#**************************************************************************************************
#CREATE EXTERNAL TABLE sahm_dws.dws_sas_trd_client_fund_jour_di (
# id  string  COMMENT  '资金流水id'
# ,init_date  STRING  COMMENT  '数据日期'
# ,trade_date  STRING  COMMENT  '交易日期'
# ,settle_date  STRING  COMMENT  '结算日期'
# ,effective_date  STRING  COMMENT  '生效日期'
# ,account_owner_id STRING  COMMENT  '柜台客户id'
# ,member_id  STRING  COMMENT  '用户id'
# ,client_id  STRING  COMMENT  '客户号'
# ,fund_account  STRING  COMMENT  '资金账号'
# ,money_type  string  COMMENT  '币种'
# ,exchange_type  string  COMMENT  '市场类型'
# ,occur_balance  decimal(32,9)   COMMENT  '发生金额'
# ,begin_cash_balance   decimal(32,9)   COMMENT  '期初当前余额'
# ,cash_balance   decimal(32,9)   COMMENT  '期末当前余额'
# ,bef_money_holding_balance  decimal(32,9)   COMMENT  '期初已交收余额'
# ,money_holding_balance  decimal(32,9)   COMMENT  '已交收余额'
# ,settle_t1_amount  decimal(32,9)  COMMENT  't1待交收额'
# ,stock_code string COMMENT  '股票代码'
# ,stock_name string COMMENT  '股票名称'
# ,stock_name_en string COMMENT  '股票英文名称'
# ,total_quantity decimal(32,9)  COMMENT  '总成交数量'
# ,average_price decimal(32,9)  COMMENT  '均价'
# ,balance decimal(32,9)  COMMENT  '交易额'
# ,settle_balance decimal(32,9)  COMMENT  '清算交易额'
# ,transfer_biz_type string COMMENT  '业务类型'
# ,other_biz_code string COMMENT  '业务编码'
# ,biz_desc string COMMENT  '业务描述'
# ,remark string COMMENT  '备注说明'
# ,occur_time  string COMMENT  '发生时间'
# ,serial_no string COMMENT  '序列号'
# ,from_source_id int COMMENT  '上游id'
# ,from_source_type int COMMENT  '上游类型'
# ,balance_log_date string COMMENT  '营业日'
# ,end_money_current_balance decimal(32,9) COMMENT '期末当前余额' 
# ,end_money_out_freeze_amount decimal(32,9) COMMENT '期末交易冻结' 
# ,end_law_freeze_asset_balance decimal(32,9) COMMENT '期末法务冻结'
# ,end_other_freeze_asset_balance decimal(32,9) COMMENT '期末其他非交易冻结' 
# ,end_money_out_today decimal(32,9) COMMENT '期末今日买入股票出帐累计'
# ,end_money_in_today decimal(32,9) COMMENT '期末今日卖出股票入账累计'
# ,end_penalty decimal(32,9) COMMENT '期末罚息'
# ,end_inflated_amount decimal(32,9) COMMENT '期末虚增金额'
# ,transfer_direction int COMMENT '资金变动方向'
# ,verify_md5 string COMMENT '有效签名串'
# ,end_credit_limit decimal(32,9) COMMENT '期末透支额度'
# ,end_margin_limit decimal(32,9) COMMENT '期末融资限额' 
# ,end_need_settle_in_from_party decimal(32,9) COMMENT '未交收金额'
# ,end_money_holding_balance decimal(32,9) COMMENT '已交收金额'
# ,bfo_money_current_balance decimal(32,9) COMMENT '期初当前余额'
# ,bfo_money_out_freeze_amount decimal(32,9) COMMENT '期初交易冻结'
# ,bfo_law_freeze_asset_balance decimal(32,9) COMMENT '期初法务冻结' 
# ,bfo_other_freeze_asset_balance decimal(32,9) COMMENT '期初其他非交易冻结'
# ,bfo_money_out_today decimal(32,9) COMMENT '期初今日买入股票出帐累计'
# ,bfo_money_in_today decimal(32,9) COMMENT '期初今日卖出股票入帐累计' 
# ,bfo_penalty decimal(32,9) COMMENT '期初罚息'
# ,bfo_inflated_amount decimal(32,9) COMMENT '期初虚增金额' 
# ,bfo_credit_limit decimal(32,9) COMMENT '期初透支额度'
# ,bfo_margin_limit decimal(32,9) COMMENT '期初融资额度'
# ,bfo_need_settle_in_from_party decimal(32,9) COMMENT '期初未交收'
# ,bfo_money_holding_balance decimal(32,9) COMMENT 'None'
# ,from_source_sub_id bigint COMMENT '来源业务数据子项' 
# ,bfo_credit_limit_expiry_date bigint COMMENT 'None'
# ,end_credit_limit_expiry_date bigint COMMENT 'None'
# ,bfo_margin_limit_expiry_date bigint COMMENT 'None'
# ,end_margin_limit_expiry_date bigint COMMENT 'None' 
# ,entrust_way bigint COMMENT '委托方式,参见EntrustWayConstant' 
# ,our_account_short_code string COMMENT '公司银行代码' 
# ,our_account_code_from_bank string COMMENT '公司银行卡号银行账号' 
# ,notes string COMMENT '备注'
# ,operator_id bigint COMMENT '操作员ID'
# ,operator_name string COMMENT '操作员姓名' 
# ,login_id string COMMENT '操作员登录帐号' 
# ,bfo_short_penalty decimal(32,9) COMMENT '前沽空罚息'
# ,end_short_penalty decimal(32,9) COMMENT '后沽空罚息' 
# ,bfo_third_party_buy_power decimal(32,9) COMMENT '期初第三方购买力' 
# ,end_third_party_buy_power decimal(32,9) COMMENT '期末第三方购买力'
# ,status   string COMMENT  '流水状态默认为normal=1,delete =-99'
# ,created_by  string  COMMENT  '创建人'
# ,updated_by  string  COMMENT  '更新人'
# ,created_time timestamp COMMENT  '创建时间'
# ,updated_time timestamp COMMENT  '更新时间'
# )COMMENT '资金流水'
# PARTITIONED BY (
#   ds string)
# ROW FORMAT SERDE 
#   'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe' 
# STORED AS INPUTFORMAT 
#   'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat' 
# OUTPUTFORMAT 
#   'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
# LOCATION
#   's3a://sa-hs-onedata-feature/batch/sahm_dws/dws_sas_trd_client_fund_jour_di';
################################################################################
# LOG:20250411 @byron.wu 增加沙特基金流水类型处理如下
# 541　沙特-申購基金
# 542　沙特-取消申購基金
# 543　沙特-贖回基金
# 544　沙特-取消贖回基金
# 545　修正基金申購/贖回
# 546　修正基金申購/贖回
# 547　沙特-基金分派股息
# 548　修正基金分派股息
# 549　修正基金分派股息
# 550　沙特-申購基金申購費
# 551　沙特-申購基金申購費-VAT
# 552　沙特-退回申購基金申購費
# 553　沙特-退回申購基金申購費-VAT
# 554　沙特-贖回基金贖回費
# 555　沙特-贖回基金贖回費-VAT
# 556　沙特-退贖回基金贖回費
# 557　沙特-退贖回基金贖回費-VAT
################################################################################

from pyspark.sql import SparkSession
import sys
import datetime

def main():
####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("dws_sas_trd_client_fund_jour_di").enableHiveSupport().getOrCreate()

####====================================================================== Parameter =====================================================================================####
  
#defined variable  
    last_date = str(sys.argv[1])
    target_table = 'dws_sas_trd_client_fund_jour_di'  
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    dim = 'sahm_dim' 
    t_trd_money_account_balance_log = 'dwd_sas_trd_money_account_balance_log_di'
    t_trd_trade_view_for_app = 'dwd_sas_trd_trade_view_for_app_di'
    t_asset_money_balance_pat = 'dwd_sas_ast_asset_money_balance_pat_di'
    t_dim_trade_date = 'dim_sa_pub_trade_date_df'
    t_stock_basic_inf = 'dim_sa_pub_stock_basic_inf_df'
    dwd_sas_acc_customer_fund_account_df = 'dwd_sas_acc_customer_fund_account_df'
    
    
#Query variable
    # Get the previous business day
    last_trade_date = spark.sql(f"select max(trade_date) as trade_date from {dim}.{t_dim_trade_date} where trade_date < '{last_date}' and sa_trade_status <> 0 ").collect()[0].trade_date
    last_balance_log_date = spark.sql(f"select max(trade_date) as trade_date from {dim}.{t_dim_trade_date} where trade_date < '{last_date}' and sa_settle_status+us_settle_status >0 ").collect()[0].trade_date
    last_last_trade_date = spark.sql(f"select max(trade_date) as trade_date from {dim}.{t_dim_trade_date} where trade_date < '{last_trade_date}' and sa_trade_status <> 0 ").collect()[0].trade_date
    last_last_balance_log_date = spark.sql(f"select max(trade_date) as trade_date from {dim}.{t_dim_trade_date} where trade_date < '{last_balance_log_date}' and sa_settle_status+us_settle_status >0 ").collect()[0].trade_date
    
####=========================================================================SQL==========================================================================================####  
 
    tmp_client_fundjour_inf = f"""
    SELECT  distinct a.id 
           ,a.balance_log_date AS init_date
           ,a.trade_date
           ,b.clear_date                AS settle_date
           ,a.effective_date
           ,a.account_owner_id          AS account_owner_id
           ,d.member_id as member_id
           ,a.client_id
           ,a.fund_account
           ,a.currency                  AS money_type
           ,a.exchange_type             AS exchange_type
           ,a.add_amount                AS occur_balance
           ,c.bef_money_current_balance as begin_cash_balance
           ,c.money_current_balance as cash_balance
           ,c.bef_money_holding_balance as bef_money_holding_balance
           ,c.money_holding_balance as money_holding_balance
           ,c.settle_t1_amount
           ,case 
                when a.transfer_biz_type between 541 and 557 then get_json_object(a.features,'$.productIsin')
                else coalesce(b.stock_code,get_json_object(a.features,'$.securityCode')) end AS stock_code
           ,case 
                when a.transfer_biz_type between 541 and 557 then get_json_object(a.features,'$.productNameSa')
                else b.stock_name    end         AS stock_name
           ,case 
                when a.transfer_biz_type between 541 and 557 then get_json_object(a.features,'$.productNameEn')
                else b.stock_name_en end         AS stock_name_en
           ,b.total_quantity
           ,b.average_price
           ,b.gloss_amount              AS balance
           ,b.settle_amount             AS settle_balance
           ,a.transfer_biz_type
           ,a.other_biz_code
           ,a.biz_desc
           ,a.features                  AS remark
           ,a.occur_time
           ,nvl(b.id,a.id)              AS serial_no
           ,a.from_source_id
           ,a.from_source_type
           ,a.balance_log_date
           ,a.end_money_current_balance
           ,a.end_money_out_freeze_amount
           ,a.end_law_freeze_asset_balance
           ,a.end_other_freeze_asset_balance
           ,a.end_money_out_today
           ,a.end_money_in_today
           ,a.end_penalty
           ,a.end_inflated_amount
           ,a.transfer_direction
           ,a.verify_md5
           ,a.end_credit_limit
           ,a.end_margin_limit
           ,a.end_need_settle_in_from_party
           ,a.end_money_holding_balance
           ,a.bfo_money_current_balance
           ,a.bfo_money_out_freeze_amount
           ,a.bfo_law_freeze_asset_balance
           ,a.bfo_other_freeze_asset_balance
           ,a.bfo_money_out_today
           ,a.bfo_money_in_today
           ,a.bfo_penalty
           ,a.bfo_inflated_amount
           ,a.bfo_credit_limit
           ,a.bfo_margin_limit
           ,a.bfo_need_settle_in_from_party
           ,a.bfo_money_holding_balance
           ,a.from_source_sub_id
           ,a.bfo_credit_limit_expiry_date
           ,a.end_credit_limit_expiry_date
           ,a.bfo_margin_limit_expiry_date
           ,a.end_margin_limit_expiry_date
           ,a.entrust_way
           ,a.our_account_short_code
           ,a.our_account_code_from_bank
           ,a.notes
           ,a.operator_id
           ,a.operator_name
           ,a.login_id
           ,a.bfo_short_penalty
           ,a.end_short_penalty
           ,a.bfo_third_party_buy_power
           ,a.end_third_party_buy_power
           ,a.status
           ,'system'                    AS created_by
           ,'system'                    AS updated_by
           ,current_timestamp()         AS created_time
           ,current_timestamp()         AS updated_time
           ,a.balance_log_date          AS ds
    FROM {dwd}.{t_trd_money_account_balance_log} a
    LEFT JOIN (
        select 
               t1.id,
               t1.client_id,
               t1.fund_account,
               t1.exchange_type,
               t1.currency,
               t1.asset_account_id,
               t1.account_owner_id,
               t1.stock_code,
               t1.stock_name,
               t2.stock_name_en as stock_name_en,
               t1.stock_id,
               t1.entrust_side,
               t1.entrust_way,
               t1.money_type,
               t1.market,
               t1.total_quantity,
               t1.average_price,
               t1.gloss_amount,
               t1.money_settle_date, 
               t1.holding_settle_date,
               t1.clear_date,
               t1.trade_date,
               t1.fare0,
               t1.fare1,
               t1.fare2,
               t1.fare3,
               t1.fare4,
               t1.fare5,
               t1.fare6,
               t1.fare7,
               t1.fare8,
               t1.farex,
               t1.from_source_id,
               t1.from_source_type,
               t1.settle_amount,
               t1.trade_platform,
               t1.stock_type,
               t1.commission_rate,
               t1.balance_log_date,
               t1.status,
               t1.ibond_interest,
               t1.farey,
               t1.fare9,
               t1.ds
          from {dwd}.{t_trd_trade_view_for_app} t1
          LEFT JOIN {dim}.{t_stock_basic_inf} t2
            ON t1.stock_code = t2.stock_code AND t1.exchange_type = t2.exchange_type AND t1.ds = t2.ds
          where t1.ds >= '{last_last_trade_date}'
            and t1.ds <= '{last_date}'
            and t1.status <> -99
        ) b
    ON a.from_source_id = b.id 
    AND a.ds = b.ds
    AND a.fund_account = b.fund_account
    AND a.money_type = b.money_type
    -- AND b.money_settle_date >= replace(date_sub('{last_date}', 2),'-','')
    -- AND b.money_settle_date <= replace('{last_date}','-','') 
    LEFT JOIN
    (
        select ds,
              balance_log_date,
              case when currency = 'USD' then nvl(lead(balance_log_date,1) over (partition by fund_account,money_type order by ds),'9999-99-99') 
                   else balance_log_date end as next_balance_log_date,
              client_id,
              base_money_account_id,
              fund_account,
              money_type,
              currency,
              settle_t1_amount,
              money_current_balance,
              money_holding_balance,
              nvl(lag(money_current_balance,1) over (partition by fund_account,money_type order by ds),0) as bef_money_current_balance,
              nvl(lag(money_holding_balance,1) over (partition by fund_account,money_type order by ds),0) as bef_money_holding_balance
        from {dwd}.{t_asset_money_balance_pat}
       where ds >= date_sub('{last_last_balance_log_date}',5)
         and ds <= '{last_date}'
    )c
    ON a.client_id = c.client_id AND a.ds = c.ds AND a.fund_account = c.fund_account AND a.money_type = c.money_type
    LEFT JOIN (
        select member_id,                                                                            
               '' as client_id,                                                                            
               bss_account                                                                           
          from {dwd}.{dwd_sas_acc_customer_fund_account_df}
         where 1=1 -- status='1'                                         
         group by  member_id,
                   bss_account
    )d on a.account_owner_id = d.bss_account
    WHERE a.ds >= '{last_trade_date}'
    AND a.ds <= '{last_date}'
    AND a.status <> -99
    """

####==========================================================================Code===========================================================================================####

    # Create temporary view  
    #spark.sql(tmp_client_fundjour_inf).createOrReplaceTempView("tmp_client_fundjour_inf")

    # Load partition data
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql(f"insert overwrite table {dws}.{target_table} partition(ds)"
              + "\n"
              + tmp_client_fundjour_inf)

if __name__ == '__main__':
    main()
