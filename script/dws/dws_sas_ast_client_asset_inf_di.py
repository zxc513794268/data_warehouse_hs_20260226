#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# Program Name          : dws_sas_ast_client_asset_inf_di.py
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
#CREATE EXTERNAL TABLE sahm_dws.dws_sas_ast_client_asset_inf_di (
#  `init_date` string COMMENT '数据日期',
#  `member_id` string COMMENT '用户ID',
#  `client_id` string COMMENT '客户号',
#  `fund_account` string COMMENT '资金账号',
#  `money_type`  string COMMENT '币种',
#  `stock_balance` decimal(32,9) COMMENT '股票市值',
#  `fund_balance` decimal(32,9) COMMENT '现金可用',
#  `onload_balance` decimal(32,9) COMMENT '在途资金',
#  `inflated_balance` decimal(32,9) COMMENT '虚增金额',
#  `freeze_balance` decimal(32,9) COMMENT '冻结资金',
#  `current_net_balance` decimal(32,9) COMMENT '资产净值',
#  `bfo_net_balance` decimal(32,9) COMMENT '期初资产净值',
#  `bfo_stock_balance` decimal(32,9) COMMENT '期初股票市值',
#  `bfo_fund_balance` decimal(32,9) COMMENT '起初现金可用',
#  `net_deposit_balance` decimal(32,9) COMMENT '入资',
#  `net_transfer_balance` decimal(32,9) COMMENT '出资',
#  `adjust_balance` decimal(32,9) COMMENT '调整金额',
#  `day_profit` decimal(32,9) COMMENT '日盈亏金额',
#  `day_profit_ratio` decimal(32,9) COMMENT '日盈亏率',
#  `field_1` string COMMENT '备用字段',
#  `created_by`  string  COMMENT  '创建人',
#  `updated_by`  string  COMMENT  '更新人',
#  `created_time`  timestamp  COMMENT  '创建时间',
#  `updated_time`  timestamp  COMMENT  '更新时间'
#)COMMENT '账户日资产及盈亏表'
#PARTITIONED BY (
#  `ds` string)
#ROW FORMAT SERDE
#  'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
#STORED AS INPUTFORMAT
#  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
#OUTPUTFORMAT
#  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
#LOCATION
#  ''s3a://sa-hs-onedata-uat/batch/sahm_dws/dws_sas_ast_client_asset_inf_di'

from pyspark.sql import SparkSession
import sys
import datetime

def main():
####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("dws_sas_ast_client_asset_inf_di").enableHiveSupport().getOrCreate()

####====================================================================== Parameter =====================================================================================####

#defined variable
    last_date = str(sys.argv[1])
    target_table = 'dws_sas_ast_client_asset_inf_di'
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    dim = 'sahm_dim'
    t_dws_client_stock_inf = 'dws_sas_ast_client_stock_inf_di'
    t_dws_client_fund_inf = 'dws_sas_ast_client_fund_inf_di'
    t_dws_client_fund_jour = 'dws_sas_trd_client_fund_jour_di'
    t_dws_client_asset_jour_inf = 'dws_sas_trd_client_asset_jour_inf_di'
    t_trade_date = 'dim_sa_pub_trade_date_df'
    t_settle_exchange_rate = 'dim_sa_pub_settle_exchange_rate_df'
    t_customer_fund_account = 'dwd_sas_acc_customer_fund_account_df'


#Query variable
    # Get the previous business day
    last_trade_date = spark.sql(f"select max(trade_date) as trade_date from {dim}.{t_trade_date} where trade_date < '{last_date}' and (sa_trade_status + us_trade_status) <> 0 ").collect()[0].trade_date
    # last_last_trade_date = spark.sql(f"select max(trade_date) as trade_date from {dim}.{t_trade_date} where trade_date < '{last_trade_date}' and sa_trade_status <> 0 ").collect()[0].trade_date

    us_rate = spark.sql(f"select rate from {dim}.{t_settle_exchange_rate} where balance_log_date = '{last_date}' and exchange_rate_type = 2 and origin_money_type = 4 and dest_money_type = 32 and calculate_method = 0 order by balance_log_date desc limit 1").collect()[0].rate
    hk_rate = spark.sql(f"select rate from {dim}.{t_settle_exchange_rate} where balance_log_date = '{last_date}' and exchange_rate_type = 2 and origin_money_type = 2 and dest_money_type = 32 and calculate_method = 0 order by balance_log_date desc limit 1").collect()[0].rate

####=========================================================================SQL==========================================================================================####
    #获取用户持仓现金,股票,净资产
    tmp_client_asset_inf = f"""	 
    SELECT '{last_date}' as init_date
              ,t1.client_id
              ,t1.account_owner_id
              ,t1.base_money_account_id as fund_account
              ,t1.money_type
              ,sum(case when t1.ds = '{last_date}' then nvl(t2.market_value,0) end) as stock_balance
              ,sum(case when t1.ds = '{last_date}' then nvl(t1.current_balance,0) end) as fund_balance
              ,sum(case when t1.ds = '{last_date}' then nvl(t2.market_value,0)+nvl(t1.current_balance,0) + nvl(t1.inflated_amount,0) end) as current_net_balance --  '资产净值'
              ,sum(case when t1.ds = '{last_trade_date}' then nvl(t2.market_value,0)+nvl(t1.current_balance,0) + nvl(t1.inflated_amount,0) end) as bfo_net_balance --  '期初资产净值'
              ,sum(case when t1.ds = '{last_trade_date}' then nvl(t2.market_value,0) end) as bfo_stock_balance   --  '期初股票市值'
              ,sum(case when t1.ds = '{last_trade_date}' then nvl(t1.current_balance,0) end) as bfo_fund_balance --  '起初现金可用'
              ,sum(case when t1.ds = '{last_date}' then t1.law_freeze_asset_balance + t1.other_freeze_asset_balance else 0 end) as freeze_balance
              ,sum(case when t1.ds = '{last_date}' then t1.inflated_amount else 0 end) as inflated_balance
         from {dws}.{t_dws_client_fund_inf} t1
         left join 
         (
          select ds,client_id,account_owner_id,stock_account,money_type,sum(market_value) as market_value
            from  {dws}.{t_dws_client_stock_inf}
           where ds <= '{last_date}'
             and ds >= '{last_trade_date}'
          group by ds,client_id,account_owner_id,stock_account,money_type    
          ) t2 on t1.account_owner_id = t2.account_owner_id
          and t1.base_money_account_id = t2.stock_account
          and t1.money_type = t2.money_type
          and t1.ds = t2.ds
        where t1.ds <= '{last_date}'
          and t1.ds >= '{last_trade_date}'
        group by t1.client_id,
                 t1.account_owner_id,
                 t1.base_money_account_id,
                 t1.money_type

    """

    # 入金  21                出金  22/48
    # SI转入/证券转入/实物股票存入/股票内部转入 46/44/95/18
    # SI转出/证券转出/股票内部转出 49/45/19
    # 采用BSS至今流水获取数据
    # 转入 转出
    # SI转入/证券转入/股票内部转入/实物股票存入时，如果有输入成本价，则按成本价计算，
    # 如成本价为空，则按收盘价计算。转出股票不用考虑成本价。
    tmp_client_asset_jour=f"""
     select ds as init_date
           ,client_id
           ,account_owner_id
           ,fund_account
           ,money_type
           ,sum(case when business_type = 1 then nvl(actual_balance,0.00) end) as deposit_balance
           ,sum(case when business_type = 2 then -1*abs(nvl(actual_balance,0.00)) end) as withdraw_balance
           ,sum(case when business_type = 3 then nvl(actual_balance,0.00) end) as transfer_in_balance
           ,sum(case when business_type = 4 then -1*abs(nvl(actual_balance,0.00)) end) as transfer_out_balance
           ,sum(case when business_type = 5 then nvl(actual_balance,0.00) end) as exchange_in_balance
           ,sum(case when business_type = 6 then -1*abs(nvl(actual_balance,0.00)) end) as exchange_out_balance
        from {dws}.{t_dws_client_asset_jour_inf}
       where ds <= '{last_date}'
         and ds >= '{last_trade_date}'
       group by ds
               ,client_id
               ,account_owner_id
               ,fund_account
               ,money_type
    """
    # 在途资产当前应该还没有权益，因此暂且不用考虑此在途，ipo场景需要待确认————经确认目前上游还不支持此场景
    # tmp_client_asset_onload = f"""
    #  select cast(date_sub('{last_date}',1) as string) as init_date
    #        ,client_id
    #        ,account_owner_id
    #        ,fund_account
    #        ,money_type
    #        ,sum(abs(add_amount)) as add_amount
    #    from dws.dws_ipo_client_ipo_onload_di  -- 还未有ipo表
    #   where ds=date_sub('{execution_date}',1)
    #     and end_date >date_sub('{execution_date}',1)
    #     and start_date <= date_sub('{execution_date}',1)
    #     and (datediff(end_date,start_date)>0
    #      or datediff(end_date,start_date) is null)
    #   GROUP BY ds
    #           ,client_id
    #           ,account_owner_id
    #           ,fund_account
    #           ,money_type
    # """

    # 关联数据
    # 资产净值=持仓市值+现金+在途资产
    # 收益=期末资产净值—期初资产净值—净流入额
    # P=当日收益/期初总资产*100%
    # 净流入额=净入金+净转入
    # 期初总资产=期初资产净值+100%*max（当日净转入，0）+当日营销活动资产（证券赠送42（数量*上一日收盘价）+215当日现金返现）
    tmp_client_day_asset_profit = f"""
     select
           t1.init_date
           ,t4.member_id
           ,t1.client_id
           ,t1.fund_account
           ,t1.money_type
           ,t1.stock_balance   -- '股票市值'
           ,t1.fund_balance    -- '现金可用'
           ,0 as onload_balance  -- '在途资金'
           ,t1.inflated_balance
           ,t1.freeze_balance
           ,t1.current_net_balance   -- '资产净值'
           ,t1.bfo_net_balance   -- '期初资产净值'
           ,t1.bfo_stock_balance  -- '期初股票市值'
           ,t1.bfo_fund_balance  --  '起初现金可用'
           ,(nvl(t2.deposit_balance,0.00)+nvl(t2.withdraw_balance,0.00)) as net_deposit_balance  -- '入资'
           ,(nvl(t2.transfer_in_balance,0.00)+nvl(t2.transfer_out_balance,0.00)) as net_transfer_balance  -- '出资'
           ,0 as adjust_balance  --  '调整金额'
           ,t1.current_net_balance - t1.bfo_net_balance - (nvl(t2.deposit_balance,0.00)+nvl(t2.withdraw_balance,0.00)+nvl(t2.transfer_in_balance,0.00)+nvl(t2.transfer_out_balance,0.00)) as day_profit   -- '日盈亏金额'
           ,(t1.current_net_balance - t1.bfo_net_balance - (nvl(t2.deposit_balance,0.00)+nvl(t2.withdraw_balance,0.00)+nvl(t2.transfer_in_balance,0.00)+nvl(t2.transfer_out_balance,0.00)))/t1.bfo_net_balance as day_profit_ratio   -- '日盈亏率'
           ,'' as field_1  -- '备用字段'
           ,'system'                    AS created_by
           ,'system'                    AS updated_by
           ,current_timestamp()         AS created_time
           ,current_timestamp()         AS updated_time
           ,'{last_date}'               AS ds
       from tmp_client_asset_inf t1
       left join tmp_client_asset_jour t2
       on t1.account_owner_id = t2.account_owner_id and t1.fund_account = t2.fund_account and t1.money_type = t2.money_type and t1.init_date = t2.init_date
       -- left join tmp_client_asset_onload t3
       -- on t1.account_owner_id = t3.account_owner_id and t1.fund_account = t3.fund_account and t1.money_type = t3.money_type and t1.init_date = t3.init_date
       LEFT JOIN (
        select member_id,
               '' as client_id,
               bss_account
          from {dwd}.{t_customer_fund_account}
         where 1=1 -- status='1'
         group by  member_id,
                   bss_account
    )t4 on t1.account_owner_id = t4.bss_account
    where t1.init_date = '{last_date}'
    """


####==========================================================================Code===========================================================================================####

    # Create temporary view
    spark.sql(tmp_client_asset_inf).createOrReplaceTempView("tmp_client_asset_inf")
    spark.sql(tmp_client_asset_jour).createOrReplaceTempView("tmp_client_asset_jour")

    # Load partition data
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql(f"insert overwrite table {dws}.{target_table} partition(ds)"
              + "\n"
              + tmp_client_day_asset_profit)

if __name__ == '__main__':
    main()
