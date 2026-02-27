#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_bss_report_margin_load_balance_summary_di.py
# Program Version       : V1.00
# Function Description  : ads Development Script
# Business Description  :
# Parameter Description : ctr010 本报表用于孖展用户分析，展示欠款（Unadjusted Loan Balancez最大 ）最多的20个用户，以及统计剩余用户的情况。
# Execution Frequency   ：DAY
# Author                : Leo.wei
# Create Date           : 2023-11-13
# Data Source           :dwd_sas_ast_asset_money_balance_pat_di,dws_sas_ast_client_stock_inf_di,dws_sas_pty_account_base_info_di,dws_sas_ast_client_margin_contract_fee_di,dws_sas_ast_client_fund_inf_di,dim_sa_pub_settle_exchange_rate_df
# Log                   :
#**************************************************************************************************
#CREATE EXTERNAL TABLE `sahm_ads.ads_sa_bss_report_margin_load_balance_summary_di`(
#  `init_date`                  string            COMMENT '数据日期',
#  `client_id`                  string            COMMENT '恒生号',
#  `fund_account`               string            COMMENT '资金账号',
#  `english_name`               string            COMMENT '客户英文名',
#  `unadjust_load_balance_sar`  decimal(32,9)     COMMENT '账面结余',
#  `unadjust_load_balance_usd`  decimal(32,9)     COMMENT '账面结余',
#  `unadjust_load_balance_cny`  decimal(32,9)     COMMENT '账面结余',
#  `unadjust_load_balance_hkd`  decimal(32,9)     COMMENT '账面结余',
#  `credit_balance_sar`         decimal(32,9)     COMMENT '账面余额',
#  `credit_balance_usd`         decimal(32,9)     COMMENT '账面余额',
#  `credit_balance_cny`         decimal(32,9)     COMMENT '账面余额',
#  `credit_balance_hkd`         decimal(32,9)     COMMENT '账面余额',
#  `first_stock_name`           string            COMMENT '持仓第一股票名称',
#  `first_stock_code`           string            COMMENT '持仓第一股票代码',
#  `first_stock_value`          decimal(32,9)     COMMENT '持仓第一股票市值',
#  `fisrt_value_of_total_per`   string            COMMENT '持仓第一股票占比',
#  `second_stock_name`          string            COMMENT '持仓第二股票名称',
#  `second_stock_code`          string            COMMENT '持仓第二股票代码',
#  `second_stock_value`         decimal(32,9)     COMMENT '持仓第二股票市值',
#  `second_value_of_total_per`  string            COMMENT '持仓第二股票占比',
#  `third_stock_name`           string            COMMENT '持仓第三股票名称',
#  `third_stock_code`           string            COMMENT '持仓第三股票代码',
#  `third_stock_value`          decimal(32,9)     COMMENT '持仓第三股票市值',
#  `third_value_of_total_per`   string            COMMENT '持仓第三股票占比',
#  `market_value_sar`           decimal(32,9)     COMMENT '股票市值',
#  `market_value_usd`           decimal(32,9)     COMMENT '股票市值',
#  `market_value_cny`           decimal(32,9)     COMMENT '股票市值',
#  `market_value_hkd`           decimal(32,9)     COMMENT '股票市值',
#  `usd_rate`                   decimal(22,8)     COMMENT '账面汇率',
#  `hkd_rate`                   decimal(22,8)     COMMENT '账面汇率',
#  `chn_rate`                   decimal(22,8)     COMMENT '账面汇率',
#  `load_data_time`             string            COMMENT '数据写入hive表时间')
#COMMENT 'margin欠款用户数据'
#PARTITIONED BY (
#  `ds` string COMMENT '营业日分区')
#ROW FORMAT SERDE
#  'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
#STORED AS INPUTFORMAT
#  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
#OUTPUTFORMAT
#  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
#LOCATION
#  's3://sa-hs-onedata-uat/batch/sahm_ads/ads_sa_bss_report_margin_load_balance_summary_di'

from pyspark.sql import SparkSession
import sys
import datetime

def main():
####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("ads_sa_bss_report_margin_load_balance_summary_di").enableHiveSupport().getOrCreate()

####====================================================================== Parameter =====================================================================================####
#defined variable
    execution_date = str(sys.argv[1])
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    dim = 'sahm_dim'
    ads = 'sahm_ads'
    target_table = "ads_sa_bss_report_margin_load_balance_summary_di"
    # 获取用户持仓信息
    dws_sas_ast_client_stock_inf_di = "dws_sas_ast_client_stock_inf_di"
    # 用户基本信息
    dws_sas_pty_account_base_info_di = "dws_sas_pty_account_base_info_di"
    # 获取margin用户
    dws_sas_ast_client_fund_inf_di = "dws_sas_ast_client_fund_inf_di"
    # 获取汇率
    dim_sa_pub_settle_exchange_rate_df = "dim_sa_pub_settle_exchange_rate_df"

# 拿出截至当天最新汇率
    tmp_exchange_rate = f"""
        SELECT 
          origin_currency
          ,max_by(rate,id)  AS rate                          -- 获取id最大的rate
          ,'SAR' as dest_currency
        FROM {dim}.{dim_sa_pub_settle_exchange_rate_df}
        WHERE balance_log_date <= '{execution_date}'         --  截止当天，因为当天可能没有汇率，所以使用<=
        AND exchange_rate_type = 2                           -- 账面汇率
        AND calculate_method = 0                             -- 乘法
        AND dest_currency = 'SAR'                            -- 目标币种
        GROUP BY origin_currency                             --  用原币种做汇总，这样每个原币种都有一条最新汇率
        UNION ALL                                            -- 目标币种与原币种一致，汇率为1
        SELECT 
          'SAR' AS origin_currency  
         ,1 AS rate
         ,'SAR' AS dest_currency;
        """
        # 拿出截至当天最新汇率
    tmp_exchange_rate_row = f"""
        select 
         sum(if(origin_currency='USD',rate,0)) as usd_rate
        ,sum(if(origin_currency='HKD',rate,0)) as hkd_rate
        ,sum(if(origin_currency='CNY',rate,0)) as chn_rate
        from tmp_exchange_rate
        """

    #margin用户
    tmp_account_info = f"""
        select
           t.fund_account
          ,t.account_owner_id
        from
        (
          select                                                         -- 美股margin用户
             fund_account
            ,account_owner_id
          from {dws}.{dws_sas_pty_account_base_info_di}
          where 
           ds= '{execution_date}' 
           and money_account_category=2                                  -- 账户类别 1 cash 2 margin 3 comp
          union all
          select                                                         -- 沙股签约用户
             fund_account
            ,account_owner_id
          from {dws}.{dws_sas_ast_client_fund_inf_di}
          where
           ds= '{execution_date}'
           and margin_status in(2,3,4,6)                                 -- 合约状态 1. 开启（已审核待生效）2. 正常 3. 已冻结4. 待关闭（已审核待生效）5. 已关闭  6. 已过期
        )t
        group by t.fund_account,t.account_owner_id
        order by t.fund_account,t.account_owner_id
    """

        # margin用户账户余额
    tmp_loan_balance = f"""
      select 
         fund_account
        ,account_owner_id
        ,currency
        ,money_current_balance
      from 
      (
        select 
           b.fund_account
          ,b.account_owner_id
          ,a.money_type                                         as currency
          ,a.current_balance                                    as money_current_balance
        from {dws}.{dws_sas_ast_client_fund_inf_di} a
        left join tmp_account_info b  -- margin用户
        on a.account_owner_id = b.account_owner_id and a.fund_account=b.fund_account
        where 
              a.ds= '{execution_date}'
          and b.account_owner_id is not null 
          and b.fund_account is not null
      ) a
      """

    # margin用户欠款汇总
    tmp_loan_balance_static = f"""
      select
         account_owner_id
        ,fund_account
        ,unadjust_load_balance_sar
        ,unadjust_load_balance_usd
        ,unadjust_load_balance_cny
        ,unadjust_load_balance_hkd
        ,credit_balance_sar
        ,credit_balance_usd
        ,credit_balance_cny
        ,credit_balance_hkd
      from
      (
        select 
           account_owner_id
          ,fund_account
          ,sum(if(money_current_balance < 0 and currency='SAR',money_current_balance,0)) as unadjust_load_balance_sar
          ,sum(if(money_current_balance < 0 and currency='USD',money_current_balance,0)) as unadjust_load_balance_usd
          ,sum(if(money_current_balance < 0 and currency='CNY',money_current_balance,0)) as unadjust_load_balance_cny
          ,sum(if(money_current_balance < 0 and currency='HKD',money_current_balance,0)) as unadjust_load_balance_hkd
          ,sum(if(money_current_balance > 0 and currency='SAR',money_current_balance,0)) as credit_balance_sar
          ,sum(if(money_current_balance > 0 and currency='USD',money_current_balance,0)) as credit_balance_usd
          ,sum(if(money_current_balance > 0 and currency='CNY',money_current_balance,0)) as credit_balance_cny
          ,sum(if(money_current_balance > 0 and currency='HKD',money_current_balance,0)) as credit_balance_hkd
        from tmp_loan_balance
        group by account_owner_id,fund_account
      )a
      where a.unadjust_load_balance_sar < 0 or a.unadjust_load_balance_usd < 0 or a.unadjust_load_balance_cny < 0 or a.unadjust_load_balance_hkd < 0
"""

    # 欠款用户持仓
    tmp_loan_margin_stock_holding = f"""
      select
           b.account_owner_id                                   -- BSS客户号
          ,b.fund_account                                       -- 资金账号
          ,a.stock_account                                      -- 资金账号
          ,a.money_type                                         -- 币种
          ,a.stock_name_en                                      -- 股票名称-英文
          ,a.stock_code                                         -- 股票代码
          ,a.position_status                                    -- 证券多空状态
          ,a.suspens_date                                       -- 停牌日期
          ,a.status                                             -- 状态
          ,a.market_value                                       -- 市值
        from {dws}.{dws_sas_ast_client_stock_inf_di} a
        left join tmp_account_info b   -- 过滤非margin资金账号股票持仓
         on a.account_owner_id = b.account_owner_id and a.stock_account=b.fund_account
        where 
              a.ds= '{execution_date}'
          and (a.suspens_date is null or datediff('{execution_date}',a.suspens_date) <= 3)   -- 停牌超过3天不计算
          and a.status <> -99
          and b.account_owner_id is not null 
          and b.fund_account is not null
      """

    #欠款用户持仓汇总
    tmp_stock_holding_static = f"""
      select
         t.account_owner_id
        ,t.fund_account
        ,sum(if(t.money_type='SAR' and t.position_status=1,nvl(t.market_value,0),0))                             as market_value_sar         -- 做多市值
        ,sum(if(t.money_type='USD' and t.position_status=1,nvl(t.market_value,0),0))                             as market_value_usd         -- 做多市值
        ,sum(if(t.money_type='CNY' and t.position_status=1,nvl(t.market_value,0),0))                             as market_value_cny         -- 做多市值
        ,sum(if(t.money_type='HKD' and t.position_status=1,nvl(t.market_value,0),0))                             as market_value_hkd         -- 做多市值
        ,sum(if(t.position_status = 1, nvl(t.market_value, 0), 0) *r.rate)                                       as total_market_value_sar                  -- 做多总市值，换算成SAR
      from tmp_loan_margin_stock_holding t
      left join tmp_exchange_rate r
        on t.money_type = r.origin_currency
      group by t.account_owner_id,t.fund_account
      """

    # 欠款用户持仓股票占比排名
    tmp_stock_holding_per = f"""
      select
         account_owner_id                                                                                              -- 恒生客户号
        ,fund_account                                                                                                  -- 资金账号
        ,money_type                                                                                                    -- 币种
        ,stock_name_en                                                                                                 -- 股票名称-英文
        ,stock_code                                                                                                    -- 股票代码
        ,position_status                                                                                               -- 证券多空状态
        ,market_value                                                                                                  -- 市值
        ,total_market_value                                                                                            -- 总市值，换算成SAR
        ,nvl(market_value_per,0) as  market_value_per                                                                  -- 市值占比
        ,row_number() over(partition by stock_account order by market_value_per desc,stock_code) as market_value_rank  -- 股票市值占比排名
      from
      (
        select
           a.account_owner_id                                                                     -- BSS客户号
          ,a.fund_account                                                                         -- 资金账号
          ,a.stock_account                                                                        -- 资金账号
          ,'SAR' as money_type                                                                    -- 币种
          ,a.stock_name_en                                                                        -- 股票名称-英文
          ,a.stock_code                                                                           -- 股票代码
          ,a.position_status                                                                      -- 证券多空状态
          ,nvl(if(a.market_value > 0, a.market_value, 0),0) * r.rate as  market_value             -- 市值
          ,sum(nvl(if(a.market_value > 0, a.market_value, 0),0) * r.rate) over(partition by stock_account) as total_market_value                                      -- 总市值，换算成SAR，去掉做空
          ,nvl(if(a.market_value > 0, a.market_value, 0),0) * r.rate / sum(nvl(if(a.market_value > 0, a.market_value, 0),0) * r.rate) over(partition by stock_account) as market_value_per    -- 市值占比，做空为0
        from tmp_loan_margin_stock_holding a
        left join tmp_exchange_rate r
          on a.money_type = r.origin_currency
      )t
      """


    # 前三名股票信息
    tmp_stock_holding_top3 = f"""
      select
         a.account_owner_id  -- BSS客户号
        ,a.fund_account      -- 资金账号
        ,a.money_type        -- 币种
        ,a.first_stock_name
        ,a.first_stock_code
        ,a.first_stock_value
        ,a.fisrt_value_of_total_per
        ,b.second_stock_name
        ,b.second_stock_code
        ,b.second_stock_value
        ,b.second_value_of_total_per  
        ,c.third_stock_name
        ,c.third_stock_code
        ,c.third_stock_value
        ,c.third_value_of_total_per
      from
      (
        select
           account_owner_id   -- BSS客户号
          ,fund_account       -- 资金账号
          ,money_type         -- 币种
          ,stock_name_en          as first_stock_name
          ,stock_code             as first_stock_code
          ,market_value           as first_stock_value
          ,market_value_per       as fisrt_value_of_total_per
        from tmp_stock_holding_per
        where market_value_rank = 1
      )a
      left join
      (
        select
           account_owner_id    -- BSS客户号
          ,fund_account        -- 资金账号
          ,money_type          -- 币种
          ,stock_name_en         as second_stock_name
          ,stock_code            as second_stock_code
          ,market_value          as second_stock_value
          ,market_value_per      as second_value_of_total_per
        from tmp_stock_holding_per
        where market_value_rank = 2
      )b
      on a.account_owner_id=b.account_owner_id and a.fund_account=b.fund_account
      left join
      (
        select
           account_owner_id    -- BSS客户号
          ,fund_account        -- 资金账号
          ,money_type          -- 币种
          ,stock_name_en        as third_stock_name
          ,stock_code           as third_stock_code
          ,market_value         as third_stock_value
          ,market_value_per     as third_value_of_total_per
        from tmp_stock_holding_per
        where market_value_rank = 3
      )c
      on a.account_owner_id=c.account_owner_id and a.fund_account=c.fund_account
      
      """

    # 结果表
    result = f"""
      INSERT OVERWRITE TABLE {ads}.{target_table} PARTITION (ds) 
      select 
         '{execution_date}'             as init_date
        ,a.account_owner_id             as client_id
        ,a.fund_account
        ,c.english_name
        ,c.money_account_category        
        ,c.money_account_status          
        ,c.org_flag                      
        ,c.owner_status                  
        ,a.unadjust_load_balance_sar
        ,a.unadjust_load_balance_usd
        ,a.unadjust_load_balance_cny
        ,a.unadjust_load_balance_hkd
        ,a.credit_balance_sar
        ,a.credit_balance_usd
        ,a.credit_balance_cny
        ,a.credit_balance_hkd
        ,b.first_stock_name
        ,b.first_stock_code
        ,b.first_stock_value
        ,b.fisrt_value_of_total_per
        ,b.second_stock_name
        ,b.second_stock_code
        ,b.second_stock_value
        ,b.second_value_of_total_per  
        ,b.third_stock_name
        ,b.third_stock_code
        ,b.third_stock_value
        ,b.third_value_of_total_per
        ,e.market_value_sar
        ,e.market_value_usd
        ,e.market_value_cny
        ,e.market_value_hkd
        ,f.usd_rate
        ,f.hkd_rate
        ,f.chn_rate
        ,CURRENT_TIMESTAMP()            as load_data_time
        ,'{execution_date}'             as ds
      from tmp_loan_balance_static a                -- 欠款用户
      LEFT JOIN tmp_stock_holding_top3 b            -- 持仓股票排名
        ON a.account_owner_id=b.account_owner_id AND a.fund_account = b.fund_account
      LEFT JOIN tmp_stock_holding_static e          -- 持仓汇总
        ON a.account_owner_id=e.account_owner_id AND a.fund_account = e.fund_account
      LEFT JOIN                                     -- 用户基础信息
      (
        select 
           account_owner_id
          ,fund_account
          ,english_name
          ,money_account_category        -- 账户类别
          ,money_account_status          -- 账户状态
          ,org_flag                      -- 客户类别 1：个人，2：机构，3：自营
          ,owner_status                  -- 客户状态 1：正常，2：冻结，3：挂失，4：销户，5：休眠
          from {dws}.{dws_sas_pty_account_base_info_di}
          where 
           ds= '{execution_date}'
      )c
      on a.account_owner_id = c.account_owner_id and a.fund_account = c.fund_account
      left join tmp_exchange_rate_row f
       on 1=1
      """

# Load partition data
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql(tmp_exchange_rate).createOrReplaceTempView("tmp_exchange_rate")
    spark.sql(tmp_exchange_rate_row).createOrReplaceTempView("tmp_exchange_rate_row")
    spark.sql(tmp_account_info).createOrReplaceTempView("tmp_account_info")
    spark.sql(tmp_loan_balance).createOrReplaceTempView("tmp_loan_balance")
    spark.sql(tmp_loan_balance_static).createOrReplaceTempView("tmp_loan_balance_static")
    spark.sql(tmp_loan_margin_stock_holding).createOrReplaceTempView("tmp_loan_margin_stock_holding")
    spark.sql(tmp_stock_holding_static).createOrReplaceTempView("tmp_stock_holding_static")
    spark.sql(tmp_stock_holding_per).createOrReplaceTempView("tmp_stock_holding_per")
    spark.sql(tmp_stock_holding_top3).createOrReplaceTempView("tmp_stock_holding_top3")


    print("查询汇率:" + tmp_exchange_rate)
    df=spark.sql(tmp_exchange_rate)
    df.show()
    print("查询汇率row:" + tmp_exchange_rate_row)
    df=spark.sql(tmp_exchange_rate_row)
    df.show()

    print("欠款用户持仓:" + tmp_loan_margin_stock_holding)
    df=spark.sql(tmp_loan_margin_stock_holding)
    df.show()
    print("欠款用户持仓汇总:" + tmp_stock_holding_static)
    df=spark.sql(tmp_stock_holding_static)
    df.show()
    print("欠款用户持仓股票占比排名:" + tmp_stock_holding_per)
    df=spark.sql(tmp_stock_holding_per)
    df.show()
    print("查询前三名股票:" + tmp_stock_holding_top3)
    df=spark.sql(tmp_stock_holding_top3)
    df.show()

    print("查询margin用户:" + tmp_account_info)
    df=spark.sql(tmp_account_info)
    df.show()
    print("查询margin余额:" + tmp_loan_balance)
    df=spark.sql(tmp_loan_balance)
    df.show()
    print("查询margin欠款:" + tmp_loan_balance_static)
    df=spark.sql(tmp_loan_balance_static)
    df.show()
    print("查询结果:" + result)
    spark.sql(result)


              
if __name__ == '__main__':
    main()



