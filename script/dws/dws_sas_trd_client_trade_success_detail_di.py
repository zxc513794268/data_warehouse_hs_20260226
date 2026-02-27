#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : dws_sas_trd_client_trade_success_detail_di.py
# Program Version       : V1.00
# Function Description  : dws_report_script
# Business Description  : daily settlement trade detail
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : Byron.wu
# Create Date           : 2023-04-22
# Data Source           : dwd_sas_trd_trade_view_for_app_di,dwd_sas_trd_us_security_success_entrust_di,dwd_sas_trd_security_success_entrust_di,
#  dim_sa_pub_stock_basic_inf_df,dwd_sas_acc_asset_account_df,dwd_sas_acc_customer_fund_account_df,dim_sa_pub_trade_date_df
# **************************************************************************************************
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
import sys

def main():
####===================================================================Environment========================================================================================####
    spark = SparkSession.builder.appName("dws_sas_trd_client_trade_success_detail_di").enableHiveSupport().getOrCreate()
####===================================================================Parameter==========================================================================================####
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim'

    start_date = sys.argv[1]
    #start_date = '2023-02-17'
    t_target = f'{dws}.dws_sas_trd_client_trade_success_detail_di'

    t_dwd_trade_view_for_app = 'dwd_sas_trd_trade_view_for_app_di'

    t_dwd_us_security_success_entrust = 'dwd_sas_trd_us_security_success_entrust_di'

    t_dwd_all_security_success_entrust = 'dwd_sas_trd_all_security_success_entrust_di'

    t_dim_stock_basic_info = 'dim_sa_pub_stock_basic_inf_df'

    t_dwd_asset_account = 'dwd_sas_acc_asset_account_df'

    t_dwd_customer_fund_account = 'dwd_sas_acc_customer_fund_account_df'

    t_dim_trade_date = 'dim_sa_pub_trade_date_df'
    #获取沙股上一个交易日日期
    last_trade_date =spark.sql(f"""
        select max(trade_date) as last_trade_date
        from {dim}.{t_dim_trade_date}
        where trade_date< '{start_date}'
        and sa_trade_status <> '0'
        """).select("last_trade_date").rdd.max()[0]
####===================================================================SQL==========================================================================================####

    ## 订单表
    sql_dwd_trade_view_for_app = f"""
        SELECT  id                                                              AS sequence_no
           ,client_id
           ,fund_account
           ,exchange_type
           ,currency                                                            AS money_type
           ,account_owner_id
           ,asset_account_id
           ,stock_code
           ,stock_name
           ,stock_id
           ,entrust_side                                                        AS entrust_bs
           ,entrust_way
           ,total_quantity
           ,average_price
           ,gloss_amount
           ,FROM_UNIXTIME(UNIX_TIMESTAMP(cast (money_settle_date as string), 'yyyyMMdd'), 'yyyy-MM-dd')                  AS date_back_fund
           ,FROM_UNIXTIME(UNIX_TIMESTAMP(cast (holding_settle_date as string), 'yyyyMMdd'), 'yyyy-MM-dd')                AS date_back_stk
           ,FROM_UNIXTIME(UNIX_TIMESTAMP(cast (holding_settle_date as string), 'yyyyMMdd'), 'yyyy-MM-dd')                AS date_back
           ,clear_date
           ,trade_date                                                          AS trade_date
           ,fare0
           ,fare1
           ,fare2
           ,fare3
           ,fare4
           ,fare5
           ,fare6
           ,fare7
           ,fare8
           ,fare9
           ,farex
           ,from_source_id
           ,from_source_type
           ,verify_md5
           ,flag_bit
           ,features
           ,settle_amount
           ,trade_platform
           ,from_source_no
           ,stock_type
           ,commission_rate
           ,operator_id
           ,operator_name
           ,login_id
           ,balance_log_date
           ,status
           ,ibond_interest
           ,farey
           ,us_exchange
           ,buyin_board
           ,buyin_direction
           ,null as holder_id
           ,product_type
           ,FROM_UNIXTIME(UNIX_TIMESTAMP(cast (intent_settlement_date as string), 'yyyyMMdd'), 'yyyy-MM-dd') as intent_settlement_date
           ,FROM_UNIXTIME(UNIX_TIMESTAMP(cast (settlement_date as string), 'yyyyMMdd'), 'yyyy-MM-dd') as settlement_date
           ,if(trade_platform =2,1,0)                                     AS session_type  -- 是否是暗盘
           ,concat_ws('',substr(balance_log_date,1,4),'-',lpad(id,8,0),'-','000') AS reference
           ,null as force_close -- 预留,上游未完成开发
           ,ds
        FROM {dwd}.{t_dwd_trade_view_for_app}
        WHERE
        ds >='{last_trade_date}'
        and ds <= '{start_date}'
        and status <> -99
    """
    ##委托成交明细，计算委托单数&委托单号
    sql_entrust = f"""
        SELECT  ds
                ,account_owner_id
                ,stock_code
                ,trade_view_id as sequence_no
                ,count(distinct entrust_id) as entrust_cnt
                ,concat_ws(',',collect_set(entrust_id)) as entrust_no_str
        FROM
        (
        	SELECT  entrust_id
        	       ,trade_date
        	       ,account_owner_id
        	       ,trade_view_id
        	       ,trade_platform
                   ,stock_code
        	       ,price
        	       ,quantity
                   ,ds
        	FROM {dwd}.{t_dwd_us_security_success_entrust}
        	WHERE ds <= '{start_date}'  and ds>='{last_trade_date}'
            and status in (1,5)
        	UNION ALL
        	SELECT  entrust_id
        	       ,trade_date
        	       ,account_owner_id
        	       ,trade_view_id
        	       ,trade_platform
                   ,stock_code
        	       ,price
        	       ,quantity
                   ,ds
        	FROM {dwd}.{t_dwd_all_security_success_entrust}
        	WHERE ds <= '{start_date}'  and ds>='{last_trade_date}'
            and type <> 2  -- 交易单类型：0-正常，1-新单，2-对冲单,3-前台补单
            and status in (1,5)  -- 状态-0:未设置,1:正常成交 2：成交取消,3：成交后修正,4：成交已转出,5：成交已转入,6：成交后内部取消,7:成交已被纠正，-99：删除

        ) a
        group by ds,account_owner_id,stock_code,trade_view_id
    """
    # 结单--交易摘要：成交价格相同，交易所相同，需要将成交价格相同的股数进行汇总
    sql_trade_units = f"""
        select ds
               ,account_owner_id
               ,trade_view_id
               ,if(size(collect_set(trade_exchange))=1,max(trade_exchange),concat_ws('@',collect_list(trade_exchange))) as trade_exchange01
               ,array_join(collect_list(cast(quantity as string)), '@') as quantity01 -- concat_ws('@',collect_list(quantity))
               ,array_join(collect_list(cast(price as string)), '@') as price01
        from (-- 股数汇总
                SELECT   ds
                        ,account_owner_id
                        ,trade_view_id
                        ,trade_exchange
                        ,round(price,4) as price
                        ,sum(quantity) as quantity
                FROM
                (
                	SELECT  entrust_id
                	       ,account_owner_id
                	       ,trade_view_id
                	       ,if(stock_type=8192,'--',nvl(exchange,'--')) as trade_exchange
                	       ,price
                	       ,quantity
                           ,ds
                	FROM {dwd}.{t_dwd_us_security_success_entrust}
                	WHERE ds <= '{start_date}'  and ds>='{last_trade_date}'
                    and status in (1,5)
                	UNION ALL
                	SELECT  entrust_id
                	       ,account_owner_id
                	       ,trade_view_id
                	       ,'HKEX-Tadawul' as trade_exchange
                	       ,price
                	       ,quantity
                           ,ds
                	FROM {dwd}.{t_dwd_all_security_success_entrust}
                	WHERE ds <= '{start_date}'  and ds>='{last_trade_date}'
                    and type <> 2  -- 交易单类型：0-正常，1-新单，2-对冲单,3-前台补单
                    and status in (1,5)  -- 状态-0:未设置,1:正常成交 2：成交取消,3：成交后修正,4：成交已转出,5：成交已转入,6：成交后内部取消,7:成交已被纠正，-99：删除
                ) a
                group by ds,account_owner_id,trade_view_id,trade_exchange,price
        ) t group by ds,account_owner_id,trade_view_id
    """

    # 结单--结算&待结算：相同订单合约号下，根据相同交易所进行分组汇总成交数量，价格展示平均价。去掉根据价格分组汇总的条件
    sql_settle_units = f"""
        select  ds
               ,account_owner_id
               ,trade_view_id
               ,if(size(collect_set(trade_exchange))=1,max(trade_exchange),concat_ws('@',collect_list(trade_exchange))) as trade_exchange02   -- 交易所为同一个则去重
               ,array_join(collect_list(cast(quantity as string)), '@') as quantity02 -- concat_ws('@',collect_list(quantity))
               ,array_join(collect_list(cast(ave_price as string)), '@') as price02
        from (
                SELECT  ds
                        ,account_owner_id
                        ,trade_view_id
                        ,trade_exchange
                        ,round(nvl(SUM(quantity*price)/SUM(quantity),0),4)    as ave_price
                        ,sum(quantity) as quantity
                FROM
                (
                	SELECT  entrust_id
                	       ,account_owner_id
                	       ,trade_view_id
                	       ,if(stock_type=8192,'--',nvl(exchange,'--')) as trade_exchange
                	       ,price
                	       ,nvl(quantity,0) as quantity
                	       ,amount
                           ,ds
                	FROM {dwd}.{t_dwd_us_security_success_entrust}
                	WHERE ds <= '{start_date}'  and ds>='{last_trade_date}'
                    and status in (1,5)
                	UNION ALL
                	SELECT  entrust_id
                	       ,account_owner_id
                	       ,trade_view_id
                	       ,'HKEX-Tadawul' as trade_exchange
                	       ,price
                	       ,nvl(quantity,0)
                	       ,amount
                           ,ds
                	FROM {dwd}.{t_dwd_all_security_success_entrust}
                	WHERE ds <= '{start_date}'  and ds>='{last_trade_date}'
                	and type <> 2  -- 交易单类型：0-正常，1-新单，2-对冲单,3-前台补单
                    and status in  (1,5)  -- 状态-0:未设置,1:正常成交 2：成交取消,3：成交后修正,4：成交已转出,5：成交已转入,6：成交后内部取消,7:成交已被纠正，-99：删除
                ) a
                group by ds,account_owner_id,trade_view_id,trade_exchange
        ) t group by ds,account_owner_id,trade_view_id
    """
    sql_stock_basic_info = f"""
        SELECT distinct stock_code
               ,security_code
               ,case when coalesce(stock_name_sa,'')<>'' then stock_name_sa 
                    else coalesce(stock_name_en,stock_name)  end AS stock_name
               ,stock_name_en
               ,exchange_type
               ,stock_type
               ,stock_plate
               ,is_va_etf
               ,ds
        FROM {dim}.{t_dim_stock_basic_info}
        WHERE ds <= '{start_date}'  and ds>='{last_trade_date}'
    """

    ## 资产号表
    sql_account = f"""
        SELECT  base_money_account_id AS fund_account
               ,account_owner_id
               ,statement_category
        FROM {dwd}.{t_dwd_asset_account}
        GROUP BY  base_money_account_id
                 ,account_owner_id
                 ,statement_category
    """
    sql_dwd_customer_fund_account = f"select bss_account as account_owner_id, max(member_id) as member_id from {dwd}.{t_dwd_customer_fund_account} group by bss_account"

    sql_insert = f"""
         SELECT  a.balance_log_date as init_date
               ,f.member_id
               ,a.client_id
               ,a.asset_account_id
               ,a.account_owner_id
               ,a.fund_account
               ,a.sequence_no
               ,a.stock_code
               ,c.security_code
               ,c.stock_name
               ,c.stock_name_en
               ,a.stock_id
               ,a.entrust_bs
               ,a.entrust_way
               ,a.money_type
               ,a.exchange_type
               ,a.stock_type      as security_type
               ,IF(a.stock_type=8192,'OPTION',c.stock_type) as stock_type
               ,c.stock_plate
               ,a.trade_platform
               ,a.session_type
               ,b.entrust_cnt
               ,a.total_quantity
               ,a.average_price
               ,a.gloss_amount                                                       AS balance
               ,a.settle_amount                                                      AS clear_balance
               ,a.date_back
               ,b.entrust_no_str
               ,a.clear_date
               ,a.trade_date
               ,a.date_back_fund
               ,a.date_back_stk
               ,a.fare0
               ,a.fare1
               ,a.fare2
               ,a.fare3
               ,a.fare4
               ,a.fare5
               ,a.fare6
               ,a.fare7
               ,a.fare8
               ,a.farex
               ,a.fare9
               ,a.from_source_id
               ,a.from_source_type
               ,a.verify_md5
               ,a.flag_bit
               ,a.features
               ,a.from_source_no
               ,a.commission_rate
               ,a.operator_id
               ,a.operator_name
               ,a.login_id
               ,a.balance_log_date
               ,a.status
               ,a.ibond_interest
               ,a.farey
               ,a.us_exchange
               ,a.buyin_board
               ,a.buyin_direction
               ,a.intent_settlement_date
               ,a.settlement_date
               ,0 as fare0_actual
               ,case
                    when a.exchange_type='SA' then 'Tadawul'
                    when a.exchange_type='K'  then 'HKEX'
                    else g.trade_exchange01 end as trade_exchange01
               ,g.quantity01
               ,g.price01
               ,case
                    when a.exchange_type='SA' then 'Tadawul'
                    when a.exchange_type='K'  then 'HKEX'
                    else h.trade_exchange02 end as trade_exchange02
               ,h.quantity02
               ,h.price02
               ,CASE
                    WHEN a.exchange_type='SA' then ''
                    WHEN d.statement_category = '2' THEN 'DVP'
                    ELSE 'SAFEKEEPING' END                                           AS delivery_method
               ,a.reference
               ,""                                                                   AS items
               ,if(a.exchange_type='SA','','AGENCY')                                 AS transaction_type
               ,now()                                                                AS created_time
               ,now()                                                                AS updated_time
               ,a.holder_id
               ,a.product_type
               ,coalesce(c.is_va_etf,0)                                              AS is_va_etf
               ,a.force_close
               ,a.ds
        FROM temp_order a
        LEFT JOIN temp_entrust b
        ON a.sequence_no = b.sequence_no and a.ds=b.ds
        LEFT JOIN temp_stock_basic_info c
        ON a.stock_code = c.stock_code and  a.exchange_type=c.exchange_type and a.ds=c.ds
        LEFT JOIN temp_asset_account d
        ON a.fund_account = d.fund_account AND a.account_owner_id = d.account_owner_id
        LEFT JOIN temp_customer_fund_account f
        ON a.account_owner_id = f.account_owner_id
        LEFT JOIN temp_trade_units g
        on a.account_owner_id=g.account_owner_id and a.sequence_no=g.trade_view_id and a.ds=g.ds
        LEFT JOIN temp_settle_units h
        on a.account_owner_id=h.account_owner_id and a.sequence_no=h.trade_view_id and a.ds=h.ds
    """

####=========================================================================Code======================================================================================================####
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set spark.sql.sources.partitionColumnTypeInference.enabled = false")
    spark.sql("set spark.sql.hive.caseSensitiveInferenceMode = NEVER_INFER")
    spark.sql("set spark.sql.parser.quotedRegexColumnNames = true")


    #Create temporary view
    spark.sql(sql_dwd_trade_view_for_app).cache().createOrReplaceTempView("temp_order")
    spark.sql(sql_entrust).cache().createOrReplaceTempView("temp_entrust")
    spark.sql(sql_stock_basic_info).cache().createOrReplaceTempView("temp_stock_basic_info")
    spark.sql(sql_trade_units).cache().createOrReplaceTempView("temp_trade_units")
    spark.sql(sql_settle_units).cache().createOrReplaceTempView("temp_settle_units")
    spark.sql(sql_account).cache().createOrReplaceTempView("temp_asset_account")
    spark.sql(sql_dwd_customer_fund_account).cache().createOrReplaceTempView("temp_customer_fund_account")
    spark.sql(sql_insert).write.mode("overwrite").insertInto(t_target)

if __name__ == '__main__':
       main()