#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : dws_sas_settlement_trade_detail_di.py
# Program Version       : V1.00
# Function Description  : dws_report_script
# Business Description  : daily settlement trade detail
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : Byron.wu
# Create Date           : 2023-04-22
# Data Source           : dwd_sas_trd_settlement_detail_record_pat_di,dwd_sas_trd_us_security_success_entrust_di,dwd_sas_trd_security_success_entrust_di
#   ,dim_sa_pub_stock_basic_inf_df,dwd_sas_acc_asset_account_df,dwd_sas_acc_customer_fund_account_df,dim_sa_pub_trade_date_df
# **************************************************************************************************
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
import sys

def main():
####===================================================================Environment========================================================================================####
    spark = SparkSession.builder.appName("dws_sas_trd_settlement_trade_detail_di").enableHiveSupport().getOrCreate()
####===================================================================Parameter==========================================================================================####
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim'
    start_date = sys.argv[1]
    #start_date = '2023-02-17'
    t_target = f'{dws}.dws_sas_trd_settlement_trade_detail_di'

    t_dwd_settlement_detail_record_pat = 'dwd_sas_trd_settlement_detail_record_pat_di'

#     t_dwd_us_security_success_entrust = 'dwd_sas_trd_us_security_success_entrust_di'

#     t_dwd_all_security_success_entrust = 'dwd_sas_trd_all_security_success_entrust_di'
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
    #获取沙股下一个交易日日期(重跑历史数据需要)
    next_trade_date_rdd =spark.sql(f"""
        select min(trade_date) as next_trade_date
        from {dim}.{t_dim_trade_date}
        where trade_date> '{start_date}'
        and sa_trade_status <> '0'
        """).select("next_trade_date").rdd
    if not next_trade_date_rdd.isEmpty():
        next_trade_date = next_trade_date_rdd.max()[0]
    else:
        # 如无法获取下一个交易日则取传参日期
        next_trade_date = start_date
    #沙股往前第15个交易日日期,以计算日增交收的数据场景
    last_15_trade_date =spark.sql(f"""
        select min(trade_date) as min_trade_date
        from
        (select trade_date from {dim}.{t_dim_trade_date}
        where trade_date< '{start_date}'
        and sa_trade_status <> '0'
        order by trade_date desc
        limit 15
        ) a
        """).select("min_trade_date").rdd.max()[0]

####===================================================================SQL==========================================================================================####

    ## 交收表:进行成交纠正 & 部分交收日增数据处理
    sql_settlement_detail_record_pat_01 = f"""
        SELECT  id
           ,client_id
           ,fund_account
           ,balance_log_date
           ,from_source_id
           ,exchange_type
           ,trade_type
           ,trade_date
           ,trade_platform
           ,bss_order_id
           ,bss_success_id
           ,dvp_sequence_number
           ,FROM_UNIXTIME(UNIX_TIMESTAMP(cast (intent_settlement_date as string), 'yyyyMMdd'), 'yyyy-MM-dd')    as intent_settlement_date
           ,FROM_UNIXTIME(UNIX_TIMESTAMP(cast (settlement_date as string), 'yyyyMMdd'), 'yyyy-MM-dd')           as settlement_date
           ,account_owner_id
           ,asset_account_id
           ,entrust_side                                                        AS entrust_bs
           ,stock_id
           ,stock_code
           ,quantity
           ,last_status
           ,party_settle_quantity
           ,current_settle_quantity
           ,price
           ,amount
           ,net_amount
           ,fee_amount
           ,currency                                                            AS money_type
           ,IF(last_status=7 and last_settlement_status=-99,last_status,settlement_status)                     AS settlement_status
           ,sequence_no
           ,settle_amount
           ,current_settle_amount
           ,settle_net_amount
           ,current_settle_net_amount
           ,settle_fee_amount
           ,current_settle_fee_amount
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
           ,farey
           ,flag_bit
           ,IF(last_status=7 and last_settlement_status=-99,last_features,features)                            AS features
           ,IF(last_status=7 and last_settlement_status=-99,last_status,status)                                AS status
           ,buyin_board
           ,buyin_direction
           ,concat_ws('',substr(balance_log_date,1,4),'-',lpad(sequence_no,8,0),'-','000') AS `reference`
           ,force_close
           ,ds
        FROM
        (
           SELECT  id
              ,client_id
              ,fund_account
              ,balance_log_date
              ,from_source_id
              ,exchange_type
              ,trade_type
              ,trade_date
              ,trade_platform
              ,bss_order_id
              ,bss_success_id
              ,dvp_sequence_number
              ,intent_settlement_date
              ,settlement_date
              ,account_owner_id
              ,asset_account_id
              ,entrust_side
              ,stock_id
              ,stock_code
              ,quantity
              ,max_by(status,ds) over(partition by account_owner_id,bss_success_id) as last_status -- 最新状态,7为成交纠正
              ,max_by(settlement_status,ds) over(partition by account_owner_id,bss_success_id) as last_settlement_status -- 最新交收状态
              ,max_by(features,ds) over(partition by account_owner_id,bss_success_id) as last_features -- 最新features
              ,party_settle_quantity
              ,party_settle_quantity - lag(party_settle_quantity,1,0) over(partition by account_owner_id,trade_view_id,bss_success_id order by balance_log_date) as current_settle_quantity
              ,price
              ,amount
              ,net_amount
              ,fee_amount
              ,currency
              ,settlement_status
              ,max_by(trade_view_id,ds) over(partition by trade_date,account_owner_id,bss_success_id) as sequence_no
              ,settle_amount
              ,settle_amount - lag(settle_amount,1,0) over(partition by account_owner_id,trade_view_id,bss_success_id order by balance_log_date) as current_settle_amount
              ,settle_net_amount
              ,settle_net_amount - lag(settle_net_amount,1,0) over(partition by account_owner_id,trade_view_id,bss_success_id order by balance_log_date) as current_settle_net_amount
              ,settle_fee_amount
              ,settle_fee_amount - lag(settle_fee_amount,1,0) over(partition by account_owner_id,trade_view_id,bss_success_id order by balance_log_date) as current_settle_fee_amount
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
              ,farey
              ,flag_bit
              ,features
              ,status
              ,buyin_board
              ,buyin_direction
              ,null as force_close  -- 预留,上游未完成开发
              ,ds
           from {dwd}.{t_dwd_settlement_detail_record_pat}
           where ds>='{last_15_trade_date}' and ds<='{next_trade_date}' -- for支持历史数据重跑成交纠正
           and nvl(status,1111)<>-99
           and (settlement_status <> 1 or (settlement_status=1 and settlement_date = date_format(balance_log_date,"yyyyMMdd"))) -- 获取待交收或成交纠正或存在实际交收的数据
        ) t
        WHERE last_settlement_status=-99 and (last_status=7  or  settlement_status in (1,3,5,6)) or last_settlement_status<>-99  -- 如该条交易数据当日非结束状态,且在后续日期做了非成交纠正性删除,该数据当日不做保留
    """
    sql_settlement_detail_record_pat_02 = f"""
        SELECT  id
           ,client_id
           ,fund_account
           ,balance_log_date
           ,from_source_id
           ,exchange_type
           ,trade_type
           ,trade_date
           ,trade_platform
           ,bss_order_id
           ,bss_success_id
           ,dvp_sequence_number
           ,intent_settlement_date
           ,settlement_date
           ,account_owner_id
           ,asset_account_id
           ,entrust_bs
           ,stock_id
           ,stock_code
           ,quantity
           ,last_status
           ,party_settle_quantity
           ,current_settle_quantity
           ,price
           ,amount
           ,net_amount
           ,fee_amount
           ,money_type
           ,settlement_status
           ,sequence_no
           ,settle_amount
           ,current_settle_amount
           ,settle_net_amount
           ,current_settle_net_amount
           ,settle_fee_amount
           ,current_settle_fee_amount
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
           ,farey
           ,flag_bit
           ,features
           ,status
           ,buyin_board
           ,buyin_direction
           ,`reference`
           ,force_close
           ,ds
        FROM
        (

            SELECT  id
               ,client_id
               ,fund_account
               ,balance_log_date
               ,from_source_id
               ,exchange_type
               ,trade_type
               ,trade_date
               ,trade_platform
               ,bss_order_id
               ,bss_success_id
               ,dvp_sequence_number
               ,intent_settlement_date
               ,settlement_date
               ,account_owner_id
               ,asset_account_id
               ,entrust_bs
               ,stock_id
               ,stock_code
               ,quantity
               ,last_status
               ,party_settle_quantity
               ,current_settle_quantity
               ,price
               ,amount
               ,net_amount
               ,fee_amount
               ,money_type
               ,settlement_status
               ,sequence_no
               ,settle_amount
               ,current_settle_amount
               ,settle_net_amount
               ,current_settle_net_amount
               ,settle_fee_amount
               ,current_settle_fee_amount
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
               ,farey
               ,flag_bit
               ,features
               ,status
               ,buyin_board
               ,buyin_direction
               ,`reference`
               ,row_number() over(partition by asset_account_id,bss_success_id order by balance_log_date) as rn
               ,force_close
               ,ds
            from temp_all
            where settlement_status in (3,5,7)
        ) t
        WHERE   ds <= '{start_date}'  and ds>='{last_trade_date}' and rn =1
        union all
        SELECT  id
           ,client_id
           ,fund_account
           ,balance_log_date
           ,from_source_id
           ,exchange_type
           ,trade_type
           ,trade_date
           ,trade_platform
           ,bss_order_id
           ,bss_success_id
           ,dvp_sequence_number
           ,intent_settlement_date
           ,settlement_date
           ,account_owner_id
           ,asset_account_id
           ,entrust_bs
           ,stock_id
           ,stock_code
           ,quantity
           ,last_status
           ,party_settle_quantity
           ,current_settle_quantity
           ,price
           ,amount
           ,net_amount
           ,fee_amount
           ,money_type
           ,settlement_status
           ,sequence_no
           ,settle_amount
           ,current_settle_amount
           ,settle_net_amount
           ,current_settle_net_amount
           ,settle_fee_amount
           ,current_settle_fee_amount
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
           ,farey
           ,flag_bit
           ,features
           ,status
           ,buyin_board
           ,buyin_direction
           ,`reference`
           ,force_close
           ,ds
        FROM temp_all
        WHERE ds <= '{start_date}'  and ds>='{last_trade_date}' and settlement_status in (1,2,4,6)
    """

    sql_stock_basic_info = f"""
        SELECT distinct stock_code
               ,security_code
               ,IF(exchange_type = 'SA',stock_name_sa,stock_name) AS stock_name
               ,stock_name_en
               ,exchange_type
               ,stock_type
               ,stock_plate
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
#     sql_dim_settle_exchange_rate = f"""
#         SELECT  origin_currency
#                ,rate
#                ,balance_log_date
#         FROM {dim}.{t_dim_settle_exchange_rate}
#         WHERE balance_log_date <= '{start_date}'
#         AND balance_log_date>='{last_trade_date}'
#         AND dest_money_type = 32
#         AND exchange_rate_type = 2  -- 使用账面汇率,2-账面汇率,4-结算汇率
#         AND calculate_method = 0
#         group by origin_currency,rate,balance_log_date
#     """
    sql_dwd_customer_fund_account = f"select bss_account as account_owner_id, max(member_id) as member_id from {dwd}.{t_dwd_customer_fund_account} group by bss_account"

    sql_insert = f"""
         SELECT  a.id
               ,f.member_id
               ,a.client_id
               ,a.asset_account_id
               ,a.account_owner_id
               ,a.fund_account
               ,a.trade_type
               ,a.sequence_no
               ,a.stock_code
               ,c.stock_name
               ,c.stock_name_en
               ,c.security_code
               ,a.stock_id
               ,c.stock_type
               ,c.stock_plate
               ,a.money_type
               ,a.exchange_type
               ,a.entrust_bs
               ,a.trade_platform
               ,a.bss_order_id
               ,a.bss_success_id
               ,a.dvp_sequence_number
               ,a.settlement_status
               ,a.quantity
               ,a.party_settle_quantity
               ,a.current_settle_quantity
               ,a.price
               ,a.amount
               ,a.net_amount
               ,a.fee_amount
               ,a.settle_amount
               ,a.current_settle_amount
               ,a.settle_net_amount
               ,a.current_settle_net_amount
               ,a.settle_fee_amount
               ,a.current_settle_fee_amount
               ,a.intent_settlement_date
               ,a.balance_log_date
               ,a.settlement_date
               ,a.trade_date
               ,a.fare0
               ,a.fare1
               ,a.fare2
               ,a.fare3
               ,a.fare4
               ,a.fare5
               ,a.fare6
               ,a.fare7
               ,a.fare8
               ,a.fare9
               ,a.farex
               ,a.farey
               ,a.from_source_id
               ,a.flag_bit
               ,a.features
               ,a.status
               ,a.buyin_board
               ,a.buyin_direction
               ,CASE
                    WHEN a.exchange_type='SA' then ''
                    WHEN d.statement_category = '2' THEN 'DVP'
                    ELSE 'SAFEKEEPING' END                                           AS delivery_method
               ,a.reference
               ,""                                                                   AS items
               ,if(a.exchange_type='SA','','AGENCY')                                 AS transaction_type
               ,now()                                                                AS created_time
               ,now()                                                                AS updated_time
               ,a.force_close                                                        AS force_close
               ,a.ds
        FROM temp_record a
        LEFT JOIN temp_stock_basic_info c
        ON a.stock_code = c.stock_code and a.exchange_type=c.exchange_type  and a.ds=c.ds
        LEFT JOIN temp_asset_account d
        ON a.fund_account = d.fund_account AND a.account_owner_id = d.account_owner_id
        LEFT JOIN temp_customer_fund_account f
        ON a.account_owner_id = f.account_owner_id
    """

####=========================================================================Code======================================================================================================####

    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set spark.sql.sources.partitionColumnTypeInference.enabled = false")
    spark.sql("set spark.sql.hive.caseSensitiveInferenceMode = NEVER_INFER")
    spark.sql("set spark.sql.parser.quotedRegexColumnNames = true")


    #Create temporary view
    spark.sql(sql_settlement_detail_record_pat_01).cache().createOrReplaceTempView("temp_all")
    spark.sql(sql_settlement_detail_record_pat_02).cache().createOrReplaceTempView("temp_record")
    spark.sql(sql_stock_basic_info).cache().createOrReplaceTempView("temp_stock_basic_info")
#     spark.sql(sql_settle_units).cache().createOrReplaceTempView("temp_settle_units")
    spark.sql(sql_account).cache().createOrReplaceTempView("temp_asset_account")
#     spark.sql(sql_dim_settle_exchange_rate).cache().createOrReplaceTempView("temp_exchange_rate")
    spark.sql(sql_dwd_customer_fund_account).cache().createOrReplaceTempView("temp_customer_fund_account")
    spark.sql(sql_insert).write.mode("overwrite").insertInto(t_target)

if __name__ == "__main__":
    main()
