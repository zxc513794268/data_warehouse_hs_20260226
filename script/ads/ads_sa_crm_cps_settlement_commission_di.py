#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_crm_cps_settlement_commission_di.py
# Program Version       : V1.00
# Function Description  : ads_script
# Business Description  : CPS
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : byron.wu
# Create Date           : 2023-11-08
# Data Source           :
# Log                   : @2024-05-08 11:00:00 byron.wu -- 增加美股订单
#**************************************************************************************************
from pyspark.sql import SparkSession
from pyspark import StorageLevel
from pyspark.sql.functions import *
import sys
from datetime import datetime, timedelta


def main():
    ####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("ads_sa_crm_cps_settlement_commission_di").enableHiveSupport().getOrCreate()
    ####====================================================================== Parameter ===================================================================================================####
    #User-defined  variable
    start_date = sys.argv[1]
    target_table = 'ads_sa_crm_cps_settlement_commission_di'
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim'

    dws_sas_trd_settlement_trade_detail_di = 'dws_sas_trd_settlement_trade_detail_di'
    dws_sas_trd_client_trade_success_detail_di = 'dws_sas_trd_client_trade_success_detail_di'
    dws_sas_trd_client_success_entrust_di = 'dws_sas_trd_client_success_entrust_di'
    dim_sa_pub_trade_date_df = 'dim_sa_pub_trade_date_df'
    dim_sa_pub_settle_exchange_rate_df = 'dim_sa_pub_settle_exchange_rate_df'

    dwd_sas_trd_money_account_balance_log_di = 'dwd_sas_trd_money_account_balance_log_di'
    ####=========================================================================SQL======================================================================================================####
    # 获取沙股最近一个交易日,以判断当天是否交易日。非交易日做数据填充
    late_sa_trade_date = spark.sql(f"""
                select max(trade_date) as late_sa_trade_date
                from {dim}.{dim_sa_pub_trade_date_df}
                where trade_date<='{start_date}'
                and sa_trade_status <> '0'
                """).select("late_sa_trade_date").rdd.max()[0]
    # 获取沙股往前第15个交易日日期,如日历表无往前日期则为第一个交易日
    last_15_trade_date = spark.sql(f"""
                select min(trade_date) as min_trade_date
                from
                (select trade_date from {dim}.{dim_sa_pub_trade_date_df}
                where trade_date<= '{start_date}'
                and sa_trade_status <> '0'
                order by trade_date desc
                limit 16
                ) a
                """).select("min_trade_date").rdd.max()[0]
    # 当天对应的美股交收日
    us_settle_date_rdd = spark.sql(f"""
                    select 
                        trade_date as us_settle_date
                    from {dwd}.{dwd_sas_trd_money_account_balance_log_di}
                    where ds ='{start_date}'
                    and transfer_biz_type = 82
                    and currency = 'USD'
                    limit 1""").select("us_settle_date").rdd
    latest_us_settle_date = spark.sql(f"""
                select 
                    max(trade_date) as latest_us_settle_date
                from sahm_dwd.dwd_sas_trd_money_account_balance_log_di
                where ds <='{start_date}' and ds>=date_sub('{start_date}',15)
                and transfer_biz_type = 82
                and currency = 'USD'
                """).select("latest_us_settle_date").rdd.max()[0]
    if not us_settle_date_rdd.isEmpty():
        us_settle_date = us_settle_date_rdd.max()[0]
        print("当天交收流水对应的美股交收日,us_settle_date:" + us_settle_date)
        print("最近一个交收流水对应的美股交收日,latest_us_settle_date:" + latest_us_settle_date)
    else:
        us_settle_date = ''
        latest_us_settle_date = (datetime.strptime(latest_us_settle_date, '%Y-%m-%d') + timedelta(days=1)).strftime(
            '%Y-%m-%d')
        print("当天交收流水无美股交收")
        print("最近一个交收流水对应的美股交收日+1 day,latest_us_settle_date:" + latest_us_settle_date)

    # 获取美股近5个交易日日期
    last_5_trade_date = spark.sql(f"""
            select min(trade_date) as min_trade_date
            from
            (select trade_date from {dim}.{dim_sa_pub_trade_date_df}
            where trade_date<= '{start_date}'
            and us_trade_status <> '0'
            order by trade_date desc
            limit 5
            ) a
            """).select("min_trade_date").rdd.max()[0]
    # 获取当天状态已结束/待交收的所有订单id
    all_order_sql = f"""
            select
                member_id
                ,account_owner_id
                ,asset_account_id
                ,bss_order_id
                ,stock_id
            FROM  {dws}.{dws_sas_trd_settlement_trade_detail_di}
            where ds='{start_date}'
            and trade_type=1
            and entrust_bs in (1,2)               -- 买卖方向：1-买，2-卖
            and settlement_status in (1,2,3,4,5,6)     -- 交收状态：1-已交收,2-待交收,3-失败,4-逾期未交收,5-取消,6-部分交收
            group by member_id,bss_order_id,account_owner_id,asset_account_id,stock_id
            """

    settled_sql = f"""
            SELECT
                t.member_id
                ,t.account_owner_id
                ,t.asset_account_id
                ,t.bss_order_id             as order_id
                ,t.stock_id                 as security_id
                ,if(size(collect_set(t1.sequence_no))=1,max(t1.sequence_no),concat_ws('@',collect_list(t1.sequence_no))) as sequence_no_list
                ,max(t1.entrust_bs)             as entrust_bs
                ,max(t1.settlement_date)        as settle_time
                ,max(t1.trade_date)             as trade_date
                ,max(t3.trade_time)             as trade_time
                ,max(t1.money_type)             as money_type
                ,max(t2.security_type)          as stock_type
                ,max(t1.stock_code)             as stock_code
                ,max(t1.stock_name)             as stock_name
                ,CASE
                     WHEN MAX(CASE WHEN t1.settlement_status IN (2,4,6) THEN 1 ELSE 0 END) = 1 THEN 2
                     WHEN MAX(CASE WHEN t1.settlement_status IN (1,3,5) THEN 1 ELSE 0 END) = 1 THEN 1
                     WHEN MAX(CASE WHEN t1.settlement_status =7 THEN 0 ELSE 1 END) = 0         THEN -99
                     ELSE 0 END                 as settle_status
                ,sum(t1.amount)                 as trade_amount
                ,sum(t1.net_amount)             as trade_net_amount
                ,sum(t1.quantity)               as trade_quantity
                ,case when sum(t1.party_settle_quantity)>sum(t1.quantity) then sum(t1.quantity)
                    else sum(t1.party_settle_quantity) end as settle_quantity
                ,CASE
                     WHEN MAX(CASE WHEN t1.settlement_status IN (2, 4, 6) THEN 1 ELSE 0 END) = 1    THEN 3
                     WHEN MAX(CASE WHEN t1.settlement_status IN (3, 5) THEN 1 ELSE 0 END) = 1       THEN 2
                     WHEN MAX(CASE WHEN t1.settlement_status = 1 THEN 1 ELSE 0 END) = 1             THEN 1
                     WHEN MAX(CASE WHEN t1.settlement_status = 7 THEN 0 ELSE 1 END) = 0             THEN -99
                     ELSE 0 END                 as settle_type
                ,case when max(commission_rate)=sum(nvl(commission_rate,0))/count(1) then max(commission_rate) else sum(fare0)/sum(amount) end as commission_rate
                ,sum(t1.fare0) as commission
                ,sum(t1.fare0) as commission_exchange
                ,1             as exchange_rate
                ,sum(t1.fare1) as fare1
                ,sum(t1.fare2) as fare2
                ,sum(t1.fare3) as fare3
                ,sum(t1.fare4) as fare4
                ,sum(t1.fare5) as fare5
                ,sum(t1.fare6) as fare6
                ,sum(t1.fare7) as fare7
                ,sum(t1.fare8) as fare8
                ,sum(t1.fare9) as fare9
                ,sum(t1.farex) as farex
                ,sum(t1.farey) as farey
            FROM t_all_order t
            left join
            (
                select
                    bss_order_id
                    ,account_owner_id
                    ,asset_account_id
                    ,stock_id
                    ,stock_code
                    ,stock_name
                    ,stock_type
                    ,sequence_no
                    ,entrust_bs
                    ,money_type
                    ,amount
                    ,net_amount
                    ,quantity
                    ,party_settle_quantity
                    ,settlement_date
                    ,settlement_status
                    ,trade_date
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
                from {dws}.{dws_sas_trd_settlement_trade_detail_di}
                where  trade_type=1
                and entrust_bs in (1,2)
                and
                (
                    (
                        ds>='{last_15_trade_date}' and ds<='{start_date}'
                        and settlement_status in (1,3,5,7)
                    )
                    OR
                    (ds='{start_date}'  and settlement_status in (2,4,6))
                )
            ) t1
            on t.asset_account_id = t1.asset_account_id and t.bss_order_id = t1.bss_order_id and t.stock_id=t1.stock_id
            /* t1 粒度 比 t2 小 */
            left join
            (
                select
                    asset_account_id
                    ,sequence_no
                    ,security_type
                    ,commission_rate
                from {dws}.{dws_sas_trd_client_trade_success_detail_di}
                where ds<='{start_date}' and ds>='{last_15_trade_date}' and exchange_type='SA' and status in (1,5)
            ) t2
            on t1.asset_account_id = t2.asset_account_id and t1.sequence_no = t2.sequence_no
            left join
            (
                select
                    account_owner_id
                    ,asset_account_id
                    ,order_id
                    ,stock_id
                    ,max(trade_date) as trade_date
                    ,max(transact_time) as trade_time
                from {dws}.{dws_sas_trd_client_success_entrust_di}
                where ds<='{start_date}' and ds>='{last_15_trade_date}'
                and market=8 and status in (1,5)    -- 状态-0:未设置,1:正常成交 2：成交取消,3：成交后修正,4：成交已转出,5：成交已转入,6：成交后内部取消,7:成交已被纠正，-99：删除
                and type<>2     -- 交易单类型：0-正常，1-新单，2-对冲单,3-前台补单
                group by account_owner_id,asset_account_id,order_id,stock_id
            ) t3
            on t.asset_account_id=t3.asset_account_id and t.bss_order_id=t3.order_id and t.stock_id=t3.stock_id
            group by t.member_id,t.account_owner_id,t.asset_account_id,t.bss_order_id,t.stock_id
            """
    # 新增美股-20240508
    us_settled_sql = f"""
            SELECT
                t.member_id
                ,t.account_owner_id
                ,t.asset_account_id
                ,t.order_id
                ,t.security_id
                ,concat(replace('{start_date}','-',''),t.asset_account_id,t.order_id,t.security_id)                          as combination_id
                ,if(size(collect_set(t.sequence_no))=1,max(t.sequence_no),concat_ws('@',collect_list(cast(t.sequence_no as string))))   as sequence_no_list
                ,max(t.entrust_bs)              as entrust_bs
                ,case when max(t.settle_time)='{us_settle_date}' then '{start_date}' else max(t.settle_time)  end as settle_time   -- 交收时刻的美股交收时间改为当天的沙特日期
                ,max(t.trade_date)              as trade_date
                ,max(t.trade_time)              as trade_time
                ,max(t.money_type)              as money_type
                ,max(t.stock_type)              as stock_type
                ,max(t.stock_code)              as stock_code
                ,max(t.stock_name)              as stock_name
                ,case when max(t.settle_time)='{us_settle_date}' then 1 else 2 END  as settle_status
                ,sum(t.amount)                  as trade_amount
                ,sum(t1.clear_balance)          as trade_net_amount
                ,sum(t.quantity)               as trade_quantity
                ,case when max(t.settle_time)='{us_settle_date}'  then sum(t.quantity) else 0 end as settle_quantity
                ,case when max(t.settle_time)='{us_settle_date}' then 1 else 3 END  as settle_type
                ,case when max(t1.commission_rate)=sum(nvl(t1.commission_rate,0))/count(1) then max(t1.commission_rate) else sum(t1.fare0)/sum(t1.balance) end as commission_rate
                ,sum(t1.fare0) as commission
                ,sum(t1.fare0*t2.exchange_rate) commission_exchange
                ,max(t2.exchange_rate) as exchange_rate
                ,sum(t1.fare1) as fare1
                ,sum(t1.fare2) as fare2
                ,sum(t1.fare3) as fare3
                ,sum(t1.fare4) as fare4
                ,sum(t1.fare5) as fare5
                ,sum(t1.fare6) as fare6
                ,sum(t1.fare7) as fare7
                ,sum(t1.fare8) as fare8
                ,sum(t1.fare9) as fare9
                ,sum(t1.farex) as farex
                ,sum(t1.farey) as farey
            FROM
            (
                SELECT
                    member_id
                    ,account_owner_id
                    ,asset_account_id
                    ,trade_view_id as sequence_no
                    ,order_id
                    ,case when entrust_side in (1,3) then 1 else 2 end as entrust_bs
                    ,FROM_UNIXTIME(UNIX_TIMESTAMP(cast (max(holding_settle_date) as string), 'yyyyMMdd'), 'yyyy-MM-dd') as settle_time
                    ,stock_id as security_id
                    ,max(currency) as money_type
                    ,max(stock_code) as stock_code
                    ,max(stock_name) as stock_name
                    ,max(stock_type) as stock_type
                    ,max(trade_date) as  trade_date
                    ,max(transact_time) as trade_time
                    ,sum(quantity) as quantity
                    ,sum(amount) as amount
                FROM {dws}.{dws_sas_trd_client_success_entrust_di}
                where ds>='{last_5_trade_date}' and ds<='{start_date}'
                and market=2 and status<>-99
                and entrust_side in (1,2,3,4)
                and holding_settle_date>=replace('{latest_us_settle_date}','-','')  -- 获取代交收或当天交收订单,过滤历史已交收数据
                and( stock_type<>8192 or ( stock_type=8192 and FLAG_BIT & (2+4+8) = 0) )  -- 过滤期权行权
                group by member_id, account_owner_id, asset_account_id, order_id, stock_id,trade_view_id,entrust_side
            ) t
            left join
            (
                select
                    asset_account_id
                    ,sequence_no
                    ,security_type
                    ,commission_rate
                    ,balance
                    ,clear_balance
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
                from {dws}.{dws_sas_trd_client_trade_success_detail_di}
                where ds>='{last_5_trade_date}' and ds<='{start_date}' and exchange_type='P' and status<>-99
            ) t1
            on t.asset_account_id=t1.asset_account_id and t.sequence_no=t1.sequence_no
            left join 
            (
                SELECT  balance_log_date
                       ,origin_currency
                       ,min(rate) as exchange_rate
                FROM {dim}.{dim_sa_pub_settle_exchange_rate_df}
                WHERE balance_log_date='{start_date}'
                -- AND origin_money_type = 4   -- 换汇原币种USD：4
                and dest_money_type = 32    -- 目标币种SAR：32
                AND exchange_rate_type = 2  -- 使用账面汇率：2
                AND calculate_method = 0    -- 乘法
                group by balance_log_date,origin_currency
            ) t2 
            on t.money_type=t2.origin_currency
            group by t.member_id, t.account_owner_id, t.asset_account_id, t.order_id, t.security_id
            """

    # 交易日执行语句
    insert_sql = f"""
            insert overwrite table {ads}.{target_table} partition(ds)
            select
                '{start_date}' as init_date
                ,member_id
                ,account_owner_id
                ,asset_account_id
                ,order_id
                ,concat(replace('{start_date}','-',''),asset_account_id,order_id,security_id) as combination_id
                ,sequence_no_list
                ,entrust_bs
                ,settle_time
                ,trade_date
                ,trade_time
                ,'SA' as exchange_type
                ,money_type
                ,stock_type
                ,stock_code
                ,security_id
                ,stock_name
                ,settle_status
                ,trade_amount
                ,trade_net_amount
                ,trade_quantity
                ,settle_quantity
                ,settle_type
                ,commission_rate
                ,commission
                ,commission_exchange
                ,exchange_rate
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
                ,'system'                            AS created_by
                ,'system'                            AS updated_by
                ,current_timestamp()                 AS created_time
                ,current_timestamp()                 AS updated_time
                ,"{start_date}"                      AS ds
            FROM t_settled
            union all
            select
                '{start_date}' as init_date
                ,member_id
                ,account_owner_id
                ,asset_account_id
                ,order_id
                ,concat(replace('{start_date}','-',''),asset_account_id,order_id,security_id) as combination_id
                ,sequence_no_list
                ,entrust_bs
                ,settle_time
                ,trade_date
                ,trade_time
                ,'P' as exchange_type
                ,money_type
                ,stock_type
                ,stock_code
                ,security_id
                ,stock_name
                ,settle_status
                ,trade_amount
                ,trade_net_amount
                ,trade_quantity
                ,settle_quantity
                ,settle_type
                ,commission_rate
                ,commission
                ,commission_exchange
                ,exchange_rate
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
                ,'system'                            AS created_by
                ,'system'                            AS updated_by
                ,current_timestamp()                 AS created_time
                ,current_timestamp()                 AS updated_time
                ,"{start_date}"                      AS ds
            FROM t_settled_us
            """
    # 非交易日执行语句
    insert_sql_no_trade = f"""
            insert overwrite table {ads}.{target_table} partition(ds)
            select
                '{start_date}' as init_date
                ,member_id
                ,account_owner_id
                ,asset_account_id
                ,order_id
                ,concat(replace('{start_date}','-',''),asset_account_id,order_id,security_id) as combination_id
                ,sequence_no_list
                ,entrust_bs
                ,settle_time
                ,trade_date
                ,trade_time
                ,exchange_type
                ,money_type
                ,stock_type
                ,stock_code
                ,security_id
                ,stock_name
                ,settle_status
                ,trade_amount
                ,trade_net_amount
                ,trade_quantity
                ,settle_quantity
                ,settle_type
                ,commission_rate
                ,commission
                ,commission_exchange
                ,exchange_rate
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
                ,'system'                            AS created_by
                ,'system'                            AS updated_by
                ,current_timestamp()                 AS created_time
                ,current_timestamp()                 AS updated_time
                ,"{start_date}"                      AS ds
            FROM {ads}.{target_table}
            where ds='{late_sa_trade_date}' and exchange_type='SA' and settle_status=2
            union all
            select
                '{start_date}' as init_date
                ,member_id
                ,account_owner_id
                ,asset_account_id
                ,order_id
                ,concat(replace('{start_date}','-',''),asset_account_id,order_id,security_id) as combination_id
                ,sequence_no_list
                ,entrust_bs
                ,settle_time
                ,trade_date
                ,trade_time
                ,'P' as exchange_type
                ,money_type
                ,stock_type
                ,stock_code
                ,security_id
                ,stock_name
                ,settle_status
                ,trade_amount
                ,trade_net_amount
                ,trade_quantity
                ,settle_quantity
                ,settle_type
                ,commission_rate
                ,commission
                ,commission_exchange
                ,exchange_rate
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
                ,'system'                            AS created_by
                ,'system'                            AS updated_by
                ,current_timestamp()                 AS created_time
                ,current_timestamp()                 AS updated_time
                ,"{start_date}"                      AS ds
            FROM t_settled_us
            """
    ####==========================================================================Code========================================================================================================####

    # Create temporary view
    # Load partition data
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")

    spark.sql(all_order_sql).createOrReplaceTempView("t_all_order")
    spark.sql(settled_sql).createOrReplaceTempView("t_settled")
    spark.sql(us_settled_sql).createOrReplaceTempView("t_settled_us")
    if late_sa_trade_date == start_date:
        spark.sql(insert_sql)
        print("SA交易日跑数")
    else:
        spark.sql(insert_sql_no_trade)
        print("非SA交易日跑数，填充最近一个交易日SA待结算订单数据")


main()
