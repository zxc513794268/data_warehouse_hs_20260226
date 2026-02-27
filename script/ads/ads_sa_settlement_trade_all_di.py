#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称 : ads_sa_settlement_trade_all_di.py
# 程序版本 : V4.00
# 功能描述 : ads层开发脚本StorageLevel
# 业务描述 : 沙特用户交易表
# 参数描述 :
# 执行频率 ：每日
# @Author : byron.wu
# @Time   : YYYY-MM-DD
# 数据来源 : dws_sas_settlement_trade_detail_di,dws_sas_trd_client_trade_success_detail_di,dim_sa_pub_trade_date_df
# 变更日志 :
# 1.2024/04/29 : 优化当美股休市但是有做清算时,交易摘要和结算数据取数展示的逻辑
# 2.2024/08/29 : 新增OWS基金数据
# 3.2024/11/21 : 合规性要求改造
#**************************************************************************************************
from pyspark.sql import SparkSession
from pyspark import StorageLevel
from pyspark.sql.functions import *
import sys
import ast
from datetime import datetime, timedelta


def main():
####===================================================================Environment========================================================================================####
    spark = SparkSession.builder.appName("ads_sa_settlement_trade_all_di").enableHiveSupport().getOrCreate()
####===================================================================Parameter==========================================================================================####
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim'

    in_date = sys.argv[1]
    statement_type = '1'
    target_table = 'ads_sa_settlement_trade_all_di'
    dws_sas_trd_settlement_trade_detail_di = 'dws_sas_trd_settlement_trade_detail_di'

    dws_sas_trd_client_trade_success_detail_di = 'dws_sas_trd_client_trade_success_detail_di'

    dim_sa_pub_settle_exchange_rate_df = 'dim_sa_pub_settle_exchange_rate_df'

    dim_sa_pub_trade_date_df = 'dim_sa_pub_trade_date_df'

    dwd_sas_trd_statement_trade_info_di = 'dwd_sas_trd_statement_trade_info_di'

    dwd_sas_trd_statement_base_info_di = 'dwd_sas_trd_statement_base_info_di'

    dwd_sas_trd_money_account_balance_log_di='dwd_sas_trd_money_account_balance_log_di'

    dws_sas_pty_user_info_df = 'dws_sas_pty_user_info_df'
    # 合规性要求改造新增
    dws_sas_trd_client_success_entrust_di = 'dws_sas_trd_client_success_entrust_di'

    #初始化trade_map
    trade_map = {}

    # 获取沙股上一个交易日日期
    last_trade_date =spark.sql(f"""
        select max(trade_date) as last_trade_date
        from {dim}.{dim_sa_pub_trade_date_df}
        where trade_date< '{in_date}'
        and sa_trade_status <> '0'
        """).select("last_trade_date").rdd.max()[0]
    # 判断沙股上一个交易日是否有成交纠正
    rectify_status=spark.sql(f"""
        select case when count(1)>1 then 1 else 0 end  as rectify_status
        from {dws}.{dws_sas_trd_client_trade_success_detail_di}
        where ds=(select max(trade_date) as last_trade_date
        from {dim}.{dim_sa_pub_trade_date_df}
        where trade_date< '{in_date}'
        and sa_trade_status <> '0')
        and status=7
        """).select("rectify_status").rdd.max()[0]
    # 获取沙股往前第15个交易日日期,保底获取结算&待结算数据能获取全
    last_15_trade_date =spark.sql(f"""
        select min(trade_date) as min_trade_date
        from
        (select trade_date from {dim}.{dim_sa_pub_trade_date_df}
        where trade_date< '{in_date}'
        and sa_trade_status <> '0'
        order by trade_date desc
        limit 15
        ) a
        """).select("min_trade_date").rdd.max()[0]
    # 沙股上一个交易日有成交纠正则重跑该日数据
    if rectify_status == 1:
        date_list = [in_date,last_trade_date]
    else:
        date_list = [in_date]
    # 轮询两个日期之间数据
    for start_date in date_list:
        # 1.获取结单日对应交易日
        us_trade_date = spark.sql(f"""
                select max(trade_date) as us_trade_date
                from {dim}.{dim_sa_pub_trade_date_df}
                where trade_date < '{start_date}'
                and us_trade_status <> '0'
                """).select("us_trade_date").rdd.max()[0]
        sa_trade_status = spark.sql(f"""
                select sa_trade_status
                from {dim}.{dim_sa_pub_trade_date_df}
                where trade_date = '{start_date}'
                """).select("sa_trade_status").rdd.max()[0]
        # 获取最近一个基金交易日(考虑营业日非基金日时待结算的数据)
        latest_fund_trade_date = spark.sql(f"""
                        select max(trade_date) as latest_fund_trade_date
                        from {dim}.{dim_sa_pub_trade_date_df}
                        where trade_date <= '{start_date}'
                        and fund_trade_status <> '0'
                        """).select("latest_fund_trade_date").rdd.max()[0]
        # 获取最近一个沙股交易日(考虑营业日非沙股交易日时待结算的数据)
        latest_sa_trade_date = spark.sql(f"""
                        select max(trade_date) as latest_sa_trade_date
                        from {dim}.{dim_sa_pub_trade_date_df}
                        where trade_date <= '{start_date}'
                        and sa_trade_status <> '0'
                         """).select("latest_sa_trade_date").rdd.max()[0]
        # 获取最近一个美股交收日(考虑营业日非美股交易日时待结算的数据)
        latest_us_settle_date = spark.sql(f"""
            select 
                max(trade_date) as latest_us_settle_date
            from sahm_dwd.dwd_sas_trd_money_account_balance_log_di
            where ds <='{start_date}' and ds>=date_sub('{start_date}',15)
            and transfer_biz_type = 82
            and currency = 'USD'
            """).select("latest_us_settle_date").rdd.max()[0]
        # 获取传入日期in_date的沙股下一个交易日日期(重跑历史数据时,in_date非dws最新分区,需要获取下一个交易日的纠正新单数据),当 in_date非沙股交易日,next_trade_date=in_date
        next_trade_date_rdd = spark.sql(f"""
            select min(trade_date) as next_trade_date
            from {dim}.{dim_sa_pub_trade_date_df}
            where trade_date> '{start_date}'
            and sa_trade_status <> '0'
            """).select("next_trade_date").rdd
        if not next_trade_date_rdd.isEmpty() and int(sa_trade_status)==1:
            next_trade_date = next_trade_date_rdd.max()[0]
        else:
            # 如无法获取下一个交易日则取传参日期
            next_trade_date = start_date
        us_settle_date_rdd=spark.sql(f"""
            select 
                trade_date as us_settle_date
            from {dwd}.{dwd_sas_trd_money_account_balance_log_di}
            where ds ='{start_date}'
            and transfer_biz_type = 82
            and currency = 'USD'
            limit 1""").select("us_settle_date").rdd

        if not us_settle_date_rdd.isEmpty():
            us_settle_date = us_settle_date_rdd.max()[0]
        else:
            us_settle_date = ''
        day_map = {'跑数日期【'+f'{start_date}】': {'us_trade_date': f'{us_trade_date}'
        ,'交收流水的美股交收日us_settle_date': f'{us_settle_date}'
        ,'最近一个美股交收日latest_us_settle_date': f'{latest_us_settle_date}'
        ,'结单日是否沙股交易日sa_trade_status': f'{sa_trade_status}'
        ,'是否成交纠正重跑rectify_status': f'{rectify_status}'
        ,'当前日期的下一个沙股交易日next_trade_date(非沙股交易日则取值当日)': f'{next_trade_date}'}}
        trade_map.update(day_map)

####===================================================================SQL==========================================================================================####
        ### 2.数据清洗
        exchange_rate_sql = f"""
            SELECT  balance_log_date
                    ,origin_currency
                    ,min(rate) as rate
            FROM {dim}.{dim_sa_pub_settle_exchange_rate_df}
            WHERE balance_log_date<='{start_date}' and balance_log_date>='{last_15_trade_date}'
            and dest_money_type = 32
            AND exchange_rate_type = 2  -- 使用账面汇率,2-账面汇率,4-结算汇率
            AND calculate_method = 0
            group by balance_log_date,origin_currency
        """
        filter_sql = f"""
            SELECT  t.member_id
                   ,t.client_id
                   ,t.account_owner_id
                   ,t.balance_log_date
                   ,t.init_date
                   ,t.fund_account
                   ,t.sequence_no
                   ,t.stock_code
                   ,t.stock_name
                   ,t.stock_name_en
                   ,t.stock_type
                   ,t.stock_plate
                   ,t.money_type
                   ,t.exchange_type
                   ,t.entrust_bs
                   ,t.entrust_way
                   ,t.trade_exchange01
                   ,t.quantity01
                   ,t.price01
                   ,t.trade_exchange02
                   ,t.quantity02
                   ,t.price02
                   ,t.balance
                   ,t.clear_balance
                   ,t.clear_date
                   ,t.trade_date
                   ,coalesce(csd.trade_time,t.trade_date) as trade_time -- 获取不到实际成交时间则取值交易日
                   ,t.date_back
                   ,t.date_back_fund
                   ,t.date_back_stk
                   ,t.fare0
                   ,t.fare1
                   ,t.fare2
                   ,t.fare3
                   ,t.fare4
                   ,t.fare5
                   ,t.fare6
                   ,t.fare7
                   ,t.fare8
                   ,t.fare9
                   ,t.farex
                   ,t.farey
                   ,t.delivery_method
                   ,t.reference
                   ,case 
                        when t.flag_bit&2=2 then 2
                        when t.flag_bit&4=4 then 4
                        when t.flag_bit&8=8 then 8
                        else '' end as items
                   ,t.transaction_type
                   ,t.force_close
                   ,t.ds
                   ,if(t.money_type='SAR',1,t1.rate)    AS  exchange_rate
            from {dws}.{dws_sas_trd_client_trade_success_detail_di} t
            LEFT JOIN 
            (
                SELECT
                    ds
                    ,account_owner_id
                    ,trade_view_id      as sequence_no
                    ,substr(max(transact_time),1,19) as trade_time 
                FROM {dws}.{dws_sas_trd_client_success_entrust_di} 
                WHERE  ds >= '{last_15_trade_date}'
                AND ds<='{next_trade_date}'
                AND status in (1,5)
                GROUP BY ds,account_owner_id,trade_view_id
            ) csd
            on t.ds=csd.ds and t.account_owner_id=csd.account_owner_id and t.sequence_no=csd.sequence_no
            left join temp_rate t1 
            on t.money_type = t1.origin_currency 
            and 
            (
                t.exchange_type='P' and t.balance_log_date=t1.balance_log_date 
                or t.exchange_type='SA' and  t.trade_date=t1.balance_log_date
            )
            where t.ds >= '{last_15_trade_date}'
            and
            (
               (t.exchange_type='P' and t.ds<='{start_date}')
            or
               (t.exchange_type='SA' and t.ds<='{next_trade_date}')
            )    -- 此处沙股使用next_trade_date而不是start_date,跑历史结单next_trade_date有start_date沙股交易日的成交价纠正新单数据
            and t.status in (1,5)
        """
        settle_sql = f"""
            select   t.member_id
                    ,t.client_id
                    ,t.account_owner_id
                    ,t.balance_log_date
                    ,t.fund_account
                    ,t.sequence_no
                    ,t.stock_code
                    ,t.stock_name
                    ,t.stock_name_en
                    ,t.stock_type
                    ,t.stock_plate
                    ,t.money_type
                    ,t.exchange_type
                    ,t.entrust_bs
                    ,t.bss_success_id
                    ,t.settlement_status
                    ,t.quantity
                    ,t.party_settle_quantity
                    ,t.current_settle_quantity
                    ,t.price
                    ,t.amount
                    ,t.net_amount
                    ,t.fee_amount
                    ,t.settle_amount
                    ,t.current_settle_amount
                    ,t.settle_net_amount
                    ,t.current_settle_net_amount
                    ,t.settle_fee_amount
                    ,t.current_settle_fee_amount
                    ,t.intent_settlement_date
                    ,t.trade_date
                    ,coalesce(csd.trade_time,t.trade_date) as trade_time -- 获取不到实际成交时间则取值交易日
                    ,t.settlement_date
                    ,t.features
                    ,t.fare0
                    ,t.fare1
                    ,t.fare2
                    ,t.fare3
                    ,t.fare4
                    ,t.fare5
                    ,t.fare6
                    ,t.fare7
                    ,t.fare8
                    ,t.fare9
                    ,t.farex
                    ,t.farey
                    ,t.ds
                    ,t.force_close
                   ,if(t.money_type='SAR',1,t1.rate)    AS  exchange_rate
            from {dws}.{dws_sas_trd_settlement_trade_detail_di} t
            LEFT JOIN
            (-- 沙股交收日期有可能在交易后延迟不止15天,此处在15天基础上再多获取10天数据
                SELECT
                    trade_date
                    ,account_owner_id
                    ,trade_view_id      as sequence_no
                    ,substr(max(transact_time),1,19) as trade_time 
                FROM {dws}.{dws_sas_trd_client_success_entrust_di} 
                WHERE  ds >= date_sub('{last_15_trade_date}',10)
                AND ds<='{next_trade_date}'
                AND exchange_type='SA'
                AND status in (1,5)
                GROUP BY trade_date,account_owner_id,trade_view_id
            ) csd
            on t.trade_date=csd.trade_date and t.account_owner_id=csd.account_owner_id and t.sequence_no=csd.sequence_no
            left join temp_rate t1 on t.money_type = t1.origin_currency and t.trade_date=t1.balance_log_date     -- 沙股根据交易日查询汇率
            where t.trade_type=1 and t.ds >= '{last_15_trade_date}' and t.ds<='{next_trade_date}'
        """

        ### 3.交易摘要 [取数据中的营业日 == 结单日]
        summary_filter = f"""
            SELECT  1                               AS data_type
                   ,member_id
                   ,client_id
                   ,account_owner_id
                   ,balance_log_date
                   ,init_date
                   ,fund_account
                   ,sequence_no
                   ,stock_code
                   ,stock_name
                   ,stock_name_en
                   ,stock_type
                   ,stock_plate
                   ,money_type
                   ,exchange_type
                   ,entrust_bs
                   ,entrust_way
                   ,trade_exchange01                AS trade_exchange
                   ,quantity01                      AS quantity
                   ,price01                         AS price
                   ,balance
                   ,clear_balance                   AS settle_balance
                   ,clear_date                      AS settle_date
                   ,trade_date
                   ,trade_time
                   ,date_back                       AS settlement_date
                   ,date_back_fund                  AS money_settle_date
                   ,date_back_stk                   AS holding_settle_date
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
                   ,delivery_method
                   ,reference
                   ,items
                   ,transaction_type
                   ,exchange_rate
                   ,force_close
            FROM temp_trade_detail
            WHERE WHERE ds='{start_date}' and exchange_type in ('P','SA')
        """



        ### 4.交易(已结算) [取数据中的结算日 == 结单日对应交易日](当前缺少沙特交收记录表数据)
        settled_filter = f"""
            SELECT  2                                                                 AS data_type
                   ,member_id
                   ,client_id
                   ,account_owner_id
                   ,balance_log_date
                   ,init_date
                   ,fund_account
                   ,sequence_no
                   ,stock_code
                   ,stock_name
                   ,stock_name_en
                   ,stock_type
                   ,stock_plate
                   ,money_type
                   ,exchange_type
                   ,entrust_bs
                   ,entrust_way
                   ,trade_exchange02                                                  AS trade_exchange
                   ,quantity02                                                        AS quantity
                   ,price02                                                           AS price
                   ,balance
                   ,clear_balance                                                     AS settle_balance
                   ,clear_date                                                        AS settle_date
                   ,trade_date
                   ,trade_time
                   ,date_back                                                         AS settlement_date
                   ,date_back_fund                                                    AS money_settle_date
                   ,date_back_stk                                                     AS holding_settle_date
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
                   ,delivery_method
                   ,concat_ws('',replace(balance_log_date,'-',''),'-',lpad(sequence_no,8,0),'-','000') AS reference
                   ,items
                   ,transaction_type
                   ,exchange_rate
                   ,force_close
            FROM temp_trade_detail
            WHERE (exchange_type = 'P' and (date_back_fund ='{us_settle_date}' or date_back_stk = '{us_settle_date}')  )
            UNION ALL
            SELECT  2                                                                 AS data_type
                   ,member_id
                   ,client_id
                   ,account_owner_id
                   ,balance_log_date
                   ,balance_log_date                                                  AS init_date
                   ,fund_account
                   ,sequence_no
                   ,stock_code
                   ,stock_name
                   ,stock_name_en
                   ,stock_type
                   ,stock_plate
                   ,money_type
                   ,exchange_type
                   ,entrust_bs
                   ,null                                                              AS entrust_way
                   ,'Tadawul'                                                         AS trade_exchange
                   ,sum(settle_quantity)                                              AS quantity
                   ,round(nvl(SUM(settle_amount)/SUM(settle_quantity),0),4)           AS price              -- 交收均价
                   ,sum(amount)                                                       AS balance            -- 成交金额
                   ,sum(settle_net_amount)                                            AS settle_balance     -- 交收金额(含费用)
                   ,null                                                              AS settle_date
                   ,trade_date
                   ,max(trade_time)                                                   AS trade_time
                   ,settlement_date
                   ,NULL                                                              AS money_settle_date
                   ,NULL                                                              AS holding_settle_date
                   ,sum(fare0)                                                        AS fare0
                   ,sum(fare1)                                                        AS fare1
                   ,sum(fare2)                                                        AS fare2
                   ,sum(fare3)                                                        AS fare3
                   ,sum(fare4)                                                        AS fare4
                   ,sum(fare5)                                                        AS fare5
                   ,sum(fare6)                                                        AS fare6
                   ,sum(fare7)                                                        AS fare7
                   ,sum(fare8)                                                        AS fare8
                   ,sum(fare9)                                                        AS fare9
                   ,sum(farex)                                                        AS farex
                   ,sum(farey)                                                        AS farey
                   ,''                                                                AS delivery_method
                   ,concat_ws('',replace(balance_log_date,'-',''),'-',lpad(sequence_no,8,0),'-','000') AS reference
                   ,''                                                                AS items
                   ,''                                                                AS transaction_type
                   ,max(exchange_rate)                                                AS exchange_rate
                   ,max(force_close)                                                  AS force_close
            FROM
            (
                select
                    member_id
                    ,client_id
                    ,account_owner_id
                    ,balance_log_date
                    ,fund_account
                    ,sequence_no
                    ,stock_code
                    ,stock_name
                    ,stock_name_en
                    ,stock_type
                    ,stock_plate
                    ,money_type
                    ,exchange_type
                    ,entrust_bs
                    ,bss_success_id
                    ,current_settle_quantity    as settle_quantity  -- 交收数量
                    ,current_settle_amount     as settle_amount    -- 交收金额(不含费用)
                    ,amount
                    ,current_settle_net_amount as settle_net_amount  -- 交收金额(含费用)
                    ,trade_date
                    ,trade_time
                    ,settlement_date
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
                    ,exchange_rate
                    ,force_close
                from temp_trade_settle
                WHERE settlement_date=balance_log_date   -- 数据中的结算日期等于营业日期
                and settlement_status in (1,6)       -- 1-成功交收&6-部分交收
                and exchange_type='SA'
            ) t
            where settlement_date = '{start_date}'    -- 由于交收表非沙特交易日也能拿到历史数据，不能与sa_settle_date比较取数
            group by member_id,client_id,account_owner_id,balance_log_date,fund_account,sequence_no,stock_code,stock_name,stock_name_en,stock_type,stock_plate,money_type,exchange_type,entrust_bs,trade_date,settlement_date
        """

        ### 5.交易(待结算) [取数据中的交易日 <= 结单日对应的交易日 且 数据中的结算日大于结单日对应的交易日]
        settlement_filter = f"""
            SELECT  3                                                                 AS data_type
                   ,member_id
                   ,client_id
                   ,account_owner_id
                   ,balance_log_date
                   ,init_date
                   ,fund_account
                   ,sequence_no
                   ,stock_code
                   ,stock_name
                   ,stock_name_en
                   ,stock_type
                   ,stock_plate
                   ,money_type
                   ,exchange_type
                   ,entrust_bs
                   ,entrust_way
                   ,trade_exchange02                                                  AS trade_exchange
                   ,quantity02                                                        AS quantity
                   ,price02                                                           AS price
                   ,balance
                   ,clear_balance                                                     AS settle_balance
                   ,clear_date                                                        AS settle_date
                   ,trade_date
                   ,trade_time
                   ,date_back                                                         AS settlement_date
                   ,date_back_fund                                                    AS money_settle_date
                   ,date_back_stk                                                     AS holding_settle_date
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
                   ,delivery_method
                   ,concat_ws('',replace(balance_log_date,'-',''),'-',lpad(sequence_no,8,0),'-','000') AS reference
                   ,items
                   ,transaction_type
                   ,exchange_rate
                   ,force_close
            FROM temp_trade_detail
            WHERE  exchange_type = 'P' and trade_date<= '{us_trade_date}'  
            and (date_back_fund > '{latest_us_settle_date}' or date_back_stk > '{latest_us_settle_date}')
            UNION ALL
            SELECT  3                                                                 AS data_type
                   ,member_id
                   ,client_id
                   ,account_owner_id
                   ,balance_log_date
                   ,balance_log_date                                                  AS init_date
                   ,fund_account
                   ,sequence_no
                   ,stock_code
                   ,stock_name
                   ,stock_name_en
                   ,stock_type
                   ,stock_plate
                   ,money_type
                   ,exchange_type
                   ,entrust_bs
                   ,null                                                              AS entrust_way
                   ,'Tadawul'                                                         AS trade_exchange
                   ,sum(settle_quantity)                                              AS quantity
                   ,round(nvl(SUM(settle_amount)/SUM(settle_quantity),0),4)           AS price              -- 待交收均价
                   ,sum(amount)                                                       AS balance
                   ,sum(net_amount)                                                   AS settle_balance
                   ,null                                                              AS settle_date
                   ,trade_date
                   ,max(trade_time)                                                   AS trade_time
                   ,intent_settlement_date                                            AS settlement_date
                   ,NULL                                                              AS money_settle_date
                   ,NULL                                                              AS holding_settle_date
                   ,sum(fare0)                                                        AS fare0
                   ,sum(fare1)                                                        AS fare1
                   ,sum(fare2)                                                        AS fare2
                   ,sum(fare3)                                                        AS fare3
                   ,sum(fare4)                                                        AS fare4
                   ,sum(fare5)                                                        AS fare5
                   ,sum(fare6)                                                        AS fare6
                   ,sum(fare7)                                                        AS fare7
                   ,sum(fare8)                                                        AS fare8
                   ,sum(fare9)                                                        AS fare9
                   ,sum(farex)                                                        AS farex
                   ,sum(farey)                                                        AS farey
                   ,''                                                                AS delivery_method
                   ,concat_ws('',replace(balance_log_date,'-',''),'-',lpad(sequence_no,8,0),'-','000') AS reference
                   ,'' as items
                   ,'' as transaction_type
                   ,MAX(exchange_rate)                                                AS exchange_rate
                   ,MAX(force_close)                                                  AS force_close
            FROM
            (
                   select
                       member_id
                       ,client_id
                       ,account_owner_id
                       ,balance_log_date
                       ,fund_account
                       ,sequence_no
                       ,bss_success_id
                       ,stock_code
                       ,stock_name
                       ,stock_name_en
                       ,stock_type
                       ,stock_plate
                       ,money_type
                       ,exchange_type
                       ,entrust_bs
                       ,quantity-party_settle_quantity as settle_quantity  -- 待交收数量
                       ,amount-settle_amount           as settle_amount    -- 待交收金额(不含费用)
                       ,amount  -- 成交金额
                       ,net_amount-settle_net_amount   as net_amount       -- 待交收金额(含费用)
                       ,trade_date
                       ,trade_time
                       ,intent_settlement_date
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
                       ,exchange_rate
                       ,force_close
                   from temp_trade_settle
                   WHERE ds='{latest_sa_trade_date}'
                   and exchange_type='SA'
                   and settlement_status = 6       -- 6-部分交收(获取状态6中的未交收数据)
                   and trade_date<= '{latest_sa_trade_date}'
                   union all
                   select
                       member_id
                       ,client_id
                       ,account_owner_id
                       ,balance_log_date
                       ,fund_account
                       ,sequence_no
                       ,bss_success_id
                       ,stock_code
                       ,stock_name
                       ,stock_name_en
                       ,stock_type
                       ,stock_plate
                       ,money_type
                       ,exchange_type
                       ,entrust_bs
                       ,quantity as settle_quantity     -- 待交收数量
                       ,amount   as settle_amount       -- 待交收金额(不含费用)
                       ,amount                          -- 成交金额
                       ,net_amount                      -- 待交收金额(含费用)
                       ,trade_date
                       ,trade_time
                       ,intent_settlement_date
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
                       ,exchange_rate
                       ,force_close
                   from temp_trade_settle
                   WHERE exchange_type='SA'
                   and
                   (
                        (ds='{latest_sa_trade_date}' and settlement_status in (2,4))
                    or
                        (ds='{next_trade_date}' and settlement_status=2 and get_json_object(features,"$.rectifyOrigId") is not null )    -- 下一个交易日成交纠正新单数据获取
                   )
                   and trade_date<= '{latest_sa_trade_date}'

            ) t
            /* table t要做合单逻辑,2、4和6的未交收部分不能在group前拆分*/
            group by member_id,client_id,account_owner_id,balance_log_date,fund_account,sequence_no,stock_code,stock_name,stock_name_en,stock_type,stock_plate,money_type,exchange_type,entrust_bs,trade_date,intent_settlement_date
        """

        # OWS基金数据
        fund_trade_data= f'''
        SELECT
            t.data_type
           ,t2.member_id
           ,t2.client_id
           ,t2.account_owner_id
           ,t.balance_log_date
           ,t.init_date
           ,t1.base_money_account_id              as fund_account
           ,t.sequence_no
           ,t.stock_code
           ,t.stock_name
           ,t.stock_name_en
           ,t.stock_type
           ,t.stock_plate
           ,t.money_type
           ,t.exchange_type
           ,t.entrust_bs
           ,t.entrust_way
           ,t.trade_exchange
           ,case when t.data_type=1 and t.entrust_bs=1 and t.trade_date<>t.settlement_date then null  
                else t.quantity                     end as quantity
           ,case when t.data_type=1 and t.trade_date<>t.settlement_date then null  else t.price end as price
           ,t.balance
           ,case when t.data_type=1 and t.entrust_bs=2 and t.trade_date<>t.settlement_date then null
                 when t.purchase_redeem_way=1 and t.entrust_bs=2 and t.trade_date<>t.settlement_date then null
                 else t.settle_balance              end as settle_balance
           ,t.settle_date
           ,t.trade_date
           ,t.trade_time
           ,t.settlement_date
           ,t.money_settle_date
           ,t.holding_settle_date
           ,case 
                when t.purchase_redeem_way=1 and t.entrust_bs=2 and t.trade_date<>t.settlement_date then null
                else (t.fare0+t.fare2) end as fare0
           ,t.fare1
           ,case 
                when t.purchase_redeem_way=1 and t.entrust_bs=2 and t.trade_date<>t.settlement_date then null
                else t.fare2           end  as fare2
           ,t.fare3
           ,t.fare4
           ,t.fare5
           ,t.fare6
           ,t.fare7
           ,t.fare8
           ,t.fare9
           ,t.farex
           ,t.fare10
           ,t.delivery_method
           ,t.reference
           ,t.items
           ,t.transaction_type
           ,temp_rate.rate                          as exchange_rate
           ,t.funds_account
           ,t.account_number                        as hs_no
           ,0                                       AS force_close
        FROM 
        (
            SELECT  order_type                      AS data_type
                   ,'{start_date}'                  AS balance_log_date
                   ,'{start_date}'                  AS init_date
                   ,funds_account
                   ,'-'                             as sequence_no
                   ,item_code                       as stock_code
                   ,item_chinese                    as stock_name
                   ,item_english                    as stock_name_en
                   ,item_type                       as stock_type
                   ,null                            as stock_plate
                   ,ccy                             as money_type
                   ,'P'                             as exchange_type
                   ,buy_sell                        as entrust_bs
                   ,null                            as entrust_way
                   ,exchange                        as trade_exchange   -- 默认OTC
                   ,units                           as quantity
                   ,price                           as price
                   ,trade_amount                    as balance
                   ,total_amount                    as settle_balance
                   ,settlement_date                 as settle_date      -- 清算日期
                   ,trade_date
                   ,coalesce(apply_date_time,trade_date) AS trade_time
                   ,settlement_date                 as settlement_date  -- 结算日期
                   ,settlement_date                 as money_settle_date
                   ,settlement_date                 as holding_settle_date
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
                   ,0                               as farex
                   ,fare10
                   ,'SAFEKEEPING'                   as delivery_method
                   ,reference
                   ,''                              as items
                   ,'AGENCY'                        as transaction_type
                   ,purchase_redeem_way
                   ,account_number
                   ,ds
            FROM {dwd}.{dwd_sas_trd_statement_trade_info_di}
            where ((ds='{start_date}' and order_type in (1,2)) or (ds='{latest_fund_trade_date}' and order_type=3))
            and date_type=1 -- 结单类型[1:日,2:季]
            and status=1
        ) t 
        left join
        (
            SELECT
                distinct account_number
                ,funds_account
                ,base_money_account_id
            FROM {dwd}.{dwd_sas_trd_statement_base_info_di}
            where ds='{start_date}'
            and date_type=1 -- 结单类型[1:日,2:季]
            and status=1
        ) t1
        on t.account_number=t1.account_number and t.funds_account=t1.funds_account
        left join
        (
            select
                hs_no
                ,max(member_id) as member_id
                ,substr(max(bss_id),2) as client_id
                ,max(bss_id)    as account_owner_id
            from {dws}.{dws_sas_pty_user_info_df}
            group by hs_no
        ) t2
        on t.account_number=t2.hs_no
        left join temp_rate on t.ds=temp_rate.balance_log_date and t.money_type=temp_rate.origin_currency
        '''
        ### 6.插入主表
        sql_do_insert=f"""
            INSERT OVERWRITE TABLE {ads}.{target_table}
            SELECT t.member_id
                   ,t.fund_account
                   ,'{start_date}'        AS statement_date
                   ,'{start_date}'        AS init_date
                   ,t.client_id
                   ,t.account_owner_id
                   ,'{statement_type}'      AS statement_type
                   ,t.data_type
                   ,t.sequence_no
                   ,t.stock_code
                   ,t.stock_name
                   ,t.stock_name_en
                   ,t.stock_type
                   ,t.stock_plate
                   ,t.money_type
                   ,t.exchange_type
                   ,t.entrust_bs
                   ,t.entrust_way
                   ,t.trade_exchange
                   ,t.quantity
                   ,t.price
                   ,t.balance
                   ,t.settle_balance
                   ,t.exchange_rate*t.settle_balance AS sar_balance
                   ,t.settle_date
                   ,t.trade_date
                   ,t.settlement_date
                   ,t.money_settle_date
                   ,t.holding_settle_date
                   ,t.fare0
                   ,t.fare1
                   ,t.fare2
                   ,t.fare3
                   ,t.fare4
                   ,t.fare5
                   ,t.fare6
                   ,t.fare7
                   ,t.fare8
                   ,t.fare9
                   ,t.farex
                   ,t.farey                             AS fare10   
                   ,t.delivery_method
                   ,t.reference
                   ,t.items
                   ,t.transaction_type
                   ,t.exchange_rate
                   ,'system'                            AS created_by
                   ,'system'                            AS updated_by
                   ,current_timestamp()                 AS created_time
                   ,current_timestamp()                 AS updated_time
                   ,null                                AS funds_account
                   ,1                                   as item_type
                   ,t1.hs_no                            as hs_no
                   ,t.trade_time
                   ,t.force_close
                   ,'{start_date}'
            FROM temp_insert t
            left join
            (
                select
                    bss_id  as account_owner_id
                    ,max(hs_no) as hs_no
                from {dws}.{dws_sas_pty_user_info_df}
                group by bss_id
            ) t1 on t.account_owner_id=t1.account_owner_id
            UNION ALL 
            SELECT t.member_id
                   ,t.fund_account
                   ,'{start_date}'        AS statement_date
                   ,'{start_date}'        AS init_date
                   ,t.client_id
                   ,t.account_owner_id
                   ,'{statement_type}'      AS statement_type
                   ,t.data_type
                   ,t.sequence_no
                   ,t.stock_code
                   ,t.stock_name
                   ,t.stock_name_en
                   ,t.stock_type
                   ,t.stock_plate
                   ,t.money_type
                   ,t.exchange_type
                   ,t.entrust_bs
                   ,t.entrust_way
                   ,t.trade_exchange
                   ,t.quantity
                   ,t.price
                   ,t.balance
                   ,t.settle_balance
                   ,t.exchange_rate*t.settle_balance AS sar_balance
                   ,t.settle_date
                   ,t.trade_date
                   ,t.settlement_date
                   ,t.money_settle_date
                   ,t.holding_settle_date
                   ,t.fare0
                   ,t.fare1
                   ,t.fare2
                   ,t.fare3
                   ,t.fare4
                   ,t.fare5
                   ,t.fare6
                   ,t.fare7
                   ,t.fare8
                   ,t.fare9
                   ,t.farex
                   ,t.fare10   
                   ,t.delivery_method
                   ,t.reference
                   ,t.items
                   ,t.transaction_type
                   ,t.exchange_rate
                   ,'system'                            AS created_by
                   ,'system'                            AS updated_by
                   ,current_timestamp()                 AS created_time
                   ,current_timestamp()                 AS updated_time
                   ,t.funds_account
                   ,3                                   as item_type
                   ,t.hs_no                               as hs_no
                   ,t.trade_time
                   ,t.force_close
                   ,'{start_date}'
            FROM fund_trade_data t
        """
####=========================================================================Code======================================================================================================####

        spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
        spark.sql("set hive.exec.dynamic.partition = true")
        spark.sql("set spark.sql.hive.caseSensitiveInferenceMode = NEVER_INFER")
        spark.sql("set spark.sql.parser.quotedRegexColumnNames = true")

        #Create temporary view
        spark.sql(exchange_rate_sql).createOrReplaceTempView("temp_rate")
        spark.sql(filter_sql).createOrReplaceTempView("temp_trade_detail")
        spark.sql(settle_sql).createOrReplaceTempView("temp_trade_settle")
        df = spark.sql(summary_filter).union(spark.sql(settled_filter)).union(spark.sql(settlement_filter))
        df.createOrReplaceTempView("temp_insert")
        spark.sql(fund_trade_data).createOrReplaceTempView("fund_trade_data")
        spark.sql(sql_do_insert)
    print("沙股成交矫正跑数日期为："+str(date_list))
    print(f"跑数日期相关交易日&交收日日期:{trade_map}")

if __name__ == '__main__':
    main()
