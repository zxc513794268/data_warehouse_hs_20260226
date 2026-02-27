#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# *************************************************************************************************
# Program Name          : dws_sas_trd_client_asset_jour_inf_di.py
# Program Version       : V1.00
# Function Description  : dws层开发脚本
# Business Description  : 用户出入金记录表
# Parameter Description :
# Execution Frequency   ： DAY
# Author                : Byron.wu
# Create Date           : 2023-02-10
# Data Source           : dwd_sas_pty_member_df,dim_sa_pub_trade_date_df,dwd_sas_acc_customer_fund_account_df,dwd_sas_agt_member_money_deposit_df
#                         ,dwd_sas_agt_member_money_withdraw_df
# Log                   :
#**************************************************************************************************
from pyspark.sql import SparkSession
from pyspark import StorageLevel
from pyspark.sql.functions import *
import sys
import datetime


def main():

####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("dws_sas_trd_client_asset_jour_inf_di").enableHiveSupport().getOrCreate()
####===================================================================Parameter=========================================================================================####
    start_date = sys.argv[1]
    #start_date = '2022-04-08'
    #数据库
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    dim = 'sahm_dim'
    #start_date = '2022-04-08'
    t_target = 'dws_sas_trd_client_asset_jour_inf_di' #日增全量出入金数据表
    #华盛号获取
    t_hsNo = 'dwd_sas_pty_member_df'
    #日历表
    t_date = 'dim_sa_pub_trade_date_df'
    #恒生号获取
    dwd_sas_acc_customer_fund_account_df ='dwd_sas_acc_customer_fund_account_df'

    #入金
    t_money_deposit = 'dwd_sas_agt_member_money_deposit_df'
    #出金
    t_money_withdraw = 'dwd_sas_agt_member_money_withdraw_df'
    #入股--CRM数据
    t_stock_deposit = 'dwd_sas_agt_member_stock_deposit_df'
    t_stock_deposit_item = 'dwd_sas_agt_member_stock_deposit_item_df'
    #入股--柜台手动操作数据
    dwd_sas_ast_stock_holding_log_di = 'dwd_sas_ast_stock_holding_log_di'

    #出股
    t_stock_withdraw = 'dwd_sas_agt_member_stock_withdraw_df'
    t_stock_withdraw_item = 'dwd_sas_agt_member_stock_withdraw_item_df'
    #出入金方式：
    bs_type={0:'无业务逻辑',1:'入金',2:'出金',3:'入股',4:'出股',5:'兑入',6:'兑出',7:'基金转证券',8:'证券转基金',9:'期货转证券',10:'证券转期货',11:'资金划转转入',12:'资金划转转出'}
    manual_type='手动'

    left_brace = '{'
    right_brace = '}'


    #last_date = spark.read.table(f'{dim}.{t_date}').filter(f"trade_date < '{start_date}' AND us_trade_status <> 0").select("trade_date").rdd.max()[0]
####====================================================================SQL================================================================================================####
    tbl_sql_01 = f"""
              SELECT  member_id
                     ,null                                        AS account_owner_id
                     ,fund_account
                     ,to_date(end_date) trade_date
                     ,currency                                    AS money_type
                     ,null                                        AS target_money_type  -- 目标币种
                     ,{list(bs_type.keys())[1]}                   AS business_type  -- 业务类型
                     ,'{bs_type.get(1)}'                          AS business_remark  -- 业务描述
                     ,date_format(end_date,'yyyy-MM-dd HH:mm:ss') AS occur_time     -- 发生时间
                     ,amount                                      AS balance        -- 金额
                     ,actual_amount                               AS actual_balance -- 实际发生金额
                     ,null                                        AS other_fee      -- 手续费用
                     ,null                                        AS quantity       -- 转股数量
                     ,null                                        AS stock_code
                     ,null                                        AS stock_name
                     ,null                                        AS trade_price    -- 转股成本价格
                     ,null                                        AS last_price     -- 收盘价
                     ,concat('{left_brace}','"source_id":',id,',','"source_table":"','{t_money_deposit}','",','"business_date":"',nvl(business_date,''),'",',case when charge_type = 3 then '"charge_type":"ApplePay"' else '"charge_type":"other"' end,'{right_brace}') AS feature
              FROM {dwd}.{t_money_deposit}
              WHERE ((status = '2'  -- 入金状态[0:待处理;1:处理中;2:已到账;3:已退款;]
              and charge_type != 3)
              or (charge_type = 3 and status in ('2','5')) --charge_type=3表示apple pay入金,status=5 表示已虚增未到账
              )
              AND to_date(end_date) <= '{start_date}'
              UNION ALL
              SELECT  member_id
                     ,null                                        AS account_owner_id
                     ,fund_account
                     ,to_date(end_date)                           AS trade_date
                     ,currency                                    AS money_type
                     ,null                                        AS target_money_type  -- 目标币种
                     ,{list(bs_type.keys())[2]}                   AS business_type  -- 业务类型
                     ,'{bs_type.get(2)}'                          AS business_remark  -- 业务描述
                     ,date_format(end_date,'yyyy-MM-dd HH:mm:ss') AS occur_time     -- 发生时间
                     ,amount                                      AS balance        -- 金额
                     ,amount                                      AS actual_balance -- 实际发生金额
                     ,included_fee                                AS other_fee      -- 手续费用
                     ,null                                        AS quantity       -- 转股数量
                     ,null                                        AS stock_code
                     ,null                                        AS stock_name
                     ,null                                        AS trade_price    -- 转股成本价格
                     ,null                                        AS last_price     -- 收盘价
                     ,concat('{left_brace}','"source_id":',id,',','"source_table":"','{t_money_withdraw}','"','{right_brace}') AS feature
              FROM {dwd}.{t_money_withdraw}
              WHERE status = '2' -- 状态:[0:待处理;1:处理中;2:出金成功;3:已撤销;4:已驳回]
              AND to_date(end_date) <= '{start_date}'
              UNION ALL
              SELECT
                   b.member_id
                   ,a.account_owner_id
                   ,a.fund_account
                   ,to_date(a.occur_time)                                                                   AS trade_date
                   ,a.currency                                                                              AS money_type
                   ,null                                                                                    AS target_money_type  -- 目标币种
                   ,{list(bs_type.keys())[3]}                                                               AS business_type
                   ,'{manual_type}{bs_type.get(3)}'                                                                         AS business_remark  -- 业务描述
                   ,a.occur_time     -- 发生时间
                   ,cast(a.add_share * a.trade_price as decimal(32,9))                                      AS balance        -- 金额
                   ,cast(a.add_share * a.trade_price as decimal(32,9))                                      AS actual_balance -- 实际发生金额
                   ,0                                                                                       AS other_fee      -- 手续费
                   ,a.add_share as quantity
                   ,a.stock_code
                   ,a.stock_name
                   ,a.trade_price    -- 转股成本价
                   ,a.trade_price                                                                           AS last_price
                   ,concat('{left_brace}','"source_id":',a.id,',','"source_table":"','{dwd_sas_ast_stock_holding_log_di}','"','{right_brace}') AS feature
              from {dwd}.{dwd_sas_ast_stock_holding_log_di} a
              left join (select member_id,max(bss_account) as account_owner_id from {dwd}.{dwd_sas_acc_customer_fund_account_df} group by member_id) b
              on a.account_owner_id=b.account_owner_id
              where a.ds<='{start_date}'
              and a.transfer_biz_type=56
              and a.other_biz_code = 'SI'
              and a.status<>-99
              UNION ALL
              SELECT  distinct
                     a.member_id
                     ,null                                                                                     AS account_owner_id
                     ,a.fund_account
                     ,to_date(a.end_time) trade_date
                     ,CASE WHEN a.market = 1 THEN 'SAR'
                           WHEN a.market = 2 THEN 'USD' ELSE a.market END                                      AS money_type
                     ,null                                                                                     AS target_money_type  -- 目标币种
                     ,{list(bs_type.keys())[3]}                                                                AS business_type
                     ,'{bs_type.get(3)}'                                                                       AS business_remark  -- 业务描述
                     ,a.end_time                                                                               AS occur_time     -- 发生时间
                     ,cast(b.quantity * nvl(b.close_price,0) as decimal(32,9))                                 AS balance        -- 金额
                     ,cast(b.quantity * nvl(b.close_price, b.cost_price) as decimal(32,9))                     AS actual_balance -- 实际发生金额(优先使用昨收价)
                     ,b.commission                                                                             AS other_fee      -- 手续费
                     ,b.quantity
                     ,CASE WHEN a.market = '1' THEN substring_index(b.stock_code,'.',1)  ELSE b.stock_code END AS stock_code
                     ,b.stock_name
                     ,b.cost_price                                                                             AS trade_price    -- 转股成本价格
                     ,b.close_price                                                                            AS last_price     -- 收盘价
                     ,concat('{left_brace}','"source_id":',a.id,',','"source_table":"','{t_stock_deposit}','"','{right_brace}') AS feature
              FROM
              (
              	SELECT  id
              	       ,member_id
              	       ,fund_account
              	       ,market
              	       ,end_time
              	FROM {dwd}.{t_stock_deposit}
              	WHERE status = '2'  -- 状态[0待处理,1处理中,2已处理,3已撤回,4已驳回]
              	AND to_date(end_time) <= '{start_date}'
              )a
              INNER JOIN
              (
              	SELECT  stock_deposit_id
              	       ,member_id
              	       ,stock_code
                       ,stock_name
              	       ,quantity
              	       ,status
              	       ,close_price
              	       ,cost_price
              	       ,commission
              	FROM {dwd}.{t_stock_deposit_item}
              	where status = '1' -- 状态[0已删除, 1正常]
              	and transfer_status=2   -- 转股处理状态 0 待处理 1 处理中 2 成功 3 失败
              ) b
              ON cast(a.id AS string) = cast(b.stock_deposit_id AS string)
              and a.member_id=b.member_id
              UNION ALL
              SELECT  a.member_id
                      ,null                                                                                      AS account_owner_id
                      ,a.fund_account
                      ,to_date(end_time)                                                                         AS trade_date
                      ,CASE WHEN a.market = 1 THEN 'SAR'
                            WHEN a.market = 2 THEN 'USD'   ELSE a.market END                                     AS money_type
                     ,null                                                                                       AS target_money_type  -- 目标币种
                      ,{list(bs_type.keys())[4]}                                                                 AS business_type
                     ,'{bs_type.get(4)}'                                                                         AS business_remark  -- 业务描述
                      ,a.end_time                                                                                AS occur_time
                      ,cast(b.quantity * nvl(b.close_price,0) as decimal(32,9))                                  AS balance        -- 金额
                      ,cast(b.quantity * nvl(b.close_price, b.cost_price) as decimal(32,9))                      AS actual_balance -- 实际发生金额(优先使用昨收价)
                      ,b.commission                                                                              AS other_fee      -- 手续费
                      ,b.quantity
                      ,CASE WHEN a.market = 1 THEN substring_index(b.stock_code,'.',1)  ELSE b.stock_code END    AS stock_code     -- 股票代码
                      ,b.stock_name                                                                                                -- 股票名称
                      ,b.cost_price                                                                              AS trade_price    -- 转股成本价格
                      ,b.close_price                                                                             AS last_price     -- 收盘价
                      ,concat('{left_brace}','"source_id":',a.id,',','"source_table":"','{t_stock_withdraw}','"','{right_brace}') AS feature
              FROM
              (
              	SELECT  id
              	       ,member_id
              	       ,fund_account
              	       ,market
              	       ,end_time     -- 结束时间
              	FROM {dwd}.{t_stock_withdraw}
              	WHERE status in (2,5) -- 状态[0待处理，1处理中，2已处理，3已撤回，4已驳回，5 部分完成]
              	AND to_date(end_time) <= '{start_date}'
              )a
              INNER JOIN
              (
              	SELECT  stock_withdraw_id
              	       ,member_id
              	       ,stock_code
                       ,stock_name
              	       ,quantity
              	       ,cost_price
              	       ,close_price
              	       ,commission
              	FROM {dwd}.{t_stock_withdraw_item}
              	WHERE status = 1    -- 状态状态[0已删除，1正常]
              	and transfer_status=2 -- -- 转股处理状态 0 待处理 1 处理中 2 成功 3 失败
              ) b
              ON cast(a.id AS string) = cast(b.stock_withdraw_id AS string)
    """
    #日全量分区表数据插入
    insert_sql = f"""
              insert overwrite table {dws}.{t_target} partition(ds)
              select
                      t1.member_id
                      ,t3.hs_no
                      ,NVL(substr(t1.account_owner_id,2),substr(t2.account_owner_id,2)) as client_id
                      ,nvl(t1.account_owner_id,t2.account_owner_id)                     as account_owner_id
                      ,t1.fund_account
                      ,t1.trade_date
                      ,t1.money_type
                      ,t1.target_money_type
                      ,t1.business_type
                      ,t1.business_remark
                      ,cast(t1.occur_time as timestamp) as occur_time
                      ,t1.balance
                      ,nvl(t1.actual_balance,0)
                      ,nvl(t1.other_fee,0)
                      ,nvl(t1.quantity,0)
                      ,t1.stock_code
                      ,t1.stock_name
                      ,coalesce(t1.trade_price ,t1.last_price) as trade_price
                      ,t1.last_price
                      ,"{bs_type}" as remark
                      ,now() as created_time
                      ,now() as updated_time
                      ,feature
                      ,'{start_date}' as ds
              from temp_01 t1
              left join
              (
               select
                      member_id
                      ,max(bss_account) as account_owner_id
               from {dwd}.{dwd_sas_acc_customer_fund_account_df}
               group by  member_id
              ) t2 on t1.member_id = t2.member_id
              left join {dwd}.{t_hsNo} t3 on t1.member_id=t3.id
    """
####==========================================================================Code======================================================================================================####
    # TODO: insert
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql(tbl_sql_01).createOrReplaceTempView("temp_01")
    spark.sql(insert_sql)


if __name__ == '__main__':
        main()