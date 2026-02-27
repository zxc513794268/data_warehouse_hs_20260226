#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称 : dwd_sas_agt_equity_action_plan_di.py
# 程序版本 : V1.00
# Date    : 2025-10-24 04:49:10.124251
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_settle_equity_action_plan_di
# 变更日志 :
# **************************************************************************************************
import datetime
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    pre_execution_date_dt = datetime.datetime.strptime(execution_date, '%Y-%m-%d') - datetime.timedelta(days=1)
    pre_execution_date = pre_execution_date_dt.strftime('%Y-%m-%d')
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sas_agt_equity_action_plan_di"
    source_table = "sahm_ods.ods_ksa_settle_equity_action_plan_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    # 分区表初始化时，删除所有分区,spark SQL 只能一个一个分区删除
    if sync_type == 'init' and target_table.endswith('_di'):
        tb_partitions = spark.sql(f'show partitions {target_table}').collect()
        for tb_partition in tb_partitions:
            print(f'删除分区：{tb_partition.partition}')
            pt_date = tb_partition.partition.replace('ds=', '')
            spark.sql(f"alter table {target_table} drop if exists partition(ds='{pt_date}')")

    # --  每天增量数据
    inc_sql = f"""
        SELECT
            ID,
            COALESCE(fee_type_dict.currency, t1.fee_type) as fee_currency,
            case when market_type='1' then 'K' when market_type='2' then 'P' when market_type='4' then 'TV' when market_type='8' then 'SA' else market_type end as exchange_type,
            COALESCE(dividend_money_type_dict.currency, t1.dividend_money_type) as dividend_currency,
            CORP_ID,
            EQUITY_TYPE,
            TRANSFER_FEE_SWITCH,
            US_FEE_SWITCH,
            CORP_ACTION_FEE_SWITCH,
            HANDLING_FEE_SWITCH,
            FEE_TYPE,
            EQUITY_SHARE,
            NEW_EQUITY_SHARE,
            BONUS_POSITION,
            DIVIDEND_MONEY,
            DIVIDEND_MONEY_TYPE,
            NEW_EQUITY_SHARE_MARKET,
            WARRANT_POSITION,
            EXECUTIVE_PRICE,
            PRESENT_PRICE,
            PICK_POSITION,
            PICK_PRICE,
            EXCHANGE_PICK_PRICE,
            EXCHANGE_DIVIDEND_MONEY,
            EXCHANGE_MONEY_TYPE,
            PAY_ZERO_DIVIDEND,
            NEW_EQUITY_SHARE_CODE,
            NEW_EQUITY_SHARE_ID,
            SETTLE_DATE,
            PAYMENT_DATE,
            SETTLEMENT_APPLY_END_DATE,
            APPLY_END_DATE,
            TRADE_START_DATE,
            TRADE_END_DATE,
            FLAG_BIT,
            FEATURES,
            CREATE_TIME_UTC,
            UPDATE_TIME_UTC,
            STATUS,
            MARKET_TYPE,
            US_FEE_RATE,
            SECURITY_CODE as STOCK_CODE,
            SELL_PRICE,
            REG_QTY,
            TOTAL_AMOUNT,
            SECURITY_ID as STOCK_ID,
            US_FEE,
            OTHER_FEE,
            DIV_FEE,
            REG_DATE,
            LAST_BATCH,
            OPERATOR_ID,
            OPERATOR_NAME,
            LOGIN_ID,
            MODIFY_DATE,
            FEE_FLAG_BIT,
            ODD_LOT_NUM,
            ODD_LOT_BIT,
            SCHEME_FLAG_BIT,
            ACCEPT_SHARE,
            DEDUCT_DATE,
            CS_DEDUCT_DATE,
            ANNOUNCE_NUM,
            FARE1,
            FARE2,
            APPLY_END_TIME,
            APPLY_BEGIN_DATE
            ,CURRENT_TIMESTAMP as load_time
            ,'{db_var}' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'EQUITY_ACTION_PLAN' AS source_eng_tab_name
            ,'{execution_date}' as ds 
        FROM  sahm_ods.ods_ksa_settle_equity_action_plan_di  as t1
              left join (
                                select 
                                    entry_key as currency,
                                    entry_value as money_type_code
                                from sahm_dwd.dwd_sa_pub_sys_dict_entry_df 
                                where entry_catalog_code = 11002 and active = 1
                            ) dividend_money_type_dict 
                            on t1.dividend_money_type=dividend_money_type_dict.money_type_code 
                        left join (
                                select 
                                    entry_key as currency,
                                    entry_value as money_type_code
                                from sahm_dwd.dwd_sa_pub_sys_dict_entry_df 
                                where entry_catalog_code = 11002 and active = 1
                            ) fee_type_dict 
                            on t1.fee_type=fee_type_dict.money_type_code 
                        
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = f"""
    create table  tmp_sahm_dwd.dwd_sas_agt_equity_action_plan_di stored as parquet as 
    SELECT  IF(inc.ID IS NOT NULL, inc.ID, hst.ID)   AS id
            ,IF(inc.id IS NOT NULL, inc.fee_currency, hst.fee_currency )  AS fee_currency
            ,IF(inc.id IS NOT NULL, inc.EXCHANGE_TYPE, hst.EXCHANGE_TYPE )  AS EXCHANGE_TYPE
            ,IF(inc.id IS NOT NULL, inc.dividend_currency, hst.dividend_currency )  AS dividend_currency
            ,IF(inc.id IS NOT NULL, inc.CORP_ID, hst.CORP_ID )  AS CORP_ID
            ,IF(inc.id IS NOT NULL, inc.EQUITY_TYPE, hst.EQUITY_TYPE )  AS EQUITY_TYPE
            ,IF(inc.id IS NOT NULL, inc.TRANSFER_FEE_SWITCH, hst.TRANSFER_FEE_SWITCH )  AS TRANSFER_FEE_SWITCH
            ,IF(inc.id IS NOT NULL, inc.US_FEE_SWITCH, hst.US_FEE_SWITCH )  AS US_FEE_SWITCH
            ,IF(inc.id IS NOT NULL, inc.CORP_ACTION_FEE_SWITCH, hst.CORP_ACTION_FEE_SWITCH )  AS CORP_ACTION_FEE_SWITCH
            ,IF(inc.id IS NOT NULL, inc.HANDLING_FEE_SWITCH, hst.HANDLING_FEE_SWITCH )  AS HANDLING_FEE_SWITCH
            ,IF(inc.id IS NOT NULL, inc.FEE_TYPE, hst.FEE_TYPE )  AS FEE_TYPE
            ,IF(inc.id IS NOT NULL, inc.EQUITY_SHARE, hst.EQUITY_SHARE )  AS EQUITY_SHARE
            ,IF(inc.id IS NOT NULL, inc.NEW_EQUITY_SHARE, hst.NEW_EQUITY_SHARE )  AS NEW_EQUITY_SHARE
            ,IF(inc.id IS NOT NULL, inc.BONUS_POSITION, hst.BONUS_POSITION )  AS BONUS_POSITION
            ,IF(inc.id IS NOT NULL, inc.DIVIDEND_MONEY, hst.DIVIDEND_MONEY )  AS DIVIDEND_MONEY
            ,IF(inc.id IS NOT NULL, inc.DIVIDEND_MONEY_TYPE, hst.DIVIDEND_MONEY_TYPE )  AS DIVIDEND_MONEY_TYPE
            ,IF(inc.id IS NOT NULL, inc.NEW_EQUITY_SHARE_MARKET, hst.NEW_EQUITY_SHARE_MARKET )  AS NEW_EQUITY_SHARE_MARKET
            ,IF(inc.id IS NOT NULL, inc.WARRANT_POSITION, hst.WARRANT_POSITION )  AS WARRANT_POSITION
            ,IF(inc.id IS NOT NULL, inc.EXECUTIVE_PRICE, hst.EXECUTIVE_PRICE )  AS EXECUTIVE_PRICE
            ,IF(inc.id IS NOT NULL, inc.PRESENT_PRICE, hst.PRESENT_PRICE )  AS PRESENT_PRICE
            ,IF(inc.id IS NOT NULL, inc.PICK_POSITION, hst.PICK_POSITION )  AS PICK_POSITION
            ,IF(inc.id IS NOT NULL, inc.PICK_PRICE, hst.PICK_PRICE )  AS PICK_PRICE
            ,IF(inc.id IS NOT NULL, inc.EXCHANGE_PICK_PRICE, hst.EXCHANGE_PICK_PRICE )  AS EXCHANGE_PICK_PRICE
            ,IF(inc.id IS NOT NULL, inc.EXCHANGE_DIVIDEND_MONEY, hst.EXCHANGE_DIVIDEND_MONEY )  AS EXCHANGE_DIVIDEND_MONEY
            ,IF(inc.id IS NOT NULL, inc.EXCHANGE_MONEY_TYPE, hst.EXCHANGE_MONEY_TYPE )  AS EXCHANGE_MONEY_TYPE
            ,IF(inc.id IS NOT NULL, inc.PAY_ZERO_DIVIDEND, hst.PAY_ZERO_DIVIDEND )  AS PAY_ZERO_DIVIDEND
            ,IF(inc.id IS NOT NULL, inc.NEW_EQUITY_SHARE_CODE, hst.NEW_EQUITY_SHARE_CODE )  AS NEW_EQUITY_SHARE_CODE
            ,IF(inc.id IS NOT NULL, inc.NEW_EQUITY_SHARE_ID, hst.NEW_EQUITY_SHARE_ID )  AS NEW_EQUITY_SHARE_ID
            ,IF(inc.id IS NOT NULL, inc.SETTLE_DATE, hst.SETTLE_DATE )  AS SETTLE_DATE
            ,IF(inc.id IS NOT NULL, inc.PAYMENT_DATE, hst.PAYMENT_DATE )  AS PAYMENT_DATE
            ,IF(inc.id IS NOT NULL, inc.SETTLEMENT_APPLY_END_DATE, hst.SETTLEMENT_APPLY_END_DATE )  AS SETTLEMENT_APPLY_END_DATE
            ,IF(inc.id IS NOT NULL, inc.APPLY_END_DATE, hst.APPLY_END_DATE )  AS APPLY_END_DATE
            ,IF(inc.id IS NOT NULL, inc.TRADE_START_DATE, hst.TRADE_START_DATE )  AS TRADE_START_DATE
            ,IF(inc.id IS NOT NULL, inc.TRADE_END_DATE, hst.TRADE_END_DATE )  AS TRADE_END_DATE
            ,IF(inc.id IS NOT NULL, inc.FLAG_BIT, hst.FLAG_BIT )  AS FLAG_BIT
            ,IF(inc.id IS NOT NULL, inc.FEATURES, hst.FEATURES )  AS FEATURES
            ,IF(inc.id IS NOT NULL, inc.CREATE_TIME_UTC, hst.CREATE_TIME_UTC )  AS CREATE_TIME_UTC
            ,IF(inc.id IS NOT NULL, inc.UPDATE_TIME_UTC, hst.UPDATE_TIME_UTC )  AS UPDATE_TIME_UTC
            ,IF(inc.id IS NOT NULL, inc.STATUS, hst.STATUS )  AS STATUS
            ,IF(inc.id IS NOT NULL, inc.MARKET_TYPE, hst.MARKET_TYPE )  AS MARKET_TYPE
            ,IF(inc.id IS NOT NULL, inc.US_FEE_RATE, hst.US_FEE_RATE )  AS US_FEE_RATE
            ,IF(inc.id IS NOT NULL, inc.STOCK_CODE, hst.STOCK_CODE )  AS STOCK_CODE
            ,IF(inc.id IS NOT NULL, inc.SELL_PRICE, hst.SELL_PRICE )  AS SELL_PRICE
            ,IF(inc.id IS NOT NULL, inc.REG_QTY, hst.REG_QTY )  AS REG_QTY
            ,IF(inc.id IS NOT NULL, inc.TOTAL_AMOUNT, hst.TOTAL_AMOUNT )  AS TOTAL_AMOUNT
            ,IF(inc.id IS NOT NULL, inc.STOCK_ID, hst.STOCK_ID )  AS STOCK_ID
            ,IF(inc.id IS NOT NULL, inc.US_FEE, hst.US_FEE )  AS US_FEE
            ,IF(inc.id IS NOT NULL, inc.OTHER_FEE, hst.OTHER_FEE )  AS OTHER_FEE
            ,IF(inc.id IS NOT NULL, inc.DIV_FEE, hst.DIV_FEE )  AS DIV_FEE
            ,IF(inc.id IS NOT NULL, inc.REG_DATE, hst.REG_DATE )  AS REG_DATE
            ,IF(inc.id IS NOT NULL, inc.LAST_BATCH, hst.LAST_BATCH )  AS LAST_BATCH
            ,IF(inc.id IS NOT NULL, inc.OPERATOR_ID, hst.OPERATOR_ID )  AS OPERATOR_ID
            ,IF(inc.id IS NOT NULL, inc.OPERATOR_NAME, hst.OPERATOR_NAME )  AS OPERATOR_NAME
            ,IF(inc.id IS NOT NULL, inc.LOGIN_ID, hst.LOGIN_ID )  AS LOGIN_ID
            ,IF(inc.id IS NOT NULL, inc.MODIFY_DATE, hst.MODIFY_DATE )  AS MODIFY_DATE
            ,IF(inc.id IS NOT NULL, inc.FEE_FLAG_BIT, hst.FEE_FLAG_BIT )  AS FEE_FLAG_BIT
            ,IF(inc.id IS NOT NULL, inc.ODD_LOT_NUM, hst.ODD_LOT_NUM )  AS ODD_LOT_NUM
            ,IF(inc.id IS NOT NULL, inc.ODD_LOT_BIT, hst.ODD_LOT_BIT )  AS ODD_LOT_BIT
            ,IF(inc.id IS NOT NULL, inc.SCHEME_FLAG_BIT, hst.SCHEME_FLAG_BIT )  AS SCHEME_FLAG_BIT
            ,IF(inc.id IS NOT NULL, inc.ACCEPT_SHARE, hst.ACCEPT_SHARE )  AS ACCEPT_SHARE
            ,IF(inc.id IS NOT NULL, inc.DEDUCT_DATE, hst.DEDUCT_DATE )  AS DEDUCT_DATE
            ,IF(inc.id IS NOT NULL, inc.CS_DEDUCT_DATE, hst.CS_DEDUCT_DATE )  AS CS_DEDUCT_DATE
            ,IF(inc.id IS NOT NULL, inc.ANNOUNCE_NUM, hst.ANNOUNCE_NUM )  AS ANNOUNCE_NUM
            ,IF(inc.id IS NOT NULL, inc.FARE1, hst.FARE1 )  AS FARE1
            ,IF(inc.id IS NOT NULL, inc.FARE2, hst.FARE2 )  AS FARE2
            ,IF(inc.id IS NOT NULL, inc.APPLY_END_TIME, hst.APPLY_END_TIME )  AS APPLY_END_TIME
            ,IF(inc.id IS NOT NULL, inc.APPLY_BEGIN_DATE, hst.APPLY_BEGIN_DATE )  AS APPLY_BEGIN_DATE
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name
            ,'{execution_date}'  AS ds

    FROM (select * from sahm_dwd.dwd_sas_agt_equity_action_plan_di where ds='{pre_execution_date}' ) hst 
        FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    # 删除临时表
    drop_sql = f"drop table if exists tmp_sahm_dwd.dwd_sas_agt_equity_action_plan_di"
    print(f'删除临时表的sql：\n{drop_sql}')
    spark.sql(drop_sql)
    # 创建临时表
    print(f'tmp_sql:\n{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = """INSERT OVERWRITE TABLE sahm_dwd.dwd_sas_agt_equity_action_plan_di  partition(ds) select * from tmp_sahm_dwd.dwd_sas_agt_equity_action_plan_di"""
    print("insert_sql:\n", insert_sql)
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()