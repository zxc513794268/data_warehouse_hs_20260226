#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称 : dwd_sas_agt_margin_contract_di.py
# 程序版本 : V1.00
# Date    : 2024-12-03 13:18:28.784864
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_bss_margin_contract_di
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
    target_table = "sahm_dwd.dwd_sas_agt_margin_contract_di"
    source_table = "sahm_ods.ods_ksa_bss_margin_contract_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()

    # 创建币种配置表视图
    currency_config_sql = """
    SELECT entry_value as money_type_code, entry_key as currency
    FROM sahm_dwd.dwd_sa_pub_sys_dict_entry_df
    WHERE entry_catalog_code = 11002 AND active = 1
    """
    spark.sql(currency_config_sql).createOrReplaceTempView("currency_config")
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
            id,
            substr(account_owner_id ,2) as client_id,
            base_money_account_id as fund_account,
            COALESCE(c0.currency, money_type) as currency ,
            account_owner_id,
            base_money_account_id,
            asset_account_id,
            margin_type,
            margin_status,
            money_type,
            margin_trade_limit,
            exempt_commission_flag,
            pay_type,
            fee_amount,
            vat_fee_amount,
            stock_margin_amount,
            cash_margin_amount,
            margin_start_date,
            margin_end_date,
            margin_rescind_date,
            next_deduct_fee_date,
            create_time_utc,
            update_time_utc,
            delete_flag,
            fee_paid,
            vat_fee_paid,
            total_accrual_amount,
            bank_code,
            bank_account,
            natural_start_time,
            natural_end_time,
            trade_start_date,
            trade_end_date,
            close_reason_desc,
            mura_management_fee,
            mura_management_fee_vat,
            mura_profit_interest_fee,
            mura_profit_interest_fee_vat,
            mura_type,
            mura_original_stock_code,
            mura_max_allow_price,
            facade_margin_flag,
            close_reason_code,
            rollback_task_flag,
            special_margin_account_flag,
            margin_start_trade_date
            ,CURRENT_TIMESTAMP as load_time
            ,'bss_misc' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'margin_contract' AS source_eng_tab_name
            ,'{execution_date}' as ds 
        FROM  sahm_ods.ods_ksa_bss_margin_contract_di 
              
         as ods 
 LEFT JOIN currency_config c0 
 ON ods.money_type = c0.money_type_code 
WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = f"""
    create table  tmp_sahm_dwd.dwd_sas_agt_margin_contract_di stored as parquet as 
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.CLIENT_ID, hst.CLIENT_ID )  AS CLIENT_ID
            ,IF(inc.id IS NOT NULL, inc.FUND_ACCOUNT, hst.FUND_ACCOUNT )  AS FUND_ACCOUNT
            ,IF(inc.id IS NOT NULL, inc.CURRENCY, hst.CURRENCY )  AS CURRENCY
            ,IF(inc.id IS NOT NULL, inc.account_owner_id, hst.account_owner_id )  AS account_owner_id
            ,IF(inc.id IS NOT NULL, inc.base_money_account_id, hst.base_money_account_id )  AS base_money_account_id
            ,IF(inc.id IS NOT NULL, inc.asset_account_id, hst.asset_account_id )  AS asset_account_id
            ,IF(inc.id IS NOT NULL, inc.margin_type, hst.margin_type )  AS margin_type
            ,IF(inc.id IS NOT NULL, inc.margin_status, hst.margin_status )  AS margin_status
            ,IF(inc.id IS NOT NULL, inc.money_type, hst.money_type )  AS money_type
            ,IF(inc.id IS NOT NULL, inc.margin_trade_limit, hst.margin_trade_limit )  AS margin_trade_limit
            ,IF(inc.id IS NOT NULL, inc.exempt_commission_flag, hst.exempt_commission_flag )  AS exempt_commission_flag
            ,IF(inc.id IS NOT NULL, inc.pay_type, hst.pay_type )  AS pay_type
            ,IF(inc.id IS NOT NULL, inc.fee_amount, hst.fee_amount )  AS fee_amount
            ,IF(inc.id IS NOT NULL, inc.vat_fee_amount, hst.vat_fee_amount )  AS vat_fee_amount
            ,IF(inc.id IS NOT NULL, inc.stock_margin_amount, hst.stock_margin_amount )  AS stock_margin_amount
            ,IF(inc.id IS NOT NULL, inc.cash_margin_amount, hst.cash_margin_amount )  AS cash_margin_amount
            ,IF(inc.id IS NOT NULL, inc.margin_start_date, hst.margin_start_date )  AS margin_start_date
            ,IF(inc.id IS NOT NULL, inc.margin_end_date, hst.margin_end_date )  AS margin_end_date
            ,IF(inc.id IS NOT NULL, inc.margin_rescind_date, hst.margin_rescind_date )  AS margin_rescind_date
            ,IF(inc.id IS NOT NULL, inc.next_deduct_fee_date, hst.next_deduct_fee_date )  AS next_deduct_fee_date
            ,IF(inc.id IS NOT NULL, inc.create_time_utc, hst.create_time_utc )  AS create_time_utc
            ,IF(inc.id IS NOT NULL, inc.update_time_utc, hst.update_time_utc )  AS update_time_utc
            ,IF(inc.id IS NOT NULL, inc.delete_flag, hst.delete_flag )  AS delete_flag
            ,IF(inc.id IS NOT NULL, inc.fee_paid, hst.fee_paid )  AS fee_paid
            ,IF(inc.id IS NOT NULL, inc.vat_fee_paid, hst.vat_fee_paid )  AS vat_fee_paid
            ,IF(inc.id IS NOT NULL, inc.total_accrual_amount, hst.total_accrual_amount )  AS total_accrual_amount
            ,IF(inc.id IS NOT NULL, inc.bank_code, hst.bank_code )  AS bank_code
            ,IF(inc.id IS NOT NULL, inc.bank_account, hst.bank_account )  AS bank_account
            ,IF(inc.id IS NOT NULL, inc.natural_start_time, hst.natural_start_time )  AS natural_start_time
            ,IF(inc.id IS NOT NULL, inc.natural_end_time, hst.natural_end_time )  AS natural_end_time
            ,IF(inc.id IS NOT NULL, inc.trade_start_date, hst.trade_start_date )  AS trade_start_date
            ,IF(inc.id IS NOT NULL, inc.trade_end_date, hst.trade_end_date )  AS trade_end_date
            ,IF(inc.id IS NOT NULL, inc.close_reason_desc, hst.close_reason_desc )  AS close_reason_desc
            ,IF(inc.id IS NOT NULL, inc.mura_management_fee, hst.mura_management_fee )  AS mura_management_fee
            ,IF(inc.id IS NOT NULL, inc.mura_management_fee_vat, hst.mura_management_fee_vat )  AS mura_management_fee_vat
            ,IF(inc.id IS NOT NULL, inc.mura_profit_interest_fee, hst.mura_profit_interest_fee )  AS mura_profit_interest_fee
            ,IF(inc.id IS NOT NULL, inc.mura_profit_interest_fee_vat, hst.mura_profit_interest_fee_vat )  AS mura_profit_interest_fee_vat
            ,IF(inc.id IS NOT NULL, inc.mura_type, hst.mura_type )  AS mura_type
            ,IF(inc.id IS NOT NULL, inc.mura_original_stock_code, hst.mura_original_stock_code )  AS mura_original_stock_code
            ,IF(inc.id IS NOT NULL, inc.mura_max_allow_price, hst.mura_max_allow_price )  AS mura_max_allow_price
            ,IF(inc.id IS NOT NULL, inc.facade_margin_flag, hst.facade_margin_flag )  AS facade_margin_flag
            ,IF(inc.id IS NOT NULL, inc.close_reason_code, hst.close_reason_code )  AS close_reason_code
            ,IF(inc.id IS NOT NULL, inc.rollback_task_flag, hst.rollback_task_flag )  AS rollback_task_flag
            ,IF(inc.id IS NOT NULL, inc.special_margin_account_flag, hst.special_margin_account_flag )  AS special_margin_account_flag
            ,IF(inc.id IS NOT NULL, inc.margin_start_trade_date, hst.margin_start_trade_date )  AS margin_start_trade_date
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name
            ,'{execution_date}'  AS ds

    FROM (select * from sahm_dwd.dwd_sas_agt_margin_contract_di where ds='{pre_execution_date}' ) hst 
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
    drop_sql = f"drop table if exists tmp_sahm_dwd.dwd_sas_agt_margin_contract_di"
    print(f'删除临时表的sql：\n{drop_sql}')
    spark.sql(drop_sql)
    # 创建临时表
    print(f'tmp_sql:\n{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = """INSERT OVERWRITE TABLE sahm_dwd.dwd_sas_agt_margin_contract_di  partition(ds) select * from tmp_sahm_dwd.dwd_sas_agt_margin_contract_di"""
    print("insert_sql:\n", insert_sql)
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()