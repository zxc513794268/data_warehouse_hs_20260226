#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_trd_trade_view_for_app_di.py
# 程序版本 : V1.00
# Date    : 2025-10-24 04:49:02.406359
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_settle_trade_view_for_app_di
# 变更日志 :
# **************************************************************************************************
from pyspark import StorageLevel
from pyspark.sql import SparkSession
import sys
import datetime


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sas_trd_trade_view_for_app_di"
    source_table = "sahm_ods.ods_ksa_settle_trade_view_for_app_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    # 分区表初始化时，删除所有分区,spark SQL 只能一个一个分区删除
    if sync_type == 'init' and target_table.endswith('_di'):
        tb_partitions = spark.sql(f'show partitions {target_table}').collect()
        for tb_partition in tb_partitions:
            print(f'删除分区：{tb_partition.partition}')
            pt_date = tb_partition.partition.replace('ds=', '')
            spark.sql(f"alter table {target_table} drop if exists partition(ds='{pt_date}')")
    sql = f"""
	INSERT OVERWRITE TABLE sahm_dwd.dwd_sas_trd_trade_view_for_app_di 
	SELECT
	    ID,
            t2.enume_field_value_en as trade_platform_en,
            t2.enume_field_value_cn as trade_platform_cn,
            substr(account_owner_id ,2) as client_id,
            substr(asset_account_id,2) as fund_account,
            (case when market='1' then 'K' when market='2' then 'P' when market='4' then 'TV' when market='8' then 'SA' else market end) as exchange_type,
            COALESCE(money_type_dict.currency, t1.money_type) as currency,
            ASSET_ACCOUNT_ID,
            ACCOUNT_OWNER_ID,
            SECURITY_CODE as STOCK_CODE,
            SECURITY_NAME as STOCK_NAME,
            SECURITY_ID as STOCK_ID,
            ENTRUST_SIDE,
            ENTRUST_WAY,
            MONEY_TYPE,
            MARKET,
            TOTAL_QUANTITY,
            AVERAGE_PRICE,
            GLOSS_AMOUNT,
            MONEY_SETTLE_DATE,
            HOLDING_SETTLE_DATE,
            from_unixtime(unix_timestamp(clear_date,'yyyyMMdd'),'yyyy-MM-dd') as clear_date ,
            from_unixtime(unix_timestamp(trade_date,'yyyyMMdd'),'yyyy-MM-dd') as trade_date ,
            FARE0,
            FARE1,
            FARE2,
            FARE3,
            FARE4,
            FARE5,
            FARE6,
            FARE7,
            FARE8,
            FAREX,
            FROM_SOURCE_ID,
            FROM_SOURCE_TYPE,
            VERIFY_MD5,
            FLAG_BIT,
            FEATURES,
            CREATE_TIME,
            UPDATE_TIME,
            SETTLE_AMOUNT,
            TRADE_PLATFORM,
            FROM_SOURCE_NO,
            SECURITY_TYPE as STOCK_TYPE,
            COMMISSION_RATE,
            OPERATOR_ID,
            OPERATOR_NAME,
            LOGIN_ID,
            from_unixtime(unix_timestamp(balance_log_date,'yyyyMMdd'),'yyyy-MM-dd') as balance_log_date ,
            STATUS,
            IBOND_INTEREST,
            FAREY,
            US_EXCHANGE,
            FARE9,
            BUYIN_BOARD,
            BUYIN_DIRECTION,
            INTENT_SETTLEMENT_DATE,
            SETTLEMENT_DATE,
            PRODUCT_TYPE
        ,CURRENT_TIMESTAMP as load_time
        ,'{db_var}' AS source_sys_ident
        ,'{ods_partition}' AS source_inst
        ,'TRADE_VIEW_FOR_APP' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(balance_log_date,'yyyyMMdd'),'yyyy-MM-dd') 
	FROM  sahm_ods.ods_ksa_settle_trade_view_for_app_di  as t1
	      left join sahm_dim.dim_sa_pub_data_dictionary_df as t2
                                on t1.trade_platform=t2.enume_field_value
                                and t2.table_field='trade_platform'
left join (
                                select 
                                    entry_key as currency,
                                    entry_value as money_type_code
                                from sahm_dwd.dwd_sa_pub_sys_dict_entry_df 
                                where entry_catalog_code = 11002 and active = 1
                            ) money_type_dict 
                            on t1.money_type=money_type_dict.money_type_code 
                        
	WHERE ds='{ods_partition}' 
"""
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'ods写入dwdsql：\n{sql}')
    spark.sql(sql)


if __name__ == '__main__':
    main()