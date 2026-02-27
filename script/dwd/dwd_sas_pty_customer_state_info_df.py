#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_pty_customer_state_info_df.py
# 程序版本 : V1.00
# Date    : 2024-12-03 13:19:31.214925
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_cif_customer_state_info_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sas_pty_customer_state_info_df"
    source_table = "sahm_ods.ods_ksa_cif_customer_state_info_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    # --  每天增量数据
    inc_sql = f"""
        SELECT
            id,
            member_id,
            hs_no,
            register_time,
            opened_time,
            sa_opened_time,
            us_opened_time,
            sa_open_market_status,
            us_open_market_status,
            sa_opened_channel,
            us_opened_channel,
            first_deposit_time,
            first_deposit_currency,
            first_deposit_actual_amount,
            first_deposit_channel,
            first_stock_deposit_time,
            first_stock_deposit_currency,
            first_stock_deposit_actual_amount,
            first_stock_deposit_channel,
            created_by,
            created_time,
            updated_by,
            updated_time
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_cif' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'customer_state_info' AS source_eng_tab_name
             
        FROM  sahm_ods.ods_ksa_cif_customer_state_info_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = """
    create  TABLE tmp_sahm_dwd.dwd_sas_pty_customer_state_info_df stored as parquet as
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.member_id, hst.member_id )  AS member_id
            ,IF(inc.id IS NOT NULL, inc.hs_no, hst.hs_no )  AS hs_no
            ,IF(inc.id IS NOT NULL, inc.register_time, hst.register_time )  AS register_time
            ,IF(inc.id IS NOT NULL, inc.opened_time, hst.opened_time )  AS opened_time
            ,IF(inc.id IS NOT NULL, inc.sa_opened_time, hst.sa_opened_time )  AS sa_opened_time
            ,IF(inc.id IS NOT NULL, inc.us_opened_time, hst.us_opened_time )  AS us_opened_time
            ,IF(inc.id IS NOT NULL, inc.sa_open_market_status, hst.sa_open_market_status )  AS sa_open_market_status
            ,IF(inc.id IS NOT NULL, inc.us_open_market_status, hst.us_open_market_status )  AS us_open_market_status
            ,IF(inc.id IS NOT NULL, inc.sa_opened_channel, hst.sa_opened_channel )  AS sa_opened_channel
            ,IF(inc.id IS NOT NULL, inc.us_opened_channel, hst.us_opened_channel )  AS us_opened_channel
            ,IF(inc.id IS NOT NULL, inc.first_deposit_time, hst.first_deposit_time )  AS first_deposit_time
            ,IF(inc.id IS NOT NULL, inc.first_deposit_currency, hst.first_deposit_currency )  AS first_deposit_currency
            ,IF(inc.id IS NOT NULL, inc.first_deposit_actual_amount, hst.first_deposit_actual_amount )  AS first_deposit_actual_amount
            ,IF(inc.id IS NOT NULL, inc.first_deposit_channel, hst.first_deposit_channel )  AS first_deposit_channel
            ,IF(inc.id IS NOT NULL, inc.first_stock_deposit_time, hst.first_stock_deposit_time )  AS first_stock_deposit_time
            ,IF(inc.id IS NOT NULL, inc.first_stock_deposit_currency, hst.first_stock_deposit_currency )  AS first_stock_deposit_currency
            ,IF(inc.id IS NOT NULL, inc.first_stock_deposit_actual_amount, hst.first_stock_deposit_actual_amount )  AS first_stock_deposit_actual_amount
            ,IF(inc.id IS NOT NULL, inc.first_stock_deposit_channel, hst.first_stock_deposit_channel )  AS first_stock_deposit_channel
            ,IF(inc.id IS NOT NULL, inc.created_by, hst.created_by )  AS created_by
            ,IF(inc.id IS NOT NULL, inc.created_time, hst.created_time )  AS created_time
            ,IF(inc.id IS NOT NULL, inc.updated_by, hst.updated_by )  AS updated_by
            ,IF(inc.id IS NOT NULL, inc.updated_time, hst.updated_time )  AS updated_time
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name

    FROM sahm_dwd.dwd_sas_pty_customer_state_info_df hst 
        FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    drop_sql = f'drop table if exists tmp_sahm_dwd.dwd_sas_pty_customer_state_info_df'
    print(f'删除临时表的sql\n:{drop_sql}')
    spark.sql(drop_sql)
    print(f'tmp_sql:{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = f""" insert overwrite table sahm_dwd.dwd_sas_pty_customer_state_info_df   select * from tmp_sahm_dwd.dwd_sas_pty_customer_state_info_df """
    print(f'写入dwd的sql：\n{insert_sql}')
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()