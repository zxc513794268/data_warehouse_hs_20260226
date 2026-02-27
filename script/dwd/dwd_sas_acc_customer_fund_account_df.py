#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_acc_customer_fund_account_df.py
# 程序版本 : V1.00
# Date    : 2024-12-03 13:15:37.541648
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_cif_customer_fund_account_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sas_acc_customer_fund_account_df"
    source_table = "sahm_ods.ods_ksa_cif_customer_fund_account_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    # --  每天增量数据
    inc_sql = f"""
        SELECT
            id,
            member_id,
            bss_account,
            fund_account,
            type,
            trade_type,
            main_flag,
            market_flag,
            money_flag,
            admin_restriction_flag,
            flag_bit,
            flag_version,
            status,
            created_by,
            created_time,
            updated_by,
            updated_time,
            front_restriction_flag
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_cif' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'customer_fund_account' AS source_eng_tab_name
             
        FROM  sahm_ods.ods_ksa_cif_customer_fund_account_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = """
    create  TABLE tmp_sahm_dwd.dwd_sas_acc_customer_fund_account_df stored as parquet as
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.member_id, hst.member_id )  AS member_id
            ,IF(inc.id IS NOT NULL, inc.bss_account, hst.bss_account )  AS bss_account
            ,IF(inc.id IS NOT NULL, inc.fund_account, hst.fund_account )  AS fund_account
            ,IF(inc.id IS NOT NULL, inc.type, hst.type )  AS type
            ,IF(inc.id IS NOT NULL, inc.trade_type, hst.trade_type )  AS trade_type
            ,IF(inc.id IS NOT NULL, inc.main_flag, hst.main_flag )  AS main_flag
            ,IF(inc.id IS NOT NULL, inc.market_flag, hst.market_flag )  AS market_flag
            ,IF(inc.id IS NOT NULL, inc.money_flag, hst.money_flag )  AS money_flag
            ,IF(inc.id IS NOT NULL, inc.admin_restriction_flag, hst.admin_restriction_flag )  AS admin_restriction_flag
            ,IF(inc.id IS NOT NULL, inc.flag_bit, hst.flag_bit )  AS flag_bit
            ,IF(inc.id IS NOT NULL, inc.flag_version, hst.flag_version )  AS flag_version
            ,IF(inc.id IS NOT NULL, inc.status, hst.status )  AS status
            ,IF(inc.id IS NOT NULL, inc.created_by, hst.created_by )  AS created_by
            ,IF(inc.id IS NOT NULL, inc.created_time, hst.created_time )  AS created_time
            ,IF(inc.id IS NOT NULL, inc.updated_by, hst.updated_by )  AS updated_by
            ,IF(inc.id IS NOT NULL, inc.updated_time, hst.updated_time )  AS updated_time
            ,IF(inc.id IS NOT NULL, inc.front_restriction_flag, hst.front_restriction_flag )  AS front_restriction_flag
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name

    FROM sahm_dwd.dwd_sas_acc_customer_fund_account_df hst 
        FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    drop_sql = f'drop table if exists tmp_sahm_dwd.dwd_sas_acc_customer_fund_account_df'
    print(f'删除临时表的sql\n:{drop_sql}')
    spark.sql(drop_sql)
    print(f'tmp_sql:{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = f""" insert overwrite table sahm_dwd.dwd_sas_acc_customer_fund_account_df   select * from tmp_sahm_dwd.dwd_sas_acc_customer_fund_account_df """
    print(f'写入dwd的sql：\n{insert_sql}')
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()