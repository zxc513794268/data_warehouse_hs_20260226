#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_agt_sub_bank_account_df.py
# 程序版本 : V1.00
# Date    : 2025-02-03 18:41:27.279163
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_money_sub_bank_account_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sas_agt_sub_bank_account_df"
    source_table = "sahm_ods.ods_ksa_money_sub_bank_account_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    # --  每天增量数据
    inc_sql = f"""
        SELECT
            id,
            member_id,
            bank_type,
            master_account_no,
            account_name_en,
            account_name,
            fund_account,
            account_no,
            short_account_no,
            currency_bit,
            status,
            purpose_type,
            opened_time,
            created_by,
            created_date,
            updated_by,
            updated_date
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_crm_money' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'sub_bank_account' AS source_eng_tab_name
             
        FROM  sahm_ods.ods_ksa_money_sub_bank_account_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = """
    create  TABLE tmp_sahm_dwd.dwd_sas_agt_sub_bank_account_df stored as parquet as
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.member_id, hst.member_id )  AS member_id
            ,IF(inc.id IS NOT NULL, inc.bank_type, hst.bank_type )  AS bank_type
            ,IF(inc.id IS NOT NULL, inc.master_account_no, hst.master_account_no )  AS master_account_no
            ,IF(inc.id IS NOT NULL, inc.account_name_en, hst.account_name_en )  AS account_name_en
            ,IF(inc.id IS NOT NULL, inc.account_name, hst.account_name )  AS account_name
            ,IF(inc.id IS NOT NULL, inc.fund_account, hst.fund_account )  AS fund_account
            ,IF(inc.id IS NOT NULL, inc.account_no, hst.account_no )  AS account_no
            ,IF(inc.id IS NOT NULL, inc.short_account_no, hst.short_account_no )  AS short_account_no
            ,IF(inc.id IS NOT NULL, inc.currency_bit, hst.currency_bit )  AS currency_bit
            ,IF(inc.id IS NOT NULL, inc.status, hst.status )  AS status
            ,IF(inc.id IS NOT NULL, inc.purpose_type, hst.purpose_type )  AS purpose_type
            ,IF(inc.id IS NOT NULL, inc.opened_time, hst.opened_time )  AS opened_time
            ,IF(inc.id IS NOT NULL, inc.created_by, hst.created_by )  AS created_by
            ,IF(inc.id IS NOT NULL, inc.created_date, hst.created_date )  AS created_date
            ,IF(inc.id IS NOT NULL, inc.updated_by, hst.updated_by )  AS updated_by
            ,IF(inc.id IS NOT NULL, inc.updated_date, hst.updated_date )  AS updated_date
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name

    FROM sahm_dwd.dwd_sas_agt_sub_bank_account_df hst 
        FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    drop_sql = f'drop table if exists tmp_sahm_dwd.dwd_sas_agt_sub_bank_account_df'
    print(f'删除临时表的sql\n:{drop_sql}')
    spark.sql(drop_sql)
    print(f'tmp_sql:{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = f""" insert overwrite table sahm_dwd.dwd_sas_agt_sub_bank_account_df   select * from tmp_sahm_dwd.dwd_sas_agt_sub_bank_account_df """
    print(f'写入dwd的sql：\n{insert_sql}')
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()