#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_chn_merchant_member_df.py
# 程序版本 : V1.00
# Date    : 2025-09-04 06:34:25.785614
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_cps_merchant_member_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sas_chn_merchant_member_df"
    source_table = "sahm_ods.ods_ksa_cps_merchant_member_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    # --  每天增量数据
    inc_sql = f"""
        SELECT
            id,
            merchant_id,
            channel_id,
            member_id,
            rule_type,
            rule_id,
            status,
            stage,
            progress,
            reg_time,
            open_account_time,
            first_deposit_time,
            first_trade_time,
            qualified,
            qualified_time,
            settled_status,
            settled_time,
            locked_status,
            locked_time,
            start_date,
            end_date,
            deleted,
            features,
            features_version,
            created_by,
            created_time,
            updated_by,
            updated_time
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_cps' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'merchant_member' AS source_eng_tab_name
             
        FROM  sahm_ods.ods_ksa_cps_merchant_member_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = """
    create  TABLE tmp_sahm_dwd.dwd_sas_chn_merchant_member_df stored as parquet as
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.merchant_id, hst.merchant_id )  AS merchant_id
            ,IF(inc.id IS NOT NULL, inc.channel_id, hst.channel_id )  AS channel_id
            ,IF(inc.id IS NOT NULL, inc.member_id, hst.member_id )  AS member_id
            ,IF(inc.id IS NOT NULL, inc.rule_type, hst.rule_type )  AS rule_type
            ,IF(inc.id IS NOT NULL, inc.rule_id, hst.rule_id )  AS rule_id
            ,IF(inc.id IS NOT NULL, inc.status, hst.status )  AS status
            ,IF(inc.id IS NOT NULL, inc.stage, hst.stage )  AS stage
            ,IF(inc.id IS NOT NULL, inc.progress, hst.progress )  AS progress
            ,IF(inc.id IS NOT NULL, inc.reg_time, hst.reg_time )  AS reg_time
            ,IF(inc.id IS NOT NULL, inc.open_account_time, hst.open_account_time )  AS open_account_time
            ,IF(inc.id IS NOT NULL, inc.first_deposit_time, hst.first_deposit_time )  AS first_deposit_time
            ,IF(inc.id IS NOT NULL, inc.first_trade_time, hst.first_trade_time )  AS first_trade_time
            ,IF(inc.id IS NOT NULL, inc.qualified, hst.qualified )  AS qualified
            ,IF(inc.id IS NOT NULL, inc.qualified_time, hst.qualified_time )  AS qualified_time
            ,IF(inc.id IS NOT NULL, inc.settled_status, hst.settled_status )  AS settled_status
            ,IF(inc.id IS NOT NULL, inc.settled_time, hst.settled_time )  AS settled_time
            ,IF(inc.id IS NOT NULL, inc.locked_status, hst.locked_status )  AS locked_status
            ,IF(inc.id IS NOT NULL, inc.locked_time, hst.locked_time )  AS locked_time
            ,IF(inc.id IS NOT NULL, inc.start_date, hst.start_date )  AS start_date
            ,IF(inc.id IS NOT NULL, inc.end_date, hst.end_date )  AS end_date
            ,IF(inc.id IS NOT NULL, inc.deleted, hst.deleted )  AS deleted
            ,IF(inc.id IS NOT NULL, inc.features, hst.features )  AS features
            ,IF(inc.id IS NOT NULL, inc.features_version, hst.features_version )  AS features_version
            ,IF(inc.id IS NOT NULL, inc.created_by, hst.created_by )  AS created_by
            ,IF(inc.id IS NOT NULL, inc.created_time, hst.created_time )  AS created_time
            ,IF(inc.id IS NOT NULL, inc.updated_by, hst.updated_by )  AS updated_by
            ,IF(inc.id IS NOT NULL, inc.updated_time, hst.updated_time )  AS updated_time
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name

    FROM sahm_dwd.dwd_sas_chn_merchant_member_df hst 
        FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    drop_sql = f'drop table if exists tmp_sahm_dwd.dwd_sas_chn_merchant_member_df'
    print(f'删除临时表的sql\n:{drop_sql}')
    spark.sql(drop_sql)
    print(f'tmp_sql:{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = f""" insert overwrite table sahm_dwd.dwd_sas_chn_merchant_member_df   select * from tmp_sahm_dwd.dwd_sas_chn_merchant_member_df """
    print(f'写入dwd的sql：\n{insert_sql}')
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()