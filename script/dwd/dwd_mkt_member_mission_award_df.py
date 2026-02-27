#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_mkt_member_mission_award_df.py
# 程序版本 : V1.00
# Date    : 2025-01-09 15:22:25.727704
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_hs_activity_member_mission_award_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_mkt_member_mission_award_df"
    source_table = "sahm_ods.ods_hs_activity_member_mission_award_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    # --  每天增量数据
    inc_sql = f"""
        SELECT
            id,
            member_id,
            gift_source_type,
            gift_source_id,
            mission_id,
            mission_set_id,
            member_mission_log_id,
            activity_id,
            send_type,
            audit_status,
            audit_reject_reason,
            take_status,
            auditor,
            audited_time,
            created_by,
            created_time,
            updated_by,
            updated_time
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_activity_mission' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'member_mission_award' AS source_eng_tab_name
             
        FROM  sahm_ods.ods_hs_activity_member_mission_award_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = """
    create  TABLE tmp_sahm_dwd.dwd_mkt_member_mission_award_df stored as parquet as
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.member_id, hst.member_id )  AS member_id
            ,IF(inc.id IS NOT NULL, inc.gift_source_type, hst.gift_source_type )  AS gift_source_type
            ,IF(inc.id IS NOT NULL, inc.gift_source_id, hst.gift_source_id )  AS gift_source_id
            ,IF(inc.id IS NOT NULL, inc.mission_id, hst.mission_id )  AS mission_id
            ,IF(inc.id IS NOT NULL, inc.mission_set_id, hst.mission_set_id )  AS mission_set_id
            ,IF(inc.id IS NOT NULL, inc.member_mission_log_id, hst.member_mission_log_id )  AS member_mission_log_id
            ,IF(inc.id IS NOT NULL, inc.activity_id, hst.activity_id )  AS activity_id
            ,IF(inc.id IS NOT NULL, inc.send_type, hst.send_type )  AS send_type
            ,IF(inc.id IS NOT NULL, inc.audit_status, hst.audit_status )  AS audit_status
            ,IF(inc.id IS NOT NULL, inc.audit_reject_reason, hst.audit_reject_reason )  AS audit_reject_reason
            ,IF(inc.id IS NOT NULL, inc.take_status, hst.take_status )  AS take_status
            ,IF(inc.id IS NOT NULL, inc.auditor, hst.auditor )  AS auditor
            ,IF(inc.id IS NOT NULL, inc.audited_time, hst.audited_time )  AS audited_time
            ,IF(inc.id IS NOT NULL, inc.created_by, hst.created_by )  AS created_by
            ,IF(inc.id IS NOT NULL, inc.created_time, hst.created_time )  AS created_time
            ,IF(inc.id IS NOT NULL, inc.updated_by, hst.updated_by )  AS updated_by
            ,IF(inc.id IS NOT NULL, inc.updated_time, hst.updated_time )  AS updated_time
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name

    FROM sahm_dwd.dwd_mkt_member_mission_award_df hst 
        FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    drop_sql = f'drop table if exists tmp_sahm_dwd.dwd_mkt_member_mission_award_df'
    print(f'删除临时表的sql\n:{drop_sql}')
    spark.sql(drop_sql)
    print(f'tmp_sql:{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = f""" insert overwrite table sahm_dwd.dwd_mkt_member_mission_award_df   select * from tmp_sahm_dwd.dwd_mkt_member_mission_award_df """
    print(f'写入dwd的sql：\n{insert_sql}')
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()