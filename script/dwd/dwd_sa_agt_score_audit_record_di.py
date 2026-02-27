#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sa_agt_score_audit_record_di.py
# 程序版本 : V1.00
# Date    : 2024-10-29 05:59:41.369964
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_hs_crm_score_audit_record_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sa_agt_score_audit_record_di"
    source_table = "sahm_ods.ods_hs_crm_score_audit_record_di"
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
            id,
            member_id,
            name,
            english_name,
            status,
            review_stage,
            done_time,
            auditor,
            next_audit_time,
            init_level,
            level,
            source_id,
            source_type,
            source_sub_type,
            score_type,
            ext_json,
            created_date,
            created_by,
            updated_date,
            updated_by
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_crm' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'score_audit_record' AS source_eng_tab_name
            ,date_format(created_date,'yyyy-MM-dd') as ds 
        FROM  sahm_ods.ods_hs_crm_score_audit_record_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    insert_sql = """
    INSERT OVERWRITE TABLE sahm_dwd.dwd_sa_agt_score_audit_record_di PARTITION (ds)
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.member_id, hst.member_id )  AS member_id
            ,IF(inc.id IS NOT NULL, inc.name, hst.name )  AS name
            ,IF(inc.id IS NOT NULL, inc.english_name, hst.english_name )  AS english_name
            ,IF(inc.id IS NOT NULL, inc.status, hst.status )  AS status
            ,IF(inc.id IS NOT NULL, inc.review_stage, hst.review_stage )  AS review_stage
            ,IF(inc.id IS NOT NULL, inc.done_time, hst.done_time )  AS done_time
            ,IF(inc.id IS NOT NULL, inc.auditor, hst.auditor )  AS auditor
            ,IF(inc.id IS NOT NULL, inc.next_audit_time, hst.next_audit_time )  AS next_audit_time
            ,IF(inc.id IS NOT NULL, inc.init_level, hst.init_level )  AS init_level
            ,IF(inc.id IS NOT NULL, inc.level, hst.level )  AS level
            ,IF(inc.id IS NOT NULL, inc.source_id, hst.source_id )  AS source_id
            ,IF(inc.id IS NOT NULL, inc.source_type, hst.source_type )  AS source_type
            ,IF(inc.id IS NOT NULL, inc.source_sub_type, hst.source_sub_type )  AS source_sub_type
            ,IF(inc.id IS NOT NULL, inc.score_type, hst.score_type )  AS score_type
            ,IF(inc.id IS NOT NULL, inc.ext_json, hst.ext_json )  AS ext_json
            ,IF(inc.id IS NOT NULL, inc.created_date, hst.created_date )  AS created_date
            ,IF(inc.id IS NOT NULL, inc.created_by, hst.created_by )  AS created_by
            ,IF(inc.id IS NOT NULL, inc.updated_date, hst.updated_date )  AS updated_date
            ,IF(inc.id IS NOT NULL, inc.updated_by, hst.updated_by )  AS updated_by
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name
            ,IF(inc.id IS NOT NULL, inc.ds, hst.ds )  AS ds

    FROM (SELECT t1.*
          FROM  sahm_dwd.dwd_sa_agt_score_audit_record_di t1 join (select ds from tmp_inc group by ds) t2 on t1.ds=t2.ds
        ) hst
             FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    print(f'写入dwd的sql：\n{insert_sql}')
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()