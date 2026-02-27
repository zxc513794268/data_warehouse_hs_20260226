#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_var_whatsapp_message_receipt_di.py
# 程序版本 : V1.00
# Date    : 2025-11-13 14:32:39.285424
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_hs_msgcenter_whatsapp_message_receipt_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sas_var_whatsapp_message_receipt_di"
    source_table = "sahm_ods.ods_ksa_hs_msgcenter_whatsapp_message_receipt_di"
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
            msg_field,
            msg_sub_field,
            member_id,
            biz_type,
            relate_id,
            msg_id,
            msg_status,
            receipt_results,
            occur_time,
            features,
            created_by,
            updated_by,
            created_time,
            updated_time,
            third_type
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_msgcenter' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'whatsapp_message_receipt' AS source_eng_tab_name
            ,date_format(created_time,'yyyy-MM-dd') as ds 
        FROM  sahm_ods.ods_ksa_hs_msgcenter_whatsapp_message_receipt_di  as t1
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    insert_sql = """
    INSERT OVERWRITE TABLE sahm_dwd.dwd_sas_var_whatsapp_message_receipt_di PARTITION (ds)
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.msg_field, hst.msg_field )  AS msg_field
            ,IF(inc.id IS NOT NULL, inc.msg_sub_field, hst.msg_sub_field )  AS msg_sub_field
            ,IF(inc.id IS NOT NULL, inc.member_id, hst.member_id )  AS member_id
            ,IF(inc.id IS NOT NULL, inc.biz_type, hst.biz_type )  AS biz_type
            ,IF(inc.id IS NOT NULL, inc.relate_id, hst.relate_id )  AS relate_id
            ,IF(inc.id IS NOT NULL, inc.msg_id, hst.msg_id )  AS msg_id
            ,IF(inc.id IS NOT NULL, inc.msg_status, hst.msg_status )  AS msg_status
            ,IF(inc.id IS NOT NULL, inc.receipt_results, hst.receipt_results )  AS receipt_results
            ,IF(inc.id IS NOT NULL, inc.occur_time, hst.occur_time )  AS occur_time
            ,IF(inc.id IS NOT NULL, inc.features, hst.features )  AS features
            ,IF(inc.id IS NOT NULL, inc.created_by, hst.created_by )  AS created_by
            ,IF(inc.id IS NOT NULL, inc.updated_by, hst.updated_by )  AS updated_by
            ,IF(inc.id IS NOT NULL, inc.created_time, hst.created_time )  AS created_time
            ,IF(inc.id IS NOT NULL, inc.updated_time, hst.updated_time )  AS updated_time
            ,IF(inc.id IS NOT NULL, inc.third_type, hst.third_type )  AS third_type
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name
            ,IF(inc.id IS NOT NULL, inc.ds, hst.ds )  AS ds

    FROM (SELECT t1.*
          FROM  sahm_dwd.dwd_sas_var_whatsapp_message_receipt_di t1 join (select ds from tmp_inc group by ds) t2 on t1.ds=t2.ds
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