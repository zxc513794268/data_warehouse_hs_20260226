#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_mkt_cms_content_statistics_di.py
# 程序版本 : V1.00
# Date    : 2025-11-29 12:43:05.268006
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_hs_cms_content_statistics_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sas_mkt_cms_content_statistics_di"
    source_table = "sahm_ods.ods_ksa_hs_cms_content_statistics_di"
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
            content_id,
            uv_count,
            pv_count,
            shares,
            exposures,
            features,
            created_date,
            updated_date
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_cms' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'cms_content_statistics' AS source_eng_tab_name
            ,date_format(created_date,'yyyy-MM-dd') as ds 
        FROM  sahm_ods.ods_ksa_hs_cms_content_statistics_di  as t1
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    insert_sql = """
    INSERT OVERWRITE TABLE sahm_dwd.dwd_sas_mkt_cms_content_statistics_di PARTITION (ds)
    SELECT  IF(inc.content_id IS NOT NULL, inc.content_id, hst.content_id)   AS id
            ,IF(inc.content_id IS NOT NULL, inc.uv_count, hst.uv_count )  AS uv_count
            ,IF(inc.content_id IS NOT NULL, inc.pv_count, hst.pv_count )  AS pv_count
            ,IF(inc.content_id IS NOT NULL, inc.shares, hst.shares )  AS shares
            ,IF(inc.content_id IS NOT NULL, inc.exposures, hst.exposures )  AS exposures
            ,IF(inc.content_id IS NOT NULL, inc.features, hst.features )  AS features
            ,IF(inc.content_id IS NOT NULL, inc.created_date, hst.created_date )  AS created_date
            ,IF(inc.content_id IS NOT NULL, inc.updated_date, hst.updated_date )  AS updated_date
            , `current_timestamp`()  AS load_time
            ,IF(inc.content_id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.content_id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.content_id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name
            ,IF(inc.content_id IS NOT NULL, inc.ds, hst.ds )  AS ds

    FROM (SELECT t1.*
          FROM  sahm_dwd.dwd_sas_mkt_cms_content_statistics_di t1 join (select ds from tmp_inc group by ds) t2 on t1.ds=t2.ds
        ) hst
             FULL JOIN tmp_inc inc
                       ON hst.content_id = inc.content_id;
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