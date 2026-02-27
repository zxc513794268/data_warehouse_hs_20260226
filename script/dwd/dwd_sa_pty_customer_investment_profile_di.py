#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称 : dwd_sa_pty_customer_investment_profile_di.py
# 程序版本 : V1.00
# Date    : 2024-01-04 12:50:30.129735
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_hs_cif_customer_investment_profile_di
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
    target_table = "sahm_dwd.dwd_sa_pty_customer_investment_profile_di"
    source_table = "sahm_ods.ods_hs_cif_customer_investment_profile_di"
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
            related_type,
            related_id,
            attr_type,
            attr_key,
            attr_value,
            display_no,
            status,
            created_by,
            created_time,
            updated_by,
            updated_time
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_cif' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'customer_investment_profile' AS source_eng_tab_name
            ,'{execution_date}' as ds 
        FROM  sahm_ods.ods_hs_cif_customer_investment_profile_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = f"""
    create table  tmp_sahm_dwd.dwd_sa_pty_customer_investment_profile_di stored as parquet as 
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.member_id, hst.member_id )  AS member_id
            ,IF(inc.id IS NOT NULL, inc.related_type, hst.related_type )  AS related_type
            ,IF(inc.id IS NOT NULL, inc.related_id, hst.related_id )  AS related_id
            ,IF(inc.id IS NOT NULL, inc.attr_type, hst.attr_type )  AS attr_type
            ,IF(inc.id IS NOT NULL, inc.attr_key, hst.attr_key )  AS attr_key
            ,IF(inc.id IS NOT NULL, inc.attr_value, hst.attr_value )  AS attr_value
            ,IF(inc.id IS NOT NULL, inc.display_no, hst.display_no )  AS display_no
            ,IF(inc.id IS NOT NULL, inc.status, hst.status )  AS status
            ,IF(inc.id IS NOT NULL, inc.created_by, hst.created_by )  AS created_by
            ,IF(inc.id IS NOT NULL, inc.created_time, hst.created_time )  AS created_time
            ,IF(inc.id IS NOT NULL, inc.updated_by, hst.updated_by )  AS updated_by
            ,IF(inc.id IS NOT NULL, inc.updated_time, hst.updated_time )  AS updated_time
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name
            ,'{execution_date}'  AS ds

    FROM (select * from sahm_dwd.dwd_sa_pty_customer_investment_profile_di where ds='{pre_execution_date}' ) hst 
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
    drop_sql = f"drop table if exists tmp_sahm_dwd.dwd_sa_pty_customer_investment_profile_di"
    print(f'删除临时表的sql：\n{drop_sql}')
    spark.sql(drop_sql)
    # 创建临时表
    print(f'tmp_sql:\n{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = """INSERT OVERWRITE TABLE sahm_dwd.dwd_sa_pty_customer_investment_profile_di  partition(ds) select * from tmp_sahm_dwd.dwd_sa_pty_customer_investment_profile_di"""
    print("insert_sql:\n", insert_sql)
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()