#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称 : dwd_sa_pty_account_apply_iam_data_di.py
# 程序版本 : V1.00
# Date    : 2024-12-13 11:08:44.397277
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_hs_hk_account_apply_iam_data_di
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
    target_table = "sahm_dwd.dwd_sa_pty_account_apply_iam_data_di"
    source_table = "sahm_ods.ods_hs_hk_account_apply_iam_data_di"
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
            apply_id,
            member_id,
            id_no,
            customer_language,
            name,
            name_en,
            birth_date,
            birth_date_hijri,
            country,
            country_sau,
            country_numeric,
            country_code,
            gender,
            first_name,
            first_name_sau,
            family_name,
            family_name_sau,
            father_name,
            father_name_sau,
            grand_father_name,
            grand_father_name_sau,
            id_no_date,
            id_no_date_hijri,
            id_no_address,
            id_no_address_sau,
            iqama_end_date,
            iqama_end_date_hijri,
            id_no_end_date,
            id_no_end_date_hijri,
            features,
            original_info,
            status,
            created_by,
            created_time,
            updated_by,
            updated_time,
            biz_type,
            provider
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_kh' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'account_apply_iam_data' AS source_eng_tab_name
            ,'{execution_date}' as ds 
        FROM  sahm_ods.ods_hs_hk_account_apply_iam_data_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = f"""
    create table  tmp_sahm_dwd.dwd_sa_pty_account_apply_iam_data_di stored as parquet as 
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.apply_id, hst.apply_id )  AS apply_id
            ,IF(inc.id IS NOT NULL, inc.member_id, hst.member_id )  AS member_id
            ,IF(inc.id IS NOT NULL, inc.id_no, hst.id_no )  AS id_no
            ,IF(inc.id IS NOT NULL, inc.customer_language, hst.customer_language )  AS customer_language
            ,IF(inc.id IS NOT NULL, inc.name, hst.name )  AS name
            ,IF(inc.id IS NOT NULL, inc.name_en, hst.name_en )  AS name_en
            ,IF(inc.id IS NOT NULL, inc.birth_date, hst.birth_date )  AS birth_date
            ,IF(inc.id IS NOT NULL, inc.birth_date_hijri, hst.birth_date_hijri )  AS birth_date_hijri
            ,IF(inc.id IS NOT NULL, inc.country, hst.country )  AS country
            ,IF(inc.id IS NOT NULL, inc.country_sau, hst.country_sau )  AS country_sau
            ,IF(inc.id IS NOT NULL, inc.country_numeric, hst.country_numeric )  AS country_numeric
            ,IF(inc.id IS NOT NULL, inc.country_code, hst.country_code )  AS country_code
            ,IF(inc.id IS NOT NULL, inc.gender, hst.gender )  AS gender
            ,IF(inc.id IS NOT NULL, inc.first_name, hst.first_name )  AS first_name
            ,IF(inc.id IS NOT NULL, inc.first_name_sau, hst.first_name_sau )  AS first_name_sau
            ,IF(inc.id IS NOT NULL, inc.family_name, hst.family_name )  AS family_name
            ,IF(inc.id IS NOT NULL, inc.family_name_sau, hst.family_name_sau )  AS family_name_sau
            ,IF(inc.id IS NOT NULL, inc.father_name, hst.father_name )  AS father_name
            ,IF(inc.id IS NOT NULL, inc.father_name_sau, hst.father_name_sau )  AS father_name_sau
            ,IF(inc.id IS NOT NULL, inc.grand_father_name, hst.grand_father_name )  AS grand_father_name
            ,IF(inc.id IS NOT NULL, inc.grand_father_name_sau, hst.grand_father_name_sau )  AS grand_father_name_sau
            ,IF(inc.id IS NOT NULL, inc.id_no_date, hst.id_no_date )  AS id_no_date
            ,IF(inc.id IS NOT NULL, inc.id_no_date_hijri, hst.id_no_date_hijri )  AS id_no_date_hijri
            ,IF(inc.id IS NOT NULL, inc.id_no_address, hst.id_no_address )  AS id_no_address
            ,IF(inc.id IS NOT NULL, inc.id_no_address_sau, hst.id_no_address_sau )  AS id_no_address_sau
            ,IF(inc.id IS NOT NULL, inc.iqama_end_date, hst.iqama_end_date )  AS iqama_end_date
            ,IF(inc.id IS NOT NULL, inc.iqama_end_date_hijri, hst.iqama_end_date_hijri )  AS iqama_end_date_hijri
            ,IF(inc.id IS NOT NULL, inc.id_no_end_date, hst.id_no_end_date )  AS id_no_end_date
            ,IF(inc.id IS NOT NULL, inc.id_no_end_date_hijri, hst.id_no_end_date_hijri )  AS id_no_end_date_hijri
            ,IF(inc.id IS NOT NULL, inc.features, hst.features )  AS features
            ,IF(inc.id IS NOT NULL, inc.original_info, hst.original_info )  AS original_info
            ,IF(inc.id IS NOT NULL, inc.status, hst.status )  AS status
            ,IF(inc.id IS NOT NULL, inc.created_by, hst.created_by )  AS created_by
            ,IF(inc.id IS NOT NULL, inc.created_time, hst.created_time )  AS created_time
            ,IF(inc.id IS NOT NULL, inc.updated_by, hst.updated_by )  AS updated_by
            ,IF(inc.id IS NOT NULL, inc.updated_time, hst.updated_time )  AS updated_time
            ,IF(inc.id IS NOT NULL, inc.biz_type, hst.biz_type )  AS biz_type
            ,IF(inc.id IS NOT NULL, inc.provider, hst.provider )  AS provider
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name
            ,'{execution_date}'  AS ds

    FROM (select * from sahm_dwd.dwd_sa_pty_account_apply_iam_data_di where ds='{pre_execution_date}' ) hst 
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
    drop_sql = f"drop table if exists tmp_sahm_dwd.dwd_sa_pty_account_apply_iam_data_di"
    print(f'删除临时表的sql：\n{drop_sql}')
    spark.sql(drop_sql)
    # 创建临时表
    print(f'tmp_sql:\n{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = """INSERT OVERWRITE TABLE sahm_dwd.dwd_sa_pty_account_apply_iam_data_di  partition(ds) select * from tmp_sahm_dwd.dwd_sa_pty_account_apply_iam_data_di"""
    print("insert_sql:\n", insert_sql)
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()