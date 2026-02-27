#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_trd_member_optional_stock_df.py
# 程序版本 : V1.00
# Date    : 2024-12-03 13:19:21.030112
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_userinfo_member_optional_stock_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sas_trd_member_optional_stock_df"
    source_table = "sahm_ods.ods_ksa_userinfo_member_optional_stock_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    # --  每天增量数据
    inc_sql = f"""
        SELECT
            id,
            split(stock_code, '\\\\.')[0] security_code,
            split(stock_code, '\\\\.')[1] exchange_type,
            member_id,
            stock_code,
            stock_name,
            stock_price,
            order_num,
            updated_date,
            created_date,
            data_type,
            group_id,
            optional_date,
            deleted
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_userinfo' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'member_optional_stock' AS source_eng_tab_name
             
        FROM  sahm_ods.ods_ksa_userinfo_member_optional_stock_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = """
    create  TABLE tmp_sahm_dwd.dwd_sas_trd_member_optional_stock_df stored as parquet as
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.security_code, hst.security_code )  AS security_code
            ,IF(inc.id IS NOT NULL, inc.exchange_type, hst.exchange_type )  AS exchange_type
            ,IF(inc.id IS NOT NULL, inc.member_id, hst.member_id )  AS member_id
            ,IF(inc.id IS NOT NULL, inc.stock_code, hst.stock_code )  AS stock_code
            ,IF(inc.id IS NOT NULL, inc.stock_name, hst.stock_name )  AS stock_name
            ,IF(inc.id IS NOT NULL, inc.stock_price, hst.stock_price )  AS stock_price
            ,IF(inc.id IS NOT NULL, inc.order_num, hst.order_num )  AS order_num
            ,IF(inc.id IS NOT NULL, inc.updated_date, hst.updated_date )  AS updated_date
            ,IF(inc.id IS NOT NULL, inc.created_date, hst.created_date )  AS created_date
            ,IF(inc.id IS NOT NULL, inc.data_type, hst.data_type )  AS data_type
            ,IF(inc.id IS NOT NULL, inc.group_id, hst.group_id )  AS group_id
            ,IF(inc.id IS NOT NULL, inc.optional_date, hst.optional_date )  AS optional_date
            ,IF(inc.id IS NOT NULL, inc.deleted, hst.deleted )  AS deleted
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name

    FROM sahm_dwd.dwd_sas_trd_member_optional_stock_df hst 
        FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    drop_sql = f'drop table if exists tmp_sahm_dwd.dwd_sas_trd_member_optional_stock_df'
    print(f'删除临时表的sql\n:{drop_sql}')
    spark.sql(drop_sql)
    print(f'tmp_sql:{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = f""" insert overwrite table sahm_dwd.dwd_sas_trd_member_optional_stock_df   select * from tmp_sahm_dwd.dwd_sas_trd_member_optional_stock_df """
    print(f'写入dwd的sql：\n{insert_sql}')
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()