#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称 : dwd_sa_agt_account_apply_bank_info_di.py
# 程序版本 : V1.00
# Date    : 2024-01-04 12:50:38.583712
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_hs_hk_account_apply_bank_info_di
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
    target_table = "sahm_dwd.dwd_sa_agt_account_apply_bank_info_di"
    source_table = "sahm_ods.ods_hs_hk_account_apply_bank_info_di"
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
            bank_info_id,
            bank_name,
            branch_name,
            currency,
            acount_name,
            acount_no,
            created_by,
            created_time,
            updated_by,
            updated_time,
            bic_code
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_kh' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'account_apply_bank_info' AS source_eng_tab_name
            ,'{execution_date}' as ds 
        FROM  sahm_ods.ods_hs_hk_account_apply_bank_info_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = f"""
    create table  tmp_sahm_dwd.dwd_sa_agt_account_apply_bank_info_di stored as parquet as 
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.apply_id, hst.apply_id )  AS apply_id
            ,IF(inc.id IS NOT NULL, inc.member_id, hst.member_id )  AS member_id
            ,IF(inc.id IS NOT NULL, inc.bank_info_id, hst.bank_info_id )  AS bank_info_id
            ,IF(inc.id IS NOT NULL, inc.bank_name, hst.bank_name )  AS bank_name
            ,IF(inc.id IS NOT NULL, inc.branch_name, hst.branch_name )  AS branch_name
            ,IF(inc.id IS NOT NULL, inc.currency, hst.currency )  AS currency
            ,IF(inc.id IS NOT NULL, inc.acount_name, hst.acount_name )  AS acount_name
            ,IF(inc.id IS NOT NULL, inc.acount_no, hst.acount_no )  AS acount_no
            ,IF(inc.id IS NOT NULL, inc.created_by, hst.created_by )  AS created_by
            ,IF(inc.id IS NOT NULL, inc.created_time, hst.created_time )  AS created_time
            ,IF(inc.id IS NOT NULL, inc.updated_by, hst.updated_by )  AS updated_by
            ,IF(inc.id IS NOT NULL, inc.updated_time, hst.updated_time )  AS updated_time
            ,IF(inc.id IS NOT NULL, inc.bic_code, hst.bic_code )  AS bic_code
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name
            ,'{execution_date}'  AS ds

    FROM (select * from sahm_dwd.dwd_sa_agt_account_apply_bank_info_di where ds='{pre_execution_date}' ) hst 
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
    drop_sql = f"drop table if exists tmp_sahm_dwd.dwd_sa_agt_account_apply_bank_info_di"
    print(f'删除临时表的sql：\n{drop_sql}')
    spark.sql(drop_sql)
    # 创建临时表
    print(f'tmp_sql:\n{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = """INSERT OVERWRITE TABLE sahm_dwd.dwd_sa_agt_account_apply_bank_info_di  partition(ds) select * from tmp_sahm_dwd.dwd_sa_agt_account_apply_bank_info_di"""
    print("insert_sql:\n", insert_sql)
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()