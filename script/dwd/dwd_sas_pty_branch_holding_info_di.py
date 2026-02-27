#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称 : dwd_sas_pty_branch_holding_info_di.py
# 程序版本 : V1.00
# Date    : 2023-12-25 10:50:46.395112
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_broker_branch_holding_info_di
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
    target_table = "sahm_dwd.dwd_sas_pty_branch_holding_info_di"
    source_table = "sahm_ods.ods_ksa_broker_branch_holding_info_di"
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
            ID,
            NAME,
            CUSTODIAN_ID,
            CUSTODIAN_NAME,
            MARGIN_FLAG,
            MONEY_FLAG,
            SECURITY_FLAG,
            CURRENCY,
            ATTENTION,
            DETAIL,
            REMARK,
            CTM_CUSTODIAN_ID,
            CTM_BRANCH_ID,
            STATUS,
            VERIFY_MD5,
            FLAG_BIT,
            FEATURES,
            CREATE_TIME,
            UPDATE_TIME,
            CODE,
            EXTERNAL_NUM
            ,CURRENT_TIMESTAMP as load_time
            ,'{db_var}' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'BRANCH_HOLDING_INFO' AS source_eng_tab_name
            ,'{execution_date}' as ds 
        FROM  sahm_ods.ods_ksa_broker_branch_holding_info_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = f"""
    create table  tmp_sahm_dwd.dwd_sas_pty_branch_holding_info_di stored as parquet as 
    SELECT  IF(inc.ID IS NOT NULL, inc.ID, hst.ID)   AS id
            ,IF(inc.id IS NOT NULL, inc.NAME, hst.NAME )  AS NAME
            ,IF(inc.id IS NOT NULL, inc.CUSTODIAN_ID, hst.CUSTODIAN_ID )  AS CUSTODIAN_ID
            ,IF(inc.id IS NOT NULL, inc.CUSTODIAN_NAME, hst.CUSTODIAN_NAME )  AS CUSTODIAN_NAME
            ,IF(inc.id IS NOT NULL, inc.MARGIN_FLAG, hst.MARGIN_FLAG )  AS MARGIN_FLAG
            ,IF(inc.id IS NOT NULL, inc.MONEY_FLAG, hst.MONEY_FLAG )  AS MONEY_FLAG
            ,IF(inc.id IS NOT NULL, inc.SECURITY_FLAG, hst.SECURITY_FLAG )  AS SECURITY_FLAG
            ,IF(inc.id IS NOT NULL, inc.CURRENCY, hst.CURRENCY )  AS CURRENCY
            ,IF(inc.id IS NOT NULL, inc.ATTENTION, hst.ATTENTION )  AS ATTENTION
            ,IF(inc.id IS NOT NULL, inc.DETAIL, hst.DETAIL )  AS DETAIL
            ,IF(inc.id IS NOT NULL, inc.REMARK, hst.REMARK )  AS REMARK
            ,IF(inc.id IS NOT NULL, inc.CTM_CUSTODIAN_ID, hst.CTM_CUSTODIAN_ID )  AS CTM_CUSTODIAN_ID
            ,IF(inc.id IS NOT NULL, inc.CTM_BRANCH_ID, hst.CTM_BRANCH_ID )  AS CTM_BRANCH_ID
            ,IF(inc.id IS NOT NULL, inc.STATUS, hst.STATUS )  AS STATUS
            ,IF(inc.id IS NOT NULL, inc.VERIFY_MD5, hst.VERIFY_MD5 )  AS VERIFY_MD5
            ,IF(inc.id IS NOT NULL, inc.FLAG_BIT, hst.FLAG_BIT )  AS FLAG_BIT
            ,IF(inc.id IS NOT NULL, inc.FEATURES, hst.FEATURES )  AS FEATURES
            ,IF(inc.id IS NOT NULL, inc.CREATE_TIME, hst.CREATE_TIME )  AS CREATE_TIME
            ,IF(inc.id IS NOT NULL, inc.UPDATE_TIME, hst.UPDATE_TIME )  AS UPDATE_TIME
            ,IF(inc.id IS NOT NULL, inc.CODE, hst.CODE )  AS CODE
            ,IF(inc.id IS NOT NULL, inc.EXTERNAL_NUM, hst.EXTERNAL_NUM )  AS EXTERNAL_NUM
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name
            ,'{execution_date}'  AS ds

    FROM (select * from sahm_dwd.dwd_sas_pty_branch_holding_info_di where ds='{pre_execution_date}' ) hst 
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
    drop_sql = f"drop table if exists tmp_sahm_dwd.dwd_sas_pty_branch_holding_info_di"
    print(f'删除临时表的sql：\n{drop_sql}')
    spark.sql(drop_sql)
    # 创建临时表
    print(f'tmp_sql:\n{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = """INSERT OVERWRITE TABLE sahm_dwd.dwd_sas_pty_branch_holding_info_di  partition(ds) select * from tmp_sahm_dwd.dwd_sas_pty_branch_holding_info_di"""
    print("insert_sql:\n", insert_sql)
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()