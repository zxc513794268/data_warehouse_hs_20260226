#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_agt_risk_margin_call_df.py
# 程序版本 : V1.00
# Date    : 2023-11-05 13:07:24.116091
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_control_risk_margin_call_df
# 变更日志 :
# **************************************************************************************************
from pyspark import StorageLevel
from pyspark.sql import SparkSession
import sys
import datetime


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sas_agt_risk_margin_call_df"
    source_table = "sahm_ods.ods_ksa_control_risk_margin_call_df"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    # 分区表初始化时，删除所有分区,spark SQL 只能一个一个分区删除
    if sync_type == 'init' and target_table.endswith('_di'):
        tb_partitions = spark.sql(f'show partitions {target_table}').collect()
        for tb_partition in tb_partitions:
            print(f'删除分区：{tb_partition.partition}')
            pt_date = tb_partition.partition.replace('ds=', '')
            spark.sql(f"alter table {target_table} drop if exists partition(ds='{pt_date}')")
    sql = f"""
	INSERT OVERWRITE TABLE sahm_dwd.dwd_sas_agt_risk_margin_call_df 
	SELECT
	    id,
            case when market='1' then 'K' when market='2' then 'P' when market='4' then 'TV' when market='8' then 'SA' else market end as exchange_type,
            occur_date,
            member_id,
            bss_account,
            fund_account,
            market,
            risk_level,
            risk_ratio,
            mta_amount,
            debit_balance,
            margin_limit,
            margin_call,
            init_margin,
            maintenance_margin,
            market_value,
            margin_value_per,
            net_balance,
            notify_time,
            take_action,
            member_response,
            remark,
            status,
            audit_status,
            last_audited_time,
            last_audited_by,
            features,
            features_version,
            flag_bit,
            flag_version,
            created_by,
            created_date,
            updated_by,
            updated_date
        ,CURRENT_TIMESTAMP as load_time
        ,'hs_risk_control' AS source_sys_ident
        ,'{ods_partition}' AS source_inst
        ,'risk_margin_call' AS source_eng_tab_name
	     
	FROM  sahm_ods.ods_ksa_control_risk_margin_call_df 
	      
	WHERE ds='{ods_partition}' 
"""
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'ods写入dwdsql：\n{sql}')
    spark.sql(sql)


if __name__ == '__main__':
    main()