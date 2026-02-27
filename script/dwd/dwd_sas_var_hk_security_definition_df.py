#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_var_hk_security_definition_df.py
# 程序版本 : V1.00
# Date    : 2023-11-05 13:05:30.833053
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_hq_security_definition_df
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
    target_table = "sahm_dwd.dwd_sas_var_hk_security_definition_df"
    source_table = "sahm_ods.ods_ksa_hq_security_definition_df"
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
	INSERT OVERWRITE TABLE sahm_dwd.dwd_sas_var_hk_security_definition_df 
	SELECT
	    id,
            security_code,
            type,
            market_code,
            isin_code,
            instrument_type,
            security_sub_type,
            spread_table_code,
            security_short_name,
            currency_code,
            security_name_gccs,
            security_name_gb,
            lot_size,
            previous_closing_price,
            short_sell_flag,
            cas_flag,
            vcm_flag,
            ccass_flag,
            dummy_security_flag,
            test_security_flag,
            stamp_duty_flag,
            listing_date,
            delisting_date,
            free_text,
            efn_flag,
            accrued_interest,
            coupon_rate,
            conversion_ratio,
            strike_price,
            strike_price2,
            maturity_date,
            call_put_flag,
            style,
            warrant_type,
            call_price,
            no_underlying_securities,
            decimals_in_call_price,
            underlying_security_code,
            entitlement,
            underlying_security_weight,
            decimals_in_entitlement,
            no_warrants_per_entitlement,
            suspension_indicator,
            pos_flag,
            pos_lower_limit,
            pos_upper_limit,
            cn_spell,
            cn_spell_abbr,
            created_date,
            updated_date,
            common_name1,
            common_name2,
            valid_status
        ,CURRENT_TIMESTAMP as load_time
        ,'hs_hq' AS source_sys_ident
        ,'{ods_partition}' AS source_inst
        ,'security_definition' AS source_eng_tab_name
	     
	FROM  sahm_ods.ods_ksa_hq_security_definition_df 
	      
	WHERE ds='{ods_partition}' 
"""
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'ods写入dwdsql：\n{sql}')
    spark.sql(sql)


if __name__ == '__main__':
    main()