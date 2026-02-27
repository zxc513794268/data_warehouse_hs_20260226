#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_agt_broker_bank_arrival_record_df.py
# 程序版本 : V1.00
# Date    : 2025-08-19 06:29:48.430389
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_money_broker_bank_arrival_record_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sas_agt_broker_bank_arrival_record_df"
    source_table = "sahm_ods.ods_ksa_money_broker_bank_arrival_record_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    # --  每天增量数据
    inc_sql = f"""
        SELECT
            id,
            business_no,
            bank_ref_no,
            amount,
            currency,
            debit_bank_region_code,
            debit_bank_bic,
            debit_bank_name,
            debit_bank_account,
            debit_account_name,
            beneficiary_bank_account,
            beneficiary_account_name,
            beneficiary_bank_bic,
            member_id,
            sub_bank_account,
            sub_account_name,
            notify_info,
            status,
            matched_flag,
            flag_bit,
            flag_version,
            arrival_remark,
            arrival_date,
            match_remark,
            features,
            features_version,
            matched_by,
            matched_date,
            created_by,
            created_date,
            updated_by,
            updated_date,
            business_date,
            remark,
            funds_direction,
            charge_type
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_crm_money' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'broker_bank_arrival_record' AS source_eng_tab_name
             
        FROM  sahm_ods.ods_ksa_money_broker_bank_arrival_record_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = """
    create  TABLE tmp_sahm_dwd.dwd_sas_agt_broker_bank_arrival_record_df stored as parquet as
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.business_no, hst.business_no )  AS business_no
            ,IF(inc.id IS NOT NULL, inc.bank_ref_no, hst.bank_ref_no )  AS bank_ref_no
            ,IF(inc.id IS NOT NULL, inc.amount, hst.amount )  AS amount
            ,IF(inc.id IS NOT NULL, inc.currency, hst.currency )  AS currency
            ,IF(inc.id IS NOT NULL, inc.debit_bank_region_code, hst.debit_bank_region_code )  AS debit_bank_region_code
            ,IF(inc.id IS NOT NULL, inc.debit_bank_bic, hst.debit_bank_bic )  AS debit_bank_bic
            ,IF(inc.id IS NOT NULL, inc.debit_bank_name, hst.debit_bank_name )  AS debit_bank_name
            ,IF(inc.id IS NOT NULL, inc.debit_bank_account, hst.debit_bank_account )  AS debit_bank_account
            ,IF(inc.id IS NOT NULL, inc.debit_account_name, hst.debit_account_name )  AS debit_account_name
            ,IF(inc.id IS NOT NULL, inc.beneficiary_bank_account, hst.beneficiary_bank_account )  AS beneficiary_bank_account
            ,IF(inc.id IS NOT NULL, inc.beneficiary_account_name, hst.beneficiary_account_name )  AS beneficiary_account_name
            ,IF(inc.id IS NOT NULL, inc.beneficiary_bank_bic, hst.beneficiary_bank_bic )  AS beneficiary_bank_bic
            ,IF(inc.id IS NOT NULL, inc.member_id, hst.member_id )  AS member_id
            ,IF(inc.id IS NOT NULL, inc.sub_bank_account, hst.sub_bank_account )  AS sub_bank_account
            ,IF(inc.id IS NOT NULL, inc.sub_account_name, hst.sub_account_name )  AS sub_account_name
            ,IF(inc.id IS NOT NULL, inc.notify_info, hst.notify_info )  AS notify_info
            ,IF(inc.id IS NOT NULL, inc.status, hst.status )  AS status
            ,IF(inc.id IS NOT NULL, inc.matched_flag, hst.matched_flag )  AS matched_flag
            ,IF(inc.id IS NOT NULL, inc.flag_bit, hst.flag_bit )  AS flag_bit
            ,IF(inc.id IS NOT NULL, inc.flag_version, hst.flag_version )  AS flag_version
            ,IF(inc.id IS NOT NULL, inc.arrival_remark, hst.arrival_remark )  AS arrival_remark
            ,IF(inc.id IS NOT NULL, inc.arrival_date, hst.arrival_date )  AS arrival_date
            ,IF(inc.id IS NOT NULL, inc.match_remark, hst.match_remark )  AS match_remark
            ,IF(inc.id IS NOT NULL, inc.features, hst.features )  AS features
            ,IF(inc.id IS NOT NULL, inc.features_version, hst.features_version )  AS features_version
            ,IF(inc.id IS NOT NULL, inc.matched_by, hst.matched_by )  AS matched_by
            ,IF(inc.id IS NOT NULL, inc.matched_date, hst.matched_date )  AS matched_date
            ,IF(inc.id IS NOT NULL, inc.created_by, hst.created_by )  AS created_by
            ,IF(inc.id IS NOT NULL, inc.created_date, hst.created_date )  AS created_date
            ,IF(inc.id IS NOT NULL, inc.updated_by, hst.updated_by )  AS updated_by
            ,IF(inc.id IS NOT NULL, inc.updated_date, hst.updated_date )  AS updated_date
            ,IF(inc.id IS NOT NULL, inc.business_date, hst.business_date )  AS business_date
            ,IF(inc.id IS NOT NULL, inc.remark, hst.remark )  AS remark
            ,IF(inc.id IS NOT NULL, inc.funds_direction, hst.funds_direction )  AS funds_direction
            ,IF(inc.id IS NOT NULL, inc.charge_type, hst.charge_type )  AS charge_type
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name

    FROM sahm_dwd.dwd_sas_agt_broker_bank_arrival_record_df hst 
        FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    drop_sql = f'drop table if exists tmp_sahm_dwd.dwd_sas_agt_broker_bank_arrival_record_df'
    print(f'删除临时表的sql\n:{drop_sql}')
    spark.sql(drop_sql)
    print(f'tmp_sql:{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = f""" insert overwrite table sahm_dwd.dwd_sas_agt_broker_bank_arrival_record_df   select * from tmp_sahm_dwd.dwd_sas_agt_broker_bank_arrival_record_df """
    print(f'写入dwd的sql：\n{insert_sql}')
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()