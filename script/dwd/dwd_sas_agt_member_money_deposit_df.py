#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_agt_member_money_deposit_df.py
# 程序版本 : V1.00
# Date    : 2025-09-04 09:23:45.545997
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_money_member_money_deposit_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sas_agt_member_money_deposit_df"
    source_table = "sahm_ods.ods_ksa_money_member_money_deposit_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    # --  每天增量数据
    inc_sql = f"""
        SELECT
            id,
            member_id,
            amount,
            actual_amount,
            currency,
            fund_account,
            sub_account_no,
            sub_account_name,
            charge_type,
            receiver_bank_account,
            receiver_bank_name,
            receiver_bank_code,
            receiver_bank_id,
            status,
            sell_channel,
            flag_bit,
            flag_version,
            features,
            features_version,
            business_date,
            updated_by,
            created_date,
            created_by,
            updated_date,
            end_by,
            end_date,
            actual_complete_time,
            actual_complete_by,
            bss_money_charge_id,
            arrival_record_id,
            arrival_date,
            debit_bank_account,
            debit_account_name,
            debit_bank_region_code,
            debit_bank_bic,
            node_code,
            arrival_cert,
            remark,
            step_status,
            order_no,
            arrival_business_no
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_crm_money' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'member_money_deposit' AS source_eng_tab_name
             
        FROM  sahm_ods.ods_ksa_money_member_money_deposit_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = """
    create  TABLE tmp_sahm_dwd.dwd_sas_agt_member_money_deposit_df stored as parquet as
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.member_id, hst.member_id )  AS member_id
            ,IF(inc.id IS NOT NULL, inc.amount, hst.amount )  AS amount
            ,IF(inc.id IS NOT NULL, inc.actual_amount, hst.actual_amount )  AS actual_amount
            ,IF(inc.id IS NOT NULL, inc.currency, hst.currency )  AS currency
            ,IF(inc.id IS NOT NULL, inc.fund_account, hst.fund_account )  AS fund_account
            ,IF(inc.id IS NOT NULL, inc.sub_account_no, hst.sub_account_no )  AS sub_account_no
            ,IF(inc.id IS NOT NULL, inc.sub_account_name, hst.sub_account_name )  AS sub_account_name
            ,IF(inc.id IS NOT NULL, inc.charge_type, hst.charge_type )  AS charge_type
            ,IF(inc.id IS NOT NULL, inc.receiver_bank_account, hst.receiver_bank_account )  AS receiver_bank_account
            ,IF(inc.id IS NOT NULL, inc.receiver_bank_name, hst.receiver_bank_name )  AS receiver_bank_name
            ,IF(inc.id IS NOT NULL, inc.receiver_bank_code, hst.receiver_bank_code )  AS receiver_bank_code
            ,IF(inc.id IS NOT NULL, inc.receiver_bank_id, hst.receiver_bank_id )  AS receiver_bank_id
            ,IF(inc.id IS NOT NULL, inc.status, hst.status )  AS status
            ,IF(inc.id IS NOT NULL, inc.sell_channel, hst.sell_channel )  AS sell_channel
            ,IF(inc.id IS NOT NULL, inc.flag_bit, hst.flag_bit )  AS flag_bit
            ,IF(inc.id IS NOT NULL, inc.flag_version, hst.flag_version )  AS flag_version
            ,IF(inc.id IS NOT NULL, inc.features, hst.features )  AS features
            ,IF(inc.id IS NOT NULL, inc.features_version, hst.features_version )  AS features_version
            ,IF(inc.id IS NOT NULL, inc.business_date, hst.business_date )  AS business_date
            ,IF(inc.id IS NOT NULL, inc.updated_by, hst.updated_by )  AS updated_by
            ,IF(inc.id IS NOT NULL, inc.created_date, hst.created_date )  AS created_date
            ,IF(inc.id IS NOT NULL, inc.created_by, hst.created_by )  AS created_by
            ,IF(inc.id IS NOT NULL, inc.updated_date, hst.updated_date )  AS updated_date
            ,IF(inc.id IS NOT NULL, inc.end_by, hst.end_by )  AS end_by
            ,IF(inc.id IS NOT NULL, inc.end_date, hst.end_date )  AS end_date
            ,IF(inc.id IS NOT NULL, inc.actual_complete_time, hst.actual_complete_time )  AS actual_complete_time
            ,IF(inc.id IS NOT NULL, inc.actual_complete_by, hst.actual_complete_by )  AS actual_complete_by
            ,IF(inc.id IS NOT NULL, inc.bss_money_charge_id, hst.bss_money_charge_id )  AS bss_money_charge_id
            ,IF(inc.id IS NOT NULL, inc.arrival_record_id, hst.arrival_record_id )  AS arrival_record_id
            ,IF(inc.id IS NOT NULL, inc.arrival_date, hst.arrival_date )  AS arrival_date
            ,IF(inc.id IS NOT NULL, inc.debit_bank_account, hst.debit_bank_account )  AS debit_bank_account
            ,IF(inc.id IS NOT NULL, inc.debit_account_name, hst.debit_account_name )  AS debit_account_name
            ,IF(inc.id IS NOT NULL, inc.debit_bank_region_code, hst.debit_bank_region_code )  AS debit_bank_region_code
            ,IF(inc.id IS NOT NULL, inc.debit_bank_bic, hst.debit_bank_bic )  AS debit_bank_bic
            ,IF(inc.id IS NOT NULL, inc.node_code, hst.node_code )  AS node_code
            ,IF(inc.id IS NOT NULL, inc.arrival_cert, hst.arrival_cert )  AS arrival_cert
            ,IF(inc.id IS NOT NULL, inc.remark, hst.remark )  AS remark
            ,IF(inc.id IS NOT NULL, inc.step_status, hst.step_status )  AS step_status
            ,IF(inc.id IS NOT NULL, inc.order_no, hst.order_no )  AS order_no
            ,IF(inc.id IS NOT NULL, inc.arrival_business_no, hst.arrival_business_no )  AS arrival_business_no
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name

    FROM sahm_dwd.dwd_sas_agt_member_money_deposit_df hst 
        FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    drop_sql = f'drop table if exists tmp_sahm_dwd.dwd_sas_agt_member_money_deposit_df'
    print(f'删除临时表的sql\n:{drop_sql}')
    spark.sql(drop_sql)
    print(f'tmp_sql:{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = f""" insert overwrite table sahm_dwd.dwd_sas_agt_member_money_deposit_df   select * from tmp_sahm_dwd.dwd_sas_agt_member_money_deposit_df """
    print(f'写入dwd的sql：\n{insert_sql}')
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()