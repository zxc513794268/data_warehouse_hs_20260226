#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_agt_member_money_withdraw_df.py
# 程序版本 : V1.00
# Date    : 2025-11-05 15:13:09.991631
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_money_member_money_withdraw_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sas_agt_member_money_withdraw_df"
    source_table = "sahm_ods.ods_ksa_money_member_money_withdraw_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    # --  每天增量数据
    inc_sql = f"""
        SELECT
            id,
            member_id,
            amount,
            currency,
            bss_account,
            fund_account,
            included_fee,
            account_name,
            bank_name,
            bank_name_ar,
            member_card_no,
            member_card_bic,
            broker_bank_no,
            broker_bank_name,
            status,
            remit_type,
            sell_channel,
            cert,
            flag_bit,
            flag_version,
            features,
            features_version,
            updated_by,
            updated_date,
            created_by,
            created_date,
            end_by,
            end_date,
            remark,
            business_date,
            node_code,
            bank_channel,
            member_bank_region,
            payment_status
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_crm_money' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'member_money_withdraw' AS source_eng_tab_name
             
        FROM  sahm_ods.ods_ksa_money_member_money_withdraw_di  as t1
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = """
    create  TABLE tmp_sahm_dwd.dwd_sas_agt_member_money_withdraw_df stored as parquet as
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.member_id, hst.member_id )  AS member_id
            ,IF(inc.id IS NOT NULL, inc.amount, hst.amount )  AS amount
            ,IF(inc.id IS NOT NULL, inc.currency, hst.currency )  AS currency
            ,IF(inc.id IS NOT NULL, inc.bss_account, hst.bss_account )  AS bss_account
            ,IF(inc.id IS NOT NULL, inc.fund_account, hst.fund_account )  AS fund_account
            ,IF(inc.id IS NOT NULL, inc.included_fee, hst.included_fee )  AS included_fee
            ,IF(inc.id IS NOT NULL, inc.account_name, hst.account_name )  AS account_name
            ,IF(inc.id IS NOT NULL, inc.bank_name, hst.bank_name )  AS bank_name
            ,IF(inc.id IS NOT NULL, inc.bank_name_ar, hst.bank_name_ar )  AS bank_name_ar
            ,IF(inc.id IS NOT NULL, inc.member_card_no, hst.member_card_no )  AS member_card_no
            ,IF(inc.id IS NOT NULL, inc.member_card_bic, hst.member_card_bic )  AS member_card_bic
            ,IF(inc.id IS NOT NULL, inc.broker_bank_no, hst.broker_bank_no )  AS broker_bank_no
            ,IF(inc.id IS NOT NULL, inc.broker_bank_name, hst.broker_bank_name )  AS broker_bank_name
            ,IF(inc.id IS NOT NULL, inc.status, hst.status )  AS status
            ,IF(inc.id IS NOT NULL, inc.remit_type, hst.remit_type )  AS remit_type
            ,IF(inc.id IS NOT NULL, inc.sell_channel, hst.sell_channel )  AS sell_channel
            ,IF(inc.id IS NOT NULL, inc.cert, hst.cert )  AS cert
            ,IF(inc.id IS NOT NULL, inc.flag_bit, hst.flag_bit )  AS flag_bit
            ,IF(inc.id IS NOT NULL, inc.flag_version, hst.flag_version )  AS flag_version
            ,IF(inc.id IS NOT NULL, inc.features, hst.features )  AS features
            ,IF(inc.id IS NOT NULL, inc.features_version, hst.features_version )  AS features_version
            ,IF(inc.id IS NOT NULL, inc.updated_by, hst.updated_by )  AS updated_by
            ,IF(inc.id IS NOT NULL, inc.updated_date, hst.updated_date )  AS updated_date
            ,IF(inc.id IS NOT NULL, inc.created_by, hst.created_by )  AS created_by
            ,IF(inc.id IS NOT NULL, inc.created_date, hst.created_date )  AS created_date
            ,IF(inc.id IS NOT NULL, inc.end_by, hst.end_by )  AS end_by
            ,IF(inc.id IS NOT NULL, inc.end_date, hst.end_date )  AS end_date
            ,IF(inc.id IS NOT NULL, inc.remark, hst.remark )  AS remark
            ,IF(inc.id IS NOT NULL, inc.business_date, hst.business_date )  AS business_date
            ,IF(inc.id IS NOT NULL, inc.node_code, hst.node_code )  AS node_code
            ,IF(inc.id IS NOT NULL, inc.bank_channel, hst.bank_channel )  AS bank_channel
            ,IF(inc.id IS NOT NULL, inc.member_bank_region, hst.member_bank_region )  AS member_bank_region
            ,IF(inc.id IS NOT NULL, inc.payment_status, hst.payment_status )  AS payment_status
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name

    FROM sahm_dwd.dwd_sas_agt_member_money_withdraw_df hst 
        FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    drop_sql = f'drop table if exists tmp_sahm_dwd.dwd_sas_agt_member_money_withdraw_df'
    print(f'删除临时表的sql\n:{drop_sql}')
    spark.sql(drop_sql)
    print(f'tmp_sql:{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = f""" insert overwrite table sahm_dwd.dwd_sas_agt_member_money_withdraw_df   select * from tmp_sahm_dwd.dwd_sas_agt_member_money_withdraw_df """
    print(f'写入dwd的sql：\n{insert_sql}')
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()