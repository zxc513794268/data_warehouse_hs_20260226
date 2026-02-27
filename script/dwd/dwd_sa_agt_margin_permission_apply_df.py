#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sa_agt_margin_permission_apply_df.py
# 程序版本 : V1.00
# Date    : 2024-01-21 09:59:04.645273
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_hs_crm_margin_permission_apply_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sa_agt_margin_permission_apply_df"
    source_table = "sahm_ods.ods_hs_crm_margin_permission_apply_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    # --  每天增量数据
    inc_sql = f"""
        SELECT
            id,
            member_id,
            bss_account,
            fund_account,
            opt_type,
            margin_type,
            stock_margin_amount,
            cash_margin_amount,
            min_margin_amount,
            max_margin_amount,
            margin_apply_amount,
            fee_amount,
            vat_pay_method,
            vat_fee_amount,
            payment_method,
            apply_date,
            unsubscribe_fee_amount,
            unsubscribe_date,
            cert,
            flag_bit,
            flag_version,
            features,
            features_version,
            sign_date,
            margin_deadline,
            audit_by,
            audit_time,
            status,
            created_date,
            created_by,
            updated_date,
            updated_by,
            margin_contract_id,
            remark
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_crm' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'margin_permission_apply' AS source_eng_tab_name
             
        FROM  sahm_ods.ods_hs_crm_margin_permission_apply_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = """
    create  TABLE tmp_sahm_dwd.dwd_sa_agt_margin_permission_apply_df stored as parquet as
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.member_id, hst.member_id )  AS member_id
            ,IF(inc.id IS NOT NULL, inc.bss_account, hst.bss_account )  AS bss_account
            ,IF(inc.id IS NOT NULL, inc.fund_account, hst.fund_account )  AS fund_account
            ,IF(inc.id IS NOT NULL, inc.opt_type, hst.opt_type )  AS opt_type
            ,IF(inc.id IS NOT NULL, inc.margin_type, hst.margin_type )  AS margin_type
            ,IF(inc.id IS NOT NULL, inc.stock_margin_amount, hst.stock_margin_amount )  AS stock_margin_amount
            ,IF(inc.id IS NOT NULL, inc.cash_margin_amount, hst.cash_margin_amount )  AS cash_margin_amount
            ,IF(inc.id IS NOT NULL, inc.min_margin_amount, hst.min_margin_amount )  AS min_margin_amount
            ,IF(inc.id IS NOT NULL, inc.max_margin_amount, hst.max_margin_amount )  AS max_margin_amount
            ,IF(inc.id IS NOT NULL, inc.margin_apply_amount, hst.margin_apply_amount )  AS margin_apply_amount
            ,IF(inc.id IS NOT NULL, inc.fee_amount, hst.fee_amount )  AS fee_amount
            ,IF(inc.id IS NOT NULL, inc.vat_pay_method, hst.vat_pay_method )  AS vat_pay_method
            ,IF(inc.id IS NOT NULL, inc.vat_fee_amount, hst.vat_fee_amount )  AS vat_fee_amount
            ,IF(inc.id IS NOT NULL, inc.payment_method, hst.payment_method )  AS payment_method
            ,IF(inc.id IS NOT NULL, inc.apply_date, hst.apply_date )  AS apply_date
            ,IF(inc.id IS NOT NULL, inc.unsubscribe_fee_amount, hst.unsubscribe_fee_amount )  AS unsubscribe_fee_amount
            ,IF(inc.id IS NOT NULL, inc.unsubscribe_date, hst.unsubscribe_date )  AS unsubscribe_date
            ,IF(inc.id IS NOT NULL, inc.cert, hst.cert )  AS cert
            ,IF(inc.id IS NOT NULL, inc.flag_bit, hst.flag_bit )  AS flag_bit
            ,IF(inc.id IS NOT NULL, inc.flag_version, hst.flag_version )  AS flag_version
            ,IF(inc.id IS NOT NULL, inc.features, hst.features )  AS features
            ,IF(inc.id IS NOT NULL, inc.features_version, hst.features_version )  AS features_version
            ,IF(inc.id IS NOT NULL, inc.sign_date, hst.sign_date )  AS sign_date
            ,IF(inc.id IS NOT NULL, inc.margin_deadline, hst.margin_deadline )  AS margin_deadline
            ,IF(inc.id IS NOT NULL, inc.audit_by, hst.audit_by )  AS audit_by
            ,IF(inc.id IS NOT NULL, inc.audit_time, hst.audit_time )  AS audit_time
            ,IF(inc.id IS NOT NULL, inc.status, hst.status )  AS status
            ,IF(inc.id IS NOT NULL, inc.created_date, hst.created_date )  AS created_date
            ,IF(inc.id IS NOT NULL, inc.created_by, hst.created_by )  AS created_by
            ,IF(inc.id IS NOT NULL, inc.updated_date, hst.updated_date )  AS updated_date
            ,IF(inc.id IS NOT NULL, inc.updated_by, hst.updated_by )  AS updated_by
            ,IF(inc.id IS NOT NULL, inc.margin_contract_id, hst.margin_contract_id )  AS margin_contract_id
            ,IF(inc.id IS NOT NULL, inc.remark, hst.remark )  AS remark
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name

    FROM sahm_dwd.dwd_sa_agt_margin_permission_apply_df hst 
        FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    drop_sql = f'drop table if exists tmp_sahm_dwd.dwd_sa_agt_margin_permission_apply_df'
    print(f'删除临时表的sql\n:{drop_sql}')
    spark.sql(drop_sql)
    print(f'tmp_sql:{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = f""" insert overwrite table sahm_dwd.dwd_sa_agt_margin_permission_apply_df   select * from tmp_sahm_dwd.dwd_sa_agt_margin_permission_apply_df """
    print(f'写入dwd的sql：\n{insert_sql}')
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()