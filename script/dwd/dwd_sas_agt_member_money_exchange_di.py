#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_agt_member_money_exchange_di.py
# 程序版本 : V1.00
# Date    : 2025-09-11 10:53:42.768467
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_crm_money_member_money_exchange_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sas_agt_member_money_exchange_di"
    source_table = "sahm_ods.ods_ksa_crm_money_member_money_exchange_di"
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
            member_id,
            fund_account,
            currency,
            amount,
            target_fund_account,
            target_currency,
            target_amount,
            apply_rate,
            real_amount,
            real_rate,
            exchange_time,
            remark,
            sell_client,
            sell_channel,
            status,
            cert,
            exchange_type,
            exchange_bank_rate,
            exchange_bank_type,
            target_bank_type,
            online_exchange_time,
            real_rate_markup,
            remittance_info_id,
            broker_bank_account,
            target_broker_bank_account,
            bss_exchange_id,
            business_date,
            apply_source,
            source_id,
            features,
            flag_bit,
            flag_version,
            created_by,
            created_date,
            updated_by,
            updated_date,
            node_code
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_crm_money' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'member_money_exchange' AS source_eng_tab_name
            ,date_format(created_date,'yyyy-MM-dd') as ds 
        FROM  sahm_ods.ods_ksa_crm_money_member_money_exchange_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    insert_sql = """
    INSERT OVERWRITE TABLE sahm_dwd.dwd_sas_agt_member_money_exchange_di PARTITION (ds)
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.member_id, hst.member_id )  AS member_id
            ,IF(inc.id IS NOT NULL, inc.fund_account, hst.fund_account )  AS fund_account
            ,IF(inc.id IS NOT NULL, inc.currency, hst.currency )  AS currency
            ,IF(inc.id IS NOT NULL, inc.amount, hst.amount )  AS amount
            ,IF(inc.id IS NOT NULL, inc.target_fund_account, hst.target_fund_account )  AS target_fund_account
            ,IF(inc.id IS NOT NULL, inc.target_currency, hst.target_currency )  AS target_currency
            ,IF(inc.id IS NOT NULL, inc.target_amount, hst.target_amount )  AS target_amount
            ,IF(inc.id IS NOT NULL, inc.apply_rate, hst.apply_rate )  AS apply_rate
            ,IF(inc.id IS NOT NULL, inc.real_amount, hst.real_amount )  AS real_amount
            ,IF(inc.id IS NOT NULL, inc.real_rate, hst.real_rate )  AS real_rate
            ,IF(inc.id IS NOT NULL, inc.exchange_time, hst.exchange_time )  AS exchange_time
            ,IF(inc.id IS NOT NULL, inc.remark, hst.remark )  AS remark
            ,IF(inc.id IS NOT NULL, inc.sell_client, hst.sell_client )  AS sell_client
            ,IF(inc.id IS NOT NULL, inc.sell_channel, hst.sell_channel )  AS sell_channel
            ,IF(inc.id IS NOT NULL, inc.status, hst.status )  AS status
            ,IF(inc.id IS NOT NULL, inc.cert, hst.cert )  AS cert
            ,IF(inc.id IS NOT NULL, inc.exchange_type, hst.exchange_type )  AS exchange_type
            ,IF(inc.id IS NOT NULL, inc.exchange_bank_rate, hst.exchange_bank_rate )  AS exchange_bank_rate
            ,IF(inc.id IS NOT NULL, inc.exchange_bank_type, hst.exchange_bank_type )  AS exchange_bank_type
            ,IF(inc.id IS NOT NULL, inc.target_bank_type, hst.target_bank_type )  AS target_bank_type
            ,IF(inc.id IS NOT NULL, inc.online_exchange_time, hst.online_exchange_time )  AS online_exchange_time
            ,IF(inc.id IS NOT NULL, inc.real_rate_markup, hst.real_rate_markup )  AS real_rate_markup
            ,IF(inc.id IS NOT NULL, inc.remittance_info_id, hst.remittance_info_id )  AS remittance_info_id
            ,IF(inc.id IS NOT NULL, inc.broker_bank_account, hst.broker_bank_account )  AS broker_bank_account
            ,IF(inc.id IS NOT NULL, inc.target_broker_bank_account, hst.target_broker_bank_account )  AS target_broker_bank_account
            ,IF(inc.id IS NOT NULL, inc.bss_exchange_id, hst.bss_exchange_id )  AS bss_exchange_id
            ,IF(inc.id IS NOT NULL, inc.business_date, hst.business_date )  AS business_date
            ,IF(inc.id IS NOT NULL, inc.apply_source, hst.apply_source )  AS apply_source
            ,IF(inc.id IS NOT NULL, inc.source_id, hst.source_id )  AS source_id
            ,IF(inc.id IS NOT NULL, inc.features, hst.features )  AS features
            ,IF(inc.id IS NOT NULL, inc.flag_bit, hst.flag_bit )  AS flag_bit
            ,IF(inc.id IS NOT NULL, inc.flag_version, hst.flag_version )  AS flag_version
            ,IF(inc.id IS NOT NULL, inc.created_by, hst.created_by )  AS created_by
            ,IF(inc.id IS NOT NULL, inc.created_date, hst.created_date )  AS created_date
            ,IF(inc.id IS NOT NULL, inc.updated_by, hst.updated_by )  AS updated_by
            ,IF(inc.id IS NOT NULL, inc.updated_date, hst.updated_date )  AS updated_date
            ,IF(inc.id IS NOT NULL, inc.node_code, hst.node_code )  AS node_code
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name
            ,IF(inc.id IS NOT NULL, inc.ds, hst.ds )  AS ds

    FROM (SELECT t1.*
          FROM  sahm_dwd.dwd_sas_agt_member_money_exchange_di t1 join (select ds from tmp_inc group by ds) t2 on t1.ds=t2.ds
        ) hst
             FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    print(f'写入dwd的sql：\n{insert_sql}')
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()