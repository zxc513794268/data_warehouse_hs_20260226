#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_agt_account_apply_data_df.py
# 程序版本 : V1.00
# Date    : 2025-08-19 06:30:10.571638
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_kh_account_apply_data_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sas_agt_account_apply_data_df"
    source_table = "sahm_ods.ods_ksa_kh_account_apply_data_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    # --  每天增量数据
    inc_sql = f"""
        SELECT
            id,
            case when market_type='1' then 'K' when market_type='2' then 'P' when market_type='4' then 'TV' when market_type='8' then 'SA' else market_type end as exchange_type,
            apply_id,
            member_id,
            hs_no,
            market_type,
            sub_market_type,
            id_kind,
            id_no,
            name,
            name_en,
            mobile_area_code,
            mobile,
            email,
            nationality_code,
            gender,
            birth_date,
            status,
            features,
            features_version,
            created_by,
            created_time,
            updated_by,
            updated_time
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_kh' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'account_apply_data' AS source_eng_tab_name
             
        FROM  sahm_ods.ods_ksa_kh_account_apply_data_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = """
    create  TABLE tmp_sahm_dwd.dwd_sas_agt_account_apply_data_df stored as parquet as
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.EXCHANGE_TYPE, hst.EXCHANGE_TYPE )  AS EXCHANGE_TYPE
            ,IF(inc.id IS NOT NULL, inc.apply_id, hst.apply_id )  AS apply_id
            ,IF(inc.id IS NOT NULL, inc.member_id, hst.member_id )  AS member_id
            ,IF(inc.id IS NOT NULL, inc.hs_no, hst.hs_no )  AS hs_no
            ,IF(inc.id IS NOT NULL, inc.market_type, hst.market_type )  AS market_type
            ,IF(inc.id IS NOT NULL, inc.sub_market_type, hst.sub_market_type )  AS sub_market_type
            ,IF(inc.id IS NOT NULL, inc.id_kind, hst.id_kind )  AS id_kind
            ,IF(inc.id IS NOT NULL, inc.id_no, hst.id_no )  AS id_no
            ,IF(inc.id IS NOT NULL, inc.name, hst.name )  AS name
            ,IF(inc.id IS NOT NULL, inc.name_en, hst.name_en )  AS name_en
            ,IF(inc.id IS NOT NULL, inc.mobile_area_code, hst.mobile_area_code )  AS mobile_area_code
            ,IF(inc.id IS NOT NULL, inc.mobile, hst.mobile )  AS mobile
            ,IF(inc.id IS NOT NULL, inc.email, hst.email )  AS email
            ,IF(inc.id IS NOT NULL, inc.nationality_code, hst.nationality_code )  AS nationality_code
            ,IF(inc.id IS NOT NULL, inc.gender, hst.gender )  AS gender
            ,IF(inc.id IS NOT NULL, inc.birth_date, hst.birth_date )  AS birth_date
            ,IF(inc.id IS NOT NULL, inc.status, hst.status )  AS status
            ,IF(inc.id IS NOT NULL, inc.features, hst.features )  AS features
            ,IF(inc.id IS NOT NULL, inc.features_version, hst.features_version )  AS features_version
            ,IF(inc.id IS NOT NULL, inc.created_by, hst.created_by )  AS created_by
            ,IF(inc.id IS NOT NULL, inc.created_time, hst.created_time )  AS created_time
            ,IF(inc.id IS NOT NULL, inc.updated_by, hst.updated_by )  AS updated_by
            ,IF(inc.id IS NOT NULL, inc.updated_time, hst.updated_time )  AS updated_time
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name

    FROM sahm_dwd.dwd_sas_agt_account_apply_data_df hst 
        FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    drop_sql = f'drop table if exists tmp_sahm_dwd.dwd_sas_agt_account_apply_data_df'
    print(f'删除临时表的sql\n:{drop_sql}')
    spark.sql(drop_sql)
    print(f'tmp_sql:{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = f""" insert overwrite table sahm_dwd.dwd_sas_agt_account_apply_data_df   select * from tmp_sahm_dwd.dwd_sas_agt_account_apply_data_df """
    print(f'写入dwd的sql：\n{insert_sql}')
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()