#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_agt_quote_statement_data_df.py
# 程序版本 : V1.00
# Date    : 2024-12-03 13:15:48.553719
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_permission_quote_statement_data_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sas_agt_quote_statement_data_df"
    source_table = "sahm_ods.ods_ksa_permission_quote_statement_data_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    # --  每天增量数据
    inc_sql = f"""
        SELECT
            id,
            member_id,
            type,
            status,
            ac_type,
            ac_sub_type,
            name,
            country_code,
            employer_country_code,
            mobile_code,
            mobile,
            email,
            address,
            address_id,
            employment_status,
            occupation,
            position,
            position_other,
            position_desc,
            company_name,
            company_address,
            company_address_id,
            school_name,
            school_address,
            school_address_id,
            pdf_path,
            questions,
            version,
            created_time,
            updated_time,
            updated_by,
            address_country_code
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_hq_permission' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'quote_statement_data' AS source_eng_tab_name
             
        FROM  sahm_ods.ods_ksa_permission_quote_statement_data_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = """
    create  TABLE tmp_sahm_dwd.dwd_sas_agt_quote_statement_data_df stored as parquet as
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.member_id, hst.member_id )  AS member_id
            ,IF(inc.id IS NOT NULL, inc.type, hst.type )  AS type
            ,IF(inc.id IS NOT NULL, inc.status, hst.status )  AS status
            ,IF(inc.id IS NOT NULL, inc.ac_type, hst.ac_type )  AS ac_type
            ,IF(inc.id IS NOT NULL, inc.ac_sub_type, hst.ac_sub_type )  AS ac_sub_type
            ,IF(inc.id IS NOT NULL, inc.name, hst.name )  AS name
            ,IF(inc.id IS NOT NULL, inc.country_code, hst.country_code )  AS country_code
            ,IF(inc.id IS NOT NULL, inc.employer_country_code, hst.employer_country_code )  AS employer_country_code
            ,IF(inc.id IS NOT NULL, inc.mobile_code, hst.mobile_code )  AS mobile_code
            ,IF(inc.id IS NOT NULL, inc.mobile, hst.mobile )  AS mobile
            ,IF(inc.id IS NOT NULL, inc.email, hst.email )  AS email
            ,IF(inc.id IS NOT NULL, inc.address, hst.address )  AS address
            ,IF(inc.id IS NOT NULL, inc.address_id, hst.address_id )  AS address_id
            ,IF(inc.id IS NOT NULL, inc.employment_status, hst.employment_status )  AS employment_status
            ,IF(inc.id IS NOT NULL, inc.occupation, hst.occupation )  AS occupation
            ,IF(inc.id IS NOT NULL, inc.position, hst.position )  AS position
            ,IF(inc.id IS NOT NULL, inc.position_other, hst.position_other )  AS position_other
            ,IF(inc.id IS NOT NULL, inc.position_desc, hst.position_desc )  AS position_desc
            ,IF(inc.id IS NOT NULL, inc.company_name, hst.company_name )  AS company_name
            ,IF(inc.id IS NOT NULL, inc.company_address, hst.company_address )  AS company_address
            ,IF(inc.id IS NOT NULL, inc.company_address_id, hst.company_address_id )  AS company_address_id
            ,IF(inc.id IS NOT NULL, inc.school_name, hst.school_name )  AS school_name
            ,IF(inc.id IS NOT NULL, inc.school_address, hst.school_address )  AS school_address
            ,IF(inc.id IS NOT NULL, inc.school_address_id, hst.school_address_id )  AS school_address_id
            ,IF(inc.id IS NOT NULL, inc.pdf_path, hst.pdf_path )  AS pdf_path
            ,IF(inc.id IS NOT NULL, inc.questions, hst.questions )  AS questions
            ,IF(inc.id IS NOT NULL, inc.version, hst.version )  AS version
            ,IF(inc.id IS NOT NULL, inc.created_time, hst.created_time )  AS created_time
            ,IF(inc.id IS NOT NULL, inc.updated_time, hst.updated_time )  AS updated_time
            ,IF(inc.id IS NOT NULL, inc.updated_by, hst.updated_by )  AS updated_by
            ,IF(inc.id IS NOT NULL, inc.address_country_code, hst.address_country_code )  AS address_country_code
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name

    FROM sahm_dwd.dwd_sas_agt_quote_statement_data_df hst 
        FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    drop_sql = f'drop table if exists tmp_sahm_dwd.dwd_sas_agt_quote_statement_data_df'
    print(f'删除临时表的sql\n:{drop_sql}')
    spark.sql(drop_sql)
    print(f'tmp_sql:{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = f""" insert overwrite table sahm_dwd.dwd_sas_agt_quote_statement_data_df   select * from tmp_sahm_dwd.dwd_sas_agt_quote_statement_data_df """
    print(f'写入dwd的sql：\n{insert_sql}')
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()