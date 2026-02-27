#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# Program Name          : dws_sas_trd_member_optional_stock_di.py
# Program Version       : V1.00
# Function Description  : dws_script
# Business Description  :
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : Kaden
# Create Date           : 2023-07-25
# Data Source           : dwd_sas_trd_member_optional_stock_df
# Log                   :
#**************************************************************************************************

from pyspark.sql import SparkSession
import sys
import datetime

def main():
    last_date = str(sys.argv[1])
    target_table = 'sahm_dws.dws_sas_trd_member_optional_stock_di'
    t_member_option_stock = 'sahm_dwd.dwd_sas_trd_member_optional_stock_df'

    with SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate() as spark:
        spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
        spark.sql("set hive.exec.dynamic.partition = true")

        tmp_member_option_inf = f"""
		        select id,
                   member_id,
                   substring_index(stock_code,'.',1) as stock_code,
                   stock_name,
                   stock_price,
                   order_num,
                   'SA' as exchange_type,
                   updated_date,
                   created_date,
                   data_type,
                   group_id,
                   optional_date,
                   deleted,
                   load_time,
                   source_sys_ident,
                   source_inst,
                   source_eng_tab_name,
                   '{last_date}' as ds
            from {t_member_option_stock}
            where size(split(stock_code,'.')) > 1 
            and substring_index(stock_code,'.',-1) = 'SA'
            and deleted = 0
            union all
            select id,
                   member_id,
                   stock_code,
                   stock_name,
                   stock_price,
                   order_num,
                   'P' as exchange_type,
                   updated_date,
                   created_date,
                   data_type,
                   group_id,
                   optional_date,
                   deleted,
                   load_time,
                   source_sys_ident,
                   source_inst,
                   source_eng_tab_name,
                   '{last_date}' as ds
            from {t_member_option_stock}
            where (length(stock_code) - length(replace(stock_code,'.','')) + 1) = 1
            and deleted = 0
            and data_type != 20003
            union all
            select id,
                   member_id,
                   stock_code,
                   stock_name,
                   stock_price,
                   order_num,
                   'P' as exchange_type,
                   updated_date,
                   created_date,
                   data_type,
                   group_id,
                   optional_date,
                   deleted,
                   load_time,
                   source_sys_ident,
                   source_inst,
                   source_eng_tab_name,
                   '{last_date}' as ds
            from {t_member_option_stock}
            where deleted = 0
            and data_type = 20003
        """

        spark.sql(f"insert overwrite table {target_table} partition(ds)"
                  + "\n"
                  + tmp_member_option_inf)

if __name__ == '__main__':
    main()