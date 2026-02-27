#!/bin/bash
# -*- coding: utf-8 -*-
source ${airflow_home}/conf/variable.sh
source ${airflow_home}/template/starrocks/starrocks.sh

#执行日期
DT=`date -d "$1 - 4 day" +%Y-%m`
DT2=`date -d "$1 - 4 day" +%Y%m`
# Hive库名
HIVE_DB="sahm_ads"
# Hive表名 27号报表
HIVE_TBL="ads_sa_crm_report_client_info_01_mi"

# S3数据路径 eg:s3a://hsonedata-uat/batch/
IN_FILE="${data_path}/$HIVE_DB/$HIVE_TBL/ds=$DT/*"


#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
SR_DB="${sr_db_ads}"

# 导入startrocks表名
SR_TBL="ads_sa_crm_month_report_visit_mi"

# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
SR_COL="member_id,hs_no,month,rep_obj,client_name,eng_client_name,client_type,channel,product_name,product_type,addr,addr_2,addr_3,city,state,zip,country,percentage,unit,money_type,pay_amt,real_amt,month_unit,start_time,end_time,free_flag,version_type,is_professional_investor,first_visit_flag,created_date"

# 执行前置SQL
PRE_SQL="delete from  ${sr_db_ads}.ads_sa_crm_month_report_visit_mi where month = '$DT2' and product_name  not in ('NONPRO','Nasdaq UTP','NYSE CTA') "

#执行hive表数据导入前，确认文件是否存在
#CHECH_PATH='True'
#checkS3Path

#执行数据导入前，执行对应时间分区创建SQL
#executeSql "${par_SQL}"
#执行加载
streamLoad
