#!/bin/bash
# -*- coding: utf-8 -*-
source ${airflow_home}/conf/variable.sh
source ${airflow_home}/template/starrocks/starrocks.sh

#执行日期
DT=$1
DT2=`date -d "$1 +1 day" "+%Y-%m-%d"`

# Hive库名
HIVE_DB="sahm_ads"
# Hive表名 27号报表
HIVE_TBL="ads_sa_crm_report_client_detail_di"

# S3数据路径 eg:s3a://hsonedata-uat/batch/
IN_FILE="${data_path}/$HIVE_DB/$HIVE_TBL/ds=$DT/*"


#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
SR_DB="${sr_db_dwd}"

# 导入startrocks表名
SR_TBL="dc_t01_et_hq_level2_visit_log"

# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
SR_COL="ds,member_id,visited_time,sid,name,address,imei,client_type,market_type,hq_permission,exchange,data_type,security_code,source,country,ip,remark,features,created_time,load_time,source_sys_ident,source_inst,source_eng_tab_name"

# 执行前置SQL
PRE_SQL="delete from  ${sr_db_dwd}.dc_t01_et_hq_level2_visit_log where ds = '$DT' "

#执行hive表数据导入前，确认文件是否存在
# CHECH_PATH='True'
# checkS3Path

#执行数据导入前，执行对应时间分区创建SQL
#executeSql "${par_SQL}"
#执行加载
streamLoad
