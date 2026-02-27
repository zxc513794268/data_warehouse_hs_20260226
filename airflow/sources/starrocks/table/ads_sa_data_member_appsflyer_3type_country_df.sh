#!/bin/bash
# -*- coding: utf-8 -*-
#ads_sa_data_member_appsflyer_only_install_df数据同步脚本

#执行日期
DT=$1
CLUSTER="$2"


date_pattern="^[0-9]{4}-[0-9]{2}-[0-9]{2}$"
startDate=$DT
echo "导数开始日期:${1}"


source ${airflow_home}/template/starrocks/starrocks.sh

# Hive库名
HIVE_DB="sahm_ads"

# Hive表名
HIVE_TBL="ads_sa_data_member_appsflyer_3type_country_df"
# S3数据路径 eg:s3a://hsonedata-uat/batch/

#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
#IS_PARTITION=Ture
#PARTITION_BY=""

# 导入startrocks库名
SR_DB="${sr_db_ads}"
# 导入startrocks表名
SR_TBL="ads_sa_data_member_appsflyer_3type_country_df"

# 导入startrocks列
QUERY_SQL="
SELECT
member_id,
reg_country_code,
open_country_code,
deposit_country_code,
created_by,
updated_by,
created_time,
updated_time
FROM ${HIVE_DB}.${HIVE_TBL}
"

# 判断导入表是否存在
checkTable


# 导入startrocks数据过滤条件
SR_WHERE=""

# SET命令:源文件不存在etl_date字段，使用set导入数据将源文件某一列按照函数进行转化
SR_SET=""

#执行数据导入前，执行对应时间分区创建SQL
#executeSql "${par_SQL}"

# 执行前置SQL
PRE_SQL="truncate table  ${SR_DB}.${SR_TBL}"



#执行加载
streamLoad
