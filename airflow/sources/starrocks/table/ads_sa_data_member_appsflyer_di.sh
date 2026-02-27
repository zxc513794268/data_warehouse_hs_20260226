#!/bin/bash
# -*- coding: utf-8 -*-
#ads_sa_data_member_appsflyer_di数据同步脚本

#执行日期
DT=$1
CLUSTER="$2"
startDate=$1
endDate="$3"
rerun_days=$4

# 如果重跑天数没有赋值，则默认为6，业务逻辑中重跑近7天数据
if [ -z "$rerun_days" ]; then
    rerun_days=6
fi

# endDate为空时，使用startDate
if [ -z "${endDate}" ]; then
    endDate=${startDate}
    # startDate修改为减 重跑天数 天
    startDate=$(date -d "$endDate - $rerun_days days" +%Y-%m-%d)

fi
echo "开始日期:${startDate}"
echo "结束日期:${endDate}"

source ${airflow_home}/template/starrocks/starrocks.sh

#根据日期判断并创建分区
#分区边界，左闭右开
#cday=`date -d "$DT" +%Y-01-01`
#nday=`date -d "$DT + 1 year" +%Y-01-01`
#pname=p`date -d "$DT" +%Y`

# Hive库名
HIVE_DB="sahm_ads"

# Hive表名
HIVE_TBL="ads_sa_data_member_appsflyer_di"
# S3数据路径 eg:s3a://hsonedata-uat/batch/

#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
SR_DB="${sr_db_ads}"
# 导入startrocks表名
SR_TBL="ads_sa_data_member_appsflyer_di"

# 导入startrocks列
QUERY_SQL="
SELECT  init_date
,channel_id
,ad_event
,appsflyer_id
,member_id
,is_new_user
,ad_partner
,ad_campaign
,ad_agency
,ad_campaign_id
,ad_time
,ad_balance
,created_by
,updated_by
,created_time
,updated_time
,network_account_id
,country_code
,adset_id
FROM ${HIVE_DB}.${HIVE_TBL}
WHERE ds>='${startDate}' and ds<='${endDate}'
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
PRE_SQL="delete from  ${SR_DB}.${SR_TBL}  where init_date>='${startDate}' and init_date<='${endDate}'"



#执行加载
get_processed_presql_postsql
streamLoad
