#!/bin/bash
# -*- coding: utf-8 -*-


#执行日期
DT=$1
CLUSTER="$2"
date_pattern="^[0-9]{4}-[0-9]{2}-[0-9]{2}$"
if [ -z "$3"  ];then
  startDate=$1
  echo "导数起始日期:"+$startDate
elif [[ ! $3 =~ $date_pattern ]] || [ "$3" \> "$1" ];then
  echo "第三个参数为起始日期,${3}非日期格式(如2023-10-10)或大于结束日期${1},重新确认!!!!"
  exit 1
else
  startDate=$3
  echo "导数起始日期:${3}"
fi
endDate=$DT
echo "导数结束日期:${1}"

source ${airflow_home}/template/starrocks/starrocks.sh

# Hive库名
HIVE_DB="sahm_ads"

# Hive表名
HIVE_TBL="ads_sa_crm_ad_channel_member_data_di"
# S3数据路径 eg:s3a://hsonedata-uat/batch/
#IN_FILE="${data_path}/$HIVE_DB/$HIVE_TBL/ds=$DT/*"

#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
SR_DB="${sr_db_ads}"
# 导入startrocks表名
SR_TBL="ads_sa_crm_ad_channel_member_data_di"

# 导入startrocks列
QUERY_SQL="
select
member_id
,init_date
,ad_event
,provider
,market
,ad_campaign
,ad_campaign_id
,ad_partner
,ad_agency
,ad_channel_name
,ad_time
,ad_touch_type
,ad_touch_time
,install_time
,source_table
,created_time
,updated_time
,appsflyer_id
,country_code
,network_account_id
,adset_id
FROM ${HIVE_DB}.${HIVE_TBL}
WHERE ds>='${startDate}' and ds<='${endDate}'
"

# 导入startrocks数据过滤条件
SR_WHERE=""

# SET命令:源文件不存在etl_date字段，使用set导入数据将源文件某一列按照函数进行转化
SR_SET=""

#执行hive表数据导入前，确认文件是否存在
#CHECH_PATH='True'
#checkS3Path

#执行数据导入前，执行对应时间分区创建SQL
#executeSql "${par_SQL}"



# 执行前置SQL
PRE_SQL="delete from  ${SR_DB}.${SR_TBL}  where init_date>='${startDate}' and init_date<='${endDate}'"



#执行加载
streamLoad
