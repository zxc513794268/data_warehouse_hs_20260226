#!/bin/bash
# -*- coding: utf-8 -*-


#执行日期
DT=$1
CLUSTER="$2"


date_pattern="^[0-9]{4}-[0-9]{2}-[0-9]{2}$"
startDate=$DT
echo ""
if [ -z "$3"  ];then
  endDate=$startDate
  echo "导数开始日期:$startDate,导数结束日期:"$endDate
elif [[ ! $3 =~ $date_pattern ]] || [ "$1" \> "$3" ];then
  echo "第三个参数为结束日期,当前错误为${3}非日期格式(如2023-10-10)或小于开始日期${1},重新确认!!!!"
  exit 1
else
  endDate=$3
  echo "导数开始日期:$startDate,导数结束日期:"$endDate
fi
source ${airflow_home}/template/starrocks/starrocks.sh

#根据日期判断并创建分区
#分区边界，左闭右开
cday=`date -d "$DT" +%Y-01-01`
nday=`date -d "$DT + 1 year" +%Y-01-01`
pname=p`date -d "$DT" +%Y`

# Hive库名
HIVE_DB="sahm_ads"

# Hive表名
HIVE_TBL="ads_sa_data_market_channel_mi"
# S3数据路径 eg:s3a://hsonedata-uat/batch/

#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
SR_DB="${sr_db_ads}"
# 导入startrocks表名
SR_TBL="ads_sa_data_market_channel_mi"

# 导入startrocks列
QUERY_SQL="
SELECT  init_month_date
       ,sell_channel
       ,channel_name
       ,channel_type
       ,district
       ,department
       ,mask_id
       ,code
       ,channel_level
       ,parent_id1
       ,parent_id1_name
       ,parent_id2
       ,parent_id2_name
       ,parent_id3
       ,parent_id3_name
       ,channel_updated_by
       ,channel_updated_time
       ,channel_created_by
       ,channel_created_time
       ,created_time
       ,updated_time
FROM ${HIVE_DB}.${HIVE_TBL}
WHERE ds>='${startDate}' and ds<='${endDate}'
"

# 判断导入表是否存在
checkTable

##创建分区SQL
#par_SQL="ALTER TABLE ${SR_DB}.${SR_TBL} ADD PARTITION IF NOT EXISTS ${pname} values[('${cday}'),('${nday}'));"
#
##执行数据导入前，执行对应时间分区创建SQL
#executeSql "${par_SQL}"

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
PRE_SQL="delete from  ${SR_DB}.${SR_TBL}  where init_month_date>='${startDate}' and init_month_date<='${endDate}'"



#执行加载
streamLoad
