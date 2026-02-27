#!/bin/bash
# -*- coding: utf-8 -*-

#



#执行日期
DT=$1
CLUSTER="$2"
source ${airflow_home}/template/starrocks/starrocks.sh
year=`date -d "$DT" "+%Y"`
month=`date -d "$DT" "+%Y%m"`
#分区边界，左闭右开
cday=`date -d "$DT" +%Y-01-01`
nday=`date -d "$DT + 1 year" +%Y-01-01`
pname=p`date -d "$DT" +%Y`
onlymonth=`date -d "$DT" "+%m"`

nextmonth=`date -d "$year-$onlymonth-01 + 1 month" +%Y-%m-%d`

lastday=`date -d "$nextmonth - 1 day" +%Y-%m-%d`

lastmonthdate=`date -d "$year-$onlymonth-01 - 1 day" +%Y-%m-%d`

# 导入startrocks库名
# SR_DB="sahm_feature_ads"
SR_DB="${sr_db_ads}"

# 导入startrocks表名
SR_TBL="ads_bss_report_client_analysis_turnover_di"

#创建分区SQL
par_SQL="ALTER TABLE ads_bss_report_client_analysis_turnover_di ADD PARTITION IF NOT EXISTS ${pname} values[('${cday}'),('${nday}'));"

#执行数据导入前，执行对应时间分区创建SQL
executeSql "$par_SQL"

# Hive库名
HIVE_DB="sahm_ads"
# Hive表名
HIVE_TBL="ads_sa_bss_report_client_analysis_turnover_di"

#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks列
SR_COL="
calculate_date,
calculate_month,
fund_account,
account_owner_id,
account_type,
member_id,
init_date,
current_month_turnover,
monthly_commission,
pre_month_turnover,
current_year_turnover,
current_year_commission,
last_year_turnover,
current_balance,
english_name,
client_type
"

count=0

while [ $count -lt 2 ]
do
  # S3数据路径 eg:s3a://hsonedata-uat/batch/
  # IN_FILE="s3a://sa-hs-onedata-feature/batch/$HIVE_DB/$HIVE_TBL/ds=$DT/*"
  count=$((count+1))
  IN_FILE="${data_path}/$HIVE_DB/$HIVE_TBL/ds=${lastmonthdate}/*"

  begSecond=`date -d $lastmonthdate +%s`
  timestamp=$(date +%s)

  #使用WHERE子句对数据进行过滤[无需再加where字符串]
  #SR_WHERE="member_id is not null"


    #执行hive表数据导入前，确认文件是否存在
    CHECH_PATH='False'
    if [[ $CHECH_PATH == "True" ]];then
        path=`echo ${IN_FILE%/**}`
	path=`echo ${path}|sed 's/s3a:/s3:/'`
	sum=`aws s3 ls ${path}/ |awk -F " " '{sum +=$3};END {print sum}'`
	if [[ $sum == "" ]];then
	    sum=0
	fi
        # FILE_SIZE为表存储文件大小,空分区文件大小为column title大小
	if [[ $FILE_SIZE == "" ]];then
	    size=0
	else
	    size=$FILE_SIZE
	fi
	if [[ $sum -le $size  ]];then
	    echo " $begin:the path is not file,skip! "
            lastmonthdate=${lastday}
	    continue
	fi
    fi

    TASK_NAME="$TASK_NAME"_"$begSecond"_"$timestamp"
    DTN=`date -d $lastmonthdate '+%Y%m%d'`

    #执行前置SQL
    PRE_SQL="delete from ${SR_DB}.ads_bss_report_client_analysis_turnover_di where calculate_date = '${lastmonthdate}'"

    #执行加载
    streamLoad

    lastmonthdate=${lastday}

done
