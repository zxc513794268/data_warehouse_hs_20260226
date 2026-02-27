#!/bin/bash
# -*- coding: utf-8 -*-

#需要传入日期和环境变量
CLUSTER="$2"
source ${airflow_home}/template/starrocks/starrocks.sh

# Hive库名
HIVE_DB="sahm_ads"
# Hive表名
HIVE_TBL="ads_sa_bss_report_turnover_listing_di"


#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
SR_DB="${sr_db_ads}"

# 导入startrocks表名
SR_TBL="ads_bss_report_turnover_listing_di"

# 导入startrocks列
SR_COL="
report_date,
fund_account,
currency,
trade_date,
market,
account_owner_id,
asset_account_id,
client_org_flag,
english_name,
chinese_name,
account_category,
owner_open_date,
commission,
turnover,
buy_count,
sell_count,
book_trading_limit,
book_credit_limit,
spot_trading_limit,
spot_credit_limit,
plat_trading_limit,
plat_credit_limit,
last_trade_date,
adviser_code,
create_time,
update_time,
trade_platform,
balance_log_date
"


DT=$1
get_last_trade_date
begin=$last_trade_date

#执行日期
begSecond=`date -d $begin +%s`
endSecond=`date -d $DT +%s`



#每次同步前2天数据，处理美股T+1清算数据问题
while [ $begSecond -le $endSecond ]
do
    # S3数据路径 eg:s3a://hsonedata-uat/batch/
    IN_FILE="${data_path}/$HIVE_DB/$HIVE_TBL/ds=$begin/*"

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
            begin=`date -d "$begin +1 day" +%Y-%m-%d`
            begSecond=`date -d $begin +%s`
	    continue
	fi
    fi

    TASK_NAME="$TASK_NAME"_"$begSecond"
    DTN=`date -d $begin '+%Y%m%d'`

    # 执行前置SQL
    PRE_SQL="delete from  ${SR_DB}.${SR_TBL} where report_date='$begin'"
    #执行加载
    get_processed_presql_postsql
    streamLoad

    begin=`date -d "$begin +1 day" +%Y-%m-%d`
    begSecond=`date -d $begin +%s`
done
