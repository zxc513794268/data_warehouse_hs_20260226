#!/bin/bash
# -*- coding: utf-8 -*-




#执行日期
#DT=$1
CLUSTER="$2"
source ${airflow_home}/template/starrocks/starrocks.sh

# Hive库名
HIVE_DB="sahm_ads"
# Hive表名
HIVE_TBL="ads_sa_bss_report_cross_trade_data_di"

# S3数据路径 eg:s3a://hsonedata-uat/batch/
#IN_FILE="${data_path}/$HIVE_DB/$HIVE_TBL/ds=$DT/*"

#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
#SR_DB="${sr_db_ads}"
SR_DB="${sr_db_ads}"

# 导入startrocks表名
SR_TBL="ads_bss_report_cross_trade_data_di"

# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
SR_COL="init_date,report_uuid,broker_id,market,exchange_type,stock_code,stock_name,stock_name_en,stock_name_sa,money_type,currency,trade_date,trade_time,order_id,entrust_id,trade_view_id,order_id_to_party,order_id_from_party,order_id_from_party2,trade_match_id_from_party,buy_sell,quantity,price,corr_broker_id,price_entrust_limit,match_method,cross_trade,account_owner_id,fund_account,client_name,client_name_cn,platform,order_status,created_by,updated_by,created_time,updated_time"

# 执行前置SQL
#PRE_SQL="delete from ads_bss_report_cross_trade_data_di where init_date = '$DT'"

#执行hive表数据导入前，确认文件是否存在
#CHECH_PATH='True'
#checkS3Path

#执行数据导入前，执行对应时间分区创建SQL
#executeSql "${par_SQL}"
#执行加载
#streamLoad

#EXECUTION_DATE=$1
DT=$1
get_last_trade_date
begin=$last_trade_date

#执行日期
begSecond=`date -d $begin +%s`
endSecond=`date -d $DT +%s`


#每次同步前5天数据，处理美股T+1清算数据问题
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
    # 执行前置SQL
    PRE_SQL="delete from  ${SR_DB}.${SR_TBL} where init_date = '$begin'"

    #执行加载
    get_processed_presql_postsql
    streamLoad
 
    begin=`date -d "$begin +1 day" +%Y-%m-%d`
    begSecond=`date -d $begin +%s`
done
