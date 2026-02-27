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
#创建分区SQL
par_SQL="ALTER TABLE ads_crm_suspicious_transactions_data_di ADD PARTITION IF NOT EXISTS ${pname} values[('${cday}'),('${nday}'));"

# Hive库名
HIVE_DB="sahm_ads"
# Hive表名
HIVE_TBL="ads_sa_crm_suspicious_transactions_data_di"

# S3数据路径 eg:s3a://hsonedata-uat/batch/
# IN_FILE="s3a://sa-hs-onedata-feature/batch/$HIVE_DB/$HIVE_TBL/ds=$DT/*"
IN_FILE="${data_path}/$HIVE_DB/$HIVE_TBL/ds=$DT/*"

#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
# SR_DB="sahm_feature_ads"
SR_DB="${sr_db_ads}"

# 导入startrocks表名
SR_TBL="ads_crm_suspicious_transactions_data_di"

# 导入startrocks列
SR_COL="
init_date,
curr_date,
curr_time,
client_id,
entrust_no,
stock_code,
exception_type,
exchange_type,
client_name,
entrust_bs,
entrust_price,
entrust_amount,
business_amount,
gear_cnt,
client_id_2,
client_name_2,
entrust_price_2,
features,
created_time,
updated_time,
pre_close,
entrustvspre,
volume,
volume_ratio,
close,
ave_close,
reg_channel,
biz_type
"

#使用WHERE子句对数据进行过滤[无需再加where字符串]
#SR_WHERE="member_id is not null"

#检查s3路径
#CHECH_PATH="True"
#checkS3Path

#执行数据导入前，执行对应时间分区创建SQL
executeSql "$par_SQL"

#执行前置SQL
PRE_SQL="delete from ${SR_DB}.ads_crm_suspicious_transactions_data_di where init_date = '${DT}'"



#执行加载
streamLoad
