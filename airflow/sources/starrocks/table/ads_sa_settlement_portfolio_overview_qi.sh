#!/bin/bash
# -*- coding: utf-8 -*-




#执行日期
DT=$1
CLUSTER="$2"
source ${airflow_home}/template/starrocks/starrocks.sh
# Hive库名
HIVE_DB="sahm_ads"
# Hive表名
HIVE_TBL="ads_sa_settlement_portfolio_overview_qi"

# S3数据路径
#IN_FILE="${data_path}/$HIVE_DB/$HIVE_TBL/ds=$DT/*"
#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
SR_DB="${sr_db_ads}"

# 导入startrocks表名
SR_TBL="ads_settlement_portfolio_overview_qi"

# 导入startrocks列
QUERY_SQL="
SELECT
    statement_date,
    member_id,
    init_date,
    statement_type,
    hs_no,
    account_owner_id,
    client_id,
    capital_account,
    script_no,
    script_type,
    script_type_sa,
    money_type,
    exchange_rate,
    original_amount,
    total_dest_equivalent,
    previous_total_dest_equivalent,
    created_by,
    updated_by,
    created_time,
    updated_time
FROM ${HIVE_DB}.${HIVE_TBL}
where ds='${DT}'
and member_id is not null and capital_account is not null
"

#使用WHERE子句对数据进行过滤[无需再加where字符串]
SR_WHERE=""
#分区边界，左闭右开
cday=`date -d "$DT" +%Y-%m-%d`
nday=`date -d "$DT + 1 day" +%Y-%m-%d`
pname=p`date -d "$DT" +%Y%m%d`
#创建分区SQL
par_SQL="ALTER TABLE ${SR_DB}.${SR_TBL} SET ('dynamic_partition.enable' = 'false');ALTER TABLE ${SR_DB}.${SR_TBL} ADD PARTITION IF NOT EXISTS ${pname} values[('${cday}'),('${nday}'));ALTER TABLE ${SR_DB}.${SR_TBL} SET ('dynamic_partition.enable' = 'true');"

#执行数据导入前，执行对应时间分区创建SQL
echo "创建分区sql:${par_SQL}"
executeSql "${par_SQL}"
# 执行前置SQL
PRE_SQL="delete from  ${SR_DB}.${SR_TBL} where init_date = '$DT' and statement_type=3"

CHECH_PATH="True"

#检查s3路径
checkS3Path

#执行加载
streamLoad
