#!/bin/bash
# -*- coding: utf-8 -*-




#执行日期
DT=$1
CLUSTER="$2"
source ${airflow_home}/template/starrocks/starrocks.sh
# Hive库名
HIVE_DB="sahm_ads"
# Hive表名
HIVE_TBL="ads_sa_settlement_account_base_info_qi"

# S3数据路径
#IN_FILE="${data_path}/$HIVE_DB/$HIVE_TBL/ds=$DT/*"
#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
SR_DB="${sr_db_ads}"

# 导入startrocks表名
SR_TBL="ads_settlement_account_base_info_di"

# 导入startrocks列
QUERY_SQL="
SELECT  capital_account
       ,statement_date
       ,member_id
       ,init_date
       ,statement_type
       ,client_id
       ,hs_no
       ,account_name
       ,account_name_en
       ,account_address
       ,account_type
       ,member_type
       ,main_flag
       ,ae_code
       ,ae_name
       ,statement_send
       ,funds_account
       ,id_no
       ,tel_no
       ,invest_id
       ,csd_account_number
       ,account_status
       ,trade_sa_total_buy_amount
       ,trade_sa_total_buy_fee
       ,trade_sa_total_buy_net_amount
       ,trade_sa_total_sell_amount
       ,trade_sa_total_sell_fee
       ,trade_sa_total_sell_net_amount
       ,trade_sa_total_fee
       ,trade_sa_total_amount_change
       ,trade_us_total_buy_amount
       ,trade_us_total_buy_fee
       ,trade_us_total_buy_net_amount
       ,trade_us_total_sell_amount
       ,trade_us_total_sell_fee
       ,trade_us_total_sell_net_amount
       ,trade_us_total_fee
       ,trade_us_total_amount_change
       ,trade_fd_total_buy_amount
       ,trade_fd_total_buy_fee
       ,trade_fd_total_buy_net_amount
       ,trade_fd_total_sell_amount
       ,trade_fd_total_sell_fee
       ,trade_fd_total_sell_net_amount
       ,trade_fd_total_fee
       ,trade_fd_total_amount_change
       ,total_transaction_amount
       ,total_fee
       ,total_amount_change
       ,settled_sa_buy_amount
       ,settled_sa_sell_amount
       ,settled_sa_total_amount
       ,settled_us_buy_amount
       ,settled_us_sell_amount
       ,settled_us_total_amount
       ,settled_fd_buy_amount
       ,settled_fd_sell_amount
       ,settled_fd_total_amount
       ,settled_trades_equ
       ,unsettled_sa_buy_amount
       ,unsettled_sa_sell_amount
       ,unsettled_sa_total_amount
       ,unsettled_us_buy_amount
       ,unsettled_us_sell_amount
       ,unsettled_us_total_amount
       ,unsettled_fd_buy_amount
       ,unsettled_fd_sell_amount
       ,unsettled_fd_total_amount
       ,unsettled_trades_equ
       ,sa_total_mv
       ,us_total_mv
       ,fd_total_mv
       ,total_mv
       ,total_mrmv
from ${HIVE_DB}.${HIVE_TBL}
where ds='${DT}'
and member_id is not null
"

#使用WHERE子句对数据进行过滤[无需再加where字符串]
#SR_WHERE="member_id is not null"
#根据日期判断并创建分区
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
PRE_SQL="delete from  ${SR_DB}.${SR_TBL} where init_date = '${DT}' and statement_type=3 "

#CHECH_PATH="True"

#检查s3路径
#checkS3Path

#执行加载
streamLoad
