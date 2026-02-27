# !/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_bss_report_trade_amount_edi_di.py
# Program Version       : V1.00
# Function Description  : ads_script
# Business Description  : EDI 2008DF
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : phil
# Create Date           :
# Data Source           : dws_sas_trd_client_trade_success_detail_di,dws_sas_pty_account_base_info_di,dws_sas_pty_user_info_df,dim_sa_pub_trade_date_df
# **************************************************************************************************
from pyspark.sql import SparkSession
import sys


def main():
    ####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("ads_sa_bss_report_trade_amount_edi_di").enableHiveSupport().getOrCreate()

    ####====================================================================== Parameter ===================================================================================================####
    # User-defined  variable
    start_date = sys.argv[1]
    target_table = 'ads_sa_bss_report_trade_amount_edi_di'
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim'

    trade_success_detail = 'dws_sas_trd_client_trade_success_detail_di'
    account_base_info = 'dws_sas_pty_account_base_info_di'
    pty_user_info = 'dws_sas_pty_user_info_df'

    t_dim_trade_date = 'dim_sa_pub_trade_date_df'

    accountType = {1: 'C', 2: 'M', 3: 'Comp', 4: 'H'}
    house_accounts = "('100536504')"
    # 获取沙股/美股上一个营业日
    last_trade_date = spark.sql(
        f"""select max(trade_date) as last_trade_date from {dim}.{t_dim_trade_date} where trade_date< '{start_date}' and (sa_trade_status <> '0' or us_trade_status!='0') """).select(
        "last_trade_date").rdd.max()[0]

    # Query variable
    # last_date = spark.read.table(t_date).filter(f"(us_trade_status<>0 or sa_trade_status<>0) and trade_date<'{start_date}' ").select("trade_date").rdd.max()[0]

    ####=========================================================================SQL======================================================================================================####
    # 交易数据整合
    trade_success_detail = f"""
    SELECT  init_date
	       ,trade_date
	       ,sequence_no
	       ,account_owner_id  AS client_id
	       ,fund_account
	       ,entrust_bs
	       ,balance
	       ,money_type
	       ,exchange_type
	       ,ds
	       ,round(fare0, 2)   AS fare0
	       ,round(fare1, 2)   AS fare1
	       ,round(fare2, 2)   AS fare2
	       ,round(fare3, 2)   AS fare3
	       ,round(fare4, 2)   AS fare4
	       ,round(fare5, 2)   AS fare5
	       ,round(fare6, 2)   AS fare6
	       ,round(fare7, 2)   AS fare7
	       ,round(fare8, 2)   AS fare8
	       ,round(fare9, 2)   AS fare9
	       ,round(farex, 2)   AS farex
	       ,security_type
	FROM {dws}.{trade_success_detail}
	WHERE ds <= '{start_date}'
	AND ds >= '{last_trade_date}';
    """

    trade_success_detail_01 = F"""
    	SELECT  init_date                                                                                                        AS report_date
	       ,trade_date
	       ,sequence_no                                                                                                      AS ref_no
	       ,client_id
	       ,fund_account
	       ,if(entrust_bs IN (1,3),'W','D')                                                                                  AS d_w
	       ,balance                                                                                                          AS amount
	       ,money_type                                                                                                       AS ccy
	       ,exchange_type
	       ,if(entrust_bs IN (1,3),'NET BUY','NET SELL')                                                                     AS business_type
	       ,CASE WHEN exchange_type = 'P' AND security_type <> 8192 THEN if(entrust_bs IN (1,3),'0650031','0650033')
	             WHEN exchange_type = 'P' AND security_type = 8192 THEN if(entrust_bs IN (1,3),'0650046','0650047')
	             WHEN exchange_type = 'SA' THEN if(entrust_bs IN (1,3),'0650201','0650203') END                              AS bizcode
	       ,CASE WHEN exchange_type = 'P' AND security_type <> 8192 THEN if(entrust_bs IN (1,3),'US MKT TXN TRADE BUY','US MKT TXN TRADE SELL')
	             WHEN exchange_type = 'P' AND security_type = 8192 THEN if(entrust_bs IN (1,3),'US MKT OPTION TRADE BUY','US MKT OPTION TRADE SELL')
	             WHEN exchange_type = 'SA' THEN if(entrust_bs IN (1,3),'TDW MKT TXN TRADE BUY','TDW MKT TXN TRADE SELL') END AS narrative
	       ,ds
	FROM trade_success_detail
	WHERE balance <> 0 
	UNION ALL
	SELECT  init_date                                                                         AS report_date
	       ,trade_date
	       ,sequence_no                                                                       AS ref_no
	       ,client_id
	       ,fund_account
	       ,'W'                                                                                      AS d_w
	       ,fare0                                                                             AS amount
	       ,money_type                                                                        AS ccy
	       ,exchange_type
	       ,CASE WHEN exchange_type = 'P' AND security_type <> 8192 THEN 'COMMISSION'
	             WHEN exchange_type = 'P' AND security_type = 8192 THEN 'US OPTION COMMISSION'
	             WHEN exchange_type = 'SA' THEN 'COMMISSION'  ELSE null END                   AS business_type
	       ,CASE WHEN exchange_type = 'P' AND security_type <> 8192 THEN '0650035'
	             WHEN exchange_type = 'P' AND security_type = 8192 THEN '0650048'
	             WHEN exchange_type = 'SA' THEN '0650205'  ELSE null END                      AS bizcode
	       ,CASE WHEN exchange_type = 'P' AND security_type <> 8192 THEN 'US MKT TXN TRADE COMMISSION'
	             WHEN exchange_type = 'P' AND security_type = 8192 THEN 'US MKT OPTION COMMISSION'
	             WHEN exchange_type = 'SA' THEN 'TDW MKT TXN TRADE COMMISSION'  ELSE null END AS narrative
	       ,ds
	FROM trade_success_detail
	WHERE fare0 <> 0 
	UNION ALL
	SELECT  init_date                                                                      AS report_date
	       ,trade_date
	       ,sequence_no                                                                    AS ref_no
	       ,client_id
	       ,fund_account
	       ,'W'                                                                                   AS d_w
	       ,fare1                                                                          AS amount
	       ,money_type                                                                     AS ccy
	       ,exchange_type
	       ,CASE WHEN exchange_type = 'P' AND security_type <> 8192 THEN 'SEC FEE'
	             WHEN exchange_type = 'P' AND security_type = 8192 THEN 'US OPTION SEC FEE'
	             WHEN exchange_type = 'SA' THEN 'CMA FEE'  ELSE null END                   AS business_type
	       ,CASE WHEN exchange_type = 'P' AND security_type <> 8192 THEN '0650036'
	             WHEN exchange_type = 'P' AND security_type = 8192 THEN '0650049'
	             WHEN exchange_type = 'SA' THEN '0650206'  ELSE null END                   AS bizcode
	       ,CASE WHEN exchange_type = 'P' AND security_type <> 8192 THEN 'US MKT TXN TRADE SEC FEE'
	             WHEN exchange_type = 'P' AND security_type = 8192 THEN 'US MKT OPTION SEC FEE'
	             WHEN exchange_type = 'SA' THEN 'TDW MKT TXN TRADE CMA FEE'  ELSE null END AS narrative
	       ,ds
	FROM trade_success_detail
	WHERE fare1 <> 0 
	UNION ALL
	SELECT  init_date                                                                            AS report_date
	       ,trade_date
	       ,sequence_no                                                                          AS ref_no
	       ,client_id
	       ,fund_account
	       ,'W'                                                                                         AS d_w
	       ,fare2                                                                                AS amount
	       ,money_type                                                                           AS ccy
	       ,exchange_type
	       ,CASE WHEN exchange_type = 'P' AND security_type <> 8192 THEN 'TRANSCATION FEE'
	             WHEN exchange_type = 'P' AND security_type = 8192 THEN 'US OPTION TRANSCATION FEE'
	             WHEN exchange_type = 'SA' THEN 'EXCHANGE FEE'  ELSE null END                    AS business_type
	       ,CASE WHEN exchange_type = 'P' AND security_type <> 8192 THEN '0650037'
	             WHEN exchange_type = 'P' AND security_type = 8192 THEN '0650050'
	             WHEN exchange_type = 'SA' THEN '0650207'  ELSE null END                         AS bizcode
	       ,CASE WHEN exchange_type = 'P' AND security_type <> 8192 THEN 'US MKT TXN TRADE TRANSCATION FEE'
	             WHEN exchange_type = 'P' AND security_type = 8192 THEN 'US MKT OPTION TRANSCATION FEE'
	             WHEN exchange_type = 'SA' THEN 'TDW MKT TXN TRADE EXCHANGE FEE'   ELSE null END AS narrative
	       ,ds
	FROM trade_success_detail
	WHERE fare2 <> 0 
	UNION ALL
	SELECT  init_date                           AS report_date
	       ,trade_date
	       ,sequence_no                         AS ref_no
	       ,client_id
	       ,fund_account
	       ,'W'                                        AS d_w
	       ,fare3                               AS amount
	       ,money_type                          AS ccy
	       ,exchange_type
	       ,'SETTLEMENT FEE'                    AS business_type
	       ,'0650208'                           AS bizcode
	       ,'TDW MKT TXN TRADE SETTLEMENT FEE ' AS narrative
	       ,ds
	FROM trade_success_detail
	WHERE exchange_type = 'SA'
	AND fare3 <> 0 
	UNION ALL
	SELECT  init_date                                                                                                                        AS report_date
	       ,trade_date
	       ,sequence_no                                                                                                                      AS ref_no
	       ,client_id
	       ,fund_account
	       ,'W'                                                                                                                                     AS d_w
	       ,fare4                                                                                                                            AS amount
	       ,money_type                                                                                                                       AS ccy
	       ,exchange_type
	       ,case exchange_type WHEN 'P' THEN 'US OPTION REGULATORY FEE' WHEN 'SA' THEN 'SAFEKEEPING FEE' else null end                       AS business_type
	       ,case exchange_type WHEN 'P' THEN '0650053' WHEN 'SA' THEN '0650209' else null end                                                AS bizcode
	       ,case exchange_type WHEN 'P' THEN 'US MKT OPTION REGULATORY FEE' WHEN 'SA' THEN 'TDW MKT TXN TRADE SAFEKEEPING FEE' else null end AS narrative
	       ,ds
	FROM trade_success_detail
	WHERE fare4 <> 0 
	UNION ALL
	SELECT  init_date                                                                                                                         AS report_date
	       ,trade_date
	       ,sequence_no                                                                                                                       AS ref_no
	       ,client_id
	       ,fund_account
	       ,'W'                                                                                                                                      AS d_w
	       ,fare5                                                                                                                             AS amount
	       ,money_type                                                                                                                        AS ccy
	       ,exchange_type
	       ,case exchange_type WHEN 'P' THEN 'US OPTION OCC CLEARING FEE' WHEN 'SA' THEN 'CLEARING FEE' else null end                         AS business_type
	       ,case exchange_type WHEN 'P' THEN '0650054' WHEN 'SA' THEN '0650210' else null end                                                 AS bizcode
	       ,case exchange_type WHEN 'P' THEN 'US MKT OPTION OCC CLEARING FEE' WHEN 'SA' THEN 'TDW MKT TXN TRADE CLEARING FEE'   else null end AS narrative
	       ,ds
	FROM trade_success_detail
	WHERE fare5 <> 0 
	UNION ALL
	SELECT  init_date                       AS report_date
	       ,trade_date
	       ,sequence_no                     AS ref_no
	       ,client_id
	       ,fund_account
	       ,'W'                             AS d_w
	       ,fare6                           AS amount
	       ,money_type                      AS ccy
	       ,exchange_type
	       ,if(security_type <> 8192, 'PLATFORM FEE', 'US OPTION PLATFORM FEE')   AS business_type
	       ,if(security_type <> 8192, '0650038', '0650051')                       AS bizcode
	       ,if(security_type <> 8192, 'US MKT TXN TRADE PLATFORM FEE', 'US MKT OPTION PLATFORM FEE') AS narrative
	       ,ds
	FROM trade_success_detail
	WHERE exchange_type = 'P'
	AND fare6 <> 0 
	UNION ALL
	SELECT  init_date                       AS report_date
	       ,trade_date
	       ,sequence_no                     AS ref_no
	       ,client_id
	       ,fund_account
	       ,'W'                             AS d_w
	       ,fare7                           AS amount
	       ,money_type                      AS ccy
	       ,exchange_type
	       ,'US OPTION EXCHANGE FEE'        AS business_type
	       ,'0650052'                       AS bizcode
	       ,'US MKT OPTION EXCHANGE FEE'    AS narrative
	       ,ds
	FROM trade_success_detail
	WHERE exchange_type = 'P'
	AND fare7 <> 0 
	UNION ALL
	SELECT  init_date                       AS report_date
	       ,trade_date
	       ,sequence_no                     AS ref_no
	       ,client_id
	       ,fund_account
	       ,'W'                             AS d_w
	       ,fare8                           AS amount
	       ,money_type                      AS ccy
	       ,exchange_type
	       ,if(security_type <> 8192, 'US CAT FEE', 'US OPTION CAT FEE')                   as business_type 
	       ,if(security_type <> 8192, '0650040', '0650056')                                as bizcode
	       ,if(security_type <> 8192, 'US MKT TXN TRADE CAT FEE', 'US MKT OPTION CAT FEE') as narrative
	       ,ds
	FROM trade_success_detail
	WHERE exchange_type = 'P'
	AND fare8 <> 0 
	UNION ALL
	SELECT  init_date                                                                                         AS report_date
           ,trade_date
           ,sequence_no                                                                                       AS ref_no
           ,client_id
           ,fund_account
           ,'W'                                                                                               AS d_w
           ,farex                                                                                             AS amount
           ,money_type                                                                                        AS ccy
           ,exchange_type
           ,if(security_type <> 8192,'SETTLEMENT FEE','US OPTION SETT FEE')                                  AS business_type
           ,if(security_type <> 8192,'0650039','0650055')                                                    AS bizcode
           ,if(security_type <> 8192,'US MKT TXN TRADE SETTLEMENT FEE','US MKT OPTION TRADE SETTLEMENT FEE') AS narrative
           ,ds
    FROM trade_success_detail
    WHERE exchange_type = 'P'
    AND farex <> 0 
	UNION ALL
	SELECT  init_date                                                                                                        AS report_date
	       ,trade_date
	       ,sequence_no                                                                                                      AS ref_no
	       ,client_id
	       ,fund_account
	       ,'W'                                                                                                                     AS d_w
	       ,fare9 - round(0.15 * fare1, 2) - round(0.15 * fare2, 2) - round(0.15 * fare6, 2) - round(0.15 * farex, 2) - round(0.15 * fare8, 2)   AS amount
	       ,money_type                                                                                                       AS ccy
	       ,exchange_type
	       ,'US MKT VAT'                                                                                                     AS business_type
	       ,'0650045'                                                                                                        AS bizcode
	       ,'US MKT TXN VAT TRADE COMMISSION'                                                                                AS narrative
	       ,ds
	FROM trade_success_detail
	WHERE exchange_type = 'P'
	AND security_type <> 8192
	AND fare9 - round(0.15 * fare1, 2) - round(0.15 * fare2, 2) - round(0.15 * fare6, 2) - round(0.15 * farex, 2) - round(0.15 * fare8, 2) <> 0 
	UNION ALL
	SELECT  init_date                                                                                                        AS report_date
	       ,trade_date
	       ,sequence_no                                                                                                      AS ref_no
	       ,client_id
	       ,fund_account
	       ,'W'                                                                                                              AS d_w
	       ,fare9 - round(0.15 * fare1, 2) - round(0.15 * fare2, 2) - round(0.15 * fare4, 2) - round(0.15 * fare5, 2) - round(0.15 * fare6, 2) - round(0.15 * fare7, 2) - round(0.15 * farex, 2) - round(0.15 * fare8, 2)   AS amount
	       ,money_type                                                                                                       AS ccy
	       ,exchange_type
	       ,'US MKT OPTION VAT'                                                                                              AS business_type
	       ,'0650060'                                                                                                        AS bizcode
	       ,'US MKT OPTION VAT COMMISSION'                                                                                   AS narrative
	       ,ds
	FROM trade_success_detail
	WHERE exchange_type = 'P'
	AND security_type = 8192
	AND fare9 - round(0.15 * fare1, 2) - round(0.15 * fare2, 2) - round(0.15 * fare4, 2) - round(0.15 * fare5, 2) - round(0.15 * fare6, 2) - round(0.15 * fare7, 2) - round(0.15 * farex, 2) - round(0.15 * fare8, 2) <> 0 
	UNION ALL
	SELECT  init_date                                      AS report_date
	       ,trade_date
	       ,sequence_no                                    AS ref_no
	       ,client_id
	       ,fund_account
	       ,'W'                                                   AS d_w
	       ,farex - round(0.15 * fare2, 2) - round(0.15 * fare3, 2) - round(0.15 * fare4, 2) - round(0.15 * fare5, 2) AS amount
	       ,money_type                                     AS ccy
	       ,exchange_type
	       ,'VAT Comm'                                     AS business_type
	       ,'0650211'                                      AS bizcode
	       ,'TDW MKT TXN VAT-COMM'                         AS narrative
	       ,ds
	FROM trade_success_detail
	WHERE exchange_type = 'SA'
	AND farex - round(0.15 * fare2, 2) - round(0.15 * fare3, 2) - round(0.15 * fare4, 2) - round(0.15 * fare5, 2) <> 0;
    """

    trade_success_detail_02 = f"""
    SELECT  report_date
           ,trade_date
           ,ref_no
           ,client_id
           ,fund_account
           ,`if`(bizcode = '0650211' AND cast(amount as decimal(32, 9)) < 0,'D',d_w)                              AS d_w
           ,abs(amount)                                                                                           AS amount
           ,ccy
           ,exchange_type
           ,`if`(bizcode = '0650211' AND cast(amount as decimal(32, 9)) < 0,'VAT Comm Adj',business_type)         AS business_type
           ,`if`(bizcode = '0650211' AND cast(amount as decimal(32, 9)) < 0,'0650216',bizcode)                    AS bizcode
           ,`if`(bizcode = '0650211' AND cast(amount as decimal(32, 9)) < 0,'ADJ TDW MKT TXN VAT-COMM',narrative) AS narrative
           ,ds
    FROM trade_success_detail_01
    UNION ALL
    SELECT  report_date
           ,trade_date
           ,ref_no
           ,client_id
           ,fund_account
           ,d_w
           ,ROUND(amount * 0.15, 2)                                                                    AS amount
           ,ccy
           ,exchange_type
           ,CASE WHEN bizcode IN ('0650036','0650037','0650038','0650039', '0650040') THEN 'US MKT VAT'
                 WHEN bizcode IN ('0650049','0650050','0650051','0650052','0650053','0650054','0650055', '0650056') THEN 'US MKT OPTION VAT'
                 WHEN bizcode = '0650207' THEN 'VAT Exchange fee'
                 WHEN bizcode = '0650208' THEN 'VAT Sett fee'
                 WHEN bizcode = '0650209' THEN 'VAT Safekeeping fee'
                 WHEN bizcode = '0650210' THEN 'VAT Clearing fee'  ELSE NULL END             AS business_type
           ,CASE WHEN bizcode IN ('0650036','0650037','0650038','0650039', '0650040') THEN '0650045'
                 WHEN bizcode IN ('0650049','0650050','0650051','0650052','0650053','0650054','0650055', '0650056') THEN '0650060'
                 WHEN bizcode = '0650207' THEN '0650212'
                 WHEN bizcode = '0650208' THEN '0650213'
                 WHEN bizcode = '0650209' THEN '0650214'
                 WHEN bizcode = '0650210' THEN '0650215'  ELSE NULL END                      AS bizcode
           ,CASE WHEN bizcode = '0650036' THEN 'US MKT TXN VAT TRADE SEC FEE'
                 WHEN bizcode = '0650037' THEN 'US MKT TXN VAT TRADE TRANSCATION FEE'
                 WHEN bizcode = '0650038' THEN 'US MKT TXN VAT TRADE PLATFORM FEE'
                 WHEN bizcode = '0650039' THEN 'US MKT TXN VAT TRADE SETTLEMENT FEE'
                 WHEN bizcode = '0650040' THEN 'US MKT TXN VAT TRADE CAT FEE'
                 WHEN bizcode = '0650049' THEN 'US MKT OPTION VAT SEC FEE'
                 WHEN bizcode = '0650050' THEN 'US MKT OPTION VAT TRANSCATION FEE'
                 WHEN bizcode = '0650051' THEN 'US MKT OPTION VAT PLATFORM FEE'
                 WHEN bizcode = '0650052' THEN 'US MKT OPTION VAT EXCHANGE FEE'
                 WHEN bizcode = '0650053' THEN 'US MKT OPTION VAT REGULATORY FEE'
                 WHEN bizcode = '0650054' THEN 'US MKT OPTION VAT OCC CLEARING FEE'
                 WHEN bizcode = '0650055' THEN 'US MKT OPTION VAT TRADE SETTLEMENT FEE'
                 WHEN bizcode = '0650056' THEN 'US MKT OPTION VAT CAT FEE'
                 WHEN bizcode = '0650207' THEN 'TDW MKT TXN VAT-EX FEE'
                 WHEN bizcode = '0650208' THEN 'TDW MKT TXN VAT-SETT FEE'
                 WHEN bizcode = '0650209' THEN 'TDW MKT TXN VAT-SAFEKEEP FEE'
                 WHEN bizcode = '0650210' THEN 'TDW MKT TXN VAT-CLEARING FEE'  ELSE NULL END AS narrative
           ,ds
    FROM trade_success_detail_01
    WHERE bizcode IN ('0650036', '0650037', '0650038', '0650039', '0650040', '0650049', '0650050', '0650051', '0650052', '0650053', '0650054', '0650055', '0650056', '0650207', '0650208', '0650209', '0650210');
    """

    trade_success_detail_03 = f"""
    SELECT  report_date
           ,trade_date
           ,ref_no
           ,client_id
           ,fund_account
           ,d_w
           ,amount
           ,ccy
           ,exchange_type
           ,business_type
           ,if(fund_account in {house_accounts} and exchange_type = 'SA', concat('0', cast((cast(bizcode as int) + 50) as string)), bizcode)  as bizcode
           ,if(fund_account in {house_accounts} and exchange_type = 'SA', concat(substr(narrative, 1, 8), 'MURABAHA', substr(narrative, 7)), narrative) as narrative
           ,ds
    FROM trade_success_detail_02
    WHERE amount <> 0;
    """

    # 结算方式、客户类型获取
    account_base_info = f"""
    select         
               CASE  WHEN org_flag = 3 THEN '{accountType[4]}'
                WHEN money_account_category=1 THEN '{accountType[1]}'
                WHEN money_account_category=2 THEN '{accountType[2]}'
                WHEN money_account_category=3 THEN '{accountType[3]}'
                ELSE money_account_category  END  as account_type 
                ,english_name
                ,fund_account 
                ,ds  
    from  {dws}.{account_base_info} 
    where ds <= '{start_date}'  
    and ds>='{last_trade_date}';
    """

    # 关联数据插入主表
    insert_sql = f'''
    insert overwrite table {ads}.{target_table} partition(ds)
    select 
       replace(success_detail.report_date,'-','')  --营业日期
       ,replace(success_detail.trade_date,'-','')  --交易日期
       ,success_detail.ref_no      --交易合同号
       ,success_detail.client_id   --客户号
       ,account_base.account_type   --客户类型
       ,success_detail.fund_account --资金号
       ,account_base.english_name --客户名
       ,success_detail.d_w --客户资金增加标志为D，客户资金资金减少标志为W
       ,success_detail.amount   --金额
       ,success_detail.ccy         --币种
       ,'ANB' as bank_name     --公司银行代码
       ,case success_detail.exchange_type when 'P'  then '6791095460370067'
                                          when 'SA' then '0191095460370016'
                                          else null end as bank_account   --公司银行账号
       ,success_detail.business_type     --交易类型
       ,'1000' as adviser_account
       ,success_detail.bizcode   --业务代码
       ,concat(success_detail.narrative,replace(success_detail.trade_date,'-',''))  as narrative --业务描述
       ,'' as input_person  --输入人
       ,'system' as created_by
       ,'system' as updated_by
       ,current_timestamp() as created_time
       ,current_timestamp() as updated_time
       ,success_detail.ds
      from trade_success_detail_03    success_detail
      left join account_base_info account_base on success_detail.fund_account=account_base.fund_account and success_detail.ds=account_base.ds
      left join {dws}.{pty_user_info} user_info on success_detail.client_id=user_info.client_id
      order by success_detail.trade_date,success_detail.ref_no,success_detail.business_type;
    '''

    ####==========================================================================Code========================================================================================================####

    # Create temporary view
    spark.sql(trade_success_detail).createOrReplaceTempView("trade_success_detail")
    spark.sql(trade_success_detail_01).createOrReplaceTempView("trade_success_detail_01")
    spark.sql(trade_success_detail_02).createOrReplaceTempView("trade_success_detail_02")
    spark.sql(trade_success_detail_03).createOrReplaceTempView("trade_success_detail_03")

    spark.sql(account_base_info).createOrReplaceTempView("account_base_info")

    # Load partition data
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql(insert_sql)


main()
