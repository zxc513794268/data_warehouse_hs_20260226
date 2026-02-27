create external table  sahm_dwd.dwd_sas_trd_us_execution_report_di ( 
`ID` bigint  COMMENT "主键ID" ,
`ORDER_ID_FROM_PARTY` string  COMMENT "对方订单id" ,
`ORDER_ID_TO_PARTY` string  COMMENT "我方订单id" ,
`EXEC_ID` string  COMMENT "执行报告id" ,
`EXEC_TRANS_TYPE` string  COMMENT "交易类型" ,
`EXEC_REF_ID` string  COMMENT "源执行报告id" ,
`ORDER_STATUS` string  COMMENT "订单状态" ,
`ORDER_REJECT_REASON` string  COMMENT "订单拒绝原因" ,
`EXEC_TYPE` string  COMMENT "执行报告类型" ,
`LEAVES_QUANTITY` decimal(32,9)  COMMENT "剩余股数" ,
`SETTLEMENT_TYPE` string  COMMENT "结算类型" ,
`STOCK_CODE` string  COMMENT "证券的编码" ,
`SIDE` string  COMMENT "交易方向（买卖）" ,
`ORDER_QUANTITY` decimal(32,9)  COMMENT "订单股数" ,
`ORDER_TYPE` string  COMMENT "订单类型" ,
`PRICE` decimal(32,9)  COMMENT "订单价格" ,
`STOP_PRICE` decimal(32,9)  COMMENT "止损价" ,
`TIME_IN_FORCE` string  COMMENT "订单时效" ,
`ORDER_CAPACITY` string  COMMENT "订单容量" ,
`LAST_SHARES` bigint  COMMENT "最新一笔成交股数" ,
`LAST_PRICE` decimal(32,9)  COMMENT "最新一笔成交价格" ,
`CUMULATIVE_QUANTITY` decimal(32,9)  COMMENT "累计成交数" ,
`AVERAGE_PRICE` decimal(32,9)  COMMENT "当前成交均价" ,
`TRANSACT_TIME` string  COMMENT "交易时间" ,
`TEXT` string  COMMENT "提示内容" ,
`CLEARING_FIRM` string  COMMENT "清算公司" ,
`CLEARING_ACCOUNT` string  COMMENT "清算账号" ,
`STOCK_TYPE` string  COMMENT "证券类型" ,
`PUT_OR_CALL` int  COMMENT "期权的认购、认沽" ,
`STRIKE_PRICE` decimal(32,9)  COMMENT "期权的预购价格" ,
`MATURITY_MONTH_YEAR` int  COMMENT "到期年月" ,
`MATURITY_DAY` int  COMMENT "到期日" ,
`SECURITY_EXCHANGE` string  COMMENT "证券所归属的交易所" ,
`EX_DESTINATION` string  COMMENT "进行交易的交易所" ,
`LAST_MARKET` string  COMMENT "最新一笔交易的市场" ,
`CUSTOMER_OR_FIRM` string  COMMENT "个人或公司" ,
`COMBO_LEG_INFO` string  COMMENT "多腿订单的组合信息" ,
`PIP_EXCHANGES` string  COMMENT "PIP订单涉及到多个交易所" ,
`ACCOUNT` string  COMMENT "交易账户" ,
`ORIGIN_ORDER_ID_TO_PARTY` string  COMMENT "我方源订单id" ,
`TRADING_CLASS` string  COMMENT "期权符号" ,
`STATUS` int  COMMENT "执行报告处理状态" ,
`VERIFY_MD5` string  COMMENT "有效签名串" ,
`FLAG_BIT` bigint  COMMENT "位移标记" ,
`FEATURES` string  COMMENT "扩展json数据结构" ,
`CREATE_TIME_UTC` string  COMMENT "创建时间" ,
`UPDATE_TIME_UTC` string  COMMENT "修改时间" ,
`TRADE_DATE` string  COMMENT "交易日期,格式类似20171019" ,
`MSG_TYPE` string  COMMENT "消息类型" ,
`CXL_REJ_RESPONSE_TO` string  COMMENT "拒绝响应的请求类型" ,
`CXL_REJ_REASON` int  COMMENT "拒绝响应原因" ,
`REJECT_TEXT` string  COMMENT "拒绝的具体原因" ,
`TRADE_PLATFORM` int  COMMENT "交易平台" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_trd_us_execution_report_di' 