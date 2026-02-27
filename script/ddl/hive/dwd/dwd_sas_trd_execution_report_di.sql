create external table  sahm_dwd.dwd_sas_trd_execution_report_di ( 
`ID` bigint  COMMENT "主键id" ,
`ORDER_ID_TO_PARTY` bigint  COMMENT "发送方订单ID" ,
`ORDER_ID_FROM_PARTY` string  COMMENT "对手方订单ID" ,
`ORIGIN_ORDERID_TO_PARTY` bigint  COMMENT "源单id(主要是撤单的原始单ID)" ,
`TRADE_MATCHID_FROM_PARTY` string  COMMENT "None" ,
`EXECID_FROM_PARTY` string  COMMENT "None" ,
`NO_PARTY_IDS` string  COMMENT "None" ,
`PARTY_ID` string  COMMENT "None" ,
`PARTY_ID_SOURCE` string  COMMENT "None" ,
`PARTY_ROLE` string  COMMENT "None" ,
`SECURITY_ID_SOURCE` string  COMMENT "None" ,
`SECURITY_EXCHANGE` string  COMMENT "None" ,
`ORDER_TYPE` string  COMMENT "None" ,
`TIME_IN_FORCE` string  COMMENT "None" ,
`TRADE_SIDE` int  COMMENT "None" ,
`QUANTITY` decimal(32,9)  COMMENT "订单交易股票数量" ,
`PRICE` decimal(32,9)  COMMENT "订单提交委托价格" ,
`TRANSACT_TIME` string  COMMENT "None" ,
`ORDER_CAPACITY` string  COMMENT "None" ,
`ORDER_RESTRICTIONS` string  COMMENT "None" ,
`MAX_PRICE_LEVELS` string  COMMENT "None" ,
`POSITION_EFFECT` string  COMMENT "None" ,
`ORDER_STATUS` string  COMMENT "订单状态 0:新订单;1:订单部分完成;2:订单完成;4:订单取消;c:订单超时" ,
`EXEC_TYPE` string  COMMENT "执行类型 F:交易订单;5:替换订单;c:订单超时;4:取消订单;8:订单拒绝;8:接收订单" ,
`TRADE_PRICE` decimal(32,9)  COMMENT "交易价格" ,
`TRADE_QUANTITY` decimal(32,9)  COMMENT "交易数量" ,
`TRADE_MATCH_TYPE` string  COMMENT "None" ,
`ORDER_CATEGORY` string  COMMENT "None" ,
`COPY_MSG_INDICATOR` string  COMMENT "None" ,
`EXEC_RESTATEMENT_REASON` string  COMMENT "None" ,
`ORDER_REJECT_REASON` string  COMMENT "None" ,
`CUMULATIVE_QUANTITY` decimal(32,9)  COMMENT "None" ,
`LEAVES_QUANTITY` decimal(32,9)  COMMENT "None" ,
`TEXT` string  COMMENT "None" ,
`STATUS` int  COMMENT "None" ,
`LOT_TYPE` string  COMMENT "1=Odd lot 2=Round lot" ,
`VERIFY_MD5` string  COMMENT "有效签名串" ,
`FLAG_BIT` bigint  COMMENT "位移标记" ,
`FEATURES` string  COMMENT "扩展json数据结构" ,
`CREATE_TIME_UTC` string  COMMENT "创建时间" ,
`UPDATE_TIME_UTC` string  COMMENT "修改时间" ,
`STOCK_CODE` string  COMMENT "股票代码" ,
`TRADE_DATE` string  COMMENT "交易日期,格式类似20171019" ,
`MSG_TYPE` string  COMMENT "消息类型" ,
`REF_SEQ_NUM` bigint  COMMENT "拒绝消息的序列号" ,
`CXL_REJ_RESPONSE_TO` string  COMMENT "拒绝响应的请求类型" ,
`CXL_REJ_REASON` int  COMMENT "拒绝响应原因" ,
`BUSINESS_REJECT_REASON` int  COMMENT "业务拒绝的原因" ,
`REJECT_TEXT` string  COMMENT "拒绝的具体原因" ,
`TRADE_PLATFORM` int  COMMENT "交易平台" ,
`EXEC_REF_ID` string  COMMENT "对方源报文ID" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_trd_execution_report_di' 