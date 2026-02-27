create external table  sahm_dwd.dwd_sas_agt_margin_ratio_di ( 
`ID` bigint  COMMENT "主键id" ,
`EXCHANGE_TYPE` string  COMMENT "市场",
`CURRENCY` string  COMMENT "币种",
`MARKET` int  COMMENT "市场:hk=1,america=2,sau=8" ,
`STOCK_ID` bigint  COMMENT "证券ID" ,
`STOCK_CODE` string  COMMENT "证券代码" ,
`STOCK_NAME` string  COMMENT "证券名称" ,
`FINANCING_LIMIT` decimal(32,9)  COMMENT "融资额度（原有字段）" ,
`MARGIN_RATIO` decimal(32,9)  COMMENT "孖展比率：0<=取值范围<=10（原有字段）" ,
`PRICE_CEILING` decimal(32,9)  COMMENT "价格上限" ,
`MARGIN_CTRL` int  COMMENT "孖展控制:正常normal=1,异常forbid=2" ,
`EFFECTIVE_DATE` string  COMMENT "生效日期" ,
`EXPIRATION_DATE` string  COMMENT "失效日期" ,
`VERIFY_MD5` string  COMMENT "有效签名串" ,
`FLAG_BIT` bigint  COMMENT "位移标记" ,
`FEATURES` string  COMMENT "扩展son数据结构" ,
`CREATE_TIME_UTC` string  COMMENT "创建时间" ,
`UPDATE_TIME_UTC` string  COMMENT "修改时间" ,
`SHORT_MARGIN_RATIO` decimal(32,9)  COMMENT "融券保证金比率（原有字段）" ,
`SECURITY_STATUS` int  COMMENT "证券状态（废弃）" ,
`MONEY_TYPE` int  COMMENT "币种" ,
`STATUS` int  COMMENT "状态:正常normal=0,删除deleted=1" ,
`MARGIN_SWITCH` int  COMMENT "是否可孖展:notSetup=0,open=1,close=-1" ,
`INIT_MARGIN_RATIO` decimal(32,9)  COMMENT "孖展初始保证金比例" ,
`KEEP_MARGIN_RATIO` decimal(32,9)  COMMENT "孖展维持保证金比例" ,
`SHORT_SWITCH` int  COMMENT "是否可沽空:notSetup=0,open=1,close=-1" ,
`INIT_SHORT_MARGIN_RATIO` decimal(32,9)  COMMENT "沽空初始保证金比例" ,
`KEEP_SHORT_MARGIN_RATIO` decimal(32,9)  COMMENT "沽空维持保证金比例" ,
`IB_SHORT_INTEREST_RATE` decimal(32,9)  COMMENT "ib卖空利率" ,
`SHORT_REMAINING_QUANTITY` decimal(32,9)  COMMENT "剩余可卖空数量" ,
`ACCOUNT_MARGIN_LIMIT_QUANTITY` decimal(32,9)  COMMENT "单个用户最大可融券数量" ,
`SHORT_INTEREST_DAYS` int  COMMENT "卖空利率计息天数" ,
`SHORT_INTEREST_TYPE` int  COMMENT "卖空利率基准" ,
`SETTLE_MARGIN_RATIO` decimal(32,9)  COMMENT "卖空-T日终保证金比率" ,
`BALANCE_LOG_DATE` string  COMMENT "营业日" ,
`TRADE_DATE` string  COMMENT "交易日" ,
`OPERATOR_ID` bigint  COMMENT "操作员id" ,
`OPERATOR_NAME` string  COMMENT "操作员名称" ,
`LOGIN_ID` string  COMMENT "操作员登录名" ,
`OPERATION_TIME` string  COMMENT "操作时间" ,
`SHORT_INTEREST_RATE` decimal(32,9)  COMMENT "卖空利率" ,
`NOTES` string  COMMENT "备注" ,
`MODE_TYPE` int  COMMENT "保证金类型:未设置=0,AV=1,PV=2" ,
`PURCHASE_FORMULA_TYPE` int  COMMENT "购买力公式类型:0-无限制;1-现金购买力(目前只在沙股及IM比例为100%情况下有这一设定)" ,
`VCS_SHORT_INTEREST_RATE` decimal(32,9)  COMMENT "VCS融券利率" ,
`VCS_SHORT_REMAINING_QUANTITY` decimal(32,9)  COMMENT "VCS剩余可卖空数量" ,
`VT_SHORT_INTEREST_RATE` decimal(32,9)  COMMENT "VT融券利率" ,
`VT_SHORT_REMAINING_QUANTITY` decimal(32,9)  COMMENT "VT剩余可卖空数量" ,
`IB_SHORT_REMAINING_QUANTITY` decimal(32,9)  COMMENT "IB剩余可卖空数量" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_agt_margin_ratio_di' 