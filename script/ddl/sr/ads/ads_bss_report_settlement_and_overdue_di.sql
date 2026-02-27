CREATE TABLE IF NOT EXISTS `sahm_ads`.`ads_bss_report_settlement_and_overdue_di`(
     business_date        DATE    NOT NULL COMMENT  '营业日期'
    ,actual_settlement_date INT   NOT NULL default '0'  COMMENT  '实际交收日期'
    ,intent_settlement_date INT   NOT NULL default '0'  COMMENT '预计交收日期'
    ,report_type          INT     COMMENT  '预期类型:overdue类型--1<<0,settlement of overdue类型--1<<1,Cancel or Void类型--1<<2,Settlement Report类型--1<<3,其余类型--0'
    ,actual_cancellation_date INT  NOT NULL default '0'   COMMENT  '实际取消日期'
    ,trade_date           INT            COMMENT  '交易日期:yyyyMMdd'
    ,stock_code           VARCHAR(100)   COMMENT  '股票代码'
    ,account_owner_id     BIGINT         COMMENT  '客户号'
    ,client_code          VARCHAR(300)   COMMENT  '客户号-资金号'
    ,trade_type           varchar(10)    COMMENT  '类型:trade/nonTrade'
    ,asset_account_id     BIGINT         COMMENT  '证券号'
    ,fund_account         BIGINT         COMMENT  '资金账号'
    ,sequence_no          bigint         COMMENT  '成交编号(即流水号)'
    ,bss_success_id       bigint         COMMENT  '成交订单id'
    ,dvp_sequence_number  VARCHAR(100)   COMMENT  '清算文件中的字段DVP_SEQUENCE_NUMBER'
    ,settlement_code      BIGINT         COMMENT  '结算编号'
    ,settlement_status    int            COMMENT  '交收状态1:指成功交收的,2:指待交收的,3:指交收失败的,4:指延迟交收的,5:取消,6:部分交收的'
    ,money_type           varchar(10)    COMMENT  '币种:USD/HKD/SAR等'
    ,entrust_bs           varchar(10)    COMMENT  '交易方向:B/S'
    ,original_settlement_quantity    DECIMAL(32,9)  COMMENT  '原交收数量'
    ,original_settlement_amount      DECIMAL(32,9)  COMMENT  '原交收金额'
    ,original_settlement_net_amount  DECIMAL(32,9)  COMMENT  '原交收金额(含费用)'
    ,estimated_settlement_quantity   DECIMAL(32,9)  COMMENT  '预计交收数量'
    ,estimated_settlement_amount     DECIMAL(32,9)  COMMENT  '预计交收金额'
    ,estimated_settlement_net_amount DECIMAL(32,9)  COMMENT  '预计交收金额(含费用)'
    ,actual_settlement_quantity      DECIMAL(32,9)  COMMENT  '实际/取消交收'
    ,actual_settlement_amount        DECIMAL(32,9)  COMMENT  '实际/取消交收金额'
    ,actual_settlement_net_amount    DECIMAL(32,9)  COMMENT  '实际/取消交收金额(含费用)'
    ,unsettled_quantity   DECIMAL(32,9)  COMMENT  '未交收数量'
    ,unsettled_amount     DECIMAL(32,9)  COMMENT  '未交收金额'
    ,unsettled_net_amount DECIMAL(32,9)  COMMENT  '未交收金额(含费用)'
    ,total_settle_quantity	     decimal(32,9) COMMENT  '累计交收数量'
    ,total_settle_amount         decimal(32,9)	COMMENT '累计交收金额（不含费用）'
    ,total_settle_net_amount     decimal(32,9)	COMMENT '累计交收金额（含费用）'
    ,total_settle_fee_amount     decimal(32,9)	COMMENT '累计交收费用'
    ,fare0                decimal(32,9)  COMMENT '佣金（沙特:Commission）'
    ,fare1                decimal(32,9)  COMMENT '印花税(沙特:CMA Fee)'
    ,fare2                decimal(32,9)  COMMENT '交易费(沙特:Exchange Fee)'
    ,fare3                decimal(32,9)  COMMENT '交易征费(沙特:Settlement Fee)'
    ,fare4                decimal(32,9)  COMMENT '待用1(沙特:SafeKeeping Fee)'
    ,fare5                decimal(32,9)  COMMENT '待用2(沙特:Clearing Fee)'
    ,fare6                decimal(32,9)  COMMENT '待用3'
    ,fare7                decimal(32,9)  COMMENT '待用4'
    ,fare8                decimal(32,9)  COMMENT '待用5'
    ,fare9                decimal(32,9)  COMMENT ''
    ,farex                decimal(32,9)  COMMENT '结算费(沙特:VAT)'
    ,farey                decimal(32,9)  COMMENT '未知费用(预留字段)'
    ,created_by           VARCHAR(50)    COMMENT  '创建人'
    ,updated_by           VARCHAR(50)    COMMENT  '更新人'
    ,created_time         DATETIME       COMMENT  '创建时间'
    ,updated_time         DATETIME       COMMENT  '更新时间'
)ENGINE=OLAP
DUPLICATE KEY(business_date,actual_settlement_date,intent_settlement_date)
COMMENT "201沙股延期交收报表"
PARTITION BY RANGE(business_date)(
    START ("2023-01-01") END ("2023-11-10") EVERY (INTERVAL 1 DAY)
)
DISTRIBUTED BY HASH(business_date) BUCKETS 3
PROPERTIES(
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "DAY",
    "dynamic_partition.end" = "5",
    "dynamic_partition.prefix" = "p"
);