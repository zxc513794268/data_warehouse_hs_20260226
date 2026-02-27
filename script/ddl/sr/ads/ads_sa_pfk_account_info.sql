CREATE TABLE sahm_ads.ads_sa_pfk_account_info
(
    member_id                 VARCHAR(64) COMMENT '用户ID',
    hs_no                     VARCHAR(64) COMMENT '华盛号',
    client_id                 VARCHAR(64) COMMENT '客户号',
    account_owner_id          VARCHAR(64) COMMENT 'bss id',
    approximate_annual_income INT COMMENT '年收入',
    approximate_net_worth     INT COMMENT '净值资产',
    source_of_income          VARCHAR(64) COMMENT '收入来源(可能有多个,逗号拼接)',
    investment_objective      INT COMMENT '投资目标',
    employment_status         INT COMMENT '就业状态',
    position_title            INT COMMENT '职位',
    id_no_end_date            VARCHAR(64) COMMENT '证件有效期结束',
    opened_date               VARCHAR(32) COMMENT '开户日期',
    birth_date                VARCHAR(32) COMMENT '出生日期',
    created_time              VARCHAR(64) COMMENT '数据写入hive时间',
    updated_time              VARCHAR(64) COMMENT '数据写入hive时间'
) ENGINE=OLAP
    PRIMARY  KEY(member_id)
    COMMENT '评分卡客户开户申请信息表'
DISTRIBUTED BY HASH(member_id) BUCKETS 3
PROPERTIES (
	"replication_num" = "3",
	"in_memory" = "false",
	"storage_format" = "DEFAULT",
	"enable_persistent_index" = "false",
	"compression" = "LZ4"
);

