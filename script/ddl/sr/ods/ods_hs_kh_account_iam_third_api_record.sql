CREATE TABLE if not exists `sahm_ods`.`ods_hs_kh_account_iam_third_api_record` (
  `id` bigint  COMMENT 'id',
  `apply_id` bigint  COMMENT '开户申请记录id',
  `member_id` bigint  COMMENT '会员id',
  `iam_type` tinyint  COMMENT '认证类型[1:身份证 2:邮箱+姓名]',
  `provider` tinyint  COMMENT '厂商[1:TCC 2.ELM 3.IDENFO]',
  `request_type` tinyint  COMMENT '请求类型 1.请求 2.回调',
  `service_type` varchar(765) COMMENT '第三方服务类型',
  `id_no` varchar(1536)  COMMENT '证件号码/邮箱',
  `iam_code` varchar(300)  COMMENT 'iam验证码',
  `api_status` tinyint  COMMENT '请求状态[0:待处理,1:请求成功,2:请求失败3:请求超时]',
  `api_err_msg` varchar(765) COMMENT '请求异常信息',
  `req_time` datetime  COMMENT '请求时间',
  `req_id` varchar(300)  COMMENT '请求id',
  `req_params` varchar(6144)  COMMENT '请求参数json',
  `resp_time` datetime  COMMENT '相应到达时间',
  `resp_id` varchar(300)  COMMENT '接收id',
  `resp_code` varchar(300)  COMMENT '业务结果代码',
  `resp_info` VARCHAR(65000) COMMENT '业务相关信息json',
  `created_by` varchar(150)  COMMENT '创建人',
  `created_time` datetime  COMMENT '创建时间',
  `updated_by` varchar(150)  COMMENT '更新人',
  `updated_time` datetime  COMMENT '更新时间',
  `biz_type` tinyint  COMMENT '业务类型[1:开户申请  2:资料修改 3:rekyc'
)ENGINE=olap
PRIMARY KEY(`id`)
DISTRIBUTED BY HASH(`id`)
PROPERTIES (
"replication_num" = "3",
"in_memory" = "false",
"storage_format" = "DEFAULT",
"enable_persistent_index" = "true",
"compression" = "LZ4"
);