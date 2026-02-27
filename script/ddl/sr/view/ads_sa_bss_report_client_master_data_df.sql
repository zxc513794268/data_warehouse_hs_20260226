--@author:   junpeng.quan
--@time:     2024/3/3 11:58
--@version:  1.0.0
--@desc:     
--@modify:   

CREATE TABLE IF NOT EXISTS `sahm_ads`.`ads_sa_bss_report_client_master_data_df`(
     `sahm_id`                           VARCHAR(11)        COMMENT  'sahm_no'
    ,`id`                                VARCHAR(20)        COMMENT  '身份证号码'
    ,`id_type`                           VARCHAR(30)        COMMENT  '身份证类型'
    ,`id_expiry_date`                    VARCHAR(20)        COMMENT  '证件到期日'
    ,`csd_account_number`                VARCHAR(20)        COMMENT  'CSD账号'
    ,`name_arabic`                       VARCHAR(300)       COMMENT  '客户阿拉伯姓名'
    ,`eng_name`                          VARCHAR(500)       COMMENT  '客户英文名'
    ,`account_status`                    VARCHAR(20)        COMMENT  '客户状态'
    ,`account_opening_data`              VARCHAR(30)        COMMENT  '开户日期'
    ,`date_of_birth`                     VARCHAR(30)        COMMENT  '出生日期'
    ,`investor_type`                     VARCHAR(50)        COMMENT  '投资者类型'
    ,`nationality`                       VARCHAR(8)         COMMENT  '国籍'
    ,`gender`                            VARCHAR(20)        COMMENT  '性别'
    ,`init_risk`                         VARCHAR(20)        COMMENT  '初始评分等级'
    ,`finally_risk`                      VARCHAR(20)        COMMENT  '最终评分等级'
    ,`source_of_income`                  VARCHAR(300)       COMMENT  '收入来源'
    ,`opened_electronically_and_offline` VARCHAR(80)        COMMENT  '开户来源'
    ,`created_by`                        VARCHAR(64)        COMMENT  '创建人'
    ,`updated_by`                        VARCHAR(64)        COMMENT  '更新人'
    ,`created_time`                      DATETIME           COMMENT  '创建时间'
    ,`updated_time`                      DATETIME           COMMENT  '更新时间'
) ENGINE=OLAP
DUPLICATE KEY(sahm_id)
COMMENT "沙特报表-48号报表"
DISTRIBUTED BY HASH(sahm_id) BUCKETS 3;