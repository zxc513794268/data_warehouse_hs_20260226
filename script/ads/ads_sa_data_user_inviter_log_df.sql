-- # 程序名称 : ads_sa_data_user_inviter_log_df.py
-- # 程序版本 : V1.00
-- # 功能描述 : ads层开发脚本StorageLevel
-- # 业务描述 : 邀请人邀请情况统计表
-- # 执行频率 ：每日
-- # @Author : harry.he
-- # @Time   : 2023.06.15
-- # 数据来源 : 获客每日情况表：sahm_ads.ads_sa_data_user_invite_relation_data_agg_di
-- #
-- # **************************************************************************************************
insert overwrite table sahm_ads.ads_sa_data_user_inviter_log_df
select max(inviter_be_invited) as inviter_be_invited,
       -- 邀请人是否被邀请
       inviter_id,
       -- 邀请人ID
       sum(reg_cnt)            as reg_num,
       -- 完成注册数
       sum(open_cnt)           as open_num,
       -- 完成开户数
       sum(assets_in_cnt)      as assets_in_num,
       -- 完成入资数
       sum(assets_in_standard) as assets_in_standard_num
       -- 首入资达标数
from sahm_ads.ads_sa_data_user_invite_relation_data_agg_di
group by inviter_id;