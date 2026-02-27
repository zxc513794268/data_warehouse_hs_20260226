/*
@author:   junpeng.quan
@time:     2025/3/19 16:51
@version:  1.0.0
@desc:     
@modify:   
*/


USE sahm_ads;

DROP VIEW IF EXISTS ads_sa_user_profile_inviter_data_view;

CREATE VIEW ads_sa_user_profile_inviter_data_view
            (
             id COMMENT '业务自增Id',
             member_id COMMENT '邀请人用户Id',
             invited_member_id COMMENT '受邀人人用户ID',
             inviter_code COMMENT '邀请人的码',
             source_type COMMENT '来源类型[1:链接邀请码,2:手填邀请码,3:顺延邀请关系]',
             invited_node COMMENT '受邀节点[1:注册,2:开户,3:转入资产]',
             activity_id COMMENT '活动id',
             activity_channel COMMENT '活动渠道号',
             invite_biz_type COMMENT '邀请业务类型[1:普通邀请业务]',
             sell_client COMMENT '客户端类型',
             flag_bit COMMENT '位运算符标识',
             status COMMENT '状态[0:待确认,1:已确认]',
             deleted COMMENT '作废[0:有效,1:作废]',
             remark COMMENT '备注',
             features COMMENT '扩展字段',
             features_version COMMENT '扩展字段版本号',
             created_by COMMENT '创建人',
             created_time COMMENT '创建时间',
             updated_by COMMENT '更新人',
             updated_time COMMENT '更新时间',
             load_time COMMENT '加载时间',
             source_sys_ident COMMENT '源系统简称',
             source_inst COMMENT '源系统名称',
             source_eng_tab_name COMMENT '源系统表名',
             ds COMMENT '分区键'
                )
AS
SELECT id
     , inviter_member_id           AS member_id
     , member_id                   AS invited_member_id
     , inviter_code
     , source_type
     , invited_node
     , activity_id
     , activity_channel
     , invite_biz_type
     , sell_client
     , flag_bit
     , status
     , deleted
     , remark
     , features
     , features_version
     , created_by
     , created_time
     , updated_by
     , updated_time
     , load_time
     , source_sys_ident
     , source_inst
     , source_eng_tab_name
     , SUBSTR(created_time, 1, 10) AS ds
FROM sahm_dwd.dwd_sa_mkt_member_invitation_df;