/*
@author:   junpeng.quan
@time:     2024/12/12 11:45
@version:  1.0.0
@desc:     沙特用户画像-卡券行为事件
@source:

*/

-- 卡券下发事件
DROP VIEW IF EXISTS sahm_ads.ads_sa_user_profile_member_coupon_issued_view;

CREATE VIEW sahm_ads.ads_sa_user_profile_member_coupon_issued_view
            (
             id COMMENT '记录id',
             exchange_type COMMENT '市场',
             member_id COMMENT 'member_id[hs_core member表记录id]',
             hs_no COMMENT '用户账号[hs_core member表hs_no]',
             coupon_template_id COMMENT '卡券id [coupon_template表记录id]',
             market_type COMMENT '市场类型 [0:全部市场 1:港股 2:美股 3:A股 4:沙股]',
             coupon_type COMMENT '卡券类型 [1:佣金折扣卡 2:行情卡 3: 股票卡](coupon_template表 type)',
             effective_way COMMENT '生效方式[0: 手动生效 1:自动生效]',
             status COMMENT '使用状态 [0:作废 1:未兑换 2:兑换中 3:已兑换 4:已失效]',
             begin_time COMMENT '用户卡券有效期-开始时间',
             end_time COMMENT '用户卡券有效期-结束时间',
             activated COMMENT '用户卡券是否激活',
             activated_time COMMENT '用户卡券激活时间',
             delay_days COMMENT '延迟生效天数',
             source_type COMMENT '来源类型 [0:活动系统发放 1:活动人工补发]',
             source_id COMMENT '来源id业务方调用必传各自业务id',
             activity_id COMMENT '活动id',
             mission_set_id COMMENT '任务集id',
             mission_set_expired COMMENT '任务集是否失效',
             exchanged_time COMMENT '兑换时间',
             credited COMMENT '兑换是否已到账[0:否 1:是]',
             arrival_time COMMENT '到账时间',
             remark COMMENT '备注[后台使用作废功能一定要有备注]',
             exchange_stock_code COMMENT '兑换股票代码 (冗余字段)',
             created_time COMMENT '创建时间',
             created_by COMMENT '创建人',
             updated_time COMMENT '更新时间',
             updated_by COMMENT '更新人',
             load_time COMMENT '加载时间',
             source_sys_ident COMMENT '源系统简称',
             source_inst COMMENT '源系统名称',
             source_eng_tab_name COMMENT '源系统表名',
             ds COMMENT '分区键'
                )
AS
SELECT id
     , exchange_type
     , member_id
     , hs_no
     , coupon_template_id
     , market_type
     , coupon_type
     , effective_way
     , status
     , begin_time
     , end_time
     , activated
     , activated_time
     , delay_days
     , source_type
     , source_id
     , activity_id
     , mission_set_id
     , mission_set_expired
     , exchanged_time
     , credited
     , arrival_time
     , remark
     , exchange_stock_code
     , created_time
     , created_by
     , updated_time
     , updated_by
     , load_time
     , source_sys_ident
     , source_inst
     , source_eng_tab_name
     , SUBSTR(created_time, 1, 10) AS ds
FROM sahm_dwd.dwd_mkt_member_coupon_df;


-- 卡券兑换事件
DROP VIEW IF EXISTS sahm_ads.ads_sa_user_profile_member_coupon_exchanged_view;

CREATE VIEW sahm_ads.ads_sa_user_profile_member_coupon_exchanged_view
            (
             id COMMENT '记录id',
             exchange_type COMMENT '市场',
             member_id COMMENT 'member_id[hs_core member表记录id]',
             hs_no COMMENT '用户账号[hs_core member表hs_no]',
             coupon_template_id COMMENT '卡券id [coupon_template表记录id]',
             market_type COMMENT '市场类型 [0:全部市场 1:港股 2:美股 3:A股 4:沙股]',
             coupon_type COMMENT '卡券类型 [1:佣金折扣卡 2:行情卡 3: 股票卡](coupon_template表 type)',
             effective_way COMMENT '生效方式[0: 手动生效 1:自动生效]',
             status COMMENT '使用状态 [0:作废 1:未兑换 2:兑换中 3:已兑换 4:已失效]',
             begin_time COMMENT '用户卡券有效期-开始时间',
             end_time COMMENT '用户卡券有效期-结束时间',
             activated COMMENT '用户卡券是否激活',
             activated_time COMMENT '用户卡券激活时间',
             delay_days COMMENT '延迟生效天数',
             source_type COMMENT '来源类型 [0:活动系统发放 1:活动人工补发]',
             source_id COMMENT '来源id业务方调用必传各自业务id',
             activity_id COMMENT '活动id',
             mission_set_id COMMENT '任务集id',
             mission_set_expired COMMENT '任务集是否失效',
             exchanged_time COMMENT '兑换时间',
             credited COMMENT '兑换是否已到账[0:否 1:是]',
             arrival_time COMMENT '到账时间',
             remark COMMENT '备注[后台使用作废功能一定要有备注]',
             exchange_stock_code COMMENT '兑换股票代码 (冗余字段)',
             created_time COMMENT '创建时间',
             created_by COMMENT '创建人',
             updated_time COMMENT '更新时间',
             updated_by COMMENT '更新人',
             load_time COMMENT '加载时间',
             source_sys_ident COMMENT '源系统简称',
             source_inst COMMENT '源系统名称',
             source_eng_tab_name COMMENT '源系统表名',
             ds COMMENT '分区键'
                )
AS
SELECT id
     , exchange_type
     , member_id
     , hs_no
     , coupon_template_id
     , market_type
     , coupon_type
     , effective_way
     , status
     , begin_time
     , end_time
     , activated
     , activated_time
     , delay_days
     , source_type
     , source_id
     , activity_id
     , mission_set_id
     , mission_set_expired
     , exchanged_time
     , credited
     , arrival_time
     , remark
     , exchange_stock_code
     , created_time
     , created_by
     , updated_time
     , updated_by
     , load_time
     , source_sys_ident
     , source_inst
     , source_eng_tab_name
     , SUBSTR(exchanged_time, 1, 10) AS ds
FROM sahm_dwd.dwd_mkt_member_coupon_df;

-- 卡券到期事件
DROP VIEW IF EXISTS sahm_ads.ads_sa_user_profile_member_coupon_expired_view;

CREATE VIEW sahm_ads.ads_sa_user_profile_member_coupon_expired_view
            (
             id COMMENT '记录id',
             exchange_type COMMENT '市场',
             member_id COMMENT 'member_id[hs_core member表记录id]',
             hs_no COMMENT '用户账号[hs_core member表hs_no]',
             coupon_template_id COMMENT '卡券id [coupon_template表记录id]',
             market_type COMMENT '市场类型 [0:全部市场 1:港股 2:美股 3:A股 4:沙股]',
             coupon_type COMMENT '卡券类型 [1:佣金折扣卡 2:行情卡 3: 股票卡](coupon_template表 type)',
             effective_way COMMENT '生效方式[0: 手动生效 1:自动生效]',
             status COMMENT '使用状态 [0:作废 1:未兑换 2:兑换中 3:已兑换 4:已失效]',
             begin_time COMMENT '用户卡券有效期-开始时间',
             end_time COMMENT '用户卡券有效期-结束时间',
             activated COMMENT '用户卡券是否激活',
             activated_time COMMENT '用户卡券激活时间',
             delay_days COMMENT '延迟生效天数',
             source_type COMMENT '来源类型 [0:活动系统发放 1:活动人工补发]',
             source_id COMMENT '来源id业务方调用必传各自业务id',
             activity_id COMMENT '活动id',
             mission_set_id COMMENT '任务集id',
             mission_set_expired COMMENT '任务集是否失效',
             exchanged_time COMMENT '兑换时间',
             credited COMMENT '兑换是否已到账[0:否 1:是]',
             arrival_time COMMENT '到账时间',
             remark COMMENT '备注[后台使用作废功能一定要有备注]',
             exchange_stock_code COMMENT '兑换股票代码 (冗余字段)',
             created_time COMMENT '创建时间',
             created_by COMMENT '创建人',
             updated_time COMMENT '更新时间',
             updated_by COMMENT '更新人',
             load_time COMMENT '加载时间',
             source_sys_ident COMMENT '源系统简称',
             source_inst COMMENT '源系统名称',
             source_eng_tab_name COMMENT '源系统表名',
             ds COMMENT '分区键'
                )
AS
SELECT id
     , exchange_type
     , member_id
     , hs_no
     , coupon_template_id
     , market_type
     , coupon_type
     , effective_way
     , status
     , begin_time
     , end_time
     , activated
     , activated_time
     , delay_days
     , source_type
     , source_id
     , activity_id
     , mission_set_id
     , mission_set_expired
     , exchanged_time
     , credited
     , arrival_time
     , remark
     , exchange_stock_code
     , created_time
     , created_by
     , updated_time
     , updated_by
     , load_time
     , source_sys_ident
     , source_inst
     , source_eng_tab_name
     , SUBSTR(end_time, 1, 10) AS ds
FROM sahm_dwd.dwd_mkt_member_coupon_df;


-- 插入画像的配置表中
INSERT INTO hs_portrait.portrait_event_table ( table_name
                                             , `type`
                                             , status
                                             , column_info
                                             , remark
                                             , deleted
                                             , created_by
                                             , create_time
                                             , updated_by
                                             , update_time)
VALUES ( 'ads_sa_user_profile_member_coupon_issued_view'
       , 2
       , 1
       , '[{"column": "id", "COMMENT": "记录id", "dataType": "bigint"}, {"column": "exchange_type", "COMMENT": "市场", "dataType": "string"}, {"column": "member_id", "COMMENT": "member_id[hs_core member表记录id]", "dataType": "bigint"}, {"column": "hs_no", "COMMENT": "用户账号[hs_core member表hs_no]", "dataType": "string"}, {"column": "coupon_template_id", "COMMENT": "卡券id [coupon_template表记录id]", "dataType": "bigint"}, {"column": "market_type", "COMMENT": "市场类型 [0:全部市场 1:港股 2:美股 3:A股 4:沙股]", "dataType": "int"}, {"column": "coupon_type", "COMMENT": "卡券类型 [1:佣金折扣卡 2:行情卡 3: 股票卡](coupon_template表 type)", "dataType": "int"}, {"column": "effective_way", "COMMENT": "生效方式[0: 手动生效 1:自动生效]", "dataType": "int"}, {"column": "status", "COMMENT": "使用状态 [0:作废 1:未兑换 2:兑换中 3:已兑换 4:已失效]", "dataType": "int"}, {"column": "begin_time", "COMMENT": "用户卡券有效期-开始时间", "dataType": "string"}, {"column": "end_time", "COMMENT": "用户卡券有效期-结束时间", "dataType": "string"}, {"column": "activated", "COMMENT": "用户卡券是否激活", "dataType": "int"}, {"column": "activated_time", "COMMENT": "用户卡券激活时间", "dataType": "string"}, {"column": "delay_days", "COMMENT": "延迟生效天数", "dataType": "int"}, {"column": "source_type", "COMMENT": "来源类型 [0:活动系统发放 1:活动人工补发]", "dataType": "int"}, {"column": "source_id", "COMMENT": "来源id业务方调用必传各自业务id", "dataType": "bigint"}, {"column": "activity_id", "COMMENT": "活动id", "dataType": "bigint"}, {"column": "mission_set_id", "COMMENT": "任务集id", "dataType": "bigint"}, {"column": "mission_set_expired", "COMMENT": "任务集是否失效", "dataType": "int"}, {"column": "exchanged_time", "COMMENT": "兑换时间", "dataType": "string"}, {"column": "credited", "COMMENT": "兑换是否已到账[0:否 1:是]", "dataType": "int"}, {"column": "arrival_time", "COMMENT": "到账时间", "dataType": "string"}, {"column": "remark", "COMMENT": "备注[后台使用作废功能一定要有备注]", "dataType": "string"}, {"column": "exchange_stock_code", "COMMENT": "兑换股票代码 (冗余字段)", "dataType": "string"}, {"column": "created_time", "COMMENT": "创建时间", "dataType": "string"}, {"column": "created_by", "COMMENT": "创建人", "dataType": "string"}, {"column": "updated_time", "COMMENT": "更新时间", "dataType": "string"}, {"column": "updated_by", "COMMENT": "更新人", "dataType": "string"}, {"column": "load_time", "COMMENT": "加载时间", "dataType": "string"}, {"column": "source_sys_ident", "COMMENT": "源系统简称", "dataType": "string"}, {"column": "source_inst", "COMMENT": "源系统名称", "dataType": "string"}, {"column": "source_eng_tab_name", "COMMENT": "源系统表名", "dataType": "string"}, {"column": "ds", "COMMENT": "分区", "dataType": "string"}]'
       , '用户画像标签-卡券下发事件'
       , 0
       , 'junpeng.quan'
       , CURRENT_TIMESTAMP()
       , 'junpeng.quan'
       , CURRENT_TIMESTAMP());


-- 插入画像的配置表中
INSERT INTO hs_portrait.portrait_event_table ( table_name
                                             , `type`
                                             , status
                                             , column_info
                                             , remark
                                             , deleted
                                             , created_by
                                             , create_time
                                             , updated_by
                                             , update_time)
VALUES ( 'ads_sa_user_profile_member_coupon_exchanged_view'
       , 2
       , 1
       , '[{"column": "id", "COMMENT": "记录id", "dataType": "bigint"}, {"column": "exchange_type", "COMMENT": "市场", "dataType": "string"}, {"column": "member_id", "COMMENT": "member_id[hs_core member表记录id]", "dataType": "bigint"}, {"column": "hs_no", "COMMENT": "用户账号[hs_core member表hs_no]", "dataType": "string"}, {"column": "coupon_template_id", "COMMENT": "卡券id [coupon_template表记录id]", "dataType": "bigint"}, {"column": "market_type", "COMMENT": "市场类型 [0:全部市场 1:港股 2:美股 3:A股 4:沙股]", "dataType": "int"}, {"column": "coupon_type", "COMMENT": "卡券类型 [1:佣金折扣卡 2:行情卡 3: 股票卡](coupon_template表 type)", "dataType": "int"}, {"column": "effective_way", "COMMENT": "生效方式[0: 手动生效 1:自动生效]", "dataType": "int"}, {"column": "status", "COMMENT": "使用状态 [0:作废 1:未兑换 2:兑换中 3:已兑换 4:已失效]", "dataType": "int"}, {"column": "begin_time", "COMMENT": "用户卡券有效期-开始时间", "dataType": "string"}, {"column": "end_time", "COMMENT": "用户卡券有效期-结束时间", "dataType": "string"}, {"column": "activated", "COMMENT": "用户卡券是否激活", "dataType": "int"}, {"column": "activated_time", "COMMENT": "用户卡券激活时间", "dataType": "string"}, {"column": "delay_days", "COMMENT": "延迟生效天数", "dataType": "int"}, {"column": "source_type", "COMMENT": "来源类型 [0:活动系统发放 1:活动人工补发]", "dataType": "int"}, {"column": "source_id", "COMMENT": "来源id业务方调用必传各自业务id", "dataType": "bigint"}, {"column": "activity_id", "COMMENT": "活动id", "dataType": "bigint"}, {"column": "mission_set_id", "COMMENT": "任务集id", "dataType": "bigint"}, {"column": "mission_set_expired", "COMMENT": "任务集是否失效", "dataType": "int"}, {"column": "exchanged_time", "COMMENT": "兑换时间", "dataType": "string"}, {"column": "credited", "COMMENT": "兑换是否已到账[0:否 1:是]", "dataType": "int"}, {"column": "arrival_time", "COMMENT": "到账时间", "dataType": "string"}, {"column": "remark", "COMMENT": "备注[后台使用作废功能一定要有备注]", "dataType": "string"}, {"column": "exchange_stock_code", "COMMENT": "兑换股票代码 (冗余字段)", "dataType": "string"}, {"column": "created_time", "COMMENT": "创建时间", "dataType": "string"}, {"column": "created_by", "COMMENT": "创建人", "dataType": "string"}, {"column": "updated_time", "COMMENT": "更新时间", "dataType": "string"}, {"column": "updated_by", "COMMENT": "更新人", "dataType": "string"}, {"column": "load_time", "COMMENT": "加载时间", "dataType": "string"}, {"column": "source_sys_ident", "COMMENT": "源系统简称", "dataType": "string"}, {"column": "source_inst", "COMMENT": "源系统名称", "dataType": "string"}, {"column": "source_eng_tab_name", "COMMENT": "源系统表名", "dataType": "string"}, {"column": "ds", "COMMENT": "分区", "dataType": "string"}]'
       , '用户画像标签-卡券兑换事件'
       , 0
       , 'junpeng.quan'
       , CURRENT_TIMESTAMP()
       , 'junpeng.quan'
       , CURRENT_TIMESTAMP());


-- 插入画像的配置表中
INSERT INTO hs_portrait.portrait_event_table ( table_name
                                             , `type`
                                             , status
                                             , column_info
                                             , remark
                                             , deleted
                                             , created_by
                                             , create_time
                                             , updated_by
                                             , update_time)
VALUES ( 'ads_sa_user_profile_member_coupon_expired_view'
       , 2
       , 1
       , '[{"column": "id", "COMMENT": "记录id", "dataType": "bigint"}, {"column": "exchange_type", "COMMENT": "市场", "dataType": "string"}, {"column": "member_id", "COMMENT": "member_id[hs_core member表记录id]", "dataType": "bigint"}, {"column": "hs_no", "COMMENT": "用户账号[hs_core member表hs_no]", "dataType": "string"}, {"column": "coupon_template_id", "COMMENT": "卡券id [coupon_template表记录id]", "dataType": "bigint"}, {"column": "market_type", "COMMENT": "市场类型 [0:全部市场 1:港股 2:美股 3:A股 4:沙股]", "dataType": "int"}, {"column": "coupon_type", "COMMENT": "卡券类型 [1:佣金折扣卡 2:行情卡 3: 股票卡](coupon_template表 type)", "dataType": "int"}, {"column": "effective_way", "COMMENT": "生效方式[0: 手动生效 1:自动生效]", "dataType": "int"}, {"column": "status", "COMMENT": "使用状态 [0:作废 1:未兑换 2:兑换中 3:已兑换 4:已失效]", "dataType": "int"}, {"column": "begin_time", "COMMENT": "用户卡券有效期-开始时间", "dataType": "string"}, {"column": "end_time", "COMMENT": "用户卡券有效期-结束时间", "dataType": "string"}, {"column": "activated", "COMMENT": "用户卡券是否激活", "dataType": "int"}, {"column": "activated_time", "COMMENT": "用户卡券激活时间", "dataType": "string"}, {"column": "delay_days", "COMMENT": "延迟生效天数", "dataType": "int"}, {"column": "source_type", "COMMENT": "来源类型 [0:活动系统发放 1:活动人工补发]", "dataType": "int"}, {"column": "source_id", "COMMENT": "来源id业务方调用必传各自业务id", "dataType": "bigint"}, {"column": "activity_id", "COMMENT": "活动id", "dataType": "bigint"}, {"column": "mission_set_id", "COMMENT": "任务集id", "dataType": "bigint"}, {"column": "mission_set_expired", "COMMENT": "任务集是否失效", "dataType": "int"}, {"column": "exchanged_time", "COMMENT": "兑换时间", "dataType": "string"}, {"column": "credited", "COMMENT": "兑换是否已到账[0:否 1:是]", "dataType": "int"}, {"column": "arrival_time", "COMMENT": "到账时间", "dataType": "string"}, {"column": "remark", "COMMENT": "备注[后台使用作废功能一定要有备注]", "dataType": "string"}, {"column": "exchange_stock_code", "COMMENT": "兑换股票代码 (冗余字段)", "dataType": "string"}, {"column": "created_time", "COMMENT": "创建时间", "dataType": "string"}, {"column": "created_by", "COMMENT": "创建人", "dataType": "string"}, {"column": "updated_time", "COMMENT": "更新时间", "dataType": "string"}, {"column": "updated_by", "COMMENT": "更新人", "dataType": "string"}, {"column": "load_time", "COMMENT": "加载时间", "dataType": "string"}, {"column": "source_sys_ident", "COMMENT": "源系统简称", "dataType": "string"}, {"column": "source_inst", "COMMENT": "源系统名称", "dataType": "string"}, {"column": "source_eng_tab_name", "COMMENT": "源系统表名", "dataType": "string"}, {"column": "ds", "COMMENT": "分区", "dataType": "string"}]'
       , '用户画像标签-卡券到期事件'
       , 0
       , 'junpeng.quan'
       , CURRENT_TIMESTAMP()
       , 'junpeng.quan'
       , CURRENT_TIMESTAMP());