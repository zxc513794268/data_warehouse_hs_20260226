CREATE VIEW sahm_ads.view_ads_sa_data_member_coupon_base_day_data_df
(
	 init_date              COMMENT  "数据日期"
    ,id                     COMMENT  "卡卷领取id"
    ,coupon_template_id     COMMENT  "卡卷id"
    ,coupon_template_name   COMMENT  "卡卷名称"
    ,coupon_type            COMMENT  "卡卷类型"
    ,mission_set_name       COMMENT  "任务集名称"
    ,stock_num              COMMENT  "股票卡数量"
    ,data_type              COMMENT  "数据类型:1-发放,2-激活,3-兑换,4-激活后失效,5-激活前失效"
)
AS
SELECT  date_format(created_time,'%Y-%m-%d') AS init_date
       ,id
       ,coupon_template_id
       ,coupon_template_name
       ,coupon_type
       ,mission_set_name
       ,stock_num
       ,1                                    AS data_type -- 发放
FROM sahm_ads.ads_sa_data_member_coupon_detail_df
UNION ALL
SELECT  date_format(activated_time,'%Y-%m-%d') AS init_date
       ,id
       ,coupon_template_id
       ,coupon_template_name
       ,coupon_type
       ,mission_set_name
       ,stock_num
       ,2                                      AS data_type -- 激活
FROM sahm_ads.ads_sa_data_member_coupon_detail_df
WHERE activated_time is not null
UNION ALL
SELECT  date_format(exchanged_time,'%Y-%m-%d') AS init_date
       ,id
       ,coupon_template_id
       ,coupon_template_name
       ,coupon_type
       ,mission_set_name
       ,stock_num
       ,3                                      AS data_type -- 兑换
FROM sahm_ads.ads_sa_data_member_coupon_detail_df
WHERE exchanged_time is not null
UNION ALL
SELECT  date_format(end_time,'%Y-%m-%d') AS init_date
       ,id
       ,coupon_template_id
       ,coupon_template_name
       ,coupon_type
       ,mission_set_name
       ,stock_num
       ,4                                      AS data_type -- 激活后失效
FROM sahm_ads.ads_sa_data_member_coupon_detail_df
WHERE end_time is not null
AND activated_time is not null
UNION ALL
SELECT  date_format(end_time,'%Y-%m-%d') AS init_date
       ,id
       ,coupon_template_id
       ,coupon_template_name
       ,coupon_type
       ,mission_set_name
       ,stock_num
       ,5                                      AS data_type -- 激活前失效
FROM sahm_ads.ads_sa_data_member_coupon_detail_df
WHERE end_time is not null
AND activated_time is null;