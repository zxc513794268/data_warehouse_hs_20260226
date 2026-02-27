DROP MATERIALIZED VIEW if exists sahm_ads.mv_ads_account_iam_detail;
CREATE MATERIALIZED VIEW sahm_ads.mv_ads_account_iam_detail
(
    `first_req_time`                       COMMENT  '用户首次发起IAM时间'
    ,`second_req_time`                     COMMENT  '用户完成前第二次发起IAM的时间'
    ,`is_complet`                          COMMENT  '用户是否已经完成IAM:1-是，0-否'
    ,`reg_num`                             COMMENT  '用户首次完成前发起请求次数'
    ,`member_id`                           COMMENT  '用户id'
    ,`first_complet_time`                  COMMENT  '用户首次完成IAM时间'
)
COMMENT "营销推送--用户IAM信息"
DISTRIBUTED BY HASH(`member_id`) BUCKETS 3
REFRESH ASYNC EVERY (interval 1 minute) AS
with reg_user as
(
   SELECT
            member_id
            ,min(updated_time) first_complet_time        -- 首次IAM成功时间
   from sahm_ods.ods_hs_kh_account_iam_third_api_record
    WHERE biz_type=1
    and request_type=2
    and resp_code='COMPLETED'
    group by member_id
)
select
t.first_req_time
,t2.second_req_time
,case when t1.member_id is null then 0 else 1 end as is_complet
,ifnull(t2.reg_num,0) as reg_num
,t.member_id
,t1.first_complet_time
from
(
SELECT
    t.member_id
    ,min(t.req_time) first_req_time  -- 未完成用户首次请求时间，记录判断距查询时间是否超过24h
FROM sahm_ods.ods_hs_kh_account_iam_third_api_record t
WHERE t.biz_type=1 -- 开户申请
and t.request_type=1
group by t.member_id
) t
left join  reg_user t1
on t.member_id=t1.member_id
left join
(
    select
            a.member_id
        ,count(1) as reg_num                  -- 未完成用户发起请求的次数
            ,min(case when rn=2 then a.req_time end) as second_req_time -- 未完成用户第二次请求时间
    from
    (
        SELECT
            t.member_id
            ,t.req_time
            ,row_number() over(partition by t.member_id order by t.req_time asc) as rn
        FROM sahm_ods.ods_hs_kh_account_iam_third_api_record t
        left join  reg_user t1
        on t.member_id=t1.member_id
        WHERE t.biz_type=1 -- 开户申请
        and t.request_type=1
        and t.req_time<=ifnull(t1.first_complet_time,'9999-12-31')
    ) a
    group by member_id
) t2
on t.member_id=t2.member_id
order by first_req_time,second_req_time,is_complet,reg_num;