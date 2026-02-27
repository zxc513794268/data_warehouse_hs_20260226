-- # *************************************************************************************************
-- # Program Name          : ads_member_cps_data_df.py
-- # Program Version       : V1.00
-- # Function Description  : temp_script
-- # Business Description  : cps商户结算临时取数数据
-- # Parameter Description :
-- # Execution Frequency   ：DAY
-- # Author                : byron.wu
-- # Create Date           : 2024-03-21
-- # Data Source           :
-- # Log                   :
-- #**************************************************************************************************


-- #获取需求用户数据
DROP TABLE IF EXISTS temp.dws_member_deposit_attribution_channel_df;
CREATE TABLE temp.dws_member_deposit_attribution_channel_df AS
select
member_id
,deposit_attribution_channel
,now()
from sahm_dws.dws_sas_pty_user_info_df
where deposit_attribution_channel in (1110730,1110988,1110992,1111022,1111021,1110990,1110732,1110983)
and member_id<>75001650
union all
select
member_id
,case when member_id=75051410 then '1110992' else '1110730' end as deposit_attribution_channel
,now()
from sahm_dws.dws_sas_pty_user_info_df
where member_id in
(
75001646
,75001689
,75002080
,75006950
,75007064
,75007184
,75007226
,75007243
,75007496
,75008855
,75008878
,75012391
,75013086
,75013119
,75013274
,75013275
,75015566
,75015697
,75015876
,75017823
,75017902
,75017924
,75018442
,75018650
,75019233
,75020270
,75022375
,75023971
,75024153
,75024426
,75024476
,75024703
,75024706
,75024738
,75024796
,75024950
,75025070
,75025922
,75026182
,75026906
,75035498
,75047432
,75056860
,75058021
);


-- 获取商户结算达标的数据
DROP TABLE IF EXISTS temp.ads_member_cps_data_df;
CREATE TABLE temp.ads_member_cps_data_df AS
with t_deposit as (
select
  ds
  ,member_id
  ,SUM(CASE
      WHEN business_type in (1,3) and money_type = 'USD' THEN nvl(actual_balance,0)*3.75
      when business_type in (1,3) and money_type = 'SAR' THEN nvl(actual_balance,0)
   END
  ) AS in_balance_total
  ,SUM(CASE
      WHEN business_type in (1,3) and money_type = 'USD' THEN nvl(actual_balance,0)*3.75
      when business_type in (2,4) and money_type = 'USD' THEN -nvl(actual_balance,0)*3.75
      when business_type in (1,3) and money_type = 'SAR' THEN nvl(actual_balance,0)
      when business_type in (2,4) and money_type = 'SAR' THEN -nvl(actual_balance,0)
  END
  ) AS net_balance_total
from sahm_dws.dws_sas_trd_client_asset_jour_inf_di
where trade_date<=ds
group by ds,member_id
)
select
a.member_id
,a.deposit_attribution_channel
,b.first_deposit_time
,b.first_deposit_balance
,c.first_standard_date
,c.first_standard_balance
,d.first_15_standard_date
,d.first_15_standard_balance
from  temp.dws_member_deposit_attribution_channel_df a
left join
(
    select
      member_id
      ,first_deposit_time
      ,first_deposit_balance
	from
    (
        select
          member_id
          ,row_number() over(partition by member_id order by occur_time) as rk
          ,occur_time as first_deposit_time
          ,actual_balance as first_deposit_balance
        from sahm_dws.dws_sas_trd_client_asset_jour_inf_di
        where ds='2024-03-20'
    ) t where rk=1
) b
on a.member_id=b.member_id
left join
(
    select
        member_id
        ,ds as first_standard_date
        ,in_balance_total as first_standard_balance
    from(
    SELECT
        member_id
        ,ds
        ,in_balance_total
        ,row_number() over(partition by member_id order by ds ) as rk
    FROM t_deposit
    where in_balance_total>5000
	) t where rk=1
) c on a.member_id = c.member_id
left join
(
    select
    member_id,
    ds as first_15_standard_date,
    net_balance_total as first_15_standard_balance
from
(

SELECT
    member_id,
    ds,
    net_balance_total,
    row_number() over(PARTITION BY member_id ORDER BY ds) as rk
FROM
    (    SELECT
        member_id,
        ds,
        net_balance_total,
        SUM(CASE WHEN net_balance_total >= 5000 THEN 1 ELSE 0 END) OVER (PARTITION BY member_id ORDER BY ds ROWS BETWEEN 14 PRECEDING AND CURRENT ROW) AS consecutive_count
    FROM t_deposit
    )
WHERE
    consecutive_count = 15
    ) t where rk=1
) d on a.member_id = d.member_id
;

-- 明细数据
DROP TABLE IF EXISTS temp.ads_deposit_attribution_channel_data_df;
CREATE TABLE temp.ads_deposit_attribution_channel_data_df AS
select
a.deposit_attribution_channel	   as deposit_attribution_channel
,a.first_deposit_month		       as first_deposit_month
,a.first_deposit_count             AS first_deposit_count
,nvl(b.first_standard_count,0)     as first_standard_count
,nvl(c.first_15_standard_count,0)  as first_15_standard_count
from
(
    select deposit_attribution_channel
      ,date_format(first_deposit_time,'yyyy-MM') as first_deposit_month
      ,count(1) as first_deposit_count
    from temp.ads_member_cps_data_df
    group by deposit_attribution_channel,date_format(first_deposit_time,'yyyy-MM')
) a
left join
(
    select deposit_attribution_channel
      ,date_format(first_standard_date,'yyyy-MM') as first_standard_month
      ,count(1) as first_standard_count
    from temp.ads_member_cps_data_df
    where first_standard_date is not null
    group by deposit_attribution_channel,date_format(first_standard_date,'yyyy-MM')
)b
on a.deposit_attribution_channel=b.deposit_attribution_channel and a.first_deposit_month=b.first_standard_month
left join
(
    select deposit_attribution_channel
      ,date_format(first_15_standard_date,'yyyy-MM') as first_15_standard_month
      ,count(case when first_15_standard_date is not null then 1 end ) as first_15_standard_count
    from temp.ads_member_cps_data_df
    where first_15_standard_date is not null
    group by deposit_attribution_channel,date_format(first_15_standard_date,'yyyy-MM')
) c
on a.deposit_attribution_channel=c.deposit_attribution_channel and a.first_deposit_month=c.first_15_standard_month
where first_deposit_month is not null;
-- 用户明细数据
select member_id
    ,deposit_attribution_channel AS `入资归因渠道`
    ,first_deposit_time          as `首入资时间`
    ,first_deposit_balance       as `首入资金额`
    ,first_standard_date         as `首次累计入资达标日期(>=5000SAR)`
    ,first_standard_balance     as  `首次累计入资达标金额(>=5000SAR)`
    ,first_15_standard_date      as  `首次连续15天净入资达标日期(>=5000SAR)`
    ,first_15_standard_balance  as  `首次连续15天净入资达标时的金额(>=5000SAR)`
FROM temp.ads_member_cps_data_df
ORDER BY  deposit_attribution_channel

-- #导出数据
SELECT  deposit_attribution_channel AS `商户渠道`
       ,first_deposit_month         AS `月份`
       ,first_deposit_count         AS `首入资人数`
       ,first_standard_count        AS `累计入资达标人数（ >= 5000SAR)`
       ,first_15_standard_count     AS `连续15天净入资达标人数(>= 5000SAR)`
FROM temp.ads_deposit_attribution_channel_data_df
ORDER BY deposit_attribution_channel, first_deposit_month
