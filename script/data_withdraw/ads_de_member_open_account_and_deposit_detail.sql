-- # *************************************************************************************************
-- # Program Name          : ads_de_member_open_account_and_deposit_detail.py
-- # Program Version       : V1.00
-- # Function Description  : temp_script
-- # Business Description  : 用户画像分析--提数需求
-- # Parameter Description :
-- # Execution Frequency   ：DAY
-- # Author                : byron.wu
-- # Create Date           : 2024-03-27
-- # Data Source           :
-- # Log                   :
-- #**************************************************************************************************

-- #获取需求用户数据
DROP TABLE IF EXISTS temp.ads_de_member_tag_deposit_df;
CREATE TABLE temp.ads_de_member_tag_deposit_df AS
select
    a.member_id
    ,b.gender                   as row_labels
    ,c.marital_status           as marital_status
    ,b.country                  as nationality
    ,case
        when b.age<=20 then '20 or Below'
        when b.age>=21 and b.age<=25 then '21-25'
        when b.age>=26 and b.age<=30 then '26-30'
        when b.age>=31 and b.age<=35 then '31-35'
        when b.age>=36 and b.age<=40 then '36-40'
        when b.age>=41 and b.age<=45 then '41-45'
        when b.age>=46 and b.age<=50 then '46-50'
        when b.age>=51 and b.age<=55 then '51-55'
        when b.age>=56 and b.age<=60 then '56-60'
        when b.age>=61  then '61 or Above'
        else null end           as age
    ,c.education_level          as education_level
    ,c.country_of_birth         as country_of_birth
    ,case d.correspondence_region
         when 1010000 then   'Asir'
         when 1020000 then   'Bahah'
         when 1030000 then   'Eastern'
         when 1040000 then   'Hail'
         when 1050000 then   'Jawf'
         when 1060000 then   'Jizan'
         when 1070000 then   'Madinah'
         when 1080000 then   'Makkah'
         when 1090000 then   'Najran'
         when 1100000 then   'Northern Borders'
         when 1110000 then   'Qassim'
         when 1120000 then   'Riyadh'
         when 1130000 then   'Tabuk'
        else d.correspondence_region
        end as correspondence_region
    ,case d.correspondence_city
         when 1010001 then   'Jumat At Rabiah'
         when 1010002 then   'Thamma'
         when 1010003 then   'Al Hadabah'
         when 1010004 then   'Ghalib'
         when 1010005 then   'Al Aqiq'
         when 1010006 then   'Wadi Al Hayat'
         when 1010007 then   'Tathlith'
         when 1010008 then   'Bishah'
         when 1010009 then   'Muhayil'
         when 1010010 then   'An Namas (Tanumah)'
         when 1010011 then   'Khamis Mushayt'
         when 1010012 then   'Balqarn'
         when 1010013 then   'Rijal Al Ma'
         when 1010014 then   'Dhahran Al Janub'
         when 1010015 then   'Al Shuqayriyah'
         when 1010016 then   'Abha'
         when 1010017 then   'Ahad Rifaydah'
        else d.correspondence_city
        end as correspondence_city
    ,case f.employment_status
        when 1 then 'Employee'
        when 2 then 'Business Man/Woman'
        when 3 then 'Free Business'
        when 4 then 'Freelancer'
        when 5 then 'Retired'
        when 6 then 'House Wife'
        when 7 then 'Student'
        when 99 then 'Other'
        end as employment_status
    ,case  f.industry
        when 1 then 'Services'
        when 2 then 'Oil & Gas'
        when 3 then 'Utilities'
        when 4 then 'Agriculture & Food Industries'
        when 5 then 'Telecommunication'
        when 6 then 'IT'
        when 7 then 'Insurance'
        when 8 then 'Investments'
        when 9 then 'Industrial'
        when 10  then 'Building & Construction'
        when 11 then 'Real Estate Development'
        when 12 then 'Transportation'
        when 13 then 'Tourism & Entertainment'
        when 14 then 'Health Care'
        when 15 then 'Health Care'
        when 16 then 'Aerospace/Defense'
        when 17 then 'Auto Manufacturers'
        when 18 then 'Chemicals'
        when 19 then 'Biotechnology'
        when 20 then 'Materials'
        when 21 then 'Banks & Financial Services'
        when 22 then 'Petrochemical Industries'
        when 23 then 'Retail'
        when 24 then 'Wholesale'
        else f.industry end     as industry
    ,case f.position_title
        when 1 then 'Business owner'
        when 2 then 'Military'
        when 3 then 'Chairman / Board Member'
        when 4 then 'CEO/General Manager'
        when 5 then 'Deputy Manager/Vice President/Director'
        when 6 then 'Head/Manager/Supervisor'
        when 7 then 'Professional(Doctor/Lawyer/Auditor)'
        when 8 then 'Associate/Analyst/Sales/Marketing'
        when 9 then 'Technician'
        when 10 then 'Administration'
        else f.position_title
        end as position_title
    ,case  g.approximate_annual_income
        when 1 then '100,000 or less'
        when 2 then '100,001-300,000'
        when 3 then '300,001-600,000'
        when 4 then '600,001 -1,500,000'
        when 5 then '1,500,001 -5,000,000'
        when 6 then '5,000,001 – 10,000,000'
        when 7 then '10,000,001 – 50,000,000'
        when 99 then 'Over 50,000,000'
        else null
        end             as approximate_annual_income
    ,case  g.approximate_net_worth
         when 1 then '100,000 or less'
         when 2 then '100,001-300,000'
         when 3 then '300,001-600,000'
         when 4 then '600,001 -1,500,000'
         when 5 then '1,500,001 -5,000,000'
         when 6 then '5,000,001 – 10,000,000'
         when 7 then '10,000,001 – 50,000,000'
         when 99 then 'Over 50,000,000'
         else null
         end            as approximate_net_worth
    ,case when j.open_date<=current_date() then 1 else 0 end as is_open_account     -- 是否开户
    ,IFNULL(h.actual_balance,0)   as actual_balance
from sahm_dws.dws_sas_pty_user_info_df a
left join
(
    SELECT  member_id
         ,id                                                                        AS client_id
         ,CASE
              WHEN gender = 0 THEN 'OTHER'
              WHEN gender = 1 THEN 'MALE'
              WHEN gender = 2 THEN 'FEMALE'
              ELSE gender END AS gender -- 性别（枚举MALE/FEMALE/OTHER）
         ,nationality_code as country   -- 国籍地区（枚举SGP/CHN）
         ,birth_date -- 出生日期
         ,cast(months_between(CURRENT_DATE,nvl(birth_date,CURRENT_DATE))/12 AS int) AS age -- 年龄
    FROM sahm_dwd.dwd_sas_pty_customer_base_info_df
    where status=1
    GROUP BY  member_id
           ,id
           ,gender
           ,nationality_code
           ,birth_date
) b
on a.member_id = b.member_id
left join
 (
     select
         member_id
     ,marital_status
     ,education_level
     ,country_of_birth
     from
         (
             SELECT  member_id
                  ,CASE
                       WHEN attr_type = 1002 AND attr_value = 1 THEN 'SINGLE'
                       WHEN attr_type = 1002 AND attr_value = 2 THEN 'MARRIED'
                       WHEN attr_type = 1002 AND attr_value = 3 THEN 'DIVORCED'
                       WHEN attr_type = 1002 AND attr_value = 4 THEN 'WIDOWED'
                       ELSE null END      AS marital_status
                  ,CASE
                       WHEN attr_type = 1005 AND attr_value = 1 THEN 'PRIMARY'
                       WHEN attr_type = 1005 AND attr_value = 2 THEN 'INTERMEDIATE'
                       WHEN attr_type = 1005 AND attr_value = 3 THEN 'HIGH_SCHOOL'
                       WHEN attr_type = 1005 AND attr_value = 4 THEN 'DIPLOMA'
                       WHEN attr_type = 1005 AND attr_value = 5 THEN 'BACHELOR'
                       WHEN attr_type = 1005 AND attr_value = 6 THEN 'POSTGRADUATE'
                       ELSE null END AS education_level
                  ,if(attr_type = 1006,get_json_object(attr_value,'$.birthCountry'),null)                 AS country_of_birth
                  ,row_number() over(partition by member_id order by created_time) as rk
             FROM sahm_dwd.dwd_sa_pty_customer_ext_info_di
             WHERE ds = date_sub(current_date(), 1)
               AND status = 1
               AND related_type = 2
         ) t where rk=1
 ) c
on a.member_id = c.member_id
left join
(
    SELECT  member_id
         ,max(province)                                                      AS correspondence_region
         ,max(city)                                                          AS correspondence_city
    FROM sahm_dwd.dwd_sas_pty_customer_address_info_df
    WHERE related_type = 2
      AND status = 1
    group by member_id
) d
on a.member_id = d.member_id
left join
(
    SELECT  member_id
        ,MAX(employment_status)         AS employment_status
        ,MAX(industry)                  AS industry
        ,MAX(position_title)            AS position_title
    FROM
    (
        SELECT  member_id
            ,if(attr_type = 1001,get_json_object(attr_value,'$.value'),null) AS employment_status
            ,if(attr_type = 1002,get_json_object(attr_value,'$.value'),null) AS industry
            ,if(attr_type = 1004,get_json_object(attr_value,'$.value'),null) AS position_title
        FROM sahm_dwd.dwd_sa_pty_customer_work_info_di
        WHERE ds = date_sub(current_date(), 1)
        AND status = 1
        AND related_type = 2
    ) t
    GROUP BY  member_id
) f
on a.member_id = f.member_id
left join
(
    SELECT  member_id
         ,max(if(attr_type = 1001,get_json_object(attr_value,'$.value'),null)) AS approximate_annual_income
         ,max(if(attr_type = 1002,get_json_object(attr_value,'$.value'),null)) AS approximate_net_worth
    FROM sahm_dwd.dwd_sa_pty_customer_financial_profile_di
    WHERE ds = date_sub(current_date(), 1)
      AND status = 1
      AND related_type = 2
    group by member_id
) g
on a.member_id = g.member_id
left join
(
    select
        member_id
         ,sum(CASE
                  WHEN business_type in (1,3) and money_type = 'USD' THEN nvl(actual_balance,0)*3.75
                  when business_type in (1,3) and money_type = 'SAR' THEN nvl(actual_balance,0)
        END) as actual_balance
    from
        sahm_dws.dws_sas_trd_client_asset_jour_inf_di
    where ds=date_sub(current_date(),1)
    group by member_id
) h
on a.member_id = h.member_id
left join
(
    select
        member_id
        ,open_date
    from sahm_dws.dws_sas_pub_user_first_data_df
) j
on a.member_id = j.member_id
;


select
       id
,data_type
,enumerated_value
,IFNULL(open_cnt,0) as `开户人数`
,round(IFNULL(deposit_total,0),2) as `Sum of Deposit Amount (SAR Eqv)`
,IFNULL(deposit_cnt,0) as `No of Deposit`
,IFNULL(deposit_avg,0) as `Avg Deposit Amount`
from (
-- 根据性别获取数据
         select 'Row Labels'                                                                        as data_type
              , 1                                                                                   as id
              , row_labels                                                                          as enumerated_value
              , sum(is_open_account)                                                                as open_cnt
              , sum(actual_balance)                                                                 as deposit_total
              , sum(case when actual_balance > 0 then 1 else 0 end)                                 as deposit_cnt
              , round(sum(actual_balance) / sum(case when actual_balance > 0 then 1 else 0 end), 2) as deposit_avg
         from temp.ads_de_member_tag_deposit_df
         group by row_labels
         union all
-- 根据婚姻状况获取数据
         select 'Marital Status'                                                                    as data_type
              , 2                                                                                   as id
              , marital_status                                                                      as enumerated_value
              , sum(is_open_account)                                                                as open_cnt
              , sum(actual_balance)                                                                 as deposit_total
              , sum(case when actual_balance > 0 then 1 else 0 end)                                 as deposit_cnt
              , round(sum(actual_balance) / sum(case when actual_balance > 0 then 1 else 0 end), 2) as deposit_avg
         from temp.ads_de_member_tag_deposit_df
         where is_open_account = 1
         group by marital_status

         union all
-- 根据国籍获取数据
         select 'Nationality'                                                                       as data_type
              , 3                                                                                   as id
              , nationality                                                                         as enumerated_value
              , sum(is_open_account)                                                                as `开户人数`
              , sum(actual_balance)                                                                 as `Sum of Deposit Amount (SAR Eqv)`
              , sum(case when actual_balance > 0 then 1 else 0 end)                                 as `No of Deposit`
              , round(sum(actual_balance) / sum(case when actual_balance > 0 then 1 else 0 end),
                      2)                                                                            as `Avg Deposit Amount`
         from temp.ads_de_member_tag_deposit_df
         where is_open_account = 1
         group by nationality
         union all

-- 根据年龄(年龄代)获取数据
         select 'Nationality'                                                                       as data_type
              , 4                                                                                   as id
              , age                                                                                 as enumerated_value
              , sum(is_open_account)                                                                as open_cnt
              , sum(actual_balance)                                                                 as deposit_total
              , sum(case when actual_balance > 0 then 1 else 0 end)                                 as deposit_cnt
              , round(sum(actual_balance) / sum(case when actual_balance > 0 then 1 else 0 end), 2) as deposit_avg
         from temp.ads_de_member_tag_deposit_df
         where is_open_account = 1
         group by age
         union all

-- 根据教育水平获取数据
         select 'Education level'                                                                   as data_type
              , 5                                                                                   as id
              , education_level                                                                     as enumerated_value
              , sum(is_open_account)                                                                as open_cnt
              , sum(actual_balance)                                                                 as deposit_total
              , sum(case when actual_balance > 0 then 1 else 0 end)                                 as deposit_cnt
              , round(sum(actual_balance) / sum(case when actual_balance > 0 then 1 else 0 end), 2) as deposit_avg
         from temp.ads_de_member_tag_deposit_df
         where is_open_account = 1
         group by education_level
         union all

-- 根据country_of_birth获取数据
         select 'Country of Birth'                                                                  as data_type
              , 6                                                                                   as id
              , country_of_birth                                                                    as enumerated_value
              , sum(is_open_account)                                                                as open_cnt
              , sum(actual_balance)                                                                 as deposit_total
              , sum(case when actual_balance > 0 then 1 else 0 end)                                 as deposit_cnt
              , round(sum(actual_balance) / sum(case when actual_balance > 0 then 1 else 0 end), 2) as deposit_avg
         from temp.ads_de_member_tag_deposit_df
         where is_open_account = 1
         group by country_of_birth
         union all


-- 根据correspondence_region获取数据
         select 'Correspondence region'                                                             as data_type
              , 7                                                                                   as id
              , correspondence_region                                                               as enumerated_value
              , sum(is_open_account)                                                                as open_cnt
              , sum(actual_balance)                                                                 as deposit_total
              , sum(case when actual_balance > 0 then 1 else 0 end)                                 as deposit_cnt
              , round(sum(actual_balance) / sum(case when actual_balance > 0 then 1 else 0 end), 2) as deposit_avg
         from temp.ads_de_member_tag_deposit_df
         where is_open_account = 1
         group by correspondence_region
         union all

-- 根据correspondence_city获取数据
         select 'Correspondence City'                                                               as data_type
              , 8                                                                                   as id
              , correspondence_city                                                                 as enumerated_value
              , sum(is_open_account)                                                                as open_cnt
              , sum(actual_balance)                                                                 as deposit_total
              , sum(case when actual_balance > 0 then 1 else 0 end)                                 as deposit_cnt
              , round(sum(actual_balance) / sum(case when actual_balance > 0 then 1 else 0 end), 2) as deposit_avg
         from temp.ads_de_member_tag_deposit_df
         where is_open_account = 1
         group by correspondence_city
         union all


-- 根据employment_status获取数据
         select 'Employment status'                                                                 as data_type
              , 9                                                                                   as id
              , employment_status                                                                   as enumerated_value
              , sum(is_open_account)                                                                as open_cnt
              , sum(actual_balance)                                                                 as deposit_total
              , sum(case when actual_balance > 0 then 1 else 0 end)                                 as deposit_cnt
              , round(sum(actual_balance) / sum(case when actual_balance > 0 then 1 else 0 end), 2) as deposit_avg
         from temp.ads_de_member_tag_deposit_df
         where is_open_account = 1
         group by employment_status
         union all


-- 根据industry获取数据
         select 'Industry (optional)'                                                               as data_type
              , 10                                                                                  as id
              , industry                                                                            as enumerated_value
              , sum(is_open_account)                                                                as open_cnt
              , sum(actual_balance)                                                                 as deposit_total
              , sum(case when actual_balance > 0 then 1 else 0 end)                                 as deposit_cnt
              , round(sum(actual_balance) / sum(case when actual_balance > 0 then 1 else 0 end), 2) as deposit_avg
         from temp.ads_de_member_tag_deposit_df
         where is_open_account = 1
         group by industry
         union all

-- 根据position_title获取数据
         select 'Position / title'                                                                  as data_type
              , 11                                                                                  as id
              , position_title                                                                      as enumerated_value
              , sum(is_open_account)                                                                as open_cnt
              , sum(actual_balance)                                                                 as deposit_total
              , sum(case when actual_balance > 0 then 1 else 0 end)                                 as deposit_cnt
              , round(sum(actual_balance) / sum(case when actual_balance > 0 then 1 else 0 end), 2) as deposit_avg
         from temp.ads_de_member_tag_deposit_df
         where is_open_account = 1
         group by position_title
         union all

-- 根据approximate_annual_income获取数据
         select 'Approximate annual income (sar)'                                                   as data_type
              , 12                                                                                  as id
              , approximate_annual_income                                                           as enumerated_value
              , sum(is_open_account)                                                                as open_cnt
              , sum(actual_balance)                                                                 as deposit_total
              , sum(case when actual_balance > 0 then 1 else 0 end)                                 as deposit_cnt
              , round(sum(actual_balance) / sum(case when actual_balance > 0 then 1 else 0 end), 2) as deposit_avg
         from temp.ads_de_member_tag_deposit_df
         where is_open_account = 1
         group by approximate_annual_income
         union all

-- 根据approximate_net_worth获取数据
         select 'approximate net worth (excluding residence) (sar)'                                 as data_type
              , 13                                                                                  as id
              , approximate_net_worth                                                               as enumerated_value
              , sum(is_open_account)                                                                as open_cnt
              , sum(actual_balance)                                                                 as deposit_total
              , sum(case when actual_balance > 0 then 1 else 0 end)                                 as deposit_cnt
              , round(sum(actual_balance) / sum(case when actual_balance > 0 then 1 else 0 end), 2) as deposit_avg
         from temp.ads_de_member_tag_deposit_df
         where is_open_account = 1
         group by approximate_net_worth
) t
order by id, enumerated_value;
