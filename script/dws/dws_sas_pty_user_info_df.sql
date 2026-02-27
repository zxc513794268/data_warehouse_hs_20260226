-- # *************************************************************************************************
-- # Program Name          : dws_sas_pty_user_info_df.py
-- # Program Version       : V1.00
-- # Function Description  : dws_script
-- # Business Description  : sas 资金账户基本信息表
-- # Parameter Description :
-- # Execution Frequency   ：DAY
-- # Author                : louzhu.ouyang
-- # Create Date           : 2023-02-22
-- # Data Source           :
---------- dwd
-- # sahm_dwd.dwd_sa_pty_customer_ext_info_di
-- # sahm_dwd.dwd_sa_pty_customer_financial_profile_di
-- # sahm_dwd.dwd_sa_pty_customer_work_info_di
-- # sahm_dwd.dwd_sa_pub_dict_region_sa_df
-- # sahm_dwd.dwd_sas_acc_customer_fund_account_df
-- # sahm_dwd.dwd_sas_agt_account_apply_df
-- # sahm_dwd.dwd_sas_agt_member_money_deposit_df
-- # sahm_dwd.dwd_sas_chn_member_attribution_node_df
-- # sahm_dwd.dwd_sas_pty_account_owner_di
-- # sahm_dwd.dwd_sas_pty_account_owner_info_di
-- # sahm_dwd.dwd_sas_pty_adviser_account_owner_di
-- # sahm_dwd.dwd_sas_pty_adviser_di
-- # sahm_dwd.dwd_sas_pty_customer_address_info_df
-- # sahm_dwd.dwd_sas_pty_customer_base_info_df
-- # sahm_dwd.dwd_sas_pty_customer_identity_info_df
-- # sahm_dwd.dwd_sas_pty_customer_state_info_df
-- # sahm_dwd.dwd_sas_pty_member_df
---------- dim
-- sahm_dim.dim_sa_pub_market_channel_df
-- # Log                   :
-- #**************************************************************************************************


-- 客户基本信息
DROP TABLE IF EXISTS tmp_sahm_dws.dws_sas_pty_user_info_df_tmp_base_info;
CREATE TABLE tmp_sahm_dws.dws_sas_pty_user_info_df_tmp_base_info STORED AS PARQUET AS
SELECT mem.member_id
     , mem.hs_no
     , mem.sell_channel                                                                 AS reg_channel
     , mem.reg_date
     , mem.reg_time
     , NVL(idt.kind_type, mem.code_type)                                                AS national_type
     , cst.gender
     , cst.name
     , cst.english_name
     , mem.nick_name
     , cst.nationality_code
     , cst.open_date
     , cst.open_time
     , cst.opened_type                                                                  AS open_type
     , cst.age
     , NVL(cst.status, mem.status)                                                      AS status
     , fund.client_id
     , fund.bss_account                                                                 AS bss_id
     , chn.channel_name                                                                 AS reg_channel_name
     , chn.channel_type
     , t6.org_flag                                                                      AS client_type
     , t6.account_owner_name
     , oif.pi_flag
     , oif.additional_id
     , oif.vat_number
     , icm.annual_income_code
     , (CASE annual_income_code
            WHEN 1  THEN '100,000 or less'
            WHEN 2  THEN '100,001-300,000'
            WHEN 3  THEN '300,001-600,000'
            WHEN 4  THEN '600,001-1,500,000'
            WHEN 5  THEN '1,500,001-5,000,000'
            WHEN 6  THEN '5,000,001–10,000,000'
            WHEN 7  THEN '10,000,001–50,000,000'
            WHEN 99 THEN 'Over 50,000,000'
    END
    )                                                                                   AS annual_income
     , cst.customer_type
     , cst.email
     , cst.mobile_code
     , cst.mobile
     , cst.birth_date
     , idt.id_kind
     , (CASE idt.id_kind WHEN 100 THEN '身份证' WHEN 103 THEN '居住证' END)             AS id_kind_name
     , idt.id_no
     , idt.id_card_address
     , idt.id_main_flag
     , home_address
     , cmp_addr.company_address
     , comm_addr.communication_address
     , comm_addr.communication_country_name
     , comm_addr.communication_province_code
     , IF(comm_addr.flag_bit & 1 = 1, comm_addr.communication_province_code,
          reg_prov.name)                                                                AS communication_province_name
     , comm_addr.communication_city_code
     , IF(comm_addr.flag_bit & 1 = 1, comm_addr.communication_city_code, reg_city.name) AS communication_city_name
     , comm_addr.communication_district_name
     , comm_addr.communication_street_name
     , comm_addr.communication_building_number
     , comm_addr.communication_unit_number
     , comm_addr.communication_additional_number
     , comm_addr.communication_postal_code
     , oif.account_opening_email
FROM (
         SELECT id                                               AS member_id
              , hs_no
              , status
              , sell_channel
              , IF(country_code IN ('0086', 'CHN'), 0, 1)        AS code_type
              , TO_DATE(created_date)                            AS reg_date
              , DATE_FORMAT(created_date, 'yyyy-MM-dd HH:mm:ss') AS reg_time
              , nick_name                                        AS nick_name
         FROM sahm_dwd.dwd_sas_pty_member_df
     ) mem
LEFT JOIN (
              SELECT member_id
                   , (CASE gender WHEN 0 THEN '其他' WHEN 1 THEN '先生' WHEN 2 THEN '女士' END) AS gender
                   , CAST(MONTHS_BETWEEN(CURRENT_DATE, birth_date) / 12 AS INT)                 AS age
                   , nationality_code
                   , TO_DATE(opened_time)                                                       AS open_date
                   , DATE_FORMAT(opened_time, 'yyyy-MM-dd HH:mm:ss')                            AS open_time
                   , status
                   , opened_type
                   , name
                   , english_name
                   , customer_type
                   , email
                   , mobile_code
                   , mobile
                   , birth_date
              FROM sahm_dwd.dwd_sas_pty_customer_base_info_df
          ) cst
ON mem.member_id = cst.member_id
LEFT JOIN (
              SELECT member_id
                   , SUBSTR(bss_account, 2) AS client_id
                   , bss_account
              FROM sahm_dwd.dwd_sas_acc_customer_fund_account_df
              GROUP BY member_id
                     , SUBSTR(bss_account, 2)
                     , bss_account
          ) fund -- uat发散 member_id = '3481'
ON mem.member_id = fund.member_id
LEFT JOIN (
              SELECT member_id
                   , IF(id_kind = 0, 0, 1) AS kind_type
                   , id_kind
                   , id_no
                   , id_card_address
                   , main_flag             AS id_main_flag
              FROM sahm_dwd.dwd_sas_pty_customer_identity_info_df
              WHERE related_type = '2'
              GROUP BY member_id
                     , IF(id_kind = 0, 0, 1)
                     , id_kind
                     , id_no
                     , id_card_address
                     , main_flag
          ) idt
ON mem.member_id = idt.member_id
LEFT JOIN (
              SELECT sell_channel
                   , channel_name
                   , channel_type
              FROM sahm_dim.dim_sa_pub_market_channel_df
          ) chn
ON mem.sell_channel = chn.sell_channel
LEFT JOIN (
              SELECT id AS client_id
                   , org_flag
                   , account_owner_name
              FROM sahm_dwd.dwd_sas_pty_account_owner_di
              WHERE ds = '${start_date}'
          ) t6
ON fund.bss_account = t6.client_id
LEFT JOIN (
              SELECT SUBSTR(account_owner_id, 2) AS client_id
                   , MAX(pi_flag)                AS pi_flag
                   , MAX(additional_id)          AS additional_id
                   , MAX(vat_number)             AS vat_number
                   , MAX(email)                  AS account_opening_email
              FROM sahm_dwd.dwd_sas_pty_account_owner_info_di
              WHERE ds = '${start_date}'
              GROUP BY SUBSTR(account_owner_id, 2)
          ) oif -- owner info
ON fund.client_id = oif.client_id
LEFT JOIN
(
    SELECT member_id
         , MAX(GET_JSON_OBJECT(attr_value, '$.value')) AS annual_income_code
    FROM sahm_dwd.dwd_sa_pty_customer_financial_profile_di
    WHERE ds = '${start_date}'
      AND related_type = 2
      AND attr_type = 1001
    GROUP BY member_id
) icm
ON mem.member_id = icm.member_id
LEFT JOIN (
              SELECT member_id
                   , MAX(address) AS home_address -- 未解密
              FROM sahm_dwd.dwd_sas_pty_customer_address_info_df -- related_type=3表示补开沙股的数据
              WHERE related_type = 2
                AND address_type = '2002'
              GROUP BY member_id
          ) hm_addr -- 家庭地址
ON mem.member_id = hm_addr.member_id
LEFT JOIN (
              SELECT member_id
                   , MAX(communication_country_name)      AS communication_country_name
                   , MAX(communication_province_code)     AS communication_province_code
                   , MAX(communication_city_code)         AS communication_city_code
                   , MAX(communication_district_name)     AS communication_district_name
                   , MAX(communication_postal_code)       AS communication_postal_code
                   , MAX(communication_address)           AS communication_address
                   , MAX(communication_street_name)       AS communication_street_name
                   , MAX(communication_building_number)   AS communication_building_number
                   , MAX(communication_unit_number)       AS communication_unit_number
                   , MAX(communication_additional_number) AS communication_additional_number
                   , MAX(flag_bit)                        AS flag_bit
              FROM (
                       SELECT member_id
                            , country                                      AS communication_country_name
                            , province                                     AS communication_province_code
                            , city                                         AS communication_city_code
                            , district                                     AS communication_district_name
                            , postal_code                                  AS communication_postal_code
                            , address                                      AS communication_address     -- 未解密
                            , detail                                       AS communication_street_name -- 未解密
                            , GET_JSON_OBJECT(features, '$.buildingNum')   AS communication_building_number
                            , GET_JSON_OBJECT(features, '$.unitNum')       AS communication_unit_number
                            , GET_JSON_OBJECT(features, '$.additionalNum') AS communication_additional_number
                            , flag_bit
                       FROM sahm_dwd.dwd_sas_pty_customer_address_info_df
                       WHERE related_type = 2
                         AND address_type = '2003'
                   ) t1
              GROUP BY member_id
          ) comm_addr -- 通讯地址
ON mem.member_id = comm_addr.member_id
LEFT JOIN sahm_dwd.dwd_sa_pub_dict_region_sa_df reg_prov
ON comm_addr.communication_province_code = reg_prov.id
LEFT JOIN sahm_dwd.dwd_sa_pub_dict_region_sa_df reg_city
ON comm_addr.communication_city_code = reg_city.id
LEFT JOIN (
              SELECT member_id
                   , MAX(address) AS company_address -- 未解密
              FROM sahm_dwd.dwd_sas_pty_customer_address_info_df
              WHERE related_type = 2
                AND address_type = '2004'
              GROUP BY member_id
          ) cmp_addr -- 公司地址
ON mem.member_id = cmp_addr.member_id;

--  客户额外信息：教育水平、婚姻状况、出生地
DROP TABLE IF EXISTS tmp_sahm_dws.dws_sas_pty_user_info_df_tmp_customer_ext_info;
CREATE TABLE tmp_sahm_dws.dws_sas_pty_user_info_df_tmp_customer_ext_info STORED AS PARQUET AS
SELECT member_id
     , MAX(marital_status_name)           AS marital_status_name
     , MAX(education_level_name)          AS education_level_name
     , MAX(number_of_dependents)          AS number_of_dependents
     , MAX(country_of_birth)              AS country_of_birth
     , MAX(city_of_birth)                 AS city_of_birth
     , MAX(another_nationality_flag)      AS another_nationality_flag
     , MAX(another_nationality)           AS another_nationality
     , MAX(is_tax_resident_other_country) AS is_tax_resident_other_country
     , MAX(tin_country_code)              AS tin_country_code
     , MAX(is_having_tin)                 AS is_having_tin
     , MAX(not_tin_reason)                AS not_tin_reason
     , MAX(tin)                           AS tin
FROM (
         SELECT member_id
              , (CASE
                     WHEN attr_type = 1002 AND attr_value = 1 THEN 'SINGLE'
                     WHEN attr_type = 1002 AND attr_value = 2 THEN 'MARRIED'
                     WHEN attr_type = 1002 AND attr_value = 3 THEN 'DIVORCED'
                     WHEN attr_type = 1002 AND attr_value = 4 THEN 'WIDOWED'
             END)                                                                         AS marital_status_name
              , (CASE
                     WHEN attr_type = 1005 AND attr_value = 1 THEN 'PRIMARY'
                     WHEN attr_type = 1005 AND attr_value = 2 THEN 'INTERMEDIATE'
                     WHEN attr_type = 1005 AND attr_value = 3 THEN 'HIGH_SCHOOL'
                     WHEN attr_type = 1005 AND attr_value = 4 THEN 'DIPLOMA'
                     WHEN attr_type = 1005 AND attr_value = 5 THEN 'BACHELOR'
                     WHEN attr_type = 1005 AND attr_value = 6 THEN 'POSTGRADUATE'
             END)                                                                         AS education_level_name
              , IF(attr_type = 1004, attr_value, NULL)                                    AS number_of_dependents          -- 家庭成员数量
              , IF(attr_type = 1006, GET_JSON_OBJECT(attr_value, '$.birthCountry'), NULL) AS country_of_birth
              , IF(attr_type = 1006, GET_JSON_OBJECT(attr_value, '$.birthCity'), NULL)    AS city_of_birth
              , IF(attr_type = 1007, GET_JSON_OBJECT(attr_value, '$.showFlag'), NULL)     AS another_nationality_flag      -- 是否有其他国籍
              , IF(attr_type = 1007, GET_JSON_OBJECT(attr_value, '$.otherCountryCode'),
                   NULL)                                                                  AS another_nationality           -- 其他国籍
              , IF(attr_type = 1001, GET_JSON_OBJECT(attr_value, '$.havingTinCountry'),
                   NULL)                                                                  AS is_tax_resident_other_country -- 是否为沙特以外国家的税务居民
              , IF(attr_type = 1001, GET_JSON_OBJECT(attr_value, '$.tinCountryCode'),
                   NULL)                                                                  AS tin_country_code              -- 税务国家代码
              , IF(attr_type = 1001, GET_JSON_OBJECT(attr_value, '$.havingTin'),
                   NULL)                                                                  AS is_having_tin                 -- 是否有TIN编号
              , IF(attr_type = 1001, GET_JSON_OBJECT(attr_value, '$.notTinReason'),
                   NULL)                                                                  AS not_tin_reason                -- 无TIN编号的原因
              , IF(attr_type = 1001, GET_JSON_OBJECT(attr_value, '$.tin'), NULL)          AS tin                           -- TIN编号
         FROM sahm_dwd.dwd_sa_pty_customer_ext_info_di
         WHERE ds = '${start_date}'
           AND related_type = 2
     ) t
GROUP BY member_id;

--  工作信息
DROP TABLE IF EXISTS tmp_sahm_dws.dws_sas_pty_user_info_df_tmp_work_info;
CREATE TABLE tmp_sahm_dws.dws_sas_pty_user_info_df_tmp_work_info STORED AS PARQUET AS
SELECT member_id
     , (CASE employment_status_code
            WHEN 1  THEN 'Employee'
            WHEN 2  THEN 'BusinessMan/Woman'
            WHEN 3  THEN 'Free Business'
            WHEN 4  THEN 'Freelancer'
            WHEN 5  THEN 'Retired'
            WHEN 6  THEN 'House Wfe'
            WHEN 7  THEN 'Student'
            WHEN 99 THEN 'Other'
    END) AS employment_status_name
     , work_supplementary_description
     , industry_code
     , (CASE industry_code
            WHEN 101 THEN 'Accommodation and food service activities'
            WHEN 102 THEN 'Activities of extraterritorial organizations and bodies'
            WHEN 103 THEN 'Activities of households as employers'
            WHEN 104 THEN 'Administrative and support service activities'
            WHEN 105 THEN 'Agriculture, forestry, and fishing'
            WHEN 106 THEN 'Arts, entertainment, and recreation'
            WHEN 107 THEN 'Construction'
            WHEN 108 THEN 'Education'
            WHEN 109 THEN 'Electricity, gas, steam, and air conditioning supply'
            WHEN 110 THEN 'Financial and insurance activities'
            WHEN 111 THEN 'Human health and social work activities'
            WHEN 112 THEN 'Information and communication'
            WHEN 113 THEN 'Manufacturing'
            WHEN 114 THEN 'Mining and quarrying'
            WHEN 115 THEN 'Other service activities'
            WHEN 116 THEN 'Professional, scientific, and technical activities'
            WHEN 117 THEN 'Public administration and defense'
            WHEN 118 THEN 'Real estate activities'
            WHEN 119 THEN 'Transportation and storage'
            WHEN 120 THEN 'Water supply; sewerage, waste management, and remediation activities'
            WHEN 121 THEN 'Wholesale and retail trade'
    END) AS industry_name
     , position_title_code
     , (CASE position_title_code
            WHEN 1  THEN 'Business owner'
            WHEN 2  THEN 'Military'
            WHEN 3  THEN 'Chairman/Board Member'
            WHEN 4  THEN 'CEO/General Manager'
            WHEN 5  THEN 'Deputy Manager/Vice President/Director'
            WHEN 6  THEN 'Head/Manager/Supervisor'
            WHEN 7  THEN 'Professional(Doctor/Lawyer/Auditor)'
            WHEN 8  THEN 'Associate/Analyst/Sales/Marketing'
            WHEN 9  THEN 'Technician'
            WHEN 10 THEN 'Administration'
    END) AS position_title_name
     , employer_name
     , employer_phone_number
     , duration_of_employment
     , employer_address
FROM (
         SELECT member_id
              , MAX(employment_status)              AS employment_status_code
              , MAX(work_supplementary_description) AS work_supplementary_description
              , MAX(industry)                       AS industry_code
              , MAX(position_title)                 AS position_title_code
              , MAX(employer_name)                  AS employer_name
              , MAX(employer_phone_number)          AS employer_phone_number
              , MAX(duration_of_employment)         AS duration_of_employment
              , MAX(employer_address)               AS employer_address
         FROM (
                  SELECT member_id
                       , IF(attr_type = 1001, GET_JSON_OBJECT(attr_value, '$.value'), NULL) AS employment_status
                       , IF(attr_type = 1008, attr_value, NULL)                             AS work_supplementary_description -- 工作补充描述
                       , IF(attr_type = 1002, GET_JSON_OBJECT(attr_value, '$.value'), NULL) AS industry
                       , IF(attr_type = 1004, GET_JSON_OBJECT(attr_value, '$.value'), NULL) AS position_title
                       , IF(attr_type = 1005, attr_value, NULL)                             AS employer_name                  -- 雇主名称
                       , IF(attr_type = 1006, attr_value, NULL)                             AS employer_phone_number          -- 雇主电话
                       , IF(attr_type = 1003, GET_JSON_OBJECT(attr_value, '$.value'), NULL) AS duration_of_employment         -- 工作年限（年）
                       , IF(attr_type = 1007, attr_value, NULL)                             AS employer_address               -- 雇主地址
                  FROM sahm_dwd.dwd_sa_pty_customer_work_info_di
                  WHERE ds = '${start_date}'
                    AND related_type = 2
              ) t
         GROUP BY member_id
     ) t1;

-- 用户注册渠道
DROP TABLE IF EXISTS tmp_sahm_dws.dws_sas_pty_user_info_df_tmp_reg_channel;
CREATE TABLE tmp_sahm_dws.dws_sas_pty_user_info_df_tmp_reg_channel STORED AS PARQUET AS
SELECT member_id
     , t1.register_channel AS reg_channel
     , t3.channel_name     AS reg_channel_name
FROM (
         SELECT member_id
              , register_channel
         FROM sahm_dwd.dwd_sas_agt_account_apply_df
         WHERE register_channel IS NOT NULL
           AND status <> '0'
         GROUP BY member_id
                , register_channel
     ) t1
LEFT JOIN sahm_dim.dim_sa_pub_market_channel_df t3
ON t1.register_channel = t3.sell_channel;

-- 用户开户渠道
DROP TABLE IF EXISTS tmp_sahm_dws.dws_sas_pty_user_info_df_tmp_open_channel;
CREATE TABLE tmp_sahm_dws.dws_sas_pty_user_info_df_tmp_open_channel STORED AS PARQUET AS
SELECT t1.member_id
     , t1.sell_channel AS open_channel
     , t2.channel_name AS open_channel_name
FROM (
         SELECT member_id
              , sell_channel
         FROM sahm_dwd.dwd_sas_agt_account_apply_df
         WHERE sell_channel IS NOT NULL
           AND opened_time IS NOT NULL
           AND status <> '0'
           AND open_type = '0'
         GROUP BY member_id
                , sell_channel
     ) t1
LEFT JOIN sahm_dim.dim_sa_pub_market_channel_df t2
ON t1.sell_channel = t2.sell_channel;

-- 沙股、美股开户初始渠道
DROP TABLE IF EXISTS tmp_sahm_dws.dws_sas_pty_user_info_df_tmp_open_init_channel;
CREATE TABLE tmp_sahm_dws.dws_sas_pty_user_info_df_tmp_open_init_channel STORED AS PARQUET AS
SELECT member_id
     , sa_opened_channel AS sa_open_init_channel
     , t2.channel_name   AS sa_open_init_channel_name
     , us_opened_channel AS us_open_init_channel
     , t2.channel_name   AS us_open_init_channel_name
FROM sahm_dwd.dwd_sas_pty_customer_state_info_df t1
LEFT JOIN sahm_dim.dim_sa_pub_market_channel_df t2
ON t1.sa_opened_channel = t2.sell_channel
LEFT JOIN sahm_dim.dim_sa_pub_market_channel_df t3
ON t1.us_opened_channel = t3.sell_channel;

-- 用户开户来源
DROP TABLE IF EXISTS tmp_sahm_dws.dws_sas_pty_user_info_df_tmp_source;
CREATE TABLE tmp_sahm_dws.dws_sas_pty_user_info_df_tmp_source STORED AS PARQUET AS
SELECT member_id
     , source AS open_source
FROM sahm_dwd.dwd_sas_agt_account_apply_df
WHERE status <> '0'
  AND open_type = '0'
GROUP BY member_id
       , source;

-- 用户入金渠道
DROP TABLE IF EXISTS tmp_sahm_dws.dws_sas_pty_user_info_df_tmp_deposit_channel;
CREATE TABLE tmp_sahm_dws.dws_sas_pty_user_info_df_tmp_deposit_channel STORED AS PARQUET AS
SELECT member_id
     , t1.sell_channel AS deposit_channel
     , t2.channel_name AS deposit_channel_name
FROM (
         SELECT member_id
              , sell_channel
         FROM (
                  SELECT member_id
                       , sell_channel
                       , ROW_NUMBER() OVER (PARTITION BY member_id ORDER BY end_date ) AS rn
                  FROM sahm_dwd.dwd_sas_agt_member_money_deposit_df
                  WHERE status = 2
                    --and  deleted= 0
                    AND sell_channel IS NOT NULL
              ) a
         WHERE rn = 1
     ) t1
LEFT JOIN sahm_dim.dim_sa_pub_market_channel_df t2
ON t1.sell_channel = t2.sell_channel;

-- 用户注册、开户、入资的归因及最终归因
DROP TABLE IF EXISTS tmp_sahm_dws.dws_sas_pty_user_info_df_tmp_attr;
CREATE TABLE tmp_sahm_dws.dws_sas_pty_user_info_df_tmp_attr STORED AS PARQUET AS
SELECT member_id
     , MAX(IF(node_type = 0, channel_id, NULL))                AS attribution_channel
     , MAX(IF(node_type = 0, attribution_channel_name, NULL))  AS attribution_channel_name
     , MAX(IF(node_type = 0, channel_district, NULL))          AS channel_district
     , MAX(IF(node_type = 0, channel_department, NULL))        AS channel_department
     , MAX(IF(node_type = 0, parent_id1, NULL))                AS parent_id1
     , MAX(IF(node_type = 0, parent_id1_name, NULL))           AS parent_id1_name
     , MAX(IF(node_type = 0, parent_id2, NULL))                AS parent_id2
     , MAX(IF(node_type = 0, parent_id2_name, NULL))           AS parent_id2_name
     , MAX(IF(node_type = 0, channel_type, NULL))              AS channel_type
     , MAX(IF(node_type = 0, channel_type_name, NULL))         AS channel_type_name

     , MAX(IF(node_type = 1, channel_id, NULL))                AS reg_attribution_channel
     , MAX(IF(node_type = 1, attribution_channel_name, NULL))  AS reg_attribution_channel_name
     , MAX(IF(node_type = 1, channel_district, NULL))          AS reg_attribution_channel_district
     , MAX(IF(node_type = 1, channel_department, NULL))        AS reg_attribution_channel_department
     , MAX(IF(node_type = 1, parent_id1, NULL))                AS reg_attribution_parent_id1
     , MAX(IF(node_type = 1, parent_id1_name, NULL))           AS reg_attribution_parent_id1_name
     , MAX(IF(node_type = 1, parent_id2, NULL))                AS reg_attribution_parent_id2
     , MAX(IF(node_type = 1, parent_id2_name, NULL))           AS reg_attribution_parent_id2_name
     , MAX(IF(node_type = 1, channel_type, NULL))              AS reg_attribution_attribution_channel_type
     , MAX(IF(node_type = 1, channel_type_name, NULL))         AS reg_attribution_attribution_channel_type_name


     , MAX(IF(node_type = 3, channel_id, NULL))                AS open_attribution_channel
     , MAX(IF(node_type = 3, attribution_channel_name, NULL))  AS open_attribution_channel_name
     , MAX(IF(node_type = 3, channel_district, NULL))          AS open_attribution_channel_district
     , MAX(IF(node_type = 3, channel_department, NULL))        AS open_attribution_channel_department
     , MAX(IF(node_type = 3, parent_id1, NULL))                AS open_attribution_parent_id1
     , MAX(IF(node_type = 3, parent_id1_name, NULL))           AS open_attribution_parent_id1_name
     , MAX(IF(node_type = 3, parent_id2, NULL))                AS open_attribution_parent_id2
     , MAX(IF(node_type = 3, parent_id2_name, NULL))           AS open_attribution_parent_id2_name
     , MAX(IF(node_type = 3, channel_type, NULL))              AS open_attribution_attribution_channel_type
     , MAX(IF(node_type = 3, channel_type_name, NULL))         AS open_attribution_attribution_channel_type_name

     , MAX(IF(node_type = 4, channel_id, NULL))                AS deposit_attribution_channel --4:入资产
     , MAX(IF(node_type = 4, attribution_channel_name, NULL))  AS deposit_attribution_channel_name
     , MAX(IF(node_type = 4, channel_district, NULL))          AS deposit_attribution_channel_district
     , MAX(IF(node_type = 4, channel_department, NULL))        AS deposit_attribution_channel_department
     , MAX(IF(node_type = 4, parent_id1, NULL))                AS deposit_attribution_parent_id1
     , MAX(IF(node_type = 4, parent_id1_name, NULL))           AS deposit_attribution_parent_id1_name
     , MAX(IF(node_type = 4, parent_id2, NULL))                AS deposit_attribution_parent_id2
     , MAX(IF(node_type = 4, parent_id2_name, NULL))           AS deposit_attribution_parent_id2_name
     , MAX(IF(node_type = 4, channel_type, NULL))              AS deposit_attribution_channel_type
     , MAX(IF(node_type = 4, channel_type_name, NULL))         AS deposit_attribution_channel_type_name


     , MAX(IF(node_type = 31, channel_id, NULL))               AS sa_open_attribution_channel
     , MAX(IF(node_type = 31, attribution_channel_name, NULL)) AS sa_open_attribution_channel_name
     , MAX(IF(node_type = 31, channel_district, NULL))         AS sa_open_attribution_channel_district
     , MAX(IF(node_type = 31, channel_department, NULL))       AS sa_open_attribution_channel_department
     , MAX(IF(node_type = 31, parent_id1, NULL))               AS sa_open_attribution_parent_id1
     , MAX(IF(node_type = 31, parent_id1_name, NULL))          AS sa_open_attribution_parent_id1_name
     , MAX(IF(node_type = 31, parent_id2, NULL))               AS sa_open_attribution_parent_id2
     , MAX(IF(node_type = 31, parent_id2_name, NULL))          AS sa_open_attribution_parent_id2_name
     , MAX(IF(node_type = 31, channel_type, NULL))             AS sa_open_attribution_channel_type
     , MAX(IF(node_type = 31, channel_type_name, NULL))        AS sa_open_attribution_channel_type_name

     , MAX(IF(node_type = 32, channel_id, NULL))               AS us_open_attribution_channel
     , MAX(IF(node_type = 32, attribution_channel_name, NULL)) AS us_open_attribution_channel_name
     , MAX(IF(node_type = 32, channel_district, NULL))         AS us_open_attribution_channel_district
     , MAX(IF(node_type = 32, channel_department, NULL))       AS us_open_attribution_channel_department
     , MAX(IF(node_type = 32, parent_id1, NULL))               AS us_open_attribution_parent_id1
     , MAX(IF(node_type = 32, parent_id1_name, NULL))          AS us_open_attribution_parent_id1_name
     , MAX(IF(node_type = 32, parent_id2, NULL))               AS us_open_attribution_parent_id2
     , MAX(IF(node_type = 32, parent_id2_name, NULL))          AS us_open_attribution_parent_id2_name
     , MAX(IF(node_type = 32, channel_type, NULL))             AS us_open_attribution_channel_type
     , MAX(IF(node_type = 32, channel_type_name, NULL))        AS us_open_attribution_channel_type_name

FROM (
         SELECT mem.member_id
              , mem.node_type
              , mem.channel_id
              , nm.channel_name AS attribution_channel_name
              , nm.district     AS channel_district
              , nm.department   AS channel_department
              , nm.parent_id1
              , nm.parent_id1_name
              , nm.parent_id2
              , nm.parent_id2_name
              , nm.channel_type
              , nm.channel_type_name
         FROM sahm_dwd.dwd_sas_chn_member_attribution_node_df mem
         LEFT JOIN
         (
             SELECT sell_channel
                  , channel_name
                  , department
                  , district
                  , parent_id1
                  , parent_id1_name
                  , parent_id2
                  , parent_id2_name
                  , channel_type
                  , channel_type_name
             FROM sahm_dim.dim_sa_pub_market_channel_df
         ) nm --name
         ON mem.channel_id = nm.sell_channel
     ) t1
GROUP BY t1.member_id;

-- 用户经纪人信息
DROP TABLE IF EXISTS tmp_sahm_dws.dws_sas_pty_user_info_df_tmp_adviser_info;
CREATE TABLE tmp_sahm_dws.dws_sas_pty_user_info_df_tmp_adviser_info STORED AS PARQUET AS
SELECT DISTINCT t1.adviser_id
              , t2.adviser_account
              , t2.adviser_name
              , SUBSTR(t1.account_owner_id, 2, 8) AS client_id
FROM sahm_dwd.dwd_sas_pty_adviser_account_owner_di t1
INNER JOIN sahm_dwd.dwd_sas_pty_adviser_di t2
ON t1.adviser_id = t2.id
WHERE t1.ds = '${start_date}'
  AND t2.ds = '${start_date}';

-- 最终临时表
DROP TABLE IF EXISTS tmp_sahm_dws.dws_sas_pty_user_info_df_tmp;
CREATE TABLE tmp_sahm_dws.dws_sas_pty_user_info_df_tmp STORED AS PARQUET AS
SELECT base.member_id                                      --用户ID
     , base.hs_no                                          --华盛号
     , base.reg_channel                                    --注册初始渠道号
     , base.reg_channel_name                               --注册初始渠道名称
     , base.reg_date                                       --注册日期
     , base.reg_time                                       --注册时间
     , base.national_type                                  --地区类型
     , base.gender                                         --性别
     , base.name                                           --姓名
     , base.english_name
     , base.nick_name
     , base.nationality_code                               --国籍地区 [CHN，HKG，MAC，TWN, DEU]
     , base.open_date                                      --开户日期
     , base.open_time                                      --开户时间
     , base.open_type                                      --开户方式
     , base.age                                            --年龄
     , base.status                                         --客户状态
     , base.client_id                                      --恒生号
     , base.bss_id                                         --BSS号
     , base.client_type                                    --客户类别
     , base.account_owner_name                             --account_owner_name姓名
     , base.pi_flag                                        --专业投资者标签
     , base.additional_id                                  --沙特企业Additional Id
     , base.vat_number                                     --沙特企业增值税号码
     , base.annual_income                                  --年收入
     , base.customer_type                                  --用户类型[1:普通用户，2:企业用户]
     , base.email                                          --注册邮箱
     , base.account_opening_email                          --开户邮箱
     , base.mobile_code                                    --手机区号 [USA, CAN, HKG....]
     , base.mobile                                         --手机号
     , base.birth_date                                     --出生日期
     , base.id_kind                                        --证件类型
     , base.id_kind_name                                   --证件类型名称
     , base.id_no                                          --证件号码
     , base.id_card_address                                --证件地址
     , base.id_main_flag                                   --是否当前默认身份信息[0否，1是]
     , base.home_address                                   --住宅地址
     , base.company_address                                --公司地址
     , base.communication_address                          --通讯详细地址
     , base.communication_country_name                     --通讯地址国家
     , base.communication_province_name                    --通讯地址省份
     , base.communication_city_name                        --通讯地址城市
     , base.communication_district_name                    --通讯地址区域
     , base.communication_street_name                      --通讯地址街道名称
     , base.communication_building_number                  --通讯地址楼号
     , base.communication_unit_number                      --通讯地址单元号
     , base.communication_postal_code                      --通讯地址邮编
     , base.communication_additional_number                --通讯地址附加号码
     , src.open_source                                     --开户来源
     , adv.adviser_id                                      --经纪人id
     , adv.adviser_account                                 --经纪人账号
     , adv.adviser_name                                    --经纪人姓名
     , op.open_channel                                     --开户初始渠道号
     , op.open_channel_name                                --开户初始渠道名称
     , opi.sa_open_init_channel                            --沙股开户初始渠道号
     , opi.sa_open_init_channel_name                       --沙股开户初始渠道名称
     , opi.us_open_init_channel                            --美股开户初始渠道号
     , opi.us_open_init_channel_name                       --美股开户初始渠道名称
     , dps.deposit_channel                                 --入资初始渠道号
     , dps.deposit_channel_name                            --入资初始渠道名称
     , attr.attribution_channel                            --归因渠道号
     , attr.attribution_channel_name                       --归因渠道名称
     , attr.channel_district                               --渠道地区名称
     , attr.channel_department                             --渠道部门名称
     , attr.parent_id1                                     --一级结构号
     , attr.parent_id1_name                                --一级结构渠道名
     , attr.parent_id2                                     --二级结构号
     , attr.parent_id2_name                                --二级结构渠道名
     , attr.channel_type                                   --渠道类型code
     , attr.channel_type_name                              --渠道类型名称
     , attr.reg_attribution_channel                        --注册归因渠道号
     , attr.reg_attribution_channel_name                   --注册归因渠道名称
     , attr.reg_attribution_channel_district               --注册归因渠道地区名称
     , attr.reg_attribution_channel_department             --注册归因渠道部门
     , attr.reg_attribution_parent_id1                     --注册归因渠道一级结构号
     , attr.reg_attribution_parent_id1_name                --注册归因渠道一级结构名
     , attr.reg_attribution_parent_id2                     --注册归因渠道二级结构号
     , attr.reg_attribution_parent_id2_name                --注册归因渠道二级结构名
     , attr.reg_attribution_attribution_channel_type       --注册归因渠道类型code
     , attr.reg_attribution_attribution_channel_type_name  --注册归因渠道类型名称
     , attr.open_attribution_channel                       --开户归因渠道号
     , attr.open_attribution_channel_name                  --开户归因渠道名称
     , attr.open_attribution_channel_district              --开户归因渠道地区名称
     , attr.open_attribution_channel_department            --开户归因渠道部门名称
     , attr.open_attribution_parent_id1                    --开户归因渠道一级结构号
     , attr.open_attribution_parent_id1_name               --开户归因渠道一级结构名
     , attr.open_attribution_parent_id2                    --开户归因渠道二级结构号
     , attr.open_attribution_parent_id2_name               --开户归因渠道二级结构名
     , attr.open_attribution_attribution_channel_type      --开户归因渠道类型code
     , attr.open_attribution_attribution_channel_type_name --开户归因渠道类型名称
     , attr.deposit_attribution_channel                    --入资归因渠道号
     , attr.deposit_attribution_channel_name               --入资归因渠道名称
     , attr.deposit_attribution_channel_district           --入资归因渠道地区名称
     , attr.deposit_attribution_channel_department         --入资归因渠道部门
     , attr.deposit_attribution_parent_id1                 --入资归因渠道一级结构号
     , attr.deposit_attribution_parent_id1_name            --入资归因渠道一级结构名
     , attr.deposit_attribution_parent_id2                 --入资归因渠道二级结构号
     , attr.deposit_attribution_parent_id2_name            --入资归因渠道二级结构名
     , attr.deposit_attribution_channel_type               --入资归因渠道类型号
     , attr.deposit_attribution_channel_type_name          --入资归因渠道类型名称
     , attr.sa_open_attribution_channel                    --沙股开户归因渠道号
     , attr.sa_open_attribution_channel_name               --沙股开户归因渠道名称
     , attr.sa_open_attribution_channel_district           --沙股开户归因渠道地区名称
     , attr.sa_open_attribution_channel_department         --沙股开户归因渠道部门
     , attr.sa_open_attribution_parent_id1                 --沙股开户归因渠道一级结构号
     , attr.sa_open_attribution_parent_id1_name            --沙股开户归因渠道一级结构名
     , attr.sa_open_attribution_parent_id2                 --沙股开户归因渠道二级结构号
     , attr.sa_open_attribution_parent_id2_name            --沙股开户归因渠道二级结构名
     , attr.sa_open_attribution_channel_type               --沙股开户归因渠道类型号
     , attr.sa_open_attribution_channel_type_name          --沙股开户归因渠道类型名称
     , attr.us_open_attribution_channel                    --美股开户归因渠道号
     , attr.us_open_attribution_channel_name               --美股开户归因渠道名称
     , attr.us_open_attribution_channel_district           --美股开户归因渠道地区名称
     , attr.us_open_attribution_channel_department         --美股开户归因渠道部门
     , attr.us_open_attribution_parent_id1                 --美股开户归因渠道一级结构号
     , attr.us_open_attribution_parent_id1_name            --美股开户归因渠道一级结构名
     , attr.us_open_attribution_parent_id2                 --美股开户归因渠道二级结构号
     , attr.us_open_attribution_parent_id2_name            --美股开户归因渠道二级结构名
     , attr.us_open_attribution_channel_type               --美股开户归因渠道类型号
     , attr.us_open_attribution_channel_type_name          --美股开户归因渠道类型名称
     , ext.marital_status_name                             --婚姻状态[SINGLE,MARRIED,DIVORCED,WIDOWED]
     , ext.education_level_name                            --教育水平[PRIMARY,INTERMEDIATE,HIGH_SCHOOL,DIPLOMA,BACHELOR,POSTGRADUATE]
     , ext.number_of_dependents                            --家庭成员数量
     , ext.country_of_birth                                --出生国家
     , ext.city_of_birth                                   --出生城市
     , ext.another_nationality_flag                        --是否有另一国籍
     , ext.another_nationality                             --另一个国籍
     , ext.is_tax_resident_other_country                   --是否为沙特以外国家的税务居民
     , ext.tin_country_code                                --税务国家代码
     , ext.is_having_tin                                   --是否有TIN（Tax Identification Number 税务识别号）
     , ext.not_tin_reason                                  --无TIN编号的原因
     , ext.tin                                             --TIN编号
     , wk.employment_status_name                           --就业情况[Employee,BusinessMan/Woman,Free Business,Freelancer,Retired,House Wfe,Student,Other]
     , wk.work_supplementary_description                   --工作补充描述
     , wk.industry_code                                    --行业code
     , wk.industry_name                                    --行业
     , wk.position_title_code                              --职位code
     , wk.position_title_name                              --职位名称
     , wk.employer_name                                    --雇主名称
     , wk.employer_phone_number                            --雇主电话
     , wk.duration_of_employment                           --工作年限（年）
     , wk.employer_address                                 --雇主地址
     , CURRENT_TIMESTAMP AS created_time
     , CURRENT_TIMESTAMP AS updated_time
FROM tmp_sahm_dws.dws_sas_pty_user_info_df_tmp_base_info base
LEFT JOIN tmp_sahm_dws.dws_sas_pty_user_info_df_tmp_open_channel op
ON base.member_id = op.member_id
LEFT JOIN tmp_sahm_dws.dws_sas_pty_user_info_df_tmp_open_init_channel opi
ON base.member_id = opi.member_id
LEFT JOIN tmp_sahm_dws.dws_sas_pty_user_info_df_tmp_source src
ON base.member_id = src.member_id
LEFT JOIN tmp_sahm_dws.dws_sas_pty_user_info_df_tmp_attr attr -- 归因
ON base.member_id = attr.member_id
LEFT JOIN tmp_sahm_dws.dws_sas_pty_user_info_df_tmp_deposit_channel dps
ON base.member_id = dps.member_id
LEFT JOIN tmp_sahm_dws.dws_sas_pty_user_info_df_tmp_adviser_info adv
ON base.client_id = adv.client_id
LEFT JOIN tmp_sahm_dws.dws_sas_pty_user_info_df_tmp_customer_ext_info ext
ON base.member_id = ext.member_id
LEFT JOIN tmp_sahm_dws.dws_sas_pty_user_info_df_tmp_work_info wk
ON base.member_id = wk.member_id
;
-- SET hive.stats.autogather=false; -- 不自动收集表和分区的统计信息
-- 写入正式表
INSERT OVERWRITE TABLE sahm_dws.dws_sas_pty_user_info_df
SELECT member_id                                      -- 用户ID
     , hs_no                                          -- 华盛号
     , reg_channel                                    -- 注册初始渠道号
     , reg_channel_name                               -- 注册初始渠道名称
     , reg_date                                       -- 注册日期
     , reg_time                                       -- 注册时间
     , national_type                                  -- 地区类型
     , gender                                         -- 性别
     , name                                           -- 姓名
     , english_name                                   -- 英文名
     , nick_name                                      -- 昵称
     , nationality_code                               -- 国籍地区 [CHN，HKG，MAC，TWN, DEU]
     , open_date                                      -- 开户日期
     , open_time                                      -- 开户时间
     , open_type                                      -- 开户方式
     , age                                            -- 年龄
     , status                                         -- 客户状态
     , client_id                                      -- 恒生号
     , bss_id                                         -- BSS号
     , client_type                                    -- 客户类别
     , account_owner_name                             -- account_owner_name姓名
     , pi_flag                                        -- 专业投资者标签
     , additional_id                                  -- 沙特企业Additional Id
     , vat_number                                     -- 沙特企业增值税号码
     , annual_income                                  -- 年收入
     , customer_type                                  -- 用户类型[1:普通用户，2:企业用户]
     , email                                          -- 邮箱
     , account_opening_email
     , mobile_code                                    -- 手机区号 [USA, CAN, HKG....]
     , mobile                                         -- 手机号
     , birth_date                                     -- 出生日期
     , id_kind                                        -- 证件类型
     , id_kind_name                                   -- 证件类型名称
     , id_no                                          -- 证件号码
     , id_card_address                                -- 证件地址
     , id_main_flag                                   -- 是否当前默认身份信息[0否，1是]
     , home_address                                   -- 住宅地址
     , company_address                                -- 公司地址
     , communication_address                          -- 通讯详细地址
     , communication_country_name                     -- 通讯地址国家
     , communication_province_name                    -- 通讯地址省份
     , communication_city_name                        -- 通讯地址城市
     , communication_district_name                    -- 通讯地址区域
     , communication_street_name                      -- 通讯地址街道名称
     , communication_building_number                  -- 通讯地址楼号
     , communication_unit_number                      -- 通讯地址单元号
     , communication_postal_code                      -- 通讯地址邮编
     , communication_additional_number                -- 通讯地址附加号码
     , open_source                                    -- 开户来源
     , adviser_id                                     -- 经纪人id
     , adviser_account                                -- 经纪人账号
     , adviser_name                                   -- 经纪人姓名
     , open_channel                                   -- 开户初始渠道号
     , open_channel_name                              -- 开户初始渠道名称
     , sa_open_init_channel                           -- 沙股开户初始渠道号
     , sa_open_init_channel_name                      -- 沙股开户初始渠道名称
     , us_open_init_channel                           -- 美股开户初始渠道号
     , us_open_init_channel_name                      -- 美股开户初始渠道名称
     , deposit_channel                                -- 入资初始渠道号
     , deposit_channel_name                           -- 入资初始渠道名称
     , attribution_channel                            -- 归因渠道号
     , attribution_channel_name                       -- 归因渠道名称
     , channel_district                               -- 渠道地区名称
     , channel_department                             -- 渠道部门名称
     , parent_id1                                     -- 一级结构号
     , parent_id1_name                                -- 一级结构渠道名
     , parent_id2                                     -- 二级结构号
     , parent_id2_name                                -- 二级结构渠道名
     , channel_type                                   -- 渠道类型code
     , channel_type_name                              -- 渠道类型名称
     , reg_attribution_channel                        -- 注册归因渠道号
     , reg_attribution_channel_name                   -- 注册归因渠道名称
     , reg_attribution_channel_district               -- 注册归因渠道地区名称
     , reg_attribution_channel_department             -- 注册归因渠道部门
     , reg_attribution_parent_id1                     -- 注册归因渠道一级结构号
     , reg_attribution_parent_id1_name                -- 注册归因渠道一级结构名
     , reg_attribution_parent_id2                     -- 注册归因渠道二级结构号
     , reg_attribution_parent_id2_name                -- 注册归因渠道二级结构名
     , reg_attribution_attribution_channel_type       -- 注册归因渠道类型code
     , reg_attribution_attribution_channel_type_name  -- 注册归因渠道类型名称
     , open_attribution_channel                       -- 开户归因渠道号
     , open_attribution_channel_name                  -- 开户归因渠道名称
     , open_attribution_channel_district              -- 开户归因渠道地区名称
     , open_attribution_channel_department            -- 开户归因渠道部门名称
     , open_attribution_parent_id1                    -- 开户归因渠道一级结构号
     , open_attribution_parent_id1_name               -- 开户归因渠道一级结构名
     , open_attribution_parent_id2                    -- 开户归因渠道二级结构号
     , open_attribution_parent_id2_name               -- 开户归因渠道二级结构名
     , open_attribution_attribution_channel_type      -- 开户归因渠道类型code
     , open_attribution_attribution_channel_type_name -- 开户归因渠道类型名称
     , deposit_attribution_channel                    -- 入资归因渠道号
     , deposit_attribution_channel_name               -- 入资归因渠道名称
     , deposit_attribution_channel_district           -- 入资归因渠道地区名称
     , deposit_attribution_channel_department         -- 入资归因渠道部门
     , deposit_attribution_parent_id1                 -- 入资归因渠道一级结构号
     , deposit_attribution_parent_id1_name            -- 入资归因渠道一级结构名
     , deposit_attribution_parent_id2                 -- 入资归因渠道二级结构号
     , deposit_attribution_parent_id2_name            -- 入资归因渠道二级结构名
     , deposit_attribution_channel_type               -- 入资归因渠道类型号
     , deposit_attribution_channel_type_name          -- 入资归因渠道类型名称
     , sa_open_attribution_channel                    -- 沙股开户归因渠道号
     , sa_open_attribution_channel_name               -- 沙股开户归因渠道名称
     , sa_open_attribution_channel_district           -- 沙股开户归因渠道地区名称
     , sa_open_attribution_channel_department         -- 沙股开户归因渠道部门
     , sa_open_attribution_parent_id1                 -- 沙股开户归因渠道一级结构号
     , sa_open_attribution_parent_id1_name            -- 沙股开户归因渠道一级结构名
     , sa_open_attribution_parent_id2                 -- 沙股开户归因渠道二级结构号
     , sa_open_attribution_parent_id2_name            -- 沙股开户归因渠道二级结构名
     , sa_open_attribution_channel_type               -- 沙股开户归因渠道类型号
     , sa_open_attribution_channel_type_name          -- 沙股开户归因渠道类型名称
     , us_open_attribution_channel                    -- 美股开户归因渠道号
     , us_open_attribution_channel_name               -- 美股开户归因渠道名称
     , us_open_attribution_channel_district           -- 美股开户归因渠道地区名称
     , us_open_attribution_channel_department         -- 美股开户归因渠道部门
     , us_open_attribution_parent_id1                 -- 美股开户归因渠道一级结构号
     , us_open_attribution_parent_id1_name            -- 美股开户归因渠道一级结构名
     , us_open_attribution_parent_id2                 -- 美股开户归因渠道二级结构号
     , us_open_attribution_parent_id2_name            -- 美股开户归因渠道二级结构名
     , us_open_attribution_channel_type               -- 美股开户归因渠道类型号
     , us_open_attribution_channel_type_name          -- 美股开户归因渠道类型名称
     , marital_status_name                            -- 婚姻状态[SINGLE,MARRIED,DIVORCED,WIDOWED]
     , education_level_name                           -- 教育水平[PRIMARY,INTERMEDIATE,HIGH_SCHOOL,DIPLOMA,BACHELOR,POSTGRADUATE]
     , number_of_dependents                           -- 家庭成员数量
     , country_of_birth                               -- 出生国家
     , city_of_birth                                  -- 出生城市
     , another_nationality_flag                       -- 是否有另一国籍,0：否，1：是
     , another_nationality                            -- 另一个国籍
     , is_tax_resident_other_country                  -- 是否为沙特以外国家的税务居民
     , tin_country_code                               -- 税务国家代码
     , is_having_tin                                  -- 是否有TIN（Tax Identification Number 税务识别号）
     , not_tin_reason                                 -- 无TIN编号的原因
     , tin                                            -- TIN编号
     , employment_status_name                         -- 就业情况[Employee,BusinessMan/Woman,Free Business,Freelancer,Retired,House Wfe,Student,Other]
     , work_supplementary_description                 -- 工作补充描述
     , industry_code                                  -- 行业code
     , industry_name                                  -- 行业
     , position_title_code                            -- 职位code
     , position_title_name                            -- 职位名称
     , employer_name                                  -- 雇主名称
     , employer_phone_number                          -- 雇主电话
     , duration_of_employment                         -- 工作年限（年）
     , employer_address                               -- 雇主地址
     , created_time                                   -- 数据写入hive时间
     , updated_time                                   -- 数据写入hive时间
FROM tmp_sahm_dws.dws_sas_pty_user_info_df_tmp;