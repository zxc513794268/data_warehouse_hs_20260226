SET ods_partition=IF('${sync_type}' = 'init', '1970-01-01', '${execution_date}');
INSERT OVERWRITE TABLE sahm_dwd.dwd_sa_appsflyer_protect360_di PARTITION (ds)
SELECT attributed_touch_type                                         -- UA互动类型：用户与广告的首次互动形式（click点击/impression展示/pre-installed预装）
     , attributed_touch_time                                         -- 互动时间：AF记录的广告首次互动时间（格式：yyyy-MM-dd HH:mm:ss）
     , install_time                                                  -- 激活时间：应用首次激活打开时间（用户完成安装后的首次启动时间）
     , event_time                                                    -- 事件时间：激活事件触发时间（格式：yyyy-MM-dd HH:mm:ss）
     , event_name                                                    -- 事件类型：固定为"install"（激活事件）或归因事件名称
     , event_value                                                   -- 事件详情：SDK上报的激活相关附加信息（如渠道参数、自定义字段）
     , event_revenue                                                 -- 事件收入：激活关联的收入金额（若有，如付费激活奖励）
     , event_revenue_currency                                        -- 收入货币：事件收入的ISO-4217货币代码（如USD、SAR）
     , event_revenue_usd                                             -- 收入（美元）：统一换算为USD的收入金额（用于跨货币统计）
     , event_source                                                  -- 事件来源：数据上报方式（SDK客户端/S2S服务器端）
     , is_receipt_validated                                          -- 收据验证：iOS内购收据验证状态（true/false/null，未配置则为空）
     , partner                                                       -- 广告合作伙伴：代理商或PMD名称（如Google Ads、Meta Ads）
     , media_source                                                  -- 媒体渠道：最终归因的广告平台或"restricted"（受限渠道）
     , channel                                                       -- 流量入口：媒体渠道的细分来源（如Google的YouTube、Meta的Instagram）
     , keywords                                                      -- 搜索关键词：用户在广告平台搜索的关键词（由平台上报）
     , campaign                                                      -- 广告系列：广告主创建的推广系列名称（如"Q2_Protect360_Campaign"）
     , campaign_id                                                   -- 系列ID：广告平台中广告系列的唯一标识符
     , adset                                                         -- 广告组：广告系列下的细分单元名称（如"Mobile_Install_Group"）
     , adset_id                                                      -- 广告组ID：广告平台中广告组的唯一标识符
     , ad                                                            -- 广告名称：具体广告素材名称（如"Install_Banner_Ad"）
     , ad_id                                                         -- 广告ID：广告平台中广告素材的唯一标识符
     , ad_type                                                       -- 广告类型：展示形式（banner横幅/interstitial插屏/video视频等）
     , site_id                                                       -- 子渠道ID：媒体渠道下的细分推广位ID（用于效果追踪）
     , sub_site_id                                                   -- 次级渠道ID：更细粒度的推广位ID（多层级渠道分析）
     , sub_param_1                                                   -- 自定义参数1：广告主自定义追踪参数（如活动ID、用户分组）
     , sub_param_2                                                   -- 自定义参数2：扩展业务参数（同sub_param_1）
     , sub_param_3                                                   -- 自定义参数3：扩展业务参数（同sub_param_1）
     , sub_param_4                                                   -- 自定义参数4：扩展业务参数（同sub_param_1）
     , sub_param_5                                                   -- 自定义参数5：扩展业务参数（同sub_param_1）
     , cost_model                                                    -- 成本模型：归因链接上报的成本类型（CPC/CPI/CPM，当前统一按CPI计算）
     , cost_value                                                    -- 成本金额：对应成本模型的货币金额（最多4位小数，如2.9995）
     , cost_currency                                                 -- 成本货币：ISO-4217代码（默认USD）
     , contributor_1_partner                                         -- 辅助归因1-合作伙伴：首次非最终互动的广告合作伙伴（多触点归因）
     , contributor_1_media_source                                    -- 辅助归因1-渠道：首次非最终互动的媒体渠道
     , contributor_1_campaign                                        -- 辅助归因1-系列：首次非最终互动的广告系列
     , contributor_1_touch_type                                      -- 辅助归因1-类型：首次非最终互动形式（click/impression）
     , contributor_1_touch_time                                      -- 辅助归因1-时间：首次非最终互动的时间
     , contributor_2_partner                                         -- 辅助归因2-合作伙伴：第二次非最终互动的广告合作伙伴
     , contributor_2_media_source                                    -- 辅助归因2-渠道：第二次非最终互动的媒体渠道
     , contributor_2_campaign                                        -- 辅助归因2-系列：第二次非最终互动的广告系列
     , contributor_2_touch_type                                      -- 辅助归因2-类型：第二次非最终互动形式
     , contributor_2_touch_time                                      -- 辅助归因2-时间：第二次非最终互动的时间
     , contributor_3_partner                                         -- 辅助归因3-合作伙伴：第三次非最终互动的广告合作伙伴
     , contributor_3_media_source                                    -- 辅助归因3-渠道：第三次非最终互动的媒体渠道
     , contributor_3_campaign                                        -- 辅助归因3-系列：第三次非最终互动的广告系列
     , contributor_3_touch_type                                      -- 辅助归因3-类型：第三次非最终互动形式
     , contributor_3_touch_time                                      -- 辅助归因3-时间：第三次非最终互动的时间
     , region                                                        -- 设备区域：根据IP地址判断的大洲/大区域（如"Asia"）
     , country_code                                                  -- 国家代码：ISO 3166-1 alpha-2代码（如SA-沙特）
     , state                                                         -- 州/省：IP地址对应的二级行政区域（如"Mecca Province"）
     , city                                                          -- 城市：IP地址对应的具体城市（如"Jeddah"）
     , postal_code                                                   -- 邮政编码：IP地址对应的邮编信息
     , dma                                                           -- 指定市场区域：Nielsen定义的媒体市场区域（广告投放分析）
     , ip                                                            -- 设备IP：IPv4/IPv6地址（可掩码处理保护隐私）
     , wifi                                                          -- 网络类型：true（Wi-Fi）/false（移动数据）
     , operator                                                      -- 移动运营商：SIM卡MCC/MNC识别的名称（如STC、Zain）
     , carrier                                                       -- 系统运营商：安卓系统获取的运营商名称（getSimCarrierIdName()）
     , language                                                      -- 设备语言：系统语言环境（ll-DD格式，如ar-SA）
     , appsflyer_id                                                  -- AF用户ID：SDK生成的设备唯一标识符（跨事件归因）
     , advertising_id                                                -- 安卓广告ID：可重置的GAID（用于广告追踪）
     , idfa                                                          -- iOS广告ID：可重置的广告标识符（不可用则为0）
     , android_id                                                    -- 安卓设备ID：不可重置的硬件标识符（长期追踪）
     , customer_user_id                                              -- 客户用户ID：广告主自定义用户标识（如会员ID）
     , imei                                                          -- IMEI码：手机设备唯一标识符（不可重置）
     , idfv                                                          -- iOS开发者ID：同一开发者下应用共享的设备标识
     , platform                                                      -- 设备平台：iOS/Android/Windows Mobile
     , device_type                                                   -- 设备型号：商业名称（如"iPhone 15 Pro"、"Samsung Galaxy S23"）
     , os_version                                                    -- 系统版本：设备OS版本（如"iOS 17.4"、"Android 14"）
     , app_version                                                   -- 应用版本：广告主设置的版本号（如"3.1.0"）
     , sdk_version                                                   -- AF SDK版本：集成的SDK版本（如"6.16.0"）
     , app_id                                                        -- AF应用ID：AF后台分配的唯一标识（如"123456789"）
     , app_name                                                      -- 应用名称：广告主设置的应用全称（如"Saudi Protect360 App"）
     , bundle_id                                                     -- iOS包ID：Apple定义的Bundle Identifier（如"com.sa.protect360"）
     , is_retargeting                                                -- 重定向标记：是否为再营销广告（UA场景固定为False）
     , retargeting_conversion_type                                   -- 重定向类型：UA场景下为"卸载重装"（用户重新安装）
     , attribution_lookback                                          -- 归因窗口：广告互动到激活的有效时间范围（如"30d"）
     , reengagement_window                                           -- 再互动窗口：用户沉默后重新互动的时间范围
     , is_primary_attribution                                        -- 主归因标记：是否为最终归因路径（UA场景固定为True）
     , user_agent                                                    -- 用户代理：HTTP请求中的设备/浏览器信息字符串
     , http_referrer                                                 -- 跳转来源：点击广告前的网页地址（追踪流量来源）
     , original_url                                                  -- 原始链接：用户点击的广告URL（品牌链接时显示品牌地址）
     , ''                                    AS store_reinstall      -- 商店重装：是否通过应用商店重新安装（True/False）-360应用内事件才有
     , ''                                    AS impressions          -- 展示次数：广告曝光次数（衡量曝光量）-360应用内事件才有
     , contributor_3_match_type                                      -- 辅助归因3匹配类型：第三次互动与激活的匹配方式（如"click"）
     , detection_date                                                -- 检测日期：Protect360检测到异常激活的日期（格式：yyyy-MM-dd）
     , google_play_click_time                                        -- GP点击时间：用户点击Google Play广告的时间（Android专用）
     , match_type                                                    -- 匹配类型：广告互动与激活的归因方式（点击/展示归因）
     , ''                                    AS mediation_network    -- 广告中介：展示广告的中介平台（如AdMob、Unity Ads）-360应用内事件才有
     , ''                                    AS oaid                 -- 安卓匿名ID：替代GAID的隐私合规标识符-360应用内事件才有
     , ''                                    AS deeplink_url         -- 深度链接：激活后跳转的应用内页面URL（如"protect360://setup"）-360应用内事件才有
     , google_play_broadcast_referrer                                -- GP广播来源：Android广播接收的安装来源信息
     , google_play_install_begin_time                                -- GP安装开始：用户启动应用商店安装的时间（Android专用）
     , custom_data                                                   -- 自定义数据：广告主上报的额外参数（JSON格式）
     , fraud_reason                                                  -- 欺诈原因：Protect360标记的拦截原因（如"设备农场"、"虚假IP"）
     , rejected_reason                                               -- 拒绝原因：激活数据被拒绝的具体原因（如"重复激活"）
     , device_download_time                                          -- 下载时间：应用从商店下载完成的时间
     , keyword_match_type                                            -- 关键词匹配：广告关键词与用户搜索的匹配方式（广泛/精确匹配）
     , contributor_1_match_type                                      -- 辅助归因1匹配：首次互动与激活的匹配方式
     , contributor_2_match_type                                      -- 辅助归因2匹配：第二次互动与激活的匹配方式
     , device_model                                                  -- 设备型号：技术型号（如"iPhone15,3"、"小米23013PC7C"）
     , ''                                    AS monetization_network -- 变现网络：应用内广告变现合作平台（如AdColony、Vungle）-360应用内事件才有
     , ''                                    AS segment              -- 用户分群：广告主定义的标签（如"高风险设备"、"自然流量用户"）-360应用内事件才有
     , ''                                    AS is_lat               -- 限制追踪：用户是否开启LAT（iOS限制广告追踪，True/False）-360应用内事件才有
     , fraud_reasons                                                 -- 欺诈标签：多个欺诈检测结果（逗号分隔，如"emulator,proxy"）
     , fraud_sub_reason                                              -- 次级欺诈原因：更细粒度的拦截原因（如"rooted_device"）
     , google_play_referrer                                          -- GP来源参数：Google Play安装Referrer（追踪商店来源）
     , device_category                                               -- 设备分类：手机/平板/可穿戴设备
     , ''                                    AS event_time_tz        -- 事件时区：事件时间对应的时区（如"+03:00"）-360应用内事件才有
     , rejected_reason_value                                         -- 拒绝原因值：触发拒绝的具体字段值（如重复的appsflyer_id）
     , ''                                    AS ad_unit              -- 广告单元：广告展示的具体单元ID（变现分析用）-360应用内事件才有
     , ''                                    AS keyword_id           -- 关键词ID：广告平台中关键词的唯一标识-360应用内事件才有
     , ''                                    AS placement            -- 广告位：应用内展示位置（如"开屏广告"、"底部横幅"）-360应用内事件才有
     , network_account_id                                            -- 网络账号ID：广告主在平台的账号ID（关联后台数据）
     , install_app_store                                             -- 安装商店：应用下载来源（Google Play/App Store/Amazon Store）
     , amazon_fire_id                                                -- 亚马逊设备ID：亚马逊Fire设备的广告标识符
     , att                                                           -- iOS追踪权限：用户是否允许广告追踪（App Tracking Transparency）
     , install_time_tz                                               -- 激活时区：激活时间对应的时区（如"+03:00"，用于时区转换）-360install才有
     , engagement_type                                               -- 互动类型：用户与广告的具体互动形式（如"click to install"点击安装、"video viewed"视频观看）-360install才有
     , blocked_reason_value                                          -- 阻止原因值：触发Protect360阻止规则的具体字段值（如被屏蔽的IP地址、异常的设备ID）-360install才有
     , ${ods_partition}                      AS source_inst
     , `current_timestamp`()                 AS load_time
     , DATE_FORMAT(event_time, 'yyyy-MM-dd') AS ds
FROM sahm_ods.ods_ksa_appsflyer_protect360_install_di
WHERE ds = ${ods_partition}
  AND LOWER(event_time) != 'event time'
UNION ALL
SELECT attributed_touch_type                                         -- UA互动类型：用户与广告的首次互动形式（click点击/impression展示/pre-installed预装）
     , attributed_touch_time                                         -- 互动时间：AF记录的广告首次互动时间（格式：yyyy-MM-dd HH:mm:ss）
     , install_time                                                  -- 激活时间：应用首次激活打开时间（用户完成安装后的首次启动时间）
     , event_time                                                    -- 事件时间：激活事件触发时间（格式：yyyy-MM-dd HH:mm:ss）
     , event_name                                                    -- 事件类型：固定为"install"（激活事件）或归因事件名称
     , event_value                                                   -- 事件详情：SDK上报的激活相关附加信息（如渠道参数、自定义字段）
     , event_revenue                                                 -- 事件收入：激活关联的收入金额（若有，如付费激活奖励）
     , event_revenue_currency                                        -- 收入货币：事件收入的ISO-4217货币代码（如USD、SAR）
     , event_revenue_usd                                             -- 收入（美元）：统一换算为USD的收入金额（用于跨货币统计）
     , event_source                                                  -- 事件来源：数据上报方式（SDK客户端/S2S服务器端）
     , is_receipt_validated                                          -- 收据验证：iOS内购收据验证状态（true/false/null，未配置则为空）
     , partner                                                       -- 广告合作伙伴：代理商或PMD名称（如Google Ads、Meta Ads）
     , media_source                                                  -- 媒体渠道：最终归因的广告平台或"restricted"（受限渠道）
     , channel                                                       -- 流量入口：媒体渠道的细分来源（如Google的YouTube、Meta的Instagram）
     , keywords                                                      -- 搜索关键词：用户在广告平台搜索的关键词（由平台上报）
     , campaign                                                      -- 广告系列：广告主创建的推广系列名称（如"Q2_Protect360_Campaign"）
     , campaign_id                                                   -- 系列ID：广告平台中广告系列的唯一标识符
     , adset                                                         -- 广告组：广告系列下的细分单元名称（如"Mobile_Install_Group"）
     , adset_id                                                      -- 广告组ID：广告平台中广告组的唯一标识符
     , ad                                                            -- 广告名称：具体广告素材名称（如"Install_Banner_Ad"）
     , ad_id                                                         -- 广告ID：广告平台中广告素材的唯一标识符
     , ad_type                                                       -- 广告类型：展示形式（banner横幅/interstitial插屏/video视频等）
     , site_id                                                       -- 子渠道ID：媒体渠道下的细分推广位ID（用于效果追踪）
     , sub_site_id                                                   -- 次级渠道ID：更细粒度的推广位ID（多层级渠道分析）
     , sub_param_1                                                   -- 自定义参数1：广告主自定义追踪参数（如活动ID、用户分组）
     , sub_param_2                                                   -- 自定义参数2：扩展业务参数（同sub_param_1）
     , sub_param_3                                                   -- 自定义参数3：扩展业务参数（同sub_param_1）
     , sub_param_4                                                   -- 自定义参数4：扩展业务参数（同sub_param_1）
     , sub_param_5                                                   -- 自定义参数5：扩展业务参数（同sub_param_1）
     , cost_model                                                    -- 成本模型：归因链接上报的成本类型（CPC/CPI/CPM，当前统一按CPI计算）
     , cost_value                                                    -- 成本金额：对应成本模型的货币金额（最多4位小数，如2.9995）
     , cost_currency                                                 -- 成本货币：ISO-4217代码（默认USD）
     , contributor_1_partner                                         -- 辅助归因1-合作伙伴：首次非最终互动的广告合作伙伴（多触点归因）
     , contributor_1_media_source                                    -- 辅助归因1-渠道：首次非最终互动的媒体渠道
     , contributor_1_campaign                                        -- 辅助归因1-系列：首次非最终互动的广告系列
     , contributor_1_touch_type                                      -- 辅助归因1-类型：首次非最终互动形式（click/impression）
     , contributor_1_touch_time                                      -- 辅助归因1-时间：首次非最终互动的时间
     , contributor_2_partner                                         -- 辅助归因2-合作伙伴：第二次非最终互动的广告合作伙伴
     , contributor_2_media_source                                    -- 辅助归因2-渠道：第二次非最终互动的媒体渠道
     , contributor_2_campaign                                        -- 辅助归因2-系列：第二次非最终互动的广告系列
     , contributor_2_touch_type                                      -- 辅助归因2-类型：第二次非最终互动形式
     , contributor_2_touch_time                                      -- 辅助归因2-时间：第二次非最终互动的时间
     , contributor_3_partner                                         -- 辅助归因3-合作伙伴：第三次非最终互动的广告合作伙伴
     , contributor_3_media_source                                    -- 辅助归因3-渠道：第三次非最终互动的媒体渠道
     , contributor_3_campaign                                        -- 辅助归因3-系列：第三次非最终互动的广告系列
     , contributor_3_touch_type                                      -- 辅助归因3-类型：第三次非最终互动形式
     , contributor_3_touch_time                                      -- 辅助归因3-时间：第三次非最终互动的时间
     , region                                                        -- 设备区域：根据IP地址判断的大洲/大区域（如"Asia"）
     --, country_code                                                  -- 国家代码：ISO 3166-1 alpha-2代码（如SA-沙特）
     , (case when upper(t1.country_code) = 'UK' then 'GBR' else nvl(t2.alpha3_code,t1.country_code) end) as country_code
     , state                                                         -- 州/省：IP地址对应的二级行政区域（如"Mecca Province"）
     , city                                                          -- 城市：IP地址对应的具体城市（如"Jeddah"）
     , postal_code                                                   -- 邮政编码：IP地址对应的邮编信息
     , dma                                                           -- 指定市场区域：Nielsen定义的媒体市场区域（广告投放分析）
     , ip                                                            -- 设备IP：IPv4/IPv6地址（可掩码处理保护隐私）
     , wifi                                                          -- 网络类型：true（Wi-Fi）/false（移动数据）
     , operator                                                      -- 移动运营商：SIM卡MCC/MNC识别的名称（如STC、Zain）
     , carrier                                                       -- 系统运营商：安卓系统获取的运营商名称（getSimCarrierIdName()）
     , language                                                      -- 设备语言：系统语言环境（ll-DD格式，如ar-SA）
     , appsflyer_id                                                  -- AF用户ID：SDK生成的设备唯一标识符（跨事件归因）
     , advertising_id                                                -- 安卓广告ID：可重置的GAID（用于广告追踪）
     , idfa                                                          -- iOS广告ID：可重置的广告标识符（不可用则为0）
     , android_id                                                    -- 安卓设备ID：不可重置的硬件标识符（长期追踪）
     , customer_user_id                                              -- 客户用户ID：广告主自定义用户标识（如会员ID）
     , imei                                                          -- IMEI码：手机设备唯一标识符（不可重置）
     , idfv                                                          -- iOS开发者ID：同一开发者下应用共享的设备标识
     , platform                                                      -- 设备平台：iOS/Android/Windows Mobile
     , device_type                                                   -- 设备型号：商业名称（如"iPhone 15 Pro"、"Samsung Galaxy S23"）
     , os_version                                                    -- 系统版本：设备OS版本（如"iOS 17.4"、"Android 14"）
     , app_version                                                   -- 应用版本：广告主设置的版本号（如"3.1.0"）
     , sdk_version                                                   -- AF SDK版本：集成的SDK版本（如"6.16.0"）
     , app_id                                                        -- AF应用ID：AF后台分配的唯一标识（如"123456789"）
     , app_name                                                      -- 应用名称：广告主设置的应用全称（如"Saudi Protect360 App"）
     , bundle_id                                                     -- iOS包ID：Apple定义的Bundle Identifier（如"com.sa.protect360"）
     , is_retargeting                                                -- 重定向标记：是否为再营销广告（UA场景固定为False）
     , retargeting_conversion_type                                   -- 重定向类型：UA场景下为"卸载重装"（用户重新安装）
     , attribution_lookback                                          -- 归因窗口：广告互动到激活的有效时间范围（如"30d"）
     , reengagement_window                                           -- 再互动窗口：用户沉默后重新互动的时间范围
     , is_primary_attribution                                        -- 主归因标记：是否为最终归因路径（UA场景固定为True）
     , user_agent                                                    -- 用户代理：HTTP请求中的设备/浏览器信息字符串
     , http_referrer                                                 -- 跳转来源：点击广告前的网页地址（追踪流量来源）
     , original_url                                                  -- 原始链接：用户点击的广告URL（品牌链接时显示品牌地址）
     , store_reinstall                                               -- 商店重装：是否通过应用商店重新安装（True/False）-360应用内事件才有
     , impressions                                                   -- 展示次数：广告曝光次数（衡量曝光量）-360应用内事件才有
     , contributor_3_match_type                                      -- 辅助归因3匹配类型：第三次互动与激活的匹配方式（如"click"）
     , detection_date                                                -- 检测日期：Protect360检测到异常激活的日期（格式：yyyy-MM-dd）
     , google_play_click_time                                        -- GP点击时间：用户点击Google Play广告的时间（Android专用）
     , match_type                                                    -- 匹配类型：广告互动与激活的归因方式（点击/展示归因）
     , mediation_network                                             -- 广告中介：展示广告的中介平台（如AdMob、Unity Ads）-360应用内事件才有
     , oaid                                                          -- 安卓匿名ID：替代GAID的隐私合规标识符-360应用内事件才有
     , deeplink_url                                                  -- 深度链接：激活后跳转的应用内页面URL（如"protect360://setup"）-360应用内事件才有
     , google_play_broadcast_referrer                                -- GP广播来源：Android广播接收的安装来源信息
     , google_play_install_begin_time                                -- GP安装开始：用户启动应用商店安装的时间（Android专用）
     , custom_data                                                   -- 自定义数据：广告主上报的额外参数（JSON格式）
     , fraud_reason                                                  -- 欺诈原因：Protect360标记的拦截原因（如"设备农场"、"虚假IP"）
     , rejected_reason                                               -- 拒绝原因：激活数据被拒绝的具体原因（如"重复激活"）
     , device_download_time                                          -- 下载时间：应用从商店下载完成的时间
     , keyword_match_type                                            -- 关键词匹配：广告关键词与用户搜索的匹配方式（广泛/精确匹配）
     , contributor_1_match_type                                      -- 辅助归因1匹配：首次互动与激活的匹配方式
     , contributor_2_match_type                                      -- 辅助归因2匹配：第二次互动与激活的匹配方式
     , device_model                                                  -- 设备型号：技术型号（如"iPhone15,3"、"小米23013PC7C"）
     , monetization_network                                          -- 变现网络：应用内广告变现合作平台（如AdColony、Vungle）-360应用内事件才有
     , segment                                                       -- 用户分群：广告主定义的标签（如"高风险设备"、"自然流量用户"）-360应用内事件才有
     , is_lat                                                        -- 限制追踪：用户是否开启LAT（iOS限制广告追踪，True/False）-360应用内事件才有
     , fraud_reasons                                                 -- 欺诈标签：多个欺诈检测结果（逗号分隔，如"emulator,proxy"）
     , fraud_sub_reason                                              -- 次级欺诈原因：更细粒度的拦截原因（如"rooted_device"）
     , google_play_referrer                                          -- GP来源参数：Google Play安装Referrer（追踪商店来源）
     , device_category                                               -- 设备分类：手机/平板/可穿戴设备
     , event_time_tz                                                 -- 事件时区：事件时间对应的时区（如"+03:00"）-360应用内事件才有
     , rejected_reason_value                                         -- 拒绝原因值：触发拒绝的具体字段值（如重复的appsflyer_id）
     , ad_unit                                                       -- 广告单元：广告展示的具体单元ID（变现分析用）-360应用内事件才有
     , keyword_id                                                    -- 关键词ID：广告平台中关键词的唯一标识-360应用内事件才有
     , placement                                                     -- 广告位：应用内展示位置（如"开屏广告"、"底部横幅"）-360应用内事件才有
     , network_account_id                                            -- 网络账号ID：广告主在平台的账号ID（关联后台数据）
     , install_app_store                                             -- 安装商店：应用下载来源（Google Play/App Store/Amazon Store）
     , amazon_fire_id                                                -- 亚马逊设备ID：亚马逊Fire设备的广告标识符
     , att                                                           -- iOS追踪权限：用户是否允许广告追踪（App Tracking Transparency）
     , ''                                    AS install_time_tz      -- 激活时区：激活时间对应的时区（如"+03:00"，用于时区转换）-360install才有
     , ''                                    AS engagement_type      -- 互动类型：用户与广告的具体互动形式（如"click to install"点击安装、"video viewed"视频观看）-360install才有
     , ''                                    AS blocked_reason_value -- 阻止原因值：触发Protect360阻止规则的具体字段值（如被屏蔽的IP地址、异常的设备ID）-360install才有
     , ${ods_partition}                      AS source_inst
     , `current_timestamp`()                 AS load_time
     , DATE_FORMAT(event_time, 'yyyy-MM-dd') AS ds
FROM sahm_ods.ods_ksa_appsflyer_protect360_in_app_events_di t1
left join sahm_dwd.dwd_sas_pub_country_df t2
on t1.country_code = t2.alpha2_code
WHERE ds = ${ods_partition}
  AND LOWER(event_time) != 'event time';