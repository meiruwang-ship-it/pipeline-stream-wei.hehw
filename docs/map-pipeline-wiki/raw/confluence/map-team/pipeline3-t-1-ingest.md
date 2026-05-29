---
source: https://confluence.shopee.io/pages/viewpage.action?pageId=2662212189
title: pipeline3.0 - T+1 入库数据
captured: 2026-05-21T18:44:25+08:00
capture_method: Chrome authenticated page-tree keyboard-open copy-all
status: raw-capture
---

转至内容
转至导航栏
转至主菜单
转至动作菜单
转至快速搜索
已链接应用程序
Shopee Confluence
空间
人员
课程
日程表
创建
创建
搜索
帮助
0
[REDACTED_EMAIL] 的个人资料头像

Map Team
Map Team

页面
博文
课程
日程表
空间快捷链接
Platform Team
文件列表
页面树结构
新人指北
管理规范
经验沉淀
团队空间
4.1 Map PM
4.2 Map Tech
4.2.1 Place Service
4.2.2 Place Data
DB发布&项目管理
算法相关
POI工程相关
POI工程周报
POI工程项目管理
【POI工程】产品需求池
历史文件备份
各国数据质量优化记录
工程操作手册
pipeline3.0 - BR std address 入库
pipeline3.0 - BR 校验&修改&补充zipcode流程
pipeline3.0 - spx 坐标准确率统计
pipeline3.0 - T+1 入库数据
ID t+1数据流
pipeline3.0 - VN 过滤PP（即pp黑名单）操作
pipeline3.0 - 【工具】召回&判重&落盘&后处理
pipeline3.0 - 使用LLM进行SG数据生产
pipeline3.0 - 各国家全量分发处理策略记录
pipeline3.0 - 指标监控告警平台
pipeline3.0 - 运营平台使用
pipeline3.0 - 运营平台修改父子点数据具体字段
pipeline3.0 - 运营平台支持批量更新数据
Pipeline3.0 - address_std数据入库（ad3修改）
Pipeline3.0 - ES 数据查询
Pipeline3.0 - Hbase/Hive数据同步
Pipeline3.0-POI与门址数据查询分析（es+kibana 使用手册）
Pipeline3.0-TopN query ac中间结果获取操作
Pipeline3.0 - vip数据入库
Pipeline3.0-不入库数据进行标准化操作
Pipeline3.0 - 分拆/合并/下线/打标
Pipeline3.0 - 增量入库
Pipeline3.0 - 挖掘数据入库操作手册
Pipeline3.0 - 数据发布记录
Pipeline3.0 - 数据重刷
Pipeline3.0-热度对外输出
Pipeline3.0-父子点数据操作规范
Pipeline3.0 白名单任务
pipeline 3.0 - BR zipcode 补充坐标
pipeline 3.0 - ES 注入
pipeline 3.0-ID-poi_name 隐私地址识别
pipeline 3.0-VN内部源增量数据修改坐标
pipeline 3.0 - 只聚不融使用说明
Pipeline 3.0-全量表合并操作手册
Pipeline 3.0 - 注入向量数据
pipeline-3.0 BR 补充坐标
pipeline-3.0 脏数据处理文档
Pipeline-各国家数据入库截止时间
poi编辑平台
VN admin 批量更新202507
历史文档
常规数据抓取使用文档
接收服务侧admin发布信息
数据爬取相关问题处理
数据表分发记录
葛俊旗交接
技术调研
服务bug修复&问题跟进
杂项
平台/工具使用
数据变更操作规范
数据治理
POI招聘JD
公共信息
POI数据-PM
早期文档
4.2.3 AOI
4.2.4 Meeting Minutes
4.3 Map QA
4.4Map&OPA&Games联合分享
休假值班
MAP业务知识库
Map API
Previous & Disposal
设置空间管理
 E编辑 F收藏 观看 S分享
页面… 工程操作手册
Skip to end of banner
Go to start of banner
pipeline3.0 - T+1 入库数据
Skip to end of metadata
由 [REDACTED_EMAIL]创建, 最终由 Wei He修改于 2025-06-19
Go to start of metadata
整体方案
数据预处理
发送
落盘
版本管理
HDFS数据清理
文本覆盖率
坐标覆盖率
字段统计
PH
数据源入库
ID
数据源入库
数据落hive备份
字段覆盖统计对比
准入过滤统计对比
重复检测统计对比
覆盖率统计对比
坐标准确率统计对比
发布版本/t+1版本记录
备份数据清理
整体方案


数据预处理
基本思路：

各个数据源按照天级进行预处理与落盘，但不发送至pipeline，保证预处理与主流程解耦

数据源：user/google/spx_driver/foody（不同地区略有不同）

处理任务：//Workflows/pipeline_data_preprocess/

发送
基本思路：

按照t+1方式将预处理的数据发送到pipeline

处理任务：//Workflows/pipeline_data_preprocess/

落盘
基本思路

针对支持T+1的地区，开启每天例行备份数据，放入新的grass_date分区
将T+1生产数据的grass_date，写入版本记录hive表
版本管理
基本思路

创建发布版本hive表。手动更新发布版本的grass_date到该hive表
创建T+1版本hive表，只记录T+1 产生的grass_date到该hive表
HDFS数据清理
文本覆盖率
坐标覆盖率
字段统计
PH
数据源入库
源：user、google、spx

任务位置：//Workflows/pipeline_data_preprocess/ph_preprocess/


ID
数据源入库
源：user、google、spx_driver、foody

任务位置：//Workflows/pipeline_data_preprocess/id_preprocess/

数据落hive备份
字段覆盖统计对比
dev_map_poi.field_cover_ratio_1d

准入过滤统计对比
dev_map_poi.db_filter_check_1d

重复检测统计对比
dev_map_poi.db_distinct_fmt_1d

覆盖率统计对比
hive table: 

dev env: dev_map_poi.pipeline_stats_result

prod env: map_poi.pipeline_stats_result

坐标准确率统计对比
样本集：dev_map_poi.dwd_spx_spsso_order_statistics_base_info_di_ph_0228   dev_map_poi.dim_shopee_spx_spsso_zone_info_df_ph_0228



pipeline 召回udf 落盘hive：map_poi.app_pipeline_parse_std_extent_output_d

version=spx_xy_${GRASS_DATE}

grass_date = ${GRASS_DATE}



统计结果hive表： map_poi.app_aggregate_spx_statics_record_daily



发布版本/t+1版本记录
发布版本： 

hive table:  map_poi.app_pipeline_release_version_manage_d

对应excel：https://docs.google.com/spreadsheets/d/10To7KnoKbcRnb6HIBNAauT3eJ9XNK57XtUNH0T2ew1A/edit?gid=0#gid=0

excel同步hive任务(每小时整点同步)：https://datasuite.shopee.io/datahub/normal/ingestion/320685

t+1版本：

hive table：map_poi.app_pipeline_t1_version_manage_d

处理任务(依赖母库更新)：https://datasuite.shopee.io/scheduler/task/map_poi.studio_8362859/instance/map_poi.studio_8362859_20250310_DAY_2/detail

备份数据清理
ph T+1 数据清理任务：https://datasuite.shopee.io/scheduler/task/map_poi.studio_8406172/instance/map_poi.studio_8406172_20250317_DAY_4/detail



赞成为第一个赞同者
无标签编辑标签
用户图标: 添加头像
写评论...
基于 Atlassian Confluence 7.13.7 技术构建 报告缺陷 Atlassian 新闻
Atlassian

## 截图 / OCR notes

以下行说明 Confluence 页面包含截图、界面图或展开源码区域；当前 raw 主要来自 Chrome copy-all，未对截图做完整 OCR。结构化页面只使用已复制到文本中的信息，截图中的精确字段/按钮/SQL 细节保留 TODO(人工确认)。

- 页面
- 页面树结构
- 页面… 工程操作手册
