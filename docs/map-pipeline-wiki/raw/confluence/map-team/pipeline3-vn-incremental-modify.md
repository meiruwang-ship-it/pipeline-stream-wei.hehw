---
source: https://confluence.shopee.io/pages/viewpage.action?pageId=3054919212
title: pipeline 3.0-VN内部源增量数据修改坐标
captured: 2026-05-21T19:05:22+08:00
capture_method: Chrome authenticated direct-url copy-all
status: raw-capture
structured_page: countries/pipeline3-vn-incremental-modify.md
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
pipeline 3.0-VN内部源增量数据修改坐标
Skip to end of metadata
由 Wei He创建, 最终由 Hengmiao Wu修改于 2026-01-21
Go to start of metadata
背景：VN内部源数据存在坐标错误问题，为解决此问题，算法侧会基于每日的增量数据重新挖掘坐标。

T+2入库流程（老）：

抽取各源增量数据——》发送到pipeline

T+2入库流程（新）：

抽取各源增量数据——》hengmiao修改坐标——》发送到pipeline——》标准化逻辑调整（拦截调整+坐标置信度调整）

增量抽取离线任务：

user源：map_poi.studio_4001268

https://datasuite.shopee.io/scheduler/task/map_poi.studio_4001268/matrix?project_code=map_poi

spx源：map_poi.studio_6104163

https://datasuite.shopee.io/scheduler/task/map_poi.studio_6104163/matrix?project_code=map_poi

foodyaggregate and foodynoaggregate源：map_poi.studio_8509921

https://datasuite.shopee.io/scheduler/task/map_poi.studio_8509921/matrix?project_code=map_poi







待调整项：
VN例行发数调整：从统一的发数任务中拆出，入库数据从离线抽取数据（hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=VN）调整为hengmiao处理后的数据
VN全量合并调整：从离线抽取数据（hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=VN）调整为hengmiao处理后的数据
VN access逻辑调整：三个源schema要增加字段（is_delete, delete_reason, loc_confidence）
VN标准化逻辑调整：
坐标置信度：优先取hengmiao提供的，如果为空则复用原有逻辑
拦截规则：is_delete为true直接拦截，且拦截原因（delete_reason）在extra_info中可查
修改坐标流程：VN 坐标接入

输入: hdfs 路径
输出：hive 表： dev_map_poi.pipeline_ods_preprocess_vn 
content_str	str	hdfs 原始数据增加以下字段
source_name, modified_lat, modified_lon,
loc_confidence, method, is_deleted, delete_reason, 这些字段在content_str中的key都为 algo_xy_{字段名}

grass_date	str	hdfs 原始数据
source_name	str	不同的数据来源，字段值来源于hdfs路径
modified_lat	double	修改后的坐标（入库使用的坐标）
modified_lon	double	修改后的坐标（入库使用的坐标）
loc_confidence	int	修改后坐标的置信度
is_deleted	int	该条数据是否应该被拦截，枚举值(1: 拦截 0:不拦截)
delete_reason	str	被拦截原因
method	str	修改后坐标的生成方式
ext	str	json str 形式，预留字段
original_content_str	str	hdfs 原始数据


待确认项：@hengmiao
坐标是直接覆盖各源原有字段，无需额外关注？
入库坐标直接使用 lat/lng 这两个字段的值

增加的三个字段名及类型分别为？是否可以直接放到content_str里，这样就可以直接入库，默认content_str是接入pipeline的所有信息
STD逻辑开发：@[REDACTED_EMAIL]
判断是否为需要新逻辑处理的数据
是需要新逻辑处理的数据
更改Rgc使用的坐标为modified_lat、modified_lon
更改默认置信度为loc_confidence的值
根据is_deleted判断是否需要拦截
记录delete_reason到extra_info中


赞成为第一个赞同者
无标签编辑标签
用户图标: 添加头像
写评论...
基于 Atlassian Confluence 7.13.7 技术构建 报告缺陷 Atlassian 新闻
Atlassian

## 截图 / OCR notes

以下行说明 Confluence 页面可能包含截图、界面图、按钮位置、红框或展开源码；当前 raw 主要来自 Chrome copy-all，未对截图做完整 OCR。结构化页面只使用已复制到文本中的信息，截图中的精确字段/按钮/SQL 细节保留 TODO(人工确认)。

- 页面
- 页面树结构
- 页面… 工程操作手册
