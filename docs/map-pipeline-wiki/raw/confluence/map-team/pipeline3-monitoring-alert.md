---
source: https://confluence.shopee.io/pages/viewpage.action?pageId=2933710978
title: pipeline3.0 - 指标监控告警平台
captured: 2026-05-21T18:44:58+08:00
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
pipeline3.0 - 指标监控告警平台
Skip to end of metadata
由 Wei He创建, 最后修改于2026-01-21
Go to start of metadata
1. 看板入口：
2.模块介绍：
2.1 字段覆盖
2.2 准入过滤
2.3 重复检测
2.4 文本覆盖率
2.4.1 告警说明
2.5 spx坐标zone准确率
2.6每日新入
2.6.1待入库量（基于原始库）
2.6.2 入库检查（基于pp库）
2.6.3 实际入库量（非data_mining，基于关系库）
2.6.4 实际入库量（data_mining，基于关系库）
2.6.5 常见指标不一致问题汇总
1）[待入库量-xx源量级] = [入库检查-xx源量级] ≠ [实际入库量-xx源量级]
2）[缺失量] ≠ 0
2.7分发库统计


1. 看板入口：
https://datasuite.shopee.io/dashboard/dashboard/6eb45866-fab6-4f66-a700-5a433661d85b/normal?page=0

2.模块介绍：


2.1 字段覆盖
如有疑问可咨询：[REDACTED_EMAIL]

2.2 准入过滤
如有疑问可咨询：[REDACTED_EMAIL]

2.3 重复检测
如有疑问可咨询：[REDACTED_EMAIL]

2.4 文本覆盖率
展示页面



如有疑问可咨询：[REDACTED_EMAIL]

2.4.1 告警说明
告警方式：seatalk群

告警规则：（历史版本）

BR	user_data	ratio<91
ID	user_input	ratio<79
ID	saved_address	ratio<95
PH	user_input	ratio<87
PH	saved_address	ratio<96
TH	user_input	ratio<60
TH	saved_address	ratio<78
MY	user_input	ratio<74
MY	saved_address	ratio<83
VN	user_input	ratio<6.5
VN	saved_address	ratio<7.6
2.5 spx坐标zone准确率
如有疑问可咨询：[REDACTED_EMAIL] / [REDACTED_EMAIL]

2.6每日新入
自2025-10-14起开始更新

如有疑问可咨询：[REDACTED_EMAIL]

2.6.1待入库量（基于原始库）
1）统计每日新增的原始数据量级（只包括已实现T+2入库的源 + data_mining源）

2）更新规则：

DM：算法侧发数完成并将量级写入统计表即可展示
google/user/spx/foody：工程侧发数完成且全量表合并完成并将量级写入统计表后即可展示

2.6.2 入库检查（基于pp库）
1）统计每日新增的原始数据是否都入到pp库（只包括已实现T+2入库的源）

2）更新规则：T发送的数据统计指标会在T+1展示

3）缺失量=每日新增的unique_id未关联到对应的pp_id

2.6.3 实际入库量（非data_mining，基于关系库）
1）统计每日实际新增的原始数据是否都绑定到index_id（只包括已实现T+2入库的源）

2）更新规则：T发送的数据统计指标会在T+1展示

3）成功量：每日实际新增的ods_id存在对应的index_id

2.6.4 实际入库量（data_mining，基于关系库）
1）统计data_mining源各region各version入库量级及是否绑定到index_id

2）更新规则：T发送的数据统计指标会在T+1展示（某个version若存在跨天，则统计指标会在发数完成次日更新到最终结果）

2.6.5 常见指标不一致问题汇总
1）[待入库量-xx源量级] = [入库检查-xx源量级] ≠ [实际入库量-xx源量级]
[实际入库量-xx源量级] > [入库检查-xx源量级]，不一致可能原因：当某日除了当日例行推数外，还补推了其他数据
[实际入库量-xx源量级] > [入库检查-xx源量级]，不一致可能原因：存在复制数据等处理（MY）


上图原因：MY标准化特殊操作-为Google、Here、GoogleCrawler数据源创建unofficial行政区划的副本数据

[实际入库量-xx源量级] > [入库检查-xx源量级]，且[实际入库量-xx源量级]很大，且T-1指标未展示，不一致可能原因：T-1关系库同步失败，T-1和T关系库diff时增量会是全量。例如：


上图原因：10.11例行同步任务有失败，导致10.11关系库未产出，已增加依赖避免此类问题再次出现

2）[缺失量] ≠ 0
脏数据导致数组越界，每天会存在约0.03%的这种情况：trace可查，但不处理（BR）


排查过程：

抽取未进入pp库的unique_id
排查过程 展开源码
找到对应的发数批次，看log，判断是哪个模块未处理：




由图得出，是standard未处理，找到具体的case



结论：br存在少量脏数据（address是中文），标准化有段代码逻辑是通过逗号分隔截取house_number，脏数据会引起数组越界导致整个处理链失败，trace不完善因而standard没有看到trace信息，已添加trace，后续仍会存在这种不一致，但能通过trace直接看到。



代码尝试访问nerOutput.err_msg，但是nerOutput可能为null，导致NullPointerException：完善trace，可查但不做处理（ID）


2.7分发库统计
如有疑问可咨询：[REDACTED_EMAIL]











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
- 展示页面
- 上图原因：MY标准化特殊操作-为Google、Here、GoogleCrawler数据源创建unofficial行政区划的副本数据
- 上图原因：10.11例行同步任务有失败，导致10.11关系库未产出，已增加依赖避免此类问题再次出现
- 排查过程 展开源码
